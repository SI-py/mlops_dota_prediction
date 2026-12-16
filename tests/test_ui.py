"""User-visible source/availability boundaries; every HTTP call is intercepted."""

from copy import deepcopy
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import Mock
from urllib.parse import urlparse

import pytest
import requests
from streamlit.testing.v1 import AppTest

UI = Path(__file__).parents[1] / "src" / "dotapulse" / "ui.py"


class LocalAPI:
    def __init__(self):
        now = datetime.now(UTC).isoformat()
        self.system = {"heartbeats": [{"role": "collector", "status": "ok", "updated_at": now}]}
        self.session = {
            "analysis_session_id": "live-1",
            "source_mode": "LIVE_POLL",
            "source_match_id": "42",
            "status": "OBSERVING",
            "source_age_s": 2,
            "source_updated_at": now,
            "received_at": now,
            "game_time_s": 600,
            "model_release_id": "prior-test",
            "meta_snapshot_id": None,
            "data": {"radiant_score": 3, "dire_score": 2, "players": [{"team": 0, "hero_id": 1}]},
        }
        self.sessions = [self.session]
        decision = {
            "probability_radiant": 0.53,
            "model_kind": "cohort_prior_no_meta_v1",
            "session_seq": 1,
            "game_time_s": 600,
            "prediction_status": "AVAILABLE",
        }
        self.history = {"items": [decision], "current_decision": decision}
        self.calls = []
        self.offline = False
        self.fail_post_once = False

    def request(self, method, url, **kwargs):
        path = urlparse(url).path
        self.calls.append((method, path, deepcopy(kwargs)))
        if self.offline:
            raise requests.ConnectionError("offline fixture")
        if method == "POST":
            assert path == "/v1/demos"
            if self.fail_post_once:
                self.fail_post_once = False
                raise requests.Timeout("uncertain response after commit")
            result = {"analysis_session_id": "demo-1", "source_mode": "SYNTHETIC_DEMO"}
        elif path == "/v1/system":
            result = self.system
        elif path == "/v1/live/catalog":
            result = {"items": []}
        elif path == "/v1/analysis-sessions":
            mode = kwargs["params"]["source_mode"]
            result = {"items": [s for s in self.sessions if s["source_mode"] == mode]}
        elif path.endswith("/predictions"):
            result = self.history
        elif path.startswith("/v1/analysis-sessions/"):
            result = self.session
        else:
            raise AssertionError(f"Unexpected API request: {method} {url}")
        response = Mock()
        response.json.return_value = deepcopy(result)
        return response


@pytest.fixture
def api(monkeypatch):
    monkeypatch.syspath_prepend(str(UI.parent.parent))
    api = LocalAPI()
    monkeypatch.setattr(requests, "request", api.request)
    return api


def run():
    app = AppTest.from_file(str(UI)).run(timeout=20)
    assert not app.exception
    return app


def test_live_known_output_and_confirmed_outcome(api):
    api.session.update(outcome_status="CONFIRMED", radiant_win=False)
    app = run()
    assert any(
        m.label == "Базовая частота побед Radiant" and m.value == "53.0%" for m in app.metric
    )
    assert any("победа Dire" in message.value for message in app.success)
    assert any("Не оценивает силу драфта" in text.value for text in app.caption)
    assert all(call[0] == "GET" for call in api.calls)
    assert any(call[2].get("params", {}).get("source_mode") == "LIVE_POLL" for call in api.calls)


def test_offline_never_falls_back_to_demo(api):
    api.offline = True
    app = run()
    assert any("Автоматического перехода в демо нет" in error.value for error in app.error)
    assert all(call[0] == "GET" for call in api.calls)
    assert not app.metric


def test_unavailable_current_keeps_previous_probability_historical(api):
    prior = deepcopy(api.history["current_decision"])
    current = {"probability_radiant": None, "reason": "SOURCE_STALE", "session_seq": 2}
    api.history.update(
        current_decision=current, last_available_prediction=prior, items=[prior, current]
    )
    api.session.update(source_age_s=300)
    app = run()
    assert any("SOURCE_STALE" in info.value for info in app.info)
    assert any("данные устарели" in warning.value for warning in app.warning)
    probabilities = [metric for metric in app.metric if metric.value == "53.0%"]
    assert len(probabilities) == 1
    assert probabilities[0].label.startswith("Последняя доступная оценка")


def test_insufficient_support_has_no_placeholder_probability(api):
    decision = {
        "probability_radiant": None,
        "reason": "insufficient_cohort_support",
        "model_kind": "cohort_prior_no_meta_v1",
        "support_matches": 6,
        "minimum_serving_support": 100,
        "session_seq": 1,
        "game_time_s": 600,
    }
    api.history.update(items=[decision], current_decision=decision)
    api.session["data"] = {}
    app = run()
    assert any("недостаточно завершённых матчей" in info.value for info in app.info)
    assert any("6 завершённых матчей" in text.value and "100" in text.value for text in app.caption)
    assert not any("%" in metric.value for metric in app.metric)
    assert any(metric.label == "Счёт Radiant" and metric.value == "—" for metric in app.metric)
    assert any("Пока нет сохранённых вероятностей" in info.value for info in app.info)


def test_empty_catalog_and_unavailable_collector_are_explicit(api):
    api.system = {"heartbeats": []}
    api.sessions = []
    app = run()
    assert any("Каталог пуст" in info.value for info in app.info)
    assert any("Нет сессий" in info.value for info in app.info)
    assert any("Нет подтверждённого heartbeat" in warning.value for warning in app.warning)
    assert not app.metric


def test_demo_requires_explicit_click_and_uncertain_retry_keeps_key(api):
    api.sessions = []
    api.fail_post_once = True
    app = run()
    app.sidebar.radio[0].set_value("SYNTHETIC_DEMO").run()
    assert not app.exception
    assert all(call[0] == "GET" for call in api.calls)
    app.sidebar.button[0].click().run()
    assert any("Повторный клик безопасно" in error.value for error in app.error)
    app.sidebar.button[0].click().run()
    assert not app.exception
    posts = [call for call in api.calls if call[0] == "POST"]
    assert len(posts) == 2
    assert posts[0][2]["headers"]["Idempotency-Key"] == posts[1][2]["headers"]["Idempotency-Key"]
    assert any("Синтетический сценарий принят" in success.value for success in app.success)


def test_selected_session_survives_refresh_reordering(api):
    second = deepcopy(api.session)
    second["analysis_session_id"] = "live-2"
    api.sessions.append(second)
    app = run()
    app.selectbox[0].select("live-2").run()
    assert app.selectbox[0].value == "live-2"
    api.sessions.reverse()
    app.run()
    assert not app.exception
    assert app.selectbox[0].value == "live-2"


def test_synthetic_session_is_visibly_labeled(api):
    api.session.update(analysis_session_id="demo-1", source_mode="SYNTHETIC_DEMO")
    app = run()
    app.sidebar.radio[0].set_value("SYNTHETIC_DEMO").run()
    assert not app.exception
    assert any("СИНТЕТИЧЕСКОЕ ДЕМО" in warning.value for warning in app.warning)
    assert any("Вымышленные наблюдения" in warning.value for warning in app.warning)
    assert all(call[0] == "GET" for call in api.calls)


def test_score_chart_remains_available_when_model_withholds_probability(api, monkeypatch):
    import streamlit as st

    charts = []
    original = st.altair_chart

    def capture(chart, **kwargs):
        charts.append(chart.to_dict())
        return original(chart, **kwargs)

    monkeypatch.setattr(st, "altair_chart", capture)
    decision = {
        "probability_radiant": None,
        "reason": "insufficient_cohort_support",
        "model_kind": "cohort_prior_no_meta_v1",
        "support_matches": 6,
        "minimum_serving_support": 100,
        "session_seq": 1,
        "game_time_s": 600,
        "observed_state": {"radiant_score": 3, "dire_score": 2},
    }
    later = {
        **decision,
        "session_seq": 2,
        "game_time_s": 660,
        "observed_state": {"radiant_score": 4, "dire_score": 2},
    }
    api.history.update(items=[decision, later], current_decision=later)
    app = run()
    assert not any("%" in metric.value for metric in app.metric)
    assert len(charts) == 1
    rows = next(iter(charts[0]["datasets"].values()))
    assert [
        (row["Игровая минута"], row["Счёт"]) for row in rows if row["Команда"] == "Radiant"
    ] == [(10, 3), (11, 4)]
    assert [(row["Игровая минута"], row["Счёт"]) for row in rows if row["Команда"] == "Dire"] == [
        (10, 2),
        (11, 2),
    ]
    assert any("не восстанавливают время отдельных убийств" in text.value for text in app.caption)


def test_observed_score_gaps_are_not_filled_or_joined(api, monkeypatch):
    import streamlit as st

    charts = []
    original = st.altair_chart

    def capture(chart, **kwargs):
        charts.append(chart.to_dict())
        return original(chart, **kwargs)

    monkeypatch.setattr(st, "altair_chart", capture)
    times_and_scores = [(600, 3, 2), (660, None, 2), (720, 4, 3), (960, 8, 4), (900, 7, 4)]
    items = [
        {
            "session_seq": i,
            "game_time_s": time_s,
            "probability_radiant": None,
            "observed_state": {"radiant_score": radiant, "dire_score": dire},
        }
        for i, (time_s, radiant, dire) in enumerate(times_and_scores, 1)
    ]
    api.history.update(items=items, current_decision=items[-1])
    run()
    rows = next(iter(charts[0]["datasets"].values()))
    radiant = [row for row in rows if row["Команда"] == "Radiant"]
    dire = [row for row in rows if row["Команда"] == "Dire"]
    assert [row["Игровая минута"] for row in radiant] == [10, 12, 16, 15]
    assert [row["Счёт"] for row in radiant] == [3, 4, 8, 7]
    assert len({row["Отрезок"] for row in radiant}) == 4
    assert dire[0]["Отрезок"] == dire[1]["Отрезок"] == dire[2]["Отрезок"]
    assert dire[3]["Отрезок"] != dire[2]["Отрезок"]
    assert dire[4]["Отрезок"] != dire[3]["Отрезок"]
