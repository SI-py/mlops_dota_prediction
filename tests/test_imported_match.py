"""A retrospective draft estimate uses only information available at match start."""

import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from test_model_v2 import CALENDAR, serving_fixture

from dotapulse import imported_match as imp
from dotapulse.contracts import parse_time

START = parse_time("2026-12-14T06:00:00+00:00")
MATCH = "9144808804"


def detail(**fields):
    roster = [
        {"hero_id": i + 1, "player_slot": i if i < 5 else 128 + i - 5, "account_id": i + 11}
        for i in range(10)
    ]
    match = {
        "match_id": int(MATCH),
        "start_time": int(START.timestamp()),
        "game_mode": 22,
        "lobby_type": 7,
        "patch": 61,
        "players": roster,
        "radiant_score": 30,
        "dire_score": 32,
        "radiant_win": False,
        "duration": 2345,
    }
    return {**match, **fields}


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setattr(imp, "utcnow", lambda: parse_time("2026-12-15T00:00:00+00:00"))
    calendar_path = tmp_path / "calendar.json"
    calendar_path.write_text(
        json.dumps({**CALENDAR, "patches": [{"patch_id": "61", "start_time": 10}]})
    )
    s = MagicMock(settings=SimpleNamespace(calendar_path=calendar_path))
    return s


def activate(store, model, meta):
    c = store.connect.return_value.__enter__.return_value
    release = {"bundle": model.to_dict(), "occurred_at": START}
    c.execute.return_value.fetchone.side_effect = [release, {"payload": meta}] * 2


def run(store, data):
    return imp.build_imported_match(store, MATCH, json.dumps(data).encode())


def test_result_is_independent_of_all_outcome_fields_and_private_player_details(store):
    model, _, meta, _ = serving_fixture()
    activate(store, model, meta)
    initial = run(store, detail())
    changed = detail(radiant_score=120, dire_score=1, radiant_win=True, duration=8000)
    for player in changed["players"]:
        player.update(kills=10, gold=9999, kills_log=[{"time": 100}], account_id=999)
    second = run(store, changed)
    assert initial["prediction"]["status"] == "AVAILABLE"
    assert initial["source_sha256"] != second["source_sha256"]
    assert initial["prediction"] == second["prediction"]
    assert initial["radiant_score"] != second["radiant_score"]
    assert initial["prediction"]["current_forecast"] is False
    assert "account_id" not in str(initial)
    assert initial["radiant_win"] is False and second["radiant_win"] is True
    assert 0 < second["prediction"]["probability_radiant"] < 1


@pytest.mark.parametrize(
    ("updates", "reason"),
    [
        ({"lobby_type": 1}, "unsupported_cohort"),
        (
            {"start_time": int(parse_time("2026-12-11T00:00:00+00:00").timestamp())},
            "protected_window",
        ),
        ({"players": detail()["players"][:-1]}, "invalid_roster"),
        ({"players": [detail()["players"][0]] * 10}, "invalid_roster"),
        ({"patch": 60}, "unknown_or_incompatible_patch"),
    ],
)
def test_valid_detail_survives_without_model_probability(store, updates, reason):
    card = run(store, detail(**updates))
    assert card["match_id"] == MATCH
    assert card["prediction"]["reason"] == reason
    assert card["prediction"]["probability_radiant"] is None
    store.connect.assert_not_called()


def test_response_id_mismatch_or_future_start_is_rejected(store):
    with pytest.raises(ValueError, match="source_match_id_mismatch"):
        run(store, detail(match_id=1))
    with pytest.raises(ValueError, match="invalid_match_start"):
        run(store, detail(start_time=9999999999))


def test_no_publication_before_match_is_unavailable(store):
    c = store.connect.return_value.__enter__.return_value
    c.execute.return_value.fetchone.return_value = None
    prediction = run(store, detail())["prediction"]
    assert prediction["reason"] == "no_as_of_draft_model"
    assert prediction["probability_radiant"] is None


def test_skip_incompatible_recent_meta_for_older_compatible_snapshot(store):
    model, _, meta, _ = serving_fixture()
    c = store.connect.return_value.__enter__.return_value
    c.execute.return_value.fetchone.side_effect = [
        {"bundle": model.to_dict(), "occurred_at": START},
        {"payload": {**meta, "availability_mode": "reconstructed"}},
        {"payload": meta},
    ]
    prediction = run(store, detail(patch=None))["prediction"]
    assert prediction["status"] == "AVAILABLE"
    assert prediction["meta_snapshot_id"] == meta["snapshot_id"]
    assert prediction["patch_source"] == "calendar"
