"""Synthetic regression inputs only; these tests are not transfer quality evidence."""

import json
from datetime import timedelta

import pytest
from test_contracts import NOW, raw_snapshot
from test_forecast_availability import example
from test_live_analysis_runs import activate, count, events, state_model
from test_storage import db, frame, ingest  # noqa: F401

from dotapulse.contracts import live_eligibility, live_receipt_coverage, normalize_live, utcnow
from dotapulse.live_state import supports_live_cohort
from dotapulse.live_state_transfer import prepare
from dotapulse.model import ModelBundle
from dotapulse.storage import forecast_availability


def transfer_model():
    return ModelBundle.from_dict(prepare(state_model().to_dict()))


def test_policy_rechecks_complete_roster_without_changing_raw_domain_or_hash():
    raw = raw_snapshot()
    raw["lobby_type"] = 1
    obs = normalize_live(raw, NOW)
    original = json.dumps(obs, sort_keys=True)
    model = transfer_model()
    assert obs["eligibility_reason"] == "unsupported_cohort"
    assert (
        live_eligibility(obs, cohort_supported=supports_live_cohort(model.payload, obs["data"]))
        is None
    )
    assert json.dumps(obs, sort_keys=True) == original
    raw["players"] = raw["players"][:9]
    bad = normalize_live(raw, NOW)
    assert live_eligibility(bad, cohort_supported=True) == "incomplete_or_duplicate_roster"
    raw = raw_snapshot()
    raw["players"][0]["team_slot"] = 2
    assert (
        live_eligibility(normalize_live(raw, NOW), cohort_supported=True) == "invalid_team_roster"
    )


@pytest.mark.parametrize("mode,lobby", [(19, 12), (2, 1), (15, 1), (1, 0), (22, 0)])
def test_transfer_is_narrow_and_old_model_stays_ranked_only(mode, lobby):
    model = transfer_model()
    assert not supports_live_cohort(model.payload, {"game_mode": mode, "lobby_type": lobby})
    assert not supports_live_cohort(state_model().payload, {"game_mode": 22, "lobby_type": 1})


def test_coverage_separates_raw_all_pick_ranked_and_active_eligible():
    rows = [raw_snapshot() for _ in range(4)]
    rows[1]["lobby_type"] = 1
    rows[2].update(game_mode=1, lobby_type=0)
    rows[3].update(game_mode=19, lobby_type=12)
    model = transfer_model()
    coverage = live_receipt_coverage(
        json.dumps(rows),
        NOW,
        now=NOW,
        model_supports_cohort=lambda data: supports_live_cohort(model.payload, data),
    )
    assert coverage["all_pick_rows"] == coverage["standard_all_pick_rows"] == 3
    assert coverage["fresh_ranked_eligible_rows"] == 1
    assert coverage["fresh_active_model_eligible_rows"] == 2


def test_availability_uses_pinned_policy_and_keeps_lifecycle_gates():
    view, decision = example()
    view["data"]["lobby_type"] = 1
    assert forecast_availability(view, decision)["reason"] == "unsupported_cohort"
    policy = transfer_model().payload
    assert forecast_availability(view, decision, model_payload=policy)["status"] == "current"
    view["source_age_s"] = 181
    assert forecast_availability(view, decision, model_payload=policy)["status"] == "stale"
    view["known_completed"] = True
    assert forecast_availability(view, decision, model_payload=policy)["status"] == "completed"


@pytest.mark.integration
def test_practice_only_starts_after_activation_next_fresh_receipt_and_keeps_binding(db):  # noqa: F811
    store, _fallback = db
    raw = frame("transfer-practice")
    raw["lobby_type"] = 1
    activate(store, state_model())
    ingest(db, [raw])
    assert count(store, "analysis_sessions") == 0
    model = transfer_model()
    activate(store, model)
    assert count(store, "source_observations") == 0
    ingest(db, [raw])
    event = events(store)[0]
    assert event["model_release_id"] == model.release_id
    assert event["observation"]["data"]["lobby_type"] == 1
    assert event["observation"]["eligibility_reason"] is None
    assert store.process_record("transfer-test", 0, 0, event) == "AVAILABLE"
    view = store.session(event["analysis_session_id"])
    assert view["forecast_availability"]["status"] == "current"
    assert view["current_decision"]["out_of_training_cohort"] is True
    assert (
        store.catalog(scope="live_state")[0]["analysis_session_id"] == event["analysis_session_id"]
    )
    coverage = store.catalog_coverage()
    assert coverage["fresh_ranked_eligible_rows"] == 0
    assert coverage["fresh_active_model_eligible_rows"] == 1
    ingest(db, [raw])
    assert count(store, "source_observations") == 1
    activate(store, state_model())
    ingest(db, [raw])
    assert count(store, "source_observations") == 1
    assert (
        store.session(event["analysis_session_id"])["forecast_availability"]["reason"]
        == "analysis_superseded"
    )
    assert store.catalog(scope="live_state") == []


@pytest.mark.integration
@pytest.mark.parametrize(
    "bad", ["roster", "score", "clock", "stale", "completed", "fallback", "before_activation"]
)
def test_practice_transfer_never_bypasses_other_admission_guards(db, bad, monkeypatch):  # noqa: F811
    store, fallback = db
    model = transfer_model()
    raw = frame("transfer-block-" + bad)
    raw["lobby_type"] = 1
    if bad == "before_activation":
        store.save_receipt(json.dumps([raw]))
    activate(store, model)
    if bad == "roster":
        raw["players"].pop()
    if bad == "score":
        raw["radiant_score"] = None
    if bad == "clock":
        raw["game_time"] = 2401
    if bad == "stale":
        raw["last_update_time"] = int((utcnow() - timedelta(seconds=181)).timestamp())
    if bad == "completed":
        with store.connect() as c:
            c.execute(
                "INSERT INTO known_completed_matches(source_match_id,available_at) VALUES(%s,clock_timestamp())",
                (str(raw["match_id"]),),
            )
    if bad == "fallback":
        monkeypatch.setattr(
            store,
            "_binding_choice",
            lambda *a: (fallback, None, None, utcnow(), "FALLBACK_UNKNOWN_PATCH"),
        )
    if bad == "before_activation":
        store.process_receipts(fallback)
    else:
        ingest(db, [raw])
    assert count(store, "analysis_sessions") == 0
    assert count(store, "source_observations") == 0
    assert count(store, "live_analysis_channels") == 0


@pytest.mark.integration
def test_existing_practice_run_records_clock_exit_and_cannot_show_old_current_probability(db):  # noqa: F811
    store, _fallback = db
    model = transfer_model()
    activate(store, model)
    raw = frame("practice-clock-exit")
    raw.update(lobby_type=1, game_time=2399)
    ingest(db, [raw])
    first = events(store)[0]
    sid = first["analysis_session_id"]
    assert store.process_record("clock-exit", 0, 0, first) == "AVAILABLE"
    raw.update(game_time=2401, last_update_time=raw["last_update_time"] + 1)
    ingest(db, [raw])
    second = events(store)[-1]
    assert second["analysis_session_id"] == sid
    assert second["model_release_id"] == model.release_id
    assert second["session_seq"] == 2
    pending = store.session(sid)
    assert pending["game_time_s"] == 2401
    assert pending["forecast_availability"]["reason"] == "unsupported_clock_phase"
    assert store.process_record("clock-exit", 0, 1, second) == "UNAVAILABLE"
    view = store.session(sid)
    assert view["current_decision"]["reason"] == "unsupported_clock_phase"
    assert view["forecast_availability"]["available_current_forecast"] is False
    assert count(store, "analysis_sessions") == 1
