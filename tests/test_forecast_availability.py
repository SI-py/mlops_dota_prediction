"""Read-only state-forecast presentation never rewrites decision history."""

from copy import deepcopy
from datetime import timedelta

import pytest

from dotapulse.contracts import utcnow
from dotapulse.storage import forecast_availability


def example():
    view = {
        "source_updated_at": (utcnow() - timedelta(seconds=30)).isoformat(),
        "source_age_s": 30,
        "analysis_session_id": "session",
        "model_release_id": "state",
        "model_kind": "live_score_logistic_v1",
        "patch_id": "61",
        "game_time_s": 300,
        "semantic_hash": "current",
        "data": {
            "game_mode": 22,
            "lobby_type": 7,
            "radiant_score": 0,
            "dire_score": 0,
            "players": [{"hero_id": i + 1, "team": int(i >= 5)} for i in range(10)],
        },
    }
    decision = {
        "prediction_status": "AVAILABLE",
        "probability_radiant": 0.0,
        "source_semantic_hash": "current",
        "source_updated_at": (utcnow() - timedelta(seconds=60)).isoformat(),
        "model_release_id": "state",
        "model_kind": "live_score_logistic_v1",
    }
    return view, decision


def test_fresh_same_semantic_heartbeat_keeps_zero_probability_current():
    view, decision = example()
    original = deepcopy(decision)
    status = forecast_availability(view, decision)
    assert status == {
        "scope": "live_state",
        "status": "current",
        "reason": None,
        "available_current_forecast": True,
        "can_forecast": True,
    }
    assert decision == original
    decision["source_semantic_hash"] = "older-score"
    assert forecast_availability(view, decision)["status"] == "pending"


@pytest.mark.parametrize(
    "change,status,reason",
    [
        (
            lambda x: x.update(outcome_status="CONFIRMED", present=False, source_age_s=1000),
            "completed",
            "forecast_closed",
        ),
        (lambda x: x.update(status="COMPLETED_CONFIRMED"), "completed", "forecast_closed"),
        (lambda x: x.update(present=False, source_age_s=1000), "source_missing", "MISSING"),
        (
            lambda x: x.update(source_age_s=181, eligibility_reason="unsupported_cohort"),
            "stale",
            "SOURCE_STALE",
        ),
        (lambda x: x["data"].update(game_mode=19), "not_supported", "unsupported_cohort"),
        (
            lambda x: x.update(model_kind="draft_residual_v2"),
            "not_supported",
            "state_model_not_bound",
        ),
        (
            lambda x: x.update(analysis_session_id=None),
            "not_supported",
            "analysis_session_not_started",
        ),
        (lambda x: x.update(game_time_s=2401), "not_supported", "unsupported_clock_phase"),
        (
            lambda x: x["data"].update(radiant_score=None),
            "not_supported",
            "missing_or_invalid_live_scores",
        ),
        (lambda x: x.update(source_age_s=None), "unknown", "source_freshness_unknown"),
        (lambda x: x.update(source_updated_at=None), "unknown", "invalid_source_timestamp"),
        (
            lambda x: x.update(source_updated_at="2026-01-01T00:00:00"),
            "unknown",
            "invalid_source_timestamp",
        ),
        (
            lambda x: x.update(source_updated_at=(utcnow() + timedelta(hours=1)).isoformat()),
            "unknown",
            "future_source_timestamp",
        ),
    ],
)
def test_priority_and_domain_reasons(change, status, reason):
    view, decision = example()
    change(view)
    result = forecast_availability(view, decision)
    assert (result["status"], result["reason"]) == (status, reason)
    assert result["available_current_forecast"] is False
    assert result["can_forecast"] is False


def test_pending_unavailable_and_legacy_match():
    view, decision = example()
    assert forecast_availability(view, None)["status"] == "pending"
    decision.update(
        prediction_status="UNAVAILABLE", reason="known_training_outcome", probability_radiant=None
    )
    assert forecast_availability(view, decision)["reason"] == "known_training_outcome"
    decision.update(prediction_status="AVAILABLE", probability_radiant=0.6)
    decision.pop("source_semantic_hash")
    assert forecast_availability(view, decision)["status"] == "pending"
    decision.update(
        source_updated_at=view["source_updated_at"],
        game_time_s=300,
        observed_state={"radiant_score": 0, "dire_score": 0},
    )
    assert forecast_availability(view, decision)["status"] == "current"
    decision["observed_state"]["radiant_score"] = 1
    assert forecast_availability(view, decision)["status"] == "pending"


@pytest.mark.integration
def test_catalog_lifecycle_freshness_order_and_no_outcome_label(monkeypatch, request):
    # Same isolated pulse_test setup; parent executes these serially.
    from test_storage import db, frame, ingest

    store, bundle = db.__wrapped__()
    older, newer = frame("catalog-older"), frame("catalog-newer")
    older["last_update_time"] -= 40
    events = ingest((store, bundle), [older, newer])
    rows = store.catalog()
    assert rows[0]["source_match_id"] == str(newer["match_id"])
    assert all(r["forecast_availability"]["reason"] == "state_model_not_bound" for r in rows)
    assert all(r["current_decision"] is None for r in rows)
    for index, event in enumerate(events):
        store.process_record("catalog-prior", 0, index, event["payload"])
    assert all(r["current_decision"] is None for r in store.catalog())
    sid = events[0]["payload"]["analysis_session_id"]
    with store.connect() as c:
        c.execute(
            "UPDATE analysis_sessions SET status='COMPLETED_CONFIRMED',outcome_status='CONFIRMED',forecast_closed_at=now() WHERE analysis_session_id=%s",
            (sid,),
        )
    row = next(r for r in store.catalog() if r["analysis_session_id"] == sid)
    assert row["status"] == "COMPLETED_CONFIRMED"
    assert row["forecast_availability"]["status"] == "completed"
    assert "radiant_win" not in row
    assert row["current_decision"] is None
    session = store.session(sid)
    assert session["forecast_availability"]["status"] == "completed"
