"""Durable on-demand tests on isolated pulse_test; never real production evidence."""

import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from threading import Barrier
from unittest.mock import patch

import psycopg
import pytest
from psycopg.types.json import Jsonb
from test_live_analysis_runs import activate, state_model
from test_storage import db, frame  # noqa: F401

from dotapulse.contracts import canonical_hash, parse_time, utcnow
from dotapulse.model import ModelBundle
from dotapulse.on_demand import ARCHIVED, CURRENT, candidates, get_job, process_next, request_job

pytestmark = pytest.mark.integration


def count(store, table):
    with store.connect() as c:
        return c.execute("SELECT count(*) n FROM " + table).fetchone()["n"]


def archive(db, *, name="saved-real-fixture", mutate=None, model=None, provider="opendota"):  # noqa: F811
    store, fallback = db
    activate(store, model or state_model())
    at = parse_time("2026-12-09T12:00:00+00:00")
    raw = frame(name)
    raw.update(
        game_time=336, radiant_score=8, dire_score=5, last_update_time=int(at.timestamp()) - 10
    )
    if mutate:
        mutate(raw)
    receipt_id = store.save_receipt(json.dumps([raw]), received_at=at, source_provider=provider)
    store.process_receipts(fallback)
    return raw, receipt_id


def queued_current(db, name="current-fixture", *, provider="opendota"):  # noqa: F811
    store, fallback = db
    activate(store, state_model())
    raw = frame(name)
    raw.update(game_time=336, radiant_score=8, dire_score=5)
    store.save_receipt(json.dumps([raw]), source_provider=provider)
    store.process_receipts(fallback)
    available = candidates(store)["items"]
    assert len(available) == 1 and available[0]["purpose"] == CURRENT
    job = request_job(store, available[0]["candidate_id"])
    return raw, job


def test_get_never_predicts_and_archive_post_is_durable_idempotent(db):  # noqa: F811
    store, fallback = db
    raw, receipt_id = archive(db)
    before = {
        name: count(store, name)
        for name in (
            "analysis_sessions",
            "decisions",
            "outbox",
            "source_observations",
            "match_outcomes",
        )
    }
    with patch.object(
        ModelBundle, "predict", side_effect=AssertionError("GET/POST must not predict")
    ):
        first = candidates(store)
        assert len(first["items"]) == 1
        item = first["items"][0]
        assert item["processing_state"] is None
        assert item["purpose"] == ARCHIVED
        assert item["source_mode"] == "LIVE_POLL"
        assert "source_mode" not in item["snapshot"]
        assert item["source_match_id"] == str(raw["match_id"])
        assert item["provenance"]["receipt_id"] == receipt_id
        assert count(store, "on_demand_jobs") == 0
        job = request_job(store, item["candidate_id"])
        assert job["status"] == "QUEUED" and job["result"] is None
        assert job["snapshot"]["source_mode"] == "LIVE_POLL"
        with store.connect() as c:
            assert (
                "source_mode"
                not in c.execute("SELECT snapshot FROM on_demand_jobs").fetchone()["snapshot"]
            )
        assert request_job(store, item["candidate_id"]) == job
        assert get_job(store, item["job_id"]) == job
        assert candidates(store)["items"][0]["processing_state"] == "QUEUED"
    ready = process_next(store, fallback)
    assert ready["job_id"] == job["job_id"]
    assert ready["status"] == "SUCCEEDED"
    result = ready["result"]
    assert result["prediction_status"] == "AVAILABLE"
    assert 0 < result["probability_radiant"] < 1
    assert result["forecast_origin"] == ARCHIVED
    assert result["current_forecast"] is result["quality_claim_permitted"] is False
    assert result["game_time_s"] == raw["game_time"]
    assert result["source_updated_at"] == job["snapshot"]["source_updated_at"]
    assert result["observed_state"] == {"radiant_score": 8, "dire_score": 5}
    assert process_next(store, fallback) is None
    assert get_job(store, job["job_id"])["result"] == result
    assert request_job(store, job["job_id"])["result"] == result
    assert {name: count(store, name) for name in before} == before
    assert count(store, "on_demand_jobs") == 1


def test_candidate_changes_but_existing_job_pin_survives_default_and_catalog_changes(db):  # noqa: F811
    store, fallback = db
    archive(db)
    item = candidates(store)["items"][0]
    job = request_job(store, item["candidate_id"])
    with store.connect() as c:
        c.execute("DELETE FROM catalog")
    activate(store, fallback)
    assert candidates(store)["items"] == []
    assert request_job(store, item["candidate_id"]) == job
    ready = process_next(store, fallback)
    assert ready["status"] == "SUCCEEDED"
    assert ready["model_release_id"] == item["model_release_id"]


def test_changed_candidate_before_post_is_rejected_without_job(db):  # noqa: F811
    store, fallback = db
    archive(db)
    item = candidates(store)["items"][0]
    activate(store, fallback)
    with pytest.raises(ValueError, match="candidate_changed"):
        request_job(store, item["candidate_id"])
    assert count(store, "on_demand_jobs") == 0


@pytest.mark.parametrize(
    "bad", ["protected", "future", "roster", "score", "clock", "training", "receipt", "hash"]
)
def test_source_and_training_gates_exclude_candidates(db, bad):  # noqa: F811
    store, _fallback = db
    model = state_model()
    if bad == "training":
        body = model.to_dict()
        hashes = sorted([*body["training_match_id_hashes"][1:], canonical_hash("1")])
        body.update(training_match_id_hashes=hashes, known_outcome_match_id_hashes=hashes)
        body.pop("release_id")
        body.pop("checksum")
        body["release_id"] = "live-state-" + canonical_hash(body)
        model = ModelBundle.from_dict({**body, "checksum": canonical_hash(body)})

    def mutate(raw):
        if bad == "roster":
            raw["players"].pop()
        if bad == "score":
            raw["radiant_score"] = None
        if bad == "clock":
            raw["game_time"] = 2401
        if bad == "training":
            raw["match_id"] = "1"

    _raw, receipt_id = archive(db, mutate=mutate, model=model)
    with store.connect() as c:
        if bad == "protected":
            c.execute(
                "UPDATE catalog SET snapshot=jsonb_set(snapshot,'{received_at}',%s)",
                (Jsonb("2026-12-10T01:00:00+00:00"),),
            )
        if bad == "future":
            c.execute(
                "UPDATE catalog SET snapshot=jsonb_set(snapshot,'{received_at}',%s)",
                (Jsonb("2026-12-09T00:00:00+00:00"),),
            )
        if bad == "receipt":
            c.execute("UPDATE raw_receipts SET raw_body='[]' WHERE id=%s", (receipt_id,))
        if bad == "hash":
            c.execute(
                "UPDATE catalog SET snapshot=jsonb_set(snapshot,'{semantic_hash}',%s)",
                (Jsonb("f" * 64),),
            )
    assert candidates(store)["items"] == []
    assert count(store, "on_demand_jobs") == 0


def test_worker_rechecks_receipt_and_does_not_predict_tampered_snapshot(db):  # noqa: F811
    store, fallback = db
    _, receipt_id = archive(db)
    item = candidates(store)["items"][0]
    request_job(store, item["candidate_id"])
    with store.connect() as c:
        c.execute("UPDATE raw_receipts SET raw_body='[]' WHERE id=%s", (receipt_id,))
    with patch.object(
        ModelBundle, "predict", side_effect=AssertionError("no prediction on tamper")
    ):
        job = process_next(store, fallback)
    assert job["status"] == "UNAVAILABLE"
    assert job["reason"] == "raw_receipt_provenance_mismatch"
    assert count(store, "decisions") == 0


def test_jobs_enforce_input_and_terminal_immutability(db):  # noqa: F811
    store, fallback = db
    archive(db)
    item = candidates(store)["items"][0]
    job = request_job(store, item["candidate_id"])
    with pytest.raises(psycopg.Error, match="immutable"), store.connect() as c:
        c.execute(
            "UPDATE on_demand_jobs SET model_checksum='fake' WHERE job_id=%s", (job["job_id"],)
        )
    process_next(store, fallback)
    with pytest.raises(psycopg.Error, match="immutable"), store.connect() as c:
        c.execute("UPDATE on_demand_jobs SET status='QUEUED' WHERE job_id=%s", (job["job_id"],))


def test_crash_recovers_same_job_with_bounded_attempts(db):  # noqa: F811
    store, fallback = db
    archive(db)
    item = candidates(store)["items"][0]
    queued = request_job(store, item["candidate_id"])
    with (
        patch.object(ModelBundle, "predict", side_effect=RuntimeError("crash")),
        pytest.raises(RuntimeError, match="crash"),
    ):
        process_next(store, fallback)
    running = get_job(store, queued["job_id"])
    assert running["status"] == "RUNNING" and running["attempts"] == 1
    assert process_next(store, fallback) is None
    with store.connect() as c:
        c.execute("UPDATE on_demand_jobs SET lease_until=clock_timestamp()-interval '1 second'")
    ready = process_next(store, fallback)
    assert ready["status"] == "SUCCEEDED" and ready["attempts"] == 2
    assert ready["job_id"] == queued["job_id"]
    assert count(store, "on_demand_jobs") == 1


@pytest.mark.parametrize("provider", ["opendota", "steam"])
def test_current_waits_for_normal_decision_and_get_hides_stale_result(db, provider):  # noqa: F811
    store, fallback = db
    _, job = queued_current(db, provider=provider)
    assert count(store, "decisions") == 0
    before_events = count(store, "source_observations")
    with patch.object(
        ModelBundle, "predict", side_effect=AssertionError("CURRENT must not shortcut scorer")
    ):
        waiting = process_next(store, fallback)
    assert waiting["status"] == "WAITING_LIVE"
    assert count(store, "source_observations") == before_events == 1
    with store.connect() as c:
        event = c.execute("SELECT payload FROM source_observations").fetchone()["payload"]
    assert store.process_record("on-demand-current", 0, 0, event) == "AVAILABLE"
    with store.connect() as c:
        c.execute("UPDATE on_demand_jobs SET next_check_at=clock_timestamp()")
    ready = process_next(store, fallback)
    assert ready["status"] == "SUCCEEDED"
    assert ready["result"]["current_forecast"] is True
    assert ready["source_provider"] == ready["result"]["source_provider"] == provider
    assert ready["forecast_availability"]["available_current_forecast"] is True
    with store.connect() as c:
        old = utcnow() - timedelta(seconds=181)
        c.execute(
            "UPDATE analysis_sessions SET source_updated_at=%s,snapshot=jsonb_set(snapshot,'{source_updated_at}',%s)",
            (old, Jsonb(old.isoformat())),
        )
    stale = get_job(store, job["job_id"])
    assert stale["status"] == "SUCCEEDED"  # Stored result is immutable, current view is not.
    assert stale["result"] is None
    assert stale["forecast_availability"]["status"] == "stale"
    assert count(store, "decisions") == 1


@pytest.mark.parametrize("bad", ["stale", "closed", "activation", "superseded"])
def test_current_rechecks_mutable_live_conditions_before_admission(db, bad, monkeypatch):  # noqa: F811
    store, fallback = db
    _, _job = queued_current(db, name="live-block-" + bad)
    before = count(store, "source_observations")
    if bad == "stale":
        monkeypatch.setattr("dotapulse.on_demand.utcnow", lambda: utcnow() + timedelta(seconds=181))
    if bad == "activation":
        activate(store, state_model())  # same release, new revision still invalidates CURRENT
    with store.connect() as c:
        if bad == "closed":
            c.execute(
                "UPDATE analysis_sessions SET status='STOPPED',forecast_closed_at=clock_timestamp()"
            )
        if bad == "superseded":
            c.execute("UPDATE catalog SET present=false")
    result = process_next(store, fallback)
    assert result["status"] == "UNAVAILABLE"
    assert result["result"] is None
    assert count(store, "source_observations") == before


def test_request_limit_counts_pending_but_duplicate_still_returns_same_job(db, monkeypatch):  # noqa: F811
    store, _ = db
    archive(db, name="capacity-one")
    archive(db, name="capacity-two")
    items = candidates(store)["items"]
    assert len(items) == 2
    monkeypatch.setattr("dotapulse.on_demand.MAX_PENDING", 1)
    first = request_job(store, items[0]["candidate_id"])
    assert request_job(store, first["job_id"])["job_id"] == first["job_id"]
    with pytest.raises(ValueError, match="capacity_exceeded"):
        request_job(store, items[1]["candidate_id"])
    assert count(store, "on_demand_jobs") == 1


@pytest.mark.parametrize(
    "reason", ["SOURCE_CONFLICT", "CLOCK_REGRESSION", "FUTURE_SOURCE_TIMESTAMP"]
)
def test_current_does_not_clear_new_catalog_quarantine_flags(db, reason):  # noqa: F811
    store, fallback = db
    queued_current(db, name="dq-" + reason)
    before = count(store, "source_observations")
    with store.connect() as c:
        c.execute("UPDATE catalog SET eligibility_reason=%s", (reason,))
    result = process_next(store, fallback)
    assert result["status"] == "UNAVAILABLE"
    assert result["reason"] == reason
    with store.connect() as c:
        assert (
            c.execute("SELECT eligibility_reason FROM catalog").fetchone()["eligibility_reason"]
            == reason
        )
    assert count(store, "source_observations") == before


@pytest.mark.parametrize("provider", ["opendota", "steam"])
def test_waiting_live_job_does_not_starve_queued_archive(db, provider):  # noqa: F811
    store, fallback = db
    live_row, _ = queued_current(db, provider=provider)
    assert process_next(store, fallback)["status"] == "WAITING_LIVE"
    old_row, _ = archive(db, provider=provider)
    cards = {r["source_match_id"]: r for r in store.catalog()}
    assert cards[str(live_row["match_id"])]["present_providers"] == [provider]
    assert not cards[str(old_row["match_id"])]["present"]
    with store.connect() as c:
        assert store.live_tracking_ids(c) == {str(live_row["match_id"])}
    item = next(row for row in candidates(store)["items"] if row["purpose"] == ARCHIVED)
    queued = request_job(store, item["candidate_id"])
    # Make the previously waiting job eligible, but due after the new archive job.
    with store.connect() as c:
        c.execute(
            "UPDATE on_demand_jobs SET next_check_at=clock_timestamp()-interval '1 second' WHERE status='WAITING_LIVE'"
        )
        c.execute(
            "UPDATE on_demand_jobs SET next_check_at=clock_timestamp()-interval '2 seconds' WHERE status='QUEUED'"
        )
    ready = process_next(store, fallback)
    assert ready["job_id"] == queued["job_id"]
    assert ready["status"] == "SUCCEEDED"
    assert ready["source_provider"] == ready["result"]["source_provider"] == provider
    assert ready["result"]["current_forecast"] is False


def test_concurrent_posts_create_one_job(db):  # noqa: F811
    from concurrent.futures import ThreadPoolExecutor

    store, _fallback = db
    archive(db)
    item = candidates(store)["items"][0]
    with ThreadPoolExecutor(max_workers=2) as pool:
        jobs = list(pool.map(lambda _: request_job(store, item["candidate_id"]), range(2)))
    assert jobs[0]["job_id"] == jobs[1]["job_id"] == item["candidate_id"]
    assert count(store, "on_demand_jobs") == 1


def test_same_source_observation_new_receipt_keeps_original_job_input(db):  # noqa: F811
    store, fallback = db
    raw, _receipt = archive(db)
    item = candidates(store)["items"][0]
    job = request_job(store, item["candidate_id"])
    later_receipt = parse_time(job["snapshot"]["received_at"]) + timedelta(seconds=60)
    store.save_receipt(json.dumps([raw]), received_at=later_receipt)
    store.process_receipts(fallback)
    again = candidates(store)["items"][0]
    assert again["received_at"] != item["received_at"]
    assert again["candidate_id"] == item["candidate_id"]
    assert request_job(store, again["candidate_id"])["snapshot"] == job["snapshot"]
    assert process_next(store, fallback)["status"] == "SUCCEEDED"
    assert count(store, "on_demand_jobs") == 1


def test_three_worker_crashes_exhaust_the_same_job(db):  # noqa: F811
    store, fallback = db
    archive(db)
    item = candidates(store)["items"][0]
    job = request_job(store, item["candidate_id"])
    for _ in range(3):
        with (
            patch.object(ModelBundle, "predict", side_effect=RuntimeError("crash")),
            pytest.raises(RuntimeError, match="crash"),
        ):
            process_next(store, fallback)
        with store.connect() as c:
            c.execute("UPDATE on_demand_jobs SET lease_until=clock_timestamp()-interval '1 second'")
    failed = process_next(store, fallback)
    assert failed["job_id"] == job["job_id"]
    assert failed["status"] == "FAILED" and failed["attempts"] == 3
    assert failed["reason"] == "worker_attempts_exhausted"
    assert failed["result"] is None
    assert process_next(store, fallback) is None


def test_concurrent_current_requests_share_last_slot_and_collector_honors_it(db):  # noqa: F811
    store, fallback = db
    activate(store, state_model())
    store.settings = replace(store.settings, max_live_matches=1)
    raw = [frame(f"slot-{i}") for i in range(3)]
    def poll(rows):
        store.save_receipt(json.dumps(rows))
        store.process_receipts(fallback)
    poll(raw)
    visible = candidates(store)["items"]
    assert len(visible) == 1
    # A browser can still hold a candidate fetched before the last slot filled.
    store.settings = replace(store.settings, max_live_matches=5)
    items = candidates(store)["items"]
    store.settings = replace(store.settings, max_live_matches=1)
    with store.connect() as c:
        tracked = store.live_tracking_ids(c)
    assert len(tracked) == 1
    waiting = [i for i in items if i["source_match_id"] not in tracked]
    assert len(waiting) == 2
    with pytest.raises(ValueError, match="live_tracking_capacity"):
        request_job(store, waiting[0]["candidate_id"])
    # Finishing the active match frees its slot before the next collector tick.
    with store.connect() as c:
        c.execute("UPDATE analysis_sessions SET status='STOPPED'")
    barrier = Barrier(2)
    def submit(item):
        barrier.wait()
        try:
            return request_job(store, item["candidate_id"])
        except ValueError as exc:
            return str(exc)
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(submit, waiting))
    assert results.count("live_tracking_capacity") == 1
    winner = next(r for r in results if isinstance(r, dict))
    assert request_job(store, winner["job_id"])["job_id"] == winner["job_id"]
    poll(raw)
    assert store.system_status()["live_tracking"] == {"active_matches": 1, "max_matches": 1}
    with store.connect() as c:
        assert store.live_tracking_ids(c) == {winner["source_match_id"]}
    assert count(store, "source_observations") == 2


def test_tracking_releases_missing_and_expired_and_clamps_existing_limit(db):  # noqa: F811
    store, fallback = db
    raw = [frame(f"clamp-{i}") for i in range(6)]
    def poll(rows):
        store.save_receipt(json.dumps(rows))
        store.process_receipts(fallback)
    poll(raw)
    assert store.system_status()["live_tracking"] == {"active_matches": 5, "max_matches": 5}
    store.settings = replace(store.settings, max_live_matches=2)
    with store.connect() as c:
        retained = store.live_tracking_ids(c)
    assert len(retained) == 2
    for row in store.catalog():
        if row["source_match_id"] not in retained and row["analysis_session_id"]:
            assert row["eligibility_reason"] == "CAPACITY_LIMITED"
            assert store.session(row["analysis_session_id"])["eligibility_reason"] == "CAPACITY_LIMITED"
    poll(raw)
    with store.connect() as c:
        assert store.live_tracking_ids(c) == retained
        assert c.execute("SELECT count(*) n FROM live_tracking").fetchone()["n"] == 2
    replacement = frame("replacement")
    poll([replacement])
    with store.connect() as c:
        assert store.live_tracking_ids(c) == {str(replacement["match_id"])}
        c.execute("UPDATE live_tracking SET source_updated_at=now()-interval '10 minutes'")
    assert store.system_status()["live_tracking"]["active_matches"] == 0
    alias = {**replacement, "lobby_id": str(int(replacement["lobby_id"]) + 1)}
    poll([replacement, alias])
    assert store.system_status()["live_tracking"]["active_matches"] == 1


def test_tracking_migration_only_seeds_active_games_once(db):  # noqa: F811
    store, fallback = db
    raw = [frame(f"before-slots-{i}") for i in range(4)]
    store.save_receipt(json.dumps(raw))
    store.process_receipts(fallback)
    store.settings = replace(store.settings, max_live_matches=2)
    with store.connect() as c:
        c.execute("DELETE FROM schema_versions WHERE version=2")
        c.execute("DROP TABLE live_tracking")
    store.initialize(fallback)
    with store.connect() as c:
        active = store.live_tracking_ids(c)
        assert len(active) == 2
        c.execute("DELETE FROM live_tracking WHERE source_match_id=%s", (min(active),))
    store.initialize(fallback)
    assert store.system_status()["live_tracking"] == {"active_matches": 1, "max_matches": 2}
