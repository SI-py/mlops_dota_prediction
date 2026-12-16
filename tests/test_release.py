"""Publication and serving integration on synthetic fixtures in pulse_test only."""

# ruff: noqa: F811 -- imported pytest fixtures intentionally share parameter names

import json
import time
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from dataclasses import replace
from datetime import timedelta
from threading import Event

import pytest
from fastapi.testclient import TestClient
from test_storage import db, frame, ingest  # noqa: F401
from test_training import fitted, resign  # noqa: F401

from dotapulse.api import create_app
from dotapulse.contracts import normalize_live, parse_time, utcnow
from dotapulse.features import build_meta_snapshot
from dotapulse.release import activate, current_champion, publish_meta, register_candidate
from dotapulse.storage import Storage

pytestmark = pytest.mark.integration


def meta(cutoff=None, mode="actual"):
    cutoff = cutoff or utcnow() - timedelta(seconds=1)
    return build_meta_snapshot(
        [],
        cutoff.timestamp(),
        "61",
        "b" * 64,
        availability_mode=mode,
        published_at=utcnow().isoformat(),
    )


def candidate(fitted_data, champion_id, eligible=False, label="fixture"):
    """Synthetic approval flags exercise control flow, never a quality claim."""
    output, source_report = fitted_data
    bundle = json.loads((output / "candidate_model.json").read_text())
    report = deepcopy(source_report)
    bundle["serving_gate"]["promotion_eligible"] = eligible
    bundle["serving_gate"]["reason"] = label
    bundle = resign(bundle)
    report["release_id"] = bundle["release_id"]
    report["serving_gate"] = deepcopy(bundle["serving_gate"])
    report["common_validation_comparison"]["champion_release_id"] = champion_id
    return bundle, report


def configure_calendar(storage, tmp_path, unknown=False):
    path = tmp_path / "calendar.json"
    path.write_text(
        json.dumps(
            {
                "calendar_hash": "b" * 64,
                "patches": [{"patch_id": "61", "start_time": 1}] if not unknown else [],
            }
        )
    )
    storage.settings = replace(storage.settings, calendar_path=str(path))


def latest_event(storage, mid):
    with storage.connect() as c:
        return c.execute(
            """SELECT payload FROM source_observations
            WHERE payload->'observation'->>'source_match_id'=%s
            ORDER BY session_seq DESC LIMIT 1""",
            (str(mid),),
        ).fetchone()["payload"]


def test_publish_meta_idempotent_actual_only(db):
    storage, _ = db
    snapshot = meta()
    first = publish_meta(storage, snapshot)
    retry = build_meta_snapshot(
        [],
        parse_time(snapshot["cutoff"]).timestamp(),
        "61",
        "b" * 64,
        published_at=utcnow().isoformat(),
    )
    assert publish_meta(storage, retry) == first
    with storage.connect() as c:
        assert c.execute("SELECT count(*) AS n FROM meta_snapshots").fetchone()["n"] == 1
    with pytest.raises(ValueError, match="reconstructed"):
        publish_meta(storage, meta(mode="reconstructed"))


@pytest.mark.parametrize("kind", ["meta", "model"])
def test_publication_waits_for_admission_identity_lock(db, fitted, kind):
    storage, bootstrap = db
    entered = Event()
    bundle, report = candidate(fitted, bootstrap.release_id, True)
    register_candidate(storage, bundle, report)

    def publish():
        entered.set()
        if kind == "meta":
            return publish_meta(storage, meta())
        return activate(storage, bundle["release_id"], bootstrap.release_id)

    with ThreadPoolExecutor(max_workers=1) as pool:
        with storage.connect() as c:
            c.execute("SELECT pg_advisory_xact_lock(81001)")
            future = pool.submit(publish)
            assert entered.wait(2)
            deadline = time.monotonic() + 5
            waiting = False
            while time.monotonic() < deadline:
                waiting = bool(
                    c.execute(
                        "SELECT 1 FROM pg_locks WHERE locktype='advisory' AND objid=81001 AND NOT granted"
                    ).fetchone()
                )
                if waiting:
                    break
                time.sleep(0.01)
            assert waiting and not future.done()
            sid = storage._admit(
                c, normalize_live(frame("publication-lock"), utcnow()), "LIVE_POLL", bootstrap, None
            )
            binding = c.execute(
                "SELECT binding_created_at FROM analysis_sessions WHERE analysis_session_id=%s",
                (sid,),
            ).fetchone()["binding_created_at"]
        published = future.result(timeout=5)
    if kind == "meta":
        assert parse_time(published["published_at"]) > binding
    else:
        with storage.connect() as c:
            assert (
                c.execute("SELECT activated_at FROM model_default").fetchone()["activated_at"]
                > binding
            )
        assert published["release_id"] != bootstrap.release_id
    assert storage.session(sid)["model_release_id"] == bootstrap.release_id
    assert storage.session(sid)["meta_snapshot_id"] is None


def test_blocked_candidate_and_cas_do_not_change_default(db, fitted):
    storage, bootstrap = db
    bundle, report = candidate(fitted, bootstrap.release_id)
    assert register_candidate(storage, bundle, report)["promoted"] is False
    assert register_candidate(storage, bundle, report)["registered"] is True
    with pytest.raises(ValueError, match="promotion gates"):
        activate(storage, bundle["release_id"], bootstrap.release_id)
    with pytest.raises(ValueError, match="compare-and-swap"):
        activate(storage, bundle["release_id"], "stale-champion")
    assert current_champion(storage)["release_id"] == bootstrap.release_id


def test_eligible_activation_and_later_meta_leave_existing_session_pins(db, fitted, tmp_path):
    storage, bootstrap = db
    configure_calendar(storage, tmp_path)
    old_raw = frame("old-prior-session")
    ingest(db, [old_raw])
    old_event = latest_event(storage, old_raw["match_id"])
    first_meta = publish_meta(storage, meta())
    bundle, report = candidate(fitted, bootstrap.release_id, True, "first")
    register_candidate(storage, bundle, report)
    approved = activate(storage, bundle["release_id"], bootstrap.release_id)["release_id"]
    assert approved != bundle["release_id"]  # approval creates an immutable serving release
    middle_raw = frame("first-draft-session")
    ingest(db, [middle_raw])
    middle = latest_event(storage, middle_raw["match_id"])
    assert middle["model_release_id"] == approved
    assert middle["meta_snapshot_id"] == first_meta["snapshot_id"]
    newer_meta = publish_meta(storage, meta(utcnow()))
    next_bundle, next_report = candidate(fitted, approved, True, "second")
    register_candidate(storage, next_bundle, next_report)
    next_approved = activate(storage, next_bundle["release_id"], approved)["release_id"]
    new_raw = frame("second-draft-session")
    ingest(db, [new_raw])
    newest = latest_event(storage, new_raw["match_id"])
    assert newest["model_release_id"] == next_approved
    assert newest["meta_snapshot_id"] == newer_meta["snapshot_id"]
    # Resume both existing sessions after the default changed.
    ingest(db, [frame("old-prior-session", 1), frame("first-draft-session", 1)])
    assert (
        storage.session(old_event["analysis_session_id"])["model_release_id"]
        == bootstrap.release_id
    )
    pinned = storage.session(middle["analysis_session_id"])
    assert pinned["model_release_id"] == approved
    assert pinned["meta_snapshot_id"] == first_meta["snapshot_id"]


@pytest.mark.parametrize(
    "unknown,expected", [(True, "FALLBACK_UNKNOWN_PATCH"), (False, "FALLBACK_META_UNAVAILABLE")]
)
def test_draft_binding_falls_back_when_patch_or_meta_missing(
    db, fitted, tmp_path, unknown, expected
):
    storage, bootstrap = db
    configure_calendar(storage, tmp_path, unknown)
    bundle, report = candidate(fitted, bootstrap.release_id, True)
    register_candidate(storage, bundle, report)
    activate(storage, bundle["release_id"], bootstrap.release_id)
    raw = frame("fallback")
    ingest(db, [raw])
    event = latest_event(storage, raw["match_id"])
    session = storage.session(event["analysis_session_id"])
    assert session["model_release_id"] == bootstrap.release_id
    assert session["meta_snapshot_id"] is None
    assert session["binding_policy"] == expected


def test_known_batch_outcome_closes_active_queued_and_prevents_new_admission(db):
    storage, _ = db
    raw = frame("completed")
    ingest(db, [raw])
    event = latest_event(storage, raw["match_id"])
    with storage.connect() as c:
        Storage.record_batch_outcome(
            c, {"match_id": raw["match_id"], "radiant_win": True}, "a" * 64
        )
    storage.process_record("release-test", 0, 0, event)
    session = storage.session(event["analysis_session_id"])
    assert session["forecast_closed_at"] is not None
    assert session["current_decision"]["reason"] == "SKIPPED_AFTER_TRUTH"
    assert session["current_decision"]["probability_radiant"] is None
    changed = frame("completed", 1)
    changed["lobby_id"] = str(int(changed["lobby_id"]) + 1)
    ingest(db, [changed])
    with storage.connect() as c:
        assert c.execute("SELECT count(*) AS n FROM analysis_sessions").fetchone()["n"] == 1
        assert c.execute("SELECT count(*) AS n FROM source_observations").fetchone()["n"] == 1


def test_corrected_outcome_updates_api_truth_and_preserves_ledger(db):
    storage, _ = db
    raw = frame("corrected-truth")
    ingest(db, [raw])
    event = latest_event(storage, raw["match_id"])
    for winner, digest in [(True, "a" * 64), (False, "b" * 64), (False, "b" * 64)]:
        with storage.connect() as c:
            Storage.record_batch_outcome(
                c, {"match_id": raw["match_id"], "radiant_win": winner}, digest
            )
    with TestClient(create_app(storage)) as client:
        response = client.get("/v1/analysis-sessions/" + event["analysis_session_id"])
    assert response.status_code == 200
    assert response.json()["radiant_win"] is False
    with storage.connect() as c:
        ledger = c.execute(
            "SELECT radiant_win,source_hash FROM match_outcome_revisions ORDER BY id"
        ).fetchall()
        assert [(r["radiant_win"], r["source_hash"]) for r in ledger] == [
            (True, "a" * 64),
            (False, "b" * 64),
        ]
        assert (
            c.execute(
                "SELECT count(*) AS n FROM quarantine WHERE reason='BATCH_OUTCOME_CORRECTION'"
            ).fetchone()["n"]
            == 1
        )
