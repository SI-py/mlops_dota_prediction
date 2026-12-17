"""Publication and acquisition failure semantics against an isolated PostgreSQL."""

import copy
import hashlib
import json
from datetime import timedelta

import pytest
from test_storage import db as db  # noqa: PLC0414 - explicit pytest fixture re-export
from test_storage import frame, ingest

from dotapulse import live_evidence_collection
from dotapulse.audit import atomic_json
from dotapulse.contracts import canonical_hash, utcnow
from dotapulse.live_mart import build_live_mart
from dotapulse.live_mart_job import LiveMartJob, builder_inputs, checked_json, snapshot_inputs

pytestmark = pytest.mark.integration


def completed(raw, winner=True):
    return {
        "match_id": raw["match_id"],
        "duration": 3000,
        "radiant_win": winner,
        "start_time": int(utcnow().timestamp()) - 3000,
        "game_mode": 22,
        "lobby_type": 7,
        "players": [
            {"hero_id": p["hero_id"], "player_slot": p["team"] * 128 + p["team_slot"] - 1}
            for p in raw["players"]
        ],
    }


def confirmed(db):
    storage, _ = db
    raw = frame("mart")
    ingest(db, [raw])
    assert storage.finalize_outcome(raw["match_id"], raw_body=json.dumps(completed(raw)).encode())
    return storage, raw


def test_real_join_has_allowlisted_features_and_repeatable_export(db, tmp_path):
    storage, _ = confirmed(db)
    job = LiveMartJob("first", storage, tmp_path)
    first = job.prepare()
    result = job.execute()
    assert result["rows"] == result["report"]["independent_matches"] == 1
    assert result["report"]["training_ready"] is False
    output = tmp_path / "datasets" / result["dataset_id"]
    rows = json.loads((output / "rows.json").read_text())
    assert rows[0]["sample_weight"] == 1
    assert rows[0]["provenance"]["outcome_revision_id"] is not None
    assert rows[0]["provenance"]["evidence_receipt_id"]
    assert not {"radiant_win", "duration", "account_id", "start_time"} & rows[0]["features"].keys()
    frozen = (job.folder / "snapshot.json").read_bytes()
    ingest(db, [frame("a_new_game")])
    assert job.prepare() == first
    assert job.execute() == result
    assert (job.folder / "snapshot.json").read_bytes() == frozen


def test_late_labels_and_correction_create_new_dataset_without_rewriting_history(db, tmp_path):
    storage, _ = db
    raw = frame("late")
    ingest(db, [raw])
    pending = LiveMartJob("pending", storage, tmp_path)
    pending.prepare()
    assert pending.execute()["rows"] == 0
    storage.finalize_outcome(raw["match_id"], raw_body=json.dumps(completed(raw)).encode())
    first = LiveMartJob("confirmed", storage, tmp_path)
    first.prepare()
    initial = first.execute()
    path = tmp_path / "datasets" / initial["dataset_id"] / "rows.json"
    frozen = path.read_bytes()
    with storage.connect() as c:
        storage.record_batch_outcome(
            c, {"match_id": raw["match_id"], "radiant_win": False}, "corrected"
        )
    conflict = LiveMartJob("conflicting_evidence", storage, tmp_path)
    conflict.prepare()
    rejected = conflict.execute()
    assert rejected["rows"] == 0
    assert rejected["report"]["rejection_reasons"] == {"evidence_winner_mismatch": 1}
    storage.finalize_outcome(raw["match_id"], raw_body=json.dumps(completed(raw, False)).encode())
    revised = LiveMartJob("reconciled", storage, tmp_path)
    revised.prepare()
    current = revised.execute()
    assert current["rows"] == 1 and current["dataset_id"] != initial["dataset_id"]
    values = json.loads((tmp_path / "datasets" / current["dataset_id"] / "rows.json").read_text())
    assert values[0]["label"]["radiant_win"] is False
    assert path.read_bytes() == frozen
    assert first.execute() == initial
    assert checked_json(tmp_path / "latest.json")["dataset_id"] == current["dataset_id"]


def test_input_and_published_corruption_fail_closed(db, tmp_path):
    storage, _ = confirmed(db)
    job = LiveMartJob("checksums", storage, tmp_path)
    job.prepare()
    published = job.execute()
    output = tmp_path / "datasets" / published["dataset_id"]
    (output / "rows.json").write_text("[]")
    with pytest.raises(ValueError, match="published artifact checksum"):
        job.execute()
    (job.folder / "snapshot.json").write_text("{}")
    with pytest.raises(ValueError, match="snapshot checksum"):
        job.prepare()


def test_outcome_raw_and_normalization_verified_again_after_pinning(db):
    storage, _ = confirmed(db)
    snapshot = snapshot_inputs(storage, None)
    assert builder_inputs(snapshot)["evidence"]
    corrupt = copy.deepcopy(snapshot)
    corrupt["evidence"][0]["duration"] += 1
    with pytest.raises(ValueError, match="evidence/raw mismatch"):
        builder_inputs(corrupt)
    corrupt = copy.deepcopy(snapshot)
    corrupt["evidence_receipts"][0]["raw_sha256"] = "0" * 64
    with pytest.raises(ValueError, match="raw checksum"):
        builder_inputs(corrupt)


def test_actual_and_historical_admission_are_distinct_without_fabrication(db, tmp_path):
    storage, _ = db
    raw = frame("historical")
    event = ingest(db, [raw])[0]["payload"]
    assert storage.process_record("mart-test", 0, 0, event) == "AVAILABLE"
    with storage.connect() as c:
        c.execute("UPDATE source_observations SET admitted_at=NULL")
    storage.finalize_outcome(raw["match_id"], raw_body=json.dumps(completed(raw)).encode())
    job = LiveMartJob("historical", storage, tmp_path)
    job.prepare()
    result = job.execute()
    assert result["rows"] == 1
    row = json.loads((tmp_path / "datasets" / result["dataset_id"] / "rows.json").read_text())[0]
    assert row["provenance"]["admitted_at"] is None
    assert row["provenance"]["admission_mode"] == "verified_decision_upper_bound"


def test_backfill_commits_attempt_before_get_and_does_not_repeat_success(db, monkeypatch):
    storage, _ = db
    raw = frame("backfill")
    ingest(db, [raw])
    storage.finalize_outcome(raw["match_id"], completed(raw))
    calls = []

    def fake_fetch(store, path, *, raw_bytes=False):
        assert raw_bytes and path == "/matches/" + str(raw["match_id"])
        with store.connect() as c:
            assert (
                c.execute("SELECT count(*) AS n FROM live_evidence_attempts").fetchone()["n"] == 1
            )
        calls.append(path)
        return json.dumps(completed(raw)).encode()

    monkeypatch.setattr(live_evidence_collection, "fetch", fake_fetch)
    assert live_evidence_collection.collect(storage, 2)["confirmed"] == 1
    assert live_evidence_collection.collect(storage, 2)["attempted"] == 0
    assert len(calls) == 1


def test_budget_exhaustion_is_counted_and_acquisition_is_bounded(db, monkeypatch):
    storage, _ = db
    raw = frame("budget")
    ingest(db, [raw])
    storage.finalize_outcome(raw["match_id"], completed(raw))

    def unavailable(*args, **kwargs):
        raise RuntimeError("SOURCE_BUDGET_EXHAUSTED")

    monkeypatch.setattr(live_evidence_collection, "fetch", unavailable)
    result = live_evidence_collection.collect(storage, 2)
    assert result["status"] == "source_budget_exhausted" and result["attempted"] == 1
    assert live_evidence_collection.collect(storage, 2)["attempted"] == 0
    assert live_evidence_collection.collect(storage, 2, enabled=False)["status"] == "disabled"
    with pytest.raises(ValueError, match="limit"):
        live_evidence_collection.collect(storage, 31)


def test_stage4_reuse_is_idempotent_and_does_not_backdate_availability(db, tmp_path):
    storage, _ = db
    raw = frame("import")
    ingest(db, [raw])
    observed = utcnow().isoformat()
    body = json.dumps(completed(raw)).encode()
    digest = hashlib.sha256(body).hexdigest()
    path = tmp_path / "raw.json"
    path.write_bytes(body)
    atomic_json(
        tmp_path / "detail_manifest.json",
        [
            {
                "success": True,
                "match_id": str(raw["match_id"]),
                "method": "GET",
                "endpoint": "matches/" + str(raw["match_id"]),
                "raw_file": "raw.json",
                "sha256": digest,
                "received_at": observed,
            }
        ],
    )
    assert live_evidence_collection.import_stage4(storage, tmp_path)["imported"] == 1
    assert live_evidence_collection.import_stage4(storage, tmp_path)["already_captured"] == 1
    with storage.connect() as c:
        row = c.execute(
            "SELECT e.available_at,r.observed_at FROM outcome_evidence_revisions e JOIN outcome_raw_receipts r USING(receipt_id)"
        ).fetchone()
        assert row["available_at"] > row["observed_at"]


def test_code_identity_change_never_silently_refreshes_pinned_input(db, tmp_path, monkeypatch):
    from dotapulse import live_mart_job

    storage, _ = confirmed(db)
    job = LiveMartJob("identity", storage, tmp_path)
    manifest = job.prepare()
    monkeypatch.setattr(
        live_mart_job, "code_identity", lambda: {"changed": canonical_hash("changed")}
    )
    with pytest.raises(ValueError, match="identity changed"):
        job.execute()
    assert checked_json(job.folder / "input.json") == manifest


def test_batch_tombstone_retracts_new_live_dataset_but_preserves_old_version(db, tmp_path):
    from dotapulse.batch import BatchStore

    storage, raw = confirmed(db)
    job = LiveMartJob("before_retraction", storage, tmp_path)
    job.prepare()
    old = job.execute()
    assert old["rows"] == 1
    batch = BatchStore(storage.database_url)
    batch.initialize()
    card = {
        **completed(raw),
        "match_id": int(raw["match_id"]),
        "radiant_team": [p["hero_id"] for p in raw["players"] if p["team"] == 0],
        "dire_team": [p["hero_id"] for p in raw["players"] if p["team"] == 1],
    }
    batch.receive(json.dumps([card]))
    assert batch.normalize_pending() == 1
    card["game_mode"] = 1
    batch.receive(json.dumps([card]))
    assert batch.normalize_pending() == 1
    new = LiveMartJob("after_retraction", storage, tmp_path)
    new.prepare()
    rejected = new.execute()
    assert rejected["rows"] == 0
    assert rejected["report"]["rejection_reasons"] == {"retracted_outcome": 1}
    assert job.execute() == old


def test_two_live_providers_share_session_and_enter_mart_once_each(db):
    storage, model = db
    raw = frame("two-provider-mart")
    ingest(db, [raw])
    advanced = {
        **raw,
        "game_time": raw["game_time"] + 20,
        "last_update_time": raw["last_update_time"] + 1,
    }
    storage.save_receipt(json.dumps([advanced]), source_provider="steam")
    storage.process_receipts(model)
    result = json.dumps(completed(raw)).encode()
    assert storage.finalize_outcome(raw["match_id"], raw_body=result)
    snapshot = snapshot_inputs(storage, None)
    assert len({r["session"]["analysis_session_id"] for r in snapshot["observations"]}) == 1
    mart = build_live_mart(builder_inputs(snapshot))
    assert mart["report"]["rejection_reasons"] == {}
    assert [r["provenance"]["source_adapter"] for r in mart["rows"]] == [
        "opendota_live_v1",
        "steam_realtime_v1",
    ]
    assert [r["sample_weight"] for r in mart["rows"]] == [0.5, 0.5]
    # An imported detail establishes that this apparent live tick was already post-result.
    assert storage.finalize_outcome(
        raw["match_id"], raw_body=result, observed_at=utcnow() - timedelta(days=1)
    )
    assert storage.finalize_outcome(raw["match_id"], raw_body=result)
    rebuilt = build_live_mart(builder_inputs(snapshot_inputs(storage, None)))
    assert not rebuilt["rows"]
    assert rebuilt["report"]["rejection_reasons"] == {"receipt_after_outcome": 2}
