"""Pure batch contracts plus real PostgreSQL recovery tests in pulse_test only."""

import hashlib
import json
from datetime import timedelta

import pytest
from test_storage import db  # noqa: F401 -- shares destructive pulse_test-only safety guard

from dotapulse.batch import BatchStore, normalize_completed, patch_at
from dotapulse.contracts import utcnow


def card(match_id=900001):
    return {
        "match_id": match_id,
        "game_mode": 22,
        "lobby_type": 7,
        "start_time": 1700000000,
        "duration": 2400,
        "radiant_team": [1, 2, 3, 4, 5],
        "dire_team": [6, 7, 8, 9, 10],
        "radiant_win": True,
        "account_id": 9999,
        "name": "private",
    }


def test_normalizer_allowlist_and_patch_provenance():
    calendar = {
        "patches": [{"patch_id": "54", "start_time": 1600000000}],
        "calendar_hash": "a" * 64,
    }
    row = normalize_completed(card(), calendar)
    assert row["match_id"] == "900001"
    assert row["patch_id"] == "54"
    assert row["patch_calendar_hash"] == "a" * 64
    assert row["estimated_end_at"] == 1700002400
    assert not {"account_id", "name", "features"} & row.keys()
    modified = dict(card(), name="other", avg_rank_tier=65)
    assert normalize_completed(modified, calendar)["source_hash"] == row["source_hash"]
    assert normalize_completed(card())["patch_id"] is None
    assert patch_at(1599999999, calendar) is None


@pytest.mark.parametrize(
    "change",
    [
        {"radiant_win": 1},
        {"game_mode": 23},
        {"lobby_type": 0},
        {"radiant_team": [1, 1, 2, 3, 4]},
        {"dire_team": [1, 7, 8, 9, 10]},
        {"duration": 0},
        {"match_id": True},
        {"start_time": -1},
    ],
)
def test_normalizer_rejects_bad_contract(change):
    with pytest.raises(ValueError):
        normalize_completed(dict(card(), **change))


@pytest.fixture
def batch(db, tmp_path):  # noqa: F811 -- pytest fixture injection
    storage, _ = db
    batch = BatchStore(storage.database_url, artifact_dir=tmp_path)
    batch.initialize()
    return batch


def put(batch, rows):
    receipt_id = batch.receive(json.dumps(rows))
    return receipt_id, batch.normalize_pending()


@pytest.mark.integration
def test_duplicate_correction_retraction_and_asof(batch):
    _receipt, changed = put(batch, [card()])
    assert changed == 1
    initial = batch.canonical_rows()[0]
    cutoff = utcnow()
    assert put(batch, [card()])[1] == 0
    assert batch.canonical_rows()[0] == initial
    corrected = dict(card(), radiant_win=False)
    assert put(batch, [corrected])[1] == 1
    after = batch.canonical_rows()[0]
    assert after["revision"] > initial["revision"]
    assert after["outcome_available_at"] > initial["outcome_available_at"]
    assert after["first_observed_at"] == initial["first_observed_at"]
    assert after["is_corrected"] is True
    assert batch.canonical_rows(cutoff)[0] == initial
    assert put(batch, [dict(corrected, lobby_type=0)])[1] == 1
    assert batch.canonical_rows() == []
    assert batch.canonical_rows(cutoff)[0]["radiant_win"] is True
    assert batch.status()["revisions"] == 3


@pytest.mark.integration
def test_receipt_recovery_cursor_and_invalid_json(batch):
    receipt = batch.receive(json.dumps([card()]), "backfill", 1000000)
    assert batch.status()["pending_receipts"] == 1
    with batch.connect() as c:
        assert c.execute("SELECT * FROM batch_cursors").fetchall() == []
    assert batch.normalize_pending() == 1
    with batch.connect() as c:
        cursor = c.execute("SELECT * FROM batch_cursors").fetchone()
        assert cursor["less_than_match_id"] == 900001
        assert cursor["receipt_id"] == receipt
    batch.receive("{broken", "backfill", 900001)
    assert batch.normalize_pending() == 0
    with batch.connect() as c:
        assert (
            c.execute("SELECT less_than_match_id FROM batch_cursors").fetchone()[
                "less_than_match_id"
            ]
            == 900001
        )
        assert c.execute("SELECT error FROM batch_receipts ORDER BY id DESC LIMIT 1").fetchone()[
            "error"
        ]


@pytest.mark.integration
def test_projection_ack_loss_replays_same_revision(batch, monkeypatch):
    put(batch, [card()])
    bodies = []

    def uncertain_ack(query, body=None):
        if body:
            bodies.append(body)
            raise TimeoutError("server may have committed; ACK lost")

    monkeypatch.setattr(batch, "ch_execute", uncertain_ack)
    with pytest.raises(TimeoutError):
        batch.project()
    assert batch.status()["pending_projection"] == 1

    def acknowledged(query, body=None):
        if body:
            bodies.append(body)

    monkeypatch.setattr(batch, "ch_execute", acknowledged)
    assert batch.project()["projected"] == 1
    assert bodies[0] == bodies[1]
    assert batch.project()["projected"] == 0


@pytest.mark.integration
def test_scheduled_quota_and_shared_budget(batch, monkeypatch):
    calls = []

    def fetch(storage, path):
        assert storage.reserve_request()
        calls.append(path)
        return json.dumps([card(900001 - len(calls))])

    monkeypatch.setattr("dotapulse.worker.fetch", fetch)
    assert batch.ingest(10, scheduled=True)["status"] == "scheduled_hour_quota"
    assert len(calls) == 5
    assert "less_than_match_id" in calls[1]
    assert batch.ingest(scheduled=True)["pages"] == 0
    with batch.connect() as c:
        assert c.execute("SELECT count(*) AS n FROM api_budget").fetchone()["n"] == 5
    assert batch.ingest(enabled=False)["status"] == "network_disabled"


@pytest.mark.integration
def test_immutable_export_and_manifest_import(batch, tmp_path):
    folder = tmp_path / "source"
    folder.mkdir()
    raw = json.dumps([card()]).encode()
    (folder / "response.json").write_bytes(raw)
    observed = utcnow() - timedelta(hours=1)
    entry = {
        "endpoint": "publicMatches",
        "raw_file": "response.json",
        "sha256": hashlib.sha256(raw).hexdigest(),
        "fetched_at": observed.isoformat(),
    }
    (folder / "manifest.json").write_text(json.dumps([entry]))
    assert batch.import_directory(folder)["revisions"] == 1
    assert batch.canonical_rows()[0]["first_observed_at"] == observed.isoformat()
    manifest = batch.export()
    assert batch.export() == manifest
    assert manifest["rows"] == 1
    latest = json.loads((batch.artifact_dir / "dataset_latest.json").read_text())
    assert latest == manifest
    assert batch.import_directory(folder)["revisions"] == 0
    # Replaying an archived first receipt must never undo a newer source correction.
    put(batch, [dict(card(), radiant_win=False)])
    revised = batch.canonical_rows()[0]
    assert revised["radiant_win"] is False
    assert batch.import_directory(folder)["revisions"] == 0
    assert batch.canonical_rows()[0] == revised
    assert batch.status()["receipts"] == 2
    # Even a previously unseen older receipt cannot replace the latest observed source.
    batch.receive(json.dumps([dict(card(), duration=2600)]), received_at=observed)
    assert batch.normalize_pending() == 0
    assert batch.canonical_rows()[0] == revised
    (folder / "response.json").write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="checksum"):
        batch.import_directory(folder)


@pytest.mark.integration
def test_publication_requires_completed_projection(batch, monkeypatch):
    put(batch, [card()])
    with pytest.raises(RuntimeError, match="unprojected"):
        batch.export(require_projected=True)
    with pytest.raises(RuntimeError, match="unprojected"):
        batch.meta(require_projected=True)
    monkeypatch.setattr(batch, "ch_execute", lambda *args: "")
    assert batch.project_all()["projected"] == 1
    monkeypatch.setattr(batch, "validate_dbt_results", lambda: {"invocation_id": "test"})
    with pytest.raises(RuntimeError, match="changed since dbt"):
        batch.export(require_projected=True)
    row = batch.canonical_rows()[0]
    monkeypatch.setattr(
        batch,
        "ch_execute",
        lambda *args: json.dumps({k: row[k] for k in ("match_id", "revision", "source_hash")}),
    )
    assert batch.export(require_projected=True)["rows"] == 1


def test_dbt_gate_requires_successful_full_build(tmp_path, monkeypatch):
    monkeypatch.setenv("DOTAPULSE_DBT_PROJECT_DIR", str(tmp_path))
    with pytest.raises(RuntimeError, match="required"):
        BatchStore.validate_dbt_results()
    (tmp_path / "target").mkdir()
    path = tmp_path / "target/run_results.json"
    path.write_text(json.dumps({"args": {"which": "run"}, "results": []}))
    with pytest.raises(RuntimeError, match="incomplete or failed"):
        BatchStore.validate_dbt_results()
    names = [
        "model.dotapulse_batch." + name
        for name in ("stg_completed_revisions", "completed_matches", "hero_daily", "meta_inputs")
    ]
    names += [
        "test.dotapulse_batch." + name
        for name in (
            "completed_contract",
            "revision_contract",
            "hero_daily_contract",
            "hero_daily_reconciles",
        )
    ]
    report = {
        "args": {"which": "build"},
        "metadata": {"invocation_id": "sample"},
        "results": [
            {"unique_id": name, "status": "pass" if name.startswith("test") else "success"}
            for name in names
        ],
    }
    path.write_text(json.dumps(report))
    assert BatchStore.validate_dbt_results()["invocation_id"] == "sample"
    report["results"][-1]["status"] = "fail"
    path.write_text(json.dumps(report))
    with pytest.raises(RuntimeError, match="incomplete or failed"):
        BatchStore.validate_dbt_results()


@pytest.mark.integration
def test_explorer_receipt_preserves_source_raw_and_actual_availability(batch):
    received = utcnow() - timedelta(minutes=5)
    raw_card = card(match_id=9000000001)
    raw_card.update(match_id="9000000001", start_time="1700000000", duration="2400")
    raw = json.dumps({"rows": [raw_card], "err": None, "fields": [{"name": "match_id"}]})
    receipt_id = batch.receive(raw, received_at=received, source="OpenDota /explorer")
    assert batch.receive(raw, received_at=received, source="OpenDota /explorer") == receipt_id
    assert batch.normalize_pending() == 1
    row = batch.canonical_rows()[0]
    assert row["match_id"] == "9000000001"
    assert row["first_observed_at"] == received.isoformat()
    assert row["outcome_available_at"] > row["first_observed_at"]
    with batch.connect() as c:
        receipt = c.execute("SELECT * FROM batch_receipts WHERE id=%s", (receipt_id,)).fetchone()
        assert receipt["source"] == "OpenDota /explorer"
        assert receipt["raw_body"] == raw
        assert receipt["received_at"] == received
    bad_id = batch.receive(json.dumps({"rows": [], "err": "timeout"}), source="OpenDota /explorer")
    assert batch.normalize_pending() == 0
    with batch.connect() as c:
        assert (
            c.execute("SELECT error FROM batch_receipts WHERE id=%s", (bad_id,)).fetchone()["error"]
            == "invalid_explorer_response"
        )
    with pytest.raises(ValueError, match="unsupported_completed_source"):
        batch.receive(raw, source="unknown")


@pytest.mark.integration
def test_explorer_import_requires_audited_success_and_verifies_original_wrapper(batch, tmp_path):
    raw = json.dumps({"rows": [card()], "err": None})
    digest = hashlib.sha256(raw.encode()).hexdigest()
    (tmp_path / "raw.json").write_text(raw)
    entry = {
        "endpoint": "explorer",
        "raw_file": "raw.json",
        "sha256": digest,
        "fetched_at": utcnow().isoformat(),
        "success": False,
    }
    (tmp_path / "manifest.json").write_text(json.dumps([entry]))
    assert batch.import_directory(tmp_path)["receipts"] == 0
    entry["success"] = True
    (tmp_path / "manifest.json").write_text(json.dumps([entry]))
    assert batch.import_directory(tmp_path) == {"receipts": 1, "revisions": 1}
    with batch.connect() as c:
        receipt = c.execute("SELECT source,raw_body FROM batch_receipts").fetchone()
        assert receipt == {"source": "OpenDota /explorer", "raw_body": raw}


def test_dataset_receipt_provenance_matches_canonical_revision_sources():
    from dotapulse.batch import receipt_provenance

    public = {
        "id": 1,
        "source": "OpenDota /publicMatches",
        "raw_sha256": "a" * 64,
        "received_at": "2026-12-09T12:00:00+00:00",
    }
    explorer = dict(public, id=2, source="OpenDota /explorer", raw_sha256="b" * 64)
    rows = [{"receipt_id": 1}, {"receipt_id": 2}, {"receipt_id": 2}]
    result = receipt_provenance(rows, [explorer, public])
    assert result["source"] == "OpenDota mixed completed-match sources"
    assert result["source_match_counts"] == {"OpenDota /publicMatches": 1, "OpenDota /explorer": 2}
    assert result["source_receipts"] == [public, explorer]
    assert result == receipt_provenance(rows, [public, explorer])
    assert receipt_provenance(rows[:1], [public])["source"] == "OpenDota /publicMatches"
    with pytest.raises(ValueError, match="incomplete or duplicated"):
        receipt_provenance(rows, [public])


@pytest.mark.integration
def test_export_mixed_provenance_and_legacy_public_manifest_compatibility(batch):
    put(batch, [card()])
    manifest = batch.export()
    assert manifest["source"] == "OpenDota /publicMatches"
    legacy = {
        key: value
        for key, value in manifest.items()
        if key
        not in {
            "sources",
            "source_match_counts",
            "source_provenance_policy",
            "source_receipts",
            "receipt_lineage_sha256",
        }
    }
    manifest_path = batch.artifact_dir / "datasets" / manifest["dataset_id"] / "manifest.json"
    manifest_path.write_text(json.dumps(legacy))
    assert batch.export() == legacy
    batch.receive(json.dumps({"rows": [card(900002)], "err": None}), source="OpenDota /explorer")
    assert batch.normalize_pending() == 1
    mixed = batch.export()
    assert mixed["source_match_counts"] == {"OpenDota /publicMatches": 1, "OpenDota /explorer": 1}
    assert mixed["sources"] == ["OpenDota /explorer", "OpenDota /publicMatches"]
    assert batch.export() == mixed
