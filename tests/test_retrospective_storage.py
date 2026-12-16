"""Archived synthetic fixtures in pulse_test only; no production writes or labels."""

import json
from datetime import timedelta
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from test_storage import db, frame  # noqa: F401

from dotapulse.api import create_app
from dotapulse.contracts import canonical_hash, parse_time

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("scenario", ["available", "protected", "training"])
def test_archive_list_and_detail_preserve_original_pins(db, monkeypatch, scenario):  # noqa: F811
    storage, fallback = db
    at = parse_time("2026-12-09T12:00:00+00:00")
    monkeypatch.setattr("dotapulse.storage.utcnow", lambda: at)
    for step in (0, 1):
        raw = frame("stage14-archived-isolated-fixture", step)
        raw.update(
            match_id="9999999914",
            game_time=300 + 60 * step,
            last_update_time=int(at.timestamp()) - 10,
            radiant_score=1 + 7 * step,
            dire_score=2,
        )
        storage.save_receipt(
            json.dumps([raw]), received_at=at, source_provider=("opendota", "steam")[step]
        )
        storage.process_receipts(fallback)
        at += timedelta(seconds=60)
    bundle = json.loads(Path("artifacts/stage9_state_model.json").read_text())
    if scenario == "protected":
        monkeypatch.setattr(
            "dotapulse.retrospective.protected_start",
            lambda: parse_time("2026-12-09T00:00:00+00:00"),
        )
    if scenario == "training":
        # Test-only exclusion membership; the source fixture and stored pin stay unchanged.
        hashes = sorted([*bundle["training_match_id_hashes"][1:], canonical_hash("9999999914")])
        bundle["training_match_id_hashes"] = hashes
        bundle["known_outcome_match_id_hashes"] = hashes
        bundle.pop("release_id")
        bundle.pop("checksum")
        bundle["release_id"] = "live-state-" + canonical_hash(bundle)
        bundle["checksum"] = canonical_hash(bundle)
    with storage.connect() as c:
        sid = c.execute("SELECT analysis_session_id FROM analysis_sessions").fetchone()[
            "analysis_session_id"
        ]
        c.execute("UPDATE analysis_sessions SET forecast_closed_at=now(),status='COMPLETED'")
        c.execute(
            "INSERT INTO models(release_id,bundle) VALUES(%s,%s)",
            (bundle["release_id"], Jsonb(bundle)),
        )
        c.execute(
            "UPDATE model_default SET release_id=%s,revision=revision+1 WHERE id=1",
            (bundle["release_id"],),
        )

    def fingerprint():
        with storage.connect() as c:
            result = {}
            for table, fields in (
                (
                    "analysis_sessions",
                    "analysis_session_id,model_release_id,meta_snapshot_id,binding_policy,next_seq",
                ),
                ("source_observations", "input_event_id,payload_hash"),
            ):
                result[table] = c.execute(f"SELECT {fields} FROM {table} ORDER BY 1").fetchall()
            for table in ("decisions", "outbox", "match_outcomes", "model_default"):
                result[table] = c.execute(f"SELECT count(*) AS n FROM {table}").fetchone()["n"]
            return canonical_hash(result)

    before = fingerprint()
    with TestClient(create_app(storage)) as client:
        response = client.get(f"/v1/analysis-sessions/{sid}/retrospective")
        assert response.status_code == 200, response.text
        data = response.json()
        assert data["total_observations"] == 2
        if scenario == "available":
            assert [r["source_adapter"] for r in data["items"]] == [
                "opendota_live_v1",
                "steam_realtime_v1",
            ]
            assert data["available_count"] == 2
            assert data["latest_available"]["out_of_training_cohort"] is False
            assert data["latest_available"]["training_cohort"] == {"game_mode": 22, "lobby_type": 7}
            assert data["items"][1]["probability_radiant"] > data["items"][0]["probability_radiant"]
        else:
            assert data["available_count"] == 0
            assert data["latest_available"] is None
            reason = "protected_window" if scenario == "protected" else "known_training_outcome"
            assert data["exclusion_counts"] == {reason: 2}
        assert data["original_binding"]["model_release_id"] == fallback.release_id
        assert data["retrospective_model"]["release_id"] == bundle["release_id"]
        assert data["current_forecast"] is False
        assert (
            client.get(f"/v1/analysis-sessions/{sid}/retrospective").json()["items"]
            == data["items"]
        )
        summary = client.get("/v1/retrospective/catalog").json()
        assert summary["status"] == "AVAILABLE"
        assert summary["total_sessions"] == 1
        assert summary["eligible_sessions"] == (1 if scenario == "available" else 0)
        assert summary["items"][0]["available_count"] == data["available_count"]
        assert summary["items"][0]["source_match_id"] == data["source_match_id"]
        assert summary["items"][0]["latest_available"] == data["latest_available"]
        assert summary["model_release_id"] == data["retrospective_model"]["release_id"]
    assert fingerprint() == before
