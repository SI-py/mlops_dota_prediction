"""Published-model inference through isolated PG and HTTP; never real-live evidence.

The shared db fixture refuses databases other than pulse_test. Hand-authored
snapshots never enter production, Kafka, an upstream API, or a training dataset.
"""

import copy
import json
import os
from datetime import timedelta
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from test_storage import db, frame  # noqa: F401

from dotapulse.api import create_app
from dotapulse.contracts import utcnow
from dotapulse.model import ModelBundle

pytestmark = pytest.mark.integration


def test_published_state_model_receipt_to_current_and_historical_http(db, tmp_path):  # noqa: F811
    storage, fallback = db
    bundle = json.loads(Path("artifacts/stage9_state_model.json").read_text())
    model = ModelBundle.from_dict(bundle)
    with storage.connect() as connection:
        connection.execute(
            "INSERT INTO models(release_id,bundle) VALUES(%s,%s)",
            (model.release_id, Jsonb(bundle)),
        )
        connection.execute("UPDATE model_default SET release_id=%s WHERE id=1", (model.release_id,))

    client = TestClient(create_app(storage))
    evidence = {
        "provenance": "isolated pulse_test; hand-authored snapshots; NOT actual live evidence",
        "model_release_id": model.release_id,
        "model_checksum": bundle["checksum"],
        "phases": [],
    }

    def get(path):
        response = client.get(path)
        assert response.status_code == 200, response.text
        return response.json()

    def capture(name, sid):
        phase = {
            "name": name,
            "session": get(f"/v1/analysis-sessions/{sid}"),
            "predictions": get(f"/v1/analysis-sessions/{sid}/predictions"),
            "catalog": get("/v1/live/catalog?cohort=all_pick&scope=live_state"),
            "sessions": get("/v1/analysis-sessions?source_mode=LIVE_POLL&scope=live_state"),
            "system": get("/v1/system"),
        }
        evidence["phases"].append(phase)
        return phase

    def admit(raw):
        storage.save_receipt(json.dumps([raw]))
        storage.process_receipts(fallback)
        with storage.connect() as connection:
            return connection.execute(
                "SELECT payload FROM source_observations ORDER BY session_seq DESC LIMIT 1"
            ).fetchone()["payload"]

    raw = frame("stage12-isolated-only")
    raw.update(
        game_time=180,
        radiant_score=1,
        dire_score=1,
        last_update_time=int((utcnow() - timedelta(seconds=30)).timestamp()),
    )
    first = admit(raw)
    sid = first["analysis_session_id"]
    assert first["model_release_id"] == model.release_id
    assert (
        first["source_mode"] == "LIVE_POLL"
    )  # test-only input exercises the real admission branch
    # More than a page of newer irrelevant records must not hide this session.
    with storage.connect() as connection:
        connection.execute(
            "INSERT INTO catalog(identity,snapshot,source_updated_at,semantic_hash,game_time_s,"
            "received_at,last_seen_at,present,eligibility_reason) "
            "SELECT 'stage12-noise-'||i,jsonb_set(snapshot,'{data,game_mode}','19'),"
            "clock_timestamp(),semantic_hash,game_time_s,received_at,clock_timestamp(),true,"
            "'unsupported_cohort' FROM catalog CROSS JOIN generate_series(1,205) i "
            "WHERE identity=%s",
            (storage.session(sid)["identity"],),
        )
        connection.execute(
            "INSERT INTO analysis_sessions(analysis_session_id,identity,source_mode,source_match_id,"
            "source_lobby_id,status,model_release_id,snapshot,source_updated_at,received_at) "
            "SELECT 'stage12-prior-'||i,'stage12-prior-'||i,'LIVE_POLL',"
            "(900000000000+i)::text,(900000000000+i)::text,'STOPPED',%s,"
            "snapshot,source_updated_at,received_at FROM analysis_sessions "
            "CROSS JOIN generate_series(1,205) i WHERE analysis_session_id=%s",
            (fallback.release_id, sid),
        )
    pending = capture("pending_before_inference", sid)
    assert pending["session"]["forecast_availability"]["status"] == "pending"
    assert any(item["analysis_session_id"] == sid for item in pending["catalog"]["items"])
    assert pending["sessions"]["items"] == []  # no AVAILABLE history yet
    assert all(item["current_decision"] is None for item in pending["catalog"]["items"])

    expected_first = model.predict(first["observation"])
    assert storage.process_record("stage12-isolated", 0, 0, first) == "AVAILABLE"
    current = capture("first_current", sid)
    decision = current["predictions"]["current_decision"]
    assert decision["probability_radiant"] == expected_first["probability_radiant"]
    assert current["session"]["forecast_availability"]["available_current_forecast"] is True
    assert current["session"]["has_saved_live_state_forecast"] is True
    assert len(current["sessions"]["items"]) == 1
    assert decision["source_semantic_hash"] == current["session"]["semantic_hash"]
    assert decision["observed_state"]["radiant_score"] == 1
    assert decision["model_validation_status"] == "EXPERIMENTAL"
    card = next(item for item in current["catalog"]["items"] if item["analysis_session_id"] == sid)
    assert card["current_decision"]["probability_radiant"] == decision["probability_radiant"]
    assert card["current_decision"]["source_semantic_hash"] == card["semantic_hash"]
    assert card["current_decision"]["model_release_id"] == card["model_release_id"]
    assert card["current_decision"]["observed_state"] == decision["observed_state"]
    assert "features" not in card["current_decision"]

    newer = copy.deepcopy(raw)
    newer.update(game_time=360, radiant_score=8, dire_score=2)
    newer["last_update_time"] += 10
    second = admit(newer)
    waiting = capture("new_score_pending", sid)
    assert waiting["session"]["forecast_availability"]["status"] == "pending"
    assert waiting["predictions"]["current_decision"]["session_seq"] == 1
    assert all(item["current_decision"] is None for item in waiting["catalog"]["items"])
    assert storage.process_record("stage12-isolated", 0, 1, second) == "AVAILABLE"
    updated = capture("second_current", sid)
    latest = updated["predictions"]["current_decision"]
    assert latest["session_seq"] == 2
    assert (
        latest["probability_radiant"] == model.predict(second["observation"])["probability_radiant"]
    )
    assert latest["probability_radiant"] > decision["probability_radiant"]
    assert latest["source_semantic_hash"] == updated["session"]["semantic_hash"]
    assert (
        latest["observed_state"]["radiant_score"]
        == updated["session"]["data"]["radiant_score"]
        == 8
    )
    assert updated["session"]["forecast_availability"]["status"] == "current"

    activity = {
        row["source_mode"]: row for row in updated["system"]["forecast_activity"]["by_source_mode"]
    }
    assert activity["LIVE_POLL"]["available_decisions"] == 2
    assert activity["LIVE_POLL"]["sessions"] == 1
    assert activity["SYNTHETIC_DEMO"]["available_decisions"] == 0

    with storage.connect() as connection:
        stale_time = utcnow() - timedelta(seconds=181)
        for table, field in (("analysis_sessions", "analysis_session_id"), ("catalog", "identity")):
            identity = sid if table == "analysis_sessions" else updated["session"]["identity"]
            connection.execute(
                f"UPDATE {table} SET source_updated_at=%s,"
                "snapshot=jsonb_set(snapshot,'{source_updated_at}',%s) "
                f"WHERE {field}=%s",
                (stale_time, Jsonb(stale_time.isoformat()), identity),
            )
    stale = capture("stale_historical_only", sid)
    assert stale["session"]["forecast_availability"]["status"] == "stale"
    assert stale["catalog"]["items"] == []
    stale_catalog = get("/v1/live/catalog?cohort=all_pick")
    stale_card = next(item for item in stale_catalog["items"] if item["analysis_session_id"] == sid)
    assert stale_card["forecast_availability"]["status"] == "stale"
    assert stale_card["current_decision"] is None
    assert len(stale["sessions"]["items"]) == 1
    with storage.connect() as connection:
        for table, field in (("analysis_sessions", "analysis_session_id"), ("catalog", "identity")):
            identity = sid if table == "analysis_sessions" else updated["session"]["identity"]
            source_time = updated["session"]["source_updated_at"]
            connection.execute(
                f"UPDATE {table} SET source_updated_at=%s,"
                "snapshot=jsonb_set(snapshot,'{source_updated_at}',%s) "
                f"WHERE {field}=%s",
                (source_time, Jsonb(source_time), identity),
            )

    with storage.connect() as connection:
        connection.execute(
            "UPDATE analysis_sessions SET status='STOPPED',forecast_closed_at=clock_timestamp() "
            "WHERE analysis_session_id=%s",
            (sid,),
        )
    closed = capture("closed_historical_only", sid)
    assert closed["session"]["forecast_availability"]["available_current_forecast"] is False
    assert closed["catalog"]["items"] == []
    assert len(closed["sessions"]["items"]) == 1
    assert closed["session"]["has_saved_live_state_forecast"] is True
    assert (
        closed["session"]["last_available_prediction"]["probability_radiant"]
        == latest["probability_radiant"]
    )
    assert [row["session_seq"] for row in closed["predictions"]["items"]] == [1, 2]
    serialized = json.dumps(evidence, indent=2)
    (tmp_path / "forecast-flow-evidence.json").write_text(serialized)
    if destination := os.getenv("DOTAPULSE_FLOW_EVIDENCE_OUT"):
        Path(destination).write_text(serialized)
