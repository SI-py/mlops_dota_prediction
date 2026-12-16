"""Real session binding and repeated decisions for the independent state contract."""

import json
from pathlib import Path

from psycopg.types.json import Jsonb
from test_live_state import payload, resign
from test_storage import db, frame, ingest  # noqa: F401

from dotapulse.contracts import canonical_hash
from dotapulse.model import ModelBundle


def test_state_binds_without_meta_and_updates_while_old_session_stays_pinned(db):  # noqa: F811
    store, fallback = db
    old_event = ingest(db, [frame("old-draft")])[0]["payload"]
    body = payload()
    body["calendar_hash"] = json.loads(Path("artifacts/patch_calendar.json").read_text())[
        "calendar_hash"
    ]
    body = resign(body)
    bundle = {**body, "checksum": canonical_hash(body)}
    model = ModelBundle.from_dict(bundle)
    with store.connect() as c:
        c.execute(
            "INSERT INTO models(release_id,bundle) VALUES(%s,%s)",
            (model.release_id, Jsonb(bundle)),
        )
        c.execute("UPDATE model_default SET release_id=%s WHERE id=1", (model.release_id,))
    ingest(db, [frame("new-state", 0)])
    with store.connect() as c:
        event = c.execute(
            "SELECT payload FROM source_observations WHERE payload->>'model_release_id'=%s",
            (model.release_id,),
        ).fetchone()["payload"]
    sid = event["analysis_session_id"]
    assert event["meta_snapshot_id"] is None
    assert event["observation"]["quality"]["calendar_hash"] == body["calendar_hash"]
    assert store.process_record("state-binding-test", 0, 0, event) == "AVAILABLE"
    first = store.decisions(sid)["current_decision"]["probability_radiant"]
    ingest(db, [frame("new-state", 4)])
    with store.connect() as c:
        second = c.execute(
            "SELECT payload FROM source_observations WHERE analysis_session_id=%s "
            "ORDER BY session_seq DESC LIMIT 1",
            (sid,),
        ).fetchone()["payload"]
    assert store.process_record("state-binding-test", 0, 1, second) == "AVAILABLE"
    decision = store.decisions(sid)["current_decision"]
    assert decision["probability_radiant"] != first
    assert decision["forecast_scope"] == "live_state"
    assert decision["model_validation_status"] == "EXPERIMENTAL"
    assert store.session(sid)["binding_policy"] == "LIVE_STATE_NO_META_V1"
    assert store.session(old_event["analysis_session_id"])["model_release_id"] == fallback.release_id
    assert store.system_status()["capabilities"]["live_state_active"] is True


def test_batch_comparison_refuses_to_reconstruct_state_from_completed_matches(tmp_path):
    import pytest
    from test_training import rows

    from dotapulse.training import frozen_bundle_probabilities, train

    body = payload()
    bundle = {**body, "checksum": canonical_hash(body)}
    with pytest.raises(ValueError, match="original live snapshots"):
        frozen_bundle_probabilities(bundle, [])
    report = train(rows(), tmp_path, calendar={"calendar_hash": "b" * 64}, champion=bundle)
    comparison = report["common_validation_comparison"]
    assert comparison["champion"] is None
    assert comparison["comparison_unavailable_reason"] == "live_state_requires_original_live_snapshots"
    assert "exact_champion_comparison_unavailable" in report["serving_gate"]["reasons"]
    assert report["serving_gate"]["status"] == "BLOCKED"
