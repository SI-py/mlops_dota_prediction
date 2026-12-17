"""Fresh install, replay-safe activation, and preservation of existing releases."""

import json
from pathlib import Path

import pytest
from test_storage import empty_database, frame

from dotapulse import live_state_release
from dotapulse.live_state_release import rollback, validate_publication
from dotapulse.release import current_champion


def public_artifacts():
    directory = Path(__file__).resolve().parents[1] / "artifacts"
    model = json.loads((directory / "stage14_transfer_model.json").read_text())
    publication = json.loads((directory / "stage14_transfer_report.json").read_text())
    return model, publication


def test_packaged_publication_matches_reviewed_evidence():
    model, publication = public_artifacts()
    validate_publication(model, publication)
    assert publication["checksum"] == live_state_release.PACKAGED_REPORT_CHECKSUM
    assert model["serving_gate"]["status"] == "EXPERIMENTAL"
    assert not model["serving_gate"]["quality_claim_permitted"]
    score, review = live_state_release.packaged_score()
    validate_publication(score, review)
    assert review["training_report"]["champion_release_id"] == model["release_id"]
    assert review["manual_review"]["promotion_eligible"] is False
    assert score["aggregate"]["matches"] == 36
    assert score["training_recipe"]["recipe_id"] == "match_balanced_symmetric_clock_l2_v2"


@pytest.mark.integration
def test_clean_install_stays_atomic_and_respects_rollback(monkeypatch):
    store, prior = empty_database()
    with monkeypatch.context() as m:
        m.setattr(live_state_release, "PACKAGED_REPORT_CHECKSUM", "unexpected")
        with pytest.raises(ValueError, match="reviewed publication"):
            store.initialize(prior, install_reviewed_release=True)
    with store.connect() as c:
        assert c.execute("SELECT to_regclass('model_default') AS t").fetchone()["t"] is None

    with monkeypatch.context() as m:
        m.setattr(live_state_release, "SCORE_MODEL_SHA", "unexpected")
        with pytest.raises(ValueError, match="reviewed publication"):
            store.initialize(prior, install_reviewed_release=True)
    with store.connect() as c:
        assert c.execute("SELECT to_regclass('model_default') AS t").fetchone()["t"] is None
    previous, transfer = public_artifacts()
    model, report = live_state_release.packaged_score()
    release = model["release_id"]
    parent = previous["release_id"]
    first = transfer["parent_model"]["release_id"]
    store.initialize(prior, install_reviewed_release=True)
    assert current_champion(store)["release_id"] == release
    assert store.system_status()["latest_candidate"]["release_id"] == release
    with store.connect() as c:
        rows = c.execute(
            "SELECT previous_release_id, release_id, evidence "
            "FROM model_activation_events ORDER BY id"
        ).fetchall()
    assert [(r["previous_release_id"], r["release_id"]) for r in rows] == [
        (prior.release_id, first), (first, parent), (parent, release)
    ]
    assert rows[-1]["evidence"]["publication_checksum"] == report["checksum"]
    assert rows[-1]["evidence"]["manual_review"] == report["manual_review"]

    # Real receipt, adapter, session binding and inference. No provider or keys required.
    store.save_receipt(json.dumps([frame("packaged-state")]))
    store.process_receipts(prior)
    with store.connect() as c:
        event = c.execute(
            "SELECT payload FROM source_observations WHERE payload->>'source_mode'='LIVE_POLL'"
        ).fetchone()["payload"]
    assert store.process_record("packaged-model-test", 0, 0, event) == "AVAILABLE"
    sid = event["analysis_session_id"]
    assert store.session(sid)["model_release_id"] == release
    assert store.decisions(sid)["current_decision"]["quality_claim_permitted"] is False
    assert rollback(store, release)["release_id"] == parent
    store.initialize(prior, install_reviewed_release=True)
    assert current_champion(store)["release_id"] == parent
    assert store.session(sid)["model_release_id"] == release
    with store.connect() as c:
        assert c.execute("SELECT count(*) FROM model_activation_events").fetchone()["count"] == 4


@pytest.mark.integration
def test_existing_prior_install_preserves_activation_and_sessions():
    store, prior = empty_database()
    store.initialize(prior)
    store.initialize(prior, install_reviewed_release=True)
    assert current_champion(store)["release_id"] == prior.release_id
    with store.connect() as c:
        assert not c.execute("SELECT 1 FROM model_activation_events").fetchall()
        assert not c.execute("SELECT 1 FROM analysis_sessions").fetchall()
