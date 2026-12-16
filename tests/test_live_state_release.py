"""Release controls on synthetic fixtures; no model-quality claims or upstream calls."""

import hashlib
import json
from copy import deepcopy

import pytest
from test_experimental_release import archived_fixture
from test_live_state_training import make_prepared
from test_storage import db, frame, ingest  # noqa: F401

from dotapulse.audit import atomic_json
from dotapulse.contracts import canonical_hash
from dotapulse.experimental_release import activate as activate_draft
from dotapulse.experimental_release import prepare as prepare_draft
from dotapulse.live_state_release import POLICY, activate, register, rollback, signed
from dotapulse.live_state_training import verify_prepared
from dotapulse.release import current_champion, register_candidate


class NoDatabase:
    def connect(self):
        raise AssertionError("invalid prepared artifact reached the database")


def test_registration_refuses_resigned_weights_before_touching_database(tmp_path):
    directory = make_prepared(tmp_path)
    model, report = verify_prepared(directory)
    model = {k: v for k, v in model.items() if k not in ("checksum", "release_id")}
    model["coefficients"][1] += 0.1
    model["release_id"] = "live-state-" + canonical_hash(model)
    atomic_json(directory / "model.json", signed(model))
    report = {k: v for k, v in report.items() if k != "checksum"}
    report.update(release_id=model["release_id"], coefficients=model["coefficients"])
    atomic_json(directory / "report.json", signed(report))
    ready = json.loads((directory / "READY.json").read_text())
    ready.pop("checksum")
    ready["release_id"] = model["release_id"]
    for name in ("model.json", "report.json"):
        ready["files"][name] = hashlib.sha256((directory / name).read_bytes()).hexdigest()
    atomic_json(directory / "READY.json", signed(ready))
    with pytest.raises(ValueError, match="exact reviewed fit"):
        register(NoDatabase(), directory)


@pytest.mark.integration
def test_state_activation_idempotent_and_rolls_back_exact_experimental_draft(db, tmp_path):  # noqa: F811
    storage, bootstrap = db
    ingest(db, [frame("original-session")])
    draft_dir = tmp_path / "draft"
    draft_dir.mkdir()
    pin, holdout = archived_fixture(draft_dir, bootstrap.release_id)
    draft = prepare_draft(draft_dir, pin, holdout)
    register_candidate(storage, draft[2], draft[3])
    activate_draft(storage, draft, bootstrap.release_id)
    previous_id = draft[0]["release_id"]
    directory = make_prepared(tmp_path / "state")
    model, _ = verify_prepared(directory)
    candidate_id = model["release_id"]
    with pytest.raises(ValueError, match="registered first"):
        activate(storage, candidate_id, previous_id)
    first = register(storage, directory)
    assert first["already_registered"] is False
    assert register(storage, directory)["already_registered"] is True
    with pytest.raises(ValueError, match="tracking configuration"):
        register(storage, directory, "http://different-tracking.invalid")
    assert current_champion(storage)["release_id"] == previous_id
    with pytest.raises(ValueError, match="compare-and-swap"):
        activate(storage, candidate_id, bootstrap.release_id)
    assert activate(storage, candidate_id, previous_id)["already_active"] is False
    assert activate(storage, candidate_id, previous_id)["already_active"] is True
    with pytest.raises(ValueError, match="predecessor"):
        activate(storage, candidate_id, bootstrap.release_id)
    ingest(db, [frame("state-session")])
    with storage.connect() as c:
        events = c.execute(
            "SELECT payload FROM source_observations ORDER BY admitted_at"
        ).fetchall()
        rows = c.execute("SELECT * FROM model_activation_events ORDER BY id").fetchall()
        assert len(rows) == 2
        assert rows[-1]["previous_release_id"] == previous_id
        assert rows[-1]["evidence"]["policy"] == POLICY
        assert c.execute("SELECT revision FROM model_default").fetchone()["revision"] == 3
    old, new = [r["payload"] for r in events]
    assert old["model_release_id"] == bootstrap.release_id
    assert new["model_release_id"] == candidate_id
    assert new["meta_snapshot_id"] is None
    storage.process_record("state-release-test", 0, 0, new)
    assert (
        storage.session(new["analysis_session_id"])["current_decision"]["forecast_scope"]
        == "live_state"
    )
    assert rollback(storage, candidate_id)["release_id"] == previous_id
    assert rollback(storage, candidate_id)["already_rolled_back"] is True
    assert current_champion(storage)["release_id"] == previous_id
    assert storage.session(new["analysis_session_id"])["model_release_id"] == candidate_id
    with storage.connect() as c:
        assert c.execute("SELECT count(*) n FROM model_activation_events").fetchone()["n"] == 3
    # The same immutable pilot may be explicitly reactivated after rollback.
    assert activate(storage, candidate_id, previous_id)["already_active"] is False
    assert rollback(storage, candidate_id)["already_rolled_back"] is False
    with pytest.raises(ValueError, match="no recorded state"):
        rollback(storage, bootstrap.release_id)


@pytest.mark.integration
def test_activation_rejects_modified_registered_gate_and_preserves_pointer(db, tmp_path):  # noqa: F811
    storage, bootstrap = db
    directory = make_prepared(tmp_path)
    model, _ = verify_prepared(directory)
    register(storage, directory)
    with storage.connect() as c:
        publication = c.execute(
            "SELECT report FROM model_publications WHERE release_id=%s", (model["release_id"],)
        ).fetchone()["report"]
    from dotapulse.live_state_release import validate_publication

    changed = deepcopy(publication)
    changed["serving_gate"]["promotion_eligible"] = True
    changed = signed({k: v for k, v in changed.items() if k != "checksum"})
    with pytest.raises(ValueError, match="unverified"):
        validate_publication(model, changed)
    assert current_champion(storage)["release_id"] == bootstrap.release_id
