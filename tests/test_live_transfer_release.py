"""Transfer publication/CAS/rollback on isolated synthetic training fixtures."""

import copy
from datetime import timedelta

import pytest
from psycopg.types.json import Jsonb
from test_live_state_training import make_prepared
from test_storage import db  # noqa: F401

from dotapulse.contracts import utcnow
from dotapulse.live_state_release import activate, register, rollback, signed
from dotapulse.live_state_transfer import register as register_transfer
from dotapulse.live_state_transfer import validate_transfer_publication
from dotapulse.release import current_champion

pytestmark = pytest.mark.integration


def test_transfer_verified_parent_cas_retry_rollback_and_invalid_lineage(db, tmp_path):  # noqa: F811
    storage, bootstrap = db
    directory = make_prepared(tmp_path / "parent")
    original = register(storage, directory)["release_id"]
    activate(storage, original, bootstrap.release_id)
    result = register_transfer(storage, original, tmp_path / "transfer")
    child = result["release_id"]
    assert register_transfer(storage, original, tmp_path / "transfer")["already_registered"]
    with storage.connect() as c:
        row = c.execute("SELECT m.bundle,p.report FROM models m JOIN model_publications p USING(release_id) WHERE m.release_id=%s", (child,)).fetchone()
    for changed in ("quality_claim_permitted", "declared_at", "parent_model"):
        publication = copy.deepcopy(row["report"])
        if changed == "declared_at":
            publication[changed] = (utcnow() + timedelta(days=1)).isoformat()
        elif changed == "parent_model":
            publication[changed]["coefficients"][0] += 0.1
        else:
            publication[changed] = True
        publication = signed({k: v for k, v in publication.items() if k != "checksum"})
        with pytest.raises(ValueError):
            validate_transfer_publication(row["bundle"], publication)
    with pytest.raises(ValueError, match="registered active parent"):
        activate(storage, child, bootstrap.release_id)
    assert activate(storage, child, original)["already_active"] is False
    assert activate(storage, child, original)["already_active"] is True
    assert current_champion(storage)["release_id"] == child
    assert rollback(storage, child)["release_id"] == original
    assert rollback(storage, child)["already_rolled_back"] is True
    # Even a validly signed embedded publication must match the immutable registry.
    with storage.connect() as c:
        parent = c.execute("SELECT report FROM model_publications WHERE release_id=%s", (original,)).fetchone()["report"]
        parent["extra_registry_revision"] = "tampered"
        parent = signed({k: v for k, v in parent.items() if k != "checksum"})
        c.execute("UPDATE model_publications SET report=%s WHERE release_id=%s", (Jsonb(parent), original))
    with pytest.raises(ValueError, match="registered active parent"):
        activate(storage, child, original)
    assert current_champion(storage)["release_id"] == original
