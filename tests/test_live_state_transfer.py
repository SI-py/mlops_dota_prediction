"""Transfer is a versioned serving experiment, never a new fit or quality claim."""

import copy
import json
from pathlib import Path

import pytest
from test_live_state import observation

from dotapulse.contracts import canonical_hash
from dotapulse.live_state import supports_live_cohort, transfer_parent
from dotapulse.live_state_transfer import prepare
from dotapulse.model import ModelBundle


def parent():
    return json.loads(Path("artifacts/stage9_state_model.json").read_text())


def test_transfer_copies_every_parent_field_and_preserves_exact_score_response():
    original = parent()
    copied = copy.deepcopy(original)
    transfer = prepare(original)
    assert original == copied
    assert transfer_parent(transfer) == original
    assert transfer["release_id"] != original["release_id"]
    obs = observation()
    obs["quality"]["calendar_hash"] = original["calendar_hash"]
    model = ModelBundle.from_dict(transfer)
    ranked = model.predict(obs)
    assert ranked["probability_radiant"] == ModelBundle.from_dict(original).predict(obs)["probability_radiant"]
    assert ranked["out_of_training_cohort"] is False
    obs["data"]["lobby_type"] = 1
    practice = model.predict(obs)
    assert practice["probability_radiant"] == ranked["probability_radiant"]
    assert practice["out_of_training_cohort"] is True
    assert practice["quality_claim_permitted"] is False
    assert ModelBundle.from_dict(original).predict(obs)["prediction_status"] == "UNAVAILABLE"


@pytest.mark.parametrize("mode,lobby", [(19, 12), (2, 1), (1, 0), (22, 0), (22, 15)])
def test_transfer_is_narrow_and_does_not_silently_allow_other_game_types(mode, lobby):
    payload = ModelBundle.from_dict(prepare(parent())).payload
    assert not supports_live_cohort(payload, {"game_mode": mode, "lobby_type": lobby})


@pytest.mark.parametrize("field", ["coefficients", "training_provenance_hash", "supported_serving_domain"])
def test_resigning_a_transfer_cannot_change_parent_weights_evidence_or_scope(field):
    body = prepare(parent())
    body.pop("checksum")
    if field == "coefficients":
        body[field][0] += 0.1
    elif field == "training_provenance_hash":
        body[field] = "f" * 64
    else:
        body[field]["lobby_types"].append(0)
    body.pop("release_id")
    body["release_id"] = "live-state-" + canonical_hash(body)
    with pytest.raises(ValueError):
        ModelBundle.from_dict({**body, "checksum": canonical_hash(body)})


def test_nested_transfer_and_claimed_training_on_target_are_rejected():
    model = prepare(parent())
    with pytest.raises(ValueError):
        prepare(model)
    model["domain"]["lobby_type"] = 1
    model.pop("checksum")
    model.pop("release_id")
    model["release_id"] = "live-state-" + canonical_hash(model)
    with pytest.raises(ValueError):
        ModelBundle.from_dict({**model, "checksum": canonical_hash(model)})
