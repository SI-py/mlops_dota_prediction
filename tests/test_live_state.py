"""Pure state-model contract; synthetic examples are not quality evidence."""

from copy import deepcopy

import pytest

from dotapulse.contracts import canonical_hash
from dotapulse.live_state import predict, validate_payload
from dotapulse.live_state_training import fit_bundle


def training_rows():
    return [
        {
            "source_match_id": str(i + 1),
            "score_feature": (1 if i % 2 else -1) * (1 + i / 20),
            "radiant_win": bool(i % 2),
            "sample_weight": 1.0,
        }
        for i in range(18)
    ]


def payload():
    bundle = fit_bundle(training_rows(), {"fixture": True}, "a" * 64)
    return {k: v for k, v in bundle.items() if k != "checksum"}


def observation():
    return {
        "source_match_id": "999999",
        "game_time_s": 300,
        "patch_id": "61",
        "quality": {"calendar_hash": "a" * 64},
        "data": {
            "game_mode": 22,
            "lobby_type": 7,
            "radiant_score": 0,
            "dire_score": 0,
            "players": [{"hero_id": i + 1, "team": int(i >= 5)} for i in range(10)],
        },
    }


def resign(body):
    body = deepcopy(body)
    body.pop("release_id", None)
    body["release_id"] = "live-state-" + canonical_hash(body)
    return body


def test_score_changes_probability_but_clock_roster_order_and_future_fields_do_not():
    model, obs = payload(), observation()
    validate_payload(model)
    original = predict(model, obs)
    assert original["prediction_status"] == "AVAILABLE"
    assert original["forecast_scope"] == "live_state"
    assert original["model_validation_status"] == "EXPERIMENTAL"
    changed = deepcopy(obs)
    changed["data"]["radiant_score"] = 10
    assert predict(model, changed)["probability_radiant"] > original["probability_radiant"]
    changed = deepcopy(obs)
    changed["game_time_s"] = 1800
    changed["data"]["players"].reverse()
    changed["radiant_win"] = False
    changed["duration"] = 9000
    changed["data"]["radiant_lead_raw"] = 99999
    assert predict(model, changed) == original
    assert original["quality_claim_permitted"] is False


@pytest.mark.parametrize(
    "change,reason",
    [
        (lambda x: x["data"].update(radiant_score=None), "missing_or_invalid_live_scores"),
        (lambda x: x["data"].update(radiant_score=True), "missing_or_invalid_live_scores"),
        (lambda x: x["data"].update(dire_score=-1), "missing_or_invalid_live_scores"),
        (lambda x: x.update(game_time_s=2401), "unsupported_clock_phase"),
        (lambda x: x.update(source_match_id="1"), "known_training_outcome"),
        (lambda x: x.update(patch_id="62"), "unsupported_model_patch"),
        (lambda x: x["quality"].update(calendar_hash="b" * 64), "calendar_contract_mismatch"),
        (lambda x: x["data"].update(game_mode=19), "unsupported_cohort"),
        (lambda x: x["data"]["players"].pop(), "invalid_roster"),
    ],
)
def test_inference_fails_closed(change, reason):
    obs = observation()
    change(obs)
    decision = predict(payload(), obs)
    assert decision["prediction_status"] == "UNAVAILABLE"
    assert decision["probability_radiant"] is None
    assert decision["reason"] == reason


@pytest.mark.parametrize(
    "change",
    [
        lambda p: p["serving_gate"].update(status="PASSED"),
        lambda p: p["training_recipe"].update(l2_score=0),
        lambda p: p["coefficients"].__setitem__(1, 0),
        lambda p: p["coefficients"].__setitem__(1, float("nan")),
        lambda p: p.update(known_outcome_match_id_hashes=[]),
        lambda p: p["experimental_release"].update(patch_id="62"),
    ],
)
def test_resigned_invalid_artifact_rejected(change):
    model = deepcopy(payload())
    change(model)
    with pytest.raises(ValueError):
        validate_payload(resign(model))
