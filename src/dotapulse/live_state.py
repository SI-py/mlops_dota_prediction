"""Small experimental score-state model: learned score response, no invented history."""

import math

from .contracts import canonical_hash

MODEL_KIND = "live_score_logistic_v1"
MIN_MATCHES = 16
FEATURE_ORDER = ["intercept", "score_diff_over_sqrt_total_plus_one"]
RECIPE = {
    "recipe_id": "match_balanced_score_logistic_l2_v1",
    "feature_order": FEATURE_ORDER,
    "l2_intercept": 1.0,
    "l2_score": 4.0,
    "match_total_weight": 1,
    "minimum_matches": MIN_MATCHES,
    "minimum_matches_per_class": 3,
    "max_iterations": 100,
    "gradient_tolerance": 1e-10,
    "hyperparameter_search": False,
    "calibration": "none_tiny_sample",
}
GATE = {
    "status": "EXPERIMENTAL",
    "reason": "tiny_sample_live_state_pilot_unvalidated",
    "promotion_eligible": False,
    "quality_claim_permitted": False,
}
CLOCK_FEATURES = [FEATURE_ORDER[1], "normalized_score_x_centered_clock"]
CLOCK_RECIPE = {
    "recipe_id": "match_balanced_symmetric_clock_l2_v2",
    "feature_order": CLOCK_FEATURES,
    "l2_score": 2.0,
    "l2_clock_interaction": 4.0,
    "match_total_weight": 1,
    "intercept": False,
    "hyperparameter_search": False,
}
CLOCK_GATE = {
    **GATE,
    "reason": "experimental_symmetric_clock_no_prospective_validation",
}


def score_logit(payload, feature, clock):
    a, b = payload["coefficients"]
    if payload.get("training_recipe") == CLOCK_RECIPE:
        return feature * (a + b * (clock / 1200 - 1))
    return a + b * feature


def score_probability(payload, feature, clock):
    score = score_logit(payload, feature, clock)
    return 1 / (1 + math.exp(-max(-40, min(40, score))))


TRANSFER_POLICY = "all_draft_practice_transfer_v1"
TRANSFER_DOMAIN = {
    "game_mode": 22,
    "lobby_types": [1, 7],
    "patch_id": "61",
    "max_team_score": 200,
}


def supports_live_cohort(payload, data):
    """Use only after ModelBundle validation; never relabel an observed cohort."""
    transfer = payload.get("domain_transfer", {})
    lobbies = (
        [1, 7]
        if transfer.get("policy_id") == TRANSFER_POLICY
        and payload.get("supported_serving_domain") == TRANSFER_DOMAIN
        else [7]
    )
    return data.get("game_mode") == 22 and data.get("lobby_type") in lobbies


def transfer_parent(payload):
    body = {
        k: v
        for k, v in payload.items()
        if k not in ("release_id", "checksum", "domain_transfer", "supported_serving_domain")
    }
    body["release_id"] = "live-state-" + canonical_hash(body)
    return {**body, "checksum": canonical_hash(body)}


def _hash(value):
    return (
        isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)
    )


def score_feature(radiant, dire):
    if any(type(x) is not int or not 0 <= x <= 200 for x in (radiant, dire)):
        raise ValueError("missing_or_invalid_live_scores")
    return (radiant - dire) / math.sqrt(radiant + dire + 1)


def validate_payload(payload):
    """Validate the ModelBundle body after its outer checksum has been verified."""
    identity = {k: v for k, v in payload.items() if k != "release_id"}
    aggregate = payload.get("aggregate", {})
    matches, wins = aggregate.get("matches"), aggregate.get("radiant_wins")
    hashes = payload.get("training_match_id_hashes")
    coefficients = payload.get("coefficients")
    symmetric = payload.get("training_recipe") == CLOCK_RECIPE
    if (
        type(payload.get("schema_version")) is not int
        or payload["schema_version"] != 4
        or payload.get("model_kind") != MODEL_KIND
        or payload.get("release_id") != "live-state-" + canonical_hash(identity)
        or payload.get("serving_gate") != (CLOCK_GATE if symmetric else GATE)
        or payload.get("training_recipe") != (CLOCK_RECIPE if symmetric else RECIPE)
        or payload.get("feature_order") != (CLOCK_FEATURES if symmetric else FEATURE_ORDER)
        or payload.get("forecast_scope") != "live_state"
        or payload.get("experimental_release") != {"patch_id": "61", "forecast_scope": "live_state"}
        or payload.get("supported_clock_s") != [0, 2400]
        or payload.get("domain")
        != {"game_mode": 22, "lobby_type": 7, "patch_id": "61", "max_team_score": 200}
        or payload.get("meta_snapshot_id") is not None
        or payload.get("minimum_serving_support") != MIN_MATCHES
        or type(matches) is not int
        or matches < MIN_MATCHES
        or type(wins) is not int
        or not 3 <= wins <= matches - 3
        or not isinstance(hashes, list)
        or len(hashes) != matches
        or any(not _hash(h) for h in hashes)
        or hashes != sorted(set(hashes))
        or payload.get("known_outcome_match_id_hashes") != hashes
        or not isinstance(coefficients, list)
        or len(coefficients) != 2
        or any(
            type(c) not in (int, float) or not math.isfinite(c) or abs(c) > 10 for c in coefficients
        )
        or (coefficients[0] <= abs(coefficients[1]) if symmetric else coefficients[1] <= 1e-8)
        or not _hash(payload.get("training_provenance_hash"))
        or not _hash(payload.get("calendar_hash"))
    ):
        raise ValueError("invalid experimental live-state bundle")
    if "domain_transfer" in payload or "supported_serving_domain" in payload:
        parent = transfer_parent(payload)
        if payload.get("supported_serving_domain") != TRANSFER_DOMAIN or payload.get(
            "domain_transfer"
        ) != {
            "policy_id": TRANSFER_POLICY,
            "source_release_id": parent["release_id"],
            "source_bundle_checksum": parent["checksum"],
        }:
            raise ValueError("invalid fixed-weight transfer lineage")
        validate_payload({k: v for k, v in parent.items() if k != "checksum"})
    return payload


def predict(payload, observation):
    data = observation.get("data", {})
    reason = observation.get("eligibility_reason")
    mid = observation.get("source_match_id")
    if not str(mid).isdigit() or int(mid) <= 0:
        reason = reason or "missing_positive_match_id"
    if not supports_live_cohort(payload, data):
        reason = reason or "unsupported_cohort"
    players = data.get("players", [])
    if (
        not isinstance(players, list)
        or len(players) != 10
        or any(
            not isinstance(p, dict)
            or type(p.get("hero_id")) is not int
            or p["hero_id"] <= 0
            or type(p.get("team")) is not int
            or p["team"] not in (0, 1)
            for p in players
        )
        or len({p["hero_id"] for p in players}) != 10
        or any(sum(p["team"] == side for p in players) != 5 for side in (0, 1))
    ):
        reason = reason or "invalid_roster"
    clock = observation.get("game_time_s")
    if type(clock) not in (int, float) or not math.isfinite(clock) or not 0 <= clock <= 2400:
        reason = reason or "unsupported_clock_phase"
    if observation.get("patch_id") != payload["domain"]["patch_id"]:
        reason = reason or "unsupported_model_patch"
    if observation.get("quality", {}).get("calendar_hash") != payload["calendar_hash"]:
        reason = reason or "calendar_contract_mismatch"
    if canonical_hash(str(mid)) in payload["known_outcome_match_id_hashes"]:
        reason = reason or "known_training_outcome"
    feature = None
    try:
        feature = score_feature(data.get("radiant_score"), data.get("dire_score"))
    except ValueError:
        reason = reason or "missing_or_invalid_live_scores"
    probability = None
    features = {}
    symmetric = payload.get("training_recipe") == CLOCK_RECIPE
    if not reason:
        probability = score_probability(payload, feature, clock)
        features[FEATURE_ORDER[1]] = feature
        if symmetric:
            features[CLOCK_FEATURES[1]] = feature * (clock / 1200 - 1)
    return {
        "probability_radiant": probability,
        "prediction_status": "UNAVAILABLE" if reason else "AVAILABLE",
        "reason": reason
        or (
            CLOCK_GATE["reason"]
            if symmetric
            else "experimental_score_state_tiny_sample_not_validated"
        ),
        "model_kind": MODEL_KIND,
        "model_validation_status": "EXPERIMENTAL",
        "quality_claim_permitted": False,
        "forecast_scope": "live_state",
        "support_matches": payload["aggregate"]["matches"],
        "minimum_serving_support": MIN_MATCHES,
        "features": features,
        "meta_snapshot_id": None,
        "out_of_training_cohort": (data.get("game_mode"), data.get("lobby_type")) != (22, 7),
        "training_cohort": {"game_mode": 22, "lobby_type": 7},
        "supported_serving_domain": payload.get("supported_serving_domain", payload["domain"]),
    }
