"""Pure-Python, permutation-invariant draft residual features.

V2 keeps hero indicators on their natural scale so ridge shrinkage does not get
weaker for rare heroes. Presence indicators allow side-specific effects in an
explicit ablation. The causal cohort log-odds is a fixed offset, not a fitted
history-size proxy. Clock is retained solely for an explicit baseline/ablation.
"""

from __future__ import annotations

import math

CONTRACT_V2 = "draft_residual_v2"


def bounded_logit(probability: float) -> float:
    probability = min(1 - 1e-6, max(1e-6, probability))
    return math.log(probability / (1 - probability))


def feature_order_v2(vocabulary: list[int]) -> list[str]:
    return (
        [f"hero_{hero}_signed" for hero in vocabulary]
        + [f"hero_{hero}_present" for hero in vocabulary]
        + ["causal_hero_logit_diff", "clock_minutes_scaled"]
    )


def causal_prior_offset(snapshot: dict) -> float:
    aggregate = snapshot["aggregate"]
    return bounded_logit((aggregate["radiant_wins"] + 1) / (aggregate["matches"] + 2))


def feature_vector_v2(observation: dict, snapshot: dict, vocabulary: list[int]) -> list[float]:
    """The same transform is usable offline and online; no I/O or fitted state."""
    players = observation["data"]["players"]
    radiant = {p["hero_id"] for p in players if p["team"] == 0}
    dire = {p["hero_id"] for p in players if p["team"] == 1}
    if len(players) != 10 or len(radiant) != 5 or len(dire) != 5 or radiant & dire:
        raise ValueError("invalid roster")
    roster = radiant | dire
    if not roster.issubset(vocabulary):
        raise ValueError("unknown hero")
    clock = observation["game_time_s"]
    if type(clock) not in (int, float) or not math.isfinite(clock) or clock < 0:
        raise ValueError("invalid clock")
    alpha = snapshot["alpha"]
    if not math.isfinite(alpha) or alpha <= 0:
        raise ValueError("invalid smoothing")

    def effect(hero):
        stats = snapshot["heroes"].get(str(hero), {"games": 0, "wins": 0})
        return bounded_logit((stats["wins"] + alpha * 0.5) / (stats["games"] + alpha))

    vector = [float((h in radiant) - (h in dire)) for h in vocabulary]
    vector += [float(h in roster) for h in vocabulary]
    vector += [
        (sum(effect(h) for h in sorted(radiant)) - sum(effect(h) for h in sorted(dire))) / 5,
        min(math.floor(clock / 60), 120) / 60,
    ]
    return vector


def linear_probability_v2(payload: dict, observation: dict, snapshot: dict) -> float:
    """Safe JSON arithmetic scorer shared with offline verification.

    Admission, snapshot validation and artifact integrity remain the caller's
    responsibility; this does not bypass the production ModelBundle gate.
    """
    if payload.get("feature_contract") != CONTRACT_V2:
        raise ValueError("unsupported feature contract")
    vocabulary = payload["vocabulary"]
    if payload["feature_order"] != feature_order_v2(vocabulary):
        raise ValueError("feature order mismatch")
    vector = feature_vector_v2(observation, snapshot, vocabulary)
    coefficients = payload["coefficients"]
    if len(vector) != len(coefficients):
        raise ValueError("coefficient dimension mismatch")
    score = payload["intercept"] + sum(c * x for c, x in zip(coefficients, vector, strict=True))
    if payload["use_prior_offset"]:
        score += causal_prior_offset(snapshot)
    calibration = payload["calibration"]
    score = score * calibration["slope"] + calibration["intercept"]
    if not math.isfinite(score):
        raise ValueError("nonfinite score")
    return 1 / (1 + math.exp(-max(-40, min(40, score))))
