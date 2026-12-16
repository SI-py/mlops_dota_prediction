import math

import pytest

from dotapulse.features import row_observation
from dotapulse.features_v2 import (
    CONTRACT_V2,
    causal_prior_offset,
    feature_order_v2,
    feature_vector_v2,
    linear_probability_v2,
)


def fixture():
    row = {"match_id": "1", "radiant_heroes": list(range(1, 6)), "dire_heroes": list(range(6, 11))}
    snapshot = {
        "aggregate": {"matches": 100, "radiant_wins": 55},
        "alpha": 50,
        "heroes": {str(h): {"games": 30, "wins": 10 + h} for h in range(1, 11)},
    }
    return row_observation(row, 600), snapshot, list(range(1, 11))


def test_permutation_and_side_symmetry():
    observation, snapshot, vocabulary = fixture()
    original = feature_vector_v2(observation, snapshot, vocabulary)
    observation["data"]["players"].reverse()
    assert feature_vector_v2(observation, snapshot, vocabulary) == original
    for player in observation["data"]["players"]:
        player["team"] = 1 - player["team"]
    swapped = feature_vector_v2(observation, snapshot, vocabulary)
    assert swapped[:10] == [-v for v in original[:10]]
    assert swapped[10:20] == original[10:20]
    assert swapped[-2] == pytest.approx(-original[-2])
    assert swapped[-1] == original[-1]


def test_safe_arithmetic_export_parity():
    observation, snapshot, vocabulary = fixture()
    vector = feature_vector_v2(observation, snapshot, vocabulary)
    coefficients = [(i - 10) * 0.003 for i in range(len(vector))]
    payload = {
        "feature_contract": CONTRACT_V2,
        "vocabulary": vocabulary,
        "feature_order": feature_order_v2(vocabulary),
        "coefficients": coefficients,
        "intercept": 0.1,
        "use_prior_offset": True,
        "calibration": {"slope": 0.8, "intercept": 0.02},
    }
    score = (
        0.1 + sum(c * x for c, x in zip(coefficients, vector)) + causal_prior_offset(snapshot)
    ) * 0.8 + 0.02
    assert linear_probability_v2(payload, observation, snapshot) == pytest.approx(
        1 / (1 + math.exp(-score)), abs=1e-14
    )
    observation["data"]["players"][0]["hero_id"] = 999
    with pytest.raises(ValueError, match="unknown hero"):
        feature_vector_v2(observation, snapshot, vocabulary)
