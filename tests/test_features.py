from copy import deepcopy

import pytest

from dotapulse.contracts import canonical_hash
from dotapulse.features import (
    available_at,
    build_meta_snapshot,
    feature_vector,
    row_observation,
    validate_meta_snapshot,
)


def row(mid="1", start=100000, won=True):
    return {
        "match_id": mid,
        "start_time": start,
        "estimated_end_at": start + 1800,
        "radiant_heroes": [1, 2, 3, 4, 5],
        "dire_heroes": [6, 7, 8, 9, 10],
        "radiant_win": won,
        "patch_id": "61",
        "source_hash": "a" * 64,
        "first_observed_at": start + 2000,
        "outcome_available_at": start + 2000,
    }


def test_meta_excludes_target_future_late_labels_and_other_patch():
    past = row()
    target = row("2", 200000)
    future = row("3", 300000)
    late = dict(row("4"), outcome_available_at=400000)
    other = dict(row("5"), patch_id="60")
    snapshot = build_meta_snapshot(
        [past, target, future, late, other], 202500, "61", exclude_match_id="2"
    )
    assert snapshot["aggregate"] == {"matches": 1, "radiant_wins": 1}
    assert snapshot["member_match_id_hashes"] == [canonical_hash("1")]
    validate_meta_snapshot(snapshot)
    changed = deepcopy(future)
    changed["radiant_win"] = False
    again = build_meta_snapshot(
        [past, target, changed, late, other], 202500, "61", exclude_match_id="2"
    )
    assert snapshot["heroes"] == again["heroes"]
    observation = row_observation(target, 600)
    first = feature_vector(observation, snapshot, list(range(1, 11)))
    observation["data"]["players"].reverse()
    observation.update(radiant_win=False, final_kills=100, duration=9999)
    assert feature_vector(observation, again, list(range(1, 11))) == first


def test_reconstructed_availability_separate_from_actual_and_corrected():
    item = row()
    item["first_observed_at"] = item["outcome_available_at"] = 999999
    assert available_at(item, "reconstructed") == 123400
    assert available_at(item, "actual") == 999999
    item["is_corrected"] = True
    assert available_at(item, "reconstructed") == 999999


def test_meta_corruption_and_deduplication():
    snapshot = build_meta_snapshot([row(), row()], 200000, "61")
    assert snapshot["aggregate"]["matches"] == 1
    snapshot["heroes"]["1"]["wins"] = 0
    with pytest.raises(ValueError, match="checksum"):
        validate_meta_snapshot(snapshot)
    with pytest.raises(ValueError, match="conflicting"):
        build_meta_snapshot([row(), row(won=False)], 200000, "61")
