"""Cross-provider time split, no self-scoring and train/serve feature consistency."""

import json
from copy import deepcopy
from datetime import timedelta

import pytest
from test_live_state import observation

from dotapulse import score_training as training
from dotapulse.contracts import parse_time, source_metadata
from dotapulse.live_state import predict, score_feature, score_probability
from dotapulse.model import ModelBundle


def state(mid="1", day=15, clock=100, provider="steam"):
    start = parse_time(f"2026-12-{day}T08:00:00+00:00")
    timestamp = (start + timedelta(seconds=clock)).isoformat()
    end = (start + timedelta(hours=1)).isoformat()
    return {
        "cohort": "ranked",
        "source_match_id": mid,
        "features": {"game_time_s": clock, "radiant_score": 2, "dire_score": 1, "patch_id": "61"},
        "label": {"radiant_win": True},
        "reserved_stage3_window": "outside",
        "provenance": {
            **source_metadata(provider),
            "game_mode": 22,
            "lobby_type": 7,
            "match_start_time": start.isoformat(),
            "duration_s": 2700,
            "source_updated_at": timestamp,
            "admitted_at": timestamp,
            "earliest_outcome_available_at": end,
            "outcome_available_at": end,
            "evidence_available_at": end,
        },
    }


def split(*rows):
    return training.select_rows(json.dumps(rows), training.protocol())


def test_ranked_only_time_split_dedup_and_weights():
    league = state("9", provider="valve_league")
    league["cohort"] = "league"
    league["provenance"]["lobby_type"] = 1
    locked = state("2", day=12)
    locked.update(reserved_stage3_window="reserved", label=None)
    train, test, counts = split(
        state(),
        state(provider="opendota"),
        state(clock=200),
        state("3", 16, provider="valve_ranked"),
        locked,
        league,
    )
    assert counts == {"duplicate_state": 1, "protected_or_unknown": 1, "other_cohort": 1}
    assert [row[-1] for row in train] == [0.5, 0.5]
    assert len(test) == 1 and test[0][0] == "3" and test[0][-1] == 1
    with pytest.raises(ValueError, match="protected"):
        split(state(day=11))
    with pytest.raises(ValueError, match="inconsistent"):
        split(state(), state(day=16))


def test_late_labels_and_real_end_excluded_before_decoding():
    late1, late2, past = state(), state(), state()
    late1["provenance"]["evidence_available_at"] = training.protocol()["train_before"]
    late2["provenance"]["outcome_available_at"] = training.protocol()["train_before"]
    past["provenance"]["admitted_at"] = "2026-12-15T08:45:00+00:00"
    for row in (late1, late2, past):
        row["label"] = None
    assert split(late1, late2, past, state(clock=2401)) == (
        [],
        [],
        {"late_label_or_observation": 2, "outside_live": 1, "clock": 1},
    )


def test_fit_symmetry_support_and_serving():
    champion = training.checked(training.ARTIFACTS / "stage14_transfer_model.json")
    rows = [(str(i), 1800, 1 if i % 2 else -1, i % 2, "steam", 1) for i in range(1, 21)]
    model = training.bundle(rows, champion, {"fixture": True})
    payload = ModelBundle.from_dict(model).payload
    obs = observation()
    obs["quality"]["calendar_hash"] = model["calendar_hash"]
    assert predict(payload, obs)["probability_radiant"] == 0.5
    for clock in (0, 600, 1200, 2400):
        obs["game_time_s"] = clock
        obs["data"].update(radiant_score=11, dire_score=3)
        p = predict(payload, obs)["probability_radiant"]
        assert p == score_probability(model, score_feature(11, 3), clock)
        obs["data"].update(radiant_score=3, dire_score=11)
        assert predict(payload, obs)["probability_radiant"] == pytest.approx(1 - p)
    obs["source_match_id"] = "1"
    assert predict(payload, obs)["reason"] == "known_training_outcome"
    bad = deepcopy(model)
    bad["coefficients"] = [0.1, 0.2]
    bad.pop("checksum")
    bad.pop("release_id")
    bad["release_id"] = "live-state-" + training.canonical_hash(bad)
    with pytest.raises(ValueError):
        ModelBundle.from_dict(training.signed(bad))


def test_match_weighted_metrics_ignore_number_of_snapshots():
    champion = training.checked(training.ARTIFACTS / "stage14_transfer_model.json")
    train = [(str(i), 300, 1 if i % 2 else -1, i % 2, "steam", 1) for i in range(1, 21)]
    candidate = training.bundle(train, champion, {"fixture": True})
    test = [("30", 100, 2, 1, "steam", 1), ("31", 200, 2, 0, "steam", 1)]
    plan = {**training.protocol(), "bootstrap_match_resamples": 10}
    metrics, _, _ = training.evaluate(candidate, champion, train, test, plan)
    repeated = [test[0], (*test[1][:-1], 0.5), (*test[1][:-1], 0.5)]
    assert training.evaluate(candidate, champion, train, repeated, plan)[0] == metrics
    assert metrics["candidate"]["accuracy"] == 0.5
    assert metrics["coin"]["brier"] == 0.25
