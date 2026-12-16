import json
from pathlib import Path

import pytest

from dotapulse.audit import build_bundle, historical_row, split_report
from dotapulse.contracts import canonical_hash
from dotapulse.model import ModelBundle


def bundle():
    rows = [
        {"match_id": "1", "start_time": 100, "radiant_win": True},
        {"match_id": "2", "start_time": 200, "radiant_win": False},
    ]
    rows = [dict(rows[i % 2], match_id=str(i)) for i in range(100)]
    return build_bundle(
        rows,
        [{"sha256": "a" * 64}],
        list(range(1, 11)),
        "2026-12-09T00:00:00+00:00",
        {"status": "PASSED", "reason": None},
    )


def observation():
    return {
        "source_match_id": "500",
        "eligibility_reason": None,
        "game_time_s": 100,
        "data": {
            "game_mode": 22,
            "lobby_type": 7,
            "players": [
                {"hero_id": i + 1, "team": i // 5, "team_slot": i % 5 + 1} for i in range(10)
            ],
        },
    }


def test_bundle_roundtrip_and_integrity(tmp_path):
    path = tmp_path / "model.json"
    payload = bundle()
    path.write_text(json.dumps(payload))
    model = ModelBundle.from_path(path)
    assert model.to_dict() == payload
    assert model.meta_snapshot_id is None
    payload["probability_radiant"] = 0.99
    with pytest.raises(ValueError, match="checksum"):
        ModelBundle.from_dict(payload)
    payload["checksum"] = canonical_hash({k: v for k, v in payload.items() if k != "checksum"})
    with pytest.raises(ValueError, match="inconsistent"):
        ModelBundle.from_dict(payload)


def test_prior_is_explicit_and_never_uses_future_or_game_state():
    model = ModelBundle.from_dict(bundle())
    source = observation()
    first = model.predict(source)
    source.update(radiant_win=True, future_events=[999], game_time_s=9999)
    source["data"].update(radiant_score=99, dire_score=1, radiant_lead_raw=99999)
    assert model.predict(source) == first
    assert first["probability_radiant"] == 0.5
    assert first["model_kind"] == "cohort_prior_no_meta_v1"
    assert first["features"] == {"cohort_intercept": 1.0}


def test_unknown_hero_and_unsupported_cohort_unavailable():
    model = ModelBundle.from_dict(bundle())
    source = observation()
    source["data"]["players"][0]["hero_id"] = 99999
    assert model.predict(source)["reason"] == "unknown_hero"
    source = observation()
    source["data"]["game_mode"] = 2
    result = model.predict(source)
    assert result["prediction_status"] == "UNAVAILABLE"
    assert result["probability_radiant"] is None


def test_historical_feature_row_excludes_target_and_future_and_split_purges():
    raw = {
        "match_id": 123,
        "start_time": 1000,
        "duration": 2000,
        "game_mode": 22,
        "lobby_type": 7,
        "radiant_team": [1, 2, 3, 4, 5],
        "dire_team": [6, 7, 8, 9, 10],
        "radiant_win": True,
    }
    first = historical_row(raw)
    raw.update(radiant_win=False, final_kills=100)
    assert first["features"] == historical_row(raw)["features"]
    rows = [dict(first, match_id=str(i), start_time=1000 + i) for i in range(10)]
    split = split_report(rows)
    assert split["purged_counts"]["train"] == 0
    assert split["metrics"] is None
    assert split["quality_claim_permitted"] is False


def test_packaged_artifact_loads_offline():
    path = Path(__file__).resolve().parents[1] / "artifacts/bootstrap_model.json"
    model = ModelBundle.from_path(path)
    assert model.payload["aggregate"]["matches"] > 0


def test_insufficient_real_support_withholds_forecast():
    payload = bundle()
    payload["aggregate"].update(matches=6, radiant_wins=4)
    payload["probability_radiant"] = 5 / 8
    payload["checksum"] = canonical_hash({k: v for k, v in payload.items() if k != "checksum"})
    model = ModelBundle.from_dict(payload)
    result = model.predict(observation())
    assert result["prediction_status"] == "UNAVAILABLE"
    assert result["reason"] == "insufficient_cohort_support"
    assert result["support_matches"] == 6
    assert result["minimum_serving_support"] == 100
    assert result["probability_radiant"] is None


def test_training_match_never_receives_prediction():
    model = ModelBundle.from_dict(bundle())
    source = observation()
    source["source_match_id"] = "1"
    result = model.predict(source)
    assert result["probability_radiant"] is None
    assert result["reason"] == "known_training_outcome"


def test_known_holdout_outcome_is_excluded_without_serving_labels():
    payload = bundle()
    payload["known_outcome_match_id_hashes"].append(canonical_hash("500"))
    payload["checksum"] = canonical_hash({k: v for k, v in payload.items() if k != "checksum"})
    result = ModelBundle.from_dict(payload).predict(observation())
    assert result["probability_radiant"] is None
    assert result["reason"] == "known_completed_outcome"
