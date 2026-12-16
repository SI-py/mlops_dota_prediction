from datetime import UTC, datetime

import pytest

from dotapulse.live_feature_audit import (
    assert_no_target_leakage,
    audit_live_features,
    field_profile,
)

NOW = datetime(2026, 12, 9, 18, tzinfo=UTC)


def live(**changes):
    row = {
        "lobby_id": "123",
        "match_id": "456",
        "game_time": 600,
        "last_update_time": NOW.timestamp(),
        "game_mode": 22,
        "lobby_type": 7,
        "players": [
            {
                "hero_id": i + 1,
                "team": i // 5,
                "team_slot": i % 5 + 1,
                "net_worth": 2000,
                "level": 8,
            }
            for i in range(10)
        ],
        "radiant_score": 8,
        "dire_score": 5,
        "radiant_lead": -100,
    }
    return row | changes


def receipt(rows, **changes):
    return {
        "endpoint": "live",
        "source_mode": "LIVE_POLL",
        "received_at": NOW.isoformat(),
        "rows": rows,
    } | changes


def test_raw_presence_does_not_promote_player_economy_to_allowlist():
    report = audit_live_features([], [receipt([live(net_worth=20000)])], as_of=NOW)
    assert report["live"]["raw_fields"]["net_worth"]["valid"] == 1
    assert report["live"]["raw_player_fields"]["net_worth"]["valid"] == 10
    assert report["live"]["normalized_fields"]["net_worth"]["present"] == 0
    assert report["status"] == "BLOCKED_UNPROVEN_INGAME_PARITY"


def test_synthetic_and_unspecified_provenance_never_count_as_live():
    report = audit_live_features(
        [], [receipt([live()], source_mode="SYNTHETIC"), receipt([live()], source_mode=None)]
    )
    assert report["live"]["real_rows"] == 0
    assert report["live"]["synthetic_or_unverified_rows"] == 2
    assert report["live"]["normalized_rows"] == 0


def test_stale_now_does_not_rewrite_fresh_at_receipt():
    report = audit_live_features([], [receipt([live()])], as_of=NOW.timestamp() + 181)
    assert report["live"]["clock"] == {"fresh_at_receipt": 1, "not_fresh_as_of": 1}
    unspecified = audit_live_features([], [receipt([live()])])
    assert "fresh_as_of" not in unspecified["live"]["clock"]


def test_invalid_missing_nonfinite_and_zero_are_distinct():
    stats = field_profile(
        [
            {},
            {"gold": None},
            {"gold": float("nan")},
            {"gold": float("inf")},
            {"gold": False},
            {"gold": -1},
            {"gold": 0},
        ],
        ["gold"],
    )
    assert stats["gold"] == {"rows": 7, "present": 6, "nonnull": 5, "valid": 1}


def test_final_cards_are_not_parsed_series():
    report = audit_live_features([{"radiant_win": True, "duration": 3000}], [])
    assert report["historical"]["ingame_trajectory_proven"] is False
    assert report["parsed"]["matches"] == 0


@pytest.mark.parametrize("field", ["radiant_win", "duration", "xp_per_min", "net_worth"])
def test_nested_target_leakage_hard_fails(field):
    with pytest.raises(ValueError, match="target_leakage"):
        audit_live_features([], [], feature_payloads=[{"players": [{field: 1}]}])
    assert_no_target_leakage({"net_worth_at_snapshot": 100, "radiant_lead_raw": -100})


def test_parsed_arrays_require_finite_aligned_values_and_monotonic_clock():
    parsed = [
        {
            "version": 21,
            "players": [
                {"times": [0, 60], "gold_t": [0, 100], "xp_t": [0], "lh_t": [0, float("nan")]},
                {"times": [60, 0], "gold_t": [100, 200]},
            ],
        }
    ]
    result = audit_live_features([], [], parsed)["parsed"]["player_series"]
    assert result["gold_t"] == {"valid_aligned_series": 1, "invalid_clock": 1}
    assert result["xp_t"] == {"unaligned": 1, "missing": 1}
    assert result["lh_t"] == {"invalid_values": 1, "missing": 1}


def test_vocabulary_and_source_sign_are_not_assumed_parity():
    report = audit_live_features(
        [{"radiant_heroes": [1], "dire_heroes": [2]}],
        [receipt([live()])],
        known_hero_ids=range(1, 10),
    )
    assert report["vocabulary"]["unknown_live_hero_ids"] == [10]
    assert report["live"]["normalized_fields"]["radiant_lead_raw"]["valid"] == 1
    assert report["parity"]["side_mapping_empirically_verified"] is False
    assert "unverified" in report["parity"]["lead_semantics"]


def test_adapter_rejections_are_counted_without_fabricated_normalized_rows():
    report = audit_live_features([], [receipt([live(radiant_score=True), live()])])
    assert report["live"]["real_rows"] == 2
    assert report["live"]["normalized_rows"] == 1
    assert sum(report["live"]["errors"].values()) == 1


def test_networth_events_and_exact_clock_pairs_are_distinct_from_semantics():
    parsed = [
        {
            "match_id": 456,
            "version": 22,
            "objectives": [{"time": 300}],
            "players": [
                {"times": [0, 600], "networth_t": [500, 3000], "kills_log": [{"time": 400}]}
                for _ in range(10)
            ],
        }
    ]
    result = audit_live_features([], [receipt([live()])], parsed)
    assert result["parsed"]["player_series"]["networth_t"] == {"valid_aligned_series": 10}
    assert result["parsed"]["exact_clock_candidate_observations"] == 1
    assert result["parsed"]["event_presence"]["kill_events_with_finite_time"] == 10
    assert result["feature_semantics"]["score"]["status"] == "semantic_parity_unverified"


def test_historical_availability_is_not_inferred_from_start_or_end():
    result = audit_live_features(
        [
            {"start_time": 100, "estimated_end_at": 200},
            {"start_time": 600, "first_observed_at": NOW.isoformat()},
        ],
        [],
    )
    metadata = result["metadata"]["historical_temporal_provenance"]
    assert metadata["counts"]["outcome_available_at_missing_or_invalid"] == 2
    assert metadata["max_gap_between_observed_starts_s"] == 500


def test_presence_counts_are_integers_and_never_serialize_raw_personal_values():
    import json

    row = live(
        display_name="PRIVATE_PERSON", optional=None, nested=[{"name": "PRIVATE_NESTED_PERSON"}]
    )
    report = audit_live_features([], [receipt([row, row])])
    for key in ("raw_field_presence", "normalized_field_presence"):
        assert all(type(count) is int for count in report["live"][key].values())
        assert report["live"][key]["players"] == 2
    text = json.dumps(report, allow_nan=False)
    assert "PRIVATE_PERSON" not in text
    assert "PRIVATE_NESTED_PERSON" not in text


def test_cached_repeats_are_not_independent_and_cohort_freshness_is_separate():
    ranked = live(building_state=123)
    unranked = live(game_mode=1, match_id="999")
    stale = live(match_id="777", last_update_time=NOW.timestamp() - 181)
    report = audit_live_features([], [receipt([ranked, unranked, stale])] * 3, as_of=NOW)
    subsets = report["live"]["subsets"]
    assert subsets["all"]["raw_rows"] == 9
    assert subsets["all"]["distinct_source_observations"] == 3
    assert subsets["ranked_all_pick_22_7"]["raw_rows"] == 6
    assert subsets["ranked_all_pick_22_7"]["fresh_as_of_distinct"] == 1
    assert subsets["eligible_fresh_at_receipt"]["raw_rows"] == 3
    assert subsets["eligible_fresh_at_receipt"]["distinct_source_observations"] == 1
    assert subsets["ranked_all_pick_22_7"]["raw_fields"]["building_state"]["valid"] == 3


@pytest.mark.parametrize("players", [1, {}, "invalid"])
def test_malformed_player_container_is_reported_without_crashing(players):
    report = audit_live_features([], [receipt([live(players=players)])], [{"players": players}])
    assert report["live"]["normalized_rows"] == 0
    assert report["parsed"]["players"] == 0
