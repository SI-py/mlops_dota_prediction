from copy import deepcopy

import pytest

from dotapulse.live_feature_pairs import PairRejected, audit_live_pairs, historical_features_at


def match():
    return {
        "match_id": 456,
        "game_mode": 22,
        "lobby_type": 7,
        "duration": 3000,
        "radiant_win": True,
        "players": [
            {
                "hero_id": i + 1,
                "player_slot": i if i < 5 else i + 123,
                "times": [0, 60, 120],
                "networth_t": [500, 1000 + i, 9000],
                "gold_t": [500, 1500 + i, 9999],
                "xp_t": [0, 500 + i, 8000],
                "kills_log": [{"time": 59}, {"time": 60}, {"time": 120}],
                "kills": 30,
                "gold_per_min": 900,
            }
            for i in range(10)
        ],
    }


def receipt(clock=60):
    return {
        "endpoint": "live",
        "source_mode": "LIVE_POLL",
        "received_at": 1000,
        "rows": [
            {
                "match_id": 456,
                "lobby_id": 123,
                "game_mode": 22,
                "lobby_type": 7,
                "game_time": clock,
                "last_update_time": 999,
                "radiant_lead": -25,
                "radiant_score": 5,
                "dire_score": 5,
                "building_state": 123,
                "players": [
                    {"hero_id": i + 1, "team": i // 5, "team_slot": i % 5 + 1} for i in range(10)
                ],
            }
        ],
    }


def test_future_values_events_final_statistics_and_winner_do_not_change_features():
    source = match()
    before = historical_features_at(source, 60)
    changed = deepcopy(source)
    changed["radiant_win"] = False
    changed["duration"] = 9999
    for player in changed["players"]:
        for field in ("networth_t", "gold_t", "xp_t"):
            player[field][-1] = 12345678
        player["kills_log"].append({"time": 1000})
        player["kills"] = 999
        player["gold_per_min"] = 8888
    assert historical_features_at(changed, 60) == before
    assert before["credited_hero_kills"]["radiant"] == 5
    assert "radiant_win" not in before


def test_past_only_exact_nearby_and_age_limit():
    assert historical_features_at(match(), 60)["networth_t"]["alignment"] == "exact"
    nearby = historical_features_at(match(), 119)["networth_t"]
    assert nearby["alignment"] == "nearby" and nearby["age_s"] == 59
    assert nearby["radiant_minus_dire"] == -25
    assert historical_features_at(match(), 181)["networth_t"]["status"] == "selected_value_too_old"


@pytest.mark.parametrize(
    "mutation, reason",
    [
        (lambda p: p.update(networth_t=None), "missing_or_unaligned_series"),
        (lambda p: p.update(times=[0, 60, 60]), "invalid_series_clock"),
        (lambda p: p.update(networth_t=[500, float("nan"), 9000]), "invalid_selected_value"),
        (lambda p: p.update(times=[70, 80, 120]), "no_past_value"),
    ],
)
def test_missing_or_malformed_rejects_feature_without_zero(mutation, reason):
    source = match()
    mutation(source["players"][0])
    result = historical_features_at(source, 60)["networth_t"]
    assert result == {"status": reason}


def test_exact_id_roster_and_dedup_validation():
    report = audit_live_pairs([receipt(), receipt()], [match()])
    assert report["distinct_eligible_observations"] == 1
    assert report["paired_observations"] == 1
    assert (
        report["lead_errors_live_minus_reconstructed"]["networth_t"]["exact"]["exact_value_matches"]
        == 1
    )
    changed = match()
    changed["players"][0]["hero_id"] = 999
    assert audit_live_pairs([receipt()], [changed])["rejections"] == {
        "live_parsed_roster_mismatch": 1
    }
    changed["match_id"] = 888
    assert audit_live_pairs([receipt()], [changed])["rejections"] == {
        "no_matching_completed_detail": 1
    }


def test_missing_networth_never_inferred_from_earned_gold():
    source = match()
    for player in source["players"]:
        del player["networth_t"]
    report = audit_live_pairs([receipt()], [source])
    assert report["lead_errors_live_minus_reconstructed"]["networth_t"]["exact"]["comparisons"] == 0
    assert report["lead_errors_live_minus_reconstructed"]["gold_t"]["exact"]["comparisons"] == 1


def test_bad_roster_and_bad_event_timestamp_are_rejected():
    source = match()
    source["players"][0]["player_slot"] = 5
    with pytest.raises(PairRejected, match="parsed_roster"):
        historical_features_at(source, 60)
    source = match()
    source["players"][0]["kills_log"] = [{"time": None}]
    assert historical_features_at(source, 60)["credited_hero_kills"] == {
        "status": "invalid_kill_event_time"
    }


def test_first_receipt_freshness_survives_later_cached_receipts():
    first, cached = receipt(), receipt()
    cached["received_at"] = 2000
    report = audit_live_pairs([cached, first], [match()])
    assert report["paired_unique_matches"] == 1
    assert report["parsed_feature_unique_matches"] == 1
    assert report["paired_freshness"] == {"fresh_at_first_receipt": 1}
    assert report["score_joint_exact"] == {"comparisons": 1, "matches": 1}
    assert report["cached_repeat_rows"] == 1
    assert report["fresh_at_first_receipt_trajectory"]["matches"] == 1


def test_first_seen_uses_receipt_order_and_counts_clock_regression():
    first, next_receipt = receipt(clock=100), receipt(clock=90)
    next_receipt["received_at"] = 1100
    next_receipt["rows"][0]["last_update_time"] = 998
    report = audit_live_pairs([next_receipt, first], [match()])
    assert report["trajectory"]["first_seen_clock_min"] == 100
    assert report["trajectory"]["clock_regressions"] == 1
    assert report["trajectory"]["max_receipt_gap_s"] == 100


@pytest.mark.parametrize("age", [-1, 61, True, 1.5, None])
def test_age_policy_cannot_allow_more_than_sixty_seconds(age):
    with pytest.raises(ValueError, match="max_age_seconds"):
        audit_live_pairs([], [], max_age_seconds=age)
    with pytest.raises(ValueError, match="max_age_seconds"):
        historical_features_at(match(), 60, max_age_seconds=age)


def test_ended_clock_and_malformed_containers_rejected():
    report = audit_live_pairs(
        [receipt(clock=3000), {"source_mode": "LIVE_POLL", "endpoint": "live", "rows": 1}, 1],
        [match(), 1],
    )
    assert report["paired_observations"] == 0
    assert report["rejections"]["clock_at_or_after_completion"] == 1
    assert report["rejections"]["receipt_rows_not_list"] == 1
    assert report["rejections"]["parsed_not_object"] == 1


def test_opendota_audits_do_not_count_a_steam_receipt_with_a_generic_live_endpoint():
    from dotapulse.live_feature_audit import audit_live_features

    steam = {**receipt(), "source_provider": "steam", "source_adapter": "steam_realtime_v1"}
    incoming = [steam, receipt()]
    assert audit_live_pairs(incoming, [match()])["rejections"] == {"not_real_live_receipt": 1}
    audit = audit_live_features([], incoming)
    assert audit["live"]["synthetic_or_unverified_rows"] == 1
