import hashlib
import json
from datetime import UTC, datetime, timedelta

from dotapulse.compare_live_sources import compare
from dotapulse.synthetic import demo_frame

START = datetime(2026, 12, 1, tzinfo=UTC)


def game(match, seconds, mode=22):
    return {
        **demo_frame("comparison", 1),
        "match_id": match,
        "last_update_time": (START + timedelta(seconds=seconds)).timestamp(),
        "game_mode": mode,
    }


def poll(second, games, status="NORMALIZED"):
    body = json.dumps(games)
    return {
        "id": f"poll-{second}",
        "received_at": START + timedelta(seconds=second),
        "status": status,
        "raw_body": body,
        "raw_sha": hashlib.sha256(body.encode()).hexdigest(),
    }


def run(od, steam):
    return compare(od, steam, max_skew_seconds=10, stale_seconds=180)


def test_freshness_is_at_common_time_and_gain_counts_distinct_match_ids():
    od = [poll(0, [game("1", -175), game("2", 0), game("3", 1)]), poll(61, [game("2", 60)])]
    steam = [
        poll(10, [game(2, 1), game("4", -170, 1), game("4", -170, 1), game("5", 9, 19)]),
        poll(70, [game("4", 60)]),
    ]
    result = run(od, steam)
    assert result["paired_receipts"] == 2
    counts = result["distinct_fresh_all_pick_matches_in_paired_receipts"]
    assert counts == {
        "opendota": 1,
        "steam": 2,
        "overlap": 1,
        "union": 2,
        "gain_over_opendota": 1,
        "overlap_ids": ["2"],
        "steam_only_ids": ["4"],
        "opendota_only_ids": [],
    }
    assert result["pairs"][0]["fresh_all_pick_matches"]["gain_over_opendota"] == 1


def test_missing_or_unusable_source_has_no_measured_gain_and_no_reuse_of_old_receipt():
    broken = poll(40, [])
    broken["raw_sha"] = "mismatch"
    result = run([poll(0, []), poll(50, [])], [poll(20, []), poll(30, [], "REJECTED"), broken])
    assert result["status"] == "no_comparable_receipts"
    assert result["distinct_fresh_all_pick_matches_in_paired_receipts"] is None
    assert result["providers"]["steam"]["unavailable_receipts"] == 2
    assert result["providers"]["steam"]["successful_empty_receipts"] == 1
    assert result["providers"]["opendota"]["unpaired_successful_receipts"] == 2
    missing = run([poll(0, [])], [])
    assert missing["providers"]["steam"]["receipts"] == 0
    assert missing["distinct_fresh_all_pick_matches_in_paired_receipts"] is None
    empty = run([poll(0, []), poll(3, [])], [poll(5, [])])
    assert empty["paired_receipts"] == 1
    assert empty["providers"]["opendota"]["unpaired_successful_receipts"] == 1
    assert empty["distinct_fresh_all_pick_matches_in_paired_receipts"]["union"] == 0


def test_window_counts_include_unpaired_polls_and_keep_missing_distinct_from_empty():
    result = run([], [poll(0, [game("1", 0), game(1, 0), game("2", -3600)]), poll(25, [])])
    assert result["distinct_fresh_matches_in_window"]["ranked_all_pick"] == {
        "opendota": None,
        "steam": 1,
        "observed_union": 1,
    }
    assert result["pairs_with_steam_gain_over_opendota"]["ranked_all_pick"] is None
    assert result["distinct_fresh_ranked_all_pick_matches_in_paired_receipts"] is None
    empty = run([poll(1, [])], [poll(2, [])])
    assert empty["distinct_fresh_matches_in_window"]["all_pick"] == {
        "opendota": 0,
        "steam": 0,
        "observed_union": 0,
    }
    assert empty["pairs_with_steam_gain_over_opendota"]["all_pick"] == 0


def test_ranked_filter_and_temporal_advantage_remain_distinct_from_whole_window_gain():
    od = [poll(0, []), poll(60, [game(1, 59), game(2, 59, mode=1)])]
    steam = [
        poll(5, [game("1", 4), game("1", 3), game("2", 4, mode=1), game("3", -3595)]),
        poll(65, [game("1", 61), game("4", 62) | {"lobby_type": 1}]),
        poll(120, [game("5", 120)]),
    ]
    result = run(od, steam)
    assert result["pairs_with_steam_gain_over_opendota"] == {"all_pick": 2, "ranked_all_pick": 1}
    ranked = result["distinct_fresh_ranked_all_pick_matches_in_paired_receipts"]
    assert ranked["overlap_ids"] == ["1"]
    assert ranked["gain_over_opendota"] == 0  # Steam saw match 1 first; both saw it this window.
    assert result["distinct_fresh_matches_in_window"] == {
        "all_pick": {"opendota": 2, "steam": 4, "observed_union": 4},
        "ranked_all_pick": {"opendota": 1, "steam": 2, "observed_union": 2},
    }
