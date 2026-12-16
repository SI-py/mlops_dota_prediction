import copy
from datetime import UTC, datetime

import pytest

from dotapulse.contracts import normalize_live, parse_time

NOW = datetime(2026, 12, 9, tzinfo=UTC)


def raw_snapshot():
    return {
        "match_id": "9000000001",
        "lobby_id": "30144818481261156",
        "game_mode": 22,
        "lobby_type": 7,
        "game_time": 600,
        "last_update_time": int(NOW.timestamp()) - 10,
        "radiant_score": 8,
        "dire_score": 7,
        "radiant_lead": 1234,
        "players": [
            {
                "hero_id": i + 1,
                "team": i // 5,
                "team_slot": i % 5 + 1,
                "account_id": 987654,
                "name": "private",
            }
            for i in range(10)
        ],
    }


def test_forbidden_fields_and_future_tail_do_not_affect_input():
    raw = raw_snapshot()
    expected = normalize_live(raw, NOW)
    altered = copy.deepcopy(raw)
    altered.update(
        radiant_win=True, chat=["private"], future_events=[{"time": 9000}], duration=9000
    )
    altered["players"][0].update(account_id=555, name="another", kills=99)
    assert normalize_live(altered, NOW) == expected
    assert "account_id" not in str(expected)
    assert "radiant_win" not in str(expected)


def test_timestamp_heartbeat_preserves_semantics_but_changes_observation_id():
    raw = raw_snapshot()
    first = normalize_live(raw, NOW)
    raw["last_update_time"] += 1
    second = normalize_live(raw, NOW)
    assert first["semantic_hash"] == second["semantic_hash"]
    assert first["source_observation_id"] != second["source_observation_id"]
    raw["radiant_score"] += 1
    assert normalize_live(raw, NOW)["semantic_hash"] != first["semantic_hash"]


def test_roster_order_canonical_and_large_ids_preserved():
    raw = raw_snapshot()
    first = normalize_live(raw, NOW)
    raw["players"].reverse()
    assert normalize_live(raw, NOW) == first
    assert first["source_lobby_id"] == "30144818481261156"


@pytest.mark.parametrize(
    "field,value,reason",
    [
        ("match_id", "0", "missing_positive_match_id"),
        ("game_mode", 2, "unsupported_cohort"),
        ("game_time", -1, "pregame"),
        ("players", [], "incomplete_or_duplicate_roster"),
    ],
)
def test_catalog_only_states(field, value, reason):
    raw = raw_snapshot()
    raw[field] = value
    assert normalize_live(raw, NOW)["eligibility_reason"] == reason


@pytest.mark.parametrize(
    "field,value",
    [
        ("last_update_time", float("nan")),
        ("radiant_lead", float("inf")),
        ("game_time", True),
        ("lobby_id", 30144818481261156.0),
        ("radiant_score", -2),
    ],
)
def test_invalid_structural_values_raise(field, value):
    raw = raw_snapshot()
    raw[field] = value
    with pytest.raises(ValueError):
        normalize_live(raw, NOW)


def test_future_timestamp_and_naive_time_rejected():
    raw = raw_snapshot()
    raw["last_update_time"] = NOW.timestamp() + 1
    assert normalize_live(raw, NOW)["eligibility_reason"] == "future_source_timestamp"
    with pytest.raises(ValueError):
        parse_time(datetime(2026, 12, 9))
