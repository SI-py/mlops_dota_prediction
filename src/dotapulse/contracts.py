"""Allowlisted live adapter; every malformed external value raises ValueError.

Final outcomes and identities never cross this boundary.
"""

from __future__ import annotations

import hashlib
import json
import math
from datetime import UTC, datetime
from typing import Any

ADAPTER_VERSION = "opendota_live_v1"
LIVE_ADAPTERS = {
    "opendota": ADAPTER_VERSION,
    "steam": "steam_realtime_v1",
    "valve_league": "valve_league_realtime_v1",
    "valve_ranked": "valve_ranked_realtime_v1",
}


def source_metadata(provider):
    if provider not in LIVE_ADAPTERS:
        raise ValueError("unsupported live source provider")
    return {"source_provider": provider, "source_adapter": LIVE_ADAPTERS[provider]}


def archived_source_metadata(record):
    """Only records predating both provenance fields implicitly use OpenDota v1."""
    if "source_provider" not in record and "source_adapter" not in record:
        return {"source_provider": "opendota", "source_adapter": "opendota_live_v1"}
    metadata = source_metadata(record.get("source_provider"))
    if metadata["source_adapter"] != record.get("source_adapter"):
        raise ValueError("unsupported live source adapter")
    return metadata


def utcnow() -> datetime:
    return datetime.now(UTC)


def parse_time(value: str | float | datetime) -> datetime:
    if isinstance(value, datetime):
        result = value
    elif isinstance(value, str):
        result = datetime.fromisoformat(value)
    elif isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
        try:
            result = datetime.fromtimestamp(value, tz=UTC)
        except (OverflowError, OSError) as error:
            raise ValueError("invalid timestamp range") from error
    else:
        raise ValueError("invalid timestamp")
    if result.tzinfo is None:
        raise ValueError("timestamp must have a timezone")
    return result.astimezone(UTC)


def canonical_hash(value: Any) -> str:
    payload = json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )
    return hashlib.sha256(payload.encode()).hexdigest()


def _int(value: Any, name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValueError(f"{name} must be an integer")  # noqa: TRY004 - uniform adapter rejection contract
    return value


def _id(value: Any, name: str, *, optional: bool = False) -> str | None:
    if isinstance(value, bool):
        raise ValueError(f"{name} must not be boolean")  # noqa: TRY004 - uniform adapter rejection contract
    if optional and value in (None, "", 0, "0"):
        return None
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise ValueError(f"{name} must be a positive decimal integer or string")  # noqa: TRY004 - uniform adapter rejection contract
    text = str(value)
    if not text.isascii() or not text.isdecimal() or int(text) <= 0:
        raise ValueError(f"{name} must be positive")
    return str(int(text))


def normalize_live(raw: dict, received_at: datetime, *, source_provider=None) -> dict:
    """Normalize a snapshot; unsupported but well-formed games remain catalog entries.

    Freshness at processing is intentionally the reducer's responsibility. The raw
    lead is an uninterpreted source value, never an earned-gold feature.
    """
    if not isinstance(raw, dict):
        raise ValueError("live row must be an object")  # noqa: TRY004 - uniform adapter rejection contract
    # Legacy fixtures and synthetic replays use the original adapter contract.
    metadata = source_metadata(source_provider) if source_provider is not None else {}
    received = parse_time(received_at)
    updated = parse_time(raw.get("last_update_time"))
    lobby_id = _id(raw.get("lobby_id"), "lobby_id")
    match_id = _id(raw.get("match_id"), "match_id", optional=True)
    game_time = _int(raw.get("game_time"), "game_time")
    mode = _int(raw.get("game_mode"), "game_mode")
    lobby_type = _int(raw.get("lobby_type"), "lobby_type")
    if not isinstance(raw.get("players"), list):
        raise ValueError("players must be a list")  # noqa: TRY004 - uniform adapter rejection contract
    if len(raw["players"]) > 24:
        raise ValueError("players exceeds adapter limit 24")
    players = []
    for player in raw["players"]:
        if not isinstance(player, dict):
            raise ValueError("player must be an object")  # noqa: TRY004 - uniform adapter rejection contract
        hero = _int(player.get("hero_id"), "hero_id")
        team = _int(player.get("team"), "team")
        slot = _int(player.get("team_slot"), "team_slot")
        if hero < 0 or team not in (0, 1) or slot not in range(1, 6):
            raise ValueError("invalid hero/team/slot")
        players.append({"hero_id": hero, "team": team, "team_slot": slot})
    players.sort(key=lambda p: (p["team"], p["team_slot"], p["hero_id"]))
    data = {"game_mode": mode, "lobby_type": lobby_type, "players": players}
    missing = []
    for field in ("radiant_score", "dire_score", "radiant_lead"):
        value = raw.get(field)
        if value is None:
            missing.append(field)
        else:
            value = _int(value, field)
            if field != "radiant_lead" and value < 0:
                raise ValueError(f"{field} must be nonnegative")
        data["radiant_lead_raw" if field == "radiant_lead" else field] = value
    delay = raw.get("delay")
    if delay is not None and _int(delay, "delay") < 0:
        raise ValueError("delay must be nonnegative")
    quality = {
        "missing_fields": missing,
        "source_age_at_receipt_s": (received - updated).total_seconds(),
        "declared_delay_s": delay,
        "patch_resolution": "unknown",
        "lead_semantics": "unverified_source_value",
    }
    semantic_hash = canonical_hash({"game_time_s": game_time, "data": data})
    observation_id = canonical_hash(
        {
            "source": metadata.get("source_provider", "opendota"),
            "adapter": metadata.get("source_adapter", ADAPTER_VERSION),
            "lobby_id": lobby_id,
            "source_updated_at": updated.isoformat(),
            "semantic_hash": semantic_hash,
        }
    )
    observation = {
        **metadata,
        "source_match_id": match_id,
        "source_lobby_id": lobby_id,
        "source_updated_at": updated.isoformat(),
        "received_at": received.isoformat(),
        "game_time_s": game_time,
        "data": data,
        "quality": quality,
        "semantic_hash": semantic_hash,
        "source_observation_id": observation_id,
    }
    # League affiliation is display metadata. It must not split an identical
    # state reported by two providers or alter the feature/hash contract.
    league_id = raw.get("league_id")
    if source_provider == "valve_ranked":
        if type(league_id) is not int or league_id != 0 or (mode, lobby_type) != (22, 7):
            raise ValueError("ranked detail requires a public ranked match")
        observation["league_id"] = 0
    elif type(league_id) is int and league_id > 0:
        observation["league_id"] = league_id
    elif source_provider == "valve_league":
        raise ValueError("league source requires a positive league_id")
    elif source_provider in ("steam", "opendota") and type(league_id) is int and league_id == 0:
        observation["league_id"] = 0
    observation["eligibility_reason"] = live_eligibility(observation)
    return observation


def live_eligibility(observation, *, cohort_supported=None):
    """Recheck canonical input after policy selection, without changing source fields.

    Callers may supply support from a verified bundle. The adapter's default stays
    ranked 22/7 so older bundles and historical paths retain their contract.
    """
    data = observation["data"]
    players = data["players"]
    if cohort_supported is None:
        cohort_supported = data["game_mode"] == 22 and data["lobby_type"] == 7
    if observation["source_match_id"] is None:
        return "missing_positive_match_id"
    if not cohort_supported:
        return "unsupported_cohort"
    if len(players) != 10 or len({p["hero_id"] for p in players if p["hero_id"] > 0}) != 10:
        return "incomplete_or_duplicate_roster"
    if (
        any(sum(p["team"] == side for p in players) != 5 for side in (0, 1))
        or len({(p["team"], p["team_slot"]) for p in players}) != 10
    ):
        return "invalid_team_roster"
    if observation["game_time_s"] > 14400:
        return "unsupported_game_time"
    if observation["game_time_s"] < 0:
        return "pregame"
    if parse_time(observation["source_updated_at"]) > parse_time(observation["received_at"]):
        return "future_source_timestamp"
    return None


def live_receipt_coverage(
    raw_body, received_at, *, now=None, stale_seconds=180, model_supports_cohort=None,
    source_provider="opendota",
):
    """Aggregate one provider receipt without exposing identities or outcomes.

    Ranked eligibility stays 22/7. Active-model eligibility uses the supplied
    verified cohort policy; both require a valid roster, clock 0..2400 and bounded
    scores. Neither asserts patch resolution, an open session or an available
    forecast. Receipt freshness never substitutes for the source timestamp.
    """
    from collections import Counter

    evaluated = parse_time(now or utcnow())
    received = parse_time(received_at)
    rows = json.loads(raw_body)
    if not isinstance(rows, list) or len(rows) > 1000:
        raise ValueError("invalid bounded live receipt")
    counts = dict.fromkeys(
        (
            "total_rows",
            "all_pick_rows",
            "standard_all_pick_rows",
            "fresh_active_model_eligible_rows",
            "ranked_rows",
            "fresh_rows",
            "fresh_all_pick_rows",
            "fresh_ranked_eligible_rows",
            "invalid_rows",
            "future_source_rows",
        ),
        0,
    )
    counts["total_rows"] = len(rows)
    modes, fresh_modes = Counter(), Counter()
    timestamps = []
    for raw in rows:
        if not isinstance(raw, dict):
            counts["invalid_rows"] += 1
            continue
        mode, lobby = raw.get("game_mode"), raw.get("lobby_type")
        pair = tuple(v if type(v) is int and 0 <= v <= 255 else None for v in (mode, lobby))
        modes[pair] += 1
        all_pick = type(mode) is int and mode in (1, 22)
        ranked = type(mode) is int and mode == 22 and type(lobby) is int and lobby == 7
        counts["all_pick_rows"] += all_pick
        counts["standard_all_pick_rows"] += all_pick and type(lobby) is int and lobby in (0, 1, 7)
        counts["ranked_rows"] += ranked
        fresh = False
        try:
            updated = parse_time(raw.get("last_update_time"))
            timestamps.append(updated)
            age = (evaluated - updated).total_seconds()
            fresh = 0 <= age <= stale_seconds and updated <= received
            counts["future_source_rows"] += updated > received or age < 0
        except (ValueError, TypeError, OverflowError):
            pass
        counts["fresh_rows"] += fresh
        counts["fresh_all_pick_rows"] += fresh and all_pick
        fresh_modes[pair] += fresh
        try:
            obs = normalize_live(raw, received, source_provider=source_provider)
        except (ValueError, TypeError, OverflowError):
            counts["invalid_rows"] += 1
            continue
        scores_valid = all(
            type(obs["data"][k]) is int and 0 <= obs["data"][k] <= 200
            for k in ("radiant_score", "dire_score")
        )
        counts["fresh_ranked_eligible_rows"] += bool(
            fresh
            and obs["eligibility_reason"] is None
            and 0 <= obs["game_time_s"] <= 2400
            and scores_valid
        )
        supported = model_supports_cohort(obs["data"]) if model_supports_cohort else ranked
        counts["fresh_active_model_eligible_rows"] += bool(
            fresh
            and live_eligibility(obs, cohort_supported=supported) is None
            and 0 <= obs["game_time_s"] <= 2400
            and scores_valid
        )
    return {
        "status": "available",
        "source": source_provider,
        "scope": "latest_successful_live_receipt",
        "received_at": received.isoformat(),
        "evaluated_at": evaluated.isoformat(),
        "receipt_age_s": max(0, (evaluated - received).total_seconds()),
        "newest_source_updated_at": max(timestamps).isoformat() if timestamps else None,
        "freshness_seconds": stale_seconds,
        **counts,
        "mode_counts": [
            {
                "game_mode": pair[0],
                "lobby_type": pair[1],
                "rows": count,
                "fresh_rows": fresh_modes[pair],
            }
            for pair, count in sorted(modes.items(), key=lambda item: (-item[1], str(item[0])))
        ],
    }
