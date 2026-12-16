"""Shared, permutation-invariant features and point-in-time hero meta.

Retrospective availability is an explicit simulation, never an actual publication.
No target, final duration, result or player identity enters the feature vector.
"""

from __future__ import annotations

import math
from datetime import UTC, datetime

from .contracts import canonical_hash

POLICY = "META_AS_OF_BINDING_V1"
CONTRACT = "draft_meta_clock_v1"
META_RECIPE = {
    "policy_id": POLICY,
    "window_days": 28,
    "alpha": 50,
    "min_support": 20,
    "cohort": {"game_mode": 22, "lobby_type": 7},
    "lag_policy_version": "retrospective_end_plus_6h_v1",
}


def timestamp(value) -> float:
    if type(value) in (int, float):
        result = float(value)
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None:
            raise ValueError("timestamp timezone required")
        result = parsed.timestamp()
    else:
        raise ValueError("invalid timestamp")
    if not math.isfinite(result):
        raise ValueError("nonfinite timestamp")
    return result


def iso(value: float) -> str:
    return datetime.fromtimestamp(value, UTC).isoformat()


def available_at(row: dict, mode: str = "actual", lag_s: int = 21600) -> float:
    if mode == "reconstructed" and not row.get("is_corrected", False):
        return timestamp(row.get("assumed_available_at", row["estimated_end_at"] + lag_s))
    return max(
        timestamp(row["outcome_available_at"]),
        timestamp(row["first_observed_at"]),
        timestamp(row["estimated_end_at"]),
    )


def build_meta_snapshot(
    rows: list[dict],
    cutoff: float,
    patch_id: str | None,
    calendar_hash: str = "",
    availability_mode: str = "actual",
    exclude_match_id: str | None = None,
    published_at: str | None = None,
    lag_s: int = 21600,
) -> dict:
    if availability_mode not in ("actual", "reconstructed"):
        raise ValueError("unsupported availability mode")
    cutoff = timestamp(cutoff)
    selected = {}
    for row in rows:
        mid = str(row["match_id"])
        end = timestamp(row["estimated_end_at"])
        if (
            mid != exclude_match_id
            and row.get("patch_id") == patch_id
            and cutoff - 28 * 86400 <= end < cutoff
            and available_at(row, availability_mode, lag_s) <= cutoff
        ):
            if mid in selected and selected[mid] != row:
                raise ValueError(
                    "conflicting outcome revisions require an explicit dataset revision"
                )
            selected[mid] = row
    heroes: dict[str, dict] = {}
    for row in selected.values():
        for side, won in (
            ("radiant_heroes", row["radiant_win"]),
            ("dire_heroes", not row["radiant_win"]),
        ):
            for hero in row[side]:
                item = heroes.setdefault(str(hero), {"games": 0, "wins": 0})
                item["games"] += 1
                item["wins"] += int(won)
    now = datetime.now(UTC).isoformat()
    result = {
        "schema_version": 1,
        **META_RECIPE,
        "cutoff": cutoff,
        "patch_id": patch_id,
        "calendar_hash": calendar_hash,
        "published_at": published_at or now,
        "artifact_created_at": now,
        "availability_mode": availability_mode,
        "simulated_published_at": iso(cutoff) if availability_mode == "reconstructed" else None,
        "aggregate": {
            "matches": len(selected),
            "radiant_wins": sum(int(r["radiant_win"]) for r in selected.values()),
        },
        "heroes": heroes,
        "member_match_id_hashes": sorted(canonical_hash(k) for k in selected),
        "source_revisions_hash": canonical_hash(
            sorted(
                (
                    mid,
                    row.get("source_hash"),
                    row.get("revision", 1),
                    row.get("outcome_available_at"),
                )
                for mid, row in selected.items()
            )
        ),
    }
    result["snapshot_id"] = canonical_hash(result)
    result["checksum"] = canonical_hash(result)
    return result


def validate_meta_snapshot(snapshot: dict) -> dict:
    if not isinstance(snapshot, dict):
        raise TypeError("invalid meta snapshot")
    body = {k: v for k, v in snapshot.items() if k != "checksum"}
    if snapshot.get("checksum") != canonical_hash(body):
        raise ValueError("meta checksum mismatch")
    identity = {k: v for k, v in body.items() if k != "snapshot_id"}
    if snapshot.get("snapshot_id") != canonical_hash(identity):
        raise ValueError("meta snapshot identity mismatch")
    if (
        snapshot.get("schema_version") != 1
        or snapshot.get("policy_id") != POLICY
        or any(snapshot.get(k) != v for k, v in META_RECIPE.items())
    ):
        raise ValueError("unsupported meta recipe")
    cutoff = timestamp(snapshot["cutoff"])
    if timestamp(snapshot["published_at"]) < cutoff:
        raise ValueError("publication before cutoff")
    if snapshot.get("availability_mode") not in ("actual", "reconstructed"):
        raise ValueError("invalid meta availability")
    if snapshot.get("patch_id") is not None and not isinstance(snapshot["patch_id"], str):
        raise ValueError("invalid patch bucket")
    counts = snapshot.get("aggregate", {})
    if not isinstance(counts, dict):
        raise TypeError("invalid meta aggregate")
    n, wins = counts.get("matches"), counts.get("radiant_wins")
    if type(n) is not int or type(wins) is not int or not 0 <= wins <= n:
        raise ValueError("invalid meta support")
    members = snapshot.get("member_match_id_hashes")
    if (
        not isinstance(members, list)
        or len(set(members)) != n
        or any(
            not isinstance(m, str) or len(m) != 64 or any(c not in "0123456789abcdef" for c in m)
            for m in members
        )
    ):
        raise ValueError("invalid meta membership")
    heroes = snapshot.get("heroes")
    if not isinstance(heroes, dict) or len(heroes) > 1024:
        raise ValueError("invalid hero aggregates")
    for hero, item in heroes.items():
        if not isinstance(hero, str) or not isinstance(item, dict):
            raise TypeError("invalid hero aggregate types")
        games, hwins = item.get("games"), item.get("wins")
        if (
            not hero.isdigit()
            or int(hero) <= 0
            or type(games) is not int
            or type(hwins) is not int
            or not 0 <= hwins <= games <= n
        ):
            raise ValueError("invalid hero support")
    revision_hash = snapshot.get("source_revisions_hash")
    if not isinstance(revision_hash, str) or len(revision_hash) != 64:
        raise ValueError("invalid meta provenance hash")
    if sum(h["games"] for h in heroes.values()) != n * 10:
        raise ValueError("inconsistent meta hero support")
    if sum(h["wins"] for h in heroes.values()) != n * 5:
        raise ValueError("inconsistent meta hero wins")
    return snapshot


def feature_order(vocabulary: list[int]) -> list[str]:
    return [f"hero_{h}_side" for h in vocabulary] + [
        "clock_minutes",
        "meta_winrate_diff",
        "meta_log_support_diff",
        "meta_min_support",
        "meta_low_support_fraction",
        "meta_prior_radiant",
    ]


def feature_vector(observation: dict, snapshot: dict, vocabulary: list[int]) -> list[float]:
    """The identical transform is called by trainer and serving; no artifact IO."""
    players = observation["data"]["players"]
    radiant = {p["hero_id"] for p in players if p["team"] == 0}
    dire = {p["hero_id"] for p in players if p["team"] == 1}
    if len(radiant) != 5 or len(dire) != 5 or radiant & dire:
        raise ValueError("invalid roster")
    if not (radiant | dire).issubset(vocabulary):
        raise ValueError("unknown hero")
    clock = observation["game_time_s"]
    if type(clock) not in (int, float) or not math.isfinite(clock) or clock < 0:
        raise ValueError("invalid clock")
    stats = snapshot["heroes"]
    alpha, minimum = snapshot["alpha"], snapshot["min_support"]

    def hero_stats(hero):
        entry = stats.get(str(hero), {"games": 0, "wins": 0})
        games = entry["games"]
        return (entry["wins"] + alpha * 0.5) / (games + alpha), games

    rstats, dstats = [hero_stats(h) for h in sorted(radiant)], [hero_stats(h) for h in sorted(dire)]
    all_stats = rstats + dstats
    n = snapshot["aggregate"]["matches"]
    vector = [float((h in radiant) - (h in dire)) for h in vocabulary]
    vector += [
        min(math.floor(clock / 60), 120) / 60,
        (sum(p for p, _ in rstats) - sum(p for p, _ in dstats)) / 5,
        (sum(math.log1p(n) for _, n in rstats) - sum(math.log1p(n) for _, n in dstats)) / 5,
        math.log1p(min(n for _, n in all_stats)),
        sum(n < minimum for _, n in all_stats) / 10,
        (snapshot["aggregate"]["radiant_wins"] + 1) / (n + 2),
    ]
    return vector


def row_observation(row: dict, game_time_s: int) -> dict:
    return {
        "source_match_id": str(row["match_id"]),
        "game_time_s": game_time_s,
        "data": {
            "game_mode": 22,
            "lobby_type": 7,
            "players": [
                {"hero_id": hero, "team": side}
                for side, key in enumerate(("radiant_heroes", "dire_heroes"))
                for hero in row[key]
            ],
        },
    }
