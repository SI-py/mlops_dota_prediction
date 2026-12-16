"""Offline paired evidence only: no fitting, feature promotion or raw identity output."""

from __future__ import annotations

import math
from collections import Counter
from itertools import pairwise

from .contracts import normalize_live, parse_time
from .live_feature_audit import is_opendota_live_receipt


class PairRejected(ValueError):
    """An observation pair fails identity, cohort or roster checks."""


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def _parsed_players(match):
    if not isinstance(match, dict):
        raise PairRejected("parsed_not_object")
    if match.get("game_mode") != 22 or match.get("lobby_type") != 7:
        raise PairRejected("parsed_cohort")
    if (
        type(match.get("radiant_win")) is not bool
        or not _finite(match.get("duration"))
        or match["duration"] <= 0
    ):
        raise PairRejected("not_completed")
    players = match.get("players")
    if (
        not isinstance(players, list)
        or len(players) != 10
        or not all(isinstance(p, dict) for p in players)
    ):
        raise PairRejected("parsed_roster")
    heroes = [p.get("hero_id") for p in players]
    slots = [p.get("player_slot") for p in players]
    if (
        any(type(h) is not int or h <= 0 for h in heroes)
        or len(set(heroes)) != 10
        or any(type(slot) is not int for slot in slots)
        or set(slots) != {0, 1, 2, 3, 4, 128, 129, 130, 131, 132}
    ):
        raise PairRejected("parsed_roster")
    return sorted(players, key=lambda p: p["player_slot"])


def historical_features_at(match: dict, clock: int, *, max_age_seconds: int = 60) -> dict:
    """Causal values from a full raw match; outcomes/final statistics never returned.

    Future timestamps must still form a structurally valid strictly ordered series,
    but future values/events do not affect features at clock. A selected missing or
    invalid observation rejects that feature, never substitutes zero.
    """
    _validate_age(max_age_seconds)
    if type(clock) is not int or clock < 0:
        raise PairRejected("invalid_live_clock")
    players = _parsed_players(match)
    if clock >= match["duration"]:
        raise PairRejected("clock_at_or_after_completion")
    result = {}
    for field in ("networth_t", "gold_t", "xp_t"):
        sides, selected_times, reason = [0, 0], [], None
        for player in players:
            times, values = player.get("times"), player.get(field)
            if (
                not isinstance(times, list)
                or not isinstance(values, list)
                or not times
                or len(times) != len(values)
            ):
                reason = "missing_or_unaligned_series"
                break
            if not all(_finite(t) for t in times) or any(b <= a for a, b in pairwise(times)):
                reason = "invalid_series_clock"
                break
            indices = [i for i, t in enumerate(times) if t <= clock]
            if not indices:
                reason = "no_past_value"
                break
            index = indices[-1]
            timestamp, value = times[index], values[index]
            if not all(_finite(v) and v >= 0 for v in values[: index + 1]):
                reason = "invalid_selected_value"
                break
            if clock - timestamp > max_age_seconds:
                reason = "selected_value_too_old"
                break
            selected_times.append(timestamp)
            sides[int(player["player_slot"] >= 128)] += value
        if reason:
            result[field] = {"status": reason}
        elif len(set(selected_times)) != 1:
            result[field] = {"status": "unaligned_player_clocks"}
        else:
            age = clock - selected_times[0]
            result[field] = {
                "status": "available",
                "radiant_minus_dire": sides[0] - sides[1],
                "radiant": sides[0],
                "dire": sides[1],
                "age_s": age,
                "alignment": "exact" if age == 0 else "nearby",
            }
    sides, reason = [0, 0], None
    for player in players:
        events = player.get("kills_log")
        if not isinstance(events, list):
            reason = "missing_kills_log"
            break
        if any(not isinstance(e, dict) or not _finite(e.get("time")) for e in events):
            reason = "invalid_kill_event_time"
            break
        sides[int(player["player_slot"] >= 128)] += sum(e["time"] < clock for e in events)
    result["credited_hero_kills"] = (
        {"status": reason}
        if reason
        else {
            "status": "available",
            "radiant": sides[0],
            "dire": sides[1],
            "boundary": "strictly_before_live_clock",
            "semantics": "not_proven_team_score",
        }
    )
    return result


def _summary(values):
    return {
        "comparisons": len(values),
        "exact_value_matches": sum(v == 0 for v in values),
        "mean_signed_error": sum(values) / len(values) if values else None,
        "min_signed_error": min(values, default=None),
        "max_signed_error": max(values, default=None),
    }


def audit_live_pairs(live_receipts, parsed_matches, *, max_age_seconds=60):
    """Aggregate-only report; signed error is live source minus reconstructed value."""
    _validate_age(max_age_seconds)
    observations, rejected = {}, Counter()
    matches = {}
    for match in parsed_matches:
        if not isinstance(match, dict):
            rejected["parsed_not_object"] += 1
            continue
        matches[str(match.get("match_id"))] = match
    raw_count, eligible_receipt_rows = 0, 0
    for receipt in live_receipts:
        if not isinstance(receipt, dict):
            rejected["receipt_not_object"] += 1
            continue
        if not is_opendota_live_receipt(receipt):
            rejected["not_real_live_receipt"] += 1
            continue
        rows = receipt.get("rows", [])
        if not isinstance(rows, list):
            rejected["receipt_rows_not_list"] += 1
            continue
        for raw in rows:
            raw_count += 1
            try:
                obs = normalize_live(raw, parse_time(receipt.get("received_at")))
            except (ValueError, TypeError, OverflowError):
                rejected["invalid_live_observation"] += 1
                continue
            if obs["eligibility_reason"]:
                rejected["live_" + obs["eligibility_reason"]] += 1
                continue
            eligible_receipt_rows += 1
            key = obs["source_observation_id"]
            previous = observations.get(key)
            if previous is None or parse_time(obs["received_at"]) < parse_time(
                previous[1]["received_at"]
            ):
                observations[key] = (raw, obs)
    availability = {
        field: Counter() for field in ("networth_t", "gold_t", "xp_t", "credited_hero_kills")
    }
    errors = {
        field: {alignment: [] for alignment in ("exact", "nearby")}
        for field in ("networth_t", "gold_t")
    }
    ages = {field: [] for field in ("networth_t", "gold_t", "xp_t")}
    score_errors = {"radiant": [], "dire": []}
    paired, building_presence = 0, 0
    paired_matches, feature_matches = set(), set()
    paired_freshness = Counter()
    joint_comparisons, joint_exact = 0, 0
    trajectories = {}
    for raw, obs in observations.values():
        trajectories.setdefault(obs["source_match_id"], []).append(obs)
        match = matches.get(obs["source_match_id"])
        if match is None:
            rejected["no_matching_completed_detail"] += 1
            continue
        try:
            players = _parsed_players(match)
            expected = {
                (p["hero_id"], int(p["player_slot"] >= 128), (p["player_slot"] % 128) + 1)
                for p in players
            }
            actual = {(p["hero_id"], p["team"], p["team_slot"]) for p in obs["data"]["players"]}
            if expected != actual:
                raise PairRejected("live_parsed_roster_mismatch")
            features = historical_features_at(
                match, obs["game_time_s"], max_age_seconds=max_age_seconds
            )
        except PairRejected as error:
            rejected[str(error)] += 1
            continue
        paired += 1
        paired_matches.add(obs["source_match_id"])
        fresh = 0 <= obs["quality"]["source_age_at_receipt_s"] <= 180
        paired_freshness["fresh_at_first_receipt" if fresh else "stale_at_first_receipt"] += 1
        if any(feature["status"] == "available" for feature in features.values()):
            feature_matches.add(obs["source_match_id"])
        building_presence += "building_state" in raw
        for field, feature in features.items():
            availability[field][feature["status"]] += 1
            if feature["status"] != "available":
                continue
            if field in ages:
                ages[field].append(feature["age_s"])
            if field in errors and obs["data"]["radiant_lead_raw"] is not None:
                errors[field][feature["alignment"]].append(
                    obs["data"]["radiant_lead_raw"] - feature["radiant_minus_dire"]
                )
            if field == "credited_hero_kills":
                if all(obs["data"][side + "_score"] is not None for side in score_errors):
                    joint_comparisons += 1
                    joint_exact += all(
                        obs["data"][side + "_score"] == feature[side] for side in score_errors
                    )
                for side, side_errors in score_errors.items():
                    score = obs["data"][side + "_score"]
                    if score is not None:
                        side_errors.append(score - feature[side])
    fresh_trajectories = {
        key: [obs for obs in rows if 0 <= obs["quality"]["source_age_at_receipt_s"] <= 180]
        for key, rows in trajectories.items()
    }
    fresh_trajectories = {key: rows for key, rows in fresh_trajectories.items() if rows}
    return {
        "schema_version": 1,
        "status": "AUDIT_ONLY_NO_SEMANTIC_PARITY_CLAIM",
        "raw_live_rows": raw_count,
        "distinct_eligible_observations": len(observations),
        "paired_observations": paired,
        "paired_unique_matches": len(paired_matches),
        "parsed_feature_unique_matches": len(feature_matches),
        "paired_freshness": dict(paired_freshness),
        "score_joint_exact": {"comparisons": joint_comparisons, "matches": joint_exact},
        "eligible_receipt_rows": eligible_receipt_rows,
        "cached_repeat_rows": eligible_receipt_rows - len(observations),
        "dedup_policy": "source_observation_id_earliest_receipt",
        "freshness_seconds": 180,
        "max_series_age_seconds": max_age_seconds,
        "rejections": dict(rejected),
        "feature_availability": {k: dict(v) for k, v in availability.items()},
        "lead_errors_live_minus_reconstructed": {
            k: {a: _summary(v) for a, v in groups.items()} for k, groups in errors.items()
        },
        "selected_age_s": {
            k: {"count": len(v), "min": min(v, default=None), "max": max(v, default=None)}
            for k, v in ages.items()
        },
        "score_errors_live_minus_credited_kills": {k: _summary(v) for k, v in score_errors.items()},
        "building_state": {
            "paired_presence": building_presence,
            "interpretation": "opaque_not_decoded",
        },
        "trajectory": _trajectory_summary(trajectories),
        "fresh_at_first_receipt_trajectory": _trajectory_summary(fresh_trajectories),
        "limitations": [
            "No interpolation; at most 60s past values by default",
            "Kills log is credited hero kills, not proven team score",
            "Outcome only checks completion and is excluded from features",
            "No model fitting or production changes",
            "Eligible audit observations are not production-admitted sessions",
        ],
    }


def _validate_age(value):
    if type(value) is not int or not 0 <= value <= 60:
        raise ValueError("max_age_seconds must be an integer in 0..60")


def _trajectory_summary(trajectories):
    first_clocks, gaps, receipt_gaps, regressions = [], [], [], 0
    for rows in trajectories.values():
        ordered = sorted(
            rows, key=lambda o: (parse_time(o["received_at"]), parse_time(o["source_updated_at"]))
        )
        first_clocks.append(ordered[0]["game_time_s"])
        for previous, current in pairwise(ordered):
            delta = current["game_time_s"] - previous["game_time_s"]
            regressions += delta < 0
            receipt_gaps.append(
                (
                    parse_time(current["received_at"]) - parse_time(previous["received_at"])
                ).total_seconds()
            )
            if delta >= 0:
                gaps.append(delta)
    return {
        "matches": len(trajectories),
        "order": "earliest_receipt_per_source_observation",
        "first_seen_scope": "first within exported receipt window; earlier lifetime history may be absent",
        "first_seen_clock_min": min(first_clocks, default=None),
        "first_seen_clock_max": max(first_clocks, default=None),
        "max_nonnegative_clock_gap_s": max(gaps, default=None),
        "max_receipt_gap_s": max(receipt_gaps, default=None),
        "clock_regressions": regressions,
    }
