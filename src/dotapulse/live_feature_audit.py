"""Pure, offline evidence audit. Presence never establishes semantic feature parity.

Receipts are explicit envelopes: endpoint, source_mode, received_at, rows. Only
LIVE_POLL /live receipts count as real live evidence. No network or database IO.
"""

from __future__ import annotations

import math
from collections import Counter
from collections.abc import Iterable, Mapping
from itertools import pairwise

from .contracts import archived_source_metadata, normalize_live, parse_time

TARGET_FIELDS = frozenset(
    {
        "radiant_win",
        "winner",
        "win",
        "outcome",
        "label",
        "target",
        "duration",
        "estimated_end_at",
        "outcome_available_at",
        "final_score",
        "total_gold",
        "gold_per_min",
        "xp_per_min",
        "hero_damage",
        "tower_damage",
        "net_worth",
    }
)
LIVE_FIELDS = (
    "game_time",
    "radiant_score",
    "dire_score",
    "radiant_lead",
    "gold",
    "xp",
    "net_worth",
    "tower_state",
    "barracks_state",
    "building_state",
    "tower_state_radiant",
    "tower_state_dire",
    "barracks_state_radiant",
    "barracks_state_dire",
    "patch",
)
PLAYER_FIELDS = (
    "hero_id",
    "team",
    "team_slot",
    "level",
    "kills",
    "deaths",
    "assists",
    "gold",
    "xp",
    "net_worth",
    "networth",
    "last_hits",
    "denies",
)
NORMALIZED_FIELDS = (
    "radiant_score",
    "dire_score",
    "radiant_lead_raw",
    "gold",
    "xp",
    "net_worth",
    "tower_state",
    "barracks_state",
    "building_state",
    "tower_state_radiant",
    "tower_state_dire",
    "barracks_state_radiant",
    "barracks_state_dire",
    "patch",
)


def assert_no_target_leakage(features: Mapping) -> None:
    """Hard fail on outcome/postgame fields in a proposed model feature payload.

    This is deliberately separate from raw /matches inspection, where a label is
    expected. Only explicitly audited point-in-time fields may bypass this check
    by receiving a distinct, documented name (e.g. net_worth_at_snapshot).
    """
    found = []

    def visit(value, path):
        if isinstance(value, Mapping):
            for key, child in value.items():
                current = f"{path}.{key}" if path else str(key)
                if str(key).lower() in TARGET_FIELDS:
                    found.append(current)
                visit(child, current)
        elif isinstance(value, (list, tuple)):
            for index, child in enumerate(value):
                visit(child, f"{path}[{index}]")

    visit(features, "")
    if found:
        raise ValueError("target_leakage:" + ",".join(sorted(found)))


def _number(value):
    return type(value) in (int, float) and math.isfinite(value)


def _valid(field, value):
    if not _number(value):
        return False
    if field in {"radiant_lead", "radiant_lead_raw"}:
        return type(value) is int
    if field == "team":
        return type(value) is int and value in (0, 1)
    if field == "team_slot":
        return type(value) is int and value in range(1, 6)
    if field == "hero_id":
        return type(value) is int and value > 0
    return type(value) is int and value >= 0


def field_profile(rows: Iterable[Mapping], fields: Iterable[str]) -> dict:
    """Count keys, nonnull values and valid finite dimensions separately."""
    rows = list(rows)
    return {
        field: {
            "rows": len(rows),
            "present": sum(field in row for row in rows),
            "nonnull": sum(row.get(field) is not None for row in rows),
            "valid": sum(_valid(field, row.get(field)) for row in rows),
        }
        for field in fields
    }


def _series_status(player, field):
    times, values = player.get("times"), player.get(field)
    if values is None:
        return "missing"
    if not isinstance(times, list) or not isinstance(values, list) or not values:
        return "invalid_dimensions"
    if len(times) != len(values):
        return "unaligned"
    if not all(_number(t) for t in times) or not all(_number(v) and v >= 0 for v in values):
        return "invalid_values"
    if any(b <= a for a, b in pairwise(times)):
        return "invalid_clock"
    return "valid_aligned_series"


def is_opendota_live_receipt(receipt):
    try:
        metadata = archived_source_metadata(receipt)
    except (ValueError, TypeError):
        return False
    return (
        metadata["source_provider"] == "opendota"
        and receipt.get("source_mode") == "LIVE_POLL"
        and receipt.get("endpoint") in {"live", "/live", "https://api.opendota.com/api/live"}
    )


def audit_live_features(
    historical_rows: Iterable[Mapping],
    live_receipts: Iterable[Mapping],
    parsed_matches: Iterable[Mapping] = (),
    known_hero_ids: Iterable[int] = (),
    *,
    as_of=None,
    freshness_seconds: int = 180,
    feature_payloads: Iterable[Mapping] = (),
) -> dict:
    """Return JSON-safe evidence; readiness remains blocked pending paired validation.

    as_of is mandatory to claim *current* freshness. Historical receipt freshness
    and current freshness are separate. Missing values are never imputed to zero.
    Caller supplies provenance and must verify file hashes outside this pure layer.
    """
    for payload in feature_payloads:
        assert_no_target_leakage(payload)
    historical, parsed = list(historical_rows), list(parsed_matches)
    vocabulary = set(known_hero_ids)
    real, synthetic, normalized, players = [], [], [], []
    admissions, clocks, errors = Counter(), Counter(), Counter()
    raw_keys, normalized_keys = Counter(), Counter()
    unknown_heroes = set()
    metadata = Counter()
    normalized_pairs = []
    now = parse_time(as_of) if as_of is not None else None
    for receipt in live_receipts:
        rows = receipt.get("rows", [])
        if not isinstance(rows, list):
            errors["receipt_rows_not_list"] += 1
            continue
        if not is_opendota_live_receipt(receipt):
            synthetic.extend(row for row in rows if isinstance(row, Mapping))
            errors["non_live_or_unverified_receipt"] += 1
            continue
        for raw in rows:
            if not isinstance(raw, dict):
                errors["raw_row_not_object"] += 1
                continue
            real.append(raw)
            raw_keys.update(raw.keys())
            roster = raw.get("players")
            if isinstance(roster, list):
                players.extend(p for p in roster if isinstance(p, Mapping))
            try:
                observation = normalize_live(raw, parse_time(receipt.get("received_at")))
            except (ValueError, TypeError, OverflowError) as error:
                errors["adapter:" + str(error)] += 1
                continue
            normalized.append(observation)
            normalized_pairs.append((raw, observation))
            normalized_keys.update(observation["data"].keys())
            assert_no_target_leakage(observation["data"])
            admissions[observation["eligibility_reason"] or "eligible"] += 1
            age = observation["quality"]["source_age_at_receipt_s"]
            clocks[
                "fresh_at_receipt" if 0 <= age <= freshness_seconds else "not_fresh_at_receipt"
            ] += 1
            if now is not None:
                age_now = (now - parse_time(observation["source_updated_at"])).total_seconds()
                clocks[
                    "fresh_as_of" if 0 <= age_now <= freshness_seconds else "not_fresh_as_of"
                ] += 1
            if vocabulary:
                unknown_heroes.update(
                    p["hero_id"]
                    for p in observation["data"]["players"]
                    if p["hero_id"] > 0 and p["hero_id"] not in vocabulary
                )
            metadata["patch_" + observation["quality"]["patch_resolution"]] += 1
    historical_keys = Counter(key for row in historical for key in row)
    parsed_series = {name: Counter() for name in ("gold_t", "xp_t", "lh_t", "networth_t")}
    parsed_players = 0
    parser_versions = Counter()
    parsed_event_presence = Counter()
    exact_clock_pairs = 0
    live_by_match = {}
    for _, observation in _deduplicate(normalized_pairs):
        live_by_match.setdefault(observation["source_match_id"], []).append(observation)
    for match in parsed:
        parser_versions[str(match.get("version"))] += 1
        if isinstance(match.get("objectives"), list):
            parsed_event_presence["matches_with_objectives_list"] += 1
            parsed_event_presence["objectives_with_finite_time"] += sum(
                isinstance(event, Mapping) and _number(event.get("time"))
                for event in match["objectives"]
            )
        match_players = match.get("players", []) or []
        if isinstance(match_players, list) and len(match_players) == 10:
            for observation in live_by_match.get(str(match.get("match_id")), []):
                clock = observation["game_time_s"]
                if all(
                    isinstance(p, Mapping)
                    and isinstance(p.get("times"), list)
                    and clock in p["times"]
                    for p in match_players
                ):
                    exact_clock_pairs += 1
        for player in match_players if isinstance(match_players, list) else []:
            if not isinstance(player, Mapping):
                continue
            parsed_players += 1
            if isinstance(player.get("kills_log"), list):
                parsed_event_presence["players_with_kills_log"] += 1
                parsed_event_presence["kill_events_with_finite_time"] += sum(
                    isinstance(event, Mapping) and _number(event.get("time"))
                    for event in player["kills_log"]
                )
            for name, counts in parsed_series.items():
                counts[_series_status(player, name)] += 1
    history_heroes = {
        h
        for row in historical
        for side in ("radiant_heroes", "dire_heroes")
        for h in row.get(side, [])
        if type(h) is int and h > 0
    }
    live_heroes = {p["hero_id"] for p in players if _valid("hero_id", p.get("hero_id"))}
    return {
        "schema_version": 1,
        "status": "BLOCKED_UNPROVEN_INGAME_PARITY",
        "as_of": now.isoformat() if now else None,
        "historical": {
            "rows": len(historical),
            "field_presence": dict(historical_keys),
            "source_semantics": "final_cards_not_ingame_snapshots",
            "ingame_trajectory_proven": False,
        },
        "live": {
            "real_rows": len(real),
            "subsets": _subsets(real, normalized_pairs, now, freshness_seconds),
            "synthetic_or_unverified_rows": len(synthetic),
            "normalized_rows": len(normalized),
            "raw_field_presence": dict(raw_keys),
            "raw_fields": field_profile(real, LIVE_FIELDS),
            "raw_player_fields": field_profile(players, PLAYER_FIELDS),
            "normalized_field_presence": dict(normalized_keys),
            "normalized_fields": field_profile([o["data"] for o in normalized], NORMALIZED_FIELDS),
            "normalized_clock": field_profile(normalized, ["game_time_s"]),
            "admission": dict(admissions),
            "clock": dict(clocks),
            "freshness_seconds": freshness_seconds,
            "errors": dict(errors),
        },
        "parsed": {
            "matches": len(parsed),
            "players": parsed_players,
            "parser_versions": dict(parser_versions),
            "event_presence": dict(parsed_event_presence),
            "exact_clock_candidate_observations": exact_clock_pairs,
            "player_series": {k: dict(v) for k, v in parsed_series.items()},
            "source_semantics": "matches_response_requires_validated_parser_series",
        },
        "vocabulary": {
            "checked_against_explicit_vocabulary": bool(vocabulary),
            "unknown_live_hero_ids": sorted(unknown_heroes),
            "live_heroes_absent_from_history": sorted(live_heroes - history_heroes),
        },
        "metadata": {
            "normalized_quality": dict(metadata),
            "snapshot_as_of_binding": "not_proven_by_raw_receipts",
            "historical_temporal_provenance": _history_times(historical),
        },
        "feature_semantics": {
            "draft": {
                "status": "shared_contract"
                if historical and normalized
                else "insufficient_evidence",
                "detail": "hero IDs and team roster shared; vocabulary report is separate",
            },
            "clock": {
                "status": "present_unpaired" if normalized else "missing",
                "detail": "live game_time seconds; parsed times seconds; exact alignment counted",
            },
            "earned_gold": {
                "status": "not_live_allowlisted",
                "historical": "gold_t and radiant_gold_adv are earned gold",
                "live": "radiant_lead_raw has unverified meaning",
            },
            "net_worth": {"status": "not_live_allowlisted", "historical": "networth_t"},
            "score": {
                "status": "semantic_parity_unverified",
                "detail": "kills_log availability alone does not establish team score parity",
            },
        },
        "parity": {
            "side_contract": "live team 0=Radiant, 1=Dire; parsed player_slot<128=Radiant",
            "side_mapping_empirically_verified": False,
            "lead_semantics": "unverified_source_value_not_earned_gold",
            "score_vs_player_kills": "not_proven",
            "same_match_same_clock_pairing": "not_proven",
            "missing_value_policy": "preserve_missing_no_zero_imputation",
            "target_leakage_check": "hard_fail_on_supplied_feature_payloads_and_normalized_data",
        },
    }


def _history_times(rows):
    """Availability is provenance, never inferred from match completion."""
    counts = Counter()
    gaps = []
    for row in rows:
        start = row.get("start_time")
        if _number(start):
            gaps.append(start)
        for field in ("first_observed_at", "outcome_available_at"):
            try:
                value = parse_time(row.get(field))
            except (ValueError, TypeError, OverflowError):
                counts[field + "_missing_or_invalid"] += 1
                continue
            counts[field + "_valid"] += 1
            if _number(start) and value.timestamp() < start:
                counts[field + "_before_start"] += 1
    ordered = sorted(set(gaps))
    return {
        "counts": dict(counts),
        "start_time_min": min(ordered, default=None),
        "start_time_max": max(ordered, default=None),
        "max_gap_between_observed_starts_s": max(
            (b - a for a, b in pairwise(ordered)), default=None
        ),
        "gaps_do_not_prove_population_coverage": True,
    }


def _deduplicate(pairs):
    # Latest receipt wins, without counting repeatedly cached source observations.
    observations = {}
    for raw, observation in pairs:
        key = observation["source_observation_id"]
        previous = observations.get(key)
        if previous is None or parse_time(observation["received_at"]) > parse_time(
            previous[1]["received_at"]
        ):
            observations[key] = (raw, observation)
    return list(observations.values())


def _subsets(raw_rows, pairs, now, freshness_seconds):
    cohort_raw = [
        row for row in raw_rows if row.get("game_mode") == 22 and row.get("lobby_type") == 7
    ]
    cohort_pairs = [
        (raw, obs)
        for raw, obs in pairs
        if raw.get("game_mode") == 22 and raw.get("lobby_type") == 7
    ]
    eligible = [(raw, obs) for raw, obs in cohort_pairs if obs["eligibility_reason"] is None]
    fresh = [
        (raw, obs)
        for raw, obs in eligible
        if 0 <= obs["quality"]["source_age_at_receipt_s"] <= freshness_seconds
    ]

    def summarize(raws, observations):
        distinct = _deduplicate(observations)
        player_rows = [
            p
            for row in raws
            for p in (row["players"] if isinstance(row.get("players"), list) else [])
            if isinstance(p, Mapping)
        ]
        return {
            "raw_rows": len(raws),
            "normalized_rows": len(observations),
            "distinct_source_observations": len(distinct),
            "repeat_observations": len(observations) - len(distinct),
            "raw_fields": field_profile(raws, LIVE_FIELDS),
            "raw_player_fields": field_profile(player_rows, PLAYER_FIELDS),
            "normalized_fields": field_profile(
                [obs["data"] for _, obs in observations], NORMALIZED_FIELDS
            ),
            "fresh_at_receipt_rows": sum(
                0 <= obs["quality"]["source_age_at_receipt_s"] <= freshness_seconds
                for _, obs in observations
            ),
            "fresh_as_of_distinct": sum(
                0
                <= (now - parse_time(obs["source_updated_at"])).total_seconds()
                <= freshness_seconds
                for _, obs in distinct
            )
            if now
            else None,
            "distinct_raw_fields": field_profile([raw for raw, _ in distinct], LIVE_FIELDS),
            "dedup_policy": "source_observation_id_latest_receipt",
        }

    return {
        "all": summarize(raw_rows, pairs),
        "ranked_all_pick_22_7": summarize(cohort_raw, cohort_pairs),
        "eligible_complete_roster": summarize([raw for raw, _ in eligible], eligible),
        "eligible_fresh_at_receipt": summarize([raw for raw, _ in fresh], fresh),
    }
