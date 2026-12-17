"""Pure, fail-closed accumulation of verified live states; never trains or splits data."""

from __future__ import annotations

import hashlib
import json
from collections import Counter, defaultdict

from .contracts import (
    LIVE_ADAPTERS,
    archived_source_metadata,
    canonical_hash,
    live_eligibility,
    normalize_live,
    parse_time,
)
from .features import validate_meta_snapshot

CONTRACT = {
    "contract_id": "live_state_accumulation_v2",
    "adapter_versions": {
        provider: LIVE_ADAPTERS[provider]
        for provider in ("opendota", "steam", "valve_ranked", "valve_league")
    },
    "cohorts": {
        "ranked": {"game_mode": 22, "lobby_type": 7},
        "league": {"game_mode": 22, "lobby_type": 1},
    },
    "usage": "accumulation_only",
    "features": [
        "radiant_heroes",
        "dire_heroes",
        "game_time_s",
        "radiant_score",
        "dire_score",
        "score_diff",
        "score_total",
        "patch_id",
        "meta_snapshot_id",
    ],
    "rolling_features": False,
    "automatic_split": False,
    "match_total_weight": 1,
}


def _require(condition, reason):
    if not condition:
        raise ValueError(reason)


def _roster(players):
    _require(isinstance(players, list) and len(players) == 10, "invalid_roster")
    values = []
    for p in players:
        _require(isinstance(p, dict), "invalid_roster")
        h, t, s = (p.get(k) for k in ("hero_id", "team", "team_slot"))
        _require(
            type(h) is int
            and h > 0
            and type(t) is int
            and t in (0, 1)
            and type(s) is int
            and 1 <= s <= 5,
            "invalid_roster",
        )
        values.append((t, s, h))
    _require(
        len({v[2] for v in values}) == 10 and len({v[:2] for v in values}) == 10, "invalid_roster"
    )
    return sorted(values)


def _phase(clock):
    return ("0_10", "10_20", "20_30", "30_40", "40_plus")[min(clock // 600, 4)]


def _candidate(row, as_of, outcome, evidence, first_outcome, snapshots, window):
    event, receipt, session = row["payload"], row["receipt"], row["session"]
    obs = event["observation"]
    mid = obs["source_match_id"]
    _require(
        all(x.get("source_mode") == "LIVE_POLL" for x in (event, receipt, session)),
        "not_live_poll",
    )
    try:
        metadata = archived_source_metadata(obs)
    except (ValueError, TypeError) as error:
        raise ValueError("unsupported_source_adapter") from error
    provider = metadata["source_provider"]
    _require(
        provider == receipt.get("source_provider", "opendota")
        and metadata["source_adapter"] == CONTRACT["adapter_versions"].get(provider),
        "unsupported_source_adapter",
    )
    _require(
        obs.get("source_mode") == "LIVE_POLL"
        and obs.get("binding_created_at") is not None
        and session.get("binding_created_at") is not None,
        "legacy_missing_provenance",
    )
    _require(event.get("schema_version") == 1, "invalid_event_schema")
    _require(row["payload_hash"] == canonical_hash(event), "payload_hash_mismatch")
    _require(
        event["input_event_id"]
        == canonical_hash([event["analysis_session_id"], obs["source_observation_id"]]),
        "event_id_mismatch",
    )
    _require(type(event["session_seq"]) is int and event["session_seq"] > 0, "invalid_session_seq")
    for key in ("analysis_session_id", "model_release_id", "meta_snapshot_id"):
        _require(event.get(key) == session.get(key), "session_binding_mismatch")
    for key in ("source_match_id", "source_lobby_id", "patch_id"):
        _require(obs.get(key) == session.get(key), "session_binding_mismatch")
    _require(
        parse_time(obs["binding_created_at"]) == parse_time(session["binding_created_at"]),
        "session_binding_mismatch",
    )
    _require(event["raw_receipt_id"] == receipt["id"], "receipt_id_mismatch")
    received = parse_time(receipt["received_at"])
    _require(
        received == parse_time(obs["received_at"]) and received <= as_of, "receipt_time_mismatch"
    )
    body = receipt["raw_body"]
    if isinstance(body, str):
        body = body.encode()
    _require(isinstance(body, bytes), "invalid_raw_body")
    _require(hashlib.sha256(body).hexdigest() == receipt["raw_sha"], "raw_hash_mismatch")
    raw_rows = json.loads(body)
    _require(isinstance(raw_rows, list), "invalid_raw_body")
    matched = False
    for raw in raw_rows:
        try:
            # Only pre-provenance OpenDota receipts used the implicit adapter.
            normalized = normalize_live(raw, received, source_provider=obs.get("source_provider"))
        except (ValueError, TypeError, KeyError):
            continue
        if normalized["source_observation_id"] != obs["source_observation_id"]:
            continue
        # Storage recomputes eligibility on the active domain (including league
        # transfer), then adds binding fields and the pinned calendar checksum.
        data = normalized["data"]
        supported = any(
            all(data[k] == v for k, v in spec.items()) for spec in CONTRACT["cohorts"].values()
        )
        normalized["eligibility_reason"] = live_eligibility(normalized, cohort_supported=supported)
        actual = {k: v for k, v in obs.items() if k not in ("patch_id", "binding_created_at", "source_mode")}
        actual["quality"] = dict(obs["quality"])
        actual["quality"].pop("calendar_hash", None)
        matched = canonical_hash(actual) == canonical_hash(normalized)
        if matched:
            break
    _require(matched, "raw_normalization_mismatch")
    _require(obs.get("eligibility_reason") is None, "ineligible_live_observation")
    age = (received - parse_time(obs["source_updated_at"])).total_seconds()
    _require(0 <= age <= 180, "stale_or_future_source")
    data = obs["data"]
    league_id = obs.get("league_id")
    if data["lobby_type"] == 7:
        _require(provider != "valve_league" and league_id in (None, 0), "unsupported_cohort")
        cohort = "ranked"
    else:
        _require(type(league_id) is int and league_id > 0, "unsupported_cohort")
        cohort = "league"
    roster = _roster(data["players"])
    r, d, clock = data["radiant_score"], data["dire_score"], obs["game_time_s"]
    _require(type(r) is int and type(d) is int and min(r, d) >= 0, "invalid_scores")
    _require(type(clock) is int and clock >= 0, "invalid_clock")
    _require(type(outcome["radiant_win"]) is bool, "invalid_outcome")
    _require(
        type(evidence["radiant_win"]) is bool and evidence["radiant_win"] == outcome["radiant_win"],
        "evidence_winner_mismatch",
    )
    _require(
        all(type(evidence[k]) is int and evidence[k] == v for k, v in CONTRACT["cohorts"][cohort].items()),
        "evidence_cohort_mismatch",
    )
    _require(_roster(evidence["roster"]) == roster, "evidence_roster_mismatch")
    duration = evidence["duration"]
    _require(type(duration) is int and duration > 0, "invalid_duration")
    _require(clock < duration, "terminal_clock")
    first_observed = parse_time(evidence["first_observed_at"])
    completion_boundary = min(first_outcome, first_observed)
    _require(received < completion_boundary, "receipt_after_outcome")
    binding = parse_time(session["binding_created_at"])
    admitted = row.get("admitted_at")
    upper_bound = None
    if admitted is not None:
        inbox = (row.get("trace") or {}).get("inbox") or {}
        _require(
            not str(inbox.get("disposition", "")).startswith("REJECTED"),
            "rejected_consumer_observation",
        )
        admission = parse_time(admitted)
        _require(received <= admission <= as_of and binding <= admission, "invalid_admission_time")
        mode = "actual"
    else:
        trace = row.get("trace") or {}
        decision, inbox = trace.get("decision") or {}, trace.get("inbox") or {}
        _require(
            inbox.get("disposition") == "AVAILABLE"
            and decision.get("prediction_status") == "AVAILABLE"
            and inbox.get("payload_hash") == row["payload_hash"],
            "unverified_historical_admission",
        )
        _require(archived_source_metadata(decision) == metadata, "historical_decision_mismatch")
        for key in (
            "analysis_session_id",
            "session_seq",
            "source_mode",
            "model_release_id",
            "meta_snapshot_id",
        ):
            _require(decision.get(key) == event.get(key), "historical_decision_mismatch")
        _require(
            decision.get("game_time_s") == obs.get("game_time_s"), "historical_decision_mismatch"
        )
        for key in ("source_updated_at", "received_at"):
            _require(
                parse_time(decision.get(key)) == parse_time(obs.get(key)),
                "historical_decision_mismatch",
            )
        _require(
            decision.get("prediction_revision_id")
            == canonical_hash([event["input_event_id"], event["model_release_id"]]),
            "historical_decision_mismatch",
        )
        _require(
            decision.get("observed_state")
            == {k: data.get(k) for k in ("radiant_score", "dire_score", "radiant_lead_raw")},
            "historical_decision_mismatch",
        )
        admission = parse_time(decision["inferred_at"])
        _require(
            received <= parse_time(trace["outbox_created_at"]) <= admission <= as_of
            and binding <= admission,
            "invalid_historical_time_order",
        )
        upper_bound = admission.isoformat()
        mode = "verified_decision_upper_bound"
    _require(admission < completion_boundary, "admission_after_outcome")
    _require(
        (admission - parse_time(obs["source_updated_at"])).total_seconds() <= 180,
        "stale_at_admission",
    )
    pin = event.get("meta_snapshot_id")
    if pin is not None:
        _require(pin in snapshots, "missing_pinned_meta")
        meta = validate_meta_snapshot(snapshots[pin])
        _require(meta["availability_mode"] == "actual", "reconstructed_meta")
        _require(
            parse_time(meta["published_at"]) <= binding and parse_time(meta["cutoff"]) <= binding,
            "meta_after_binding",
        )
        _require(meta["patch_id"] == obs.get("patch_id"), "meta_patch_mismatch")
        _require(canonical_hash(mid) not in meta["member_match_id_hashes"], "meta_self_member")
        _require(
            obs["quality"].get("calendar_hash") == meta["calendar_hash"], "meta_calendar_mismatch"
        )
    reserved = "unknown"
    start = parse_time(evidence["start_time"]) if evidence.get("start_time") is not None else None
    if window and start is not None:
        reserved = (
            "reserved"
            if parse_time(window["start"]) <= start < parse_time(window["end"])
            else "outside"
        )
    features = {
        "radiant_heroes": sorted(h for t, _, h in roster if t == 0),
        "dire_heroes": sorted(h for t, _, h in roster if t == 1),
        "game_time_s": clock,
        "radiant_score": r,
        "dire_score": d,
        "score_diff": r - d,
        "score_total": r + d,
        "patch_id": obs.get("patch_id"),
        "meta_snapshot_id": pin,
    }
    return {
        "row_id": canonical_hash([CONTRACT["contract_id"], mid, obs["source_observation_id"]]),
        "source_match_id": mid,
        "cohort": cohort,
        "source_observation_id": obs["source_observation_id"],
        "features": features,
        "label": {"radiant_win": outcome["radiant_win"]},
        "usage": "accumulation_only",
        "reserved_stage3_window": reserved,
        "provenance": {
            **metadata,
            "game_mode": data["game_mode"],
            "lobby_type": data["lobby_type"],
            "match_start_time": start.isoformat() if start is not None else None,
            "duration_s": duration,
            "input_event_id": event["input_event_id"],
            "payload_hash": row["payload_hash"],
            "model_release_id": event["model_release_id"],
            "session_seq": event["session_seq"],
            "analysis_session_id": event["analysis_session_id"],
            "raw_receipt_id": receipt["id"],
            "raw_sha256": receipt["raw_sha"],
            "received_at": received.isoformat(),
            "admitted_at": admitted,
            "admission_mode": mode,
            "admission_upper_bound": upper_bound,
            "source_updated_at": obs["source_updated_at"],
            "binding_created_at": session["binding_created_at"],
            "binding_policy": session.get("binding_policy"),
            "meta_availability": "actual_pinned" if pin else "no_meta",
            "outcome_source_hash": outcome["source_hash"],
            "outcome_revision_id": outcome.get("revision_id"),
            "outcome_canonical_hash": canonical_hash(outcome),
            "outcome_first_available_at": outcome.get("first_available_at"),
            "outcome_available_at": outcome["available_at"],
            "earliest_outcome_available_at": first_outcome.isoformat(),
            "evidence_first_observed_at": first_observed.isoformat(),
            "evidence_id": evidence["evidence_id"],
            "evidence_receipt_id": evidence.get("receipt_id"),
            "evidence_source_hash": evidence["source_hash"],
            "evidence_available_at": evidence["available_at"],
            "evidence_raw_sha256": evidence.get("raw_sha256"),
        },
        "_roster": roster,
    }


def build_live_mart(inputs: dict) -> dict:
    """Build deterministic accumulation rows from a repeatable-read input snapshot.

    Historical decision times are recorded as upper bounds, never invented admissions.
    Raw receipt bodies and identities are deliberately absent from the returned report.
    """
    as_of = parse_time(inputs["as_of"])
    outcomes, evidence, earliest = {}, {}, {}
    for item in inputs.get("outcomes", []):
        mid = str(item["source_match_id"])
        available = parse_time(item["available_at"])
        if available > as_of:
            continue
        first = parse_time(item.get("first_available_at") or item["available_at"])
        earliest[mid] = min(earliest.get(mid, first), first, available)
        if mid not in outcomes or (available, item["source_hash"]) > outcomes[mid][0]:
            outcomes[mid] = ((available, item["source_hash"]), item)
    first_observed = {}
    for item in inputs.get("evidence", []):
        mid = str(item["source_match_id"])
        available = parse_time(item["available_at"])
        if available > as_of or parse_time(item["observed_at"]) > available:
            continue
        earliest[mid] = min(earliest.get(mid, available), available)
        acquired = parse_time(item.get("first_observed_at", item["observed_at"]))
        first_observed[mid] = min(
            first_observed.get(mid, acquired), acquired, parse_time(item["observed_at"])
        )
        key = (available, str(item["evidence_id"]))
        if mid not in evidence or key > evidence[mid][0]:
            evidence[mid] = (key, item)
    snapshots = {x["snapshot_id"]: x for x in inputs.get("meta_snapshots", [])}
    rejected = Counter()
    candidates = []
    observations = inputs.get("observations", [])
    for row in observations:
        try:
            _require(
                isinstance(row, dict) and isinstance(row.get("payload"), dict), "malformed_input"
            )
            _require(row["payload"].get("source_mode") == "LIVE_POLL", "not_live_poll")
            _require(
                all(isinstance(row.get(k), dict) for k in ("receipt", "session")), "malformed_input"
            )
            mid = str(row["payload"]["observation"]["source_match_id"])
            _require(mid in outcomes, "missing_outcome")
            _require(not outcomes[mid][1].get("retracted", False), "retracted_outcome")
            _require(mid in evidence, "missing_evidence")
            candidates.append(
                _candidate(
                    row,
                    as_of,
                    outcomes[mid][1],
                    {**evidence[mid][1], "first_observed_at": first_observed[mid]},
                    earliest[mid],
                    snapshots,
                    inputs.get("reserved_window"),
                )
            )
        except (ValueError, TypeError, KeyError, OverflowError) as error:
            reason = str(error) if isinstance(error, ValueError) else "malformed_input"
            # Never include arbitrary external values or exception messages in reports.
            if reason not in _REASONS:
                reason = "malformed_input"
            rejected[reason] += 1
    candidates.sort(
        key=lambda r: (
            r["source_match_id"],
            parse_time(r["provenance"]["source_updated_at"]),
            parse_time(r["provenance"]["received_at"]),
            r["provenance"]["input_event_id"],
        )
    )
    groups = defaultdict(list)
    for row in candidates:
        groups[row["source_match_id"]].append(row)
    rows = []
    for group in groups.values():
        clocks = defaultdict(set)
        for r in group:
            clocks[r["features"]["game_time_s"]].add(
                canonical_hash(
                    {
                        k: v
                        for k, v in r["features"].items()
                        if k not in ("patch_id", "meta_snapshot_id")
                    }
                )
            )
        seen, seen_states, last_clock, kept = set(), set(), -1, []
        for row in group:
            clock = row["features"]["game_time_s"]
            state = canonical_hash(
                {
                    k: v
                    for k, v in row["features"].items()
                    if k not in ("patch_id", "meta_snapshot_id")
                }
            )
            if len(clocks[clock]) > 1:
                rejected["same_clock_conflict"] += 1
            elif row["source_observation_id"] in seen:
                rejected["duplicate_source_observation"] += 1
            elif state in seen_states:
                rejected["duplicate_state"] += 1
            elif clock < last_clock:
                rejected["clock_regression"] += 1
            else:
                seen.add(row["source_observation_id"])
                seen_states.add(state)
                last_clock = clock
                row.pop("_roster")
                kept.append(row)
        for row in kept:
            row["sample_weight"] = 1 / len(kept)
        rows.extend(kept)
    phase_rows, phase_matches = Counter(), defaultdict(set)
    per_match = defaultdict(list)
    for row in rows:
        phase = _phase(row["features"]["game_time_s"])
        phase_rows[phase] += 1
        phase_matches[phase].add(row["source_match_id"])
        per_match[row["source_match_id"]].append(row["features"]["game_time_s"])
    first_clocks = [min(v) for v in per_match.values()]
    gaps = [b - a for v in per_match.values() for a, b in zip(sorted(v), sorted(v)[1:])]
    report = {
        "status": "accumulation_only",
        "as_of": as_of.isoformat(),
        "input_observations": len(observations),
        "accepted_observations": len(rows),
        "independent_matches": len(per_match),
        "by_cohort": {
            cohort: {
                "observations": sum(r["cohort"] == cohort for r in rows),
                "matches": len({r["source_match_id"] for r in rows if r["cohort"] == cohort}),
            }
            for cohort in CONTRACT["cohorts"]
        },
        "by_provider": dict(Counter(r["provenance"]["source_provider"] for r in rows)),
        "rejected_observations": sum(rejected.values()),
        "rejection_reasons": dict(sorted(rejected.items())),
        "phase_coverage": {
            p: {"observations": phase_rows[p], "matches": len(phase_matches[p])}
            for p in ("0_10", "10_20", "20_30", "30_40", "40_plus")
        },
        "meta_availability": dict(Counter(r["provenance"]["meta_availability"] for r in rows)),
        "admission_provenance": dict(Counter(r["provenance"]["admission_mode"] for r in rows)),
        "reserved_stage3_window": dict(Counter(r["reserved_stage3_window"] for r in rows)),
        "earliest_coverage": {
            "scope": "exported_admitted_observations_only",
            "min_first_clock_s": min(first_clocks, default=None),
            "max_first_clock_s": max(first_clocks, default=None),
        },
        "gaps": {"count": len(gaps), "max_game_clock_gap_s": max(gaps, default=None)},
        "training_ready": False,
        "performance_evaluated": False,
    }
    return {"rows": rows, "report": report, "contract": dict(CONTRACT)}


_REASONS = {
    "invalid_roster",
    "unsupported_source_adapter",
    "not_live_poll",
    "legacy_missing_provenance",
    "invalid_event_schema",
    "payload_hash_mismatch",
    "event_id_mismatch",
    "invalid_session_seq",
    "session_binding_mismatch",
    "receipt_id_mismatch",
    "receipt_time_mismatch",
    "invalid_raw_body",
    "raw_hash_mismatch",
    "raw_normalization_mismatch",
    "ineligible_live_observation",
    "stale_or_future_source",
    "unsupported_cohort",
    "invalid_scores",
    "invalid_clock",
    "invalid_outcome",
    "evidence_winner_mismatch",
    "evidence_cohort_mismatch",
    "evidence_roster_mismatch",
    "invalid_duration",
    "terminal_clock",
    "receipt_after_outcome",
    "invalid_admission_time",
    "unverified_historical_admission",
    "historical_decision_mismatch",
    "invalid_historical_time_order",
    "admission_after_outcome",
    "missing_pinned_meta",
    "reconstructed_meta",
    "meta_after_binding",
    "meta_patch_mismatch",
    "meta_self_member",
    "meta_calendar_mismatch",
    "missing_outcome",
    "retracted_outcome",
    "missing_evidence",
    "malformed_input",
    "stale_at_admission",
    "rejected_consumer_observation",
}
