"""Rebuild aggregate live/history parity evidence from hash-verified local receipts."""

import argparse
import hashlib
import json
from collections import Counter, defaultdict
from pathlib import Path

from dotapulse.audit import atomic_json
from dotapulse.contracts import canonical_hash, normalize_live, parse_time
from dotapulse.live_feature_audit import audit_live_features
from dotapulse.live_feature_pairs import audit_live_pairs
from dotapulse.live_feature_probe import read_receipt


def archive_counts(receipts, details):
    unique = {}
    for receipt in receipts:
        for raw in receipt["rows"]:
            try:
                obs = normalize_live(raw, parse_time(receipt["received_at"]))
            except (ValueError, TypeError):
                continue
            if (
                obs["eligibility_reason"]
                or not 0 <= obs["quality"]["source_age_at_receipt_s"] <= 180
            ):
                continue
            key = obs["source_observation_id"]
            if key not in unique or obs["received_at"] < unique[key]["received_at"]:
                unique[key] = obs
    completed = {
        str(m["match_id"])
        for m in details
        if type(m.get("radiant_win")) is bool
        and type(m.get("duration")) is int
        and m["duration"] > 0
        and m.get("game_mode") == 22
        and m.get("lobby_type") == 7
    }
    score_complete = [
        o
        for o in unique.values()
        if o["data"]["radiant_score"] is not None and o["data"]["dire_score"] is not None
    ]
    phases = defaultdict(list)
    for obs in unique.values():
        minute = obs["game_time_s"] // 60
        bucket = f"{minute // 10 * 10}..{minute // 10 * 10 + 10}" if minute < 40 else "40+"
        phases[bucket].append(obs)
    return {
        "fresh_unique_observations": len(unique),
        "fresh_unique_matches": len({o["source_match_id"] for o in unique.values()}),
        "score_complete_fresh_observations": len(score_complete),
        "score_complete_fresh_matches": len({o["source_match_id"] for o in score_complete}),
        "with_confirmed_detail_observations": sum(
            o["source_match_id"] in completed for o in unique.values()
        ),
        "with_confirmed_detail_matches": len(
            {o["source_match_id"] for o in unique.values()} & completed
        ),
        "by_game_minute": {
            phase: {"observations": len(rows), "matches": len({o["source_match_id"] for o in rows})}
            for phase, rows in sorted(phases.items())
        },
        "not_a_training_dataset": True,
        "training_builder_still_requires": [
            "actual admission/outcome availability join",
            "preterminal observation filter",
            "whole-match weights/splits",
            "pinned fallback contract",
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    read = lambda path: json.loads(path.read_text())
    folder = args.directory
    plan = read(folder / "probe_plan.json")
    if plan["checksum"] != canonical_hash({k: v for k, v in plan.items() if k != "checksum"}):
        raise ValueError("probe plan checksum mismatch")
    rows = read(args.dataset)
    if canonical_hash(rows) != plan["historical_input_hash"]:
        raise ValueError("historical input differs from probe plan")
    live_manifest = read(folder / "live_manifest.json")
    detail_manifest = read(folder / "detail_manifest.json")
    live = [{**entry, "rows": read_receipt(folder, entry)} for entry in live_manifest]
    requested = {r["match_id"]: r["group"] for r in plan["requests"]}
    details, groups = [], defaultdict(list)
    provenance = []
    for entry in detail_manifest:
        if not entry.get("success"):
            continue
        value = read_receipt(folder, entry)
        mid = str(value.get("match_id"))
        if mid != entry["match_id"] or requested.get(mid) != entry["group"]:
            raise ValueError("detail identity/group differs from plan")
        details.append(value)
        groups[entry["group"]].append(value)
        provenance.append({k: entry[k] for k in ("group", "sha256", "received_at")})
    if len({str(m["match_id"]) for m in details}) != len(details):
        raise ValueError("duplicate successful detail evidence")
    vocabulary = sorted(
        {hero for row in rows for hero in row["radiant_heroes"] + row["dire_heroes"]}
    )
    as_of = max(entry["received_at"] for entry in live_manifest)
    coverage = audit_live_features(rows, live, details, vocabulary, as_of=as_of)
    pairs = audit_live_pairs(live, details)
    archive = archive_counts(live, details)
    roster_mismatches = pairs["rejections"].get("live_parsed_roster_mismatch", 0)
    roster_supported = pairs["paired_unique_matches"] > 0 and not roster_mismatches
    joint = pairs["score_joint_exact"]
    score_disagreement = joint["comparisons"] > joint["matches"]
    player_fields = coverage["live"]["subsets"]["ranked_all_pick_22_7"]["raw_player_fields"]
    absent_economy = [
        key
        for key in ("xp", "level", "last_hits", "gold", "networth", "net_worth")
        if player_fields[key]["nonnull"] == 0
    ]
    exact_networth = pairs["lead_errors_live_minus_reconstructed"]["networth_t"]["exact"][
        "comparisons"
    ]
    source_dir = Path(__file__).resolve().parents[1] / "src" / "dotapulse"
    result = {
        "schema_version": 1,
        "status": "AUDIT_COMPLETE_STATE_MODEL_TRAINING_BLOCKED",
        "quality_claim_permitted": False,
        "historical_input_hash": plan["historical_input_hash"],
        "historical_file_sha256": hashlib.sha256(args.dataset.read_bytes()).hexdigest(),
        "probe_plan_checksum": plan["checksum"],
        "report_script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "acquisition": read(folder / "probe_summary.json"),
        "source_hashes": {
            name: hashlib.sha256((source_dir / name).read_bytes()).hexdigest()
            for name in (
                "contracts.py",
                "live_feature_probe.py",
                "live_feature_audit.py",
                "live_feature_pairs.py",
            )
        },
        "live_receipts": {
            "count": len(live_manifest),
            "first_received_at": min(e["received_at"] for e in live_manifest),
            "last_received_at": as_of,
            "manifest_hash": canonical_hash(live_manifest),
            "sha256": sorted({e["sha256"] for e in live_manifest}),
        },
        "detail_receipts": {
            "manifest_hash": canonical_hash(detail_manifest),
            "provenance": provenance,
            "by_group": {
                group: {
                    "returned_matches": len(matches),
                    "completed_matches": sum(
                        type(m.get("radiant_win")) is bool
                        and type(m.get("duration")) is int
                        and m["duration"] > 0
                        for m in matches
                    ),
                    "parser_versions": dict(Counter(str(m.get("version")) for m in matches)),
                }
                for group, matches in groups.items()
            },
        },
        "field_audit": coverage,
        "paired_audit": pairs,
        "same_source_archive": archive,
        "feature_gates": {
            "draft_sides": {
                "status": "BLOCKED"
                if roster_mismatches
                else ("PASS" if roster_supported else "UNVERIFIED"),
                "scope": "only validated paired roster observations; not population-wide parity",
                "paired_unique_matches": pairs["paired_unique_matches"],
                "roster_mismatches": roster_mismatches,
            },
            "game_clock_cross_source": {
                "status": "UNVERIFIED",
                "reason": "declared delay is not a verified clock transform",
                "exact_networth_clock_pairs": exact_networth,
            },
            "live_score_from_replay_kills": {
                "status": "BLOCKED" if score_disagreement else "UNVERIFIED",
                "reason": "observed paired score disagreements"
                if score_disagreement
                else "credited kills do not establish source scoreboard semantics",
                "paired_comparisons": joint["comparisons"],
                "joint_value_matches": joint["matches"],
            },
            "radiant_lead_as_earned_gold": {
                "status": "BLOCKED",
                "reason": "earned gold is distinct from net worth and source lead meaning is unverified",
            },
            "radiant_lead_as_networth": {
                "status": "UNVERIFIED",
                "reason": "source lead semantics require exact-time evidence and validated meaning",
                "exact_clock_comparisons": exact_networth,
            },
            "xp_level_last_hits_player_economy": {
                "status": "BLOCKED" if absent_economy else "UNVERIFIED",
                "absent_raw_fields": absent_economy,
                "reason": "missing raw fields or unverified point-in-time semantics",
            },
            "building_state": {
                "status": "UNVERIFIED",
                "reason": "raw bitfield encoding and historical objective mapping unproven",
            },
            "own_archived_live_scores": {
                "status": "PASS" if archive["score_complete_fresh_observations"] else "UNVERIFIED",
                "scope": "same-adapter feature identity only; not training readiness or model quality",
                "score_complete_fresh_observations": archive["score_complete_fresh_observations"],
            },
        },
        "recommended_first_state_features": [
            "draft",
            "pinned_patch_meta",
            "observed_game_time_s",
            "radiant_score",
            "dire_score",
            "score_difference",
            "score_total",
        ],
        "blocked_initial_features": [
            "radiant_lead_raw_as_gold_or_networth",
            "player_xp_or_level",
            "undecoded_building_state",
            "final_match_scalars",
            "retrospective_teamfight_totals",
            "rolling_changes_without_observed_window_coverage",
        ],
        "primary_sources": [
            "https://raw.githubusercontent.com/odota/core/master/svc/livegames.ts",
            "https://raw.githubusercontent.com/odota/parser/master/src/main/java/opendota/CreateParsedDataBlob.java",
            "https://raw.githubusercontent.com/odota/parser/master/src/main/java/opendota/Parse.java",
            "https://raw.githubusercontent.com/odota/core/master/svc/api/responses/MatchResponse.ts",
        ],
        "raw_local_only": True,
        "model_trained": False,
        "production_model_changed": False,
    }
    result["checksum"] = canonical_hash(result)
    atomic_json(args.output, result)
    print(
        json.dumps(
            {
                "output": str(args.output),
                "status": result["status"],
                "archive": result["same_source_archive"],
                "details": result["detail_receipts"]["by_group"],
            }
        )
    )


if __name__ == "__main__":
    main()
