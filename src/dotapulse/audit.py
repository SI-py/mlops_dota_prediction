"""Bounded, reproducible phase-0 audit; raw responses stay in a private local folder.

Example: python -m dotapulse.audit --output .local/audit --pages 10 --live-samples 3 --interval 60
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import subprocess
import time
from collections import Counter
from datetime import datetime
from pathlib import Path
from urllib.parse import urlencode

import httpx

from .contracts import canonical_hash, normalize_live, utcnow
from .model import MODEL_KIND

API = "https://api.opendota.com/api/"


def atomic_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    content = (json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode()
    atomic_bytes(path, content)


def atomic_bytes(path: Path, content: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("wb") as handle:
        handle.write(content)
        handle.flush()
        os.fsync(handle.fileno())
    temporary.replace(path)
    descriptor = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def historical_row(raw: dict) -> dict:
    """One independent game, allowlisted columns; outcome remains training-side only."""
    if raw.get("game_mode") != 22 or raw.get("lobby_type") != 7:
        raise ValueError("unsupported_cohort")
    radiant, dire = raw.get("radiant_team"), raw.get("dire_team")
    if (
        not isinstance(radiant, list)
        or not isinstance(dire, list)
        or len(radiant) != 5
        or len(dire) != 5
    ):
        raise ValueError("invalid_roster")
    heroes = radiant + dire
    if any(type(h) is not int or h <= 0 for h in heroes) or len(set(heroes)) != 10:
        raise ValueError("invalid_roster")
    if type(raw.get("radiant_win")) is not bool:
        raise ValueError("missing_outcome")
    for key in ("match_id", "start_time", "duration"):
        if type(raw.get(key)) is not int or raw[key] <= 0:
            raise ValueError("invalid_" + key)
    return {
        "match_id": str(raw["match_id"]),
        "start_time": raw["start_time"],
        "estimated_end_at": raw["start_time"] + raw["duration"],
        "radiant_heroes": radiant,
        "dire_heroes": dire,
        "features": {"cohort_intercept": 1.0},
        "radiant_win": raw["radiant_win"],
    }


def split_report(rows: list[dict]) -> dict:
    """Freeze temporal boundaries before fitting; purge outcomes across boundaries.

    A 6h availability lag is a retrospective assumption, not historical knowledge.
    Narrow samples commonly produce zero usable train rows. We report that result.
    """
    ordered = sorted(rows, key=lambda x: (x["start_time"], x["match_id"]))
    a, b = int(len(rows) * 0.6), int(len(rows) * 0.8)
    train, validation, test = ordered[:a], ordered[a:b], ordered[b:]
    explicit = any(r.get("audit_partition") == "training_earlier" for r in rows)
    if explicit:
        train = [r for r in ordered if r.get("audit_partition") == "training_earlier"]
        validation = []
        test = [r for r in ordered if r.get("audit_partition") == "holdout_recent"]
    result = {
        "policy": "chronological_match_groups_60_20_20_purge_6h_v1",
        "availability_mode": "reconstructed",
        "assumed_availability_lag_s": 21600,
        "min_support_for_quality_claim": 1000,
        "unpurged_counts": {"train": len(train), "validation": len(validation), "test": len(test)},
        "metrics": None,
        "quality_claim_permitted": False,
    }
    if explicit:
        result["policy"] = "earlier_cursor_train_recent_original_holdout_purge_6h_v1"
        result["candidate_train_ids"] = [r["match_id"] for r in train]
        if test:
            result["holdout_start_time"] = test[0]["start_time"]
            result["candidate_max_estimated_end_at"] = max(
                (r["estimated_end_at"] for r in train), default=None
            )
            result["zero_lag_train_count"] = sum(
                r["estimated_end_at"] < test[0]["start_time"] for r in train
            )
            train = [r for r in train if r["estimated_end_at"] + 21600 < test[0]["start_time"]]
    if validation:
        train = [r for r in train if r["estimated_end_at"] + 21600 < validation[0]["start_time"]]
    if test:
        validation = [
            r for r in validation if r["estimated_end_at"] + 21600 < test[0]["start_time"]
        ]
    result["purged_counts"] = {
        "train": len(train),
        "validation": len(validation),
        "test": len(test),
    }
    result["split_ids"] = {
        "train": [r["match_id"] for r in train],
        "validation": [r["match_id"] for r in validation],
        "test": [r["match_id"] for r in test],
    }
    if train and test:
        p = (sum(r["radiant_win"] for r in train) + 1) / (len(train) + 2)
        result["metrics"] = {
            "test_matches": len(test),
            "logloss": sum(-math.log(p if r["radiant_win"] else 1 - p) for r in test) / len(test),
            "brier": sum((p - int(r["radiant_win"])) ** 2 for r in test) / len(test),
        }
        result["status"] = "exploratory_only_insufficient_sample"
    else:
        result["status"] = "unavailable_after_temporal_purge"
    result["serving_refit_policy"] = (
        "fit purged training rows only when available; holdout labels excluded; otherwise blocked diagnostic candidate"
    )
    return result


def build_bundle(
    rows: list[dict],
    manifest: list[dict],
    heroes: list[int],
    created_at: str,
    serving_gate: dict | None = None,
    known_outcome_ids: list[str] | None = None,
) -> dict:
    if not rows:
        raise ValueError("no eligible historical matches; cannot fit an empirical prior")
    n, wins = len(rows), sum(r["radiant_win"] for r in rows)
    lineage_hash = canonical_hash(
        {
            "raw_sha256": [m["sha256"] for m in manifest if m.get("sha256")],
            "match_ids": sorted(r["match_id"] for r in rows),
        }
    )
    bundle = {
        "schema_version": 1,
        "model_kind": MODEL_KIND,
        "meta_snapshot_id": None,
        "created_at": created_at,
        "feature_order": ["cohort_intercept"],
        "minimum_serving_support": 100,
        "serving_gate": serving_gate
        or {"status": "NOT_EVALUATED", "reason": "temporal_holdout_unavailable"},
        "training_match_id_hashes": sorted(canonical_hash(r["match_id"]) for r in rows),
        "known_outcome_match_id_hashes": sorted(
            {
                canonical_hash(match_id)
                for match_id in (known_outcome_ids or [r["match_id"] for r in rows])
            }
        ),
        "domain": {"game_mode": 22, "lobby_type": 7, "known_hero_ids": sorted(set(heroes))},
        "aggregate": {"matches": n, "radiant_wins": wins, "alpha": 1, "beta": 1},
        "probability_radiant": (wins + 1) / (n + 2),
        "provenance": {
            "source": "OpenDota /publicMatches",
            "lineage_sha256": lineage_hash,
            "raw_sha256": [m["sha256"] for m in manifest if m.get("sha256")],
            "start_time_min": min(r["start_time"] for r in rows),
            "start_time_max": max(r["start_time"] for r in rows),
        },
        "patch_policy": "unknown_patch_no_meta_prior; no server build or current-meta claim",
        "limitations": [
            "small selected sample, not the Dota population",
            "no trained draft classifier",
            "no draft, clock, score or economy effect",
            "no validated live calibration",
            "holdout is tiny and exploratory; no calibration or useful game-forecast claim",
        ],
    }
    bundle["release_id"] = "bootstrap-prior-" + canonical_hash(bundle)[:16]
    bundle["checksum"] = canonical_hash(bundle)
    return bundle


class Collector:
    def __init__(self, output: Path, transport: str):
        self.output, self.transport = output, transport
        self.manifest: list[dict] = []

    def fetch(self, endpoint: str, params: dict | None = None):
        params = params or {}
        url = API + endpoint + ("?" + urlencode(params) if params else "")
        entry = {
            "endpoint": endpoint,
            "parameters": params,
            "request_started_at": utcnow().isoformat(),
        }
        try:
            if self.transport == "curl":
                response = subprocess.run(
                    [
                        "/usr/bin/curl",
                        "--ipv4",
                        "--http1.1",
                        "--fail",
                        "--silent",
                        "--show-error",
                        "--max-time",
                        "25",
                        url,
                    ],
                    capture_output=True,
                    check=True,
                    timeout=30,
                )
                content = response.stdout
                entry["status"] = 200
                entry["safe_headers"] = {}
            else:
                response = httpx.get(url, timeout=25, follow_redirects=False)
                entry["status"] = response.status_code
                entry["safe_headers"] = {
                    k: v
                    for k, v in response.headers.items()
                    if k.startswith("x-rate-limit") or k == "retry-after"
                }
                response.raise_for_status()
                content = response.content
            entry["received_at"] = utcnow().isoformat()
            digest = hashlib.sha256(content).hexdigest()
            entry.update(sha256=digest, raw_path="raw/" + digest + ".json", bytes=len(content))
            atomic_bytes(self.output / entry["raw_path"], content)
            result = json.loads(content)
            if not isinstance(result, list):
                raise ValueError("expected a JSON list")  # noqa: TRY004 - source validation contract
            entry["rows"] = len(result)
            self.manifest.append(entry)
            atomic_json(self.output / "manifest.json", self.manifest)
            return result, entry
        except (OSError, ValueError, subprocess.SubprocessError, httpx.HTTPError) as error:
            entry["error"] = type(error).__name__ + ": " + str(error)[:250]
            self.manifest.append(entry)
            atomic_json(self.output / "manifest.json", self.manifest)
            return [], entry


def run(args) -> dict:
    output = Path(args.output)
    collector = Collector(output, args.transport)
    all_cards, live, cursor = [], [], None
    row_roles = {}
    heroes = []
    if getattr(args, "reprocess", False):
        collector.manifest = json.loads((output / "manifest.json").read_text())
        for entry in collector.manifest:
            if not entry.get("sha256"):
                continue
            content = (output / entry["raw_path"]).read_bytes()
            if hashlib.sha256(content).hexdigest() != entry["sha256"]:
                raise ValueError("raw checksum mismatch")
            values = json.loads(content)
            if entry["endpoint"] == "heroes":
                heroes = values
            elif entry["endpoint"] == "publicMatches":
                all_cards.extend(values)
                if entry.get("audit_partition"):
                    row_roles.update(
                        {str(card["match_id"]): entry["audit_partition"] for card in values}
                    )
            elif entry["endpoint"] == "live":
                live.append((values, entry["received_at"]))
    else:
        heroes, _ = collector.fetch("heroes")
        for _ in range(args.pages):
            cards, _ = collector.fetch(
                "publicMatches", {"less_than_match_id": cursor} if cursor else {}
            )
            if not cards:
                break
            all_cards.extend(cards)
            cursor = min(c["match_id"] for c in cards)
        for index in range(args.live_samples):
            if index:
                time.sleep(args.interval)
            snapshots, entry = collector.fetch("live")
            live.append((snapshots, entry.get("received_at", entry["request_started_at"])))
    rejected, rows, seen = Counter(), [], set()
    for card in all_cards:
        try:
            row = historical_row(card)
            if row["match_id"] in row_roles:
                row["audit_partition"] = row_roles[row["match_id"]]
            if row["match_id"] in seen:
                rejected["duplicate_match_id"] += 1
                continue
            seen.add(row["match_id"])
            rows.append(row)
        except (ValueError, KeyError, TypeError) as error:
            rejected[str(error)] += 1
    live_reports, normalized = [], []
    for snapshots, received in live:
        reasons, ages, field_counts, normalized_sample = Counter(), [], Counter(), []
        for snapshot in snapshots:
            field_counts.update(snapshot.keys())
            try:
                row = normalize_live(snapshot, datetime.fromisoformat(received))
                reasons[row["eligibility_reason"] or "eligible"] += 1
                ages.append(row["quality"]["source_age_at_receipt_s"])
                normalized.append(row)
                normalized_sample.append(row)
            except (ValueError, TypeError, OverflowError) as error:
                reasons["structural_error:" + str(error)] += 1
        live_reports.append(
            {
                "received_at": received,
                "rows": len(snapshots),
                "field_presence": dict(field_counts),
                "admission": dict(reasons),
                "age_s_min": min(ages) if ages else None,
                "age_s_max": max(ages) if ages else None,
                "fresh_180s": sum(0 <= age <= 180 for age in ages),
                "semantic_hashes": [r["semantic_hash"] for r in normalized_sample],
            }
        )
    report = {
        "created_at": utcnow().isoformat(),
        "source": API,
        "historical": {
            "fetched_rows": len(all_cards),
            "eligible_unique_matches": len(rows),
            "rejections": dict(rejected),
            "field_presence": dict(Counter(k for c in all_cards for k in c)),
            "cohorts": dict(
                Counter(str((c.get("game_mode"), c.get("lobby_type"))) for c in all_cards)
            ),
        },
        "live": live_reports,
        "split": split_report(rows),
        "parsed_audit": {
            "status": "not_collected",
            "parser_versions": [],
            "rich_feature_parity": "not_proven",
        },
        "contract": {
            "comparable": ["hero IDs", "Radiant/Dire roster", "game mode", "lobby type"],
            "not_verified": [
                "radiant_lead vs historical gold",
                "team scores vs player kills",
                "game clock paired semantic parity",
            ],
            "excluded": ["account IDs", "names", "winner", "postgame stats"],
            "patch_policy": "unknown; no-meta fallback only",
            "meta_policy": "META_AS_OF_BINDING_V1 deferred; meta_snapshot_id=null",
        },
        "collection_errors": [m for m in collector.manifest if m.get("error")],
        "limitations": [
            "API-selected sample; no population representativeness",
            "Historical outcome availability reconstructed only for diagnostics",
            "No paired live/completed same-match corpus",
            "No public redistribution license established; raw local only",
            "Freshness evidence applies only at exact recorded receipt time",
        ],
    }
    atomic_json(output / "training_rows.json", rows)
    atomic_json(output / "normalized_live.json", normalized)
    atomic_json(output / "report.json", report)
    if rows:
        vocabulary = [h["id"] for h in heroes if type(h.get("id")) is int]
        if not vocabulary:
            vocabulary = [h for row in rows for h in row["radiant_heroes"] + row["dire_heroes"]]
        split = report["split"]
        retained_ids = set(split["split_ids"]["train"])
        candidate_rows = [r for r in rows if r["match_id"] in retained_ids]
        if not candidate_rows:
            candidate_rows = [
                r for r in rows if r.get("audit_partition") == "training_earlier"
            ] or rows
        gate = {
            "status": "PASSED"
            if split["purged_counts"]["train"] >= 100 and split["metrics"] is not None
            else "BLOCKED",
            "reason": None
            if split["purged_counts"]["train"] >= 100 and split["metrics"] is not None
            else (
                "insufficient_cohort_support"
                if split["metrics"] is not None
                else "temporal_holdout_unavailable"
            ),
            "policy": split["policy"],
            "purged_training_matches": split["purged_counts"]["train"],
            "holdout_matches": split["purged_counts"]["test"],
            "quality_claim_permitted": False,
        }
        atomic_json(
            output / "bootstrap_model.json",
            build_bundle(
                candidate_rows,
                collector.manifest,
                vocabulary,
                report["created_at"],
                gate,
                [r["match_id"] for r in rows],
            ),
        )
    text = (
        "# Phase 0 bounded OpenDota audit\n\n"
        + f"Collected at {report['created_at']}. Historical rows: {len(all_cards)}; eligible unique ranked All Pick: {len(rows)}.\n\n"
        + "| Live sample | Rows | Eligible | Fresh ≤180s | Source age min/max seconds |\n|---|---:|---:|---:|---|\n"
    )
    for index, sample in enumerate(live_reports):
        text += f"| {index + 1} | {sample['rows']} | {sample['admission'].get('eligible', 0)} | {sample['fresh_180s']} | {sample['age_s_min']} / {sample['age_s_max']} |\n"
    text += (
        "\nTemporal split: `"
        + report["split"]["status"]
        + "`. This sample does not support a model quality claim. Serving artifact is an explicitly named no-meta cohort prior candidate; it is unavailable when support or temporal evaluation gates fail. It does not react to draft, score, clock or economy.\n\nParser versions and richer feature parity were not checked. No safe meta snapshot is published. Patch/build is unknown. Raw responses and labeled rows remain local and are excluded from the serving artifact.\n"
    )
    atomic_bytes(output / "report.md", text.encode())
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default=".local/audit")
    parser.add_argument(
        "--reprocess",
        action="store_true",
        help="verify hashes and reproduce from existing local manifest without network",
    )
    parser.add_argument("--pages", type=int, default=5)
    parser.add_argument("--live-samples", type=int, default=3)
    parser.add_argument("--interval", type=float, default=60)
    parser.add_argument("--transport", choices=("httpx", "curl"), default="httpx")
    args = parser.parse_args()
    if not 1 <= args.pages <= 10 or not 1 <= args.live_samples <= 3 or args.interval < 60:
        parser.error("bounded audit requires 1..10 pages, 1..3 live samples, interval >=60s")
    report = run(args)
    print(
        json.dumps(
            {
                "output": args.output,
                "historical": report["historical"],
                "errors": len(report["collection_errors"]),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
