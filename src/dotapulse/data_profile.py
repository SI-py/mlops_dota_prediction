"""Reproducible aggregate data audit; raw responses and match IDs stay local."""

from __future__ import annotations

import argparse
import hashlib
import json
from collections import Counter, defaultdict
from datetime import UTC, datetime
from itertools import pairwise
from pathlib import Path

from .audit import atomic_json, historical_row
from .batch import COMPLETED_SOURCES, adapt_completed_card


def utc(timestamp):
    return datetime.fromtimestamp(timestamp, UTC).isoformat()


def distribution(values):
    return dict(sorted(Counter(str(value) for value in values).items()))


def profile_matches(rows):
    """Independent-match statistics only; never multiply sample size by phases."""
    if not rows:
        return {"matches": 0}
    dates = Counter(utc(r["start_time"])[:10] for r in rows)
    heroes = Counter(h for r in rows for h in r["radiant_heroes"] + r["dire_heroes"])
    ordered = sorted(rows, key=lambda r: (r["start_time"], str(r["match_id"])))
    train = ordered[: int(0.6 * len(rows))]
    train_heroes = Counter(h for r in train for h in r["radiant_heroes"] + r["dire_heroes"])
    day = 86400
    first, last = ordered[0]["start_time"], ordered[-1]["start_time"]
    gaps = [b["start_time"] - a["start_time"] for a, b in pairwise(ordered)]
    return {
        "matches": len(rows),
        "unique_match_ids": len({str(r["match_id"]) for r in rows}),
        "radiant_wins": sum(r["radiant_win"] for r in rows),
        "radiant_win_rate": sum(r["radiant_win"] for r in rows) / len(rows),
        "start_time_min": utc(first),
        "start_time_max": utc(last),
        "calendar_days_inclusive": last // day - first // day + 1,
        "observed_days": len(dates),
        "by_day": dict(sorted(dates.items())),
        "by_hour_utc": distribution(
            datetime.fromtimestamp(r["start_time"], UTC).hour for r in rows
        ),
        "occupied_utc_hour_buckets": len({r["start_time"] // 3600 for r in rows}),
        "largest_gap_hours": max(gaps, default=0) / 3600,
        "by_patch": distribution(r.get("patch_id") for r in rows),
        "hero_support": dict(sorted((str(k), v) for k, v in heroes.items())),
        "hero_support_min": min(heroes.values()),
        "heroes_below_100_matches": sum(v < 100 for v in heroes.values()),
        "first_60pct_unpurged_hero_support_min": min(train_heroes.values(), default=0),
        "first_60pct_unpurged_heroes_below_100": sum(v < 100 for v in train_heroes.values()),
        "first_60pct_unpurged_missing_later_heroes": len(set(heroes) - set(train_heroes)),
        "actual_availability_fields_present": sum(
            bool(r.get("first_observed_at") and r.get("outcome_available_at")) for r in rows
        ),
    }


def profile_receipts(directory):
    directory = Path(directory)
    manifest_bytes = (directory / "manifest.json").read_bytes()
    manifest = json.loads(manifest_bytes)
    cards, accepted, rejects, anchors = [], {}, Counter(), defaultdict(list)
    conflicting = set()
    for entry in manifest:
        if not entry.get("sha256") or entry.get("endpoint") not in COMPLETED_SOURCES:
            continue
        content = (directory / entry.get("raw_file", entry.get("raw_path", ""))).read_bytes()
        if hashlib.sha256(content).hexdigest() != entry["sha256"]:
            raise ValueError("raw checksum mismatch")
        try:
            page = json.loads(content)
        except (ValueError, UnicodeDecodeError):
            rejects["invalid_source_json"] += 1
            continue
        if entry["endpoint"] == "explorer":
            if not isinstance(page, dict) or page.get("err") is not None:
                rejects["invalid_explorer_response"] += 1
                continue
            page = page.get("rows")
        if not isinstance(page, list):
            rejects["invalid_source_list"] += 1
            continue
        for card in page:
            cards.append(card)
            if entry["endpoint"] == "explorer" and entry.get("success") is not True:
                rejects["unaudited_explorer_row"] += 1
                continue
            if not isinstance(card, dict):
                rejects["invalid_source_row"] += 1
                continue
            try:
                row = historical_row(
                    adapt_completed_card(card, COMPLETED_SOURCES[entry["endpoint"]])
                )
            except (ValueError, KeyError, TypeError) as error:
                rejects[str(error)] += 1
                continue
            anchors[str(entry.get("anchor", entry.get("day", "unspecified")))].append(row)
            if row["match_id"] in accepted:
                rejects["duplicate_match_id"] += 1
                if row != accepted[row["match_id"]][0]:
                    conflicting.add(row["match_id"])
            accepted[row["match_id"]] = (row, card)
    valid_cards = [c for c in cards if isinstance(c, dict)]
    accepted_cards = [card for _, card in accepted.values()]
    spans = []
    for anchor, rows in sorted(anchors.items()):
        times = [r["start_time"] for r in rows]
        spans.append(
            {
                "anchor": anchor,
                "matches": len(rows),
                "start_time_min": utc(min(times)),
                "start_time_max": utc(max(times)),
                "span_seconds": max(times) - min(times),
            }
        )
    return {
        "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
        "attempts": len(manifest),
        "successful_receipts": sum(bool(e.get("sha256")) and not e.get("error") for e in manifest),
        "failed_or_interrupted_receipts": sum(
            bool(e.get("error")) or not e.get("sha256") for e in manifest
        ),
        "raw_rows": len(cards),
        "rejections": dict(sorted(rejects.items())),
        "conflicting_duplicate_matches": len(conflicting),
        "field_presence": dict(sorted(Counter(k for c in valid_cards for k in c).items())),
        "cohorts": distribution(f"{c.get('game_mode')}/{c.get('lobby_type')}" for c in valid_cards),
        "eligible_rank_tier": distribution(c.get("avg_rank_tier") for c in accepted_cards),
        "eligible_rank_players": distribution(c.get("num_rank_tier") for c in accepted_cards),
        "eligible_cluster": distribution(c.get("cluster") for c in accepted_cards),
        "anchor_spans": spans,
        "eligible": profile_matches([row for row, _ in accepted.values()]),
        "availability_note": "Receipt timestamps are actual observations. Historical training availability is a separate reconstructed assumption.",
        "sampling_note": "Explicit ID strata are not population probabilities; timestamps are measured from responses.",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipts", type=Path, action="append", default=[])
    parser.add_argument("--dataset", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = {"schema_version": 1, "receipt_sets": [profile_receipts(p) for p in args.receipts]}
    if args.dataset:
        content = args.dataset.read_bytes()
        report["dataset_sha256"] = hashlib.sha256(content).hexdigest()
        report["dataset"] = profile_matches(json.loads(content))
    atomic_json(args.output, report)
    print(
        json.dumps(
            {
                "output": str(args.output),
                "dataset_matches": report.get("dataset", {}).get("matches"),
            }
        )
    )


if __name__ == "__main__":
    main()
