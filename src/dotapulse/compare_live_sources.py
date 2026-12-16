"""Compare distinct fresh All Pick match IDs in contemporaneous Steam and OpenDota receipts.

Run inside the API container with `python -m dotapulse.compare_live_sources --minutes 30`.
The report reads PostgreSQL only. Missing receipts cannot distinguish a disabled source
from a transport failure. A successful empty poll contributes a measured zero.
Window counts use freshness at each receipt. Paired counts use freshness at the
later receipt in each pair. Ranked All Pick means game_mode=22 and lobby_type=7.
These counts measure source coverage, independently of model eligibility.
"""

import argparse
import hashlib
import json
from datetime import timedelta

import psycopg
from psycopg.rows import dict_row

from .config import Settings
from .contracts import normalize_live, parse_time, utcnow

PROVIDERS = ("opendota", "steam")
COHORTS = ("all_pick", "ranked_all_pick")


def _fresh_ids(candidates, evaluated, stale_seconds):
    cutoff = evaluated - timedelta(seconds=stale_seconds)
    all_pick, ranked = set(), set()
    for match, updated, is_ranked in candidates:
        if cutoff <= updated <= evaluated:
            all_pick.add(match)
            if is_ranked:
                ranked.add(match)
    return {"all_pick": all_pick, "ranked_all_pick": ranked}


def _receipts(rows, stats, provider, window_ids, stale_seconds):
    """Keep only canonical match IDs and source times after reading each raw body."""
    for row in rows:
        stats["receipts"] += 1
        if row["status"] != "NORMALIZED":
            stats["unavailable_receipts"] += 1
            continue
        body = row["raw_body"]
        if hashlib.sha256(body.encode()).hexdigest() != row["raw_sha"]:
            stats["unavailable_receipts"] += 1
            continue
        try:
            raw = json.loads(body)
            if not isinstance(raw, list) or len(raw) > 1000:
                raise ValueError("invalid bounded live receipt")
        except ValueError:
            stats["unavailable_receipts"] += 1
            continue
        stats["successful_receipts"] += 1
        stats["successful_empty_receipts"] += int(not raw)
        candidates = []
        for item in raw:
            try:
                obs = normalize_live(item, row["received_at"], source_provider=provider)
            except (TypeError, ValueError, OverflowError):
                stats["invalid_rows"] += 1
                continue
            if obs["source_match_id"] and obs["data"]["game_mode"] in (1, 22):
                updated = parse_time(obs["source_updated_at"])
                if updated <= row["received_at"]:
                    ranked = obs["data"]["game_mode"] == 22 and obs["data"]["lobby_type"] == 7
                    candidates.append((obs["source_match_id"], updated, ranked))
        for cohort, ids in _fresh_ids(candidates, row["received_at"], stale_seconds).items():
            window_ids[cohort].update(ids)
        yield row["id"], row["received_at"], candidates


def _coverage(left, right):
    return {
        "opendota": len(left),
        "steam": len(right),
        "overlap": len(left & right),
        "union": len(left | right),
        "gain_over_opendota": len(right - left),
        "overlap_ids": sorted(left & right),
        "steam_only_ids": sorted(right - left),
        "opendota_only_ids": sorted(left - right),
    }


def compare(opendota, steam, *, max_skew_seconds, stale_seconds):
    """Match chronological receipt streams once, earliest compatible pair first."""
    stats = {
        p: dict.fromkeys(
            (
                "receipts",
                "successful_receipts",
                "successful_empty_receipts",
                "unavailable_receipts",
                "invalid_rows",
            ),
            0,
        )
        for p in PROVIDERS
    }
    window_ids = {p: {cohort: set() for cohort in COHORTS} for p in PROVIDERS}
    streams = [
        _receipts(rows, stats[p], p, window_ids[p], stale_seconds)
        for p, rows in zip(PROVIDERS, (opendota, steam))
    ]
    current = [next(stream, None) for stream in streams]
    pairs = []
    unique = {cohort: [set(), set()] for cohort in COHORTS}
    while all(current):
        earlier = min((0, 1), key=lambda i: current[i][1])
        evaluated = current[1 - earlier][1]
        skew = (evaluated - current[earlier][1]).total_seconds()
        if skew > max_skew_seconds:
            current[earlier] = next(streams[earlier], None)
            continue
        ids = [_fresh_ids(candidates, evaluated, stale_seconds) for _, _, candidates in current]
        for cohort in COHORTS:
            for seen, new in zip(unique[cohort], ids):
                seen.update(new[cohort])
        pairs.append(
            {
                "evaluated_at": evaluated.isoformat(),
                "skew_seconds": skew,
                "receipts": {
                    p: {"id": receipt[0], "received_at": receipt[1].isoformat()}
                    for p, receipt in zip(PROVIDERS, current)
                },
                **{
                    f"fresh_{cohort}_matches": _coverage(ids[0][cohort], ids[1][cohort])
                    for cohort in COHORTS
                },
            }
        )
        current = [next(stream, None) for stream in streams]
    for stream in streams:
        for _ in stream:
            pass  # Finish counting receipts outside matched pairs.
    for values in stats.values():
        values["unpaired_successful_receipts"] = values["successful_receipts"] - len(pairs)
    return {
        "status": "available" if pairs else "no_comparable_receipts",
        "max_skew_seconds": max_skew_seconds,
        "freshness_seconds": stale_seconds,
        "providers": stats,
        "paired_receipts": len(pairs),
        "distinct_fresh_matches_in_window": {
            cohort: {
                p: len(window_ids[p][cohort]) if stats[p]["successful_receipts"] else None
                for p in PROVIDERS
            }
            | {
                "observed_union": len(window_ids["steam"][cohort] | window_ids["opendota"][cohort])
                if any(s["successful_receipts"] for s in stats.values())
                else None
            }
            for cohort in COHORTS
        },
        **{
            f"distinct_fresh_{cohort}_matches_in_paired_receipts": _coverage(*unique[cohort])
            if pairs
            else None
            for cohort in COHORTS
        },
        "pairs_with_steam_gain_over_opendota": {
            cohort: sum(pair[f"fresh_{cohort}_matches"]["gain_over_opendota"] > 0 for pair in pairs)
            if pairs
            else None
            for cohort in COHORTS
        },
        "pairs": pairs,
    }


def _stream(conn, provider, start, end):
    with conn.cursor(name=f"coverage_{provider}") as cur:
        cur.itersize = 1
        cur.execute(
            """
            SELECT id, received_at, status, raw_sha, raw_body FROM raw_receipts
            WHERE source_mode='LIVE_POLL' AND source_provider=%s
                AND received_at >= %s AND received_at < %s ORDER BY received_at, id
        """,
            (provider, start, end),
        )
        yield from cur


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--minutes", type=int, default=30)
    parser.add_argument("--end", type=parse_time, help="Exclusive end timestamp with timezone")
    parser.add_argument("--max-skew-seconds", type=int, default=30)
    args = parser.parse_args()
    if args.minutes <= 0 or args.max_skew_seconds < 0:
        parser.error("minutes must be positive and max-skew-seconds nonnegative")
    settings = Settings.from_env()
    end = args.end or utcnow()
    start = end - timedelta(minutes=args.minutes)
    with psycopg.connect(settings.database_url, row_factory=dict_row) as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        report = compare(
            *(_stream(conn, p, start, end) for p in PROVIDERS),
            max_skew_seconds=args.max_skew_seconds,
            stale_seconds=settings.stale_seconds,
        )
    print(
        json.dumps(
            {"start_inclusive": start.isoformat(), "end_exclusive": end.isoformat(), **report},
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
