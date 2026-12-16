"""Bounded, resumable UTC day/hour sampling through read-only OpenDota Explorer.

Every request is charged ten units by worker.fetch against the shared PG budget.
Source receipts remain local; no import, DB reset, or publication is performed here.
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import time
from collections import Counter
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.parse import urlencode

import httpx

from .audit import atomic_bytes, atomic_json, historical_row
from .batch import COMPLETED_SOURCES, adapt_completed_card, completed_cards
from .config import Settings
from .contracts import canonical_hash, utcnow
from .storage import Storage
from .worker import fetch

COLUMNS = (
    "match_id,match_seq_num,start_time,duration,radiant_win,game_mode,lobby_type,"
    "avg_rank_tier,num_rank_tier,cluster,radiant_team,dire_team"
)
POLICY = "UTC_DAY_HOUR_QUOTAS_MODULO_PREFILTER_HASH_ORDER_V1"


def make_plan(start_date, end_date, seed=20261209, modulus=100, hourly_quota=80):
    start, end = date.fromisoformat(start_date), date.fromisoformat(end_date)
    if not 1 <= (end - start).days <= 31:
        raise ValueError("plan must contain 1..31 UTC days; end date is exclusive")
    if any(type(v) is not int for v in (seed, modulus, hourly_quota)):
        raise ValueError("sampling parameters must be integers")
    if not 0 <= seed <= 2**31 - 1 or not 1 <= modulus <= 10000 or not 1 <= hourly_quota <= 80:
        raise ValueError("invalid bounded sampling parameters")
    days = []
    current = start
    while current < end:
        lo = int(datetime.combine(current, datetime.min.time(), UTC).timestamp())
        days.append({"day": current.isoformat(), "start_time": lo, "end_time": lo + 86400})
        current += timedelta(days=1)
    plan = {
        "schema_version": 1,
        "source": COMPLETED_SOURCES["explorer"],
        "sampling_policy": POLICY,
        "seed": seed,
        "modulus": modulus,
        "hourly_quota": hourly_quota,
        "cohort": {"game_mode": 22, "lobby_type": 7, "minimum_avg_rank_tier": 0},
        "days": days,
        "availability": "actual receipt timestamps; historical availability is not asserted",
        "population_claim": "time-stratified API subset; no population representativeness claim",
    }
    plan["plan_id"] = canonical_hash(plan)
    return plan


def sampling_sql(plan, day):
    lo, hi = day["start_time"], day["end_time"]
    seed, modulus, quota = plan["seed"], plan["modulus"], plan["hourly_quota"]
    if any(type(v) is not int for v in (lo, hi, seed, modulus, quota)) or hi - lo != 86400:
        raise ValueError("invalid SQL day or sampling parameters")
    if not 0 <= seed <= 2**31 - 1 or not 1 <= modulus <= 10000 or not 1 <= quota <= 80:
        raise ValueError("invalid SQL sampling bounds")
    return (
        f"WITH sampled AS (SELECT {COLUMNS}, "
        "row_number() OVER (PARTITION BY floor(start_time/3600) "
        f"ORDER BY md5(match_id::text || ':{seed}')) AS quota_row "
        f"FROM public_matches WHERE start_time>={lo} AND start_time<{hi} "
        "AND game_mode=22 AND lobby_type=7 AND avg_rank_tier>=0 "
        f"AND mod(match_id,{modulus})={seed % modulus}) "
        f"SELECT {COLUMNS} FROM sampled WHERE quota_row<={quota} "
        f"ORDER BY start_time,match_id LIMIT {24 * quota + 1}"
    )


class ExplorerQueryTimeout(ValueError):
    """Explorer returned a query timeout or cancellation inside an HTTP 200 receipt."""


def _query_timed_out(raw):
    payload = json.loads(raw)
    error = payload.get("err") if isinstance(payload, dict) else None
    if isinstance(error, dict):
        codes = [error[key] for key in ("code", "sqlstate") if key in error]
        if codes:
            return all(code == "57014" for code in codes)
        error = error.get("message")
    return isinstance(error, str) and error.strip().lower() in {
        "timeout",
        "query timeout",
        "query read timeout",
        "statement timeout",
        "canceling statement due to statement timeout",
        "sqlstate 57014",
        "57014",
    }


def audit_response(raw, plan, day, fetched_at):
    """Validate requested selection without consulting labels for selection."""
    try:
        cards = completed_cards(raw, COMPLETED_SOURCES["explorer"])
    except ValueError as error:
        if str(error) == "invalid_explorer_response" and _query_timed_out(raw):
            raise ExplorerQueryTimeout("explorer_query_timeout") from error
        raise
    accepted, rejections, hours, seen = [], [], Counter(), set()
    for index, card in enumerate(cards):
        try:
            if not isinstance(card, dict):
                raise ValueError("invalid_source_row")  # noqa: TRY004 -- source validation contract
            row = historical_row(adapt_completed_card(card, COMPLETED_SOURCES["explorer"]))
            if not day["start_time"] <= row["start_time"] < day["end_time"]:
                raise ValueError("outside_requested_day")
            if row["estimated_end_at"] >= fetched_at.timestamp():
                raise ValueError("outcome_before_estimated_end")
            if int(row["match_id"]) % plan["modulus"] != plan["seed"] % plan["modulus"]:
                raise ValueError("outside_requested_modulo")
            rank = card.get("avg_rank_tier")
            if type(rank) not in (int, float) or not 0 <= rank <= 100:
                raise ValueError("invalid_requested_rank")
            if row["match_id"] in seen:
                raise ValueError("duplicate_match_id")
            hour = row["start_time"] // 3600
            if hours[hour] >= plan["hourly_quota"]:
                raise ValueError("hour_quota_exceeded")
            seen.add(row["match_id"])
            hours[hour] += 1
            accepted.append(row)
        except (ValueError, KeyError, TypeError, OverflowError) as error:
            rejections.append(
                {
                    "row_index": index,
                    "match_id": str(card.get("match_id")) if isinstance(card, dict) else None,
                    "reason": str(error)[:160],
                }
            )
    return {
        "rows": len(cards),
        "accepted_rows": len(accepted),
        "rejections": rejections,
        "by_hour_utc": {
            str(hour - day["start_time"] // 3600): count for hour, count in sorted(hours.items())
        },
        "underfilled_hours": sum(
            hours[day["start_time"] // 3600 + h] < plan["hourly_quota"] for h in range(24)
        ),
        "start_time_min": min((r["start_time"] for r in accepted), default=None),
        "start_time_max": max((r["start_time"] for r in accepted), default=None),
    }


def _retryable_receipt(directory, entry):
    if entry.get("error") == "ValueError: invalid_explorer_response":
        # Older collectors collapsed all HTTP 200 error envelopes into this error.
        digest = entry.get("sha256")
        if (
            not isinstance(digest, str)
            or len(digest) != 64
            or any(c not in "0123456789abcdef" for c in digest)
        ):
            return False
        relative = f"raw/{digest}.json"
        if entry.get("raw_file") != relative:
            return False
        try:
            path = (directory / relative).resolve()
            if not path.is_relative_to(directory.resolve()):
                return False
            with path.open("rb") as handle:
                body = handle.read(2_000_001)
            return (
                len(body) <= 2_000_000
                and hashlib.sha256(body).hexdigest() == digest
                and _query_timed_out(body)
            )
        except (OSError, ValueError, RecursionError):
            return False
    if "retryable" in entry:
        return entry["retryable"]
    # Older receipts stored just the error class and message.
    error = entry.get("error", "")
    return (
        entry.get("state") == "started"
        or error == "RuntimeError: SOURCE_BUDGET_EXHAUSTED"
        or error.startswith(
            (
                "ConnectError:",
                "ConnectTimeout:",
                "ReadTimeout:",
                "ReadError:",
                "WriteError:",
                "WriteTimeout:",
                "PoolTimeout:",
                "RemoteProtocolError:",
            )
        )
        or (
            error.startswith("HTTPStatusError:")
            and any(
                status in error
                for status in ("Server error '5", "Client error '408 ", "Client error '429 ")
            )
        )
    )


@contextmanager
def _locked_plan(directory, plan):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / ".collection.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        plan_path = directory / "plan.json"
        if plan_path.exists():
            if json.loads(plan_path.read_text()) != plan:
                raise ValueError("resume plan changed; use a new output directory")
        elif (directory / "manifest.json").exists():
            raise ValueError("manifest without frozen collection plan")
        else:
            atomic_json(plan_path, plan)
        yield directory


def collect(
    directory,
    plan,
    max_requests,
    attempts_per_day=3,
    interval=65,
    *,
    retry_transient_day=False,
    storage=None,
    fetch_fn=fetch,
    sleep_fn=time.sleep,
):
    if not 1 <= max_requests <= 100 or not 1 <= attempts_per_day <= 3 or interval < 65:
        raise ValueError("require max_requests 1..100, attempts_per_day 1..3, interval >=65s")
    with _locked_plan(directory, plan) as locked_directory:
        return _collect_locked(
            locked_directory,
            plan,
            max_requests,
            attempts_per_day,
            interval,
            retry_transient_day,
            storage,
            fetch_fn,
            sleep_fn,
        )


def _collect_locked(
    directory,
    plan,
    max_requests,
    attempts_per_day,
    interval,
    retry_transient_day,
    storage,
    fetch_fn,
    sleep_fn,
):
    manifest_path = directory / "manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else []
    start = 0
    terminal_failure = False
    if retry_transient_day:
        if len(plan["days"]) != 1:
            raise ValueError("daily retries require a single UTC day")
        if manifest and not any(e.get("success") for e in manifest):
            if _retryable_receipt(directory, manifest[-1]):
                start = len(manifest)
                last_start = datetime.fromisoformat(manifest[-1]["request_started_at"])
                elapsed = max(0, (utcnow() - last_start).total_seconds())
                if elapsed < interval:
                    sleep_fn(interval - elapsed)
            else:
                terminal_failure = True
    storage = storage or Storage(Settings.from_env().database_url)
    stop_reason = (
        "permanent_source_failure" if terminal_failure else "completed_or_attempts_exhausted"
    )
    attempts = Counter(e["day"] for e in manifest[start:])
    completed = {e["day"] for e in manifest if e.get("success")}
    # Round-robin retries give every day a chance before spending retries on one day.
    for _round in range(attempts_per_day):
        for day in plan["days"]:
            if (
                terminal_failure
                or day["day"] in completed
                or attempts[day["day"]] >= attempts_per_day
            ):
                continue
            if len(manifest) - start >= max_requests:
                stop_reason = "max_requests_reached"
                break
            sql = sampling_sql(plan, day)
            attempts[day["day"]] += 1
            entry = {
                "endpoint": "explorer",
                "source": COMPLETED_SOURCES["explorer"],
                "plan_id": plan["plan_id"],
                "day": day["day"],
                "attempt": start + attempts[day["day"]],
                "rate_cost": 10,
                "parameters": {"sql": sql},
                "request_started_at": utcnow().isoformat(),
                "state": "started",
            }
            # A crash consumes an attempt, preventing unbounded retries after restart.
            manifest.append(entry)
            atomic_json(manifest_path, manifest)
            try:
                raw = fetch_fn(storage, "/explorer?" + urlencode({"sql": sql}))
                received = utcnow()
                content = raw.encode()
                digest = hashlib.sha256(content).hexdigest()
                relative = f"raw/{digest}.json"
                atomic_bytes(directory / relative, content)
                entry.update(
                    sha256=digest,
                    raw_file=relative,
                    bytes=len(content),
                    fetched_at=received.isoformat(),
                    status=200,
                )
                # Persist the original receipt before parsing or acceptance decisions.
                atomic_json(manifest_path, manifest)
                result = audit_response(raw, plan, day, received)
                rejection_path = f"rejections/{digest}.json"
                rejected = result.pop("rejections")
                atomic_json(directory / rejection_path, rejected)
                entry.update(
                    result,
                    rejection_file=rejection_path,
                    rejected_rows=len(rejected),
                    success=not rejected,
                    state="failed" if rejected else "complete",
                )
                if rejected:
                    entry["error"] = "source_response_rejected_rows"
                else:
                    completed.add(day["day"])
            except (httpx.HTTPError, ValueError, TypeError, KeyError, RuntimeError) as error:
                entry.update(error=f"{type(error).__name__}: {str(error)[:250]}", state="failed")
                entry.setdefault("fetched_at", utcnow().isoformat())
                entry["retryable"] = isinstance(error, (httpx.TransportError, ExplorerQueryTimeout))
                if isinstance(error, httpx.HTTPStatusError):
                    entry["status"] = error.response.status_code
                    entry["retryable"] = (
                        entry["status"] in (408, 429) or 500 <= entry["status"] < 600
                    )
                if str(error) == "SOURCE_BUDGET_EXHAUSTED":
                    stop_reason = "shared_budget_or_source_block"
                    entry["retryable"] = True
            atomic_json(manifest_path, manifest)
            print(
                json.dumps(
                    {
                        "day": entry["day"],
                        "attempt": entry["attempt"],
                        "success": entry.get("success", False),
                        "accepted_rows": entry.get("accepted_rows", 0),
                        "error": entry.get("error"),
                    }
                ),
                flush=True,
            )
            if stop_reason == "shared_budget_or_source_block":
                break
            if (
                retry_transient_day
                and not entry.get("success")
                and not _retryable_receipt(directory, entry)
            ):
                stop_reason = "permanent_source_failure"
                break
            pending = any(
                d["day"] not in completed and attempts[d["day"]] < attempts_per_day
                for d in plan["days"]
            )
            if len(manifest) - start < max_requests and pending:
                sleep_fn(interval)
        if stop_reason != "completed_or_attempts_exhausted":
            break
    summary = {
        "plan_id": plan["plan_id"],
        "stop_reason": stop_reason,
        "attempts": len(manifest),
        "maximum_rate_cost": 10 * len(manifest),
        "successful_days": sum(bool(e.get("success")) for e in manifest),
        "accepted_rows": sum(e.get("accepted_rows", 0) for e in manifest if e.get("success")),
        "max_requests": max_requests,
        "attempts_per_day": attempts_per_day,
    }
    atomic_json(directory / "collection_summary.json", summary)
    return summary


def collect_completed_day(
    directory,
    utc_day,
    *,
    max_requests=3,
    attempts_per_day=3,
    interval=65,
    seed=20261209,
    modulus=100,
    hourly_quota=80,
    now=None,
    storage=None,
    fetch_fn=fetch,
    sleep_fn=time.sleep,
):
    """Airflow entry point for one fixed completed UTC day, safe to retry.

    Use a dedicated directory per day. This checks calendar completion, not that
    every source outcome has arrived; schedule with an explicit availability lag.
    It only collects: the caller owns import, DQ and publication decisions.
    """
    day = date.fromisoformat(utc_day)
    observed = now or utcnow()
    if observed.tzinfo is None or day >= observed.astimezone(UTC).date():
        raise ValueError("collection requires a completed UTC day and timezone-aware clock")
    plan = make_plan(
        day.isoformat(), (day + timedelta(days=1)).isoformat(), seed, modulus, hourly_quota
    )
    return collect(
        directory,
        plan,
        max_requests,
        attempts_per_day,
        interval,
        retry_transient_day=True,
        storage=storage,
        fetch_fn=fetch_fn,
        sleep_fn=sleep_fn,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True, help="exclusive UTC date")
    parser.add_argument("--seed", type=int, default=20261209)
    parser.add_argument("--modulus", type=int, default=100)
    parser.add_argument("--hourly-quota", type=int, default=80)
    parser.add_argument("--max-requests", type=int, required=True)
    parser.add_argument("--attempts-per-day", type=int, default=3)
    parser.add_argument("--interval", type=float, default=65)
    parser.add_argument("--plan-only", action="store_true")
    args = parser.parse_args()
    plan = make_plan(args.start_date, args.end_date, args.seed, args.modulus, args.hourly_quota)
    if args.plan_only:
        with _locked_plan(args.output, plan):
            print(
                json.dumps(
                    {
                        "plan_id": plan["plan_id"],
                        "days": len(plan["days"]),
                        "maximum_rows": len(plan["days"]) * 24 * plan["hourly_quota"],
                    }
                )
            )
        return
    print(
        json.dumps(
            collect(args.output, plan, args.max_requests, args.attempts_per_day, args.interval)
        )
    )


if __name__ == "__main__":
    main()
