"""Bounded read-only source probes; raw bytes and actual receipt times stay local."""

from __future__ import annotations

import argparse
import hashlib
import json
import time
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path

import httpx

from .audit import atomic_bytes, atomic_json
from .config import Settings
from .contracts import canonical_hash, source_metadata, utcnow
from .storage import Storage, wire
from .worker import fetch


def export_live(storage, directory, limit=240):
    directory = Path(directory)
    target = directory / "live_manifest.json"
    if target.exists():
        return json.loads(target.read_text())
    if not 1 <= limit <= 480:
        raise ValueError("live export must be bounded to 1..480 receipts")
    with storage.connect() as connection:
        rows = connection.execute(
            "SELECT id,raw_body,raw_sha,received_at FROM raw_receipts "
            "WHERE source_mode='LIVE_POLL' AND source_provider='opendota' ORDER BY received_at DESC,id LIMIT %s",
            (limit,),
        ).fetchall()
        complete = connection.execute(
            "SELECT s.source_match_id FROM analysis_sessions s JOIN match_outcomes o "
            "ON o.source_match_id=s.source_match_id WHERE s.source_mode='LIVE_POLL'"
        ).fetchall()
    manifest = []
    for row in reversed(rows):
        content = row["raw_body"].encode()
        digest = hashlib.sha256(content).hexdigest()
        if digest != row["raw_sha"]:
            raise ValueError("stored live receipt hash mismatch")
        relative = "raw/" + digest + ".json"
        atomic_bytes(directory / relative, content)
        manifest.append(
            {
                "endpoint": "live",
                **source_metadata("opendota"),
                "source_mode": "LIVE_POLL",
                "received_at": row["received_at"].isoformat(),
                "raw_file": relative,
                "sha256": digest,
                "receipt_id": row["id"],
            }
        )
    atomic_json(
        directory / "completed_live_ids.json", sorted(r["source_match_id"] for r in complete)
    )
    atomic_json(target, manifest)
    return manifest


def read_receipt(directory, entry):
    directory = Path(directory).resolve()
    path = (directory / entry["raw_file"]).resolve()
    if not path.is_relative_to(directory):
        raise ValueError("raw path escapes directory")
    content = path.read_bytes()
    if hashlib.sha256(content).hexdigest() != entry["sha256"]:
        raise ValueError("raw receipt checksum mismatch")
    return json.loads(content)


def make_plan(directory, historical_rows):
    directory = Path(directory)
    observations = defaultdict(set)
    for entry in json.loads((directory / "live_manifest.json").read_text()):
        for row in read_receipt(directory, entry):
            if row.get("game_mode") == 22 and row.get("lobby_type") == 7:
                mid = str(row.get("match_id"))
                if mid.isdecimal() and int(mid) > 0:
                    observations[mid].add(
                        canonical_hash(
                            {
                                k: row.get(k)
                                for k in (
                                    "game_time",
                                    "players",
                                    "radiant_score",
                                    "dire_score",
                                    "radiant_lead",
                                )
                            }
                        )
                    )
    complete = set(json.loads((directory / "completed_live_ids.json").read_text()))
    paired = sorted(
        complete & observations.keys(),
        key=lambda mid: (-len(observations[mid]), canonical_hash(mid)),
    )[:12]
    selected = [
        {
            "match_id": mid,
            "group": "observed_live_completed",
            "distinct_raw_states": len(observations[mid]),
        }
        for mid in paired
    ]
    for day in ("2026-11-19", "2026-11-23", "2026-11-27", "2026-12-01", "2026-12-05", "2026-12-08"):
        eligible = [
            r
            for r in historical_rows
            if datetime.fromtimestamp(r["start_time"], UTC).date().isoformat() == day
        ]
        eligible.sort(key=lambda r: canonical_hash([20261209, r["match_id"]]))
        selected.extend(
            {"match_id": r["match_id"], "group": "stratified_public_card", "day": day}
            for r in eligible[:2]
        )
    if len({r["match_id"] for r in selected}) != len(selected):
        raise ValueError("duplicate planned detail IDs")
    plan = {
        "schema_version": 1,
        "created_at": utcnow().isoformat(),
        "purpose": "field_availability_and_same_match_parity_not_model_evaluation",
        "source_methods": ["GET /matches/{positive_match_id}"],
        "historical_input_hash": canonical_hash(historical_rows),
        "seed": 20261209,
        "requests": selected,
        "max_attempts_per_id": 2,
        "max_total_attempts": 48,
        "interval_seconds": 6,
        "parse_submissions": False,
        "quality_claim_permitted": False,
    }
    plan["checksum"] = canonical_hash(plan)
    return plan


def collect(directory, plan, storage, fetch_fn=fetch, sleep_fn=time.sleep):
    directory = Path(directory)
    if plan.get("checksum") != canonical_hash({k: v for k, v in plan.items() if k != "checksum"}):
        raise ValueError("probe plan checksum mismatch")
    requests = plan["requests"]
    if (
        len(requests) > 24
        or plan["max_total_attempts"] != 48
        or plan["max_attempts_per_id"] != 2
        or plan["interval_seconds"] < 6
        or any(
            not isinstance(r.get("match_id"), str)
            or not r["match_id"].isascii()
            or not r["match_id"].isdecimal()
            or int(r["match_id"]) <= 0
            for r in requests
        )
    ):
        raise ValueError("invalid bounded GET-only probe plan")
    plan_path = directory / "probe_plan.json"
    if plan_path.exists() and json.loads(plan_path.read_text()) != plan:
        raise ValueError("probe plan changed; use a new directory")
    atomic_json(plan_path, plan)
    path = directory / "detail_manifest.json"
    manifest = json.loads(path.read_text()) if path.exists() else []
    stop = False
    for _ in range(2):
        for request in requests:
            mid = request["match_id"]
            attempts = [e for e in manifest if e["match_id"] == mid]
            if any(e.get("success") for e in attempts) or len(attempts) >= 2:
                continue
            if len(manifest) >= 48:
                stop = True
                break
            entry = {
                **request,
                "endpoint": "matches/" + mid,
                "method": "GET",
                "rate_cost": 1,
                "attempt": len(attempts) + 1,
                "attempted_at": utcnow().isoformat(),
                "success": False,
                "error": "attempt_incomplete",
            }
            manifest.append(entry)
            atomic_json(path, manifest)
            try:
                raw = fetch_fn(storage, "/matches/" + mid)
                received = utcnow()
                content = raw.encode()
                digest = hashlib.sha256(content).hexdigest()
                relative = "raw/" + digest + ".json"
                atomic_bytes(directory / relative, content)
                entry.update(raw_file=relative, sha256=digest, received_at=received.isoformat())
                atomic_json(path, manifest)
                payload = json.loads(raw)
                if not isinstance(payload, dict) or str(payload.get("match_id")) != mid:
                    raise ValueError("returned match identity mismatch")
                # HTTP success is distinct from parsed/complete/feature availability.
                entry.update(success=True, error=None)
            except (httpx.HTTPError, RuntimeError, ValueError, UnicodeError) as error:
                entry["error"] = type(error).__name__ + ": " + str(error)[:300]
                if str(error) == "SOURCE_BUDGET_EXHAUSTED":
                    stop = True
            atomic_json(path, manifest)
            print(
                json.dumps({k: entry[k] for k in ("group", "attempt", "success", "error")}),
                flush=True,
            )
            remaining = [
                r
                for r in requests
                if not any(e.get("success") and e["match_id"] == r["match_id"] for e in manifest)
                and sum(e["match_id"] == r["match_id"] for e in manifest) < 2
            ]
            if stop:
                break
            if remaining:
                sleep_fn(plan["interval_seconds"])
        if stop:
            break
    summary = {
        "plan_checksum": plan["checksum"],
        "planned_ids": len(requests),
        "attempts": len(manifest),
        "successful_details": sum(e.get("success") is True for e in manifest),
        "stopped_for_budget": stop,
        "parse_submissions": 0,
    }
    atomic_json(directory / "probe_summary.json", summary)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--plan-only", action="store_true")
    args = parser.parse_args()
    storage = Storage(Settings.from_env().database_url)
    export_live(storage, args.directory)
    path = args.directory / "probe_plan.json"
    plan = (
        json.loads(path.read_text())
        if path.exists()
        else make_plan(args.directory, json.loads(args.dataset.read_text()))
    )
    if args.plan_only:
        atomic_json(path, plan)
        result = {"planned_details": len(plan["requests"]), "plan_checksum": plan["checksum"]}
    else:
        result = collect(args.directory, plan, storage)
    print(json.dumps(wire(result)))


if __name__ == "__main__":
    main()
