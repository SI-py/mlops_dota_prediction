"""Bounded, resumable ID-stratified collection; the batch importer validates rows.

ID offsets are sampling probes, never inferred dates or population weights.
Run inside the pipeline service so requests share the live PostgreSQL budget.
"""

import argparse
import hashlib
import json
import os
import time
from pathlib import Path

import httpx

from dotapulse.audit import atomic_json
from dotapulse.config import Settings
from dotapulse.contracts import utcnow
from dotapulse.storage import Storage
from dotapulse.worker import fetch


def collect(directory, anchors, attempts_per_anchor):
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "raw").mkdir(exist_ok=True)
    manifest_path = directory / "manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else []
    storage = Storage(Settings.from_env().database_url)
    for anchor in anchors:
        prior = [entry for entry in manifest if entry.get("anchor") == anchor]
        successful = [entry for entry in prior if entry.get("sha256")]
        cursor = successful[-1]["next_cursor"] if successful else anchor
        for page in range(len(prior), attempts_per_anchor):
            entry = {
                "endpoint": "publicMatches",
                "parameters": {"less_than_match_id": cursor},
                "anchor": anchor,
                "page": page,
                "request_started_at": utcnow().isoformat(),
            }
            try:
                raw = fetch(storage, f"/publicMatches?less_than_match_id={cursor}")
                rows = json.loads(raw)
                if not isinstance(rows, list) or not rows:
                    raise ValueError("empty or invalid response")
                next_cursor = min(row["match_id"] for row in rows)
                if type(next_cursor) is not int or not 0 < next_cursor < cursor:
                    raise ValueError("source cursor did not advance")
                digest = hashlib.sha256(raw.encode()).hexdigest()
                target = directory / "raw" / f"{digest}.json"
                with target.with_suffix(".tmp").open("w") as handle:
                    handle.write(raw)
                    handle.flush()
                    os.fsync(handle.fileno())
                target.with_suffix(".tmp").replace(target)
                cursor = next_cursor
                entry.update(
                    status=200,
                    sha256=digest,
                    raw_file=f"raw/{digest}.json",
                    next_cursor=cursor,
                )
            except (httpx.HTTPError, ValueError, TypeError, KeyError, RuntimeError) as error:
                entry["error"] = f"{type(error).__name__}: {str(error)[:160]}"
            entry["fetched_at"] = utcnow().isoformat()
            manifest.append(entry)
            atomic_json(manifest_path, manifest)
            print(json.dumps({"anchor": anchor, "attempt": page + 1, "ok": "sha256" in entry}))
            time.sleep(3.5)
    summary = {
        "attempts": len(manifest),
        "successes": sum("sha256" in entry for entry in manifest),
        "sampling_policy": "explicit_match_id_anchors_not_representative_population",
        "anchors": anchors,
    }
    atomic_json(directory / "collection_summary.json", summary)
    print(json.dumps(summary))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--anchors", type=int, nargs="+", required=True)
    parser.add_argument("--attempts-per-anchor", type=int, default=18)
    args = parser.parse_args()
    if (
        not 1 <= args.attempts_per_anchor <= 200
        or len(args.anchors) * args.attempts_per_anchor > 200
        or len(set(args.anchors)) != len(args.anchors)
        or min(args.anchors) <= 0
    ):
        parser.error("use unique positive anchors and at most 200 total attempts")
    collect(args.output, args.anchors, args.attempts_per_anchor)
