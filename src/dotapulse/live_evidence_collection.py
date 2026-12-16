"""Bounded GET-only completion evidence for matches already admitted to live.

Normal resolver retains new evidence. This job fills legacy gaps and checks stale
conflicts against the canonical outcome; retries count even after a crash.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path

import httpx

from .config import Settings
from .contracts import parse_time
from .live_feature_probe import read_receipt
from .live_mart_job import mart_lock
from .storage import Storage
from .worker import fetch

SCHEMA = """
CREATE TABLE IF NOT EXISTS live_evidence_attempts(
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 source_match_id text NOT NULL,
 attempted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 finished_at timestamptz, status text NOT NULL DEFAULT 'STARTED'
);
CREATE INDEX IF NOT EXISTS live_evidence_attempt_time ON live_evidence_attempts(attempted_at);
"""


def collect(storage, limit=2, enabled=True):
    if type(limit) is not int or not 1 <= limit <= 30:
        raise ValueError("evidence acquisition requires limit 1..30")
    if not enabled:
        return {"status": "disabled", "attempted": 0}
    result = {"status": "complete", "attempted": 0, "confirmed": 0, "failed": 0}
    with mart_lock(storage):
        with storage.connect() as c:
            c.execute(SCHEMA)
        for index in range(limit):
            with storage.connect() as c:
                used = c.execute(
                    "SELECT count(*) AS n FROM live_evidence_attempts WHERE attempted_at>clock_timestamp()-interval '24 hours'"
                ).fetchone()["n"]
                if used >= 60:
                    result["status"] = "daily_evidence_limit"
                    break
                row = c.execute("""
                    SELECT s.source_match_id FROM analysis_sessions s
                    JOIN match_outcomes m USING(source_match_id)
                    LEFT JOIN LATERAL (SELECT e.* FROM outcome_evidence_revisions e
                      WHERE e.source_match_id=s.source_match_id
                      ORDER BY available_at DESC,evidence_id DESC LIMIT 1) e ON true
                    WHERE s.source_mode='LIVE_POLL'
                      AND (e.evidence_id IS NULL OR e.radiant_win!=m.radiant_win
                           OR e.roster IS NULL OR e.game_mode IS NULL OR e.lobby_type IS NULL)
                      AND EXISTS (SELECT 1 FROM source_observations o WHERE o.analysis_session_id=s.analysis_session_id)
                      AND NOT EXISTS (SELECT 1 FROM live_evidence_attempts a
                        WHERE a.source_match_id=s.source_match_id
                        AND a.attempted_at>clock_timestamp()-interval '6 hours')
                    ORDER BY s.created_at,s.source_match_id LIMIT 1
                """).fetchone()
                if row is None:
                    break
                mid = row["source_match_id"]
                attempt = c.execute(
                    "INSERT INTO live_evidence_attempts(source_match_id) VALUES(%s) RETURNING id",
                    (mid,),
                ).fetchone()["id"]
            if index:
                time.sleep(3)  # Existing global source budget remains authoritative.
            result["attempted"] += 1
            try:
                raw = fetch(storage, "/matches/" + mid, raw_bytes=True)
                confirmed = storage.finalize_outcome(mid, raw_body=raw)
                status = "CONFIRMED" if confirmed else "INVALID_OR_CONFLICTING"
                result["confirmed" if confirmed else "failed"] += 1
            except (httpx.HTTPError, RuntimeError, ValueError) as error:
                # Store only a bounded error class; no raw response or personal fields.
                status = (
                    "SOURCE_BUDGET_EXHAUSTED"
                    if str(error) == "SOURCE_BUDGET_EXHAUSTED"
                    else type(error).__name__
                )
                result["failed"] += 1
            with storage.connect() as c:
                c.execute(
                    "UPDATE live_evidence_attempts SET finished_at=clock_timestamp(),status=%s WHERE id=%s",
                    (status, attempt),
                )
            if status == "SOURCE_BUDGET_EXHAUSTED":
                result["status"] = "source_budget_exhausted"
                break
    return result


def import_stage4(storage, directory):
    """Reuse SHA-verified existing GETs; actual evidence availability is now."""
    directory = Path(directory)
    manifest = json.loads((directory / "detail_manifest.json").read_text())
    if not isinstance(manifest, list) or len(manifest) > 48:
        raise ValueError("invalid bounded stage4 detail manifest")
    counts = {"imported": 0, "already_captured": 0, "not_observed_live": 0}
    with mart_lock(storage):
        for entry in manifest:
            if not entry.get("success"):
                continue
            mid = str(entry["match_id"])
            if entry.get("method") != "GET" or entry.get("endpoint") != "matches/" + mid:
                raise ValueError("only exact GET match receipts can be reused")
            raw = read_receipt(directory, entry)
            # read_receipt verifies SHA and confinement; keep the original bytes.
            raw = (directory / entry["raw_file"]).read_bytes()
            observed = parse_time(entry["received_at"])
            with storage.connect() as c:
                exists = c.execute(
                    "SELECT 1 FROM analysis_sessions WHERE source_mode='LIVE_POLL' AND source_match_id=%s",
                    (mid,),
                ).fetchone()
                if not exists:
                    counts["not_observed_live"] += 1
                    continue
                found = c.execute(
                    "SELECT 1 FROM outcome_raw_receipts r JOIN outcome_evidence_revisions e USING(receipt_id) WHERE r.source_match_id=%s AND r.raw_sha256=%s AND r.observed_at=%s",
                    (mid, entry["sha256"], observed),
                ).fetchone()
            if found:
                counts["already_captured"] += 1
                continue
            if storage.finalize_outcome(mid, raw_body=raw, observed_at=observed):
                counts["imported"] += 1
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=2)
    parser.add_argument("--import-stage4")
    args = parser.parse_args()
    storage = Storage(Settings.from_env().database_url)
    if args.import_stage4:
        result = import_stage4(storage, args.import_stage4)
    else:
        enabled = os.getenv("DOTAPULSE_BATCH_NETWORK_ENABLED", "false").lower() in (
            "true",
            "1",
            "yes",
        )
        result = collect(storage, args.limit, enabled)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
