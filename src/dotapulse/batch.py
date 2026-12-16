"""Durable bounded completed-match ingestion and rebuildable analytical projection.

Every HTTP request uses the live collector's shared PostgreSQL request budget.
Raw receipts commit before normalization/cursor advancement. ClickHouse is an
at-least-once projection; immutable (match_id, revision) keys tolerate retries.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from collections import Counter
from pathlib import Path
from urllib.parse import urlencode

import httpx
from psycopg.types.json import Jsonb

from .audit import atomic_json, historical_row
from .config import Settings
from .contracts import canonical_hash, parse_time, utcnow
from .storage import Storage, wire

CLICKHOUSE_DDL = """CREATE TABLE IF NOT EXISTS completed_match_revisions (
    match_id String, revision UInt64, source_hash String, receipt_id UInt64,
    start_time Int64, estimated_end_at Int64,
    radiant_heroes Array(UInt32), dire_heroes Array(UInt32), radiant_win UInt8,
    patch_id Nullable(String), game_mode UInt16, lobby_type UInt16,
    first_observed_at DateTime64(6, 'UTC'), outcome_available_at DateTime64(6, 'UTC'),
    is_deleted UInt8, payload String
) ENGINE = ReplacingMergeTree()
ORDER BY (match_id, revision)"""


def load_calendar(path=None):
    if not path:
        return {"patches": []}
    value = json.loads(Path(path).read_text())
    if isinstance(value, list):
        value = {"patches": value}
    if not isinstance(value, dict) or not isinstance(value.get("patches"), list):
        raise ValueError("patch calendar must contain a patches list")  # noqa: TRY004
    return value


def patch_at(timestamp, calendar):
    """Only a checked-in release calendar assigns patch; never infer from today."""
    patches = []
    for item in calendar.get("patches", []):
        start = item.get("start_time", item.get("date"))
        start = parse_time(start).timestamp() if isinstance(start, str) else start
        patch = item.get("patch_id", item.get("id", item.get("name")))
        if start is not None and patch is not None:
            patches.append((float(start), str(patch)))
    eligible = [(start, patch) for start, patch in patches if start <= timestamp]
    return max(eligible)[1] if eligible else None


def normalize_completed(raw, calendar=None):
    if not isinstance(raw, dict):
        raise ValueError("invalid_source_row")  # noqa: TRY004
    row = historical_row(raw)
    row.pop("features", None)
    row.update(game_mode=22, lobby_type=7)
    row["patch_id"] = patch_at(row["start_time"], calendar or {})
    row["patch_calendar_hash"] = (calendar or {}).get(
        "calendar_hash", canonical_hash(calendar or {})
    )
    row["patch_provenance"] = "release_calendar" if row["patch_id"] else "unknown"
    row["source_hash"] = canonical_hash(row)
    return row


COMPLETED_SOURCES = {"publicMatches": "OpenDota /publicMatches", "explorer": "OpenDota /explorer"}


def completed_cards(raw_body, source):
    """Keep the original Explorer wrapper as receipt; unwrap only for validation."""
    if source not in COMPLETED_SOURCES.values():
        raise ValueError("unsupported_completed_source")
    cards = json.loads(raw_body)
    maximum = 1000
    if source == COMPLETED_SOURCES["explorer"]:
        if not isinstance(cards, dict) or cards.get("err") is not None:
            raise ValueError("invalid_explorer_response")
        cards = cards.get("rows")
        maximum = 2000
    if not isinstance(cards, list) or len(cards) > maximum:
        raise ValueError("invalid_source_list")
    return cards


def adapt_completed_card(raw, source):
    """Explorer PG bigint strings only; publicMatches retains its strict contract."""
    if source != COMPLETED_SOURCES["explorer"] or not isinstance(raw, dict):
        return raw
    row = dict(raw)
    for key in ("match_id", "start_time", "duration"):
        value = row.get(key)
        if isinstance(value, str):
            if not value.isascii() or not value.isdecimal() or str(int(value)) != value:
                raise ValueError("invalid_explorer_" + key)
            row[key] = int(value)
    return row


def receipt_provenance(rows, receipts):
    """Attribute exact canonical revisions, without changing normalized row identity."""
    by_id = {r["id"]: r for r in receipts}
    requested = {row["receipt_id"] for row in rows}
    if set(by_id) != requested or len(by_id) != len(receipts):
        raise ValueError("dataset receipt lineage is incomplete or duplicated")
    if any(r["source"] not in COMPLETED_SOURCES.values() for r in receipts):
        raise ValueError("unsupported dataset receipt source")
    counts = dict(sorted(Counter(by_id[row["receipt_id"]]["source"] for row in rows).items()))
    sources = sorted(counts)
    lineage = wire(sorted(receipts, key=lambda r: r["id"]))
    return {
        "source": sources[0]
        if len(sources) == 1
        else (
            "OpenDota mixed completed-match sources"
            if sources
            else "OpenDota completed matches (empty)"
        ),
        "sources": sources,
        "source_match_counts": counts,
        "source_provenance_policy": "canonical_revision_receipts",
        "source_receipts": lineage,
        "receipt_lineage_sha256": canonical_hash(lineage),
    }


class BatchStore:
    def __init__(self, database_url, clickhouse_url=None, artifact_dir=None, calendar=None):
        self.storage = Storage(database_url)
        self.clickhouse_url = clickhouse_url
        self.artifact_dir = Path(artifact_dir or ".local/batch")
        self.calendar = calendar or {"patches": []}
        self.dbt_evidence = None

    def connect(self, **kwargs):
        return self.storage.connect(**kwargs)

    def initialize(self):
        with self.connect() as c:
            c.execute(Path(__file__).with_name("batch_schema.sql").read_text())

    def receive(
        self,
        raw_body,
        cursor_key=None,
        requested_cursor=None,
        received_at=None,
        source="OpenDota /publicMatches",
    ):
        """Receipt commit is independent of parsing: interrupted work is replayable."""
        if source not in COMPLETED_SOURCES.values():
            raise ValueError("unsupported_completed_source")
        digest = hashlib.sha256(raw_body.encode()).hexdigest()
        received_at = received_at or utcnow()
        with self.connect() as c:
            inserted = c.execute(
                """INSERT INTO batch_receipts(raw_body,raw_sha256,cursor_key,requested_cursor,received_at,source)
                VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(source,raw_sha256,received_at)
                DO NOTHING RETURNING id""",
                (
                    raw_body,
                    digest,
                    cursor_key,
                    requested_cursor,
                    received_at,
                    source,
                ),
            ).fetchone()
            if inserted:
                return inserted["id"]
            return c.execute(
                """SELECT id FROM batch_receipts WHERE
                source=%s AND raw_sha256=%s AND received_at=%s""",
                (source, digest, received_at),
            ).fetchone()["id"]

    def normalize_pending(self):
        changed = 0
        with self.connect() as c:
            receipt_ids = c.execute(
                "SELECT id FROM batch_receipts WHERE normalized_at IS NULL ORDER BY id"
            ).fetchall()
        for item in receipt_ids:
            # One page per transaction bounds the time live outcome finalization is locked.
            with self.connect() as c:
                c.execute("SELECT pg_advisory_xact_lock(81020)")
                receipt = c.execute(
                    "SELECT * FROM batch_receipts WHERE id=%s FOR UPDATE", (item["id"],)
                ).fetchone()
                if receipt["normalized_at"] is not None:
                    continue
                try:
                    cards = completed_cards(receipt["raw_body"], receipt["source"])
                except (ValueError, TypeError) as error:
                    c.execute(
                        "UPDATE batch_receipts SET normalized_at=now(),error=%s WHERE id=%s",
                        (str(error)[:200], receipt["id"]),
                    )
                    continue
                for raw in cards:
                    match_id = str(raw.get("match_id")) if isinstance(raw, dict) else None
                    old = (
                        c.execute(
                            """SELECT r.*, b.received_at AS source_received_at
                            FROM batch_revisions r JOIN batch_receipts b ON b.id=r.receipt_id
                            WHERE match_id=%s ORDER BY revision DESC LIMIT 1""",
                            (match_id,),
                        ).fetchone()
                        if match_id
                        else None
                    )
                    if old and old["source_received_at"] > receipt["received_at"]:
                        c.execute(
                            """INSERT INTO batch_rejections(receipt_id,match_id,reason)
                            VALUES(%s,%s,'older_source_receipt')""",
                            (receipt["id"], match_id),
                        )
                        continue
                    deleted = False
                    try:
                        row = normalize_completed(
                            adapt_completed_card(raw, receipt["source"]), self.calendar
                        )
                        if row["estimated_end_at"] >= receipt["received_at"].timestamp():
                            raise ValueError("outcome_before_estimated_end")
                    except (ValueError, TypeError, KeyError, OverflowError) as error:
                        c.execute(
                            "INSERT INTO batch_rejections(receipt_id,match_id,reason) VALUES(%s,%s,%s)",
                            (receipt["id"], match_id, str(error)[:200]),
                        )
                        if not old:
                            continue
                        # An ineligible correction must retract the previously accepted game.
                        row = dict(old["payload"])
                        row["source_hash"] = canonical_hash(raw)
                        row["retraction_reason"] = str(error)[:200]
                        deleted = True
                    if (
                        old
                        and old["source_hash"] == row["source_hash"]
                        and old["is_deleted"] == deleted
                    ):
                        continue
                    first = old["first_observed_at"] if old else receipt["received_at"]
                    c.execute("SELECT pg_advisory_xact_lock(81001)")
                    now = c.execute("SELECT clock_timestamp() AS ts").fetchone()["ts"]
                    row.update(
                        first_observed_at=first.isoformat(), outcome_available_at=now.isoformat()
                    )
                    if not deleted:
                        self.storage.record_batch_outcome(c, row, row["source_hash"])
                    c.execute(
                        """INSERT INTO batch_revisions(match_id,source_hash,receipt_id,
                        first_observed_at,outcome_available_at,is_deleted,payload)
                        VALUES(%s,%s,%s,%s,%s,%s,%s)""",
                        (
                            row["match_id"],
                            row["source_hash"],
                            receipt["id"],
                            first,
                            now,
                            deleted,
                            Jsonb(row),
                        ),
                    )
                    changed += 1
                ids = [
                    r["match_id"]
                    for r in cards
                    if isinstance(r, dict) and type(r.get("match_id")) is int and r["match_id"] > 0
                ]
                # Cursor moves in the same commit as accepted revisions and rejections.
                if receipt["cursor_key"] and ids:
                    cursor = min(ids)
                    if receipt["requested_cursor"] is None or cursor < receipt["requested_cursor"]:
                        c.execute(
                            """INSERT INTO batch_cursors(cursor_key,less_than_match_id,receipt_id)
                            VALUES(%s,%s,%s) ON CONFLICT(cursor_key) DO UPDATE SET
                            less_than_match_id=excluded.less_than_match_id,
                            receipt_id=excluded.receipt_id,updated_at=now()""",
                            (receipt["cursor_key"], cursor, receipt["id"]),
                        )
                c.execute(
                    "UPDATE batch_receipts SET normalized_at=now() WHERE id=%s", (receipt["id"],)
                )
        return changed

    def ingest(self, pages=1, scheduled=False, enabled=True):
        if not 1 <= pages <= 200:
            raise ValueError("pages must be 1..200")
        self.normalize_pending()
        if not enabled:
            return {"status": "network_disabled", "pages": 0}
        # Session lock covers fetch as well as cursor handling; no duplicate concurrent crawl.
        from .worker import fetch

        fetched = 0
        with self.connect(autocommit=True) as lock:
            if not lock.execute("SELECT pg_try_advisory_lock(81021) AS acquired").fetchone()[
                "acquired"
            ]:
                return {"status": "another_ingest_running", "pages": 0}
            try:
                for _ in range(pages):
                    with self.connect() as c:
                        if scheduled:
                            used = c.execute("""SELECT count(*) AS n FROM batch_attempts
                                WHERE scheduled AND attempted_at>now()-interval '1 hour'""").fetchone()[
                                "n"
                            ]
                            if used >= 5:
                                return {"status": "scheduled_hour_quota", "pages": fetched}
                        # Revisit newest pages each hour; explicit backfills retain their own cursor.
                        key = (
                            "scheduled:" + utcnow().strftime("%Y%m%d%H")
                            if scheduled
                            else "backfill"
                        )
                        previous = c.execute(
                            "SELECT less_than_match_id FROM batch_cursors WHERE cursor_key=%s",
                            (key,),
                        ).fetchone()
                        cursor = previous["less_than_match_id"] if previous else None
                        attempt = c.execute(
                            "INSERT INTO batch_attempts(scheduled) VALUES(%s) RETURNING id",
                            (scheduled,),
                        ).fetchone()["id"]
                    path = "/publicMatches" + (
                        "?" + urlencode({"less_than_match_id": cursor}) if cursor else ""
                    )
                    try:
                        raw = fetch(self.storage, path)
                        receipt_id = self.receive(raw, key, cursor)
                        with self.connect() as c:
                            c.execute(
                                "UPDATE batch_attempts SET receipt_id=%s WHERE id=%s",
                                (receipt_id, attempt),
                            )
                        self.normalize_pending()
                        fetched += 1
                        with self.connect() as c:
                            after = c.execute(
                                "SELECT less_than_match_id FROM batch_cursors WHERE cursor_key=%s",
                                (key,),
                            ).fetchone()
                        if not after or after["less_than_match_id"] == cursor:
                            break
                    except Exception as error:
                        with self.connect() as c:
                            c.execute(
                                "UPDATE batch_attempts SET error=%s WHERE id=%s",
                                (type(error).__name__ + ": " + str(error)[:200], attempt),
                            )
                        # Shared 429 blocked_until remains in force on subsequent Airflow retries.
                        raise
            finally:
                lock.execute("SELECT pg_advisory_unlock(81021)")
        return {"status": "ok", "pages": fetched}

    def ch_execute(self, query, body=None):
        if not self.clickhouse_url:
            raise ValueError("DOTAPULSE_CLICKHOUSE_URL is required for projection")
        with httpx.Client(timeout=60) as client:
            response = client.post(
                self.clickhouse_url,
                params={
                    "query": query,
                    "database": os.getenv("DOTAPULSE_CLICKHOUSE_DATABASE", "default"),
                    "date_time_input_format": "best_effort",
                    "wait_end_of_query": 1,
                    "async_insert": 0,
                },
                content=body,
            )
            response.raise_for_status()
            return response.text

    def project(self, limit=5000):
        self.ch_execute(CLICKHOUSE_DDL)
        with self.connect() as c:
            pending = c.execute(
                "SELECT * FROM batch_revisions WHERE projected_at IS NULL ORDER BY revision LIMIT %s",
                (limit,),
            ).fetchall()
        if not pending:
            return {"projected": 0}
        values = []
        for revision in pending:
            row = revision["payload"]
            value = {
                k: row[k]
                for k in (
                    "match_id",
                    "start_time",
                    "estimated_end_at",
                    "radiant_heroes",
                    "dire_heroes",
                    "radiant_win",
                    "patch_id",
                    "game_mode",
                    "lobby_type",
                )
            }
            value.update(
                revision=revision["revision"],
                source_hash=revision["source_hash"],
                receipt_id=revision["receipt_id"],
                is_deleted=int(revision["is_deleted"]),
                first_observed_at=revision["first_observed_at"].isoformat(),
                outcome_available_at=revision["outcome_available_at"].isoformat(),
                payload=json.dumps(row, sort_keys=True),
            )
            value["radiant_win"] = int(value["radiant_win"])
            values.append(json.dumps(value))
        self.ch_execute(
            "INSERT INTO completed_match_revisions FORMAT JSONEachRow", "\n".join(values).encode()
        )
        # ACK before mark. A crash here only causes identical immutable rows to be replayed.
        with self.connect() as c:
            c.execute(
                "UPDATE batch_revisions SET projected_at=COALESCE(projected_at,now()) WHERE revision=ANY(%s)",
                ([r["revision"] for r in pending],),
            )
        return {"projected": len(pending)}

    def project_all(self, max_batches=20):
        total = 0
        for _ in range(max_batches):
            count = self.project()["projected"]
            total += count
            if count == 0:
                return {"projected": total}
        if self.status()["pending_projection"]:
            raise RuntimeError("projection backlog remains after bounded 100000-revision drain")
        return {"projected": total}

    def canonical_rows(self, cutoff=None):
        with self.connect() as c:
            revisions = c.execute(
                """SELECT * FROM (
                SELECT DISTINCT ON(match_id) *, count(*) over (partition by match_id) AS revision_count
                FROM batch_revisions
                WHERE outcome_available_at <= %s ORDER BY match_id,revision DESC
                ) latest WHERE NOT is_deleted
                ORDER BY (payload->>'start_time')::bigint,match_id""",
                (cutoff or utcnow(),),
            ).fetchall()
        return [
            dict(
                r["payload"],
                revision=r["revision"],
                receipt_id=r["receipt_id"],
                revision_count=r["revision_count"],
                is_corrected=r["revision_count"] > 1,
            )
            for r in revisions
        ]

    def snapshot_rows(self, require_projected=False):
        # Acquire the same lock as normalization BEFORE sampling the cutoff.
        # All rows in an actual-publication snapshot have therefore committed
        # before this cutoff; an in-flight writer cannot be backdated into it.
        with self.connect() as c:
            c.execute("SELECT pg_advisory_xact_lock(81020)")
            if (
                require_projected
                and c.execute(
                    "SELECT 1 FROM batch_revisions WHERE projected_at IS NULL LIMIT 1"
                ).fetchone()
            ):
                raise RuntimeError("unprojected revisions cannot pass the dbt publication gate")
            cutoff = utcnow()
            rows = self.canonical_rows(cutoff)
            if require_projected:
                self.dbt_evidence = self.validate_dbt_results()
                result = self.ch_execute(
                    "SELECT match_id,revision,source_hash FROM completed_matches FORMAT JSONEachRow"
                )
                tested = [json.loads(line) for line in result.splitlines() if line.strip()]
                expected_keys = {(r["match_id"], r["revision"], r["source_hash"]) for r in rows}
                tested_keys = {
                    (r["match_id"], int(r["revision"]), r["source_hash"]) for r in tested
                }
                if tested_keys != expected_keys or len(tested_keys) != len(tested):
                    raise RuntimeError(
                        "canonical revisions changed since dbt build; rebuild before publication"
                    )
            return cutoff, rows

    @staticmethod
    def validate_dbt_results():
        path = Path(os.getenv("DOTAPULSE_DBT_PROJECT_DIR", "/app/dbt")) / "target/run_results.json"
        if not path.exists():
            raise RuntimeError("successful dbt build results are required before publication")
        content = path.read_bytes()
        report = json.loads(content)
        results = report.get("results", [])
        required = {
            "model.dotapulse_batch.stg_completed_revisions",
            "model.dotapulse_batch.completed_matches",
            "model.dotapulse_batch.hero_daily",
            "model.dotapulse_batch.meta_inputs",
            "test.dotapulse_batch.completed_contract",
            "test.dotapulse_batch.revision_contract",
            "test.dotapulse_batch.hero_daily_contract",
            "test.dotapulse_batch.hero_daily_reconciles",
        }
        ids = {r.get("unique_id", "") for r in results}
        if (
            not results
            or report.get("args", {}).get("which") != "build"
            or any(r.get("status") not in ("success", "pass") for r in results)
            or not all(
                any(node == name or node.startswith(name + ".") for node in ids)
                for name in required
            )
        ):
            raise RuntimeError("dbt build/DQ incomplete or failed; publication blocked")
        return {
            "invocation_id": report.get("metadata", {}).get("invocation_id"),
            "run_results_sha256": hashlib.sha256(content).hexdigest(),
        }

    def export(self, require_projected=False):
        cutoff, rows = self.snapshot_rows(require_projected)
        digest = canonical_hash(rows)
        with self.connect() as c:
            receipts = c.execute(
                "SELECT id,source,raw_sha256,received_at FROM batch_receipts WHERE id=ANY(%s) ORDER BY id",
                (sorted({row["receipt_id"] for row in rows}),),
            ).fetchall()
        provenance = receipt_provenance(rows, receipts)
        folder = self.artifact_dir / "datasets" / digest
        if (folder / "manifest.json").exists():
            manifest = json.loads((folder / "manifest.json").read_text())
            if (
                hashlib.sha256((folder / "matches.json").read_bytes()).hexdigest()
                != manifest["content_sha256"]
            ):
                raise ValueError("immutable dataset checksum mismatch")
            if "sources" in manifest:
                if any(manifest.get(key) != value for key, value in provenance.items()):
                    raise ValueError("immutable dataset source provenance mismatch")
            elif rows and manifest.get("source") != provenance["source"]:
                raise ValueError("legacy dataset manifest disagrees with receipt source provenance")
            atomic_json(self.artifact_dir / "dataset.json", rows)
            atomic_json(self.artifact_dir / "dataset_latest.json", manifest)
            return manifest
        atomic_json(folder / "matches.json", rows)
        manifest = {
            "schema_version": 1,
            "dataset_id": digest,
            "rows": len(rows),
            "matches_path": str((folder / "matches.json").resolve()),
            "content_sha256": hashlib.sha256((folder / "matches.json").read_bytes()).hexdigest(),
            "created_at": utcnow().isoformat(),
            "as_of": cutoff.isoformat(),
            "availability_mode": "actual",
            **provenance,
            "patch_calendar_hash": self.calendar.get(
                "calendar_hash", canonical_hash(self.calendar)
            ),
            "status": "ready" if rows else "insufficient_data",
            "raw_local_only": True,
            "dbt_validation": self.dbt_evidence,
        }
        atomic_json(folder / "manifest.json", manifest)
        atomic_json(self.artifact_dir / "dataset.json", rows)
        # A reader follows the pointer only after both immutable files are durable.
        atomic_json(self.artifact_dir / "dataset_latest.json", manifest)
        return manifest

    def meta(self, require_projected=False):
        from .features import build_meta_snapshot, validate_meta_snapshot

        now, rows = self.snapshot_rows(require_projected)
        snapshot = build_meta_snapshot(
            rows,
            cutoff=now.timestamp(),
            patch_id=patch_at(now.timestamp(), self.calendar),
            calendar_hash=self.calendar.get("calendar_hash", canonical_hash(self.calendar)),
            availability_mode="actual",
            published_at=now.isoformat(),
        )
        validate_meta_snapshot(snapshot)
        snapshot_id = snapshot.get(
            "meta_snapshot_id", snapshot.get("snapshot_id", canonical_hash(snapshot))
        )
        atomic_json(self.artifact_dir / "meta" / (snapshot_id + ".json"), snapshot)
        atomic_json(
            self.artifact_dir / "meta" / (snapshot_id + ".lineage.json"),
            {"dbt_validation": self.dbt_evidence, "as_of": now.isoformat()},
        )
        atomic_json(self.artifact_dir / "meta_latest.json", snapshot)
        return snapshot

    def import_directory(self, directory):
        directory = Path(directory).resolve()
        manifest = json.loads((directory / "manifest.json").read_text())
        imported = 0
        for entry in manifest:
            if entry.get("endpoint") not in COMPLETED_SOURCES or not entry.get("sha256"):
                continue
            if entry["endpoint"] == "explorer" and entry.get("success") is not True:
                continue  # Only fully audited temporal strata may enter the canonical corpus.
            path = (directory / entry["raw_file"]).resolve()
            if not path.is_relative_to(directory):
                raise ValueError("raw path escapes import directory")
            raw = path.read_bytes()
            if hashlib.sha256(raw).hexdigest() != entry["sha256"]:
                raise ValueError("raw receipt checksum mismatch")
            received_at = parse_time(entry["fetched_at"])
            if received_at > utcnow():
                raise ValueError("future receipt timestamp")
            self.receive(
                raw.decode(), received_at=received_at, source=COMPLETED_SOURCES[entry["endpoint"]]
            )
            imported += 1
        return {"receipts": imported, "revisions": self.normalize_pending()}

    def status(self):
        with self.connect() as c:
            return wire(
                c.execute("""SELECT
                (SELECT count(*) FROM batch_receipts) AS receipts,
                (SELECT count(*) FROM batch_receipts WHERE normalized_at IS NULL) AS pending_receipts,
                (SELECT count(*) FROM batch_canonical) AS matches,
                (SELECT count(*) FROM batch_revisions) AS revisions,
                (SELECT count(*) FROM batch_revisions WHERE projected_at IS NULL) AS pending_projection,
                (SELECT count(*) FROM batch_rejections) AS rejections""").fetchone()
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command",
        choices=["init", "ingest", "import", "normalize", "project", "export", "meta", "status"],
    )
    parser.add_argument("--pages", type=int, default=1)
    parser.add_argument("--scheduled", action="store_true")
    parser.add_argument("--file", type=Path)
    parser.add_argument("--directory", type=Path)
    parser.add_argument("--calendar", default=os.getenv("DOTAPULSE_PATCH_CALENDAR"))
    parser.add_argument(
        "--output",
        default=os.getenv(
            "DOTAPULSE_BATCH_ARTIFACT_DIR", os.getenv("BATCH_ARTIFACT_DIR", ".local/batch")
        ),
    )
    args = parser.parse_args()
    store = BatchStore(
        os.getenv("DATABASE_URL", Settings.from_env().database_url),
        clickhouse_url=os.getenv("DOTAPULSE_CLICKHOUSE_URL", os.getenv("CLICKHOUSE_URL")),
        artifact_dir=args.output,
        calendar=load_calendar(args.calendar),
    )
    store.initialize()
    if args.command == "init":
        result = {"status": "initialized"}
    elif args.command == "ingest":
        enabled = not args.scheduled or os.getenv(
            "DOTAPULSE_BATCH_NETWORK_ENABLED", "false"
        ).lower() in ("true", "1", "yes")
        result = store.ingest(args.pages, args.scheduled, enabled)
    elif args.command == "import":
        if args.directory:
            result = store.import_directory(args.directory)
        elif args.file:
            store.receive(args.file.read_text())
            result = {"revisions": store.normalize_pending()}
        else:
            parser.error("import requires --file raw.json or --directory raw_manifest_folder")
    elif args.command == "normalize":
        result = {"revisions": store.normalize_pending()}
    elif args.command == "project":
        result = store.project_all()
    elif args.command in ("export", "meta"):
        result = getattr(store, args.command)(require_projected=True)
        if args.command == "meta" and "snapshot_id" in result:
            result = {
                key: result[key]
                for key in ("snapshot_id", "patch_id", "cutoff", "availability_mode", "aggregate")
            }
    else:
        result = getattr(store, args.command)()
    print(json.dumps(result, default=str, sort_keys=True))


if __name__ == "__main__":
    main()
