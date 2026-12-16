"""Run-pinned, batch-only publication of actual live observations and late labels.

No training, model registration, hypothetical clocks, or network IO in export.
Raw source bytes remain in the private job inputs, never the public report.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
from contextlib import contextmanager
from pathlib import Path

from .audit import atomic_json
from .config import Settings
from .contracts import canonical_hash, parse_time
from .storage import Storage, wire

MAX_OBSERVATIONS = 50_000
MAX_RAW_BYTES = 256_000_000


@contextmanager
def mart_lock(storage):
    with storage.connect(autocommit=True) as lease:
        if not lease.execute("SELECT pg_try_advisory_lock(81030) AS held").fetchone()["held"]:
            raise RuntimeError("LIVE_MART_WRITER_BUSY")
        try:
            yield
        finally:
            lease.execute("SELECT pg_advisory_unlock(81030)")


def code_identity():
    names = (
        "live_mart.py",
        "live_mart_job.py",
        "outcome_evidence.py",
        "contracts.py",
        "features.py",
    )
    return {
        name: hashlib.sha256(Path(__file__).with_name(name).read_bytes()).hexdigest()
        for name in names
    }


def reserved_window(path):
    value = json.loads(Path(path).read_text())
    if value.get("checksum") != canonical_hash({k: v for k, v in value.items() if k != "checksum"}):
        raise ValueError("reserved protocol checksum mismatch")
    return {
        "start": value["start_time"],
        "end": value["end_time_exclusive"],
        "protocol_checksum": value["checksum"],
    }


def snapshot_inputs(storage, window):
    """One coherent MVCC snapshot. Limits fail closed; never silently truncate."""
    with storage.connect() as c:
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        view = c.execute(
            "SELECT clock_timestamp() AS as_of, pg_current_snapshot()::text AS mvcc"
        ).fetchone()
        as_of = view["as_of"]
        count = c.execute("SELECT count(*) AS n FROM source_observations").fetchone()["n"]
        if count > MAX_OBSERVATIONS:
            raise RuntimeError(
                "LIVE_MART_OBSERVATION_LIMIT: implement partitioned export before growing"
            )
        records = c.execute("""
            SELECT o.input_event_id,o.payload,o.payload_hash,o.admitted_at,
              jsonb_build_object('analysis_session_id',s.analysis_session_id,
                'source_mode',s.source_mode,'source_match_id',s.source_match_id,
                'source_lobby_id',s.source_lobby_id,'model_release_id',s.model_release_id,
                'meta_snapshot_id',s.meta_snapshot_id,'patch_id',s.patch_id,
                'binding_created_at',s.binding_created_at,'binding_policy',s.binding_policy) AS session,
              b.created_at AS outbox_created_at,d.decision,
              CASE WHEN i.input_event_id IS NULL THEN NULL ELSE
                jsonb_build_object('payload_hash',i.payload_hash,'disposition',i.disposition) END AS inbox
            FROM source_observations o JOIN analysis_sessions s USING(analysis_session_id)
            LEFT JOIN outbox b ON b.event_id=o.input_event_id
            LEFT JOIN decisions d ON d.analysis_session_id=o.analysis_session_id AND d.session_seq=o.session_seq
            LEFT JOIN consumer_inbox i USING(input_event_id)
            ORDER BY o.analysis_session_id,o.session_seq
        """).fetchall()
        mids = sorted(
            {
                r["session"]["source_match_id"]
                for r in records
                if r["session"]["source_mode"] == "LIVE_POLL"
            }
        )
        rids = sorted(
            {
                r["payload"].get("raw_receipt_id")
                for r in records
                if r["payload"].get("raw_receipt_id")
            }
        )
        size = c.execute(
            "SELECT coalesce(sum(octet_length(raw_body)),0) AS n FROM raw_receipts WHERE id=ANY(%s)",
            (rids,),
        ).fetchone()["n"]
        if size > MAX_RAW_BYTES:
            raise RuntimeError("LIVE_MART_RAW_LIMIT: implement partitioned export before growing")
        receipts = c.execute(
            "SELECT id,source_mode,source_provider,raw_sha,raw_body,received_at FROM raw_receipts WHERE id=ANY(%s) ORDER BY id",
            (rids,),
        ).fetchall()
        outcomes = c.execute(
            """
            SELECT m.*,
                (SELECT r.id FROM match_outcome_revisions r WHERE r.source_match_id=m.source_match_id
                 AND r.source_hash=m.source_hash ORDER BY r.id DESC LIMIT 1) AS revision_id,
                LEAST(m.available_at,
                (SELECT min(r.available_at) FROM match_outcome_revisions r WHERE r.source_match_id=m.source_match_id),
                (SELECT k.available_at FROM known_completed_matches k WHERE k.source_match_id=m.source_match_id),
                (SELECT min(e.available_at) FROM outcome_evidence_revisions e WHERE e.source_match_id=m.source_match_id)) AS first_available_at
            FROM match_outcomes m WHERE source_match_id=ANY(%s) AND available_at<=%s
            ORDER BY source_match_id
        """,
            (mids, as_of),
        ).fetchall()
        # Completion stays known operationally after a bad batch correction, but
        # a retracted training label must no longer appear in a new dataset.
        if c.execute("SELECT to_regclass('public.batch_revisions') AS name").fetchone()["name"]:
            latest_batch = c.execute(
                """
                SELECT DISTINCT ON (match_id) match_id,revision,is_deleted,source_hash,outcome_available_at
                FROM batch_revisions WHERE match_id=ANY(%s) AND outcome_available_at<=%s
                ORDER BY match_id,revision DESC
            """,
                (mids, as_of),
            ).fetchall()
            batch_by_match = {r["match_id"]: r for r in latest_batch}
            for outcome in outcomes:
                outcome["batch_revision"] = batch_by_match.get(outcome["source_match_id"])
                outcome["retracted"] = bool((outcome["batch_revision"] or {}).get("is_deleted"))
        # Latest evidence must not be hidden by choosing only a convenient winner.
        evidence = c.execute(
            """
            SELECT DISTINCT ON (e.source_match_id) e.*,
                min(r.observed_at) OVER (PARTITION BY e.source_match_id) AS first_observed_at
            FROM outcome_evidence_revisions e JOIN outcome_raw_receipts r USING(receipt_id)
            WHERE e.source_match_id=ANY(%s) AND e.available_at<=%s
            ORDER BY e.source_match_id,e.available_at DESC,e.evidence_id DESC
        """,
            (mids, as_of),
        ).fetchall()
        erids = [r["receipt_id"] for r in evidence]
        evidence_receipts = c.execute(
            "SELECT * FROM outcome_raw_receipts WHERE receipt_id=ANY(%s::uuid[]) ORDER BY receipt_id",
            (erids,),
        ).fetchall()
        for r in evidence:
            r["evidence_id"], r["receipt_id"] = str(r["evidence_id"]), str(r["receipt_id"])
        for r in evidence_receipts:
            r["receipt_id"] = str(r["receipt_id"])
            raw = bytes(r.pop("raw_body"))
            size += len(raw)
            if size > MAX_RAW_BYTES:
                raise RuntimeError("LIVE_MART_RAW_LIMIT")
            r["raw_body_base64"] = base64.b64encode(raw).decode("ascii")
        meta_ids = sorted(
            {
                r["payload"]["meta_snapshot_id"]
                for r in records
                if r["payload"].get("meta_snapshot_id")
            }
        )
        metas = c.execute(
            "SELECT payload FROM meta_snapshots WHERE snapshot_id=ANY(%s) ORDER BY snapshot_id",
            (meta_ids,),
        ).fetchall()
    observations = []
    for r in records:
        observations.append(
            {
                "payload": r["payload"],
                "payload_hash": r["payload_hash"],
                "admitted_at": r["admitted_at"],
                "session": r["session"],
                "receipt_id": r["payload"].get("raw_receipt_id"),
                "trace": {
                    "outbox_created_at": r["outbox_created_at"],
                    "decision": r["decision"],
                    "inbox": r["inbox"],
                },
            }
        )
    return wire(
        {
            "as_of": as_of,
            "mvcc_snapshot": view["mvcc"],
            "observations": observations,
            "receipts": receipts,
            "outcomes": outcomes,
            "evidence": evidence,
            "evidence_receipts": evidence_receipts,
            "meta_snapshots": [m["payload"] for m in metas],
            "reserved_window": window,
        }
    )


def builder_inputs(snapshot):
    """Revalidate stored evidence against exact raw bytes before trusting duration."""
    from .outcome_evidence import normalize_outcome

    receipts = {r["id"]: r for r in snapshot["receipts"]}
    eraw = {r["receipt_id"]: r for r in snapshot["evidence_receipts"]}
    verified = []
    for evidence in snapshot["evidence"]:
        receipt = eraw[evidence["receipt_id"]]
        raw = base64.b64decode(receipt["raw_body_base64"], validate=True)
        if hashlib.sha256(raw).hexdigest() != receipt["raw_sha256"]:
            raise ValueError("outcome raw checksum mismatch")
        raw_result = json.loads(raw)
        normalized = normalize_outcome(receipt["source_match_id"], raw_result)
        if normalized is None or canonical_hash(raw_result) != evidence["source_hash"]:
            raise ValueError("outcome normalized source hash mismatch")
        if not (
            parse_time(receipt["observed_at"])
            <= parse_time(receipt["captured_at"])
            <= parse_time(evidence["available_at"])
            <= parse_time(snapshot["as_of"])
        ):
            raise ValueError("outcome evidence timestamp order invalid")
        for key in (
            "source_match_id",
            "radiant_win",
            "duration",
            "start_time",
            "game_mode",
            "lobby_type",
            "roster",
        ):
            if normalized[key] != evidence[key]:
                raise ValueError("outcome evidence/raw mismatch: " + key)
        verified.append(
            {**evidence, "raw_sha256": receipt["raw_sha256"], "observed_at": receipt["observed_at"]}
        )
    return {
        **snapshot,
        "evidence": verified,
        "observations": [
            {**o, "receipt": receipts.get(o["receipt_id"])} for o in snapshot["observations"]
        ],
    }


def checked_json(path):
    if path.is_symlink():
        raise ValueError("immutable artifact must not be a symlink")
    value = json.loads(path.read_text())
    if value.get("checksum") != canonical_hash({k: v for k, v in value.items() if k != "checksum"}):
        raise ValueError("artifact checksum mismatch: " + path.name)
    return value


def signed_json(path, value):
    atomic_json(path, {**value, "checksum": canonical_hash(value)})


class LiveMartJob:
    def __init__(
        self, run_id, storage, root, protocol_path="artifacts/stage3_prospective_holdout.json"
    ):
        if not isinstance(run_id, str) or not run_id.strip() or len(run_id) > 1024:
            raise ValueError("bounded nonempty run ID required")
        self.run_id, self.storage = run_id, storage
        self.root, self.protocol_path = Path(root), Path(protocol_path)
        self.folder = self.root / "jobs" / canonical_hash(run_id)

    def _read(self):
        manifest = checked_json(self.folder / "input.json")
        if manifest["run_id"] != self.run_id or manifest["code_identity"] != code_identity():
            raise ValueError("pinned code/run identity changed; use a new run ID")
        path = self.folder / "snapshot.json"
        if (
            path.is_symlink()
            or hashlib.sha256(path.read_bytes()).hexdigest() != manifest["snapshot_sha256"]
        ):
            raise ValueError("pinned snapshot checksum mismatch")
        return manifest, json.loads(path.read_text())

    def prepare(self):
        with mart_lock(self.storage):
            if (self.folder / "input.json").exists():
                return self._read()[0]
            snapshot = snapshot_inputs(self.storage, reserved_window(self.protocol_path))
            atomic_json(self.folder / "snapshot.json", snapshot)
            signed_json(
                self.folder / "input.json",
                {
                    "schema_version": 1,
                    "run_id": self.run_id,
                    "as_of": snapshot["as_of"],
                    "code_identity": code_identity(),
                    "snapshot_sha256": hashlib.sha256(
                        (self.folder / "snapshot.json").read_bytes()
                    ).hexdigest(),
                    "reserved_window": snapshot["reserved_window"],
                },
            )
            return self._read()[0]

    def execute(self):
        from .live_mart import build_live_mart

        with mart_lock(self.storage):
            manifest, snapshot = self._read()
            result = build_live_mart(builder_inputs(snapshot))
            identity = {
                "input_checksum": manifest["checksum"],
                "result_sha256": canonical_hash(result),
            }
            dataset_id = canonical_hash(identity)
            output = self.root / "datasets" / dataset_id
            files = {
                "rows.json": result["rows"],
                "report.json": result["report"],
                "contract.json": result["contract"],
                "meta_snapshots.json": snapshot["meta_snapshots"],
            }
            ready = output / "READY.json"
            if ready.exists():
                completion = checked_json(ready)
                if completion["identity"] != identity:
                    raise ValueError("dataset identity conflict")
                self._verify_files(output, completion)
            else:
                for name, value in files.items():
                    atomic_json(output / name, value)
                completion = {
                    "schema_version": 1,
                    "dataset_id": dataset_id,
                    "as_of": snapshot["as_of"],
                    "format": "json",
                    "identity": identity,
                    "source_snapshot_sha256": manifest["snapshot_sha256"],
                    "code_identity": manifest["code_identity"],
                    "rows": len(result["rows"]),
                    "report": result["report"],
                    "files": {
                        name: hashlib.sha256((output / name).read_bytes()).hexdigest()
                        for name in files
                    },
                }
                signed_json(ready, completion)  # Commit marker written last.
                completion = checked_json(ready)
                self._verify_files(output, completion)
            signed_json(
                self.folder / "completed.json",
                {"dataset_id": dataset_id, "ready_checksum": completion["checksum"]},
            )
            pointer = self.root / "latest.json"
            # Retrying an older Airflow run must not roll the current pointer back.
            if not pointer.exists() or parse_time(checked_json(pointer)["as_of"]) <= parse_time(
                snapshot["as_of"]
            ):
                signed_json(
                    pointer,
                    {
                        "dataset_id": dataset_id,
                        "as_of": snapshot["as_of"],
                        "ready_path": str(ready),
                        "ready_checksum": completion["checksum"],
                    },
                )
            return completion

    @staticmethod
    def _verify_files(output, completion):
        expected = {"rows.json", "report.json", "contract.json", "meta_snapshots.json"}
        if set(completion["files"]) != expected:
            raise ValueError("invalid dataset file set")
        for name, digest in completion["files"].items():
            path = output / name
            if path.is_symlink() or hashlib.sha256(path.read_bytes()).hexdigest() != digest:
                raise ValueError("published artifact checksum mismatch")


def main():
    # Pipeline uid 10001 and Airflow uid 50000 share gid 0 on the training volume.
    # Future runs must be writable by either owner without a privileged chown job.
    os.umask(0o002)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "publish", "run"))
    parser.add_argument("--run-id", default=os.getenv("DOTAPULSE_LIVE_MART_RUN_ID"))
    parser.add_argument(
        "--root", default=os.getenv("DOTAPULSE_LIVE_MART_DIR", "/data/training/live_mart")
    )
    args = parser.parse_args()
    job = LiveMartJob(args.run_id, Storage(Settings.from_env().database_url), args.root)
    if args.action in ("prepare", "run"):
        result = job.prepare()
    if args.action in ("publish", "run"):
        result = job.execute()
    print(
        json.dumps({k: result[k] for k in ("dataset_id", "rows", "as_of", "report") if k in result})
    )


if __name__ == "__main__":
    main()
