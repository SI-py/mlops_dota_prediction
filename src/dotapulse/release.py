"""Explicit, idempotent publication and guarded compare-and-swap activation."""

import argparse
import json
from pathlib import Path

from psycopg.types.json import Jsonb

from .audit import atomic_json
from .config import Settings
from .contracts import canonical_hash, parse_time, utcnow
from .features import validate_meta_snapshot
from .model import ModelBundle
from .storage import Storage, wire


def publish_meta(storage, snapshot):
    validate_meta_snapshot(snapshot)
    if snapshot["availability_mode"] != "actual":
        raise ValueError("reconstructed meta is never live-serving metadata")
    semantic = {
        k: v
        for k, v in snapshot.items()
        if k not in ("snapshot_id", "checksum", "published_at", "artifact_created_at")
    }
    key = canonical_hash(semantic)
    with storage.connect() as c:
        c.execute("SELECT pg_advisory_xact_lock(81022)")
        # Admission captures its binding time under the same lock. A snapshot
        # cannot become visible halfway through that admission transaction.
        c.execute("SELECT pg_advisory_xact_lock(81001)")
        existing = c.execute(
            "SELECT payload FROM meta_snapshots WHERE publication_key=%s", (key,)
        ).fetchone()
        if existing:
            return existing["payload"]
        body = {k: v for k, v in snapshot.items() if k not in ("snapshot_id", "checksum")}
        body["published_at"] = utcnow().isoformat()
        body["snapshot_id"] = canonical_hash(body)
        body["checksum"] = canonical_hash(body)
        validate_meta_snapshot(body)
        c.execute(
            "INSERT INTO meta_snapshots VALUES(%s,%s,%s,%s,%s,%s)",
            (
                body["snapshot_id"],
                body["patch_id"],
                parse_time(body["cutoff"]),
                parse_time(body["published_at"]),
                Jsonb(body),
                key,
            ),
        )
    return body


def current_champion(storage):
    with storage.connect() as c:
        row = c.execute(
            "SELECT m.bundle FROM model_default d JOIN models m USING(release_id) WHERE d.id=1"
        ).fetchone()
        if not row:
            raise ValueError("no active model")
        return row["bundle"]


def register_candidate(storage, bundle, report):
    model = ModelBundle.from_dict(bundle)
    if report.get("release_id") != model.release_id:
        raise ValueError("candidate/report identity mismatch")
    if bundle.get("dataset_hash") != report.get("split", {}).get("dataset_hash"):
        raise ValueError("dataset mismatch")
    with storage.connect() as c:
        c.execute(
            "INSERT INTO models(release_id,bundle) VALUES(%s,%s) ON CONFLICT DO NOTHING",
            (model.release_id, Jsonb(bundle)),
        )
        old = c.execute(
            "SELECT bundle FROM models WHERE release_id=%s", (model.release_id,)
        ).fetchone()["bundle"]
        if old != bundle:
            raise ValueError("immutable model conflict")
        run = report.get("tracking", {}).get("runs", {}).get("candidate")
        c.execute(
            "INSERT INTO model_publications(release_id,report,mlflow_run_id) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",
            (model.release_id, Jsonb(report), run),
        )
        published = c.execute(
            "SELECT report FROM model_publications WHERE release_id=%s", (model.release_id,)
        ).fetchone()["report"]
        if published != report:
            raise ValueError("immutable publication report conflict")
    return {
        "release_id": model.release_id,
        "registered": True,
        "promoted": False,
        "gate": bundle["serving_gate"],
    }


def activate(storage, candidate_id, expected_champion):
    with storage.connect() as c:
        # Model availability, like meta publication, precedes the binding cutoff.
        c.execute("SELECT pg_advisory_xact_lock(81001)")
        pointer = c.execute("SELECT * FROM model_default WHERE id=1 FOR UPDATE").fetchone()
        if pointer["release_id"] != expected_champion:
            raise ValueError("champion compare-and-swap conflict")
        row = c.execute(
            "SELECT m.bundle,p.report FROM models m JOIN model_publications p USING(release_id) WHERE m.release_id=%s",
            (candidate_id,),
        ).fetchone()
        if not row:
            raise ValueError("unknown registered candidate")
        candidate, report = row["bundle"], row["report"]
        ModelBundle.from_dict(candidate)
        if not report.get("serving_gate", {}).get("promotion_eligible") or not candidate[
            "serving_gate"
        ].get("promotion_eligible"):
            raise ValueError("candidate did not pass promotion gates")
        if report["common_validation_comparison"]["champion_release_id"] != expected_champion:
            raise ValueError("candidate was evaluated against a different champion")
        approved = {k: v for k, v in candidate.items() if k not in ("checksum", "release_id")}
        approved["trained_candidate_release_id"] = candidate_id
        approved["serving_gate"] = {
            **approved["serving_gate"],
            "status": "PASSED",
            "reason": "validated_release",
        }
        approved["release_id"] = "draft-meta-" + canonical_hash(approved)
        approved["checksum"] = canonical_hash(approved)
        ModelBundle.from_dict(approved)
        c.execute(
            "INSERT INTO models(release_id,bundle) VALUES(%s,%s) ON CONFLICT DO NOTHING",
            (approved["release_id"], Jsonb(approved)),
        )
        old = c.execute(
            "SELECT bundle FROM models WHERE release_id=%s", (approved["release_id"],)
        ).fetchone()["bundle"]
        if old != approved:
            raise ValueError("immutable release conflict")
        c.execute(
            "UPDATE model_default SET release_id=%s,revision=revision+1,activated_at=clock_timestamp() WHERE id=1",
            (approved["release_id"],),
        )
    return {
        "release_id": approved["release_id"],
        "previous": expected_champion,
        "existing_sessions": "remain_pinned",
    }


def main():
    p = argparse.ArgumentParser()
    p.add_argument(
        "command",
        choices=[
            "publish-meta",
            "publish-candidate",
            "export-champion",
            "activate",
            "status",
            "preview-experimental",
            "activate-experimental",
            "rollback-experimental",
        ],
    )
    p.add_argument("--path", type=Path)
    p.add_argument("--directory", type=Path)
    p.add_argument("--candidate")
    p.add_argument("--expected-champion")
    p.add_argument("--pin", type=Path, default=Path("artifacts/stage3_prospective_candidate.json"))
    p.add_argument(
        "--holdout", type=Path, default=Path("artifacts/stage3_prospective_holdout.json")
    )
    a = p.parse_args()
    s = Storage(Settings.from_env().database_url)
    if a.command in ("preview-experimental", "activate-experimental"):
        from .experimental_release import activate as activate_pilot
        from .experimental_release import prepare

        if not a.directory:
            p.error("--directory must point at the archived research job")
        prepared = prepare(
            a.directory, json.loads(a.pin.read_text()), json.loads(a.holdout.read_text())
        )
        if a.command == "preview-experimental":
            result = {
                "release_id": prepared[0]["release_id"],
                "review": prepared[1],
                "activation_performed": False,
            }
            if a.path:
                atomic_json(a.path, result)
        else:
            if not a.expected_champion:
                p.error("--expected-champion is required for activation")
            result = activate_pilot(s, prepared, a.expected_champion)
    elif a.command == "rollback-experimental":
        from .experimental_release import rollback

        if not a.expected_champion:
            p.error("--expected-champion is required for rollback")
        result = rollback(s, a.expected_champion)
    elif a.command == "publish-meta":
        result = {
            "meta_snapshot_id": publish_meta(s, json.loads(a.path.read_text()))["snapshot_id"]
        }
    elif a.command == "export-champion":
        bundle = current_champion(s)
        atomic_json(a.path, bundle)
        result = {"release_id": bundle["release_id"]}
    elif a.command == "publish-candidate":
        from .training import training_lock, validate_completed_run

        # A writer must not replace the artifact set between validation and read.
        with training_lock(s.database_url):
            report = validate_completed_run(a.directory, require_tracking=True)
            result = register_candidate(
                s, json.loads((a.directory / "candidate_model.json").read_text()), report
            )
    elif a.command == "activate":
        result = activate(s, a.candidate, a.expected_champion)
    else:
        with s.connect() as c:
            result = wire(
                {
                    "active": c.execute("SELECT * FROM model_default").fetchall(),
                    "candidates": c.execute(
                        "SELECT release_id,mlflow_run_id,registered_at FROM model_publications ORDER BY registered_at DESC LIMIT 10"
                    ).fetchall(),
                    "meta": c.execute(
                        "SELECT snapshot_id,patch_id,cutoff,published_at FROM meta_snapshots ORDER BY published_at DESC LIMIT 1"
                    ).fetchall(),
                }
            )
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
