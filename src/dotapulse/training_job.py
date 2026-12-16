"""Pin one Airflow run to immutable inputs and its own training output directory."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path

from .audit import atomic_bytes, atomic_json
from .config import Settings
from .contracts import canonical_hash, utcnow
from .model import ModelBundle
from .release import current_champion, register_candidate
from .storage import Storage
from .training import (
    ARTIFACT_FILES,
    normalize_rows,
    train,
    training_job_identity,
    training_lock,
    validate_completed_run,
)


class TrainingJob:
    def __init__(
        self,
        run_id,
        database_url,
        batch_dir="/data/batch",
        training_dir="/data/training",
        calendar_path=None,
        tracking_uri=None,
    ):
        if not isinstance(run_id, str) or not run_id.strip() or len(run_id) > 1024:
            raise ValueError("a nonempty bounded DOTAPULSE_TRAINING_RUN_ID is required")
        self.run_id = run_id
        self.storage = Storage(database_url)
        self.batch_dir = Path(batch_dir)
        self.training_dir = Path(training_dir)
        self.folder = self.training_dir / "jobs" / canonical_hash(run_id)
        self.output = self.folder / "output"
        self.calendar_path = Path(calendar_path) if calendar_path else None
        self.tracking_uri = tracking_uri

    def _read_input(self):
        path = self.folder / "input.json"
        if path.is_symlink():
            raise ValueError("job input must be a regular immutable file")
        manifest = json.loads(path.read_text())
        body = {k: v for k, v in manifest.items() if k != "checksum"}
        if (
            manifest.get("checksum") != canonical_hash(body)
            or manifest.get("run_id") != self.run_id
        ):
            raise ValueError("training input manifest identity/checksum mismatch")
        dataset = manifest["dataset"]
        path = Path(dataset["matches_path"])
        content = path.read_bytes()
        if path.is_symlink() or hashlib.sha256(content).hexdigest() != dataset["content_sha256"]:
            raise ValueError("pinned dataset checksum mismatch")
        rows = normalize_rows(json.loads(content))
        if len(rows) != dataset["rows"]:
            raise ValueError("pinned dataset row count mismatch")
        ModelBundle.from_dict(manifest["champion"])
        identity = training_job_identity(
            rows, manifest["calendar"], manifest["champion"], self.tracking_uri
        )
        if identity != manifest["job_identity"] or canonical_hash(identity) != manifest["job_key"]:
            raise ValueError(
                "pinned training code/environment/config identity changed; use a new run ID"
            )
        return manifest, rows

    def prepare(self):
        with training_lock(self.storage.database_url):
            if (self.folder / "input.json").exists():
                manifest, _ = self._read_input()
                return manifest
            dataset = json.loads((self.batch_dir / "dataset_latest.json").read_text())
            path = Path(dataset["matches_path"]).resolve()
            if not path.is_relative_to((self.batch_dir / "datasets").resolve()):
                raise ValueError("training requires an immutable exported dataset path")
            content = path.read_bytes()
            if hashlib.sha256(content).hexdigest() != dataset["content_sha256"]:
                raise ValueError("exported dataset checksum mismatch")
            rows = normalize_rows(json.loads(content))
            if len(rows) != dataset["rows"]:
                raise ValueError("exported dataset row count mismatch")
            champion = current_champion(self.storage)
            ModelBundle.from_dict(champion)
            calendar = json.loads(self.calendar_path.read_text()) if self.calendar_path else None
            identity = training_job_identity(rows, calendar, champion, self.tracking_uri)
            manifest = {
                "schema_version": 1,
                "run_id": self.run_id,
                "prepared_at": utcnow().isoformat(),
                "dataset": dataset,
                "champion": champion,
                "calendar": calendar,
                "job_identity": identity,
                "job_key": canonical_hash(identity),
            }
            manifest["checksum"] = canonical_hash(manifest)
            atomic_json(self.folder / "input.json", manifest)
            return manifest

    def _verify_report(self, manifest):
        report = validate_completed_run(self.output, require_tracking=True)
        if (
            report["job_key"] != manifest["job_key"]
            or report["job_identity"] != manifest["job_identity"]
        ):
            raise ValueError("completed output does not match this run's pinned training identity")
        return report

    def execute(self):
        with training_lock(self.storage.database_url):
            manifest, rows = self._read_input()
            if (self.folder / "completed.json").exists():
                completion = self._read_completion(manifest)
                if completion["status"] == "CANDIDATE_TRAINED_NOT_PROMOTED":
                    return self._verify_report(manifest)
                return json.loads((self.output / "training_report.json").read_text())
            if len(rows) < 4:
                report = {
                    "status": "NOT_TRAINABLE",
                    "reason": "insufficient_unique_matches",
                    "rows": len(rows),
                    "metrics": None,
                    "job_key": manifest["job_key"],
                }
                atomic_json(self.output / "training_report.json", report)
            else:
                report = self._reuse_cached_run(manifest)
                if report is None:
                    report = train(
                        rows,
                        self.output,
                        self.tracking_uri,
                        manifest["calendar"],
                        manifest["champion"],
                    )
                if report["status"] == "CANDIDATE_TRAINED_NOT_PROMOTED":
                    # Reject any cross-run artifact substitution before recording completion.
                    self._verify_report(manifest)
                    self._index_completed_run(manifest, report)
            completion = {
                "run_id": self.run_id,
                "job_key": manifest["job_key"],
                "input_checksum": manifest["checksum"],
                "status": report["status"],
                "report_sha256": hashlib.sha256(
                    (self.output / "training_report.json").read_bytes()
                ).hexdigest(),
            }
            completion["checksum"] = canonical_hash(completion)
            atomic_json(self.folder / "completed.json", completion)
            return report

    def _reuse_cached_run(self, manifest):
        index = self.training_dir / "by_job_key" / (manifest["job_key"] + ".json")
        if not index.exists():
            return None
        if index.is_symlink():
            raise ValueError("training cache index must be a regular file")
        cached = json.loads(index.read_text())
        if cached.get("job_key") != manifest["job_key"]:
            raise ValueError("training cache identity mismatch")
        source = Path(cached["output_path"])
        if source.is_symlink() or not source.resolve().is_relative_to(
            (self.training_dir / "jobs").resolve()
        ):
            raise ValueError("training cache path must stay inside run-scoped job outputs")
        report = validate_completed_run(source, require_tracking=True)
        if (
            report["job_key"] != manifest["job_key"]
            or report["job_identity"] != manifest["job_identity"]
            or canonical_hash(report) != cached.get("report_hash")
        ):
            raise ValueError("training cache report does not match pinned inputs")
        if source.resolve() != self.output.resolve():
            # READY is copied last; no consumer can accept a partial artifact set.
            for name in (*ARTIFACT_FILES, "READY.json"):
                atomic_bytes(self.output / name, (source / name).read_bytes())
        return self._verify_report(manifest)

    def _index_completed_run(self, manifest, report):
        atomic_json(
            self.training_dir / "by_job_key" / (manifest["job_key"] + ".json"),
            {
                "job_key": manifest["job_key"],
                "output_path": str(self.output.resolve()),
                "report_hash": canonical_hash(report),
            },
        )

    def _read_completion(self, manifest):
        completion = json.loads((self.folder / "completed.json").read_text())
        if (
            completion.get("checksum")
            != canonical_hash({k: v for k, v in completion.items() if k != "checksum"})
            or completion.get("run_id") != self.run_id
            or completion.get("job_key") != manifest["job_key"]
            or completion.get("input_checksum") != manifest["checksum"]
            or completion.get("report_sha256")
            != hashlib.sha256((self.output / "training_report.json").read_bytes()).hexdigest()
        ):
            raise ValueError("job completion does not match pinned input/report")
        return completion

    def register(self):
        with training_lock(self.storage.database_url):
            manifest, _ = self._read_input()
            completion = self._read_completion(manifest)
            if completion["status"] == "NOT_TRAINABLE":
                result = {"status": "NOT_TRAINABLE", "registered": False, "promoted": False}
            else:
                report = self._verify_report(manifest)
                bundle = json.loads((self.output / "candidate_model.json").read_text())
                result = register_candidate(self.storage, bundle, report)
            pointer = {
                "run_id": self.run_id,
                "job_key": manifest["job_key"],
                "input_path": str((self.folder / "input.json").resolve()),
                "output_path": str(self.output.resolve()),
                "result": result,
            }
            atomic_json(self.folder / "registration.json", pointer)
            atomic_json(self.training_dir / "latest_completed.json", pointer)
            return pointer


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["prepare", "train", "register"])
    args = parser.parse_args()
    job = TrainingJob(
        os.getenv("DOTAPULSE_TRAINING_RUN_ID", ""),
        Settings.from_env().database_url,
        batch_dir=os.getenv("DOTAPULSE_BATCH_ARTIFACT_DIR", "/data/batch"),
        training_dir=os.getenv("DOTAPULSE_TRAINING_ARTIFACT_DIR", "/data/training"),
        calendar_path=os.getenv("DOTAPULSE_PATCH_CALENDAR"),
        tracking_uri=os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"),
    )
    result = getattr(job, "execute" if args.command == "train" else args.command)()
    print(
        json.dumps(
            {
                "command": args.command,
                "run_id": job.run_id,
                "job_directory": str(job.folder),
                "job_key": result.get("job_key"),
                "status": result.get("status", result.get("result", {}).get("status", "ok")),
            }
        )
    )


if __name__ == "__main__":
    main()
