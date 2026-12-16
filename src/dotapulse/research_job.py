"""Run-scoped, immutable research jobs; no research result can activate a model."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path

from .audit import atomic_json
from .config import Settings
from .contracts import canonical_hash, utcnow
from .features import CONTRACT, META_RECIPE
from .model import MODEL_KIND, ModelBundle, bundle_v2_from_research
from .release import current_champion, register_candidate
from .research import log_research_mlflow, run, validate_protocol
from .storage import Storage
from .training import normalize_rows, training_environment_fingerprint, training_lock

FILES = (
    "protocol.json",
    "research_report.json",
    "candidate_v2.json",
    "serving_model.json",
    "publication_report.json",
)


def validate_comparators(manifest):
    champion, previous = manifest["champion"], manifest["previous"]
    for bundle in (champion, previous):
        ModelBundle.from_dict(bundle)
    calendar_hash = manifest["calendar"]["calendar_hash"]
    if (
        champion.get("model_kind") != MODEL_KIND
        or previous.get("model_kind") != CONTRACT
        or previous.get("calendar_hash") != calendar_hash
        or previous.get("meta_recipe") != META_RECIPE
        or manifest["dataset"].get("patch_calendar_hash") != calendar_hash
    ):
        raise ValueError("research comparator kind/calendar/meta policy mismatch")


def previous_draft(storage):
    with storage.connect() as connection:
        row = connection.execute(
            "SELECT m.bundle FROM models m JOIN model_publications p USING(release_id) "
            "WHERE m.bundle->>'feature_contract'='draft_meta_clock_v1' "
            "ORDER BY p.registered_at DESC, m.release_id LIMIT 1"
        ).fetchone()
    if not row:
        raise ValueError("a registered V1 comparator is required for this research protocol")
    return row["bundle"]


def identity(rows, protocol, calendar, champion, previous, tracking_uri):
    source = Path(__file__).parent
    return {
        "dataset_hash": canonical_hash(rows),
        "protocol_hash": canonical_hash(protocol),
        "calendar_hash": canonical_hash(calendar),
        "champion_hash": canonical_hash(champion),
        "previous_hash": canonical_hash(previous),
        "environment": training_environment_fingerprint(),
        "source_hashes": {
            name: hashlib.sha256((source / name).read_bytes()).hexdigest()
            for name in (
                "research.py",
                "research_job.py",
                "features_v2.py",
                "features.py",
                "training.py",
                "model.py",
                "contracts.py",
            )
        },
        "tracking_uri_hash": canonical_hash(tracking_uri),
    }


def register_mlflow(output, tracking, bundle, tracking_uri):
    """Idempotent registry entry by frozen run and release, without alias movement."""
    import mlflow
    from mlflow.exceptions import MlflowException

    mlflow.set_tracking_uri(tracking_uri)
    client = mlflow.tracking.MlflowClient()
    report = json.loads((output / "research_report.json").read_text())
    run_id = tracking["candidate_run_ids"][report["exported_linear_candidate"]]
    client.log_artifact(run_id, str(output / "serving_model.json"), "bundle")
    registry = "DotaPulseDraftResidual"
    try:
        client.create_registered_model(registry)
    except MlflowException as error:
        if error.error_code != "RESOURCE_ALREADY_EXISTS":
            raise
    versions = client.search_model_versions(f"name='{registry}'")
    matching = [
        v
        for v in versions
        if v.run_id == run_id and v.tags.get("release_id") == bundle["release_id"]
    ]
    version = (
        matching[0]
        if matching
        else client.create_model_version(
            registry,
            f"runs:/{run_id}/bundle",
            run_id,
            tags={
                "release_id": bundle["release_id"],
                "promotion": "blocked",
                "holdout": "prospective_pending",
                "format": "safe_json",
            },
        )
    )
    return {
        "status": "registered_candidate",
        "registry_name": registry,
        "version": str(version.version),
        "runs": {"candidate": run_id},
        "research_parent_run_id": tracking["parent_run_id"],
        "promoted": False,
    }


class ResearchJob:
    def __init__(
        self,
        run_id,
        database_url,
        batch_dir="/data/batch",
        training_dir="/data/training",
        protocol_path=None,
        calendar_path=None,
        tracking_uri=None,
    ):
        if not isinstance(run_id, str) or not run_id.strip() or len(run_id) > 1024:
            raise ValueError("a bounded nonempty research run ID is required")
        if not tracking_uri:
            raise ValueError("research jobs require MLflow tracking")
        self.run_id = run_id
        self.storage = Storage(database_url)
        self.batch_dir = Path(batch_dir)
        self.folder = Path(training_dir) / "research_jobs" / canonical_hash(run_id)
        self.output = self.folder / "output"
        self.protocol_path = Path(protocol_path) if protocol_path else None
        self.calendar_path = Path(calendar_path) if calendar_path else None
        self.tracking_uri = tracking_uri

    def _dataset(self, dataset):
        path = Path(dataset["matches_path"])
        if path.is_symlink() or not path.resolve().is_relative_to(
            (self.batch_dir / "datasets").resolve()
        ):
            raise ValueError("research requires an immutable exported dataset path")
        content = path.read_bytes()
        if hashlib.sha256(content).hexdigest() != dataset["content_sha256"]:
            raise ValueError("pinned dataset checksum mismatch")
        rows = normalize_rows(json.loads(content))
        if len(rows) != dataset["rows"]:
            raise ValueError("pinned dataset row count mismatch")
        return rows

    def _input(self):
        path = self.folder / "input.json"
        if path.is_symlink():
            raise ValueError("input must be a regular file")
        manifest = json.loads(path.read_text())
        if (
            manifest.get("checksum")
            != canonical_hash({k: v for k, v in manifest.items() if k != "checksum"})
            or manifest.get("run_id") != self.run_id
        ):
            raise ValueError("research input identity/checksum mismatch")
        rows = self._dataset(manifest["dataset"])
        validate_protocol(manifest["protocol"])
        validate_comparators(manifest)
        current = identity(
            rows,
            manifest["protocol"],
            manifest["calendar"],
            manifest["champion"],
            manifest["previous"],
            self.tracking_uri,
        )
        if current != manifest["job_identity"] or canonical_hash(current) != manifest["job_key"]:
            raise ValueError("research code/environment identity changed; use a new run ID")
        return manifest, rows

    def prepare(self):
        with training_lock(self.storage.database_url):
            if (self.folder / "input.json").exists():
                return self._input()[0]
            dataset = json.loads((self.batch_dir / "dataset_latest.json").read_text())
            rows = self._dataset(dataset)
            protocol = json.loads(self.protocol_path.read_text())
            validate_protocol(protocol)
            calendar = json.loads(self.calendar_path.read_text())
            champion, previous = current_champion(self.storage), previous_draft(self.storage)
            for bundle in (champion, previous):
                ModelBundle.from_dict(bundle)
            key = identity(rows, protocol, calendar, champion, previous, self.tracking_uri)
            manifest = {
                "schema_version": 1,
                "run_id": self.run_id,
                "prepared_at": utcnow().isoformat(),
                "dataset": dataset,
                "protocol": protocol,
                "calendar": calendar,
                "champion": champion,
                "previous": previous,
                "job_identity": key,
                "job_key": canonical_hash(key),
            }
            validate_comparators(manifest)
            manifest["checksum"] = canonical_hash(manifest)
            atomic_json(self.folder / "input.json", manifest)
            return manifest

    def _completed(self, manifest):
        ready_path = self.output / "READY.json"
        ready = json.loads(ready_path.read_text())
        if (
            ready_path.is_symlink()
            or ready.get("checksum")
            != canonical_hash({k: v for k, v in ready.items() if k != "checksum"})
            or ready.get("job_key") != manifest["job_key"]
            or ready.get("input_checksum") != manifest["checksum"]
            or set(ready.get("files", {})) != set(FILES)
        ):
            raise ValueError("research READY identity/checksum mismatch")
        for name, digest in ready["files"].items():
            path = self.output / name
            if path.is_symlink() or hashlib.sha256(path.read_bytes()).hexdigest() != digest:
                raise ValueError("research artifact checksum mismatch")
        report = json.loads((self.output / "publication_report.json").read_text())
        evidence = json.loads((self.output / "research_report.json").read_text())
        bundle = json.loads((self.output / "serving_model.json").read_text())
        research = json.loads((self.output / "candidate_v2.json").read_text())
        ModelBundle.from_dict(bundle)
        expected = bundle_v2_from_research(research, evidence, manifest["calendar"])
        if (
            bundle != expected
            or report.get("job_key") != manifest["job_key"]
            or report.get("job_identity") != manifest["job_identity"]
            or report.get("release_id") != bundle["release_id"]
            or report.get("split", {}).get("dataset_hash")
            != manifest["job_identity"]["dataset_hash"]
            or evidence.get("protocol_hash") != manifest["job_identity"]["protocol_hash"]
            or evidence.get("dataset_hash") != manifest["job_identity"]["dataset_hash"]
            or report.get("research_report_hash") != canonical_hash(evidence)
            or json.loads((self.output / "protocol.json").read_text()) != manifest["protocol"]
            or report.get("tracking", {}).get("status") != "registered_candidate"
            or not report["tracking"].get("version")
            or not report["tracking"].get("runs", {}).get("candidate")
            or report.get("serving_gate") != bundle["serving_gate"]
            or bundle["serving_gate"].get("promotion_eligible")
        ):
            raise ValueError("research output does not match pinned inputs or blocked gate")
        return report

    def execute(self):
        with training_lock(self.storage.database_url):
            manifest, rows = self._input()
            if (self.output / "READY.json").exists():
                return self._completed(manifest)
            # A completed fit can survive a tracking outage without refitting.
            marker_path = self.output / "FIT.json"
            if marker_path.exists():
                marker = json.loads(marker_path.read_text())
                payload_path = self.output / "candidate_v2.json"
                if (
                    marker.get("input_checksum") != manifest["checksum"]
                    or marker.get("candidate_sha256")
                    != hashlib.sha256(payload_path.read_bytes()).hexdigest()
                ):
                    raise ValueError("research partial fit does not match pinned inputs")
                evidence = json.loads((self.output / "research_report.json").read_text())
                if marker.get("evidence_hash") != canonical_hash(
                    {k: v for k, v in evidence.items() if k != "tracking"}
                ):
                    raise ValueError("research partial evidence checksum mismatch")
            else:
                evidence = run(
                    rows,
                    manifest["protocol"],
                    self.output,
                    manifest["previous"],
                    manifest["champion"],
                )
                evidence["job_key"] = manifest["job_key"]
                evidence["job_identity"] = manifest["job_identity"]
                atomic_json(self.output / "research_report.json", evidence)
                atomic_json(
                    marker_path,
                    {
                        "input_checksum": manifest["checksum"],
                        "candidate_sha256": hashlib.sha256(
                            (self.output / "candidate_v2.json").read_bytes()
                        ).hexdigest(),
                        "evidence_hash": canonical_hash(evidence),
                    },
                )
            payload = json.loads((self.output / "candidate_v2.json").read_text())
            bundle_v2_from_research(payload, evidence, manifest["calendar"])
            tracked = log_research_mlflow(self.output, self.tracking_uri)
            evidence = json.loads((self.output / "research_report.json").read_text())
            bundle = bundle_v2_from_research(payload, evidence, manifest["calendar"])
            atomic_json(self.output / "serving_model.json", bundle)
            registry = register_mlflow(self.output, tracked, bundle, self.tracking_uri)
            report = {
                "status": "DEVELOPMENT_ONLY_NOT_PROMOTED",
                "release_id": bundle["release_id"],
                "job_key": manifest["job_key"],
                "job_identity": manifest["job_identity"],
                "split": {"dataset_hash": bundle["dataset_hash"]},
                "tracking": registry,
                "serving_gate": bundle["serving_gate"],
                "quality_claim_permitted": False,
                "holdout_scored": False,
                "development_winner": evidence["development_winner"],
                "exported_linear_candidate": evidence["exported_linear_candidate"],
                "research_report_hash": canonical_hash(
                    json.loads((self.output / "research_report.json").read_text())
                ),
            }
            atomic_json(self.output / "publication_report.json", report)
            ready = {
                "job_key": manifest["job_key"],
                "input_checksum": manifest["checksum"],
                "files": {
                    name: hashlib.sha256((self.output / name).read_bytes()).hexdigest()
                    for name in FILES
                },
            }
            ready["checksum"] = canonical_hash(ready)
            atomic_json(self.output / "READY.json", ready)
            return self._completed(manifest)

    def register(self):
        with training_lock(self.storage.database_url):
            manifest, _ = self._input()
            report = self._completed(manifest)
            bundle = json.loads((self.output / "serving_model.json").read_text())
            result = register_candidate(self.storage, bundle, report)
            pointer = {
                "run_id": self.run_id,
                "job_key": manifest["job_key"],
                "output_path": str(self.output),
                "result": result,
            }
            atomic_json(self.folder / "registration.json", pointer)
            atomic_json(self.folder.parent.parent / "latest_research.json", pointer)
            return pointer


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["prepare", "train", "register"])
    args = parser.parse_args()
    job = ResearchJob(
        os.getenv("DOTAPULSE_RESEARCH_RUN_ID", ""),
        Settings.from_env().database_url,
        batch_dir=os.getenv("DOTAPULSE_BATCH_ARTIFACT_DIR", "/data/batch"),
        training_dir=os.getenv("DOTAPULSE_TRAINING_ARTIFACT_DIR", "/data/training"),
        protocol_path=os.getenv(
            "DOTAPULSE_RESEARCH_PROTOCOL", "/app/artifacts/stage3_research_protocol.json"
        ),
        calendar_path=os.getenv("DOTAPULSE_PATCH_CALENDAR", "/app/artifacts/patch_calendar.json"),
        tracking_uri=os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"),
    )
    value = getattr(job, "execute" if args.command == "train" else args.command)()
    print(
        json.dumps(
            {
                "command": args.command,
                "job_key": value.get("job_key"),
                "status": value.get("status", "ok"),
                "directory": str(job.folder),
            }
        )
    )


if __name__ == "__main__":
    main()
