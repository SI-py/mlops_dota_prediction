"""Research orchestration pins inputs and verifies publication without real training/PG."""

import hashlib
import json
from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path
from shutil import copytree

import pytest
from test_model_v2 import CALENDAR, research_fixture
from test_training import rows

from dotapulse import research_job
from dotapulse.audit import atomic_json
from dotapulse.contracts import canonical_hash
from dotapulse.features import CONTRACT, META_RECIPE, feature_order
from dotapulse.model import ModelBundle
from dotapulse.research_job import ResearchJob
from dotapulse.training import normalize_rows


def resign(bundle):
    body = {k: v for k, v in bundle.items() if k not in ("checksum", "release_id")}
    body["release_id"] = "draft-meta-" + canonical_hash(body)
    body["checksum"] = canonical_hash(body)
    return body


def previous_fixture():
    payload, _ = research_fixture()
    order = feature_order(payload["vocabulary"])
    bundle = {
        "schema_version": 2,
        "model_kind": CONTRACT,
        "feature_contract": CONTRACT,
        "feature_order": order,
        "meta_snapshot_id": None,
        "meta_recipe": deepcopy(META_RECIPE),
        "calendar_hash": CALENDAR["calendar_hash"],
        "domain": {"game_mode": 22, "lobby_type": 7, "known_hero_ids": payload["vocabulary"]},
        "supported_clock_s": [0, 2400],
        "aggregate": payload["aggregate"],
        "training_match_id_hashes": payload["training_match_id_hashes"],
        "known_outcome_match_id_hashes": payload["known_outcome_match_id_hashes"],
        "minimum_serving_support": 100,
        "serving_gate": {"status": "BLOCKED"},
        "coefficients": [0.0] * len(order),
        "intercept": 0.0,
        "scaler": {"mean": [0.0] * len(order), "scale": [1.0] * len(order)},
        "calibration": {"kind": "identity", "slope": 1.0, "intercept": 0.0},
    }
    bundle = resign(bundle)
    ModelBundle.from_dict(bundle)
    return bundle


@pytest.fixture
def research_setup(tmp_path, monkeypatch):
    batch, training = tmp_path / "batch", tmp_path / "training"
    protocol_path, calendar_path = tmp_path / "protocol.json", tmp_path / "calendar.json"
    protocol = json.loads(Path("artifacts/stage3_research_protocol.json").read_text())
    atomic_json(protocol_path, protocol)
    atomic_json(calendar_path, CALENDAR)
    current = {
        "champion": json.loads(Path("artifacts/bootstrap_model.json").read_text()),
        "previous": previous_fixture(),
    }
    state = {"held": False, "fit": [], "tracking": [], "registry": [], "publication": []}

    @contextmanager
    def lock(url):
        assert url == "postgresql://test"
        assert not state["held"], "research wrapper must not recursively acquire the lock"
        state["held"] = True
        try:
            yield
        finally:
            state["held"] = False

    def dataset(source):
        source = normalize_rows(source)
        path = batch / "datasets" / canonical_hash(source) / "matches.json"
        atomic_json(path, source)
        manifest = {
            "dataset_id": canonical_hash(source),
            "matches_path": str(path),
            "content_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "rows": len(source),
            "patch_calendar_hash": CALENDAR["calendar_hash"],
        }
        atomic_json(batch / "dataset_latest.json", manifest)
        return manifest

    def fit(source, protocol, output, previous, champion):
        assert state["held"]
        state["fit"].append(canonical_hash(source))
        payload, report = research_fixture()
        for value in (payload, report):
            value.update(
                dataset_hash=canonical_hash(source), protocol_hash=canonical_hash(protocol)
            )
        payload.pop("checksum")
        payload["checksum"] = canonical_hash(payload)
        report["development_winner"] = report["exported_linear_candidate"]
        atomic_json(output / "candidate_v2.json", payload)
        atomic_json(output / "research_report.json", report)
        atomic_json(output / "protocol.json", protocol)
        return report

    def log(output, uri):
        assert state["held"] and uri == "http://tracking"
        state["tracking"].append(str(output))
        tracking = {
            "status": "LOGGED_RESEARCH_ONLY",
            "parent_run_id": "parent-1",
            "candidate_run_ids": {"prior_roster_residual": "candidate-1"},
        }
        # Match production logger: tracking metadata is persisted into research evidence.
        report = json.loads((output / "research_report.json").read_text())
        report["tracking"] = tracking
        atomic_json(output / "research_report.json", report)
        return tracking

    def registry(output, tracking, bundle, uri):
        assert state["held"] and uri == "http://tracking"
        assert tracking["parent_run_id"] == "parent-1"
        state["registry"].append(bundle["release_id"])
        return {
            "status": "registered_candidate",
            "version": "1",
            "runs": {"candidate": "candidate-1"},
            "promoted": False,
        }

    def publish(storage, bundle, report):
        assert state["held"] and not bundle["serving_gate"]["promotion_eligible"]
        assert report["quality_claim_permitted"] is False
        state["publication"].append((bundle["release_id"], report["job_key"]))
        return {"registered": True, "promoted": False, "release_id": bundle["release_id"]}

    monkeypatch.setattr(research_job, "training_lock", lock)
    monkeypatch.setattr(research_job, "training_environment_fingerprint", lambda: {"fixture": "v1"})
    monkeypatch.setattr(research_job, "current_champion", lambda _: current["champion"])
    monkeypatch.setattr(research_job, "previous_draft", lambda _: current["previous"])
    monkeypatch.setattr(research_job, "run", fit)
    monkeypatch.setattr(research_job, "log_research_mlflow", log)
    monkeypatch.setattr(research_job, "register_mlflow", registry)
    monkeypatch.setattr(research_job, "register_candidate", publish)

    def factory(run_id="research__2026-12-09;$(ignored)"):
        return ResearchJob(
            run_id,
            "postgresql://test",
            batch,
            training,
            protocol_path,
            calendar_path,
            "http://tracking",
        )

    dataset(rows(8))
    return factory, dataset, current, state


def test_prepare_retry_pins_every_mutable_input(research_setup):
    factory, dataset, current, state = research_setup
    job = factory()
    first = job.prepare()
    original = (job.folder / "input.json").read_bytes()
    dataset(rows(9))
    current.update(champion={}, previous={})
    atomic_json(job.protocol_path, {})
    atomic_json(job.calendar_path, {})
    assert job.prepare() == first
    assert (job.folder / "input.json").read_bytes() == original
    assert job.folder.name == canonical_hash(job.run_id)
    assert not state["fit"] and not state["publication"]


def test_execute_retry_verifies_ready_and_registers_only_explicitly(research_setup):
    factory, _, _, state = research_setup
    job = factory()
    pinned = job.prepare()
    with pytest.raises(FileNotFoundError):
        job.register()
    assert not state["publication"]
    report = job.execute()
    ready = (job.output / "READY.json").read_bytes()
    assert report["job_key"] == pinned["job_key"]
    assert report["quality_claim_permitted"] is False
    assert not state["publication"]
    assert job.execute() == report
    assert (job.output / "READY.json").read_bytes() == ready
    assert len(state["fit"]) == len(state["tracking"]) == len(state["registry"]) == 1
    registration = job.register()
    assert registration["result"]["promoted"] is False
    assert state["publication"] == [(report["release_id"], pinned["job_key"])]
    assert (
        json.loads((job.folder.parent.parent / "latest_research.json").read_text()) == registration
    )


@pytest.mark.parametrize("corrupt", ["READY.json", "serving_model.json", "protocol.json"])
def test_corrupt_ready_or_artifact_blocks_execute_and_registration(research_setup, corrupt):
    factory, _, _, state = research_setup
    job = factory()
    job.prepare()
    job.execute()
    (job.output / corrupt).write_text("{}")
    for action in (job.execute, job.register):
        with pytest.raises(ValueError, match="READY|artifact checksum"):
            action()
    assert len(state["fit"]) == 1
    assert not state["publication"]


def test_foreign_completion_cannot_be_registered_for_another_run(research_setup):
    factory, dataset, _, state = research_setup
    first = factory("first")
    first.prepare()
    first.execute()
    dataset(rows(9))
    second = factory("second")
    second.prepare()
    copytree(first.output, second.output)
    for action in (second.execute, second.register):
        with pytest.raises(ValueError, match="READY identity"):
            action()
    assert len(state["fit"]) == 1
    assert not state["publication"]


def test_tracking_failure_resumes_verified_fit_without_refitting(research_setup, monkeypatch):
    factory, _, _, state = research_setup
    job = factory()
    job.prepare()
    original_log = research_job.log_research_mlflow

    def fail(*_):
        raise RuntimeError("tracking offline")

    monkeypatch.setattr(research_job, "log_research_mlflow", fail)
    with pytest.raises(RuntimeError, match="tracking offline"):
        job.execute()
    assert (job.output / "FIT.json").exists()
    assert not (job.output / "READY.json").exists()
    assert len(state["fit"]) == 1 and not state["registry"] and not state["publication"]
    with pytest.raises(FileNotFoundError):
        job.register()
    monkeypatch.setattr(research_job, "log_research_mlflow", original_log)
    report = job.execute()
    assert report["status"] == "DEVELOPMENT_ONLY_NOT_PROMOTED"
    assert len(state["fit"]) == 1 and len(state["registry"]) == 1


def test_registry_failure_after_tracking_can_resume_without_refit(research_setup, monkeypatch):
    factory, _, _, state = research_setup
    job = factory()
    job.prepare()
    original_registry = research_job.register_mlflow
    monkeypatch.setattr(
        research_job,
        "register_mlflow",
        lambda *_: (_ for _ in ()).throw(RuntimeError("registry offline")),
    )
    with pytest.raises(RuntimeError, match="registry offline"):
        job.execute()
    assert not (job.output / "READY.json").exists()
    monkeypatch.setattr(research_job, "register_mlflow", original_registry)
    job.execute()
    assert len(state["fit"]) == 1


def test_partial_fit_mutation_and_dataset_mutation_are_rejected(research_setup, monkeypatch):
    factory, _, _, state = research_setup
    job = factory()
    manifest = job.prepare()
    monkeypatch.setattr(
        research_job,
        "log_research_mlflow",
        lambda *_: (_ for _ in ()).throw(RuntimeError("tracking offline")),
    )
    with pytest.raises(RuntimeError):
        job.execute()
    (job.output / "candidate_v2.json").write_text("{}")
    with pytest.raises(ValueError, match="partial fit"):
        job.execute()
    Path(manifest["dataset"]["matches_path"]).write_text("[]")
    for action in (job.prepare, job.execute, job.register):
        with pytest.raises(ValueError, match="dataset checksum"):
            action()
    assert len(state["fit"]) == 1 and not state["publication"]


def test_runtime_identity_change_requires_new_run(research_setup, monkeypatch):
    factory, _, _, state = research_setup
    job = factory()
    original = job.prepare()
    monkeypatch.setattr(research_job, "training_environment_fingerprint", lambda: {"fixture": "v2"})
    with pytest.raises(ValueError, match="identity changed"):
        job.execute()
    assert json.loads((job.folder / "input.json").read_text()) == original
    assert not state["fit"]


@pytest.mark.parametrize(
    "mismatch", ["champion_kind", "previous_kind", "calendar", "dataset_calendar", "meta_recipe"]
)
def test_comparator_and_calendar_mismatch_rejected_before_fit(research_setup, mismatch):
    factory, _, current, state = research_setup
    job = factory()
    if mismatch == "champion_kind":
        current["champion"] = current["previous"]
    elif mismatch == "previous_kind":
        current["previous"] = current["champion"]
    elif mismatch == "calendar":
        current["previous"] = resign(dict(current["previous"], calendar_hash="d" * 64))
    elif mismatch == "dataset_calendar":
        path = job.batch_dir / "dataset_latest.json"
        dataset = json.loads(path.read_text())
        dataset["patch_calendar_hash"] = "d" * 64
        atomic_json(path, dataset)
    else:
        altered = deepcopy(current["previous"])
        altered["meta_recipe"]["policy_id"] = "incompatible"
        current["previous"] = resign(altered)
    with pytest.raises(ValueError):
        job.prepare()
    assert not (job.folder / "input.json").exists()
    assert not state["fit"] and not state["publication"]


def test_rehashed_ready_cannot_hide_semantically_foreign_research_evidence(research_setup):
    factory, _, _, state = research_setup
    job = factory()
    job.prepare()
    job.execute()
    path = job.output / "research_report.json"
    evidence = json.loads(path.read_text())
    evidence["dataset_hash"] = "f" * 64
    atomic_json(path, evidence)
    ready_path = job.output / "READY.json"
    ready = json.loads(ready_path.read_text())
    ready["files"][path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
    ready.pop("checksum")
    ready["checksum"] = canonical_hash(ready)
    atomic_json(ready_path, ready)
    with pytest.raises(ValueError, match="identity mismatch|pinned inputs"):
        job.register()
    assert not state["publication"]


def test_tracking_retry_rejects_modified_fit_evidence(research_setup, monkeypatch):
    factory, _, _, state = research_setup
    job = factory()
    job.prepare()
    monkeypatch.setattr(
        research_job,
        "log_research_mlflow",
        lambda *_: (_ for _ in ()).throw(RuntimeError("tracking offline")),
    )
    with pytest.raises(RuntimeError, match="tracking offline"):
        job.execute()
    path = job.output / "research_report.json"
    evidence = json.loads(path.read_text())
    evidence["development_winner"] = "foreign_candidate"
    atomic_json(path, evidence)
    with pytest.raises(ValueError, match="partial evidence checksum"):
        job.execute()
    assert len(state["fit"]) == 1 and not state["registry"] and not state["publication"]
