"""Run-scoped training retries freeze inputs and cannot publish another job's files."""

import hashlib
import json
from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path

import pytest
from test_training import rows

from dotapulse import training, training_job
from dotapulse.audit import atomic_json
from dotapulse.contracts import canonical_hash
from dotapulse.training_job import TrainingJob


@pytest.fixture
def setup_job(tmp_path, monkeypatch):
    batch = tmp_path / "batch"
    output = tmp_path / "training"
    calendar = tmp_path / "calendar.json"
    atomic_json(calendar, {"calendar_hash": "b" * 64})
    champion = json.loads(Path("artifacts/bootstrap_model.json").read_text())
    current = {"champion": champion}
    lock_state = {"held": False, "calls": 0}
    registrations = []
    tracking = []

    @contextmanager
    def lock(url):
        assert url == "postgresql://test"
        assert not lock_state["held"], "wrapper must not recursively acquire the training lock"
        lock_state["held"] = True
        lock_state["calls"] += 1
        try:
            yield
        finally:
            lock_state["held"] = False

    def register(storage, bundle, report):
        assert lock_state["held"]
        registrations.append((bundle["release_id"], report["job_key"]))
        return {"release_id": bundle["release_id"], "registered": True, "promoted": False}

    def log(output, report, uri):
        assert lock_state["held"]
        tracking.append(uri)
        return {
            "status": "registered_candidate",
            "version": "1",
            "runs": {"baseline": "b1", "candidate": "c1"},
        }

    monkeypatch.setattr(training_job, "training_lock", lock)
    monkeypatch.setattr(training_job, "current_champion", lambda storage: current["champion"])
    monkeypatch.setattr(training_job, "register_candidate", register)
    monkeypatch.setattr(training, "log_mlflow", log)

    def dataset(source):
        path = batch / "datasets" / canonical_hash(source) / "matches.json"
        atomic_json(path, source)
        manifest = {
            "dataset_id": canonical_hash(source),
            "matches_path": str(path),
            "content_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "rows": len(source),
        }
        atomic_json(batch / "dataset_latest.json", manifest)
        return manifest

    def job(run_id="scheduled__2026-12-09;$(ignored)"):
        return TrainingJob(run_id, "postgresql://test", batch, output, calendar, "http://tracking")

    dataset(rows(40))
    return job, dataset, current, lock_state, registrations, tracking


def test_prepare_retry_pins_dataset_champion_calendar_and_run_output(setup_job):
    factory, dataset, current, lock, registrations, tracking = setup_job
    job = factory()
    initial = job.prepare()
    initial_bytes = (job.folder / "input.json").read_bytes()
    dataset(rows(41))
    current["champion"] = {}  # prepare retry must not consult this new mutable default
    atomic_json(job.calendar_path, {"calendar_hash": "c" * 64})
    assert job.prepare() == initial
    assert (job.folder / "input.json").read_bytes() == initial_bytes
    assert job.folder.name == canonical_hash(job.run_id)
    first = job.execute()
    assert first["job_key"] == initial["job_key"]
    ready = (job.output / "READY.json").read_bytes()
    assert job.execute() == first
    assert (job.output / "READY.json").read_bytes() == ready
    assert tracking == ["http://tracking"]
    registered = job.register()
    assert registered["output_path"] == str(job.output)
    assert registrations == [(first["release_id"], first["job_key"])]
    assert json.loads((job.training_dir / "latest_completed.json").read_text()) == registered
    assert lock["calls"] == 5


def test_new_run_gets_new_pins_without_overwriting_old_artifacts(setup_job):
    factory, dataset, _current, *_ = setup_job
    first = factory("first")
    original = first.prepare()
    first.execute()
    first_ready = (first.output / "READY.json").read_bytes()
    dataset(rows(41))
    second = factory("second")
    updated = second.prepare()
    assert updated["dataset"]["rows"] == 41
    assert updated["job_key"] != original["job_key"]
    second.execute()
    second.register()
    first.register()
    assert (first.output / "READY.json").read_bytes() == first_ready
    assert first.folder != second.folder


def test_pinned_dataset_mutation_is_rejected_before_fit_or_registration(setup_job):
    factory, *_ = setup_job
    job = factory()
    manifest = job.prepare()
    Path(manifest["dataset"]["matches_path"]).write_text("[]")
    for action in (job.prepare, job.execute, job.register):
        with pytest.raises(ValueError, match="dataset checksum"):
            action()
    assert not job.output.exists()


def test_changed_runtime_identity_requires_new_run_and_preserves_input(setup_job, monkeypatch):
    factory, *_ = setup_job
    job = factory()
    initial = job.prepare()
    changed = deepcopy(initial["job_identity"])
    changed["config"]["seed"] += 1
    monkeypatch.setattr(training_job, "training_job_identity", lambda *args: changed)
    with pytest.raises(ValueError, match="identity changed"):
        job.execute()
    assert json.loads((job.folder / "input.json").read_text()) == initial
    assert not job.output.exists()


def test_registration_rejects_another_runs_completion_and_ready_corruption(setup_job):
    factory, dataset, *_ = setup_job
    first = factory("first")
    first.prepare()
    first.execute()
    dataset(rows(41))
    second = factory("second")
    second.prepare()
    second.execute()
    original = (first.folder / "completed.json").read_bytes()
    (first.folder / "completed.json").write_bytes((second.folder / "completed.json").read_bytes())
    with pytest.raises(ValueError, match="completion does not match"):
        first.register()
    (first.folder / "completed.json").write_bytes(original)
    (first.output / "READY.json").write_text("{}")
    with pytest.raises(ValueError, match="READY checksum"):
        first.register()
    with pytest.raises(ValueError, match="READY checksum"):
        first.execute()


def test_empty_dataset_finishes_with_explicit_insufficient_data_without_registration(setup_job):
    factory, dataset, _, _, registrations, tracking = setup_job
    dataset([])
    job = factory()
    job.prepare()
    report = job.execute()
    assert report["status"] == "NOT_TRAINABLE"
    assert report["metrics"] is None
    assert job.execute() == report
    result = job.register()
    assert result["result"]["registered"] is False
    assert not registrations and not tracking
    assert not (job.output / "candidate_model.json").exists()


def test_distinct_run_ids_reuse_identical_verified_fit_and_tracking(setup_job, monkeypatch):
    factory, _, _, _, registrations, tracking = setup_job
    first = factory("first")
    first_input = first.prepare()
    first_report = first.execute()
    first_registration = first.register()
    original_ready = (first.output / "READY.json").read_bytes()
    second = factory("second")
    assert second.prepare()["job_key"] == first_input["job_key"]

    def forbidden_fit(*args, **kwargs):
        raise AssertionError("identical completed input must reuse fit and MLflow IDs")

    monkeypatch.setattr(training_job, "train", forbidden_fit)
    assert second.execute() == first_report
    second_registration = second.register()
    assert first_registration["result"] == second_registration["result"]
    assert registrations[0] == registrations[1]
    assert tracking == ["http://tracking"]
    assert first.folder != second.folder
    assert (first.output / "READY.json").read_bytes() == original_ready
    assert (second.output / "READY.json").read_bytes() == original_ready


def test_cache_rejects_output_path_outside_job_tree(setup_job):
    factory, *_ = setup_job
    first = factory("first")
    manifest = first.prepare()
    first.execute()
    index = first.training_dir / "by_job_key" / (manifest["job_key"] + ".json")
    value = json.loads(index.read_text())
    value["output_path"] = str(first.training_dir / "outside")
    atomic_json(index, value)
    second = factory("second")
    second.prepare()
    with pytest.raises(ValueError, match="stay inside"):
        second.execute()
    assert not second.output.exists()
