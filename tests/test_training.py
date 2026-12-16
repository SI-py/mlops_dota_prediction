import json
import math
from copy import deepcopy

import pytest

from dotapulse.contracts import canonical_hash
from dotapulse.features import build_meta_snapshot, feature_vector, row_observation
from dotapulse.model import ModelBundle
from dotapulse.training import chronological_split, make_examples, train


def rows(n=180):
    return [
        {
            "match_id": str(10000 + i),
            "start_time": 1700000000 + i * 86400,
            "estimated_end_at": 1700000000 + i * 86400 + 2400,
            "radiant_heroes": [1, 2, 3, 4, 5] if i % 3 else [6, 7, 8, 9, 10],
            "dire_heroes": [6, 7, 8, 9, 10] if i % 3 else [1, 2, 3, 4, 5],
            "radiant_win": i % 3 != 0,
            "patch_id": "61",
            "source_hash": "a" * 64,
            "first_observed_at": 1800000000,
            "outcome_available_at": 1800000000,
        }
        for i in range(n)
    ]


def resign(bundle):
    bundle.pop("checksum", None)
    bundle.pop("release_id", None)
    bundle["release_id"] = "draft-meta-" + canonical_hash(bundle)
    bundle["checksum"] = canonical_hash(bundle)
    return bundle


@pytest.fixture(scope="module")
def fitted(tmp_path_factory):
    output = tmp_path_factory.mktemp("training")
    report = train(rows(), output, calendar={"calendar_hash": "b" * 64})
    return output, report


def test_whole_match_split_purge_and_equal_start_groups():
    source = rows(100)
    source[60]["start_time"] = source[59]["start_time"]
    split = chronological_split(source)
    all_ids = [mid for ids in split["match_ids"].values() for mid in ids]
    assert len(all_ids) == len(set(all_ids))
    assigned = {mid: key for key, ids in split["match_ids"].items() for mid in ids}
    assert assigned.get(source[59]["match_id"]) == assigned.get(source[60]["match_id"])
    for index, key in enumerate(("train", "calibration", "validation")):
        for item in source:
            if item["match_id"] in split["match_ids"][key]:
                assert item["estimated_end_at"] + 21600 + 21600 < split["boundaries"][index]


def test_pinned_meta_trajectories_and_future_mutation():
    source = rows(8)
    original = make_examples(source, list(range(1, 11)), "hash")
    changed = deepcopy(source)
    changed[-1]["radiant_win"] = not changed[-1]["radiant_win"]
    again = make_examples(changed, list(range(1, 11)), "hash")
    for before, after in zip(original, again, strict=True):
        if before["match_id"] != source[-1]["match_id"]:
            assert before["x"] == after["x"]
    for item in source:
        examples = [e for e in original if e["match_id"] == item["match_id"]]
        assert sum(e["weight"] for e in examples) == pytest.approx(1)
        for binding in (0, 600, 1200):
            trajectory = [e for e in examples if e["binding_game_time_s"] == binding]
            assert all(e["x"][-5:] == trajectory[0]["x"][-5:] for e in trajectory)


def test_actual_training_safe_bundle_and_exact_champion(fitted):
    output, report = fitted
    assert report["status"] == "CANDIDATE_TRAINED_NOT_PROMOTED"
    assert report["serving_gate"]["status"] == "BLOCKED"
    assert "insufficient_distinct_match_support" in report["serving_gate"]["reasons"]
    assert report["metrics"]["test"]["candidate"]["matches"] > 0
    comparison = report["common_validation_comparison"]
    assert comparison["champion"]["matches"] == comparison["candidate"]["matches"]
    assert comparison["champion_release_id"].startswith("bootstrap-prior-")
    bundle = ModelBundle.from_path(output / "candidate_model.json")
    assert bundle.model_kind == "draft_meta_clock_v1"
    assert any(abs(c) > 1e-6 for c in bundle.payload["coefficients"])
    assert bundle.to_dict() == json.loads((output / "candidate_model.json").read_text())


def test_online_offline_vector_probability_parity_and_guards(fitted):
    output, _ = fitted
    payload = json.loads((output / "candidate_model.json").read_text())
    payload["serving_gate"]["status"] = "PASSED"
    model = ModelBundle.from_dict(resign(payload))
    target = dict(rows(1)[0], match_id="9000000")
    observation = row_observation(target, 1200)
    observation.update(
        patch_id="61", binding_created_at=2000000000, quality={"calendar_hash": "b" * 64}
    )
    snapshot = build_meta_snapshot(
        rows(30), 1800000001, "61", "b" * 64, published_at="2027-01-15T08:00:02+00:00"
    )
    result = model.predict(observation, snapshot)
    assert result["prediction_status"] == "AVAILABLE", result
    vector = feature_vector(observation, snapshot, model.payload["domain"]["known_hero_ids"])
    assert list(result["features"].values()) == vector
    scale = payload["scaler"]
    score = payload["intercept"] + sum(
        c * (x - m) / s
        for c, x, m, s in zip(
            payload["coefficients"], vector, scale["mean"], scale["scale"], strict=True
        )
    )
    score = score * payload["calibration"]["slope"] + payload["calibration"]["intercept"]
    assert result["probability_radiant"] == pytest.approx(1 / (1 + math.exp(-score)))
    observation["data"]["players"].reverse()
    assert model.predict(observation, snapshot) == result
    observation["source_match_id"] = rows(1)[0]["match_id"]
    assert model.predict(observation, snapshot)["reason"] == "known_training_outcome"
    observation["source_match_id"] = "9000000"
    observation["binding_created_at"] = 1700000000
    assert model.predict(observation, snapshot)["reason"] == "meta_published_after_binding"
    assert model.predict(observation)["reason"] == "meta_unavailable"


def test_loader_rejects_rehashed_invalid_dimensions_and_nonfinite(fitted):
    output, _ = fitted
    payload = json.loads((output / "candidate_model.json").read_text())
    payload["coefficients"].pop()
    with pytest.raises(ValueError, match="dimensions"):
        ModelBundle.from_dict(resign(payload))
    payload = json.loads((output / "candidate_model.json").read_text())
    payload["scaler"]["scale"][0] = 0
    with pytest.raises(ValueError, match="scale"):
        ModelBundle.from_dict(resign(payload))


def test_tiny_dense_dataset_does_not_fabricate_metrics(tmp_path):
    source = rows(10)
    for i, item in enumerate(source):
        item.update(start_time=1700000000 + i, estimated_end_at=1700002400 + i)
    result = train(source, tmp_path)
    assert result["status"] == "NOT_TRAINABLE"
    assert result["metrics"] is None
    assert not (tmp_path / "candidate_model.json").exists()


def test_forward_sweep_matches_public_meta_builder_exactly():
    source = rows(36)
    vocabulary = list(range(1, 11))
    examples = make_examples(source, vocabulary, "calendar")
    by_id = {r["match_id"]: r for r in source}
    for example in examples[::7]:
        target = by_id[example["match_id"]]
        snapshot = build_meta_snapshot(
            source, example["meta_cutoff"], "61", "calendar", "reconstructed", target["match_id"]
        )
        expected = feature_vector(
            row_observation(target, example["game_time_s"]), snapshot, vocabulary
        )
        assert example["x"] == expected
        assert example["baseline"] == (snapshot["aggregate"]["radiant_wins"] + 1) / (
            snapshot["aggregate"]["matches"] + 2
        )


def test_training_retry_reuses_verified_run_without_fit_or_registration(tmp_path, monkeypatch):
    from dotapulse import training

    registrations = []

    def log_stub(output_dir, report, uri):
        registrations.append(uri)
        return {
            "status": "registered_candidate",
            "version": "1",
            "runs": {"baseline": "b1", "candidate": "c1"},
        }

    monkeypatch.setattr(training, "log_mlflow", log_stub)
    source = rows(40)
    first = train(source, tmp_path, "http://tracking-one", calendar=[])
    first_bytes = (tmp_path / "READY.json").read_bytes()
    original_examples = training.make_examples

    def no_fit(*args, **kwargs):
        raise AssertionError("identical completed retry must not prepare features or fit")

    monkeypatch.setattr(training, "make_examples", no_fit)
    assert train(list(reversed(source)), tmp_path, "http://tracking-one", calendar=[]) == first
    assert (tmp_path / "READY.json").read_bytes() == first_bytes
    assert registrations == ["http://tracking-one"]
    monkeypatch.setattr(training, "make_examples", original_examples)
    # A different tracking backend requires a distinct registered run.
    second = train(source, tmp_path, "http://tracking-two", calendar=[])
    assert second["job_key"] != first["job_key"]
    assert registrations == ["http://tracking-one", "http://tracking-two"]
    # Corrupted artifacts invalidate READY even when input is identical.
    (tmp_path / "baseline_model.json").write_text("{}")
    repaired = train(source, tmp_path, "http://tracking-two", calendar=[])
    assert repaired["job_key"] == second["job_key"]
    assert len(registrations) == 3
    assert (
        json.loads((tmp_path / "baseline_model.json").read_text())["model_kind"]
        == "causal_cohort_prior_v1"
    )


def test_retry_identity_changes_for_champion_calendar_and_dataset(tmp_path):
    from dotapulse import training

    champion = json.loads(
        (
            training.Path(training.__file__).resolve().parents[2] / "artifacts/bootstrap_model.json"
        ).read_text()
    )
    source = rows(40)
    first = train(source, tmp_path, calendar=[], champion=champion)
    changed_champion = deepcopy(champion)
    changed_champion["known_outcome_match_id_hashes"].append(canonical_hash("900000001"))
    changed_champion["checksum"] = canonical_hash(
        {k: v for k, v in changed_champion.items() if k != "checksum"}
    )
    second = train(source, tmp_path, calendar=[], champion=changed_champion)
    assert second["job_key"] != first["job_key"]
    third = train(source, tmp_path, calendar={"calendar_hash": "c" * 64}, champion=changed_champion)
    assert third["job_key"] != second["job_key"]
    source[-1]["source_hash"] = "d" * 64
    fourth = train(
        source, tmp_path, calendar={"calendar_hash": "c" * 64}, champion=changed_champion
    )
    assert fourth["job_key"] != third["job_key"]


def test_training_lock_is_nonblocking_and_releases_session_on_error(monkeypatch):
    import psycopg

    from dotapulse.training import training_lock

    class Connection:
        def __init__(self, acquired):
            self.acquired = acquired
            self.closed = False
            self.calls = []

        def execute(self, query, parameters):
            self.calls.append((query, parameters))
            return self

        def fetchone(self):
            return (self.acquired,)

        def close(self):
            self.closed = True

    connection = Connection(True)
    settings = []

    def connect(uri, **kwargs):
        settings.append((uri, kwargs))
        return connection

    monkeypatch.setattr(psycopg, "connect", connect)
    monkeypatch.setenv("DOTAPULSE_DATABASE_URL", "postgresql://test")
    with pytest.raises(ValueError, match="fit failed"), training_lock():
        assert not connection.closed
        raise ValueError("fit failed")
    assert connection.closed
    assert connection.calls == [("SELECT pg_try_advisory_lock(%s)", (81025,))]
    assert settings[0][1]["connect_timeout"] == 5
    assert settings[0][1]["options"] == "-c statement_timeout=5000"
    connection = Connection(False)
    entered = False
    with pytest.raises(RuntimeError, match="another training job"), training_lock():
        entered = True
    assert not entered
    assert connection.closed


def test_offline_training_lock_needs_no_postgres(monkeypatch):
    import psycopg

    from dotapulse.training import training_lock

    monkeypatch.delenv("DOTAPULSE_DATABASE_URL", raising=False)

    def forbidden(*args, **kwargs):
        raise AssertionError("offline run must not connect")

    monkeypatch.setattr(psycopg, "connect", forbidden)
    with training_lock():
        pass


def test_release_validation_requires_complete_registered_artifacts(fitted, tmp_path):
    import shutil

    from dotapulse.training import validate_completed_run

    output, report = fitted
    assert validate_completed_run(output) == report
    with pytest.raises(ValueError, match="registry evidence"):
        validate_completed_run(output, require_tracking=True)
    copied = tmp_path / "copied"
    shutil.copytree(output, copied)
    (copied / "feature_contract.json").write_text("{}")
    with pytest.raises(ValueError, match="artifact hash mismatch"):
        validate_completed_run(copied)


def test_draft_champion_uses_own_vocabulary_and_frozen_parameters(fitted, tmp_path):
    from dotapulse.training import frozen_bundle_probabilities, metrics

    output, _ = fitted
    champion = json.loads((output / "candidate_model.json").read_text())
    source = rows(100)
    for i, item in enumerate(source):
        item["match_id"] = str(50000 + i)
        item["start_time"] += 400 * 86400
        item["estimated_end_at"] += 400 * 86400
        if i % 2:
            item["radiant_heroes"] = [11 if h == 10 else h for h in item["radiant_heroes"]]
            item["dire_heroes"] = [11 if h == 10 else h for h in item["dire_heroes"]]
    split = chronological_split(source)
    exposed = next(mid for mid in split["match_ids"]["validation"] if int(mid) % 2 == 0)
    champion["known_outcome_match_id_hashes"].append(canonical_hash(exposed))
    champion = resign(champion)
    report = train(source, tmp_path, calendar={"calendar_hash": "b" * 64}, champion=champion)
    comparison = report["common_validation_comparison"]
    assert comparison["champion_model_kind"] == "draft_meta_clock_v1"
    assert comparison["excluded_champion_exposed_matches"] == 1
    assert comparison["excluded_champion_unsupported_roster_matches"] > 0
    assert exposed not in comparison["match_ids"]
    assert all(int(mid) % 2 == 0 for mid in comparison["match_ids"])
    assert comparison["candidate"]["matches"] == comparison["champion"]["matches"] > 0
    targets = [r for r in source if r["match_id"] in comparison["match_ids"]]
    examples = make_examples(
        targets, champion["domain"]["known_hero_ids"], "b" * 64, history_rows=source
    )
    expected = metrics(examples, frozen_bundle_probabilities(champion, examples))
    assert expected == comparison["champion"]
    # The verified frozen scorer matches the scalar serving formula, without
    # calling online predict or pretending reconstructed meta was actually published.
    e = examples[0]
    score = champion["intercept"] + sum(
        c * (x - m) / scale
        for c, x, m, scale in zip(
            champion["coefficients"],
            e["x"],
            champion["scaler"]["mean"],
            champion["scaler"]["scale"],
            strict=True,
        )
    )
    score = max(
        -40,
        min(40, score * champion["calibration"]["slope"] + champion["calibration"]["intercept"]),
    )
    assert frozen_bundle_probabilities(champion, [e])[0] == pytest.approx(
        1 / (1 + math.exp(-score))
    )


def test_draft_champion_calendar_mismatch_fails_clearly(fitted, tmp_path):
    output, _ = fitted
    champion = json.loads((output / "candidate_model.json").read_text())
    with pytest.raises(ValueError, match="calendar/meta recipe incompatible"):
        train(rows(40), tmp_path, calendar={"calendar_hash": "c" * 64}, champion=champion)


def test_final_test_features_never_update_from_test_outcomes():
    from dotapulse.training import final_test_history, make_partition_examples

    source = rows(100)
    split = chronological_split(source)
    test_ids = split["match_ids"]["test"]
    early_test_id = test_ids[0]
    late_test_id = test_ids[-1]
    vocabulary = list(range(1, 11))
    original = make_partition_examples(source, source, vocabulary, "calendar", split)
    changed = deepcopy(source)
    for item in changed:
        if item["match_id"] == early_test_id:
            item["radiant_win"] = not item["radiant_win"]
    again = make_partition_examples(changed, changed, vocabulary, "calendar", split)
    assert [e["x"] for e in original["test"]] == [e["x"] for e in again["test"]]
    assert [e["baseline"] for e in original["test"]] == [e["baseline"] for e in again["test"]]
    assert [e["x"] for e in original["train"]] == [e["x"] for e in again["train"]]
    assert not set(test_ids) & {r["match_id"] for r in final_test_history(source, split)}
    # This fixture would catch the previous causal-but-prequential test behavior.
    before = make_examples(source, vocabulary, "calendar")
    after = make_examples(changed, vocabulary, "calendar")
    assert [e["x"] for e in before if e["match_id"] == late_test_id] != [
        e["x"] for e in after if e["match_id"] == late_test_id
    ]


def test_final_test_history_is_frozen_before_boundary_even_for_earlier_match():
    from dotapulse.training import final_test_history

    source = rows(100)
    split = chronological_split(source)
    before_test = source[80]
    before_test["assumed_available_at"] = source[-1]["start_time"]
    assert before_test["match_id"] not in {r["match_id"] for r in final_test_history(source, split)}


def test_training_environment_and_lock_are_part_of_retry_identity(tmp_path, monkeypatch):
    from dotapulse import training

    lock = tmp_path / "requirements-pipeline.lock"
    lock.write_text("numpy==1.0\n")
    actual = training.training_environment_fingerprint(lock)
    assert actual["python_version"]
    assert set(actual["packages"]) == {"numpy", "sklearn", "scipy"}
    assert len(actual["pipeline_lock_sha256"]) == 64
    lock.write_text("numpy==2.0\n")
    assert (
        training.training_environment_fingerprint(lock)["pipeline_lock_sha256"]
        != actual["pipeline_lock_sha256"]
    )
    source = rows(40)
    monkeypatch.setattr(training, "training_environment_fingerprint", lambda: actual)
    first = train(source, tmp_path / "candidate")
    changed = deepcopy(actual)
    changed["packages"]["scipy"] += "+different-runtime"
    monkeypatch.setattr(training, "training_environment_fingerprint", lambda: changed)
    second = train(source, tmp_path / "candidate")
    assert first["job_key"] != second["job_key"]
    assert first["runtime"] == actual
    assert second["runtime"] == changed
