"""No external registry calls. PostgreSQL tests only run in the isolated pulse_test DB."""

import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from test_packaged_release import public_artifacts
from test_storage import empty_database

from dotapulse import score_release as release
from dotapulse import score_training as training
from dotapulse.live_state_release import signed
from dotapulse.release import current_champion


@pytest.fixture
def prepared(monkeypatch):
    prior, publication = public_artifacts()
    rows = [(str(i), 1200, 1 if i % 2 else -1, i % 2, "steam", 1) for i in range(20)]
    model = training.bundle(rows, prior, {"synthetic": True})
    metrics = {
        name: {"logloss": 0.69, "accuracy": 0.5, "brier": 0.25}
        for name in training.protocol()["comparators"]
    }
    metrics["candidate"] = {"logloss": 0.62, "accuracy": 0.6, "brier": 0.22}
    report = signed(
        {
            "training_provenance_hash": model["training_provenance_hash"],
            "train_matches": 20,
            "test_matches": 15,
            "train_rows": 20,
            "test_rows": 15,
            "test_radiant_wins": 7,
            "protocol_checksum": training.PROTOCOL_HASH,
            "champion_release_id": prior["release_id"],
            "release_id": model["release_id"],
            "metrics": metrics,
            "promotion_eligible": True,
        }
    )
    monkeypatch.setattr(training, "verify_prepared", lambda path: (model, report))
    return model, report, publication["tracking"]


def test_reject_tampered_gate_and_failed_holdout_before_side_effects(prepared, tmp_path):
    model, report, old = prepared
    store = Mock()

    def activate():
        release.activate(
            store, tmp_path, model["release_id"], report["champion_release_id"], old["tracking_uri"]
        )

    report["metrics"]["candidate"]["logloss"] = 0.73
    with pytest.raises(ValueError, match="checksum"):
        activate()
    report.pop("checksum")
    report.update(signed(report))
    with pytest.raises(ValueError, match="unverified"):
        activate()
    report.pop("checksum")
    report.update(signed({**report, "promotion_eligible": False}))
    with pytest.raises(ValueError, match="failed holdout"):
        activate()
    store.connect.assert_not_called()


def test_tracking_is_aggregate_only_and_registry_must_match(prepared, tmp_path, monkeypatch):
    model, report, _ = prepared
    client = Mock()
    monkeypatch.setattr(release, "_client", lambda uri: client)
    client.search_runs.return_value = []
    client.create_run.return_value.info.run_id = "run"
    client.get_run.return_value.info.status = "FINISHED"
    client.search_model_versions.return_value = []
    version = SimpleNamespace(
        run_id="run",
        source="runs:/run/prepared",
        version="3",
        tags={"release_id": model["release_id"]},
        status="READY",
    )
    client.create_model_version.return_value = client.get_model_version.return_value = version
    artifacts = {}

    def log(run, body, path):
        output = tmp_path / path.split("/")[-1]
        output.write_text(json.dumps(body))
        artifacts[path] = output

    client.log_dict.side_effect = log
    client.download_artifacts.side_effect = lambda run, path, directory: artifacts[path]
    tracking = release._track("example", model, report)
    assert tracking["version"] == "3"
    assert set(artifacts) == {
        "prepared/model.json",
        "prepared/report.json",
        "prepared/protocol.json",
    }
    assert client.log_metric.call_count == 15
    client.set_registered_model_alias.assert_not_called()
    artifacts["prepared/model.json"].write_text("{}")
    with pytest.raises(ValueError, match="artifact differs"):
        release._verify_registry(client, tracking, model, report)
    version.run_id = "wrong"
    with pytest.raises(ValueError, match="registry version"):
        release._verify_registry(client, tracking, model, report)


def test_review_requires_exact_report_and_improvement(prepared):
    _, report, _ = prepared
    report["promotion_eligible"] = False
    report["metrics"]["coin"]["logloss"] = 0.60
    report.pop("checksum")
    report = signed(report)
    review = release._manual_review(report, report["checksum"], "approved for demo")
    assert review["logloss_not_beaten"] == ["coin"]
    for checksum, reason in [("wrong", "demo"), (report["checksum"], " ")]:
        with pytest.raises(ValueError, match="invalid experimental review"):
            release._manual_review(report, checksum, reason)
    report["metrics"]["champion"]["brier"] = 0.20
    with pytest.raises(ValueError, match="no improvement"):
        release._manual_review(report, report["checksum"], "demo")


@pytest.mark.integration
@pytest.mark.parametrize("manual", [False, True])
def test_registration_cas_retry_alias_sync_and_rollback(prepared, tmp_path, monkeypatch, manual):
    model, report, previous = prepared
    options = {}
    if manual:
        report["metrics"]["coin"]["logloss"] = 0.60
        report["promotion_eligible"] = False
        report.pop("checksum")
        report.update(signed(report))
        options = {"reviewed_checksum": report["checksum"], "reason": "demo"}
    store, bootstrap = empty_database()
    store.initialize(bootstrap, install_reviewed_release=True)
    # Recreate the pre-v3 deployment against which this synthetic refit was evaluated.
    from dotapulse.live_state_release import rollback

    rollback(store, current_champion(store)["release_id"])
    old, candidate, uri = (
        report["champion_release_id"],
        model["release_id"],
        previous["tracking_uri"],
    )
    with store.connect() as c:
        c.execute(
            "UPDATE model_publications SET mlflow_run_id=%s WHERE release_id=%s",
            (previous["run_id"], old),
        )
    client = Mock()
    tracking = {**previous, "version": "3", "run_id": "new"}
    monkeypatch.setattr(release, "_client", lambda uri: client)
    monkeypatch.setattr(release, "_track", lambda *a: tracking)
    monkeypatch.setattr(release, "_verify_registry", lambda *a: None)

    def activate():
        return release.activate(store, tmp_path, candidate, old, uri, **options)

    with pytest.raises(ValueError, match="register candidate"):
        activate()
    assert not release.register(store, tmp_path, uri)["already_registered"]
    assert release.register(store, tmp_path, uri)["already_registered"]
    assert current_champion(store)["release_id"] == old
    with store.connect() as c:
        c.execute("UPDATE model_default SET release_id=%s WHERE id=1", (bootstrap.release_id,))
    with pytest.raises(ValueError, match="compare-and-swap"):
        activate()
    client.set_registered_model_alias.assert_not_called()
    with store.connect() as c:
        c.execute("UPDATE model_default SET release_id=%s WHERE id=1", (old,))
    client.set_registered_model_alias.side_effect = TimeoutError()
    with pytest.raises(RuntimeError, match="retry"):
        activate()
    assert current_champion(store)["release_id"] == candidate
    client.set_registered_model_alias.side_effect = None
    client.get_model_version_by_alias.return_value = SimpleNamespace(**tracking)
    assert activate()["already_active"]
    if manual:
        with store.connect() as c:
            event = c.execute(
                "SELECT evidence FROM model_activation_events ORDER BY id DESC LIMIT 1"
            ).fetchone()
            assert event["evidence"]["manual_review"]["report_checksum"] == report["checksum"]
        client.set_model_version_tag.assert_any_call(
            release.NAME, "3", "activation_method", "manual_experimental"
        )
    client.set_registered_model_alias.assert_called_with(release.NAME, release.ALIAS, "3")
    client.get_model_version_by_alias.return_value = SimpleNamespace(**previous)
    assert release.rollback(store, candidate, uri)["release_id"] == old
    assert release.rollback(store, candidate, uri)["already_active"]
    assert current_champion(store)["release_id"] == old
    with store.connect() as c:
        assert c.execute("SELECT COUNT(*) AS n FROM model_activation_events").fetchone()["n"] == 6
