"""Synthetic release-control evidence; never a model-quality evaluation."""

import hashlib
import json
from copy import deepcopy
from dataclasses import replace
from datetime import timedelta

import psycopg
import pytest
from test_model_v2 import CALENDAR, research_fixture, resign, serving_fixture
from test_storage import db, frame, ingest  # noqa: F401

from dotapulse.contracts import canonical_hash, utcnow
from dotapulse.experimental_release import activate, prepare, rollback
from dotapulse.features import build_meta_snapshot
from dotapulse.model import ModelBundle, bundle_v2_from_research
from dotapulse.release import activate as activate_validated
from dotapulse.release import current_champion, publish_meta, register_candidate


def signed(value):
    value = {k: v for k, v in value.items() if k != "checksum"}
    return {**value, "checksum": canonical_hash(value)}


def archived_fixture(tmp_path, champion="fixture-prior", mutate_report=None):
    payload, research = research_fixture()
    protocol = {"patch_id": "61", "fixture": True}
    payload.update(
        selected_name="raw_roster_ridge_02",
        use_prior_offset=False,
        protocol_hash=canonical_hash(protocol),
        aggregate={"matches": 3000, "radiant_wins": 1500},
        training_match_id_hashes=[canonical_hash(str(i)) for i in range(1, 3001)],
        calibration_match_id_hashes=[canonical_hash(str(i)) for i in range(3001, 3301)],
        known_outcome_match_id_hashes=[canonical_hash(str(i)) for i in range(1, 3301)],
    )
    payload["coefficients"] = [
        c if name.endswith("_signed") else 0.0
        for name, c in zip(payload["feature_order"], payload["coefficients"], strict=True)
    ]
    payload = signed(payload)
    names = [
        "raw_roster_ridge_02",
        "causal_side_prior",
        "clock_only",
        "exact_active_prior",
        "causal_hero_meta",
    ]
    research.update(
        exported_linear_candidate=payload["selected_name"],
        protocol_hash=payload["protocol_hash"],
        final_development_validation={
            "counts": {"train": 3000, "calibration": 300, "validation": 500},
            "used_for_selection": False,
            "cutoffs": {"validation_end": "2026-12-09T00:00:00+00:00"},
            "metrics": {
                name: {
                    "matches": 500,
                    "logloss": 0.67 if i == 0 else 0.69,
                    "brier": 0.24,
                    "auc": 0.6,
                }
                for i, name in enumerate(names)
            },
            "comparisons": {
                payload["selected_name"]: {
                    name: {"improvement_logloss": 0.02, "match_bootstrap_ci95": [0.01, 0.03]}
                    for name in names[1:]
                }
            },
        },
    )
    if mutate_report:
        mutate_report(research)
    candidate = bundle_v2_from_research(payload, research, CALENDAR)
    manifest = signed(
        {
            "job_key": "d" * 64,
            "protocol": protocol,
            "champion": {"release_id": champion},
            "job_identity": {"dataset_hash": payload["dataset_hash"]},
        }
    )
    publication = {
        "release_id": candidate["release_id"],
        "job_identity": manifest["job_identity"],
        "split": {"dataset_hash": payload["dataset_hash"]},
        "research_report_hash": canonical_hash(research),
        "serving_gate": candidate["serving_gate"],
        "holdout_scored": False,
        "quality_claim_permitted": False,
        "tracking": {
            "status": "registered_candidate",
            "version": "1",
            "runs": {"candidate": "fixture-run"},
        },
    }
    output = tmp_path / "output"
    output.mkdir()
    (tmp_path / "input.json").write_text(json.dumps(manifest))
    for name, value in [
        ("serving_model.json", candidate),
        ("research_report.json", research),
        ("publication_report.json", publication),
    ]:
        (output / name).write_text(json.dumps(value))
    ready = signed(
        {
            "input_checksum": manifest["checksum"],
            "job_key": manifest["job_key"],
            "files": {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in output.iterdir()},
        }
    )
    (output / "READY.json").write_text(json.dumps(ready))
    holdout = signed({"start_time": "2026-12-10T00:00:00+00:00", "cohort": {"patch_id": "61"}})
    pin = signed(
        {
            "job_key": manifest["job_key"],
            "ready_hash": canonical_hash(ready),
            "holdout_protocol_checksum": holdout["checksum"],
            "pinned_at": "2026-12-09T20:00:00+00:00",
            "candidate_release_id": candidate["release_id"],
            "research_report_hash": canonical_hash(research),
            "development_protocol_hash": payload["protocol_hash"],
        }
    )
    return pin, holdout


def test_pilot_preserves_frozen_fit_and_keeps_quality_gate_pending(tmp_path):
    pin, holdout = archived_fixture(tmp_path)
    prepared = prepare(tmp_path, pin, holdout)
    assert prepared == prepare(tmp_path, pin, holdout)
    pilot, review, candidate, _ = prepared
    assert candidate["serving_gate"]["status"] == "BLOCKED"
    assert pilot["serving_gate"]["status"] == "EXPERIMENTAL"
    assert pilot["serving_gate"]["promotion_eligible"] is False
    assert review["holdout_evaluated"] is False
    assert pilot["release_id"] != candidate["release_id"]
    for key in (
        "coefficients",
        "calibration",
        "training_match_id_hashes",
        "known_outcome_match_id_hashes",
    ):
        assert pilot[key] == candidate[key]
    _, source, snapshot, _ = serving_fixture()
    source["source_match_id"] = "999999"
    model = ModelBundle.from_dict(pilot)
    prediction = model.predict(source, snapshot)
    assert prediction["prediction_status"] == "AVAILABLE"
    assert prediction["model_validation_status"] == "EXPERIMENTAL"
    assert prediction["forecast_scope"] == "draft_only"
    changed = deepcopy(source)
    changed["data"].update(radiant_score=90, dire_score=1)
    changed["game_time_s"] = 2000
    assert (
        model.predict(changed, snapshot)["probability_radiant"] == prediction["probability_radiant"]
    )
    changed["data"]["players"][0]["team"], changed["data"]["players"][6]["team"] = 1, 0
    assert (
        model.predict(changed, snapshot)["probability_radiant"] != prediction["probability_radiant"]
    )
    source["patch_id"] = "62"
    assert model.predict(source, snapshot)["reason"] == "unsupported_model_patch"


def test_archived_file_tampering_and_signed_bad_evidence_are_rejected(tmp_path):
    pin, holdout = archived_fixture(tmp_path)
    path = tmp_path / "output/research_report.json"
    path.write_text(path.read_text() + " ")
    with pytest.raises(ValueError, match="digest mismatch"):
        prepare(tmp_path, pin, holdout)


@pytest.mark.parametrize(
    "change",
    [
        lambda p: p["serving_gate"].update(status="PASSED", quality_claim_permitted=True),
        lambda p: p["experimental_release"].update(patch_id="62"),
        lambda p: p["experimental_release"].update(holdout_protocol_checksum="f" * 64),
        lambda p: p["coefficients"].__setitem__(0, p["coefficients"][0] + 1),
    ],
)
def test_activation_rejects_resigned_gate_metadata_and_weight_changes(tmp_path, change):
    pin, holdout = archived_fixture(tmp_path)
    prepared = prepare(tmp_path, pin, holdout)
    changed = deepcopy(prepared[0])
    change(changed)
    with pytest.raises(ValueError, match="differs from reviewed"):
        activate(None, (resign(changed), *prepared[1:]), "fixture-prior")


@pytest.mark.parametrize("status", ["BLOCKED", "NOT_EVALUATED"])
def test_unqualified_model_never_claims_validation(tmp_path, status):
    pin, holdout = archived_fixture(tmp_path)
    candidate = prepare(tmp_path, pin, holdout)[2]
    candidate["serving_gate"]["status"] = status
    _, source, snapshot, _ = serving_fixture()
    source["source_match_id"] = "999999"
    decision = ModelBundle.from_dict(resign(candidate)).predict(source, snapshot)
    assert decision["model_validation_status"] == status
    assert decision["probability_radiant"] is None


@pytest.mark.parametrize(
    "change",
    [
        lambda r: r["final_development_validation"]["counts"].update(validation=20),
        lambda r: r["final_development_validation"].update(used_for_selection=True),
        lambda r: r["final_development_validation"]["cutoffs"].update(
            validation_end="2026-12-11T00:00:00+00:00"
        ),
        lambda r: r["final_development_validation"]["comparisons"]["raw_roster_ridge_02"][
            "causal_side_prior"
        ].update(match_bootstrap_ci95=[-0.1, 0.2]),
    ],
)
def test_pilot_cannot_bypass_historical_support_and_chronology(tmp_path, change):
    pin, holdout = archived_fixture(tmp_path, mutate_report=change)
    with pytest.raises(ValueError):
        prepare(tmp_path, pin, holdout)


@pytest.mark.integration
def test_activation_retry_rollback_pins_and_immutable_audit(db, tmp_path):  # noqa: F811
    storage, bootstrap = db
    pin, holdout = archived_fixture(tmp_path, bootstrap.release_id)
    prepared = prepare(tmp_path, pin, holdout)
    pilot, _review, candidate, publication = prepared
    register_candidate(storage, candidate, publication)
    calendar = tmp_path / "calendar.json"
    calendar.write_text(json.dumps({**CALENDAR, "patches": [{"patch_id": "61", "start_time": 1}]}))
    storage.settings = replace(storage.settings, calendar_path=str(calendar))
    ingest(db, [frame("prior-session")])
    with pytest.raises(ValueError, match="promotion gates"):
        activate_validated(storage, candidate["release_id"], bootstrap.release_id)
    with pytest.raises(ValueError):
        activate(storage, prepared, "stale")
    snapshot = build_meta_snapshot(
        [], (utcnow() - timedelta(seconds=1)).timestamp(), "61", CALENDAR["calendar_hash"]
    )
    publish_meta(storage, snapshot)
    first = activate(storage, prepared, bootstrap.release_id)
    assert first["release_id"] == pilot["release_id"]
    assert activate(storage, prepared, bootstrap.release_id)["already_active"] is True
    ingest(db, [frame("pilot-session")])
    with storage.connect() as c:
        observations = c.execute(
            "SELECT payload FROM source_observations ORDER BY admitted_at"
        ).fetchall()
        assert c.execute("SELECT count(*) n FROM model_activation_events").fetchone()["n"] == 1
        assert c.execute("SELECT revision FROM model_default").fetchone()["revision"] == 2
        assert not c.execute(
            "SELECT has_table_privilege('pulse_scorer','model_activation_events','SELECT') allowed"
        ).fetchone()["allowed"]
    old, new = [r["payload"] for r in observations]
    assert old["model_release_id"] == bootstrap.release_id
    assert new["model_release_id"] == pilot["release_id"]
    storage.process_record("pilot-test", 0, 0, new)
    assert (
        storage.session(new["analysis_session_id"])["current_decision"]["model_validation_status"]
        == "EXPERIMENTAL"
    )
    with pytest.raises(psycopg.Error, match="append-only"), storage.connect() as c:
        c.execute("UPDATE model_activation_events SET evidence='{}'")
    mutated = deepcopy(prepared)
    mutated[0]["coefficients"][0] += 1
    mutated = (resign(mutated[0]), *mutated[1:])
    with pytest.raises(ValueError, match="differs from reviewed"):
        activate(storage, mutated, bootstrap.release_id)
    assert rollback(storage, pilot["release_id"])["release_id"] == bootstrap.release_id
    assert current_champion(storage)["release_id"] == bootstrap.release_id
    assert storage.session(new["analysis_session_id"])["model_release_id"] == pilot["release_id"]
    with pytest.raises(ValueError, match="compare-and-swap"):
        rollback(storage, pilot["release_id"])
    with storage.connect() as c:
        assert c.execute("SELECT count(*) n FROM model_activation_events").fetchone()["n"] == 2
        assert (
            c.execute(
                "SELECT bundle FROM models WHERE release_id=%s", (candidate["release_id"],)
            ).fetchone()["bundle"]
            == candidate
        )


@pytest.mark.integration
def test_pilot_new_patch_falls_back_instead_of_using_old_patch_weights(db, tmp_path):  # noqa: F811
    storage, bootstrap = db
    pin, holdout = archived_fixture(tmp_path, bootstrap.release_id)
    prepared = prepare(tmp_path, pin, holdout)
    register_candidate(storage, prepared[2], prepared[3])
    activate(storage, prepared, bootstrap.release_id)
    calendar = tmp_path / "calendar.json"
    calendar.write_text(json.dumps({**CALENDAR, "patches": [{"patch_id": "62", "start_time": 1}]}))
    storage.settings = replace(storage.settings, calendar_path=str(calendar))
    ingest(db, [frame("later-patch")])
    with storage.connect() as c:
        row = c.execute("SELECT model_release_id,binding_policy FROM analysis_sessions").fetchone()
    assert row == {
        "model_release_id": bootstrap.release_id,
        "binding_policy": "FALLBACK_UNSUPPORTED_MODEL_PATCH",
    }
