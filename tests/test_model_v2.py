"""V2 shares live admission gates with V1 and never promotes research evidence."""

import json
from copy import deepcopy

import pytest

from dotapulse.contracts import canonical_hash
from dotapulse.features import build_meta_snapshot, iso, row_observation
from dotapulse.features_v2 import CONTRACT_V2, feature_order_v2, linear_probability_v2
from dotapulse.model import MAX_MODEL_BUNDLE_BYTES, ModelBundle, bundle_v2_from_research

CALENDAR = {"calendar_hash": "c" * 64}
CUTOFF = 1796814000


def research_fixture():
    vocabulary = list(range(1, 11))
    order = feature_order_v2(vocabulary)
    payload = {
        "schema_version": 1,
        "feature_contract": CONTRACT_V2,
        "feature_order": order,
        "vocabulary": vocabulary,
        "coefficients": [0.02 * ((i % 5) - 2) for i in range(len(order))],
        "intercept": 0.03,
        "use_prior_offset": True,
        "calibration": {
            "kind": "identity_regularized_platt",
            "slope": 0.8,
            "intercept": -0.01,
            "penalty": 100,
        },
        "status": "RESEARCH_ONLY_BLOCKED",
        "protocol_hash": "a" * 64,
        "dataset_hash": "b" * 64,
        "selected_name": "prior_roster_residual",
        "aggregate": {"matches": 100, "radiant_wins": 54},
        "training_match_id_hashes": [canonical_hash(str(i)) for i in range(1, 101)],
        "calibration_match_id_hashes": [canonical_hash("101")],
        "known_outcome_match_id_hashes": [canonical_hash(str(i)) for i in range(1, 102)],
        "quality_claim_permitted": False,
    }
    payload["checksum"] = canonical_hash(payload)
    report = {
        "status": "DEVELOPMENT_ONLY_NOT_PROMOTED",
        "quality_claim_permitted": False,
        "holdout_scored": False,
        "dataset_hash": payload["dataset_hash"],
        "protocol_hash": payload["protocol_hash"],
        "exported_linear_candidate": payload["selected_name"],
    }
    return payload, report


def resign(bundle):
    body = {k: v for k, v in bundle.items() if k not in ("checksum", "release_id")}
    body["release_id"] = "draft-meta-" + canonical_hash(body)
    body["checksum"] = canonical_hash(body)
    return body


def serving_fixture():
    research, report = research_fixture()
    bundle = bundle_v2_from_research(research, report, CALENDAR)
    # Explicit test-only admission: conversion itself always returns BLOCKED.
    bundle["serving_gate"] = {"status": "PASSED", "reason": None}
    model = ModelBundle.from_dict(resign(bundle))
    past = [
        {
            "match_id": str(2000 + i),
            "start_time": CUTOFF - 3600,
            "estimated_end_at": CUTOFF - 1800,
            "first_observed_at": CUTOFF - 1700,
            "outcome_available_at": CUTOFF - 1700,
            "patch_id": "61",
            "radiant_heroes": list(range(1, 6)),
            "dire_heroes": list(range(6, 11)),
            "radiant_win": i < 57,
        }
        for i in range(100)
    ]
    snapshot = build_meta_snapshot(
        past, CUTOFF, "61", CALENDAR["calendar_hash"], published_at=iso(CUTOFF + 30)
    )
    source = row_observation(
        {"match_id": "500", "radiant_heroes": list(range(1, 6)), "dire_heroes": list(range(6, 11))},
        600,
    )
    source.update(
        patch_id="61",
        quality={"calendar_hash": CALENDAR["calendar_hash"]},
        binding_created_at=iso(CUTOFF + 60),
    )
    return model, source, snapshot, research


def resign_meta(snapshot):
    body = {k: v for k, v in snapshot.items() if k not in ("checksum", "snapshot_id")}
    body["snapshot_id"] = canonical_hash(body)
    body["checksum"] = canonical_hash(body)
    return body


def test_conversion_is_deterministic_blocked_and_preserves_audit():
    payload, report = research_fixture()
    first = bundle_v2_from_research(payload, report, CALENDAR)
    assert first == bundle_v2_from_research(payload, report, CALENDAR)
    assert first["schema_version"] == 3
    assert first["serving_gate"]["promotion_eligible"] is False
    assert first["serving_gate"]["reason"] == "prospective_holdout_pending"
    assert first["calibration"]["kind"] == "platt"
    assert first["calibration"]["penalty"] == 100
    assert first["research_payload_checksum"] == payload["checksum"]
    _model, source, snapshot, _ = serving_fixture()
    result = ModelBundle.from_dict(first).predict(source, snapshot)
    assert result["probability_radiant"] is None
    assert result["reason"] == "prospective_holdout_pending"


def test_research_and_live_score_parity_and_no_postmatch_inputs():
    model, source, snapshot, research = serving_fixture()
    result = model.predict(source, snapshot)
    assert result["prediction_status"] == "AVAILABLE"
    assert result["probability_radiant"] == pytest.approx(
        linear_probability_v2(research, source, snapshot), abs=1e-14
    )
    changed = deepcopy(source)
    changed.update(radiant_win=True, final_duration=99999, final_score=[100, 0])
    changed["data"]["players"].reverse()
    assert model.predict(changed, snapshot) == result
    no_offset = model.to_dict()
    no_offset["use_prior_offset"] = False
    no_offset_model = ModelBundle.from_dict(resign(no_offset))
    research["use_prior_offset"] = False
    assert no_offset_model.predict(source, snapshot)["probability_radiant"] == pytest.approx(
        linear_probability_v2(research, source, snapshot), abs=1e-14
    )


@pytest.mark.parametrize(
    "change,reason",
    [
        ({"source_match_id": "1"}, "known_training_outcome"),
        ({"source_match_id": "101"}, "known_completed_outcome"),
        ({"source_match_id": "0"}, "missing_positive_match_id"),
        ({"game_time_s": 2401}, "unsupported_clock_phase"),
        ({"game_time_s": float("nan")}, "unsupported_clock_phase"),
        ({"patch_id": "60"}, "unknown_or_incompatible_patch"),
        ({"quality": {"calendar_hash": "d" * 64}}, "calendar_contract_mismatch"),
        ({"binding_created_at": iso(CUTOFF + 10)}, "meta_published_after_binding"),
    ],
)
def test_v2_retains_live_admission_guards(change, reason):
    model, source, snapshot, _ = serving_fixture()
    source.update(change)
    result = model.predict(source, snapshot)
    assert result["probability_radiant"] is None
    assert result["reason"] == reason


def test_v2_rejects_reconstructed_meta_target_meta_and_unknown_roster():
    model, source, snapshot, _ = serving_fixture()
    changed = deepcopy(snapshot)
    changed["availability_mode"] = "reconstructed"
    assert model.predict(source, resign_meta(changed))["reason"] == "reconstructed_meta_not_live"
    changed = deepcopy(snapshot)
    changed["member_match_id_hashes"][0] = canonical_hash("500")
    assert model.predict(source, resign_meta(changed))["reason"] == "target_in_meta"
    assert model.predict(source)["reason"] == "meta_unavailable"
    source["data"]["players"][0]["hero_id"] = 999
    assert model.predict(source, snapshot)["reason"] == "unknown_hero"


@pytest.mark.parametrize(
    "change,message",
    [
        (lambda b: b["scaler"]["scale"].__setitem__(0, 2.0), "identity scaler"),
        (lambda b: b.__setitem__("use_prior_offset", 1), "boolean prior offset"),
        (lambda b: b["coefficients"].pop(), "dimensions"),
        (lambda b: b["calibration"].__setitem__("slope", -1.0), "negative v2"),
        (lambda b: b["feature_order"].reverse(), "feature order"),
        (
            lambda b: b["calibration_match_id_hashes"].append(canonical_hash("99999")),
            "calibration outcome exclusions",
        ),
    ],
)
def test_v2_loader_rejects_unsafe_contract_variations(change, message):
    payload, report = research_fixture()
    bundle = bundle_v2_from_research(payload, report, CALENDAR)
    change(bundle)
    with pytest.raises(ValueError, match=message):
        ModelBundle.from_dict(resign(bundle))


def test_converter_requires_exact_research_report_and_checksum():
    payload, report = research_fixture()
    payload["intercept"] += 0.1
    with pytest.raises(ValueError, match="research checksum"):
        bundle_v2_from_research(payload, report, CALENDAR)
    payload, report = research_fixture()
    report["protocol_hash"] = "e" * 64
    with pytest.raises(ValueError, match="identity mismatch"):
        bundle_v2_from_research(payload, report, CALENDAR)


def test_realistic_identity_manifest_over_one_mb_loads_with_bounded_cap(tmp_path):
    payload, report = research_fixture()
    payload["known_outcome_match_id_hashes"] = [canonical_hash(str(i)) for i in range(1, 20001)]
    payload["checksum"] = canonical_hash({k: v for k, v in payload.items() if k != "checksum"})
    bundle = bundle_v2_from_research(payload, report, CALENDAR)
    path = tmp_path / "model.json"
    path.write_text(json.dumps(bundle))
    assert 1_000_000 < path.stat().st_size < MAX_MODEL_BUNDLE_BYTES
    assert ModelBundle.from_path(path).to_dict() == bundle
    # Sparse oversized file: the bounded reader rejects before parsing JSON.
    with path.open("wb") as handle:
        handle.truncate(MAX_MODEL_BUNDLE_BYTES + 1)
    with pytest.raises(ValueError, match="maximum size"):
        ModelBundle.from_path(path)
