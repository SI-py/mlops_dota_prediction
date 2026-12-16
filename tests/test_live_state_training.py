"""Safe label extraction and deterministic, match-balanced experimental fitting."""

import json
from copy import deepcopy

import pytest
from test_live_state import training_rows

from dotapulse.live_state_training import fit, row_metadata, select_safe_rows

CALENDAR = {"patches": [{"patch_id": "61", "start_time": 1795037287}]}


def row():
    return {
        "row_id": "row1",
        "source_match_id": "123",
        "reserved_stage3_window": "outside",
        "features": {
            "game_time_s": 600,
            "radiant_score": 3,
            "dire_score": 2,
            "score_diff": 1,
            "score_total": 5,
        },
        "provenance": {
            "source_updated_at": "2026-12-09T20:00:00+00:00",
            "evidence_id": "proof",
            "evidence_source_hash": "hash",
            "outcome_available_at": "2026-12-10T01:00:00+00:00",
            "evidence_available_at": "2026-12-10T01:00:00+00:00",
        },
        "label": {"radiant_win": True},
    }


def evidence():
    return {
        "proof": {
            "start_time": 1796845800,
            "source_match_id": "123",
            "source_hash": "hash",
            "available_at": "2026-12-10T01:00:00+00:00",
        }
    }


def test_reserved_label_is_not_decoded_even_if_malformed():
    value = row()
    value["reserved_stage3_window"] = "reserved"
    text = json.dumps([value]).replace(
        '{"radiant_win": true}', "{THIS_PROTECTED_LABEL_MUST_NOT_BE_PARSED}"
    )
    metadata = list(row_metadata(text))
    assert "label" not in metadata[0][0]
    result, rejected = select_safe_rows(text, {}, "2026-12-10T02:00:00+00:00", CALENDAR)
    assert result == []
    assert rejected == {"protected_or_unknown_window": 1}


def test_safe_label_is_decoded_only_after_time_and_evidence_gates():
    value = row()
    selected, rejected = select_safe_rows(
        json.dumps([value]), evidence(), "2026-12-10T02:00:00+00:00", CALENDAR
    )
    assert len(selected) == 1 and selected[0]["radiant_win"] is True
    assert selected[0]["sample_weight"] == 1 and rejected == {}
    bad = deepcopy(value)
    bad["provenance"]["source_updated_at"] = "2026-12-10T00:01:00+00:00"
    text = json.dumps([bad]).replace('{"radiant_win": true}', "{DO_NOT_DECODE}")
    assert select_safe_rows(text, evidence(), "2026-12-10T02:00:00+00:00", CALENDAR)[0] == []
    missing = select_safe_rows(json.dumps([value]), {}, "2026-12-10T02:00:00+00:00", CALENDAR)
    assert missing[1] == {"missing_start_proof": 1}


def test_label_available_cutoff_and_zero_missing_scores():
    value = row()
    value["features"].update(radiant_score=0, dire_score=0, score_diff=0, score_total=0)
    assert (
        select_safe_rows(json.dumps([value]), evidence(), "2026-12-10T02:00:00+00:00", CALENDAR)[0][
            0
        ]["score_feature"]
        == 0
    )
    with pytest.raises(ValueError):
        select_safe_rows(json.dumps([value]), evidence(), "2026-12-10T00:00:00+00:00", CALENDAR)
    value["features"]["radiant_score"] = None
    with pytest.raises(ValueError):
        select_safe_rows(json.dumps([value]), evidence(), "2026-12-10T02:00:00+00:00", CALENDAR)


def test_actual_fit_reproducible_match_balanced_and_not_clock_only():
    rows = training_rows()
    coeff, counts, _ = fit(rows)
    assert counts == {"matches": 18, "radiant_wins": 9}
    assert coeff[1] > 0
    duplicated = [{**r, "sample_weight": 0.5} for r in rows for _ in range(2)]
    repeated = fit(duplicated)[0]
    assert repeated == pytest.approx(coeff, abs=1e-12)
    assert fit(list(reversed(rows)))[0] == pytest.approx(coeff, abs=1e-12)
    with pytest.raises(ValueError, match="support"):
        fit(rows[:10])
    with pytest.raises(ValueError, match="weights"):
        fit([{**r, "sample_weight": 2} for r in rows])
    with pytest.raises(ValueError, match="positive learned"):
        fit([{**r, "score_feature": 0} for r in rows])


def make_prepared(directory):
    """Synthetic sealed directory for release-control integration tests only."""
    import hashlib

    from dotapulse.audit import atomic_json
    from dotapulse.contracts import canonical_hash
    from dotapulse.live_state import GATE, RECIPE
    from dotapulse.live_state_training import fit_bundle, signed

    directory.mkdir(parents=True, exist_ok=True)
    rows = [
        {
            **r,
            "row_id": str(i),
            "game_time_s": 600,
            "source_updated_at": "2026-12-09T20:00:00+00:00",
            "match_start_time": "2026-12-09T19:50:00+00:00",
            "label_available_at": "2026-12-10T01:00:00+00:00",
        }
        for i, r in enumerate(training_rows())
    ]
    calendar = json.loads(__import__("pathlib").Path("artifacts/patch_calendar.json").read_text())
    protocol = {
        "schema_version": 1,
        "training_recipe": RECIPE,
        "training_as_of": "2026-12-10T02:00:00+00:00",
        "protected_protocol_checksum": "a" * 64,
        "train_source_before": "2026-12-10T00:00:00+00:00",
        "train_match_start_before": "2026-12-10T00:00:00+00:00",
        "future_evaluation_start": "2026-12-13T00:00:00+00:00",
        "quality_claim_permitted": False,
        "out_of_sample_evaluation_performed": False,
        "source_ready_checksum": "b" * 64,
        "source_dataset_id": "c" * 64,
        "calendar_hash": calendar["calendar_hash"],
    }
    atomic_json(directory / "safe_rows.json", rows)
    provenance = {
        "source_ready_checksum": "b" * 64,
        "source_snapshot_sha256": "d" * 64,
        "source_dataset_id": "c" * 64,
        "safe_rows_sha256": hashlib.sha256((directory / "safe_rows.json").read_bytes()).hexdigest(),
        "protocol_checksum": canonical_hash(protocol),
        "legacy_admission": "verified_decision_upper_bound",
        "training_patch_policy": "major_calendar_from_confirmed_start_legacy_pin_unknown",
        "rejected_rows": {},
    }
    model = fit_bundle(rows, provenance, calendar["calendar_hash"])
    report = {
        "schema_version": 1,
        "release_id": model["release_id"],
        "model_kind": model["model_kind"],
        "status": "EXPERIMENTAL",
        "rows": len(rows),
        "independent_matches": 18,
        "aggregate": model["aggregate"],
        "coefficients": model["coefficients"],
        "training_recipe": RECIPE,
        "training_provenance": provenance,
        "training_provenance_hash": canonical_hash(provenance),
        "serving_gate": GATE,
        "holdout_evaluated": False,
        "quality_claim_permitted": False,
        "out_of_sample_evaluation_performed": False,
        "future_evaluation_start": protocol["future_evaluation_start"],
    }
    for name, value in [
        ("model.json", model),
        ("report.json", signed(report)),
        ("protocol.json", signed(protocol)),
        ("provenance.json", signed(provenance)),
    ]:
        atomic_json(directory / name, value)
    atomic_json(
        directory / "READY.json",
        signed(
            {
                "release_id": model["release_id"],
                "files": {
                    name: hashlib.sha256((directory / name).read_bytes()).hexdigest()
                    for name in [
                        "model.json",
                        "report.json",
                        "protocol.json",
                        "provenance.json",
                        "safe_rows.json",
                    ]
                },
            }
        ),
    )
    return directory


def test_exact_refit_verification_rejects_resigned_weight_change(tmp_path):
    import hashlib

    from dotapulse.audit import atomic_json
    from dotapulse.contracts import canonical_hash
    from dotapulse.live_state_training import signed, verify_prepared

    directory = make_prepared(tmp_path)
    model, report = verify_prepared(directory)
    assert model["release_id"] == report["release_id"]
    model = {k: v for k, v in model.items() if k not in ("checksum", "release_id")}
    model["coefficients"][1] += 0.1
    model["release_id"] = "live-state-" + canonical_hash(model)
    atomic_json(directory / "model.json", signed(model))
    ready = json.loads((directory / "READY.json").read_text())
    ready.pop("checksum")
    ready["release_id"] = model["release_id"]
    ready["files"]["model.json"] = hashlib.sha256(
        (directory / "model.json").read_bytes()
    ).hexdigest()
    atomic_json(directory / "READY.json", signed(ready))
    with pytest.raises(ValueError, match="exact reviewed fit"):
        verify_prepared(directory)


def test_duplicate_metadata_key_rejected_before_decode():
    with pytest.raises(ValueError, match="duplicate"):
        list(
            row_metadata(
                '[{"reserved_stage3_window":"outside","reserved_stage3_window":"reserved","label":{DONT_READ}}]'
            )
        )


def test_non_opendota_adapter_excluded_before_label_decode():
    value = row()
    value["provenance"].update(source_provider="steam", source_adapter="steam_realtime_v1")
    text = json.dumps([value]).replace('{"radiant_win": true}', "{DO_NOT_DECODE}")
    assert select_safe_rows(text, evidence(), "2026-12-10T02:00:00+00:00", CALENDAR) == (
        [],
        {"unsupported_source_adapter": 1},
    )
