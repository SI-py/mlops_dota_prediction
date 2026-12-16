import copy

import pytest

from dotapulse.features import build_meta_snapshot, feature_vector, row_observation
from dotapulse.features_v2 import feature_vector_v2, linear_probability_v2
from dotapulse.research import (
    CANDIDATES,
    fit_linear,
    make_examples_v2,
    paired_comparison,
    predict_linear,
    validate_protocol,
)


def row(mid, start, win=True):
    return {
        "match_id": str(mid),
        "start_time": start,
        "estimated_end_at": start + 2401,
        "outcome_available_at": start + 2401,
        "first_observed_at": start + 2401,
        "radiant_heroes": list(range(1, 6)),
        "dire_heroes": list(range(6, 11)),
        "radiant_win": win,
        "patch_id": "61",
    }


def test_causal_sweep_shared_transform_and_future_exclusion():
    vocabulary = list(range(1, 11))
    past = row(1, 1000)
    target = row(2, 100000, False)
    future = row(3, 200000)
    examples = make_examples_v2([target], [past, target, future], vocabulary)
    changed = copy.deepcopy(future)
    changed["radiant_win"] = False
    assert examples == make_examples_v2([target], [past, target, changed], vocabulary)
    assert sum(e["weight"] for e in examples) == pytest.approx(1)
    for e in examples:
        snapshot = build_meta_snapshot(
            [past, target, future],
            target["start_time"] + e["binding_game_time_s"],
            "61",
            availability_mode="reconstructed",
            exclude_match_id="2",
        )
        observation = row_observation(target, e["game_time_s"])
        assert e["meta_matches"] == 1
        assert list(e["x"]) == feature_vector_v2(observation, snapshot, vocabulary)
        assert list(e["x_v1"]) == feature_vector(observation, snapshot, vocabulary)


def test_fitted_json_matches_shared_python_scorer():
    vocabulary = list(range(1, 11))
    rows = [row(i, 1000 + i * 30000, i % 3 == 0) for i in range(1, 8)]
    examples = make_examples_v2(rows, rows, vocabulary)
    payload = fit_linear(examples, CANDIDATES[2], vocabulary)
    probabilities = predict_linear(payload, examples)
    by_id = {r["match_id"]: r for r in rows}
    for e, p in zip(examples, probabilities, strict=True):
        target = by_id[e["match_id"]]
        snapshot = build_meta_snapshot(
            rows,
            target["start_time"] + e["binding_game_time_s"],
            "61",
            availability_mode="reconstructed",
            exclude_match_id=e["match_id"],
        )
        assert linear_probability_v2(
            payload, row_observation(target, e["game_time_s"]), snapshot
        ) == pytest.approx(p, abs=1e-14)


def test_prospective_protocol_must_precede_holdout():
    protocol = {
        "schema_version": 1,
        "candidates": list(CANDIDATES),
        "locked_at": "2026-12-09T20:00:00+00:00",
        "holdout_start": "2026-12-10T00:00:00+00:00",
        "folds": [
            {
                "calibration_start": "2026-12-01T00:00:00+00:00",
                "validation_start": "2026-12-03T00:00:00+00:00",
                "validation_end": "2026-12-05T00:00:00+00:00",
            }
        ],
    }
    validate_protocol(protocol)
    protocol["holdout_start"] = "2026-12-09T19:00:00+00:00"
    with pytest.raises(ValueError, match="after protocol lock"):
        validate_protocol(protocol)


def test_day_blocks_do_not_treat_minutes_as_independent():
    examples = make_examples_v2([row(1, 1000), row(2, 100000, False)], [], list(range(1, 11)))
    comparison = paired_comparison(
        examples, [0.6 if e["y"] else 0.4 for e in examples], [0.5] * len(examples)
    )
    assert comparison["calendar_days"] == 2
    assert comparison["improvement_logloss"] > 0
    assert comparison["day_block_bootstrap_ci95"][0] > 0


def test_compact_roster_reuse_and_sparse_matrix_are_exact_float64():
    import numpy as np

    from dotapulse.research import CompactFeatures, feature_matrix

    vocabulary = list(range(1, 11))
    target = row(2, 100000, False)
    examples = make_examples_v2([target], [row(1, 1000), target], vocabulary)
    first = examples[0]["x"]
    assert isinstance(first, CompactFeatures)
    assert all(e["x"].indices is first.indices and e["x"].values is first.values for e in examples)
    matrix = feature_matrix(examples)
    assert matrix.format == "csr"
    assert matrix.dtype == np.float64
    assert np.array_equal(matrix.toarray(), np.array([list(e["x"]) for e in examples]))
    assert np.array_equal(
        matrix[:, [0, 10, 20, 21]].toarray(),
        np.array([list(e["x"]) for e in examples])[:, [0, 10, 20, 21]],
    )


def test_final_baselines_are_frozen_for_future_replay(tmp_path):
    from dotapulse.features import timestamp
    from dotapulse.research import metrics, run

    base = timestamp("2026-01-01T00:00:00+00:00")
    rows = [row(i + 1, base + i * 600, i % 3 == 0) for i in range(1000)]
    protocol = {
        "schema_version": 1,
        "candidates": list(CANDIDATES),
        "locked_at": "2026-02-01T00:00:00+00:00",
        "holdout_start": "2026-02-02T00:00:00+00:00",
        "folds": [
            {
                "name": "synthetic_selection",
                "calibration_start": "2026-01-03T00:00:00+00:00",
                "validation_start": "2026-01-05T00:00:00+00:00",
                "validation_end": "2026-01-06T00:00:00+00:00",
            }
        ],
        "confirmation_fold": {
            "name": "synthetic_confirmation",
            "calibration_start": "2026-01-04T00:00:00+00:00",
            "validation_start": "2026-01-06T00:00:00+00:00",
            "validation_end": "2026-01-07T00:00:00+00:00",
        },
    }
    report = run(rows, protocol, tmp_path)
    frozen = report["frozen_baselines"]
    assert frozen["fit_fold"] == protocol["confirmation_fold"]
    assert frozen["clock_only"]["spec"]["offset"] is False
    assert frozen["clock_only"]["spec"]["kind"] == "clock"
    validation_start = timestamp(protocol["confirmation_fold"]["validation_start"])
    validation_end = timestamp(protocol["confirmation_fold"]["validation_end"])
    targets = [r for r in rows if validation_start <= r["start_time"] < validation_end]
    examples = make_examples_v2(targets, rows, list(range(1, 11)))
    for name in ("clock_only", "causal_hero_meta"):
        replay = metrics(examples, predict_linear(frozen[name], examples))
        assert replay["logloss"] == pytest.approx(
            report["final_development_validation"]["metrics"][name]["logloss"], abs=1e-14
        )
    assert frozen["training_constant"]["probability_radiant"] == pytest.approx(
        report["final_development_validation"]["metrics"]["training_constant"]["mean_prediction"],
        abs=1e-14,
    )
    assert report["holdout_scored"] is False
