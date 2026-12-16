"""Bounded, development-only forward experiments with safe JSON linear exports.

A protocol must be frozen before fitting and explicitly names calendar cutoffs.
Future holdout labels are excluded from all examples and are NEVER evaluated by
this module. HistGradientBoosting is a single diagnostic challenger; production
promotion remains a separate operation with independent holdout requirements.
"""

from __future__ import annotations

import argparse
import heapq
import json
import math
from array import array
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path

from .contracts import canonical_hash
from .features import available_at, feature_vector, row_observation, timestamp
from .features_v2 import (
    CONTRACT_V2,
    causal_prior_offset,
    feature_order_v2,
    feature_vector_v2,
)
from .training import atomic_json, frozen_bundle_probabilities, normalize_rows

SEED = 20261209
# A bounded recipe, not a Cartesian grid. Baselines never compete for release.
CANDIDATES = (
    {"name": "raw_roster_ridge_005", "kind": "roster", "C": 0.005, "offset": False},
    {"name": "raw_roster_ridge_02", "kind": "roster", "C": 0.02, "offset": False},
    {"name": "prior_roster_residual", "kind": "roster", "C": 0.005, "offset": True},
    {"name": "prior_roster_meta_residual", "kind": "roster_meta", "C": 0.005, "offset": True},
    {"name": "side_specific_ridge", "kind": "side_specific", "C": 0.005, "offset": True},
    {"name": "histogram_challenger", "kind": "histogram", "C": None, "offset": False},
)


@dataclass(frozen=True, slots=True)
class CompactFeatures:
    """Float64-equivalent sequence with a shared sparse integer roster prefix.

    One immutable prefix is reused by all nine sampled states of a match; only
    two/six causal meta and clock scalars are stored per state. Serving continues
    to use the ordinary pure-Python list transform.
    """

    prefix_size: int
    indices: array
    values: array
    tail: tuple

    def __len__(self):
        return self.prefix_size + len(self.tail)

    def __iter__(self):
        prefix = [0.0] * self.prefix_size
        for index, value in zip(self.indices, self.values, strict=True):
            prefix[index] = float(value)
        yield from prefix
        yield from self.tail

    def __getitem__(self, index):
        if isinstance(index, slice):
            return list(self)[index]
        if index < 0:
            index += len(self)
        if not 0 <= index < len(self):
            raise IndexError(index)
        if index >= self.prefix_size:
            return self.tail[index - self.prefix_size]
        for column, value in zip(self.indices, self.values, strict=True):
            if column == index:
                return float(value)
        return 0.0


def feature_matrix(items):
    """Build CSR directly from compact float64 features, without a dense copy."""
    import numpy as np
    from scipy.sparse import csr_matrix

    if not items:
        raise ValueError("cannot build an empty feature matrix")
    first = items[0]["x"]
    if not isinstance(first, CompactFeatures):
        return csr_matrix(np.asarray([e["x"] for e in items], dtype=np.float64))
    roster_width = len(first.indices)
    width = roster_width + len(first.tail)
    indices = np.empty((len(items), width), dtype=np.int32)
    values = np.empty((len(items), width), dtype=np.float64)
    indices[:, roster_width:] = np.arange(first.prefix_size, len(first), dtype=np.int32)
    for i, example in enumerate(items):
        vector = example["x"]
        indices[i, :roster_width] = vector.indices
        values[i, :roster_width] = vector.values
        values[i, roster_width:] = vector.tail
    indptr = np.arange(0, len(items) * width + 1, width, dtype=np.int32)
    return csr_matrix((values.ravel(), indices.ravel(), indptr), shape=(len(items), len(first)))


def make_examples_v2(rows, history, vocabulary):
    """Forward sweep, same patch, 28 days, end+6h availability; pinned per binding."""
    events = sorted(
        (max(available_at(r, "reconstructed"), r["estimated_end_at"] + 1e-6), r["match_id"], r)
        for r in history
    )
    requests = sorted(
        (r["start_time"] + b, r["match_id"], b, r)
        for r in rows
        for b in (0, 600, 1200)
        if b < r["estimated_end_at"] - r["start_time"]
    )
    states, active, expiry, examples = {}, {}, [], []
    cursor = 0
    roster_cache = {}
    h = len(vocabulary)

    def empty():
        return {
            "aggregate": {"matches": 0, "radiant_wins": 0},
            "heroes": {},
            "alpha": 50,
            "min_support": 20,
        }

    def update(row, delta):
        state = states.setdefault(row.get("patch_id"), empty())
        state["aggregate"]["matches"] += delta
        state["aggregate"]["radiant_wins"] += delta * int(row["radiant_win"])
        for side, won in (
            ("radiant_heroes", row["radiant_win"]),
            ("dire_heroes", not row["radiant_win"]),
        ):
            for hero in row[side]:
                value = state["heroes"].setdefault(str(hero), {"games": 0, "wins": 0})
                value["games"] += delta
                value["wins"] += delta * int(won)

    for cutoff, mid, binding, row in requests:
        while cursor < len(events) and events[cursor][0] <= cutoff:
            _, eid, event = events[cursor]
            cursor += 1
            if event["estimated_end_at"] < cutoff - 28 * 86400:
                continue
            update(event, 1)
            active[eid] = event
            heapq.heappush(expiry, (event["estimated_end_at"], eid))
        while expiry and expiry[0][0] < cutoff - 28 * 86400:
            _, eid = heapq.heappop(expiry)
            update(active.pop(eid), -1)
        if mid in active:
            raise ValueError("target outcome entered meta")
        snapshot = states.get(row.get("patch_id"), empty())
        observation = row_observation(row, binding)
        v2 = feature_vector_v2(observation, snapshot, vocabulary)
        v1 = feature_vector(observation, snapshot, vocabulary)
        if mid not in roster_cache:
            indices = array("H", (i for i in range(h) if v1[i]))
            values = array("b", (int(v1[i]) for i in indices))
            indices_v2 = array("H", list(indices) + [i + h for i in indices])
            values_v2 = array("b", list(values) + [1] * len(indices))
            roster_cache[mid] = (indices, values, indices_v2, values_v2)
        indices, values, indices_v2, values_v2 = roster_cache[mid]
        offset = causal_prior_offset(snapshot)
        for clock in (binding, binding + 600, binding + 1200):
            if clock >= row["estimated_end_at"] - row["start_time"]:
                continue
            clock_feature = min(math.floor(clock / 60), 120) / 60
            examples.append(
                {
                    "match_id": mid,
                    "y": int(row["radiant_win"]),
                    "x": CompactFeatures(2 * h, indices_v2, values_v2, (v2[-2], clock_feature)),
                    "x_v1": CompactFeatures(h, indices, values, (clock_feature, *v1[h + 1 :])),
                    "offset": offset,
                    "meta_matches": snapshot["aggregate"]["matches"],
                    "binding_game_time_s": binding,
                    "game_time_s": clock,
                    "start_time": row["start_time"],
                    "patch_id": row.get("patch_id"),
                }
            )
    counts = Counter(e["match_id"] for e in examples)
    for e in examples:
        e["weight"] = 1 / counts[e["match_id"]]
    return examples


def metrics(items, probabilities):
    import numpy as np
    from sklearn.metrics import roc_auc_score

    if not items:
        return None
    p = np.clip(probabilities, 1e-12, 1 - 1e-12)
    y = np.array([e["y"] for e in items])
    w = np.array([e["weight"] for e in items])
    losses = -y * np.log(p) - (1 - y) * np.log(1 - p)
    phases = {}
    for phase in sorted({e["game_time_s"] // 600 * 10 for e in items}):
        indexes = [i for i, e in enumerate(items) if e["game_time_s"] // 600 * 10 == phase]
        # Within a phase, duplicate bindings still give each match total weight 1.
        phase_counts = Counter(items[i]["match_id"] for i in indexes)
        weights = [1 / phase_counts[items[i]["match_id"]] for i in indexes]
        phases[str(phase)] = {
            "matches": len(phase_counts),
            "logloss": float(np.average(losses[indexes], weights=weights)),
            "brier": float(np.average((p[indexes] - y[indexes]) ** 2, weights=weights)),
        }
    bins = []
    for lower in range(10):
        ix = (p >= lower / 10) & (p < (lower + 1) / 10)
        if ix.any():
            bins.append(
                {
                    "lower": lower / 10,
                    "weight": float(w[ix].sum()),
                    "prediction": float(np.average(p[ix], weights=w[ix])),
                    "observed": float(np.average(y[ix], weights=w[ix])),
                }
            )
    return {
        "matches": len({e["match_id"] for e in items}),
        "examples": len(items),
        "logloss": float(np.average(losses, weights=w)),
        "brier": float(np.average((p - y) ** 2, weights=w)),
        "auc": float(roc_auc_score(y, p, sample_weight=w)) if len(set(y)) == 2 else None,
        "mean_prediction": float(np.average(p, weights=w)),
        "observed_rate": float(np.average(y, weights=w)),
        "phases": phases,
        "time_zero": phases.get("0"),
        "reliability": bins,
    }


def paired_comparison(items, candidate, baseline):
    """Paired bootstrap over whole matches and UTC calendar days, never minute rows."""
    from datetime import UTC, datetime

    import numpy as np

    by_match, days = defaultdict(list), {}
    for e, c, b in zip(items, candidate, baseline, strict=True):
        y = e["y"]
        c, b = min(1 - 1e-12, max(1e-12, float(c))), min(1 - 1e-12, max(1e-12, float(b)))
        by_match[e["match_id"]].append(
            -y * math.log(b)
            - (1 - y) * math.log(1 - b)
            + y * math.log(c)
            + (1 - y) * math.log(1 - c)
        )
        days[e["match_id"]] = datetime.fromtimestamp(e["start_time"], UTC).date().isoformat()
    deltas = {mid: float(np.mean(values)) for mid, values in by_match.items()}
    groups = defaultdict(list)
    for mid, delta in deltas.items():
        groups[days[mid]].append(delta)
    rng = np.random.default_rng(SEED)
    values = np.array(list(deltas.values()))
    match_boot = [float(rng.choice(values, len(values)).mean()) for _ in range(500)]
    day_values = list(groups.values())
    day_boot = []
    if len(day_values) >= 2:
        for _ in range(500):
            selected = rng.integers(0, len(day_values), len(day_values))
            joined = [value for i in selected for value in day_values[i]]
            day_boot.append(float(np.mean(joined)))
    return {
        "improvement_logloss": float(values.mean()),
        "match_bootstrap_ci95": np.quantile(match_boot, [0.025, 0.975]).tolist(),
        "day_block_bootstrap_ci95": np.quantile(day_boot, [0.025, 0.975]).tolist()
        if day_boot
        else None,
        "calendar_days": len(groups),
        "days": {day: float(np.mean(v)) for day, v in groups.items()},
        "positive_values_favor_candidate": True,
    }


def fit_linear(items, spec, vocabulary, matrix=None):
    import numpy as np
    from scipy.optimize import minimize
    from scipy.sparse import csr_matrix, hstack
    from scipy.special import expit

    h = len(vocabulary)
    columns = {
        "roster": list(range(h)),
        "roster_meta": list(range(h)) + [2 * h],
        "side_specific": list(range(2 * h)),
        "meta": [2 * h],
        "clock": [2 * h + 1],
    }[spec["kind"]]
    matrix = feature_matrix(items) if matrix is None else matrix
    x = hstack([csr_matrix(np.ones((len(items), 1))), matrix[:, columns]], format="csr")
    y, w = np.array([e["y"] for e in items]), np.array([e["weight"] for e in items])
    offset = np.array([e["offset"] if spec["offset"] else 0 for e in items])
    # Penalize all residual coefficients; no fitted intercept drift with an offset.
    penalty = np.full(x.shape[1], 1 / spec["C"])
    penalty[0] = 100 if spec["offset"] else 0

    def objective(beta):
        score = offset + x @ beta
        return (
            np.sum(w * (np.logaddexp(0, score) - y * score)) + 0.5 * np.sum(penalty * beta**2),
            x.T @ (w * (expit(score) - y)) + penalty * beta,
        )

    result = minimize(
        objective,
        np.zeros(x.shape[1]),
        jac=True,
        method="L-BFGS-B",
        options={"maxiter": 500, "ftol": 1e-10},
    )
    if not result.success:
        raise ValueError(f"optimizer failed: {result.message}")
    coefficients = np.zeros(2 * h + 2)
    coefficients[columns] = result.x[1:]
    return {
        "schema_version": 1,
        "feature_contract": CONTRACT_V2,
        "feature_order": feature_order_v2(vocabulary),
        "vocabulary": vocabulary,
        "coefficients": coefficients.tolist(),
        "intercept": float(result.x[0]),
        "use_prior_offset": spec["offset"],
        "calibration": {"slope": 1.0, "intercept": 0.0},
        "spec": spec,
    }


def predict_linear(payload, items, matrix=None):
    import numpy as np
    from scipy.special import expit

    matrix = feature_matrix(items) if matrix is None else matrix
    score = matrix @ np.array(payload["coefficients"]) + payload["intercept"]
    if payload["use_prior_offset"]:
        score += np.array([e["offset"] for e in items])
    return expit(score * payload["calibration"]["slope"] + payload["calibration"]["intercept"])


def calibrate(payload, calibration, matrix=None):
    """Regularize Platt correction toward identity; separate chronological matches."""
    import numpy as np
    from scipy.optimize import minimize
    from scipy.special import expit, logit

    if len({e["match_id"] for e in calibration}) < 100:
        return {
            **payload,
            "calibration": {"slope": 1.0, "intercept": 0.0, "reason": "insufficient_support"},
        }
    score = logit(np.clip(predict_linear(payload, calibration, matrix), 1e-6, 1 - 1e-6))
    y, w = np.array([e["y"] for e in calibration]), np.array([e["weight"] for e in calibration])

    def objective(beta):
        z = score * beta[0] + beta[1]
        delta = beta - np.array([1.0, 0.0])
        residual = w * (expit(z) - y)
        return (
            np.sum(w * (np.logaddexp(0, z) - y * z)) + 50 * np.dot(delta, delta),
            np.array([np.sum(residual * score), np.sum(residual)]) + 100 * delta,
        )

    result = minimize(
        objective, [1.0, 0.0], jac=True, method="L-BFGS-B", bounds=[(0, None), (None, None)]
    )
    if not result.success:
        raise ValueError("calibration optimizer failed")
    return {
        **payload,
        "calibration": {
            "slope": float(result.x[0]),
            "intercept": float(result.x[1]),
            "kind": "identity_regularized_platt",
            "penalty": 100,
        },
    }


def validate_protocol(protocol):
    if protocol.get("schema_version") != 1 or protocol.get("candidates") != list(CANDIDATES):
        raise ValueError("unsupported research protocol/candidate set")
    if protocol.get("preregistration_checksum") and protocol[
        "preregistration_checksum"
    ] != canonical_hash({k: v for k, v in protocol.items() if k != "preregistration_checksum"}):
        raise ValueError("preregistration checksum mismatch")
    locked = timestamp(protocol["locked_at"])
    holdout = timestamp(protocol["holdout_start"])
    if holdout < locked:
        raise ValueError("future holdout must begin after protocol lock")
    if not protocol.get("folds"):
        raise ValueError("explicit dated folds required")
    for fold in protocol["folds"] + (
        [protocol.get("confirmation_fold", protocol.get("final_validation"))]
        if protocol.get("confirmation_fold", protocol.get("final_validation"))
        else []
    ):
        cal, val, end = [
            timestamp(fold[k]) for k in ("calibration_start", "validation_start", "validation_end")
        ]
        if not cal < val < end <= holdout:
            raise ValueError("invalid fold chronology")
    if protocol.get("confirmation_fold", protocol.get("final_validation")):
        final_start = timestamp(
            protocol.get("confirmation_fold", protocol.get("final_validation"))["validation_start"]
        )
        if any(timestamp(f["validation_end"]) > final_start for f in protocol["folds"]):
            raise ValueError("selection folds overlap final validation")
    return holdout


def run(rows, protocol, output, previous=None, active_prior=None):
    import numpy as np
    from scipy.special import expit
    from sklearn.ensemble import HistGradientBoostingClassifier
    from threadpoolctl import threadpool_limits

    holdout = validate_protocol(protocol)
    rows = normalize_rows(rows)
    target_start = timestamp(protocol.get("target_start", 0))
    development_start = timestamp(protocol.get("development_start", 0))
    development_end = min(holdout, timestamp(protocol.get("development_end", holdout)))
    development = [
        r
        for r in rows
        if development_start <= r["start_time"] < development_end
        and available_at(r, "reconstructed") < holdout
        and (protocol.get("patch_id") is None or r.get("patch_id") == protocol["patch_id"])
    ]
    excluded_outcomes = set()
    for bundle in (previous, active_prior):
        if bundle:
            excluded_outcomes.update(bundle.get("known_outcome_match_id_hashes", []))
            excluded_outcomes.update(bundle.get("training_match_id_hashes", []))
    targets = [
        r
        for r in development
        if r["start_time"] >= target_start
        and canonical_hash(r["match_id"]) not in excluded_outcomes
    ]
    common_vocab = None
    for bundle in (previous, active_prior):
        if bundle:
            known = set(bundle["domain"]["known_hero_ids"])
            common_vocab = known if common_vocab is None else common_vocab & known
    if not development:
        raise ValueError("no eligible development rows")
    earliest_cal = min(timestamp(f["calibration_start"]) for f in protocol["folds"])
    vocabulary = sorted(
        {
            h
            for r in targets
            if available_at(r, "reconstructed") + 21600 < earliest_cal
            for h in r["radiant_heroes"] + r["dire_heroes"]
        }
    )
    compatible = [
        r
        for r in targets
        if set(r["radiant_heroes"] + r["dire_heroes"]).issubset(vocabulary)
        and (
            common_vocab is None
            or set(r["radiant_heroes"] + r["dire_heroes"]).issubset(common_vocab)
        )
    ]
    examples = make_examples_v2(compatible, development, vocabulary)
    report = {
        "protocol_hash": canonical_hash(protocol),
        "dataset_hash": canonical_hash(rows),
        "status": "DEVELOPMENT_ONLY_NOT_PROMOTED",
        "quality_claim_permitted": False,
        "holdout_scored": False,
        "future_rows_excluded": len(rows) - len(development),
        "excluded_unknown_or_comparator_unsupported_matches": len(targets) - len(compatible),
        "excluded_warmup_matches": sum(r["start_time"] < target_start for r in development),
        "excluded_comparator_known_outcome_matches": sum(
            r["start_time"] >= target_start and canonical_hash(r["match_id"]) in excluded_outcomes
            for r in development
        ),
        "target_start": target_start,
        "common_comparison_policy": "exclude_union_all_comparator_known_outcomes_and_unsupported_rosters",
        "prospective_holdout_status": "PENDING_NOT_SCORED",
        "folds": [],
        "threads": 2,
    }
    all_scores = defaultdict(list)
    fitted = {}
    with threadpool_limits(limits=2):
        folds = [(f, False) for f in protocol["folds"]]
        if protocol.get("confirmation_fold", protocol.get("final_validation")):
            folds.append(
                (protocol.get("confirmation_fold", protocol.get("final_validation")), True)
            )
        for fold, is_final in folds:
            candidate_specs = list(CANDIDATES)
            if is_final:
                scores = {
                    name: sum(n * loss for n, loss in values) / sum(n for n, _ in values)
                    for name, values in all_scores.items()
                }
                selected = min(scores, key=scores.get)
                selected_linear = min(
                    (spec["name"] for spec in CANDIDATES if spec["kind"] != "histogram"),
                    key=scores.get,
                )
                candidate_specs = [
                    spec for spec in CANDIDATES if spec["name"] in {selected, selected_linear}
                ]
            cal_start, val_start, val_end = [
                timestamp(fold[k])
                for k in ("calibration_start", "validation_start", "validation_end")
            ]
            train_ids = {
                r["match_id"]
                for r in compatible
                if available_at(r, "reconstructed") + 21600 < cal_start
            }
            cal_ids = {
                r["match_id"]
                for r in compatible
                if r["start_time"] >= cal_start
                and available_at(r, "reconstructed") + 21600 < val_start
            }
            val_ids = {r["match_id"] for r in compatible if val_start <= r["start_time"] < val_end}
            train, cal, val = [
                [e for e in examples if e["match_id"] in ids]
                for ids in (train_ids, cal_ids, val_ids)
            ]
            if min(len(train_ids), len(cal_ids), len(val_ids)) < 100:
                raise ValueError("insufficient distinct matches in a dated fold")
            train_matrix, cal_matrix, val_matrix = [
                feature_matrix(items) for items in (train, cal, val)
            ]
            weights = np.array([e["weight"] for e in train])
            labels = np.array([e["y"] for e in train])
            constant = float((np.dot(weights, labels) + 1) / (weights.sum() + 2))
            predictions = {
                "training_constant": np.full(len(val), constant),
                "causal_side_prior": expit([e["offset"] for e in val]),
            }
            if active_prior:
                predictions["exact_active_prior"] = np.full(
                    len(val), active_prior["probability_radiant"]
                )
            baseline_specs = [
                {"name": "clock_only", "kind": "clock", "C": 0.1, "offset": False},
                {"name": "causal_hero_meta", "kind": "meta", "C": 1.0, "offset": True},
            ]
            details = {}
            for spec in candidate_specs + baseline_specs:
                if spec["kind"] == "histogram":
                    # No clock or support proxies: one fixed nonlinear draft challenger.
                    columns = list(range(len(vocabulary))) + [2 * len(vocabulary)]
                    clf = HistGradientBoostingClassifier(
                        max_iter=100,
                        max_leaf_nodes=7,
                        min_samples_leaf=100,
                        learning_rate=0.05,
                        l2_regularization=10,
                        early_stopping=False,
                        random_state=SEED,
                    )
                    clf.fit(train_matrix[:, columns].toarray(), labels, sample_weight=weights)
                    pred = clf.predict_proba(val_matrix[:, columns].toarray())[:, 1]
                    details[spec["name"]] = {
                        "export": "diagnostic_only_no_serving_export",
                        "calibration": "identity_predeclared",
                    }
                else:
                    payload = calibrate(
                        fit_linear(train, spec, vocabulary, train_matrix), cal, cal_matrix
                    )
                    pred = predict_linear(payload, val, val_matrix)
                    details[spec["name"]] = {
                        "calibration": payload["calibration"],
                        "train": metrics(train, predict_linear(payload, train, train_matrix)),
                        "calibration_partition": metrics(
                            cal, predict_linear(payload, cal, cal_matrix)
                        ),
                    }
                    fitted[spec["name"]] = payload
                predictions[spec["name"]] = pred
            if previous:
                # Common roster admission has already excluded unsupported heroes.
                # Heroes in the old vocabulary absent from this fit get exact zeros.
                old_vocab = previous["domain"]["known_hero_ids"]
                index = {h: i for i, h in enumerate(vocabulary)}
                old_examples = [
                    {
                        **e,
                        "x": [e["x_v1"][index[h]] if h in index else 0.0 for h in old_vocab]
                        + list(e["x_v1"][len(vocabulary) :]),
                    }
                    for e in val
                ]
                predictions["previous_draft"] = frozen_bundle_probabilities(previous, old_examples)
            fold_result = {
                "name": fold.get("name"),
                "cutoffs": fold,
                "counts": {
                    "train": len(train_ids),
                    "calibration": len(cal_ids),
                    "validation": len(val_ids),
                },
                "metrics": {name: metrics(val, p) for name, p in predictions.items()},
                "details": details,
                "comparisons": {},
            }
            for spec in candidate_specs:
                name = spec["name"]
                if not is_final:
                    all_scores[name].append((len(val_ids), fold_result["metrics"][name]["logloss"]))
                fold_result["comparisons"][name] = {
                    baseline: paired_comparison(val, predictions[name], predictions[baseline])
                    for baseline in (
                        "training_constant",
                        "causal_side_prior",
                        "clock_only",
                        "causal_hero_meta",
                        "exact_active_prior",
                        "previous_draft",
                    )
                    if baseline in predictions
                }
            if is_final:
                fold_result["used_for_selection"] = False
                report["final_development_validation"] = fold_result
            else:
                fold_result["used_for_selection"] = True
                report["folds"].append(fold_result)
            del train_matrix, cal_matrix, val_matrix
    report["selection_scores"] = {
        name: sum(n * loss for n, loss in values) / sum(n for n, _ in values)
        for name, values in all_scores.items()
    }
    winner = min(report["selection_scores"], key=report["selection_scores"].get)
    report["development_winner"] = winner
    # Always preserve the best linear candidate for review; do not silently claim
    # a linear fallback won when the nonlinear diagnostic challenger scored best.
    linear = min(fitted, key=lambda name: report["selection_scores"].get(name, float("inf")))
    payload = fitted[linear]
    # Preserve the actual final-fold baselines for a future, independent replay.
    # Their coefficients/calibration must never be refitted on holdout outcomes.
    report["frozen_baselines"] = {
        "schema_version": 1,
        "fit_fold": fold,
        "training_matches": len(train_ids),
        "calibration_matches": len(cal_ids),
        "training_manifest_hash": canonical_hash(sorted(canonical_hash(mid) for mid in train_ids)),
        "calibration_manifest_hash": canonical_hash(sorted(canonical_hash(mid) for mid in cal_ids)),
        "identity_manifest_source": "candidate_v2.json",
        "training_constant": {
            "model_kind": "frozen_training_constant",
            "probability_radiant": constant,
            "alpha": 1,
            "beta": 1,
        },
        "clock_only": fitted["clock_only"],
        "causal_hero_meta": fitted["causal_hero_meta"],
        "causal_side_prior": {
            "formula": "(pinned_meta.radiant_wins+1)/(pinned_meta.matches+2)",
            "policy_id": "META_AS_OF_BINDING_V1",
            "window_days": 28,
            "alpha": 1,
            "beta": 1,
        },
        "previous_draft": {
            "release_id": previous.get("release_id"),
            "checksum": previous.get("checksum"),
        }
        if previous
        else None,
        "exact_active_prior": {
            "release_id": active_prior.get("release_id"),
            "checksum": active_prior.get("checksum"),
            "probability_radiant": active_prior["probability_radiant"],
        }
        if active_prior
        else None,
    }
    payload.update(
        {
            "status": "RESEARCH_ONLY_BLOCKED",
            "protocol_hash": report["protocol_hash"],
            "dataset_hash": report["dataset_hash"],
            "selected_name": linear,
            "training_match_id_hashes": sorted(canonical_hash(mid) for mid in train_ids),
            "calibration_match_id_hashes": sorted(canonical_hash(mid) for mid in cal_ids),
            "aggregate": {
                "matches": len(train_ids),
                "radiant_wins": sum(
                    r["radiant_win"] for r in compatible if r["match_id"] in train_ids
                ),
            },
            "meta_recipe": {
                "policy_id": "META_AS_OF_BINDING_V1",
                "window_days": 28,
                "alpha": 50,
                "min_support": 20,
                "availability": "reconstructed_end_plus_6h",
            },
            "supported_clock_s": [0, 2400],
            "fit_fold": fold,
            "quality_claim_permitted": False,
            "known_outcome_match_id_hashes": sorted(canonical_hash(r["match_id"]) for r in rows),
        }
    )
    payload["checksum"] = canonical_hash(payload)
    report["exported_linear_candidate"] = linear
    output = Path(output)
    atomic_json(output / "protocol.json", protocol)
    atomic_json(output / "research_report.json", report)
    atomic_json(output / "candidate_v2.json", payload)
    return report


def log_research_mlflow(output, tracking_uri):
    """Log aggregate research evidence and safe JSON only; never raw match rows.

    This is candidate audit, not model-registry promotion or alias movement.
    Reuses a locally recorded successful tracking result on retries.
    """
    import mlflow

    output = Path(output)
    report = json.loads((output / "research_report.json").read_text())
    if report.get("tracking", {}).get("status") == "LOGGED_RESEARCH_ONLY":
        return report["tracking"]
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment("DotaPulseResearchV2")
    run_ids = {}
    with mlflow.start_run(run_name="stage3-" + report["protocol_hash"][:12]) as parent:
        mlflow.log_params(
            {
                "protocol_hash": report["protocol_hash"],
                "dataset_hash": report["dataset_hash"],
                "threads": 2,
                "selected": report["development_winner"],
            }
        )
        mlflow.set_tags(
            {
                "quality_claim_permitted": "false",
                "promotion": "blocked",
                "prospective_holdout": "pending_not_scored",
                "artifact_format": "safe_json_no_pickle",
                "raw_data_uploaded": "false",
            }
        )
        for name in ("protocol.json", "research_report.json", "candidate_v2.json"):
            mlflow.log_artifact(str(output / name), artifact_path="evidence")
        for spec in CANDIDATES:
            with mlflow.start_run(run_name=spec["name"], nested=True) as child:
                mlflow.log_params({key: value for key, value in spec.items() if value is not None})
                mlflow.log_metric("selection_logloss", report["selection_scores"][spec["name"]])
                for fold in report["folds"]:
                    values = fold["metrics"][spec["name"]]
                    mlflow.log_metrics(
                        {
                            f"{fold['name']}_{key}": values[key]
                            for key in ("logloss", "brier", "matches")
                        }
                    )
                confirmation = (
                    report.get("final_development_validation", {})
                    .get("metrics", {})
                    .get(spec["name"])
                )
                if confirmation:
                    mlflow.log_metrics(
                        {
                            f"confirmation_{key}": confirmation[key]
                            for key in ("logloss", "brier", "matches")
                        }
                    )
                run_ids[spec["name"]] = child.info.run_id
        tracking = {
            "status": "LOGGED_RESEARCH_ONLY",
            "parent_run_id": parent.info.run_id,
            "candidate_run_ids": run_ids,
            "registry_promoted": False,
            "tracking_uri_hash": canonical_hash(tracking_uri),
        }
    report["tracking"] = tracking
    atomic_json(output / "research_report.json", report)
    return tracking


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("dataset", "protocol", "output"):
        parser.add_argument("--" + field, required=True)
    parser.add_argument("--previous")
    parser.add_argument("--active-prior")
    parser.add_argument("--tracking-uri")
    args = parser.parse_args()
    read = lambda p: json.loads(Path(p).read_text()) if p else None
    report = run(
        read(args.dataset),
        read(args.protocol),
        args.output,
        read(args.previous),
        read(args.active_prior),
    )
    if args.tracking_uri:
        report["tracking"] = log_research_mlflow(args.output, args.tracking_uri)
    print(
        json.dumps(
            {
                key: report[key]
                for key in ("status", "development_winner", "selection_scores", "holdout_scored")
            }
        )
    )


if __name__ == "__main__":
    main()
