"""Bounded development-only ablations; the already opened test is never tuned on.

Uses previous split/vocabulary and preserves one weight per match. Writes aggregate
results only. This diagnostic is deliberately separate from release/registry code.
"""

from __future__ import annotations

import argparse
import json
from collections import Counter
from pathlib import Path

import numpy as np
from scipy.optimize import minimize
from scipy.special import expit, logit
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler
from threadpoolctl import threadpool_limits

from dotapulse.features import available_at
from dotapulse.training import (
    atomic_json,
    frozen_bundle_probabilities,
    make_partition_examples,
    normalize_rows,
)


def metric(items, p):
    p = np.clip(p, 1e-12, 1 - 1e-12)
    y = np.array([e["y"] for e in items])
    w = np.array([e["weight"] for e in items])
    return {
        "matches": len({e["match_id"] for e in items}),
        "logloss": float(np.average(-y * np.log(p) - (1 - y) * np.log(1 - p), weights=w)),
        "brier": float(np.average((p - y) ** 2, weights=w)),
        "mean_prediction": float(np.average(p, weights=w)),
        "observed_rate": float(np.average(y, weights=w)),
        "prediction_std": float(
            np.sqrt(np.average((p - np.average(p, weights=w)) ** 2, weights=w))
        ),
    }


def arrays(items):
    return (
        np.array([e["x"] for e in items]),
        np.array([e["y"] for e in items]),
        np.array([e["weight"] for e in items]),
    )


def fit_predict(train, targets, spec, heroes):
    x, y, w = arrays(train)
    xs = [arrays(items)[0] for items in targets]
    kind = spec["kind"]
    if kind == "prior_offset_meta":
        # Fixed causal side prior plus one shared, regularized hero-meta residual.
        z = x[:, heroes + 1 : heroes + 2] * 10
        offset = logit(np.clip(x[:, -1], 1e-6, 1 - 1e-6))

        def objective(beta):
            score = offset + z @ beta
            loss = np.sum(w * (np.logaddexp(0, score) - y * score)) + np.dot(beta, beta) / (
                2 * spec["C"]
            )
            grad = z.T @ (w * (expit(score) - y)) + beta / spec["C"]
            return loss, grad

        fit = minimize(objective, np.zeros(1), jac=True, method="L-BFGS-B")
        if not fit.success:
            raise RuntimeError(fit.message)
        predict = lambda a: expit(
            logit(np.clip(a[:, -1], 1e-6, 1 - 1e-6)) + a[:, heroes + 1 : heroes + 2] * 10 @ fit.x
        )
        return [predict(a) for a in xs], {"coefficients": fit.x.tolist()}
    if kind == "roster_raw":
        columns = list(range(heroes))
    elif kind == "meta_standardized":
        columns = [heroes + 1, heroes + 5]
    elif kind == "no_clock_standardized":
        columns = list(range(heroes)) + list(range(heroes + 1, heroes + 6))
    else:
        columns = list(range(heroes + 6))
    x = x[:, columns]
    xs = [a[:, columns] for a in xs]
    if kind != "roster_raw":
        scaler = StandardScaler().fit(x, sample_weight=w)
        x = scaler.transform(x)
        xs = [scaler.transform(a) for a in xs]
    model = LogisticRegression(C=spec["C"], solver="lbfgs", max_iter=500, random_state=20261209)
    model.fit(x, y, sample_weight=w)
    return [model.predict_proba(a)[:, 1] for a in xs], {
        "coefficient_norm": float(np.linalg.norm(model.coef_))
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--previous", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    previous = Path(args.previous)
    model = json.loads((previous / "candidate_model.json").read_text())
    split = json.loads((previous / "split_manifest.json").read_text())
    rows = normalize_rows(json.loads(Path(args.dataset).read_text()))
    vocabulary = model["domain"]["known_hero_ids"]
    compatible = [
        r for r in rows if set(r["radiant_heroes"] + r["dire_heroes"]).issubset(vocabulary)
    ]
    examples = make_partition_examples(compatible, rows, vocabulary, model["calendar_hash"], split)
    # The test is open historically; only its ORIGINAL frozen model is rescored.
    old = {
        key: {
            "frozen_previous": metric(items, frozen_bundle_probabilities(model, items)),
            "causal_prior": metric(items, [e["baseline"] for e in items]),
        }
        for key, items in examples.items()
    }
    train_ids = set(split["match_ids"]["train"])
    training_rows = [r for r in rows if r["match_id"] in train_ids]
    folds = []
    for fraction in (0.6, 0.8):
        boundary = training_rows[int(len(training_rows) * fraction)]["start_time"]
        upper = (
            training_rows[min(len(training_rows) - 1, int(len(training_rows) * (fraction + 0.2)))][
                "start_time"
            ]
            if fraction < 0.8
            else float("inf")
        )
        fit_ids = {
            r["match_id"]
            for r in training_rows
            if available_at(r, "reconstructed") + 21600 < boundary
        }
        eval_ids = {r["match_id"] for r in training_rows if boundary <= r["start_time"] < upper}
        folds.append(
            (
                [e for e in examples["train"] if e["match_id"] in fit_ids],
                [e for e in examples["train"] if e["match_id"] in eval_ids],
            )
        )
    specs = [{"kind": "full_standardized", "C": c} for c in (0.001, 0.01, 0.1)]
    specs += [{"kind": "roster_raw", "C": c} for c in (0.01, 0.1, 1)]
    specs += [{"kind": "meta_standardized", "C": c} for c in (0.01, 0.1)]
    specs += [{"kind": "prior_offset_meta", "C": c} for c in (0.1, 1)]
    specs += [{"kind": "no_clock_standardized", "C": 0.01}]
    search = []
    with threadpool_limits(limits=2):
        for spec in specs:
            results = []
            for fit, evaluate in folds:
                predictions, details = fit_predict(fit, [evaluate], spec, len(vocabulary))
                results.append(
                    {
                        "candidate": metric(evaluate, predictions[0]),
                        "causal_prior": metric(evaluate, [e["baseline"] for e in evaluate]),
                        "fit_matches": len({e["match_id"] for e in fit}),
                        **details,
                    }
                )
            loss = np.average(
                [r["candidate"]["logloss"] for r in results],
                weights=[r["candidate"]["matches"] for r in results],
            )
            search.append({"spec": spec, "folds": results, "selection_logloss": float(loss)})
        selected = min(search, key=lambda a: a["selection_logloss"])["spec"]
        development = []
        for spec in specs:
            predictions, details = fit_predict(
                examples["train"],
                [examples[k] for k in ("train", "calibration", "validation")],
                spec,
                len(vocabulary),
            )
            development.append(
                {
                    "spec": spec,
                    "metrics": {
                        k: metric(examples[k], p)
                        for k, p in zip(("train", "calibration", "validation"), predictions)
                    },
                    **details,
                }
            )
    support = Counter(h for r in training_rows for h in r["radiant_heroes"] + r["dire_heroes"])
    raw_coef = np.array(model["coefficients"]) / np.array(model["scaler"]["scale"])
    report = {
        "purpose": "diagnostic; old test open; no quality claim or promotion",
        "selection": "two forward train folds, 6h availability purge; no calibration/validation/test selection",
        "test_candidate_evaluation": False,
        "frozen_original": old,
        "search": search,
        "selected": selected,
        "development_ablations": development,
        "training_support": {
            "heroes": len(vocabulary),
            "min": min(support.values()),
            "quantiles": np.quantile(list(support.values()), [0.1, 0.5, 0.9]).tolist(),
        },
        "original_calibration": model["calibration"],
        "original_raw_coefficients": dict(zip(model["feature_order"], raw_coef.tolist())),
        "patch_counts": dict(Counter(r.get("patch_id") for r in rows)),
        "sample_weight_totals": {k: sum(e["weight"] for e in es) for k, es in examples.items()},
        "threads": 2,
    }
    atomic_json(Path(args.output), report)
    print(
        json.dumps(
            {
                "selected": selected,
                "search": [{"spec": s["spec"], "loss": s["selection_logloss"]} for s in search],
                "development": development,
            }
        )
    )


if __name__ == "__main__":
    main()
