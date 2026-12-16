"""Bounded chronological draft/meta training; export safe JSON, never auto-promote.

Usage: python -m dotapulse.training --dataset rows.json --output artifacts/candidate
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import time
from collections import defaultdict
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from .contracts import canonical_hash
from .features import (
    CONTRACT,
    META_RECIPE,
    available_at,
    build_meta_snapshot,
    feature_order,
    feature_vector,
    row_observation,
)

SEED = 20261209
SPLITS = ("train", "calibration", "validation", "test")


def atomic_json(path: Path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, sort_keys=True, indent=2, allow_nan=False))
    temporary.replace(path)


def normalize_rows(rows: list[dict]) -> list[dict]:
    unique = {}
    for item in rows:
        row = dict(item)
        mid = row.get("match_id")
        if not isinstance(mid, str) or not mid.isdigit() or int(mid) <= 0:
            raise ValueError("positive string match_id required")
        if type(row.get("radiant_win")) is not bool:
            raise ValueError("boolean target required")
        for field in ("start_time", "estimated_end_at"):
            if type(row.get(field)) not in (int, float) or not math.isfinite(row[field]):
                raise ValueError("finite match times required")
        if row["estimated_end_at"] <= row["start_time"]:
            raise ValueError("invalid duration")
        roster = row.get("radiant_heroes", []) + row.get("dire_heroes", [])
        if (
            len(row.get("radiant_heroes", [])) != 5
            or len(row.get("dire_heroes", [])) != 5
            or len(set(roster)) != 10
            or any(type(h) is not int or h <= 0 for h in roster)
        ):
            raise ValueError("valid distinct 5v5 roster required")
        if row.get("game_mode", 22) != 22 or row.get("lobby_type", 7) != 7:
            raise ValueError("unsupported cohort")
        available_at(row, "actual")
        if mid in unique and unique[mid] != row:
            raise ValueError("conflicting revisions must be resolved before training")
        unique[mid] = row
    return sorted(unique.values(), key=lambda r: (r["start_time"], r["match_id"]))


def chronological_split(rows: list[dict]) -> dict:
    rows = sorted(rows, key=lambda r: (r["start_time"], r["match_id"]))
    if len(rows) < 4:
        raise ValueError("at least four unique matches required")
    boundaries = [
        rows[min(len(rows) - 1, int(len(rows) * q))]["start_time"] for q in (0.60, 0.70, 0.85)
    ]
    partitions = {key: [] for key in SPLITS}
    purged = {key: [] for key in SPLITS}
    for row in rows:
        index = sum(row["start_time"] >= boundary for boundary in boundaries)
        key = SPLITS[index]
        if index < 3 and available_at(row, "reconstructed") + 21600 >= boundaries[index]:
            purged[key].append(row["match_id"])
        else:
            partitions[key].append(row["match_id"])
    return {
        "policy": "chronological_whole_match_60_10_15_15_6h_availability_purge_v1",
        "boundaries": boundaries,
        "match_ids": partitions,
        "purged_ids": purged,
        "availability_mode": "reconstructed",
        "assumed_outcome_lag_s": 21600,
        "purge_s": 21600,
        "test_frozen_before_tuning": True,
    }


def make_examples(
    rows: list[dict],
    vocabulary: list[int],
    calendar_hash: str,
    lag_s: int = 21600,
    history_rows: list[dict] | None = None,
) -> list[dict]:
    import heapq

    # One forward event sweep: O(N log N + sampled rows * hero vocabulary), no
    # quadratic rebuild of every historical snapshot. Counts are never fitted
    # on future rows; each trajectory uses a single binding-time aggregate.
    history = rows if history_rows is None else history_rows
    events = sorted(
        (
            max(available_at(r, "reconstructed", lag_s), r["estimated_end_at"] + 1e-6),
            r["match_id"],
            r,
        )
        for r in history
    )
    requests = sorted(
        (r["start_time"] + binding, r["match_id"], binding, r)
        for r in rows
        for binding in (0, 600, 1200)
        if binding < r["estimated_end_at"] - r["start_time"]
    )
    states = {}
    active = {}
    expiry = []
    cursor = 0
    examples = []

    def update(row, delta):
        patch = row.get("patch_id")
        state = states.setdefault(
            patch,
            {
                "aggregate": {"matches": 0, "radiant_wins": 0},
                "heroes": {},
                "alpha": 50,
                "min_support": 20,
            },
        )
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
            _, event_mid, event = events[cursor]
            cursor += 1
            if event["estimated_end_at"] < cutoff - 28 * 86400:
                continue
            update(event, 1)
            active[event_mid] = event
            heapq.heappush(expiry, (event["estimated_end_at"], event_mid))
        while expiry and expiry[0][0] < cutoff - 28 * 86400:
            _, expired_mid = heapq.heappop(expiry)
            update(active.pop(expired_mid), -1)
        if mid in active:
            raise ValueError("target outcome entered binding meta")
        snapshot = states.get(
            row.get("patch_id"),
            {
                "aggregate": {"matches": 0, "radiant_wins": 0},
                "heroes": {},
                "alpha": 50,
                "min_support": 20,
            },
        )
        duration = row["estimated_end_at"] - row["start_time"]
        for clock in (binding, binding + 600, binding + 1200):
            if clock >= duration:
                continue
            examples.append(
                {
                    "match_id": mid,
                    "y": int(row["radiant_win"]),
                    "x": feature_vector(row_observation(row, clock), snapshot, vocabulary),
                    "baseline": (snapshot["aggregate"]["radiant_wins"] + 1)
                    / (snapshot["aggregate"]["matches"] + 2),
                    "binding_game_time_s": binding,
                    "game_time_s": clock,
                    "meta_cutoff": cutoff,
                    "patch_id": row.get("patch_id"),
                }
            )
    counts = defaultdict(int)
    for item in examples:
        counts[item["match_id"]] += 1
    for item in examples:
        item["weight"] = 1 / counts[item["match_id"]]
    return examples


def final_test_history(rows: list[dict], split: dict) -> list[dict]:
    """Freeze the outcome pool before final test starts, excluding every test ID."""
    test_ids = set(split["match_ids"]["test"])
    cutoff = split["boundaries"][2]
    return [
        r
        for r in rows
        if r["match_id"] not in test_ids
        and r["estimated_end_at"] < cutoff
        and available_at(r, "reconstructed") <= cutoff
    ]


def make_partition_examples(
    target_rows: list[dict],
    history_rows: list[dict],
    vocabulary: list[int],
    calendar_hash: str,
    split: dict,
) -> dict:
    """Causal train/cal/validation; final test uses a predeclared frozen history pool."""
    ids = {key: set(values) for key, values in split["match_ids"].items()}
    # Test outcomes cannot enter any development feature, even for an unusual
    # long-running target that crosses a partition boundary.
    development_history = [r for r in history_rows if r["match_id"] not in ids["test"]]
    development = make_examples(
        [r for r in target_rows if r["match_id"] not in ids["test"]],
        vocabulary,
        calendar_hash,
        history_rows=development_history,
    )
    partitions = {
        key: [e for e in development if e["match_id"] in ids[key]]
        for key in ("train", "calibration", "validation")
    }
    partitions["test"] = make_examples(
        [r for r in target_rows if r["match_id"] in ids["test"]],
        vocabulary,
        calendar_hash,
        history_rows=final_test_history(history_rows, split),
    )
    return partitions


def sigmoid(value):
    import numpy as np

    return 1 / (1 + np.exp(-np.clip(value, -40, 40)))


def frozen_bundle_probabilities(payload: dict, examples: list[dict]) -> list[float]:
    """Score explicit retrospective features with frozen fitted parameters.

    This is not online inference: known-outcome exclusion is performed on common
    evaluation match groups, while each feature uses reconstructed causal meta.
    """
    if payload["model_kind"] == "cohort_prior_no_meta_v1":
        return [payload["probability_radiant"]] * len(examples)
    if payload["model_kind"] == "live_score_logistic_v1":
        raise ValueError("live-state comparison requires original live snapshots")
    coefficients = payload["coefficients"]
    scaler, calibration = payload["scaler"], payload["calibration"]
    probabilities = []
    for example in examples:
        score = payload["intercept"] + sum(
            c * ((x - m) / scale)
            for c, x, m, scale in zip(
                coefficients, example["x"], scaler["mean"], scaler["scale"], strict=True
            )
        )
        score = max(-40, min(40, score * calibration["slope"] + calibration["intercept"]))
        probabilities.append(1 / (1 + math.exp(-score)))
    return probabilities


def metrics(examples: list[dict], probabilities) -> dict | None:
    import numpy as np

    if not examples:
        return None
    by_match = defaultdict(list)
    phases = defaultdict(list)
    reliability = defaultdict(list)
    for item, probability in zip(examples, probabilities, strict=True):
        p = min(1 - 1e-12, max(1e-12, float(probability)))
        y = item["y"]
        loss = -(y * math.log(p) + (1 - y) * math.log(1 - p))
        by_match[item["match_id"]].append((loss, (p - y) ** 2))
        phases[str(item["game_time_s"] // 600 * 10)].append((loss, item["match_id"]))
        reliability[min(9, int(p * 10))].append((p, y, item["weight"]))
    means = np.array([np.mean(values, axis=0) for values in by_match.values()])
    rng = np.random.default_rng(SEED)
    boot = np.array(
        [means[rng.integers(0, len(means), len(means))].mean(axis=0) for _ in range(300)]
    )
    return {
        "matches": len(means),
        "examples": len(examples),
        "logloss": float(means[:, 0].mean()),
        "brier": float(means[:, 1].mean()),
        "logloss_ci95": np.quantile(boot[:, 0], [0.025, 0.975]).tolist(),
        "brier_ci95": np.quantile(boot[:, 1], [0.025, 0.975]).tolist(),
        "minute_weighted_logloss": float(
            np.mean([v[0] for values in by_match.values() for v in values])
        ),
        "phase_minutes": {
            phase: {
                "examples": len(values),
                "matches": len({m for _, m in values}),
                "logloss": float(np.mean([loss for loss, _ in values])),
            }
            for phase, values in phases.items()
        },
        "reliability": [
            {
                "bin": key,
                "weight": sum(w for _, _, w in values),
                "mean_probability": sum(p * w for p, _, w in values) / sum(w for _, _, w in values),
                "observed_rate": sum(y * w for _, y, w in values) / sum(w for _, _, w in values),
            }
            for key, values in sorted(reliability.items())
        ],
    }


ARTIFACT_FILES = (
    "baseline_model.json",
    "candidate_model.json",
    "meta_snapshot.json",
    "feature_contract.json",
    "meta_recipe.json",
    "split_manifest.json",
    "training_report.json",
)


def training_environment_fingerprint(lock_path: Path | None = None) -> dict:
    """Record the installed numerical runtime, not merely declared dependencies."""
    import platform
    from importlib.metadata import version

    lock_path = lock_path or Path(__file__).resolve().parents[2] / "requirements-pipeline.lock"
    return {
        "python_version": platform.python_version(),
        "python_implementation": platform.python_implementation(),
        "system": platform.system(),
        "machine": platform.machine(),
        "packages": {
            name: version(distribution)
            for name, distribution in (
                ("numpy", "numpy"),
                ("sklearn", "scikit-learn"),
                ("scipy", "scipy"),
            )
        },
        "pipeline_lock_sha256": hashlib.sha256(lock_path.read_bytes()).hexdigest()
        if lock_path.is_file()
        else None,
    }


def training_job_identity(rows: list[dict], calendar, champion, tracking_uri) -> dict:
    source_dir = Path(__file__).parent
    return {
        "input_rows_hash": canonical_hash(rows),
        "environment": training_environment_fingerprint(),
        "calendar_input_hash": canonical_hash(calendar),
        "champion_hash": canonical_hash(champion),
        "source_hashes": {
            name: hashlib.sha256((source_dir / name).read_bytes()).hexdigest()
            for name in ("training.py", "features.py", "model.py", "contracts.py")
        },
        "config": {
            "seed": SEED,
            "threads": 2,
            "C_candidates": [0.1, 1.0, 10.0],
            "meta_recipe": META_RECIPE,
            "binding_times_s": [0, 600, 1200],
            "purge_s": 21600,
            "split_fractions": [0.6, 0.1, 0.15, 0.15],
        },
        # Never persist a URI that might contain credentials.
        "tracking_uri_hash": canonical_hash(tracking_uri),
    }


def validate_completed_run(output_dir: Path, *, require_tracking: bool = False) -> dict:
    """Verify the complete READY manifest before reuse or release publication.

    Return the verified report, or raise ValueError for missing/inconsistent artifacts.
    Publication must additionally check the active champion and promotion policy.
    """
    output_dir = Path(output_dir)
    try:
        ready_path = output_dir / "READY.json"
        if ready_path.is_symlink():
            raise ValueError("READY must be a regular artifact")
        ready = json.loads(ready_path.read_text())
        if ready.get("checksum") != canonical_hash(
            {k: v for k, v in ready.items() if k != "checksum"}
        ):
            raise ValueError("READY checksum mismatch")
        hashes = ready.get("artifact_hashes", {})
        if set(hashes) != set(ARTIFACT_FILES):
            raise ValueError("READY artifact allowlist mismatch")
        for name in ARTIFACT_FILES:
            path = output_dir / name
            if path.is_symlink() or hashlib.sha256(path.read_bytes()).hexdigest() != hashes[name]:
                raise ValueError(f"completed artifact hash mismatch: {name}")
        report = json.loads((output_dir / "training_report.json").read_text())
        job_key = ready.get("job_key")
        if (
            report.get("job_key") != job_key
            or canonical_hash(report.get("job_identity")) != job_key
            or report.get("status") != "CANDIDATE_TRAINED_NOT_PROMOTED"
            or canonical_hash(report) != ready.get("report_hash")
        ):
            raise ValueError("completed report identity mismatch")
        tracking = report.get("tracking", {})
        if require_tracking and (
            tracking.get("status") != "registered_candidate"
            or not tracking.get("version")
            or set(tracking.get("runs", {})) != {"baseline", "candidate"}
        ):
            raise ValueError("completed candidate lacks registry evidence")
        from .features import validate_meta_snapshot
        from .model import ModelBundle

        model = ModelBundle.from_path(output_dir / "candidate_model.json")
        meta = validate_meta_snapshot(json.loads((output_dir / "meta_snapshot.json").read_text()))
        split = json.loads((output_dir / "split_manifest.json").read_text())
        if (
            model.release_id != ready.get("release_id")
            or model.release_id != report.get("release_id")
            or model.payload.get("training_job_key") != job_key
            or model.to_dict()["checksum"] != ready.get("model_checksum")
            or meta["snapshot_id"] != ready.get("meta_snapshot_id")
            or canonical_hash(split) != ready.get("split_hash")
        ):
            raise ValueError("completed model/meta/split binding mismatch")
        return report
    except (OSError, TypeError, KeyError, AttributeError) as error:
        raise ValueError("incomplete training artifact set") from error


def reuse_completed_run(output_dir: Path, job_key: str, tracking_required: bool) -> dict | None:
    try:
        report = validate_completed_run(output_dir, require_tracking=tracking_required)
        return report if report["job_key"] == job_key else None
    except ValueError:
        return None


@contextmanager
def training_lock(database_url: str | None = None):
    """Nonblocking, session-scoped PG training lock; session close always releases it.

    No database URL keeps standalone offline CLI usage available. Programmatic
    callers can use this context around input reads and train() when sharing output.
    """
    database_url = database_url or os.environ.get("DOTAPULSE_DATABASE_URL")
    if not database_url:
        yield
        return
    import psycopg

    connection = psycopg.connect(
        database_url, autocommit=True, connect_timeout=5, options="-c statement_timeout=5000"
    )
    try:
        acquired = connection.execute("SELECT pg_try_advisory_lock(%s)", (81025,)).fetchone()[0]
        if not acquired:
            raise RuntimeError("another training job holds PostgreSQL advisory lock 81025")
        yield
    finally:
        # Closing the dedicated session releases the advisory lock even after a
        # fit/registration exception, without a second network round trip.
        connection.close()


def train(
    rows: list[dict],
    output_dir: Path,
    tracking_uri: str | None = None,
    calendar: list[dict] | dict | None = None,
    champion: dict | None = None,
) -> dict:
    # Bound native math libraries even when the caller did not set its service limits.
    os.environ.setdefault("OMP_NUM_THREADS", "2")
    os.environ.setdefault("OPENBLAS_NUM_THREADS", "2")
    import numpy as np
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler
    from threadpoolctl import threadpool_limits

    started = time.monotonic()
    output_dir = Path(output_dir)
    rows = normalize_rows(rows)
    calendar_hash = (
        calendar.get("calendar_hash", canonical_hash(calendar))
        if isinstance(calendar, dict)
        else canonical_hash(calendar or [])
    )
    if champion is None:
        champion_path = Path(__file__).resolve().parents[2] / "artifacts/bootstrap_model.json"
        if champion_path.exists():
            champion = json.loads(champion_path.read_text())
    job_identity = training_job_identity(rows, calendar, champion, tracking_uri)
    job_key = canonical_hash(job_identity)
    completed = reuse_completed_run(output_dir, job_key, bool(tracking_uri))
    if completed is not None:
        return completed
    (output_dir / "READY.json").unlink(missing_ok=True)
    corrected_excluded = sum(bool(r.get("is_corrected")) for r in rows)
    rows = [r for r in rows if not r.get("is_corrected")]
    split = chronological_split(rows)
    split["dataset_hash"] = canonical_hash(rows)
    frozen_history = final_test_history(rows, split)
    split["final_test_meta_policy"] = {
        "id": "FROZEN_PRETEST_HISTORY_NO_TEST_OUTCOMES_V1",
        "history_available_before": split["boundaries"][2],
        "history_matches": len(frozen_history),
        "history_hash": canonical_hash(frozen_history),
        "test_outcomes_permitted": False,
        "window_policy": "fixed pretest outcome pool; ordinary 28-day expiry at each binding",
        "availability_mode": "reconstructed",
    }
    split["validation_meta_policy"] = "causal_prequential_binding_time_v1"
    atomic_json(output_dir / "split_manifest.json", split)  # Freeze test IDs before any fit.
    champion_model = None
    champion_exclusions = set()
    if champion is not None:
        from .model import ModelBundle

        champion_model = ModelBundle.from_dict(champion)
        if champion_model.model_kind == CONTRACT and (
            champion_model.payload["calendar_hash"] != calendar_hash
            or champion_model.payload["meta_recipe"] != META_RECIPE
        ):
            raise ValueError(
                "draft champion calendar/meta recipe incompatible with retrospective evaluation"
            )
        champion_exclusions = set(
            champion_model.payload.get(
                "known_outcome_match_id_hashes", champion_model.payload["training_match_id_hashes"]
            )
        )
    ids = {key: set(values) for key, values in split["match_ids"].items()}
    development_history = [r for r in rows if r["match_id"] not in ids["test"]]
    training_rows = [r for r in rows if r["match_id"] in ids["train"]]
    if len(training_rows) < 2 or len({r["radiant_win"] for r in training_rows}) < 2:
        report = {
            "status": "NOT_TRAINABLE",
            "reason": "insufficient_purged_training_classes",
            "split": split,
            "counts": {k: len(v) for k, v in ids.items()},
            "quality_claim_permitted": False,
            "metrics": None,
        }
        (output_dir / "candidate_model.json").unlink(missing_ok=True)
        atomic_json(output_dir / "training_report.json", report)
        return report
    vocabulary = sorted({h for r in training_rows for h in r["radiant_heroes"] + r["dire_heroes"]})
    compatible = [
        r for r in rows if set(r["radiant_heroes"] + r["dire_heroes"]).issubset(vocabulary)
    ]
    partitions = make_partition_examples(compatible, rows, vocabulary, calendar_hash, split)

    def arrays(items):
        return (
            np.array([e["x"] for e in items]),
            np.array([e["y"] for e in items]),
            np.array([e["weight"] for e in items]),
        )

    def fit(items, c):
        x, y, weights = arrays(items)
        scaler = StandardScaler().fit(x, sample_weight=weights)
        classifier = LogisticRegression(C=c, max_iter=500, random_state=SEED, solver="lbfgs")
        with threadpool_limits(limits=2):
            classifier.fit(scaler.transform(x), y, sample_weight=weights)
        return scaler, classifier

    # A single forward validation fold inside train bounds the search to three fits.
    inner_boundary = training_rows[int(len(training_rows) * 0.8)]["start_time"]
    inner_fit_ids = {
        r["match_id"]
        for r in training_rows
        if available_at(r, "reconstructed") + 21600 < inner_boundary
    }
    inner_eval_ids = {r["match_id"] for r in training_rows if r["start_time"] >= inner_boundary}
    inner_fit = [e for e in partitions["train"] if e["match_id"] in inner_fit_ids]
    inner_eval = [e for e in partitions["train"] if e["match_id"] in inner_eval_ids]
    search = []
    selected_c = 1.0
    if len({e["y"] for e in inner_fit}) == 2 and inner_eval:
        for c in (0.1, 1.0, 10.0):
            scale, classifier = fit(inner_fit, c)
            p = classifier.predict_proba(scale.transform(arrays(inner_eval)[0]))[:, 1]
            search.append({"C": c, "logloss": metrics(inner_eval, p)["logloss"]})
        selected_c = min(search, key=lambda item: item["logloss"])["C"]
    scaler, classifier = fit(partitions["train"], selected_c)
    calibration = {
        "kind": "identity",
        "slope": 1.0,
        "intercept": 0.0,
        "reason": "insufficient_calibration_classes",
    }
    cal = partitions["calibration"]
    if len({e["y"] for e in cal}) == 2 and len({e["match_id"] for e in cal}) >= 20:
        x, y, weights = arrays(cal)
        logits = classifier.decision_function(scaler.transform(x)).reshape(-1, 1)
        calibrator = LogisticRegression(C=1.0, solver="lbfgs", random_state=SEED)
        with threadpool_limits(limits=2):
            calibrator.fit(logits, y, sample_weight=weights)
        calibration = {
            "kind": "platt",
            "slope": float(calibrator.coef_[0, 0]),
            "intercept": float(calibrator.intercept_[0]),
            "reason": None,
        }

    def predict(items):
        if not items:
            return np.array([])
        scores = classifier.decision_function(scaler.transform(arrays(items)[0]))
        return sigmoid(scores * calibration["slope"] + calibration["intercept"])

    reports = {
        key: {
            "candidate": metrics(values, predict(values)),
            "baseline": metrics(values, [e["baseline"] for e in values]),
        }
        for key, values in partitions.items()
    }

    def example_key(example):
        return (example["match_id"], example["binding_game_time_s"], example["game_time_s"])

    champion_scores = {}
    champion_target_ids = set()
    champion_requires_live_state = bool(
        champion_model and champion_model.model_kind == "live_score_logistic_v1"
    )
    if champion_model is not None and not champion_requires_live_state:
        champion_vocabulary = champion_model.payload["domain"]["known_hero_ids"]
        champion_targets = [
            r
            for r in compatible
            if r["match_id"] in ids["validation"]
            and canonical_hash(r["match_id"]) not in champion_exclusions
            and set(r["radiant_heroes"] + r["dire_heroes"]).issubset(champion_vocabulary)
        ]
        champion_target_ids = {r["match_id"] for r in champion_targets}
        # Each champion trajectory independently reconstructs its binding-time
        # aggregate, then uses its own vocabulary/scaler/calibration unchanged.
        champion_examples = make_examples(
            champion_targets, champion_vocabulary, calendar_hash, history_rows=development_history
        )
        champion_scores = dict(
            zip(
                [example_key(e) for e in champion_examples],
                frozen_bundle_probabilities(champion_model.payload, champion_examples),
                strict=True,
            )
        )
    common_validation = [e for e in partitions["validation"] if example_key(e) in champion_scores]
    common_champion_probabilities = [champion_scores[example_key(e)] for e in common_validation]
    validation_ids = {e["match_id"] for e in partitions["validation"]}
    common_comparison = {
        "match_ids": sorted({e["match_id"] for e in common_validation}),
        "excluded_champion_exposed_matches": sum(
            canonical_hash(mid) in champion_exclusions for mid in validation_ids
        ),
        "excluded_champion_unsupported_roster_matches": sum(
            not champion_requires_live_state
            and mid not in champion_target_ids
            and canonical_hash(mid) not in champion_exclusions
            for mid in validation_ids
        ),
        "comparison_unavailable_reason": (
            "live_state_requires_original_live_snapshots" if champion_requires_live_state else None
        ),
        "champion_release_id": champion.get("release_id") if champion else None,
        "champion_model_kind": champion_model.model_kind if champion_model else None,
        "availability_mode": "reconstructed",
        "meta_policy_id": META_RECIPE["policy_id"],
        "candidate": metrics(common_validation, predict(common_validation)),
        "champion": metrics(common_validation, common_champion_probabilities),
    }
    reasons = []
    if (
        len(rows) < 3000
        or (reports["calibration"]["candidate"] or {}).get("matches", 0) < 300
        or (reports["test"]["candidate"] or {}).get("matches", 0) < 500
        or (common_comparison["candidate"] or {}).get("matches", 0) < 300
    ):
        reasons.append("insufficient_distinct_match_support")
    if not common_comparison["champion"]:
        reasons.append("exact_champion_comparison_unavailable")
    if calibration["kind"] != "platt":
        reasons.append("calibration_unavailable")
    improvement_ci = None
    if common_comparison["candidate"] and common_comparison["champion"]:
        candidate_p = predict(common_validation)
        paired = defaultdict(list)
        for e, p, champion_p in zip(
            common_validation, candidate_p, common_champion_probabilities, strict=True
        ):
            y, b = e["y"], min(1 - 1e-12, max(1e-12, champion_p))
            p = min(1 - 1e-12, max(1e-12, float(p)))
            paired[e["match_id"]].append(
                -y * math.log(b)
                - (1 - y) * math.log(1 - b)
                + y * math.log(p)
                + (1 - y) * math.log(1 - p)
            )
        deltas = np.array([np.mean(values) for values in paired.values()])
        rng = np.random.default_rng(SEED)
        improvement_ci = np.quantile(
            [np.mean(rng.choice(deltas, len(deltas))) for _ in range(300)], [0.025, 0.975]
        ).tolist()
        if (
            common_comparison["champion"]["logloss"] - common_comparison["candidate"]["logloss"]
            < 0.005
            or improvement_ci[0] <= 0
            or common_comparison["candidate"]["brier"] > common_comparison["champion"]["brier"]
        ):
            reasons.append("common_validation_improvement_not_proven")
    else:
        reasons.append("common_validation_unavailable")
    if any(not reports[key]["candidate"] for key in ("calibration", "validation", "test")):
        reasons.append("missing_chronological_partition")
    phase_guard = {}
    if common_comparison["candidate"] and common_comparison["champion"]:
        candidate_phases = common_comparison["candidate"]["phase_minutes"]
        champion_phases = common_comparison["champion"]["phase_minutes"]
        for phase in ("0", "10", "20", "30", "40"):
            candidate_phase, champion_phase = (
                candidate_phases.get(phase),
                champion_phases.get(phase),
            )
            phase_guard[phase] = bool(
                candidate_phase
                and champion_phase
                and candidate_phase["matches"] >= 100
                and candidate_phase["logloss"] <= champion_phase["logloss"] + 0.02
            )
        if not all(phase_guard.values()):
            reasons.append("phase_support_or_loss_guard_failed")
    # Promotion always requires a separate approved registry/CAS release operation.
    gate = {
        "status": "BLOCKED",
        "reason": reasons[0] if reasons else "awaiting_release_review",
        "promotion_eligible": not reasons,
        "reasons": reasons,
        "validation_improvement_ci95": improvement_ci,
        "phase_guard": phase_guard,
        "quality_claim_permitted": False,
    }
    now = datetime.now(UTC).isoformat()
    contract = {
        "id": CONTRACT,
        "feature_order": feature_order(vocabulary),
        "dtype": "float64",
        "roster": "signed_team_multihot",
        "clock": "min(floor(game_time_s/60),120)/60",
        "supported_clock_s": [0, 2400],
        "meta_policy_id": META_RECIPE["policy_id"],
        "binding_times_s": [0, 600, 1200],
        "trajectory_offsets_s": [0, 600, 1200],
        "sampling": "only observed-survival minutes; per-match total weight 1",
    }
    bundle = {
        "schema_version": 2,
        "training_job_key": job_key,
        "model_kind": CONTRACT,
        "created_at": now,
        "meta_snapshot_id": None,
        "feature_order": contract["feature_order"],
        "feature_contract": CONTRACT,
        "supported_clock_s": [0, 2400],
        "feature_contract_hash": canonical_hash(contract),
        "meta_recipe": META_RECIPE,
        "calendar_hash": calendar_hash,
        "domain": {"game_mode": 22, "lobby_type": 7, "known_hero_ids": vocabulary},
        "aggregate": {
            "matches": len(training_rows),
            "radiant_wins": sum(r["radiant_win"] for r in training_rows),
        },
        "minimum_serving_support": 100,
        "serving_gate": gate,
        "training_match_id_hashes": sorted(canonical_hash(r["match_id"]) for r in training_rows),
        "known_outcome_match_id_hashes": sorted(canonical_hash(r["match_id"]) for r in rows),
        "coefficients": classifier.coef_[0].tolist(),
        "intercept": float(classifier.intercept_[0]),
        "scaler": {"mean": scaler.mean_.tolist(), "scale": scaler.scale_.tolist()},
        "calibration": calibration,
        "dataset_hash": split["dataset_hash"],
        "split_hash": canonical_hash(split),
        "selected_C": selected_c,
        "limitations": [
            "reconstructed historical availability; actual first-seen not backdated",
            "selected OpenDota sample; no economy or fight state",
            "clock sampling conditional on match survival",
            "patch buckets omit letter updates",
        ],
    }
    bundle["release_id"] = "draft-meta-" + canonical_hash(bundle)
    bundle["checksum"] = canonical_hash(bundle)
    sensitivity = {}
    for lag_s in (7200, 86400):
        alternate = make_examples(
            [r for r in compatible if r["match_id"] in ids["validation"]],
            vocabulary,
            calendar_hash,
            lag_s=lag_s,
            history_rows=development_history,
        )
        sensitivity[str(lag_s)] = {
            "candidate": metrics(alternate, predict(alternate)),
            "causal_prior": metrics(alternate, [e["baseline"] for e in alternate]),
        }
    import resource
    import sys

    peak_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    latest_patch = rows[-1].get("patch_id")
    meta = build_meta_snapshot(rows, datetime.now(UTC).timestamp(), latest_patch, calendar_hash)
    report = {
        "status": "CANDIDATE_TRAINED_NOT_PROMOTED",
        "job_key": job_key,
        "job_identity": job_identity,
        "created_at": now,
        "release_id": bundle["release_id"],
        "serving_gate": gate,
        "quality_claim_permitted": False,
        "counts": {k: len(v) for k, v in ids.items()},
        "excluded_unknown_hero_matches": len(rows) - len(compatible),
        "metrics": reports,
        "common_validation_comparison": common_comparison,
        "corrected_revision_matches_excluded": corrected_excluded,
        "search": search,
        "selected_C": selected_c,
        "calibration": calibration,
        "split": split,
        "calendar_hash": calendar_hash,
        "availability_mode": "reconstructed",
        "final_test_meta_policy": split["final_test_meta_policy"],
        "validation_meta_policy": split["validation_meta_policy"],
        "actual_meta_snapshot_id": meta["snapshot_id"],
        "model_family_decision": "regularized logistic baseline; CatBoost deferred until sufficient support",
        "lag_sensitivity_validation_only_no_tuning": sensitivity,
        "peak_process_rss_bytes": int(peak_rss if sys.platform == "darwin" else peak_rss * 1024),
        "elapsed_seconds": time.monotonic() - started,
        "threads": 2,
        "seed": SEED,
        "runtime": job_identity["environment"],
        "tracking": {"status": "disabled"},
    }
    baseline_artifact = {
        "schema_version": 1,
        "model_kind": "causal_cohort_prior_v1",
        "formula": "(pinned_meta.radiant_wins+1)/(pinned_meta.matches+2)",
        "meta_recipe": META_RECIPE,
        "calendar_hash": calendar_hash,
        "dataset_hash": split["dataset_hash"],
        "split_hash": canonical_hash(split),
        "fit": "no coefficient fit; causal per-binding empirical counts",
    }
    baseline_artifact["checksum"] = canonical_hash(baseline_artifact)
    for name, value in (
        ("baseline_model.json", baseline_artifact),
        ("candidate_model.json", bundle),
        ("meta_snapshot.json", meta),
        ("feature_contract.json", contract),
        ("meta_recipe.json", META_RECIPE),
        ("training_report.json", report),
    ):
        atomic_json(output_dir / name, value)
    if tracking_uri:
        report["tracking"] = log_mlflow(output_dir, report, tracking_uri)
        atomic_json(output_dir / "training_report.json", report)
    ready = {
        "job_key": job_key,
        "release_id": bundle["release_id"],
        "model_checksum": bundle["checksum"],
        "report_hash": canonical_hash(report),
        "split_hash": canonical_hash(split),
        "meta_snapshot_id": meta["snapshot_id"],
        "artifact_hashes": {
            name: hashlib.sha256((output_dir / name).read_bytes()).hexdigest()
            for name in ARTIFACT_FILES
        },
    }
    ready["checksum"] = canonical_hash(ready)
    atomic_json(output_dir / "READY.json", ready)
    return report


def log_mlflow(output_dir: Path, report: dict, tracking_uri: str) -> dict:
    import mlflow

    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment("dotapulse-draft-meta-v1")
    run_ids = {}
    for name in ("baseline", "candidate"):
        with mlflow.start_run(run_name=f"{name}-{report['release_id'][-12:]}") as run:
            mlflow.log_params(
                {
                    "family": name,
                    "dataset_hash": report["split"]["dataset_hash"],
                    "split_hash": canonical_hash(report["split"]),
                    "threads": 2,
                    "seed": SEED,
                    "selected_C": report["selected_C"],
                    "calendar_hash": report["calendar_hash"],
                    "availability_mode": "reconstructed",
                }
            )
            mlflow.set_tags(
                {
                    "release_id": report["release_id"],
                    "promotion": "not_promoted",
                    "artifact_format": "safe_json_no_pickle",
                    "meta_policy": META_RECIPE["policy_id"],
                }
            )
            for partition, values in report["metrics"].items():
                if values[name]:
                    mlflow.log_metrics(
                        {
                            f"{partition}_{key}": values[name][key]
                            for key in ("logloss", "brier", "matches")
                        }
                    )
            common = report["common_validation_comparison"]
            if name == "candidate" and common["champion"]:
                mlflow.log_metrics(
                    {
                        "common_champion_logloss": common["champion"]["logloss"],
                        "common_candidate_logloss": common["candidate"]["logloss"],
                        "common_matches": common["candidate"]["matches"],
                    }
                )
                mlflow.set_tag("compared_champion_release_id", common["champion_release_id"])
            for artifact_name in ARTIFACT_FILES:
                mlflow.log_artifact(str(output_dir / artifact_name), artifact_path="bundle")
            run_ids[name] = run.info.run_id
    client = mlflow.tracking.MlflowClient()
    registry_name = "DotaPulseDraftMeta"
    from mlflow.exceptions import MlflowException

    try:
        client.create_registered_model(registry_name)
    except MlflowException as error:
        if error.error_code != "RESOURCE_ALREADY_EXISTS":
            raise
    source = f"runs:/{run_ids['candidate']}/bundle"
    version = client.create_model_version(
        registry_name,
        source,
        run_ids["candidate"],
        tags={"format": "safe_json", "release_id": report["release_id"]},
    )
    client.set_registered_model_alias(registry_name, "candidate", version.version)
    return {
        "status": "registered_candidate",
        "runs": run_ids,
        "registry_name": registry_name,
        "version": str(version.version),
        "promoted": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--tracking-uri")
    parser.add_argument("--calendar")
    parser.add_argument("--champion")
    args = parser.parse_args()
    with training_lock():
        rows = json.loads(Path(args.dataset).read_text())
        calendar = json.loads(Path(args.calendar).read_text()) if args.calendar else None
        champion = json.loads(Path(args.champion).read_text()) if args.champion else None
        report = train(rows, Path(args.output), args.tracking_uri, calendar, champion)
    summary = {
        key: report[key]
        for key in ("status", "reason", "release_id", "counts", "serving_gate", "tracking")
        if key in report
    }
    summary["metrics"] = {
        partition: {
            family: {key: values[key] for key in ("matches", "logloss", "brier", "logloss_ci95")}
            if values is not None
            else None
            for family, values in families.items()
        }
        for partition, families in (report.get("metrics") or {}).items()
    }
    print(json.dumps(summary, separators=(",", ":")))


if __name__ == "__main__":
    main()
