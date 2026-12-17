"""Frozen, match-balanced time split for the score/clock challenger. No activation here."""

import argparse
import hashlib
import json
import math
import random
from collections import Counter, defaultdict
from datetime import timedelta
from pathlib import Path
from statistics import fmean

from .audit import atomic_json
from .contracts import archived_source_metadata, canonical_hash, parse_time
from .live_mart import CONTRACT
from .live_mart_job import LiveMartJob, code_identity
from .live_state import (
    CLOCK_FEATURES,
    CLOCK_GATE,
    CLOCK_RECIPE,
    MIN_MATCHES,
    MODEL_KIND,
    TRANSFER_DOMAIN,
    TRANSFER_POLICY,
    score_feature,
    score_probability,
)
from .live_state_training import checked, row_metadata, signed
from .model import ModelBundle

PROTOCOL_HASH = "d1f7e90f5c841381a7c2b429d704c84031f5dd25ed27affe1d61b9b952146886"
ARTIFACTS = Path(__file__).resolve().parents[2] / "artifacts"
DEFAULT_ROOT = "/data/training/live_mart"


def protocol():
    result = json.loads((ARTIFACTS / "score_protocol.json").read_text())
    if canonical_hash(result) != PROTOCOL_HASH or any(
        result[k] != CLOCK_RECIPE[k] for k in ("recipe_id", "l2_score", "l2_clock_interaction")
    ):
        raise ValueError("unapproved score protocol")
    return result


def select_rows(text, plan):
    """Filter before decoding labels. A match belongs to one side by confirmed start."""
    split, end = map(parse_time, (plan["train_before"], plan["test_until"]))
    excluded = tuple(map(parse_time, (plan["excluded_start"], plan["excluded_end"])))
    counts = Counter()
    partitions = {"train": {}, "test": {}}
    outcomes = {}
    for row, label in row_metadata(text):
        p, f = row["provenance"], row["features"]
        mid = row["source_match_id"]
        if row["cohort"] != "ranked" or (p["game_mode"], p["lobby_type"]) != (22, 7):
            counts["other_cohort"] += 1
            continue
        provider = archived_source_metadata(p)["source_provider"]
        if provider not in ("opendota", "steam", "valve_ranked"):
            raise ValueError("invalid ranked provider")
        if row["reserved_stage3_window"] != "outside" or not p["match_start_time"]:
            counts["protected_or_unknown"] += 1
            continue
        start = parse_time(p["match_start_time"])
        if excluded[0] <= start < excluded[1]:
            raise ValueError("protected start misclassified")
        source = parse_time(p["source_updated_at"])
        admission = parse_time(p["admitted_at"] or p["admission_upper_bound"])
        clock = f["game_time_s"]
        if type(clock) is not int or not 0 <= clock <= 2400:
            counts["clock"] += 1
            continue
        # The pinned major-patch calendar is checked against the champion below.
        # Old observations may lack a patch pin. Both real and inferred starts must agree.
        if (
            f["patch_id"] not in (None, "61")
            or min(start.timestamp(), source.timestamp() - clock) <= 1795037287 + 21600
        ):
            counts["patch"] += 1
            continue
        if not (
            start <= source <= admission < start + timedelta(seconds=p["duration_s"])
            and clock < p["duration_s"]
            and admission < parse_time(p["earliest_outcome_available_at"])
        ):
            counts["outside_live"] += 1
            continue
        part = "train" if start < split else "test"
        cutoff = split if part == "train" else end
        if (
            max(
                admission,
                parse_time(p["outcome_available_at"]),
                parse_time(p["evidence_available_at"]),
            )
            >= cutoff
        ):
            counts["late_label_or_observation"] += 1
            continue
        r, d = f["radiant_score"], f["dire_score"]
        x = score_feature(r, d)
        y = json.loads(label)["radiant_win"]
        if (
            not str(mid).isdigit()
            or type(y) is not bool
            or outcomes.setdefault(mid, (start, y)) != (start, y)
        ):
            raise ValueError("inconsistent evidence for match")
        key = (mid, clock, r, d)
        value = (mid, clock, x, y, provider, admission)
        states = partitions[part]
        if key in states:
            counts["duplicate_state"] += 1
            if states[key][-1] <= admission:
                continue
        states[key] = value

    def rows(split_rows):
        sizes = Counter(k[0] for k in split_rows)
        return [
            (mid, clock, x, int(y), provider, 1 / sizes[mid])
            for mid, clock, x, y, provider, _ in sorted(split_rows.values())
        ]

    return rows(partitions["train"]), rows(partitions["test"]), dict(counts)


def fit(train):
    """Penalized logit with no intercept. Swapping the two sides negates the logit."""
    a = b = 0.0
    for _ in range(100):
        h00, h11 = CLOCK_RECIPE["l2_score"], CLOCK_RECIPE["l2_clock_interaction"]
        g0, g1, h01 = a * h00, b * h11, 0.0
        for _, clock, x, y, _, weight in train:
            z = x * (clock / 1200 - 1)
            p = 1 / (1 + math.exp(-max(-40, min(40, a * x + b * z))))
            residual = weight * (p - y)
            curvature = weight * p * (1 - p)
            g0 += residual * x
            g1 += residual * z
            h00 += curvature * x * x
            h01 += curvature * x * z
            h11 += curvature * z * z
        if max(abs(g0), abs(g1)) < 1e-10:
            if a <= abs(b):
                raise ValueError("nonpositive score response within serving domain")
            return [a, b]
        det = h00 * h11 - h01 * h01
        a -= (h11 * g0 - h01 * g1) / det
        b -= (h00 * g1 - h01 * g0) / det
    raise ValueError("score optimizer did not converge")


def bundle(train, champion, provenance):
    labels = {row[0]: row[3] for row in train}
    hashes = sorted(map(canonical_hash, labels))
    body = {
        "schema_version": 4,
        "model_kind": MODEL_KIND,
        "meta_snapshot_id": None,
        "calendar_hash": champion["calendar_hash"],
        "domain": champion["domain"],
        "supported_clock_s": [0, 2400],
        "feature_order": CLOCK_FEATURES,
        "coefficients": fit(train),
        "aggregate": {"matches": len(labels), "radiant_wins": sum(labels.values())},
        "minimum_serving_support": MIN_MATCHES,
        "training_recipe": CLOCK_RECIPE,
        "training_provenance_hash": canonical_hash(provenance),
        "training_match_id_hashes": hashes,
        "known_outcome_match_id_hashes": hashes,
        "serving_gate": CLOCK_GATE,
        "forecast_scope": "live_state",
        "experimental_release": {"patch_id": "61", "forecast_scope": "live_state"},
    }
    parent = signed({**body, "release_id": "live-state-" + canonical_hash(body)})
    body.update(
        supported_serving_domain=TRANSFER_DOMAIN,
        domain_transfer={
            "policy_id": TRANSFER_POLICY,
            "source_release_id": parent["release_id"],
            "source_bundle_checksum": parent["checksum"],
        },
    )
    model = signed({**body, "release_id": "live-state-" + canonical_hash(body)})
    ModelBundle.from_dict(model)
    return model


def evaluate(model, champion, train, test, plan):
    """All methods score the same states. The leader's confidence is learned on train only."""
    a = model["aggregate"]
    prior = (a["radiant_wins"] + 1) / (a["matches"] + 2)
    leading = [(int((x > 0) == bool(y)), w) for _, _, x, y, _, w in train if x]
    leader = (1 + sum(hit * w for hit, w in leading)) / (2 + sum(w for _, w in leading))
    per_match = defaultdict(lambda: defaultdict(Counter))
    for mid, clock, x, y, _, w in test:
        predictions = {
            "candidate": score_probability(model, x, clock),
            "champion": score_probability(champion, x, clock),
            "coin": 0.5,
            "train_prior": prior,
            "leader": (leader if x > 0 else 1 - leader) if x else 0.5,
        }
        for name, p in predictions.items():
            m = per_match[mid][name]
            m["accuracy"] += w * ((p >= 0.5) == y)
            m["brier"] += w * (p - y) ** 2
            m["logloss"] -= w * math.log(max(1e-15, p if y else 1 - p))
    values = list(per_match.values())
    if not values:
        raise ValueError("no eligible test matches")
    metrics = {
        name: {k: fmean(match[name][k] for match in values) for k in keys}
        for name, keys in values[0].items()
    }
    intervals = {}
    for name in plan["comparators"]:
        diffs = [match["candidate"]["logloss"] - match[name]["logloss"] for match in values]
        rng = random.Random(plan["seed"])
        samples = sorted(
            fmean(rng.choices(diffs, k=len(diffs)))
            for _ in range(plan["bootstrap_match_resamples"])
        )
        intervals[name] = [samples[int(len(samples) * q)] for q in (0.025, 0.975)]
    return metrics, intervals, {"train_prior": prior, "leader_confidence": leader}


def promotion_eligible(report):
    plan = protocol()
    metrics = report["metrics"]
    candidate = metrics["candidate"]
    return bool(
        report["protocol_checksum"] == PROTOCOL_HASH
        and report["train_matches"] >= plan["min_train_matches"]
        and report["test_matches"] >= plan["min_test_matches"]
        and plan["min_test_per_class"]
        <= report["test_radiant_wins"]
        <= report["test_matches"] - plan["min_test_per_class"]
        and all(candidate["logloss"] < metrics[name]["logloss"] for name in plan["comparators"])
        and all(candidate["brier"] < metrics[name]["brier"] for name in ("champion", "coin"))
        and candidate["accuracy"] >= metrics["champion"]["accuracy"]
    )


def build(root, dataset_id):
    plan = protocol()
    if len(dataset_id) != 64 or any(c not in "0123456789abcdef" for c in dataset_id):
        raise ValueError("invalid dataset id")
    dataset = root / "datasets" / dataset_id
    ready = checked(dataset / "READY.json")
    LiveMartJob._verify_files(dataset, ready)
    if (
        canonical_hash(ready["identity"]) != dataset_id
        or ready["dataset_id"] != dataset_id
        or parse_time(ready["as_of"]) < parse_time(plan["test_until"])
        or json.loads((dataset / "contract.json").read_text()) != CONTRACT
    ):
        raise ValueError("wrong or incomplete score dataset")
    manifests = [
        p
        for p in (root / "jobs").glob("*/input.json")
        if checked(p)["checksum"] == ready["identity"]["input_checksum"]
    ]
    if len(manifests) != 1:
        raise ValueError("missing unique pinned job")
    manifest = checked(manifests[0])
    completed = checked(manifests[0].with_name("completed.json"))
    snapshot = manifests[0].with_name("snapshot.json")
    if (
        snapshot.is_symlink()
        or completed["ready_checksum"] != ready["checksum"]
        or completed["dataset_id"] != dataset_id
        or manifest["code_identity"] != code_identity()
        or manifest["as_of"] != ready["as_of"]
        or hashlib.sha256(snapshot.read_bytes()).hexdigest() != ready["source_snapshot_sha256"]
        or manifest["snapshot_sha256"] != ready["source_snapshot_sha256"]
        or manifest["code_identity"] != ready["code_identity"]
        or manifest["reserved_window"]["start"] != plan["excluded_start"]
        or manifest["reserved_window"]["end"] != plan["excluded_end"]
    ):
        raise ValueError("source snapshot or protected window mismatch")
    champion = checked(ARTIFACTS / "stage14_transfer_model.json")
    ModelBundle.from_dict(champion)
    calendar = json.loads((ARTIFACTS / "patch_calendar.json").read_text())
    if (
        champion["calendar_hash"] != calendar["calendar_hash"]
        or calendar["patches"][-1]["patch_id"] != "61"
        or calendar["patches"][-1]["start_time"] != 1795037287
    ):
        raise ValueError("expected patch calendar 61")
    train, test, excluded = select_rows((dataset / "rows.json").read_text(), plan)
    train_ids = {row[0] for row in train}
    test_labels = {row[0]: row[3] for row in test}
    if train_ids.intersection(test_labels) or set(map(canonical_hash, test_labels)).intersection(
        champion["known_outcome_match_id_hashes"]
    ):
        raise ValueError("train/test overlap")
    provenance = {
        "dataset_id": dataset_id,
        "ready_checksum": ready["checksum"],
        "train_hash": canonical_hash(train),
        "protocol_checksum": PROTOCOL_HASH,
    }
    model = bundle(train, champion, provenance)
    metrics, intervals, constants = evaluate(model, champion, train, test, plan)
    report = {
        **provenance,
        "schema_version": 1,
        "release_id": model["release_id"],
        "training_provenance_hash": model["training_provenance_hash"],
        "champion_release_id": champion["release_id"],
        "test_hash": canonical_hash(test),
        "test_type": plan["test_type"],
        "train_before": plan["train_before"],
        "test_until": plan["test_until"],
        "train_matches": len(train_ids),
        "train_rows": len(train),
        "train_radiant_wins": model["aggregate"]["radiant_wins"],
        "test_matches": len(test_labels),
        "test_rows": len(test),
        "test_radiant_wins": sum(test_labels.values()),
        "train_providers": dict(Counter(r[4] for r in train)),
        "test_providers": dict(Counter(r[4] for r in test)),
        "excluded": excluded,
        "metrics": metrics,
        "paired_delta_logloss_95pct_bootstrap": intervals,
        "baselines": constants,
        "quality_claim_permitted": False,
        "serving_gate": model["serving_gate"],
    }
    report["promotion_eligible"] = promotion_eligible(report)
    return model, signed(report)


def verify_prepared(directory):
    directory = Path(directory)
    report = checked(directory / "report.json")
    model = checked(directory / "model.json")
    if checked(directory / "protocol.json") != signed(protocol()):
        raise ValueError("score protocol mismatch")
    if build(Path(DEFAULT_ROOT), report["dataset_id"]) != (model, report):
        raise ValueError("score experiment does not reproduce")
    return model, report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--dataset-id")
    args = parser.parse_args()
    root = Path(DEFAULT_ROOT)
    dataset_id = args.dataset_id or checked(root / "latest.json")["dataset_id"]
    model, report = build(root, dataset_id)
    args.directory.mkdir(parents=True, exist_ok=True)
    for name, value in (("protocol", signed(protocol())), ("model", model), ("report", report)):
        target = args.directory / (name + ".json")
        if target.exists() and checked(target) != value:
            raise ValueError("use a new experiment directory")
        atomic_json(target, value)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
