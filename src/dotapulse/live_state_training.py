"""Private, fixed-recipe live-state pilot preparation; never activates a model.

Protected labels are skipped lexically before JSON decoding. Only pre-window
matches proven by immutable evidence metadata can enter the exported safe file.
"""

import argparse
import hashlib
import json
import math
from collections import Counter
from pathlib import Path

from .audit import atomic_json
from .config import Settings
from .contracts import ADAPTER_VERSION, archived_source_metadata, canonical_hash, parse_time
from .live_state import (
    FEATURE_ORDER,
    GATE,
    MIN_MATCHES,
    MODEL_KIND,
    RECIPE,
    score_feature,
    validate_payload,
)
from .storage import Storage

PROTECTED_START = "2026-12-10T00:00:00+00:00"
PROTECTED_END = "2026-12-13T00:00:00+00:00"
MAX_BYTES = 64 * 1024 * 1024


def signed(value):
    return {**value, "checksum": canonical_hash(value)}


def checked(path):
    if path.is_symlink() or path.stat().st_size > MAX_BYTES:
        raise ValueError("unsafe artifact path or size")
    value = json.loads(path.read_text())
    if value.get("checksum") != canonical_hash({k: v for k, v in value.items() if k != "checksum"}):
        raise ValueError("artifact checksum mismatch")
    return value


def _end(text, start):
    """Find a JSON value's end without decoding its contents (especially labels)."""
    depth, quoted, escaped = 0, False, False
    for i in range(start, len(text)):
        c = text[i]
        if quoted:
            if escaped:
                escaped = False
            elif c == "\\":
                escaped = True
            elif c == '"':
                quoted = False
        elif c == '"':
            quoted = True
        elif c in "{[":
            depth += 1
        elif c in "}]":
            if depth == 0:
                return i
            depth -= 1
            if depth == 0:
                return i + 1
        elif depth == 0 and c == ",":
            return i
    return len(text)


def row_metadata(text):
    """Yield metadata + an opaque label span. Never decode reserved label objects."""
    decoder = json.JSONDecoder()
    position = 0
    while position < len(text) and text[position].isspace():
        position += 1
    if text[position : position + 1] != "[":
        raise ValueError("rows must be a JSON array")
    position += 1
    count = 0
    while position < len(text):
        while position < len(text) and (text[position].isspace() or text[position] == ","):
            position += 1
        if text[position : position + 1] == "]":
            if text[position + 1 :].strip():
                raise ValueError("trailing rows data")
            return
        if text[position : position + 1] != "{":
            raise ValueError("invalid row object")
        stop = _end(text, position)
        fragment = text[position:stop]
        if len(fragment) > 131072 or count >= 50000:
            raise ValueError("bounded row limit exceeded")
        row, label = {}, None
        cursor = 1
        while cursor < len(fragment) - 1:
            while fragment[cursor].isspace() or fragment[cursor] == ",":
                cursor += 1
            key, cursor = decoder.raw_decode(fragment, cursor)
            if key in row or key == "label" and label is not None:
                raise ValueError("duplicate row key")
            while fragment[cursor].isspace():
                cursor += 1
            if fragment[cursor] != ":":
                raise ValueError("invalid row field")
            cursor += 1
            while fragment[cursor].isspace():
                cursor += 1
            end = _end(fragment, cursor)
            raw = fragment[cursor:end]
            if key == "label":
                label = raw
            else:
                row[key] = json.loads(raw)
            cursor = end
            while cursor < len(fragment) and fragment[cursor].isspace():
                cursor += 1
        yield row, label
        position = stop
        count += 1
    raise ValueError("unterminated rows")


def evidence_metadata(storage, evidence_ids):
    with storage.connect() as c:
        c.execute("SET TRANSACTION READ ONLY")
        c.execute("SET LOCAL statement_timeout='5s'")
        rows = c.execute(
            "SELECT evidence_id,source_match_id,start_time,source_hash,available_at FROM outcome_evidence_revisions WHERE evidence_id=ANY(%s::uuid[])",
            (evidence_ids,),
        ).fetchall()
    return {str(r["evidence_id"]): r for r in rows}


def select_safe_rows(text, evidence, as_of, calendar):
    cutoff = parse_time(PROTECTED_START)
    selected, rejected = [], Counter()
    patches = sorted(calendar["patches"], key=lambda x: x["start_time"])
    for row, opaque_label in row_metadata(text):
        provenance = row.get("provenance", {})
        if row.get("reserved_stage3_window") != "outside":
            rejected["protected_or_unknown_window"] += 1
            continue
        try:
            metadata = archived_source_metadata(provenance)
        except (ValueError, TypeError):
            metadata = {}
        if metadata.get("source_adapter") != ADAPTER_VERSION:
            rejected["unsupported_source_adapter"] += 1
            continue
        source = parse_time(provenance["source_updated_at"])
        proof = evidence.get(provenance.get("evidence_id"))
        if not proof or type(proof.get("start_time")) is not int:
            rejected["missing_start_proof"] += 1
            continue
        start = parse_time(proof["start_time"])
        if source >= cutoff or start >= cutoff or start > source:
            rejected["not_strictly_pre_window"] += 1
            continue
        if (
            proof["source_match_id"] != row["source_match_id"]
            or proof["source_hash"] != provenance["evidence_source_hash"]
            or parse_time(proof["available_at"]) > parse_time(as_of)
        ):
            raise ValueError("evidence lineage mismatch")
        feature = row["features"]
        clock = feature["game_time_s"]
        if type(clock) is not int or not 0 <= clock <= 2400:
            rejected["unsupported_clock"] += 1
            continue
        inferred_start = source.timestamp() - clock
        inferred_eligible = [p for p in patches if p["start_time"] <= inferred_start]
        if (
            not inferred_eligible
            or inferred_eligible[-1]["patch_id"] != "61"
            or any(abs(inferred_start - p["start_time"]) <= 21600 for p in patches)
        ):
            rejected["unsupported_source_calendar_patch"] += 1
            continue
        eligible = [p for p in patches if p["start_time"] <= start.timestamp()]
        if (
            not eligible
            or eligible[-1]["patch_id"] != "61"
            or any(abs(start.timestamp() - p["start_time"]) <= 21600 for p in patches)
        ):
            rejected["unsupported_calendar_patch"] += 1
            continue
        if parse_time(provenance["outcome_available_at"]) > parse_time(as_of) or parse_time(
            provenance["evidence_available_at"]
        ) > parse_time(as_of):
            raise ValueError("label unavailable at training cutoff")
        value = score_feature(feature["radiant_score"], feature["dire_score"])
        if (
            feature["score_diff"] != feature["radiant_score"] - feature["dire_score"]
            or feature["score_total"] != feature["radiant_score"] + feature["dire_score"]
        ):
            raise ValueError("feature mismatch")
        # The first and only label decode happens after every protected-window gate.
        label = json.loads(opaque_label)
        if not isinstance(label, dict) or type(label.get("radiant_win")) is not bool:
            raise ValueError("invalid confirmed label")
        selected.append(
            {
                "row_id": row["row_id"],
                "source_match_id": row["source_match_id"],
                "score_feature": value,
                "radiant_win": label["radiant_win"],
                "game_time_s": clock,
                "source_updated_at": source.isoformat(),
                "match_start_time": start.isoformat(),
                "label_available_at": provenance["outcome_available_at"],
                "provenance_hash": canonical_hash(provenance),
            }
        )
    if len({r["row_id"] for r in selected}) != len(selected):
        raise ValueError("duplicate immutable row")
    counts = Counter(r["source_match_id"] for r in selected)
    for row in selected:
        row["sample_weight"] = 1 / counts[row["source_match_id"]]
    return selected, dict(rejected)


def fit(rows):
    labels = {}
    for row in rows:
        if (
            type(row.get("radiant_win")) is not bool
            or not isinstance(row.get("source_match_id"), str)
            or not row["source_match_id"].isdigit()
            or int(row["source_match_id"]) <= 0
            or type(row.get("score_feature")) not in (int, float)
            or not math.isfinite(row["score_feature"])
            or abs(row["score_feature"]) > 15
            or type(row.get("sample_weight")) not in (int, float)
            or not math.isfinite(row["sample_weight"])
            or row["sample_weight"] <= 0
        ):
            raise ValueError("invalid safe training row")
        mid, target = row["source_match_id"], row["radiant_win"]
        if mid in labels and labels[mid] != target:
            raise ValueError("contradictory match labels")
        labels[mid] = target
    wins = sum(labels.values())
    if len(labels) < MIN_MATCHES or not 3 <= wins <= len(labels) - 3:
        raise ValueError("insufficient independent match/class support")
    counts = Counter(r["source_match_id"] for r in rows)
    if any(
        not math.isclose(r["sample_weight"], 1 / counts[r["source_match_id"]], abs_tol=1e-12)
        for r in rows
    ):
        raise ValueError("invalid match-balanced weights")
    a, b = 0.0, 0.0
    for iteration in range(RECIPE["max_iterations"]):
        g0, g1 = RECIPE["l2_intercept"] * a, RECIPE["l2_score"] * b
        h00, h01, h11 = RECIPE["l2_intercept"], 0.0, RECIPE["l2_score"]
        for row in rows:
            x, y, w = row["score_feature"], float(row["radiant_win"]), row["sample_weight"]
            p = 1 / (1 + math.exp(-max(-40, min(40, a + b * x))))
            delta, curvature = w * (p - y), w * p * (1 - p)
            g0 += delta
            g1 += delta * x
            h00 += curvature
            h01 += curvature * x
            h11 += curvature * x * x
        if max(abs(g0), abs(g1)) < RECIPE["gradient_tolerance"]:
            break
        determinant = h00 * h11 - h01 * h01
        a -= (h11 * g0 - h01 * g1) / determinant
        b -= (h00 * g1 - h01 * g0) / determinant
    else:
        raise ValueError("fixed optimizer did not converge")
    if not math.isfinite(a + b) or b <= 1e-8:
        raise ValueError("observed data do not support a positive learned score response")
    return [a, b], {"matches": len(labels), "radiant_wins": wins}, iteration + 1


def fit_bundle(rows, provenance, calendar_hash):
    """Reconstruct the only allowed serving bundle from sealed safe rows."""
    coefficients, aggregate, _ = fit(rows)
    hashes = sorted({canonical_hash(r["source_match_id"]) for r in rows})
    body = {
        "schema_version": 4,
        "model_kind": MODEL_KIND,
        "meta_snapshot_id": None,
        "calendar_hash": calendar_hash,
        "domain": {"game_mode": 22, "lobby_type": 7, "patch_id": "61", "max_team_score": 200},
        "supported_clock_s": [0, 2400],
        "feature_order": FEATURE_ORDER,
        "coefficients": coefficients,
        "aggregate": aggregate,
        "minimum_serving_support": MIN_MATCHES,
        "training_recipe": RECIPE,
        "training_provenance_hash": canonical_hash(provenance),
        "training_match_id_hashes": hashes,
        "known_outcome_match_id_hashes": hashes,
        "serving_gate": GATE,
        "forecast_scope": "live_state",
        "experimental_release": {"patch_id": "61", "forecast_scope": "live_state"},
    }
    body["release_id"] = "live-state-" + canonical_hash(body)
    validate_payload(body)
    return signed(body)


def prepare(mart_root, output, storage, calendar_path, holdout_path):
    root, output = Path(mart_root), Path(output)
    holdout = checked(Path(holdout_path))
    if holdout["start_time"] != PROTECTED_START or holdout["end_time_exclusive"] != PROTECTED_END:
        raise ValueError("unexpected protected holdout boundaries")
    pointer = checked(root / "latest.json")
    dataset = root / "datasets" / pointer["dataset_id"]
    if (
        not all(c in "0123456789abcdef" for c in pointer["dataset_id"])
        or len(pointer["dataset_id"]) != 64
    ):
        raise ValueError("invalid dataset identity")
    ready = checked(dataset / "READY.json")
    if (
        ready["checksum"] != pointer["ready_checksum"]
        or ready["dataset_id"] != pointer["dataset_id"]
    ):
        raise ValueError("dataset pointer mismatch")
    for name, digest in ready["files"].items():
        if (
            Path(name).name != name
            or (dataset / name).is_symlink()
            or (dataset / name).stat().st_size > MAX_BYTES
            or hashlib.sha256((dataset / name).read_bytes()).hexdigest() != digest
        ):
            raise ValueError("immutable dataset file mismatch")
    if not {"rows.json", "report.json", "contract.json", "meta_snapshots.json"}.issubset(
        ready["files"]
    ):
        raise ValueError("incomplete immutable dataset")
    contract = json.loads((dataset / "contract.json").read_text())
    if (
        contract.get("contract_id") != "live_state_accumulation_v1"
        or contract.get("adapter_version") != ADAPTER_VERSION
        or contract.get("match_total_weight") != 1
    ):
        raise ValueError("unsupported source mart")
    # Verify original job bytes without decoding its raw inputs or protected labels.
    manifests = [
        p
        for p in (root / "jobs").glob("*/input.json")
        if checked(p)["checksum"] == ready["identity"]["input_checksum"]
    ]
    if len(manifests) != 1:
        raise ValueError("missing unique source job manifest")
    source_manifest = checked(manifests[0])
    snapshot_path = manifests[0].with_name("snapshot.json")
    if (
        snapshot_path.is_symlink()
        or hashlib.sha256(snapshot_path.read_bytes()).hexdigest() != ready["source_snapshot_sha256"]
        or source_manifest["snapshot_sha256"] != ready["source_snapshot_sha256"]
    ):
        raise ValueError("source snapshot proof mismatch")
    text = (dataset / "rows.json").read_text()
    metadata = [r for r, _ in row_metadata(text)]
    evidence = evidence_metadata(
        storage,
        list(
            {
                r["provenance"]["evidence_id"]
                for r in metadata
                if r.get("reserved_stage3_window") == "outside"
                and parse_time(r["provenance"]["source_updated_at"]) < parse_time(PROTECTED_START)
            }
        ),
    )
    calendar = json.loads(Path(calendar_path).read_text())
    rows, rejected = select_safe_rows(text, evidence, ready["as_of"], calendar)
    protocol = {
        "schema_version": 1,
        "training_recipe": RECIPE,
        "training_as_of": ready["as_of"],
        "protected_protocol_checksum": holdout["checksum"],
        "train_source_before": PROTECTED_START,
        "train_match_start_before": PROTECTED_START,
        "future_evaluation_start": PROTECTED_END,
        "quality_claim_permitted": False,
        "out_of_sample_evaluation_performed": False,
        "source_ready_checksum": ready["checksum"],
        "source_dataset_id": ready["dataset_id"],
        "calendar_hash": calendar["calendar_hash"],
    }
    output.mkdir(parents=True, exist_ok=True)
    for name, value in (("protocol.json", signed(protocol)), ("safe_rows.json", rows)):
        path = output / name
        if path.exists() and json.loads(path.read_text()) != value:
            raise ValueError("immutable training output conflict")
        atomic_json(path, value)
    coefficients, aggregate, iterations = fit(json.loads((output / "safe_rows.json").read_text()))
    provenance = {
        "source_ready_checksum": ready["checksum"],
        "source_snapshot_sha256": ready["source_snapshot_sha256"],
        "source_dataset_id": ready["dataset_id"],
        "safe_rows_sha256": hashlib.sha256((output / "safe_rows.json").read_bytes()).hexdigest(),
        "protocol_checksum": canonical_hash(protocol),
        "legacy_admission": "verified_decision_upper_bound",
        "training_patch_policy": "major_calendar_from_confirmed_start_legacy_pin_unknown",
        "rejected_rows": rejected,
    }
    model = fit_bundle(rows, provenance, calendar["calendar_hash"])
    body = {k: v for k, v in model.items() if k != "checksum"}
    report = {
        "schema_version": 1,
        "release_id": body["release_id"],
        "model_kind": MODEL_KIND,
        "status": "EXPERIMENTAL",
        "rows": len(rows),
        "independent_matches": aggregate["matches"],
        "aggregate": aggregate,
        "coefficients": coefficients,
        "optimizer_iterations": iterations,
        "training_recipe": RECIPE,
        "training_provenance": provenance,
        "training_provenance_hash": canonical_hash(provenance),
        "serving_gate": GATE,
        "holdout_evaluated": False,
        "quality_claim_permitted": False,
        "out_of_sample_evaluation_performed": False,
        "limitations": [
            "Tiny single-evening dataset; no established predictive advantage or calibration.",
            "Historical successful-decision upper bounds select a biased subset of observations.",
            "Only observed scores affect this model; clock gates supported domain, not probability.",
            "No gold, objectives, hero-strength or trajectory features; no labels from protected window.",
        ],
        "future_evaluation_start": PROTECTED_END,
        "source_min": min(r["source_updated_at"] for r in rows),
        "source_max": max(r["source_updated_at"] for r in rows),
    }
    for name, value in (
        ("model.json", model),
        ("report.json", signed(report)),
        ("provenance.json", signed(provenance)),
    ):
        path = output / name
        if path.exists() and json.loads(path.read_text()) != value:
            raise ValueError("immutable training artifact conflict")
        atomic_json(path, value)
    completion = {
        "release_id": body["release_id"],
        "files": {
            name: hashlib.sha256((output / name).read_bytes()).hexdigest()
            for name in (
                "protocol.json",
                "safe_rows.json",
                "model.json",
                "report.json",
                "provenance.json",
            )
        },
    }
    atomic_json(output / "READY.json", signed(completion))
    return report


def verify_prepared(directory):
    """Verify sealed files and exactly refit safe-only rows before registration."""
    root = Path(directory)
    ready = checked(root / "READY.json")
    names = {"protocol.json", "safe_rows.json", "model.json", "report.json", "provenance.json"}
    if set(ready["files"]) != names:
        raise ValueError("unexpected prepared file set")
    for name in names:
        path = root / name
        if (
            path.is_symlink()
            or path.stat().st_size > MAX_BYTES
            or hashlib.sha256(path.read_bytes()).hexdigest() != ready["files"][name]
        ):
            raise ValueError("prepared file digest mismatch")
    protocol, provenance, model, report = [
        checked(root / name)
        for name in ("protocol.json", "provenance.json", "model.json", "report.json")
    ]
    if (
        protocol["training_recipe"] != RECIPE
        or protocol["train_source_before"] != PROTECTED_START
        or protocol["train_match_start_before"] != PROTECTED_START
        or protocol["future_evaluation_start"] != PROTECTED_END
        or protocol["quality_claim_permitted"] is not False
        or protocol["out_of_sample_evaluation_performed"] is not False
    ):
        raise ValueError("prepared protocol differs from fixed recipe")
    proof = {k: v for k, v in provenance.items() if k != "checksum"}
    if (
        proof["protocol_checksum"] != protocol["checksum"]
        or proof["safe_rows_sha256"] != ready["files"]["safe_rows.json"]
    ):
        raise ValueError("training provenance mismatch")
    rows = json.loads((root / "safe_rows.json").read_text())
    for row in rows:
        if (
            parse_time(row["source_updated_at"]) >= parse_time(PROTECTED_START)
            or parse_time(row["match_start_time"]) >= parse_time(PROTECTED_START)
            or parse_time(row["label_available_at"]) > parse_time(protocol["training_as_of"])
        ):
            raise ValueError("protected or unavailable training row")
    expected = fit_bundle(rows, proof, protocol["calendar_hash"])
    if (
        model != expected
        or ready["release_id"] != model["release_id"]
        or report["release_id"] != model["release_id"]
        or report["training_provenance_hash"] != model["training_provenance_hash"]
        or report["training_provenance"] != proof
        or report["training_recipe"] != RECIPE
        or report["aggregate"] != model["aggregate"]
        or report["coefficients"] != model["coefficients"]
        or report["rows"] != len(rows)
        or report["independent_matches"] != model["aggregate"]["matches"]
        or report["serving_gate"] != GATE
        or report["holdout_evaluated"] is not False
        or report["quality_claim_permitted"] is not False
        or report["out_of_sample_evaluation_performed"] is not False
    ):
        raise ValueError("prepared model differs from exact reviewed fit")
    return model, report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["prepare"])
    parser.add_argument("--mart-root", default="/data/training/live_mart")
    parser.add_argument("--output", required=True)
    parser.add_argument("--calendar", default="artifacts/patch_calendar.json")
    parser.add_argument("--holdout", default="artifacts/stage3_prospective_holdout.json")
    args = parser.parse_args()
    report = prepare(
        args.mart_root,
        args.output,
        Storage(Settings.from_env().database_url),
        args.calendar,
        args.holdout,
    )
    print(
        json.dumps(
            {
                "release_id": report["release_id"],
                "rows": report["rows"],
                "matches": report["independent_matches"],
                "status": "EXPERIMENTAL",
                "activation_performed": False,
            }
        )
    )


if __name__ == "__main__":
    main()
