"""Explicit draft pilot activation, separate from prospective quality promotion.

No fitting, label queries, holdout scoring, or mutation of the frozen candidate.
Only the pinned linear draft with independently recorded development evidence is
eligible. The regular validated-release path keeps its original quality gates.
"""

import hashlib
import json
import math
from copy import deepcopy
from pathlib import Path

from psycopg.types.json import Jsonb

from .contracts import canonical_hash, parse_time
from .model import ModelBundle

POLICY = "explicit_historical_draft_pilot_v1"
REASON = "experimental_draft_pending_prospective_evaluation"


def checked_json(path):
    value = json.loads(Path(path).read_text())
    if value.get("checksum") != canonical_hash({k: v for k, v in value.items() if k != "checksum"}):
        raise ValueError("evidence checksum mismatch")
    return value


def prepare(job_directory, pin, holdout):
    """Verify the archived job, without requiring the training corpus or refitting."""
    job = Path(job_directory)
    manifest = checked_json(job / "input.json")
    ready = checked_json(job / "output/READY.json")
    for value in (pin, holdout):
        if value.get("checksum") != canonical_hash(
            {k: v for k, v in value.items() if k != "checksum"}
        ):
            raise ValueError("frozen protocol checksum mismatch")
    if (
        ready["input_checksum"] != manifest["checksum"]
        or ready["job_key"] != manifest["job_key"]
        or pin["job_key"] != manifest["job_key"]
        or pin["ready_hash"] != canonical_hash(ready)
        or pin["holdout_protocol_checksum"] != holdout["checksum"]
        or parse_time(pin["pinned_at"]) >= parse_time(holdout["start_time"])
    ):
        raise ValueError("frozen job identity mismatch")
    required = {"serving_model.json", "research_report.json", "publication_report.json"}
    if not required.issubset(ready["files"]):
        raise ValueError("incomplete research evidence")
    for name, digest in ready["files"].items():
        if Path(name).name != name or name in (".", ".."):
            raise ValueError("invalid evidence filename")
        if hashlib.sha256((job / "output" / name).read_bytes()).hexdigest() != digest:
            raise ValueError("research file digest mismatch")

    def read(name):
        return json.loads((job / "output" / name).read_text())

    candidate, research, publication = (
        read("serving_model.json"),
        read("research_report.json"),
        read("publication_report.json"),
    )
    ModelBundle.from_dict(candidate)
    if (
        candidate["release_id"] != pin["candidate_release_id"]
        or publication["release_id"] != candidate["release_id"]
        or canonical_hash(research) != pin["research_report_hash"]
        or candidate["research_report_hash"] != canonical_hash(research)
        or publication["research_report_hash"] != canonical_hash(research)
        or candidate["protocol_hash"] != canonical_hash(manifest["protocol"])
        or candidate["protocol_hash"] != pin["development_protocol_hash"]
        or candidate["dataset_hash"] != manifest["job_identity"]["dataset_hash"]
        or publication["job_identity"] != manifest["job_identity"]
        or candidate["model_kind"] != "draft_residual_v2"
        or candidate["selected_name"] != "raw_roster_ridge_02"
        or candidate["serving_gate"]["status"] != "BLOCKED"
        or candidate["serving_gate"].get("reasons") != ["prospective_holdout_pending"]
        or candidate["serving_gate"].get("promotion_eligible") is not False
        or candidate["serving_gate"].get("quality_claim_permitted") is not False
        or publication["serving_gate"] != candidate["serving_gate"]
        or research["holdout_scored"] is not False
        or research["quality_claim_permitted"] is not False
        or publication["holdout_scored"] is not False
        or publication["quality_claim_permitted"] is not False
        or publication["tracking"].get("status") != "registered_candidate"
        or not publication["tracking"].get("version")
        or not publication["tracking"].get("runs", {}).get("candidate")
    ):
        raise ValueError("candidate is not the frozen pending draft experiment")
    final = research["final_development_validation"]
    counts = final["counts"]
    if (
        counts["train"] != candidate["aggregate"]["matches"]
        or counts["train"] < 3000
        or counts["calibration"] < 300
        or counts["validation"] < 500
        or final["used_for_selection"] is not False
        or parse_time(final["cutoffs"]["validation_end"]) > parse_time(holdout["start_time"])
        or str(manifest["protocol"]["patch_id"]) != holdout["cohort"]["patch_id"]
    ):
        raise ValueError("insufficient or contaminated historical evidence")
    name = candidate["selected_name"]
    metrics, comparisons = final["metrics"], final["comparisons"][name]
    for baseline in ("causal_side_prior", "clock_only", "exact_active_prior"):
        difference = comparisons[baseline]
        numbers = [difference["improvement_logloss"], *difference["match_bootstrap_ci95"]]
        if (
            any(type(n) not in (int, float) or not math.isfinite(n) for n in numbers)
            or numbers[0] < 0.005
            or numbers[1] <= 0
            or metrics[name]["matches"] != counts["validation"]
            or metrics[baseline]["matches"] != counts["validation"]
            or metrics[name]["brier"] > metrics[baseline]["brier"]
        ):
            raise ValueError("historical comparison does not support a pilot")
    review = {
        "schema_version": 1,
        "policy": POLICY,
        "candidate_release_id": candidate["release_id"],
        "previous_release_id": manifest["champion"]["release_id"],
        "research_report_hash": canonical_hash(research),
        "ready_hash": canonical_hash(ready),
        "holdout_protocol_checksum": holdout["checksum"],
        "holdout_evaluated": False,
        "quality_claim_permitted": False,
        "supported_patch_id": holdout["cohort"]["patch_id"],
        "counts": counts,
        "historical_metrics": {
            key: {k: metrics[key][k] for k in ("matches", "logloss", "brier", "auc")}
            for key in (
                name,
                "causal_side_prior",
                "clock_only",
                "exact_active_prior",
                "causal_hero_meta",
            )
        },
        "historical_comparisons": comparisons,
        "tracking": publication["tracking"],
        "limitations": [
            "Historical development evidence only; prospective validation remains pending.",
            "No established advantage over the simpler causal hero-meta baseline.",
            "Draft-only estimate: scores, economy and game events do not change this prediction.",
        ],
    }
    review["checksum"] = canonical_hash(review)
    return pilot_from_review(candidate, review), review, candidate, publication


def pilot_from_review(candidate, review):
    """One exact immutable representation; activation does not trust a modified copy."""
    pilot = {k: deepcopy(v) for k, v in candidate.items() if k not in ("release_id", "checksum")}
    pilot["serving_gate"] = {
        "status": "EXPERIMENTAL",
        "reason": REASON,
        "promotion_eligible": False,
        "quality_claim_permitted": False,
        "reasons": ["prospective_holdout_pending"],
    }
    pilot["experimental_release"] = {
        "schema_version": 1,
        "forecast_scope": "draft_only",
        "candidate_release_id": candidate["release_id"],
        "previous_release_id": review["previous_release_id"],
        "patch_id": review["supported_patch_id"],
        "review_checksum": review["checksum"],
        "holdout_protocol_checksum": review["holdout_protocol_checksum"],
    }
    pilot["release_id"] = "draft-meta-" + canonical_hash(pilot)
    pilot["checksum"] = canonical_hash(pilot)
    ModelBundle.from_dict(pilot)
    return pilot


def activate(storage, prepared, expected_champion):
    pilot, review, candidate, publication = prepared
    # The prepared tuple comes from verified archived files, not command-line flags.
    ModelBundle.from_dict(pilot)
    if (
        review.get("checksum")
        != canonical_hash({k: v for k, v in review.items() if k != "checksum"})
        or review.get("policy") != POLICY
        or review.get("quality_claim_permitted") is not False
        or review.get("holdout_evaluated") is not False
        or review.get("candidate_release_id") != candidate["release_id"]
        or review.get("research_report_hash") != candidate["research_report_hash"]
        or review.get("tracking") != publication["tracking"]
        or pilot != pilot_from_review(candidate, review)
    ):
        raise ValueError("pilot differs from reviewed frozen candidate")
    if review["previous_release_id"] != expected_champion:
        raise ValueError("pilot was reviewed against a different champion")
    with storage.connect() as c:
        c.execute("SELECT pg_advisory_xact_lock(81001)")
        pointer = c.execute("SELECT * FROM model_default WHERE id=1 FOR UPDATE").fetchone()
        row = c.execute(
            "SELECT m.bundle,p.report FROM models m JOIN model_publications p USING(release_id) "
            "WHERE m.release_id=%s",
            (candidate["release_id"],),
        ).fetchone()
        if not row or row["bundle"] != candidate or row["report"] != publication:
            raise ValueError("registered candidate differs from reviewed research")
        if pointer["release_id"] == pilot["release_id"]:
            stored = c.execute(
                "SELECT bundle FROM models WHERE release_id=%s", (pilot["release_id"],)
            ).fetchone()
            if not stored or stored["bundle"] != pilot:
                raise ValueError("immutable pilot release conflict")
            return {"release_id": pilot["release_id"], "already_active": True}
        if pointer["release_id"] != expected_champion:
            raise ValueError("champion compare-and-swap conflict")
        c.execute(
            "INSERT INTO models(release_id,bundle) VALUES(%s,%s) ON CONFLICT DO NOTHING",
            (pilot["release_id"], Jsonb(pilot)),
        )
        if (
            c.execute(
                "SELECT bundle FROM models WHERE release_id=%s", (pilot["release_id"],)
            ).fetchone()["bundle"]
            != pilot
        ):
            raise ValueError("immutable pilot release conflict")
        c.execute(
            "UPDATE model_default SET release_id=%s,revision=revision+1,"
            "activated_at=clock_timestamp() WHERE id=1",
            (pilot["release_id"],),
        )
        c.execute(
            "INSERT INTO model_activation_events(operation,previous_release_id,release_id,evidence) "
            "VALUES('EXPERIMENTAL_ACTIVATION',%s,%s,%s)",
            (expected_champion, pilot["release_id"], Jsonb(review)),
        )
    return {
        "release_id": pilot["release_id"],
        "previous": expected_champion,
        "status": "EXPERIMENTAL",
        "quality_claim_permitted": False,
        "existing_sessions": "remain_pinned",
        "already_active": False,
    }


def rollback(storage, expected_active):
    with storage.connect() as c:
        c.execute("SELECT pg_advisory_xact_lock(81001)")
        pointer = c.execute("SELECT * FROM model_default WHERE id=1 FOR UPDATE").fetchone()
        if pointer["release_id"] != expected_active:
            raise ValueError("champion compare-and-swap conflict")
        active = c.execute(
            "SELECT bundle FROM models WHERE release_id=%s", (expected_active,)
        ).fetchone()["bundle"]
        ModelBundle.from_dict(active)
        if active.get("serving_gate", {}).get("status") != "EXPERIMENTAL":
            raise ValueError("rollback requires an experimental active release")
        previous_id = active["experimental_release"]["previous_release_id"]
        previous = c.execute(
            "SELECT bundle FROM models WHERE release_id=%s", (previous_id,)
        ).fetchone()
        if (
            not previous
            or ModelBundle.from_dict(previous["bundle"]).payload["serving_gate"]["status"]
            != "PASSED"
        ):
            raise ValueError("previous release unavailable or not admitted")
        c.execute(
            "UPDATE model_default SET release_id=%s,revision=revision+1,"
            "activated_at=clock_timestamp() WHERE id=1",
            (previous_id,),
        )
        c.execute(
            "INSERT INTO model_activation_events(operation,previous_release_id,release_id,evidence) "
            "VALUES('EXPERIMENTAL_ROLLBACK',%s,%s,%s)",
            (expected_active, previous_id, Jsonb({"existing_sessions": "remain_pinned"})),
        )
    return {
        "release_id": previous_id,
        "previous": expected_active,
        "existing_sessions": "remain_pinned",
    }
