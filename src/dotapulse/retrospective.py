"""Read-only, explicitly post-hoc inference on original archived live inputs.

No outcomes are loaded, no decisions or model bindings are written, and no
result here is eligible for the current-forecast or model-quality counters.
"""

import json
from collections import Counter
from pathlib import Path

from .contracts import archived_source_metadata, canonical_hash, parse_time, utcnow
from .model import ModelBundle
from .serving import patch_for_observation

MAX_OBSERVATIONS = 1000
HOLDOUT_PATH = Path("artifacts/stage3_prospective_holdout.json")


def protected_start():
    protocol = json.loads(HOLDOUT_PATH.read_text())
    checksum = protocol.pop("checksum")
    if canonical_hash(protocol) != checksum:
        raise ValueError("invalid protected-window protocol")
    return parse_time(protocol["start_time"])


def _reason(session, row, cutoff):
    event = row["payload"]
    if not isinstance(event, dict) or not isinstance(event.get("observation"), dict):
        return "invalid_archived_input"
    obs = event.get("observation", {})
    if not isinstance(obs.get("data"), dict):
        return "invalid_archived_input"
    if canonical_hash(event) != row["payload_hash"]:
        return "archived_payload_hash_mismatch"
    try:
        metadata = archived_source_metadata(obs)
    except (ValueError, TypeError):
        return "archived_provenance_mismatch"
    if (
        event.get("analysis_session_id") != session["analysis_session_id"]
        or event.get("input_event_id") != row["input_event_id"]
        or event.get("session_seq") != row["session_seq"]
        or event.get("model_release_id") != session["model_release_id"]
        or event.get("source_mode") != "LIVE_POLL"
        or ("source_mode" in obs and obs["source_mode"] != "LIVE_POLL")
        or obs.get("source_match_id") != session["source_match_id"]
        or obs.get("source_lobby_id") != session["source_lobby_id"]
        or event.get("raw_receipt_id") != row.get("receipt_id")
        or row.get("receipt_mode") != "LIVE_POLL"
        or metadata["source_provider"] != row.get("receipt_provider", "opendota")
        or not row.get("raw_sha")
    ):
        return "archived_provenance_mismatch"
    updated = parse_time(obs["source_updated_at"])
    received = parse_time(obs["received_at"])
    if updated > received or received != parse_time(row["receipt_received_at"]):
        return "archived_timestamp_mismatch"
    # Conservative permanent cutoff: do not open any prospective-window inputs
    # for post-hoc exploration, even after the date on this machine advances.
    if updated >= cutoff or received >= cutoff:
        return "protected_window"
    if obs.get("semantic_hash") != canonical_hash(
        {"game_time_s": obs.get("game_time_s"), "data": obs.get("data")}
    ):
        return "archived_semantic_hash_mismatch"
    return None


def build_retrospective(
    session, rows, model, calendar, cutoff, *, computed_at=None, total_observations=None
):
    total = len(rows) if total_observations is None else total_observations
    selected = sorted(rows, key=lambda row: row["session_seq"])[-MAX_OBSERVATIONS:]
    response = {
        "analysis_session_id": session["analysis_session_id"],
        "source_match_id": session["source_match_id"],
        "forecast_origin": "POST_HOC_ARCHIVED_INPUT",
        "computed_at": (computed_at or utcnow()).isoformat(),
        "current_forecast": False,
        "quality_claim_permitted": False,
        "original_binding": {
            key: session.get(key) for key in ("model_release_id", "patch_id", "binding_policy")
        },
        "retrospective_model": {
            "release_id": model.release_id,
            "checksum": model.to_dict()["checksum"],
            "model_kind": model.model_kind,
            "validation_status": "EXPERIMENTAL",
        },
        "protected_input_cutoff": cutoff.isoformat(),
        "status": "UNAVAILABLE",
        "reason": None,
        "items": [],
        "latest_available": None,
        "available_count": 0,
        "unavailable_count": 0,
        "total_observations": total,
        "truncated": total > len(selected),
        "selected_window": "latest_1000_observations_in_source_sequence",
        "omitted_earlier_observations": max(0, total - len(selected)),
        "known_outcome_manifest_sha256": canonical_hash(
            model.payload.get("known_outcome_match_id_hashes", [])
        ),
        "exclusion_counts": {},
    }
    if session["source_mode"] != "LIVE_POLL" or not session.get("forecast_closed_at"):
        response["reason"] = "completed_real_session_required"
        return response
    if model.model_kind != "live_score_logistic_v1":
        response["reason"] = "active_state_model_required"
        return response
    if calendar.get("calendar_hash") != model.payload["calendar_hash"]:
        response["reason"] = "calendar_contract_mismatch"
        return response
    counts = Counter()
    for row in selected:
        event = row["payload"]
        obs = event.get("observation", {}) if isinstance(event, dict) else {}
        obs = obs if isinstance(obs, dict) else {}
        data = obs.get("data", {}) if isinstance(obs.get("data"), dict) else {}
        item = {
            "session_seq": row["session_seq"],
            "input_event_id": row["input_event_id"],
            "source_updated_at": obs.get("source_updated_at"),
            "received_at": obs.get("received_at"),
            "game_time_s": obs.get("game_time_s"),
            "observed_state": {key: data.get(key) for key in ("radiant_score", "dire_score")},
            "source_semantic_hash": obs.get("semantic_hash"),
            "original_payload_hash": row["payload_hash"],
            "source_receipt_sha": row.get("raw_sha"),
            "source_provider": row.get("receipt_provider", "opendota"),
            "source_adapter": None,
            "prediction_status": "UNAVAILABLE",
            "probability_radiant": None,
            "reason": None,
            "patch_resolution": None,
            "training_membership": "UNKNOWN",
            "provenance_mode": None,
        }
        try:
            reason = _reason(session, row, cutoff)
            if not reason:
                item.update(archived_source_metadata(obs))
                item["provenance_mode"] = (
                    "OBSERVATION_ENVELOPE_AND_RECEIPT"
                    if "source_mode" in obs
                    else "ENVELOPE_AND_RECEIPT"
                )
                member = (
                    canonical_hash(str(obs.get("source_match_id")))
                    in model.payload["known_outcome_match_id_hashes"]
                )
                item["training_membership"] = (
                    "EXCLUDED_KNOWN_OUTCOME" if member else "NOT_IN_KNOWN_OUTCOME_HASHES"
                )
                if member:
                    reason = "known_training_outcome"
            if not reason:
                patch = patch_for_observation(obs, calendar)
                if obs.get("patch_id") not in (None, patch):
                    reason = "archived_patch_conflict"
                else:
                    item["patch_resolution"] = "POST_HOC_CALENDAR_INFERENCE"
                    result = model.predict(
                        {
                            **obs,
                            "patch_id": patch,
                            "quality": {
                                **obs.get("quality", {}),
                                "calendar_hash": calendar["calendar_hash"],
                            },
                        }
                    )
                    reason = (
                        result["reason"] if result["prediction_status"] != "AVAILABLE" else None
                    )
                    if not reason:
                        item.update(
                            prediction_status="AVAILABLE",
                            probability_radiant=result["probability_radiant"],
                            out_of_training_cohort=result["out_of_training_cohort"],
                            training_cohort=result["training_cohort"],
                            supported_serving_domain=result["supported_serving_domain"],
                        )
            item["reason"] = reason or "post_hoc_archived_input_not_original_forecast"
        except (ValueError, TypeError, KeyError, OverflowError):
            item["reason"] = "invalid_archived_input"
        response["items"].append(item)
        if item["prediction_status"] == "AVAILABLE":
            response["available_count"] += 1
            response["latest_available"] = item
        else:
            response["unavailable_count"] += 1
            counts[item["reason"]] += 1
    response["exclusion_counts"] = dict(counts)
    response["status"] = "AVAILABLE" if response["available_count"] else "UNAVAILABLE"
    response["reason"] = None if response["available_count"] else "no_eligible_archived_inputs"
    return response


def session_retrospective(storage, session_id):
    # The model, binding and inputs are read in one database snapshot. A concurrent
    # activation cannot produce a series containing several model releases.
    with storage.connect() as c:
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        session = c.execute(
            """SELECT analysis_session_id,source_match_id,source_lobby_id,source_mode,
            model_release_id,patch_id,binding_policy,forecast_closed_at
            FROM analysis_sessions WHERE analysis_session_id=%s""",
            (session_id,),
        ).fetchone()
        if session is None:
            return None
        active = c.execute(
            "SELECT m.bundle FROM model_default d JOIN models m USING(release_id) WHERE d.id=1"
        ).fetchone()
        if not active:
            raise ValueError("active model unavailable")
        model = ModelBundle.from_dict(active["bundle"])
        total = c.execute(
            "SELECT count(*) AS n FROM source_observations WHERE analysis_session_id=%s",
            (session_id,),
        ).fetchone()["n"]
        rows = c.execute(
            """SELECT o.input_event_id,o.session_seq,o.payload,o.payload_hash,
            r.id AS receipt_id,r.raw_sha,r.source_mode AS receipt_mode,r.source_provider AS receipt_provider,
            r.received_at AS receipt_received_at FROM source_observations o
            LEFT JOIN raw_receipts r ON r.id=o.payload->>'raw_receipt_id'
            WHERE o.analysis_session_id=%s ORDER BY o.session_seq DESC LIMIT %s""",
            (session_id, MAX_OBSERVATIONS),
        ).fetchall()
    calendar = json.loads(Path(storage.settings.calendar_path).read_text())
    return build_retrospective(
        session, rows, model, calendar, protected_start(), total_observations=total
    )


def retrospective_catalog(storage):
    """One bounded read of the archive for discoverability, never 200 HTTP calls."""
    computed_at = utcnow()
    result = {
        "forecast_origin": "POST_HOC_ARCHIVED_INPUT",
        "current_forecast": False,
        "quality_claim_permitted": False,
        "computed_at": computed_at.isoformat(),
        "scope": "latest_200_completed_real_sessions",
        "max_source_observations": 5000,
        "status": "UNAVAILABLE",
        "reason": None,
        "model_release_id": None,
        "total_sessions": 0,
        "eligible_sessions": 0,
        "items": [],
    }
    with storage.connect() as c:
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        active = c.execute(
            "SELECT m.bundle FROM model_default d JOIN models m USING(release_id) WHERE d.id=1"
        ).fetchone()
        if not active:
            result["reason"] = "active_state_model_required"
            return result
        model = ModelBundle.from_dict(active["bundle"])
        result["model_release_id"] = model.release_id
        if model.model_kind != "live_score_logistic_v1":
            result["reason"] = "active_state_model_required"
            return result
        sessions = c.execute(
            """SELECT analysis_session_id,source_match_id,source_lobby_id,source_mode,
            model_release_id,patch_id,binding_policy,forecast_closed_at
            FROM analysis_sessions WHERE source_mode='LIVE_POLL'
            AND forecast_closed_at IS NOT NULL ORDER BY created_at DESC LIMIT 200"""
        ).fetchall()
        result["total_sessions"] = len(sessions)
        ids = [row["analysis_session_id"] for row in sessions]
        counts = {
            row["analysis_session_id"]: row["n"]
            for row in c.execute(
                """SELECT analysis_session_id,count(*) AS n FROM source_observations
                WHERE analysis_session_id=ANY(%s) GROUP BY analysis_session_id""",
                (ids,),
            ).fetchall()
        }
        if sum(counts.values()) > result["max_source_observations"]:
            result["reason"] = "archive_summary_limit_exceeded"
            return result
        rows = c.execute(
            """SELECT o.analysis_session_id,o.input_event_id,o.session_seq,o.payload,o.payload_hash,
            r.id AS receipt_id,r.raw_sha,r.source_mode AS receipt_mode,r.source_provider AS receipt_provider,
            r.received_at AS receipt_received_at FROM source_observations o
            LEFT JOIN raw_receipts r ON r.id=o.payload->>'raw_receipt_id'
            WHERE o.analysis_session_id=ANY(%s) ORDER BY o.analysis_session_id,o.session_seq""",
            (ids,),
        ).fetchall()
    groups = {sid: [] for sid in ids}
    for row in rows:
        groups[row["analysis_session_id"]].append(row)
    calendar = json.loads(Path(storage.settings.calendar_path).read_text())
    cutoff = protected_start()
    for session in sessions:
        sid = session["analysis_session_id"]
        summary = build_retrospective(
            session, groups[sid], model, calendar, cutoff, computed_at=computed_at
        )
        result["items"].append(
            {
                key: summary[key]
                for key in (
                    "analysis_session_id",
                    "source_match_id",
                    "latest_available",
                    "available_count",
                    "unavailable_count",
                    "total_observations",
                    "truncated",
                    "reason",
                )
            }
        )
        result["eligible_sessions"] += bool(summary["available_count"])
    result["status"] = "AVAILABLE"
    return result
