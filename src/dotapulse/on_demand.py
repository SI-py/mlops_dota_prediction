"""Explicit, durable requests over original real snapshots; GET never predicts.

Archived jobs own their results. Current jobs use ordinary admission and scored
observations. Neither path rewrites old decisions, pins, source time or outcomes.
"""

import hashlib
import json
import uuid
from datetime import timedelta
from pathlib import Path

from psycopg.types.json import Jsonb

from .contracts import (
    canonical_hash,
    live_eligibility,
    normalize_live,
    parse_time,
    source_metadata,
    utcnow,
)
from .live_state import supports_live_cohort
from .model import ModelBundle
from .retrospective import protected_start
from .serving import patch_for_observation
from .storage import wire

ARCHIVED = "ARCHIVED_SNAPSHOT_ESTIMATE"
CURRENT = "CURRENT"
MAX_CANDIDATES = 200
MAX_PENDING = 20
MAX_ATTEMPTS = 3
LEASE_SECONDS = 30
WAIT_SECONDS = 180
PENDING = ("QUEUED", "RUNNING", "WAITING_LIVE")


def _active(c):
    row = c.execute(
        "SELECT d.*,m.bundle FROM model_default d JOIN models m USING(release_id) WHERE d.id=1"
    ).fetchone()
    if not row:
        return None, None
    return row, ModelBundle.from_dict(row["bundle"])


def _identity(identity, obs, release, purpose, revision):
    return str(
        uuid.uuid5(
            uuid.NAMESPACE_URL,
            canonical_hash(
                [
                    identity,
                    obs["source_observation_id"],
                    release,
                    purpose,
                    revision if purpose == CURRENT else None,
                ]
            ),
        )
    )


def _input_hash(obs):
    fields = (
        "source_match_id", "source_lobby_id", "source_updated_at", "source_observation_id",
        "semantic_hash", "game_time_s", "data",
    )
    if obs.get("source_provider") in ("valve_league", "valve_ranked"):
        fields += ("league_id",)
    return canonical_hash({key: obs[key] for key in fields})


def _base_reason(obs, model, calendar):
    if model.model_kind != "live_score_logistic_v1":
        return "state_model_required"
    reason = live_eligibility(
        obs, cohort_supported=supports_live_cohort(model.payload, obs["data"])
    )
    if reason:
        return reason
    if obs["semantic_hash"] != canonical_hash(
        {"game_time_s": obs["game_time_s"], "data": obs["data"]}
    ):
        return "source_hash_mismatch"
    if not 0 <= obs["game_time_s"] <= 2400:
        return "unsupported_clock_phase"
    if any(
        type(obs["data"].get(k)) is not int or not 0 <= obs["data"][k] <= 200
        for k in ("radiant_score", "dire_score")
    ):
        return "missing_or_invalid_live_scores"
    if (
        canonical_hash(str(obs["source_match_id"]))
        in model.payload["known_outcome_match_id_hashes"]
    ):
        return "known_training_outcome"
    if (
        calendar.get("calendar_hash") != model.payload["calendar_hash"]
        or patch_for_observation(obs, calendar) != "61"
    ):
        return "unsupported_model_patch"
    return None


def _proofs(c, rows):
    """Verify raw receipts once per timestamp, bounded by the candidate scan."""
    wanted = {}
    for row in rows:
        obs = row["snapshot"]
        wanted.setdefault(parse_time(obs["received_at"]), set()).add(
            (obs.get("source_provider", "opendota"), obs["source_match_id"], obs["source_lobby_id"])
        )
    times = list(wanted)
    if not times:
        return {}
    receipts = c.execute(
        """SELECT id,source_provider,received_at,raw_sha,raw_body FROM raw_receipts
        WHERE source_mode='LIVE_POLL' AND received_at=ANY(%s)
          AND octet_length(raw_body)<=2000000 ORDER BY id LIMIT 200""",
        (times,),
    ).fetchall()
    proofs = {}
    for receipt in receipts:
        provider = receipt.get("source_provider", "opendota")
        if hashlib.sha256(receipt["raw_body"].encode()).hexdigest() != receipt["raw_sha"]:
            continue
        try:
            raw_rows = json.loads(receipt["raw_body"])
            if not isinstance(raw_rows, list) or len(raw_rows) > 1000:
                continue
            expected = wanted[receipt["received_at"]]
            for raw in raw_rows:
                if not isinstance(raw, dict):
                    continue
                try:
                    # Only a prefilter: normalize_live still validates exact types,
                    # timestamps and all features before an input hash becomes proof.
                    source_key = (provider, str(int(raw.get("match_id"))), str(int(raw.get("lobby_id"))))
                    if source_key not in expected:
                        continue
                    obs = normalize_live(raw, receipt["received_at"], source_provider=provider)
                    proofs[(_input_hash(obs), obs["received_at"])] = {
                        "receipt_id": receipt["id"],
                        "source_provider": provider,
                        "raw_sha256": receipt["raw_sha"],
                        "received_at": obs["received_at"],
                    }
                except (ValueError, KeyError, TypeError, OverflowError):
                    continue
        except (ValueError, TypeError):
            continue
    return proofs


def _closed(c, mid):
    return bool(
        c.execute(
            """SELECT 1 FROM known_completed_matches WHERE source_match_id=%s
        UNION ALL SELECT 1 FROM match_outcomes WHERE source_match_id=%s
        UNION ALL SELECT 1 FROM analysis_sessions WHERE source_mode='LIVE_POLL'
          AND source_match_id=%s AND (forecast_closed_at IS NOT NULL OR outcome_status='CONFIRMED'
          OR status IN ('STOPPED','PAUSED','QUARANTINED','COMPLETED','COMPLETED_CONFIRMED')) LIMIT 1""",
            (mid, mid, mid),
        ).fetchone()
    )


def _scan(storage, c, active, model):
    if not model or model.model_kind != "live_score_logistic_v1":
        return []
    now = utcnow()
    calendar = json.loads(Path(storage.settings.calendar_path).read_text())
    cutoff = protected_start()
    rows = c.execute(
        """SELECT cat.* FROM catalog cat WHERE cat.identity LIKE 'LIVE_POLL:%%'
          AND cat.snapshot->'data'->>'game_mode' IN ('1','22')
        ORDER BY (cat.present AND cat.live_freshness_at BETWEEN %s AND %s) DESC,
          NOT EXISTS(SELECT 1 FROM analysis_sessions s
            WHERE COALESCE(s.source_identity,s.identity)=cat.identity) DESC,
          cat.source_updated_at DESC,cat.identity LIMIT %s""",
        (now - timedelta(seconds=storage.settings.stale_seconds), now, MAX_CANDIDATES),
    ).fetchall()
    proofs = _proofs(c, rows)
    result = []
    for row in rows:
        obs = row["snapshot"]
        try:
            if row["eligibility_reason"] in (
                "SOURCE_CONFLICT",
                "CLOCK_REGRESSION",
                "FUTURE_SOURCE_TIMESTAMP",
            ):
                continue
            if _base_reason(obs, model, calendar):
                continue
            proof = proofs.get((_input_hash(obs), obs["received_at"]))
            if not proof:
                continue
            updated, received = parse_time(obs["source_updated_at"]), parse_time(obs["received_at"])
            fresh = (
                row["present"]
                and row["live_freshness_at"] is not None
                and 0 <= (now - row["live_freshness_at"]).total_seconds() <= storage.settings.stale_seconds
                and 0 <= (now - updated).total_seconds() <= storage.settings.stale_seconds
            )
            if (
                fresh
                and received >= active["activated_at"]
                and not _closed(c, obs["source_match_id"])
            ):
                purpose, revision = CURRENT, active["revision"]
            elif updated < cutoff and received < cutoff:
                purpose, revision = ARCHIVED, None
            else:
                continue
            job_id = _identity(row["identity"], obs, model.release_id, purpose, revision)
            result.append(
                {
                    **obs,
                    **source_metadata(obs.get("source_provider", "opendota")),
                    "identity": row["identity"],
                    "source_identity": row["identity"],
                    "source_mode": "LIVE_POLL",
                    "candidate_id": job_id,
                    "job_id": job_id,
                    "purpose": purpose,
                    "model_release_id": model.release_id,
                    "activation_revision": revision,
                    "processing_state": None,
                    "snapshot": obs,
                    "input_hash": _input_hash(obs),
                    "provenance": proof,
                }
            )
        except (ValueError, KeyError, TypeError, OverflowError):
            continue
    if result:
        jobs = {
            str(r["job_id"]): r["status"]
            for r in c.execute(
                "SELECT job_id,status FROM on_demand_jobs WHERE job_id=ANY(%s)",
                ([uuid.UUID(r["job_id"]) for r in result],),
            ).fetchall()
        }
        for item in result:
            item["processing_state"] = jobs.get(item["job_id"])
    return result


def candidates(storage):
    with storage.connect() as c:
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        active, model = _active(c)
        items = _scan(storage, c, active, model)
        tracking = storage.live_tracking(c)
        items = [
            item for item in items
            if item["purpose"] != CURRENT or item["processing_state"] is not None
            or tracking.allows(item["source_match_id"])
        ]
    return wire(
        {
            "items": items,
            "evaluated_at": utcnow(),
            "model_release_id": model.release_id if model else None,
            "activation_revision": active["revision"] if active else None,
            "scan_limit": MAX_CANDIDATES,
        }
    )


def _view(storage, c, row):
    if row is None:
        return None
    view = {
        key: row.get(key)
        for key in (
            "purpose",
            "status",
            "source_identity",
            "source_match_id",
            "model_release_id",
            "activation_revision",
            "snapshot",
            "result",
            "reason",
            "analysis_session_id",
            "created_at",
            "updated_at",
            "completed_at",
            "attempts",
        )
    }
    view.update(
        job_id=str(row["job_id"]),
        candidate_id=str(row["job_id"]),
        processing_state=row["status"],
        forecast_availability=None,
    )
    # Provenance was verified before insertion; tag the public projection only.
    metadata = source_metadata(row["snapshot"].get("source_provider", "opendota"))
    view.update(metadata)
    view["snapshot"] = {**row["snapshot"], **metadata, "source_mode": "LIVE_POLL"}
    if row["purpose"] == CURRENT:
        view["result"] = None  # A stored result is never itself evidence of current availability.
        if row.get("analysis_session_id"):
            session = c.execute(
                "SELECT * FROM analysis_sessions WHERE analysis_session_id=%s",
                (row["analysis_session_id"],),
            ).fetchone()
            current = storage._session_view(c, session)
            if current:
                availability = current["forecast_availability"]
                if current.get("semantic_hash") != row["snapshot"]["semantic_hash"]:
                    availability = {
                        "status": "not_supported",
                        "reason": "candidate_superseded",
                        "available_current_forecast": False,
                        "can_forecast": False,
                        "scope": "live_state",
                    }
                view["forecast_availability"] = availability
                if row["status"] == "SUCCEEDED" and availability["available_current_forecast"]:
                    view["result"] = row["result"]
        if view["forecast_availability"] is None:
            view["forecast_availability"] = {
                "status": "pending",
                "reason": row["reason"] or "awaiting_live_decision",
                "available_current_forecast": False,
                "can_forecast": False,
                "scope": "live_state",
            }
    return wire(view)


def get_job(storage, job_id):
    job_id = uuid.UUID(str(job_id))
    with storage.connect() as c:
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        row = c.execute("SELECT * FROM on_demand_jobs WHERE job_id=%s", (job_id,)).fetchone()
        return _view(storage, c, row)


def request_job(storage, candidate_id):
    candidate_id = uuid.UUID(str(candidate_id))
    with storage.connect() as c:
        c.execute("SELECT pg_advisory_xact_lock(81001)")
        existing = c.execute(
            "SELECT * FROM on_demand_jobs WHERE job_id=%s", (candidate_id,)
        ).fetchone()
        if existing:
            return _view(storage, c, existing)
        active, model = _active(c)
        candidate = next(
            (r for r in _scan(storage, c, active, model) if r["candidate_id"] == str(candidate_id)),
            None,
        )
        if candidate is None:
            raise ValueError("candidate_changed")
        if candidate["purpose"] == CURRENT and not storage.has_live_tracking_room(
            c, candidate["source_match_id"]
        ):
            raise ValueError("live_tracking_capacity")
        pending = c.execute(
            "SELECT count(*) n FROM on_demand_jobs WHERE status=ANY(%s)", (list(PENDING),)
        ).fetchone()["n"]
        if pending >= MAX_PENDING:
            raise ValueError("capacity_exceeded")
        row = c.execute(
            """INSERT INTO on_demand_jobs(job_id,source_identity,source_match_id,source_observation_id,
              input_hash,model_release_id,model_checksum,purpose,activation_revision,snapshot,provenance)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
            (
                candidate_id,
                candidate["source_identity"],
                candidate["source_match_id"],
                candidate["source_observation_id"],
                candidate["input_hash"],
                model.release_id,
                model.to_dict()["checksum"],
                candidate["purpose"],
                candidate["activation_revision"],
                Jsonb(candidate["snapshot"]),
                Jsonb(candidate["provenance"]),
            ),
        ).fetchone()
        if candidate["purpose"] == CURRENT:
            storage.track_live_match(c, candidate["source_match_id"], candidate["source_updated_at"])
        return _view(storage, c, row)


def _verified_input(storage, c, job, model):
    obs = job["snapshot"]
    if (
        _input_hash(obs) != job["input_hash"]
        or model.to_dict()["checksum"] != job["model_checksum"]
    ):
        return None, "pinned_input_or_model_mismatch"
    receipt = c.execute(
        "SELECT source_mode,source_provider,received_at,raw_sha,raw_body FROM raw_receipts WHERE id=%s AND octet_length(raw_body)<=2000000",
        (job["provenance"]["receipt_id"],),
    ).fetchone()
    if (
        not receipt
        or receipt["source_mode"] != "LIVE_POLL"
        or receipt["source_provider"] != obs.get("source_provider", "opendota")
        or receipt["source_provider"] != job["provenance"].get("source_provider", "opendota")
        or receipt["raw_sha"] != job["provenance"]["raw_sha256"]
        or hashlib.sha256(receipt["raw_body"].encode()).hexdigest() != receipt["raw_sha"]
        or receipt["received_at"] != parse_time(obs["received_at"])
    ):
        return None, "raw_receipt_provenance_mismatch"
    raw_rows = json.loads(receipt["raw_body"])
    if not isinstance(raw_rows, list) or len(raw_rows) > 1000:
        return None, "raw_receipt_provenance_mismatch"
    found = False
    for raw in raw_rows:
        try:
            normalized = normalize_live(raw, receipt["received_at"], source_provider=receipt["source_provider"])
            if _input_hash(normalized) == job["input_hash"]:
                found = True
                break
        except (ValueError, TypeError, KeyError, OverflowError):
            continue
    if not found:
        return None, "raw_receipt_provenance_mismatch"
    calendar = json.loads(Path(storage.settings.calendar_path).read_text())
    reason = _base_reason(obs, model, calendar)
    if reason:
        return None, reason
    if job["purpose"] == ARCHIVED:
        cutoff = protected_start()
        if (
            parse_time(obs["source_updated_at"]) >= cutoff
            or parse_time(obs["received_at"]) >= cutoff
        ):
            return None, "protected_window"
    return {
        **obs,
        "eligibility_reason": None,
        "patch_id": patch_for_observation(obs, calendar),
        "quality": {**obs.get("quality", {}), "calendar_hash": calendar["calendar_hash"]},
    }, None


def _finish(c, job, status, *, result=None, reason=None, session_id=None):
    return c.execute(
        """UPDATE on_demand_jobs SET status=%s,result=%s,reason=%s,
          analysis_session_id=COALESCE(%s,analysis_session_id),updated_at=clock_timestamp(),
          completed_at=CASE WHEN %s IN ('SUCCEEDED','UNAVAILABLE','FAILED') THEN clock_timestamp() ELSE NULL END,
          lease_token=NULL,lease_until=NULL,next_check_at=clock_timestamp()+interval '1 second'
        WHERE job_id=%s AND status NOT IN ('SUCCEEDED','UNAVAILABLE','FAILED') RETURNING *""",
        (
            status,
            Jsonb(result) if result is not None else None,
            reason,
            session_id,
            status,
            job["job_id"],
        ),
    ).fetchone()


def _current_result(storage, c, job):
    session = c.execute(
        "SELECT * FROM analysis_sessions WHERE analysis_session_id=%s",
        (job["analysis_session_id"],),
    ).fetchone()
    view = storage._session_view(c, session)
    if not view:
        return None, "analysis_session_missing"
    if view.get("model_release_id") != job["model_release_id"]:
        return None, "model_binding_mismatch"
    if view.get("semantic_hash") != job["snapshot"]["semantic_hash"]:
        return None, "candidate_superseded"
    availability = view["forecast_availability"]
    if availability["available_current_forecast"]:
        return {
            **view["current_decision"],
            "current_forecast": True,
            "forecast_origin": "LIVE_OBSERVATION",
            "quality_claim_permitted": False,
        }, None
    if availability["status"] == "pending":
        return None, None
    return None, availability["reason"] or "current_forecast_unavailable"


def process_next(storage, fallback_model):
    """Claim durably, then do real work. A crash leaves a bounded recoverable lease."""
    with storage.connect() as c:
        c.execute("SELECT pg_advisory_xact_lock(81001)")
        job = c.execute(
            """SELECT * FROM on_demand_jobs WHERE
            (status IN ('QUEUED','WAITING_LIVE') AND next_check_at<=clock_timestamp()) OR
            (status='RUNNING' AND lease_until<clock_timestamp())
            ORDER BY next_check_at,created_at,job_id LIMIT 1 FOR UPDATE SKIP LOCKED"""
        ).fetchone()
        if not job:
            return None
        if job["status"] == "WAITING_LIVE":
            result, reason = _current_result(storage, c, job)
            if result:
                row = _finish(c, job, "SUCCEEDED", result=result)
            elif reason or (utcnow() - job["created_at"]).total_seconds() > WAIT_SECONDS:
                row = _finish(c, job, "UNAVAILABLE", reason=reason or "live_decision_timeout")
            else:
                row = _finish(c, job, "WAITING_LIVE")
            return _view(storage, c, row)
        if job["attempts"] >= MAX_ATTEMPTS:
            return _view(storage, c, _finish(c, job, "FAILED", reason="worker_attempts_exhausted"))
        token = uuid.uuid4()
        job = c.execute(
            """UPDATE on_demand_jobs SET status='RUNNING',attempts=attempts+1,
              lease_token=%s,lease_until=clock_timestamp()+%s*interval '1 second',updated_at=clock_timestamp()
              WHERE job_id=%s RETURNING *""",
            (token, LEASE_SECONDS, job["job_id"]),
        ).fetchone()
    try:
        with storage.connect() as c:
            c.execute("SELECT pg_advisory_xact_lock(81001)")
            locked = c.execute(
                "SELECT * FROM on_demand_jobs WHERE job_id=%s FOR UPDATE", (job["job_id"],)
            ).fetchone()
            if locked["status"] != "RUNNING" or locked["lease_token"] != token:
                return _view(storage, c, locked)
            bundle = c.execute(
                "SELECT bundle FROM models WHERE release_id=%s", (job["model_release_id"],)
            ).fetchone()
            model = ModelBundle.from_dict(bundle["bundle"])
            obs, reason = _verified_input(storage, c, job, model)
            if reason:
                return _view(storage, c, _finish(c, job, "UNAVAILABLE", reason=reason))
            if job["purpose"] == ARCHIVED:
                prediction = model.predict(obs)
                result = {
                    **prediction,
                    "model_release_id": model.release_id,
                    "forecast_origin": ARCHIVED,
                    "current_forecast": False,
                    "quality_claim_permitted": False,
                    "inferred_at": utcnow().isoformat(),
                    "source_updated_at": obs["source_updated_at"],
                    **source_metadata(obs.get("source_provider", "opendota")),
                    "received_at": obs["received_at"],
                    "source_semantic_hash": obs["semantic_hash"],
                    "game_time_s": obs["game_time_s"],
                    "observed_state": {k: obs["data"][k] for k in ("radiant_score", "dire_score")},
                }
                status = (
                    "SUCCEEDED" if prediction["prediction_status"] == "AVAILABLE" else "UNAVAILABLE"
                )
                return _view(
                    storage,
                    c,
                    _finish(
                        c,
                        job,
                        status,
                        result=result,
                        reason=prediction["reason"] if status == "UNAVAILABLE" else None,
                    ),
                )
            active, _ = _active(c)
            cat = c.execute(
                "SELECT * FROM catalog WHERE identity=%s", (job["source_identity"],)
            ).fetchone()
            if (
                not active
                or active["release_id"] != job["model_release_id"]
                or active["revision"] != job["activation_revision"]
            ):
                reason = "model_activation_changed"
            elif (
                not cat
                or not cat["present"]
                or cat["snapshot"]["source_observation_id"] != obs["source_observation_id"]
            ):
                reason = "candidate_changed"
            elif cat["eligibility_reason"] in (
                "SOURCE_CONFLICT",
                "CLOCK_REGRESSION",
                "FUTURE_SOURCE_TIMESTAMP",
            ):
                reason = cat["eligibility_reason"]
            elif cat["live_freshness_at"] is None or any(
                not 0 <= (utcnow() - stamp).total_seconds() <= storage.settings.stale_seconds
                for stamp in (cat["live_freshness_at"], parse_time(obs["source_updated_at"]))
            ):
                reason = "SOURCE_STALE"
            elif parse_time(obs["received_at"]) < active["activated_at"]:
                reason = "pre_activation_input"
            elif _closed(c, obs["source_match_id"]):
                reason = "forecast_closed"
            if reason:
                return _view(storage, c, _finish(c, job, "UNAVAILABLE", reason=reason))
            if not storage.has_live_tracking_room(c, job["source_match_id"]):
                return _view(storage, c, _finish(c, job, "UNAVAILABLE", reason="CAPACITY_LIMITED"))
            sid = storage._admit(
                c, obs, "LIVE_POLL", fallback_model, receipt_id=job["provenance"]["receipt_id"]
            )
            if not sid:
                return _view(
                    storage, c, _finish(c, job, "UNAVAILABLE", reason="live_admission_unavailable")
                )
            job["analysis_session_id"] = sid
            result, reason = _current_result(storage, c, job)
            status = "SUCCEEDED" if result else "UNAVAILABLE" if reason else "WAITING_LIVE"
            return _view(
                storage, c, _finish(c, job, status, result=result, reason=reason, session_id=sid)
            )
    except Exception:
        # Preserve a retryable lease on crashes; the worker never fabricates a result.
        with storage.connect() as c:
            c.execute("SELECT pg_advisory_xact_lock(81001)")
            c.execute(
                """UPDATE on_demand_jobs SET reason='worker_error',updated_at=clock_timestamp()
              WHERE job_id=%s AND status='RUNNING' AND lease_token=%s""",
                (job["job_id"], token),
            )
        raise
