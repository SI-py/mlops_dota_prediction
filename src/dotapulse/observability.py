"""Bounded operational telemetry from PostgreSQL; never evaluate model quality."""

import json
import logging
import re
from collections import Counter, defaultdict
from threading import Lock

from .config import Settings
from .contracts import parse_time

LOG = logging.getLogger(__name__)
MODES = ("LIVE_POLL", "SYNTHETIC_DEMO", "HISTORICAL_REPLAY", "OTHER")
ROLES = ("collector", "relay", "demo", "outcome", "inference", "on_demand", "steam_collector", "league_collector", "ranked_collector")
REASONS = (
    "INVALID_SOURCE_ROW",
    "FUTURE_SOURCE_TIMESTAMP",
    "LATE_OBSERVATION",
    "SOURCE_CONFLICT",
    "CLOCK_REGRESSION",
    "INVALID_ENVELOPE",
    "UNKNOWN_INPUT",
    "INPUT_HASH_CONFLICT",
    "SESSION_SEQUENCE_GAP",
    "BATCH_OUTCOME_CORRECTION",
    "OUTCOME_CONFLICT",
    "OTHER",
)
SCORE_BUCKETS = (0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1)
LATENCY_BUCKETS = (0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 180)
ALERT_NAMES = frozenset(
    (
        "DotaPulsePostgresUnavailable",
        "DotaPulseInferenceUnavailable",
        "DotaPulseInferenceBacklog",
        "DotaPulseCollectorStale",
        "DotaPulseApiUnavailable",
        "DotaPulseOutboxBacklog",
        "DatasourceNoData",
        "DatasourceError",
    )
)
AGE_BUCKETS = (30, 60, 120, 180, 300, 600, 1800, 3600)


class Exposition:
    def __init__(self):
        self.lines = []
        self.declared = set()

    def sample(self, name, value, labels=None, kind="gauge"):
        name = "dotapulse_" + name
        if name not in self.declared:
            self.lines.extend(
                [
                    f"# HELP {name} DotaPulse operational {name.removeprefix('dotapulse_')}.",
                    f"# TYPE {name} {kind}",
                ]
            )
            self.declared.add(name)
        suffix = (
            "{"
            + ",".join(f"{k}={json.dumps(str(v))}" for k, v in sorted((labels or {}).items()))
            + "}"
            if labels
            else ""
        )
        self.lines.append(f"{name}{suffix} {float(value):.12g}")

    def histogram(self, name, row, buckets, labels=None):
        full = "dotapulse_" + name
        if full not in self.declared:
            self.lines.extend(
                [f"# HELP {full} DotaPulse operational {name}.", f"# TYPE {full} histogram"]
            )
            self.declared.add(full)
        for suffix in ("_bucket", "_sum", "_count"):
            self.declared.add(full + suffix)
        for index, bound in enumerate(buckets):
            self.sample(name + "_bucket", row[f"b{index}"], {**(labels or {}), "le": str(bound)})
        self.sample(name + "_bucket", row["n"], {**(labels or {}), "le": "+Inf"})
        self.sample(name + "_sum", row["total"], labels)
        self.sample(name + "_count", row["n"], labels)

    def source_age(self, row, buckets):
        """Current population gauges, deliberately not counter-histogram families."""
        for index, bound in enumerate(buckets):
            self.sample(
                "live_source_age_matches", row[f"b{index}"], {"max_age_seconds": str(bound)}
            )
        self.sample("live_source_age_matches", row["n"], {"max_age_seconds": "+Inf"})
        self.sample("live_source_age_sum_seconds", row["total"])

    def render(self):
        return "\n".join(self.lines) + "\n"


def histogram_sql(expression, buckets):
    return ",".join(
        ["count(*) AS n", f"coalesce(sum({expression}),0) AS total"]
        + [
            f"count(*) FILTER(WHERE {expression}<={bound}) AS b{i}"
            for i, bound in enumerate(buckets)
        ]
    )


def database_metrics(storage):
    """Read-only snapshot. Latency ends at application inferred_at, before DB commit.

    Source age buckets are current-population gauges: use directly, never rate().
    Inference latency uses actual admitted_at only; legacy admission is not invented.
    """
    out = Exposition()
    settings = getattr(storage, "settings", Settings.from_env())
    with storage.connect() as c:
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        c.execute("SET LOCAL statement_timeout = '3000ms'")
        c.execute("SET LOCAL lock_timeout = '500ms'")
        out.sample("postgres_up", 1)
        batch = c.execute(
            "SELECT to_regclass('batch_revisions') IS NOT NULL AS revisions,to_regclass('batch_receipts') IS NOT NULL AS receipts,to_regclass('batch_canonical') IS NOT NULL AS canonical"
        ).fetchone()
        out.sample("batch_initialized", int(batch["revisions"]))
        if batch["revisions"]:
            out.sample(
                "batch_pending_revisions",
                c.execute(
                    "SELECT count(*) n FROM batch_revisions WHERE projected_at IS NULL"
                ).fetchone()["n"],
            )
        if batch["canonical"]:
            out.sample(
                "batch_canonical_matches",
                c.execute("SELECT count(*) n FROM batch_canonical").fetchone()["n"],
            )
        if batch["receipts"]:
            out.sample(
                "batch_last_normalized_timestamp_seconds",
                c.execute(
                    "SELECT coalesce(extract(epoch from max(normalized_at)),0) n FROM batch_receipts"
                ).fetchone()["n"],
            )
        out.sample(
            "meta_last_published_timestamp_seconds",
            c.execute(
                "SELECT coalesce(extract(epoch from max(published_at)),0) n FROM meta_snapshots"
            ).fetchone()["n"],
        )
        model = c.execute(
            "SELECT m.bundle->>'model_kind' AS kind FROM model_default d JOIN models m USING(release_id) WHERE d.id=1"
        ).fetchone()
        kind = {
            "cohort_prior_no_meta_v1": "prior",
            "draft_meta_clock_v1": "draft_v1",
            "draft_residual_v2": "draft_v2",
            "live_score_logistic_v1": "live_score",
        }.get(model["kind"] if model else None, "unknown")
        out.sample("active_model_info", 1, {"model_kind": kind})

        heartbeats = {
            r["role"]: r
            for r in c.execute(
                "SELECT role,extract(epoch from updated_at) AS ts,status,detail FROM heartbeats"
            ).fetchall()
        }
        for role in ROLES:
            if role in ("steam_collector", "league_collector", "ranked_collector") and role not in heartbeats:
                continue
            row = heartbeats.get(role, {})
            out.sample("worker_heartbeat_timestamp_seconds", row.get("ts", 0), {"role": role})
            out.sample("worker_healthy", int(row.get("status") == "ok"), {"role": role})
        for role, provider in (("collector", "opendota"), ("steam_collector", "steam"), ("league_collector", "valve_league"), ("ranked_collector", "valve_ranked")):
            if role in heartbeats:
                success = heartbeats[role]["detail"].get("last_success")
                out.sample(
                    "live_source_last_success_timestamp_seconds",
                    parse_time(success).timestamp() if success else 0,
                    {"provider": provider},
                )
        last = heartbeats.get("collector", {}).get("detail", {}).get("last_success")
        out.sample(
            "collector_last_success_timestamp_seconds", parse_time(last).timestamp() if last else 0
        )
        out.sample("collector_enabled", int(settings.live_enabled))
        topics = {
            "dotapulse.observations.v1": "observations",
            "dotapulse.predictions.v1": "predictions",
            "dotapulse.dlq.v1": "dlq",
        }
        pending = defaultdict(lambda: [0, 0])
        for row in c.execute(
            "SELECT topic,count(*) AS n,coalesce(max(extract(epoch from now()-created_at)),0) AS age FROM outbox WHERE sent_at IS NULL GROUP BY topic"
        ).fetchall():
            key = topics.get(row["topic"], "other")
            pending[key][0] += row["n"]
            pending[key][1] = max(pending[key][1], row["age"])
        for topic in (*topics.values(), "other"):
            out.sample("outbox_pending", pending[topic][0], {"topic": topic})
            out.sample("outbox_oldest_pending_age_seconds", pending[topic][1], {"topic": topic})
        catalog = c.execute(
            "SELECT count(*) AS present,count(*) FILTER(WHERE source_updated_at>now()-%s*interval '1 second') AS fresh,count(*) FILTER(WHERE eligibility_reason IS NULL AND source_updated_at>now()-%s*interval '1 second') AS eligible FROM catalog WHERE present",
            (settings.stale_seconds, settings.stale_seconds),
        ).fetchone()
        for state, count in catalog.items():
            out.sample("live_catalog_matches", count, {"state": state})
        out.source_age(
            c.execute(
                "SELECT "
                + histogram_sql(
                    "greatest(0,extract(epoch from now()-source_updated_at))", AGE_BUCKETS
                )
                + " FROM catalog WHERE present"
            ).fetchone(),
            AGE_BUCKETS,
        )
        budget = c.execute(
            "SELECT count(*) FILTER(WHERE requested_at>now()-interval '1 day') AS day,count(*) FILTER(WHERE requested_at>now()-interval '1 minute') AS minute FROM api_budget"
        ).fetchone()
        for window, cap in (("day", settings.daily_budget), ("minute", settings.minute_budget)):
            out.sample("source_budget_remaining", max(0, cap - budget[window]), {"window": window})
        out.sample(
            "source_blocked_seconds",
            c.execute(
                "SELECT coalesce(greatest(0,extract(epoch from blocked_until-now())),0) AS n FROM source_limits WHERE id=1"
            ).fetchone()["n"],
        )
        quarantine = Counter()
        for row in c.execute(
            "SELECT reason,count(*) AS n FROM quarantine GROUP BY reason"
        ).fetchall():
            quarantine[row["reason"] if row["reason"] in REASONS else "OTHER"] += row["n"]
        for reason in REASONS:
            out.sample("quarantine_records", quarantine[reason], {"reason": reason})
        coverage = c.execute(
            "SELECT count(DISTINCT s.source_match_id) AS observed,count(DISTINCT s.source_match_id) FILTER(WHERE EXISTS(SELECT 1 FROM match_outcomes o WHERE o.source_match_id=s.source_match_id)) AS labeled FROM analysis_sessions s WHERE source_mode='LIVE_POLL'"
        ).fetchone()
        for state, count in coverage.items():
            out.sample("label_coverage_matches", count, {"state": state})
        for mode in MODES:
            # OTHER is a fixed bucket; arbitrary persisted source modes never become labels.
            where = "s.source_mode=%s" if mode != "OTHER" else "NOT(s.source_mode=ANY(%s))"
            args = (mode,) if mode != "OTHER" else (list(MODES[:-1]),)
            labels = {"source_mode": mode}
            out.sample(
                "sessions",
                c.execute(
                    "SELECT count(*) n FROM analysis_sessions s WHERE " + where, args
                ).fetchone()["n"],
                labels,
            )
            pending = c.execute(
                "SELECT count(*) n,coalesce(max(extract(epoch from now()-o.admitted_at)),0) age FROM source_observations o JOIN analysis_sessions s USING(analysis_session_id) WHERE "
                + where
                + " AND s.status NOT IN ('STOPPED','PAUSED','QUARANTINED') AND NOT EXISTS(SELECT 1 FROM decisions d WHERE d.analysis_session_id=o.analysis_session_id AND d.session_seq=o.session_seq)",
                args,
            ).fetchone()
            out.sample("inference_pending", pending["n"], labels)
            out.sample("inference_oldest_pending_age_seconds", pending["age"], labels)
            base = (
                " FROM decisions d JOIN analysis_sessions s USING(analysis_session_id) WHERE "
                + where
            )
            for outcome, predicate in (
                ("scored", "d.decision->>'prediction_status'='AVAILABLE'"),
                ("unavailable", "d.decision->>'prediction_status'='UNAVAILABLE'"),
                (
                    "other",
                    "coalesce(d.decision->>'prediction_status','') NOT IN ('AVAILABLE','UNAVAILABLE')",
                ),
            ):
                out.sample(
                    "decisions",
                    c.execute("SELECT count(*) n" + base + " AND " + predicate, args).fetchone()[
                        "n"
                    ],
                    {**labels, "outcome": outcome},
                )
            score = "(d.decision->>'probability_radiant')::double precision"
            out.histogram(
                "score_probability",
                c.execute(
                    "SELECT "
                    + histogram_sql(score, SCORE_BUCKETS)
                    + base
                    + " AND d.decision->>'prediction_status'='AVAILABLE' AND "
                    + score
                    + " BETWEEN 0 AND 1",
                    args,
                ).fetchone(),
                SCORE_BUCKETS,
                labels,
            )
            latency_base = (
                " FROM decisions d JOIN analysis_sessions s USING(analysis_session_id) JOIN source_observations o ON o.analysis_session_id=d.analysis_session_id AND o.session_seq=d.session_seq WHERE "
                + where
            )
            out.histogram(
                "inference_admission_to_inferred_seconds",
                c.execute(
                    "SELECT "
                    + histogram_sql(
                        "extract(epoch from (d.decision->>'inferred_at')::timestamptz-o.admitted_at)",
                        LATENCY_BUCKETS,
                    )
                    + latency_base
                    + " AND o.admitted_at IS NOT NULL AND (d.decision->>'inferred_at')::timestamptz>=o.admitted_at",
                    args,
                ).fetchone(),
                LATENCY_BUCKETS,
                labels,
            )
            out.sample(
                "inference_legacy_decisions",
                c.execute(
                    "SELECT count(*) n" + latency_base + " AND o.admitted_at IS NULL", args
                ).fetchone()["n"],
                labels,
            )
    return out


def scrape(storage):
    try:
        return database_metrics(storage).render()
    except Exception:  # noqa: BLE001 - scrape failure must remain observable without secrets
        # Never publish fabricated zero gauges or exception details (which may contain secrets).
        LOG.warning("metrics_database_unavailable")
        out = Exposition()
        out.sample("postgres_up", 0)
        return out.render()


class RequestMetrics:
    """Process-local API counters reset on restart; path identifiers are never labels."""

    def __init__(self):
        self.lock = Lock()
        self.counts = Counter()
        self.durations = {}

    def observe(self, route, status, seconds):
        key = (route, str(status // 100) + "xx")
        with self.lock:
            self.counts[key] += 1
            row = self.durations.setdefault(
                key, {"n": 0, "total": 0, **{f"b{i}": 0 for i in range(len(LATENCY_BUCKETS))}}
            )
            row["n"] += 1
            row["total"] += seconds
            for i, bound in enumerate(LATENCY_BUCKETS):
                row[f"b{i}"] += int(seconds <= bound)

    def render(self):
        out = Exposition()
        with self.lock:
            for (route, status), count in sorted(self.counts.items()):
                labels = {"route": route, "status": status}
                out.sample("api_requests_total", count, labels, kind="counter")
                out.histogram(
                    "api_request_duration_seconds",
                    self.durations[(route, status)],
                    LATENCY_BUCKETS,
                    labels,
                )
        return out.render()


def sanitize_alerts(payload):
    """Keep only fixed-format fingerprints and transition states, discard annotations/URLs."""
    if (
        not isinstance(payload, dict)
        or not isinstance(payload.get("alerts"), list)
        or not 1 <= len(payload["alerts"]) <= 100
    ):
        raise ValueError("Expected 1..100 alerts")
    receipts = []
    for alert in payload["alerts"]:
        if not isinstance(alert, dict):
            raise ValueError("Invalid alert")  # noqa: TRY004 - uniform untrusted payload validation
        fingerprint, state = alert.get("fingerprint"), alert.get("status")
        if (
            not isinstance(fingerprint, str)
            or not re.fullmatch(r"[a-fA-F0-9]{8,64}", fingerprint)
            or state not in ("firing", "resolved")
        ):
            raise ValueError("Invalid fingerprint or alert state")
        starts_at = alert.get("startsAt")
        if not isinstance(starts_at, str) or len(starts_at) > 64:
            raise ValueError("Alert startsAt with timezone is required")
        episode = parse_time(starts_at).isoformat()
        labels = alert.get("labels", {})
        if not isinstance(labels, dict):
            raise ValueError("Invalid labels")  # noqa: TRY004
        name = labels.get("alertname", "OTHER")
        name = name if isinstance(name, str) and name in ALERT_NAMES else "OTHER"
        receipts.append((fingerprint.lower(), state, episode, name))
    return sorted(set(receipts))


def store_alerts(storage, receipts):
    inserted = 0
    with storage.connect() as c:
        c.execute("SET LOCAL statement_timeout = '3000ms'")
        for fingerprint, state, episode, name in receipts:
            result = c.execute(
                "INSERT INTO alert_receipts(fingerprint,state,starts_at,alert_name) VALUES(%s,%s,%s,%s) ON CONFLICT(fingerprint,state,starts_at) DO NOTHING RETURNING id",
                (fingerprint, state, episode, name),
            ).fetchone()
            inserted += int(result is not None)
    LOG.info(
        json.dumps({"event": "alert_receipt", "inserted": inserted, "received": len(receipts)})
    )
    return {"received": len(receipts), "inserted": inserted, "duplicates": len(receipts) - inserted}
