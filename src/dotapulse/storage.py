"""PostgreSQL owns every accepted observation and decision; Kafka is transport."""

from __future__ import annotations

import hashlib
import json
import math
import uuid
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .config import Settings
from .contracts import (
    LIVE_ADAPTERS,
    canonical_hash,
    live_eligibility,
    live_receipt_coverage,
    normalize_live,
    parse_time,
    source_metadata,
    utcnow,
)
from .live_state import supports_live_cohort
from .model import ModelBundle
from .synthetic import STARTER_DEMO_ID, STARTER_PATCH, demo_frame
from .valve_league import parse_ranked_seed

OBSERVATIONS = "dotapulse.observations.v1"
PREDICTIONS = "dotapulse.predictions.v1"
DLQ = "dotapulse.dlq.v1"


def uid():
    return str(uuid.uuid4())


def wire(value):
    if isinstance(value, dict):
        return {k: wire(v) for k, v in value.items()}
    if isinstance(value, list):
        return [wire(v) for v in value]
    return value.isoformat() if hasattr(value, "isoformat") else value


def forecast_availability(view, decision=None, *, stale_seconds=180, model_payload=None):
    """Current live-state forecast eligibility, independent of stored decision history.

    Shared by catalog and session views. Completed/absent/stale snapshots never
    become current merely because an old immutable decision was AVAILABLE.
    """

    def result(status, reason=None):
        return {
            "status": status,
            "scope": "live_state",
            "reason": reason,
            "available_current_forecast": status == "current",
            "can_forecast": status in ("current", "pending"),
        }

    if (
        view.get("forecast_closed_at")
        or view.get("known_completed")
        or view.get("status") in ("COMPLETED", "COMPLETED_CONFIRMED", "STOPPED")
        or view.get("outcome_status") == "CONFIRMED"
    ):
        return result("completed", "forecast_closed")
    if view.get("analysis_current") is False:
        return result("not_supported", "analysis_superseded")
    if view.get("present") is False or view.get("eligibility_reason") == "MISSING":
        return result("source_missing", "MISSING")
    try:
        source_time = parse_time(view.get("source_updated_at"))
    except (ValueError, TypeError, OverflowError):
        return result("unknown", "invalid_source_timestamp")
    if source_time > utcnow():
        return result("unknown", "future_source_timestamp")
    age = view.get("source_age_s")
    if type(age) not in (int, float) or not math.isfinite(age) or age < 0:
        return result("unknown", "source_freshness_unknown")
    if age > stale_seconds or view.get("eligibility_reason") == "SOURCE_STALE":
        return result("stale", "SOURCE_STALE")
    if view.get("status") in ("PAUSED", "QUARANTINED"):
        return result("not_supported", view["status"])
    if view.get("eligibility_reason"):
        return result("not_supported", view["eligibility_reason"])
    data = view.get("data", {})
    if not supports_live_cohort(model_payload or {}, data):
        return result("not_supported", "unsupported_cohort")
    if not view.get("analysis_session_id"):
        return result("not_supported", "analysis_session_not_started")
    if view.get("model_kind") != "live_score_logistic_v1":
        return result("not_supported", "state_model_not_bound")
    if view.get("patch_id") != "61":
        return result("not_supported", "unsupported_model_patch")
    clock = view.get("game_time_s")
    if type(clock) not in (int, float) or not math.isfinite(clock) or not 0 <= clock <= 2400:
        return result("not_supported", "unsupported_clock_phase")
    if any(
        type(data.get(k)) is not int or not 0 <= data[k] <= 200
        for k in ("radiant_score", "dire_score")
    ):
        return result("not_supported", "missing_or_invalid_live_scores")
    players = data.get("players", [])
    if (
        not isinstance(players, list)
        or len(players) != 10
        or any(
            not isinstance(p, dict)
            or type(p.get("hero_id")) is not int
            or p["hero_id"] <= 0
            or type(p.get("team")) is not int
            or p["team"] not in (0, 1)
            for p in players
        )
        or len({p["hero_id"] for p in players}) != 10
        or any(sum(p["team"] == side for p in players) != 5 for side in (0, 1))
    ):
        return result("not_supported", "invalid_roster")
    if not decision:
        return result("pending", "awaiting_prediction")
    if decision.get("model_release_id") != view.get("model_release_id") or decision.get(
        "model_kind"
    ) != view.get("model_kind"):
        return result("unknown", "prediction_model_mismatch")
    current_hash, scored_hash = view.get("semantic_hash"), decision.get("source_semantic_hash")
    if current_hash and scored_hash:
        matches = current_hash == scored_hash
    else:
        observed = decision.get("observed_state", {})
        matches = (
            bool(view.get("source_updated_at"))
            and str(view["source_updated_at"]) == str(decision.get("source_updated_at"))
            and clock == decision.get("game_time_s")
            and all(data.get(k) == observed.get(k) for k in ("radiant_score", "dire_score"))
        )
    if not matches:
        return result("pending", "awaiting_prediction")
    probability = decision.get("probability_radiant")
    if decision.get("prediction_status") != "AVAILABLE":
        return result("not_supported", decision.get("reason") or "prediction_unavailable")
    if (
        type(probability) not in (int, float)
        or not math.isfinite(probability)
        or not 0 <= probability <= 1
    ):
        return result("unknown", "invalid_probability")
    return result("current")


def _state_policy(bundle, cache=None):
    """Only state policy can authorize a current forecast; cache within one DB view."""
    if not bundle or bundle.get("model_kind") != "live_score_logistic_v1":
        return None
    if cache is None:
        return ModelBundle.from_dict(bundle).payload
    release = bundle["release_id"]
    if release not in cache:
        cache[release] = ModelBundle.from_dict(bundle).payload
    return cache[release]


LIVE_STATE_AVAILABLE_SQL = """d.decision->>'prediction_status'='AVAILABLE'
    AND d.decision->>'model_kind'='live_score_logistic_v1'
    AND CASE WHEN jsonb_typeof(d.decision->'probability_radiant')='number'
      THEN (d.decision->>'probability_radiant')::numeric BETWEEN 0 AND 1 ELSE false END"""


def _ordered_live_tick(old, observation, timestamp):
    """Distinguish advancing game ticks sharing a coarse upstream update time."""
    previous = old["snapshot"]
    before, after = previous["data"], observation["data"]
    if (
        timestamp.timestamp() % 100 != 0
        or parse_time(observation["received_at"]) <= old["received_at"]
        or not 0 <= old["game_time_s"] < observation["game_time_s"] <= 2400
        or observation["game_time_s"] - old["game_time_s"] > 100
        or after["game_mode"] not in (1, 22)
        or any(before.get(key) != after.get(key) for key in ("game_mode", "lobby_type", "players"))
    ):
        return False
    return all(
        type(before.get(score)) is int
        and type(after.get(score)) is int
        and 0 <= before[score] <= after[score] <= 200
        for score in ("radiant_score", "dire_score")
    )


@dataclass
class LiveTracking:
    capacity: int
    league_only: set[str]
    active: set[str]

    def allows(self, match_id):
        if match_id in self.active:
            return True
        if len(self.active) >= self.capacity:
            return False
        return (match_id not in self.league_only or
                len(self.active & self.league_only) < min(2, self.capacity - 1))


class Storage:
    def __init__(self, database_url, settings=None):
        self.database_url = database_url
        self.settings = settings or Settings.from_env()

    def connect(self, **kwargs):
        return psycopg.connect(self.database_url, row_factory=dict_row, connect_timeout=5, **kwargs)

    def ping(self):
        with self.connect() as c:
            return (
                c.execute("SELECT version FROM schema_versions WHERE version=1").fetchone()
                is not None
            )

    def initialize(self, model, *, install_reviewed_release=False):
        with self.connect() as c:
            c.execute("SELECT pg_advisory_xact_lock(81001)")
            fresh_install = install_reviewed_release and c.execute(
                "SELECT to_regclass('schema_versions') IS NULL AS fresh"
            ).fetchone()["fresh"]
            c.execute(Path(__file__).with_name("schema.sql").read_text())
            c.execute(Path(__file__).with_name("outcome_schema.sql").read_text())
            c.execute(Path(__file__).with_name("monitoring_schema.sql").read_text())
            c.execute(Path(__file__).with_name("release_schema.sql").read_text())
            c.execute(Path(__file__).with_name("on_demand_schema.sql").read_text())
            c.execute(Path(__file__).with_name("match_import_schema.sql").read_text())
            c.execute(
                "INSERT INTO models(release_id,bundle) VALUES(%s,%s) ON CONFLICT DO NOTHING",
                (model.release_id, Jsonb(model.to_dict())),
            )
            old = c.execute(
                "SELECT bundle FROM models WHERE release_id=%s", (model.release_id,)
            ).fetchone()
            if old["bundle"] != model.to_dict():
                raise ValueError("model release hash conflict")
            new_pointer = c.execute(
                "INSERT INTO model_default(id,release_id) VALUES(1,%s) "
                "ON CONFLICT DO NOTHING RETURNING release_id",
                (model.release_id,),
            ).fetchone()
            if fresh_install and new_pointer:
                from .live_state_release import install_packaged_release

                install_packaged_release(c, model.release_id)
                self._seed_starter_demo(c, model)

            if c.execute("INSERT INTO schema_versions VALUES(4),(5) ON CONFLICT DO NOTHING RETURNING version").fetchone():
                self._backfill_ranked_seeds(c)

            # Seed only once on an existing installation. Re-running init preserves the slots.
            migration = c.execute(
                "INSERT INTO schema_versions VALUES(2) ON CONFLICT DO NOTHING RETURNING version"
            ).fetchone()
            if migration:
                c.execute(
                    """INSERT INTO live_tracking(source_match_id,source_updated_at,allocated_at)
                    SELECT s.source_match_id,max(s.source_updated_at),min(s.created_at)
                    FROM analysis_sessions s JOIN catalog cat ON cat.identity=COALESCE(s.source_identity,s.identity)
                    WHERE s.source_mode='LIVE_POLL' AND s.forecast_closed_at IS NULL AND cat.present
                      AND s.source_updated_at>clock_timestamp()-make_interval(secs=>%s)
                      AND s.status NOT IN ('STOPPED','PAUSED','QUARANTINED','COMPLETED','COMPLETED_CONFIRMED')
                    GROUP BY s.source_match_id ORDER BY min(s.created_at),s.source_match_id LIMIT %s
                    ON CONFLICT DO NOTHING""",
                    (self.settings.stale_seconds, self.settings.max_live_matches),
                )

    @staticmethod
    def _record_ranked_seed(c, raw, obs, receipt_id):
        if (raw.get("game_mode"), raw.get("lobby_type"), raw.get("league_id")) != (22, 7, 0):
            return
        stamp = parse_time(obs["source_updated_at"])
        if stamp > parse_time(obs["received_at"]) or not 0 <= (utcnow() - stamp).total_seconds() <= 2400:
            return
        try:
            identity, evidence = parse_ranked_seed({
                **raw, "players": obs["data"]["players"], "seed_receipt_id": receipt_id,
                "last_update_time": stamp.timestamp(),
            })
        except ValueError:
            return
        clock = evidence["game_time"]
        players = evidence["players"]
        old = c.execute(
            "SELECT * FROM ranked_realtime_seeds WHERE source_match_id=%s FOR UPDATE",
            (identity.match,),
        ).fetchone()
        if old is None:
            c.execute(
                """INSERT INTO ranked_realtime_seeds
                  (source_match_id,source_lobby_id,server_steam_id,players,source_updated_at,game_time_s,receipt_id)
                VALUES(%s,%s,%s,%s,%s,%s,%s)""",
                (identity.match, identity.lobby, identity.server, Jsonb(players), stamp, clock, receipt_id),
            )
            return
        if old["conflicted"] or old["direct_ended_at"] is not None:
            return
        # A later listing can omit picks it previously reported. Remember all
        # verified slots and reject incompatible heroes, sides or server identity.
        picks = {(p["team"], p["team_slot"], p["hero_id"]) for p in old["players"] + players}
        if (old["source_lobby_id"] != identity.lobby or old["server_steam_id"] != identity.server
                or len({(side, slot) for side, slot, _ in picks}) != len(picks)
                or len({hero for _, _, hero in picks}) != len(picks)):
            c.execute("UPDATE ranked_realtime_seeds SET conflicted=true WHERE source_match_id=%s", (identity.match,))
            return
        merged = [{"team": side, "team_slot": slot, "hero_id": hero} for side, slot, hero in sorted(picks)]
        if (stamp, clock) > (old["source_updated_at"], old["game_time_s"]) and clock >= old["game_time_s"]:
            c.execute(
                """UPDATE ranked_realtime_seeds SET players=%s,source_updated_at=%s,game_time_s=%s,receipt_id=%s
                WHERE source_match_id=%s""", (Jsonb(merged), stamp, clock, receipt_id, identity.match),
            )
        elif merged != old["players"]:
            c.execute("UPDATE ranked_realtime_seeds SET players=%s WHERE source_match_id=%s",
                      (Jsonb(merged), identity.match))

    @staticmethod
    def _confirm_ranked_roster(c, raw, obs):
        """Recheck the seed under the receipt transaction and retain the complete direct draft."""
        players = obs["data"]["players"]
        if obs["eligibility_reason"] is not None or not 0 <= obs["game_time_s"] <= 2400:
            return False
        return c.execute(
            """UPDATE ranked_realtime_seeds SET players=%s WHERE source_match_id=%s
            AND source_lobby_id=%s AND server_steam_id=%s AND receipt_id=%s
            AND NOT conflicted AND direct_ended_at IS NULL AND source_updated_at<=%s
            AND game_time_s<=%s AND players <@ %s RETURNING source_match_id""",
            (Jsonb(players), obs["source_match_id"], obs["source_lobby_id"], raw.get("server_steam_id"),
             raw.get("seed_receipt_id"), obs["source_updated_at"], obs["game_time_s"], Jsonb(players)),
        ).fetchone() is not None

    def _backfill_ranked_seeds(self, c):
        # Each main source polls at most once per minute. Bound both body size and receipt count.
        for provider in ("steam", "opendota"):
            receipts = c.execute(
                """SELECT id,raw_body,raw_sha,received_at FROM raw_receipts
                WHERE source_provider=%s AND source_mode='LIVE_POLL' AND status='NORMALIZED'
                  AND received_at BETWEEN now()-interval '40 minutes' AND now()
                  AND octet_length(raw_body)<=2000000 ORDER BY received_at DESC,id DESC LIMIT 64""",
                (provider,),
            ).fetchall()
            for receipt in reversed(receipts):
                if hashlib.sha256(receipt["raw_body"].encode()).hexdigest() != receipt["raw_sha"]:
                    continue
                try:
                    rows = json.loads(receipt["raw_body"])
                except (TypeError, ValueError):
                    continue
                if not isinstance(rows, list) or len(rows) > 1000:
                    continue
                for raw in rows:
                    if not isinstance(raw, dict) or raw.get("game_mode") != 22 or raw.get("lobby_type") != 7:
                        continue
                    try:
                        obs = normalize_live(raw, receipt["received_at"], source_provider=provider)
                    except (ValueError, TypeError, OverflowError):
                        continue
                    self._record_ranked_seed(c, raw, obs, receipt["id"])

    def prune_ranked_seeds(self):
        """Bound each deletion and preserve a seed while authenticated direct frames continue."""
        with self.connect() as c:
            c.execute("SELECT pg_advisory_xact_lock(81001)")
            c.execute(
                """WITH expired AS (
                    SELECT s.source_match_id FROM ranked_realtime_seeds s
                    LEFT JOIN catalog cat ON cat.identity='LIVE_POLL:' || s.source_lobby_id || ':' || s.source_match_id
                    WHERE s.source_updated_at < now()-interval '40 minutes'
                      AND (cat.valve_ranked_source_at IS NULL
                           OR cat.valve_ranked_source_at < now()-make_interval(secs=>%s))
                    ORDER BY s.source_updated_at,s.source_match_id LIMIT 128
                )
                DELETE FROM ranked_realtime_seeds s USING expired
                WHERE s.source_match_id=expired.source_match_id""",
                (self.settings.stale_seconds,),
            )

    def ranked_realtime_seeds(self):
        """Return five lookup candidates and one overflow sentinel for the poller."""
        with self.connect() as c:
            rows = c.execute(
                """WITH recent(mid) AS (
                    SELECT source_match_id FROM ranked_realtime_seeds
                    WHERE source_updated_at BETWEEN now()-interval '40 minutes' AND now()
                    UNION
                    SELECT snapshot->>'source_match_id' FROM catalog WHERE present
                      AND valve_ranked_source_at BETWEEN now()-make_interval(secs=>%s) AND now()
                ), candidates AS (
                SELECT count(*) OVER (PARTITION BY s.server_steam_id) AS server_uses,
                  count(*) OVER (PARTITION BY s.source_lobby_id) AS lobby_uses,
                  coalesce(t.source_updated_at BETWEEN now()-make_interval(secs=>%s) AND now(),false) AS tracked,
                  coalesce(cat.valve_ranked_source_at BETWEEN now()-make_interval(secs=>%s) AND now(),false) AS direct,
                  s.last_detail_attempt_at,
                  greatest(s.source_updated_at,cat.valve_ranked_source_at) AS latest,
                  s.source_match_id AS match_id,s.source_lobby_id AS lobby_id,s.server_steam_id,
                  s.players,extract(epoch from s.source_updated_at)::double precision AS last_update_time,
                  s.game_time_s AS game_time,s.receipt_id AS seed_receipt_id
                FROM recent JOIN ranked_realtime_seeds s ON s.source_match_id=recent.mid
                LEFT JOIN catalog cat ON cat.identity='LIVE_POLL:' || s.source_lobby_id || ':' || s.source_match_id
                LEFT JOIN live_tracking t ON t.source_match_id=s.source_match_id
                WHERE NOT s.conflicted AND s.direct_ended_at IS NULL AND COALESCE(cat.game_time_s,s.game_time_s)<=2400
                  AND NOT EXISTS(SELECT FROM known_completed_matches k WHERE k.source_match_id=s.source_match_id)
                  AND NOT EXISTS(SELECT FROM match_outcomes o WHERE o.source_match_id=s.source_match_id)
                  AND NOT EXISTS(SELECT FROM analysis_sessions a WHERE a.source_mode='LIVE_POLL'
                    AND a.source_match_id=s.source_match_id AND (a.forecast_closed_at IS NOT NULL
                      OR a.outcome_status='CONFIRMED' OR a.status IN
                      ('STOPPED','PAUSED','QUARANTINED','COMPLETED','COMPLETED_CONFIRMED')))
                )
                SELECT match_id,lobby_id,server_steam_id,players,last_update_time,game_time,seed_receipt_id
                FROM candidates WHERE server_uses=1 AND lobby_uses=1
                ORDER BY tracked DESC,direct DESC,last_detail_attempt_at ASC NULLS FIRST,latest DESC,match_id LIMIT 6""",
                (self.settings.stale_seconds, self.settings.stale_seconds, self.settings.stale_seconds),
            ).fetchall()
        return [{**row, "league_id": 0, "game_mode": 22, "lobby_type": 7} for row in rows]


    def record_ranked_detail_attempts(self, match_ids):
        """Rotate actual HTTP lookups, including failures, without advancing match freshness."""
        if match_ids:
            with self.connect() as c:
                c.execute(
                    """UPDATE ranked_realtime_seeds SET last_detail_attempt_at=statement_timestamp()
                    WHERE source_match_id=ANY(%s)""", (match_ids,),
                )

    def live_tracking(self, c):
        """Reclassify allocations after each handoff, retaining oldest slots first."""
        league_only = c.execute(
            """SELECT DISTINCT league.snapshot->>'source_match_id' AS mid FROM catalog league
            WHERE league.present AND 'valve_league'=ANY(league.present_providers)
              AND NOT EXISTS(SELECT FROM catalog p WHERE p.present
                AND p.snapshot->>'source_match_id'=league.snapshot->>'source_match_id'
                AND p.present_providers && ARRAY['steam','opendota','valve_ranked']
                AND COALESCE(GREATEST(p.steam_source_at,p.opendota_source_at,p.valve_ranked_source_at),
                    CASE WHEN p.valve_league_source_at IS NULL THEN p.live_freshness_at END)
                  > statement_timestamp()-make_interval(secs=>%s))""",
            (self.settings.stale_seconds,),
        ).fetchall()
        tracking = LiveTracking(self.settings.max_live_matches, {r["mid"] for r in league_only}, set())
        rows = c.execute(
            """SELECT t.source_match_id FROM live_tracking t
            WHERE t.source_updated_at>clock_timestamp()-make_interval(secs=>%s)
              AND EXISTS(SELECT FROM catalog cat WHERE cat.present
                  AND cat.snapshot->>'source_match_id'=t.source_match_id
                  AND cat.live_freshness_at>clock_timestamp()-make_interval(secs=>%s))
              AND NOT EXISTS(SELECT FROM known_completed_matches k WHERE k.source_match_id=t.source_match_id)
              AND NOT EXISTS(SELECT FROM match_outcomes o WHERE o.source_match_id=t.source_match_id)
              AND NOT EXISTS(SELECT FROM analysis_sessions s WHERE s.source_mode='LIVE_POLL'
                AND s.source_match_id=t.source_match_id AND (s.forecast_closed_at IS NOT NULL
                  OR s.outcome_status='CONFIRMED' OR s.status IN
                  ('STOPPED','PAUSED','QUARANTINED','COMPLETED','COMPLETED_CONFIRMED')))
              AND (EXISTS(SELECT FROM analysis_sessions s WHERE s.source_mode='LIVE_POLL'
                    AND s.source_match_id=t.source_match_id)
                OR EXISTS(SELECT FROM on_demand_jobs j WHERE j.purpose='CURRENT'
                    AND j.source_match_id=t.source_match_id AND j.status IN ('QUEUED','RUNNING','WAITING_LIVE')))
            ORDER BY t.allocated_at,t.source_match_id""",
            (self.settings.stale_seconds, self.settings.stale_seconds),
        ).fetchall()
        for row in rows:
            mid = row["source_match_id"]
            if tracking.allows(mid):
                tracking.active.add(mid)
        return tracking

    def live_tracking_ids(self, c):
        return self.live_tracking(c).active

    def has_live_tracking_room(self, c, match_id):
        # Admission/creation callers hold advisory lock 81001 through commit.
        return self.live_tracking(c).allows(match_id)

    def league_priority_match_ids(self):
        """At most two active league matches to prioritize in the next listing."""
        with self.connect() as c:
            c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            tracking = self.live_tracking(c)
            rows = c.execute(
                """SELECT DISTINCT t.source_match_id,t.allocated_at
                FROM live_tracking t JOIN catalog cat ON cat.snapshot->>'source_match_id'=t.source_match_id
                WHERE t.source_match_id=ANY(%s::text[]) AND cat.present
                  AND 'valve_league'=ANY(cat.present_providers)
                  AND cat.valve_league_source_at>statement_timestamp()-make_interval(secs=>%s)
                ORDER BY t.allocated_at,t.source_match_id LIMIT 2""",
                (list(tracking.active), self.settings.stale_seconds),
            ).fetchall()
            return [r["source_match_id"] for r in rows]

    @staticmethod
    def _apply_tracking_capacity(view, tracking):
        if (view.get("present") and not view.get("eligibility_reason")
                and not tracking.allows(view.get("source_match_id"))):
            view["eligibility_reason"] = "CAPACITY_LIMITED"

    @staticmethod
    def track_live_match(c, match_id, source_updated_at):
        c.execute(
            """INSERT INTO live_tracking(source_match_id,source_updated_at) VALUES(%s,%s)
            ON CONFLICT(source_match_id) DO UPDATE SET source_updated_at=
              GREATEST(live_tracking.source_updated_at,excluded.source_updated_at)""",
            (match_id, source_updated_at),
        )

    @staticmethod
    def record_batch_outcome(c, row, source_hash):
        """Publish known completion under the same identity lock as live admission."""
        c.execute("SELECT pg_advisory_xact_lock(81001)")
        mid = str(row["match_id"])
        c.execute(
            "INSERT INTO known_completed_matches VALUES(%s,clock_timestamp()) ON CONFLICT DO NOTHING",
            (mid,),
        )
        active = c.execute(
            "SELECT analysis_session_id FROM analysis_sessions WHERE source_match_id=%s AND source_mode='LIVE_POLL' ORDER BY analysis_session_id FOR UPDATE",
            (mid,),
        ).fetchall()
        previous = c.execute(
            "SELECT * FROM match_outcomes WHERE source_match_id=%s", (mid,)
        ).fetchone()
        if previous:
            c.execute(
                "INSERT INTO match_outcome_revisions(source_match_id,radiant_win,source_hash,available_at) VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                (mid, previous["radiant_win"], previous["source_hash"], previous["available_at"]),
            )
        c.execute(
            "INSERT INTO match_outcome_revisions(source_match_id,radiant_win,source_hash,available_at) VALUES(%s,%s,%s,clock_timestamp()) ON CONFLICT DO NOTHING",
            (mid, row["radiant_win"], source_hash),
        )
        if previous and previous["radiant_win"] != row["radiant_win"]:
            Storage._quarantine(
                c, "BATCH_OUTCOME_CORRECTION", {"match_id": mid, "source_hash": source_hash}
            )
        c.execute(
            """INSERT INTO match_outcomes(source_match_id,radiant_win,source_hash) VALUES(%s,%s,%s)
            ON CONFLICT(source_match_id) DO UPDATE SET radiant_win=excluded.radiant_win,
            source_hash=excluded.source_hash,available_at=clock_timestamp() WHERE match_outcomes.source_hash!=excluded.source_hash""",
            (mid, row["radiant_win"], source_hash),
        )
        for session in active:
            c.execute(
                "UPDATE analysis_sessions SET forecast_closed_at=COALESCE(forecast_closed_at,clock_timestamp()),status='COMPLETED_CONFIRMED',outcome_status='CONFIRMED' WHERE analysis_session_id=%s",
                (session["analysis_session_id"],),
            )

    def _binding_choice(self, c, observation, fallback, mode):
        from .serving import choose_binding

        return choose_binding(c, observation, fallback, self.settings.calendar_path, mode)

    def heartbeat(self, role, status="ok", **detail):
        with self.connect() as c:
            c.execute(
                """INSERT INTO heartbeats(role,status,detail) VALUES(%s,%s,%s)
                ON CONFLICT(role) DO UPDATE SET updated_at=now(),status=excluded.status,detail=jsonb_strip_nulls(jsonb_build_object('last_success',heartbeats.detail->'last_success')) || excluded.detail""",
                (role, status, Jsonb(detail)),
            )

    def reserve_request(self, cost=1):
        if type(cost) is not int or not 1 <= cost <= 20:
            raise ValueError("request cost must be an integer in 1..20")
        with self.connect() as c:
            c.execute("SELECT pg_advisory_xact_lock(81000)")
            limit = c.execute("SELECT blocked_until FROM source_limits WHERE id=1").fetchone()
            if limit["blocked_until"] and limit["blocked_until"] > utcnow():
                return False
            counts = c.execute("""SELECT count(*) FILTER(WHERE requested_at > now()-interval '24 hours') AS daily,
                count(*) FILTER(WHERE requested_at > now()-interval '1 minute') AS minute FROM api_budget""").fetchone()
            if (
                counts["daily"] + cost > self.settings.daily_budget
                or counts["minute"] + cost > self.settings.minute_budget
            ):
                return False
            c.execute(
                "INSERT INTO api_budget(requested_at) SELECT clock_timestamp() FROM generate_series(1,%s)",
                (cost,),
            )
            return True

    def block_source(self, seconds):
        with self.connect() as c:
            c.execute(
                "UPDATE source_limits SET blocked_until=GREATEST(blocked_until,%s) WHERE id=1",
                (utcnow() + timedelta(seconds=max(60, min(seconds, 86400))),),
            )

    def steam_retry_at(self):
        with self.connect() as c:
            row = c.execute(
                """SELECT steam_blocked_until FROM source_limits
                WHERE id=1 AND steam_blocked_until > clock_timestamp()"""
            ).fetchone()
            return row["steam_blocked_until"] if row else None

    def block_steam(self, seconds):
        with self.connect() as c:
            c.execute(
                """UPDATE source_limits SET steam_blocked_until=GREATEST(
                steam_blocked_until, clock_timestamp()+make_interval(secs=>%s)) WHERE id=1""",
                (seconds,),
            )

    def league_retry_at(self):
        with self.connect() as c:
            row = c.execute(
                """SELECT valve_league_blocked_until FROM source_limits
                WHERE id=1 AND valve_league_blocked_until > clock_timestamp()"""
            ).fetchone()
            return row["valve_league_blocked_until"] if row else None

    def block_league(self, seconds):
        with self.connect() as c:
            c.execute(
                """UPDATE source_limits SET valve_league_blocked_until=GREATEST(
                valve_league_blocked_until, clock_timestamp()+make_interval(secs=>%s)) WHERE id=1""",
                (seconds,),
            )

    def ranked_retry_at(self):
        with self.connect() as c:
            row = c.execute(
                """SELECT valve_ranked_blocked_until FROM source_limits
                WHERE id=1 AND valve_ranked_blocked_until > clock_timestamp()"""
            ).fetchone()
            return row["valve_ranked_blocked_until"] if row else None

    def block_ranked(self, seconds):
        with self.connect() as c:
            c.execute(
                """UPDATE source_limits SET valve_ranked_blocked_until=GREATEST(
                valve_ranked_blocked_until, clock_timestamp()+make_interval(secs=>%s)) WHERE id=1""",
                (seconds,),
            )

    def save_receipt(self, raw_body, source_mode="LIVE_POLL", received_at=None, *, source_provider="opendota",
                     complete=True, ranked_ends=None):
        source_metadata(source_provider)
        if type(complete) is not bool:
            raise ValueError("receipt completeness must be boolean")
        if ranked_ends is not None and (source_provider != "valve_ranked" or source_mode != "LIVE_POLL"
                                        or not isinstance(ranked_ends, list) or len(ranked_ends) > 5):
            raise ValueError("invalid ranked end frames")
        receipt = uid()
        with self.connect() as c:
            c.execute(
                "INSERT INTO raw_receipts(id,source_mode,source_provider,raw_body,raw_sha,received_at,complete,ranked_ends) VALUES(%s,%s,%s,%s,%s,%s,%s,%s)",
                (
                    receipt,
                    source_mode,
                    source_provider,
                    raw_body,
                    hashlib.sha256(raw_body.encode()).hexdigest(),
                    received_at or utcnow(), complete, Jsonb(ranked_ends) if ranked_ends else None,
                ),
            )
        return receipt

    @staticmethod
    def _end_ranked_observations(c, frames):
        for frame in frames:
            stamp = parse_time(frame["last_update_time"])
            identity = f"LIVE_POLL:{frame['lobby_id']}:{frame['match_id']}"
            ended = c.execute(
                """UPDATE ranked_realtime_seeds s SET direct_ended_at=%s
                WHERE s.source_match_id=%s AND s.source_lobby_id=%s AND s.server_steam_id=%s
                  AND s.receipt_id=%s AND NOT s.conflicted AND s.source_updated_at<=%s
                  AND s.game_time_s<=%s AND s.players <@ %s
                  AND NOT EXISTS(SELECT FROM catalog WHERE identity=%s AND valve_ranked_source_at>%s)
                RETURNING s.source_match_id""",
                (stamp, frame["match_id"], frame["lobby_id"], frame["server_steam_id"],
                 frame.get("seed_receipt_id"), stamp, frame.get("game_time"), Jsonb(frame.get("players")), identity, stamp),
            ).fetchone()
            if ended:
                c.execute(
                    """UPDATE catalog SET valve_ranked_source_at=NULL,
                        present_providers=array_remove(present_providers,'valve_ranked'),
                        present=(cardinality(present_providers)>1)
                    WHERE identity=%s AND 'valve_ranked'=ANY(present_providers)""",
                    (identity,),
                )

    def process_receipts(self, model):
        # Single owner enforced by the collector lease. Every receipt is restartable.
        with self.connect() as c:
            rows = c.execute(
                "SELECT id FROM raw_receipts WHERE status='UNNORMALIZED' ORDER BY received_at,id LIMIT 10"
            ).fetchall()
        for row in rows:
            with self.connect() as c:
                c.execute("SELECT pg_advisory_xact_lock(81001)")
                receipt = c.execute(
                    "SELECT * FROM raw_receipts WHERE id=%s FOR UPDATE", (row["id"],)
                ).fetchone()
                if receipt["status"] != "UNNORMALIZED":
                    continue
                try:
                    raw = json.loads(receipt["raw_body"])
                except (ValueError, TypeError):
                    self._quarantine(
                        c, "INVALID_SOURCE_JSON", {"raw_sha": receipt["raw_sha"]}, receipt["id"]
                    )
                    c.execute(
                        "UPDATE raw_receipts SET status='REJECTED',error='INVALID_JSON' WHERE id=%s",
                        (receipt["id"],),
                    )
                    continue
                if not isinstance(raw, list) or len(raw) > 1000:
                    c.execute(
                        "UPDATE raw_receipts SET status='REJECTED',error='INVALID_LIST' WHERE id=%s",
                        (receipt["id"],),
                    )
                    continue
                observations = []
                provider = receipt["source_provider"]
                for item in sorted(
                    raw, key=lambda v: str(v.get("lobby_id", "")) if isinstance(v, dict) else ""
                ):
                    try:
                        observation = normalize_live(
                            item, receipt["received_at"],
                            source_provider=provider if receipt["source_mode"] == "LIVE_POLL" else None,
                        )
                    except (ValueError, TypeError, OverflowError) as e:
                        self._quarantine(c, "INVALID_SOURCE_ROW", {"error": str(e)}, receipt["id"])
                        continue
                    if receipt["source_mode"] == "LIVE_POLL" and provider in ("steam", "opendota"):
                        self._record_ranked_seed(c, item, observation, receipt["id"])
                    if (receipt["source_mode"] == "LIVE_POLL" and provider == "valve_ranked"
                            and "seed_receipt_id" in item and not self._confirm_ranked_roster(c, item, observation)):
                        self._quarantine(c, "RANKED_SEED_MISMATCH", {"match_id": observation["source_match_id"]},
                                         receipt["id"])
                        continue
                    observations.append(observation)
                if raw and not observations:
                    c.execute(
                        "UPDATE raw_receipts SET status='REJECTED',error='NO_VALID_ROWS' WHERE id=%s",
                        (receipt["id"],),
                    )
                    continue
                if receipt["source_mode"] == "LIVE_POLL":
                    newer = c.execute(
                        """SELECT 1 FROM raw_receipts WHERE source_mode='LIVE_POLL'
                        AND status='NORMALIZED' AND source_provider=%s AND (received_at,id)>(%s,%s) LIMIT 1""",
                        (provider, receipt["received_at"], receipt["id"]),
                    ).fetchone()
                    if newer:
                        self._archive_late_listings(c, observations)
                        c.execute("UPDATE raw_receipts SET status='SUPERSEDED' WHERE id=%s", (receipt["id"],))
                        continue
                    if provider == "valve_ranked":
                        self._end_ranked_observations(c, receipt["ranked_ends"] or [])
                    self._update_live_presence(c, observations, provider, receipt["received_at"],
                                               remove_missing=receipt["complete"] and provider != "valve_ranked")
                for observation in observations:
                    self._admit(c, observation, receipt["source_mode"], model, receipt["id"])
                c.execute(
                    "UPDATE raw_receipts SET status='NORMALIZED' WHERE id=%s", (receipt["id"],)
                )

    @staticmethod
    def _archive_late_listings(c, observations):
        # A late poll can prove an archived input. Only the newest complete poll
        # for each provider can declare current presence or allocate live slots.
        with c.cursor() as cursor:
            cursor.executemany(
                """INSERT INTO catalog AS cat(identity,snapshot,source_updated_at,semantic_hash,
                   game_time_s,received_at,last_seen_at,present,present_providers)
                VALUES(%s,%s,%s,%s,%s,%s,%s,false,'{}')
                ON CONFLICT(identity) DO UPDATE SET snapshot=excluded.snapshot,
                  source_updated_at=excluded.source_updated_at,semantic_hash=excluded.semantic_hash,
                  game_time_s=excluded.game_time_s,received_at=excluded.received_at,
                  last_seen_at=GREATEST(cat.last_seen_at,excluded.last_seen_at),eligibility_reason=NULL
                WHERE NOT cat.present AND excluded.source_updated_at>cat.source_updated_at
                  AND excluded.game_time_s>=cat.game_time_s""",
                [
                    (f"LIVE_POLL:{obs['source_lobby_id']}:{obs['source_match_id']}",
                     Jsonb(obs), obs["source_updated_at"], obs["semantic_hash"], obs["game_time_s"],
                     obs["received_at"], obs["received_at"])
                    for obs in observations
                    if parse_time(obs["source_updated_at"]) <= parse_time(obs["received_at"])
                ],
            )

    def _update_live_presence(self, c, observations, provider, received_at, *, remove_missing=True):
        identities = [f"LIVE_POLL:{o['source_lobby_id']}:{o['source_match_id']}" for o in observations]
        latest = min(received_at, utcnow())
        verified = {}
        for identity, obs in zip(identities, observations, strict=True):
            stamp = parse_time(obs["source_updated_at"])
            if stamp <= latest and (identity not in verified or stamp > verified[identity]):
                verified[identity] = stamp
        field = {"steam": "steam_source_at", "opendota": "opendota_source_at",
                 "valve_league": "valve_league_source_at", "valve_ranked": "valve_ranked_source_at"}[provider]
        if remove_missing:
            c.execute(
                f"""UPDATE catalog SET {field}=NULL,present_providers=array_remove(present_providers,%s),
                    present=(cardinality(present_providers)>1)
                WHERE %s=ANY(present_providers) AND NOT(identity=ANY(%s::text[]))""",
                (provider, provider, identities),
            )
        c.execute(
            f"""UPDATE catalog SET {field}=seen.source_time,present=true,last_seen_at=GREATEST(last_seen_at,%s),
                present_providers=CASE WHEN %s=ANY(present_providers) THEN present_providers
                                       ELSE array_append(present_providers,%s) END
            FROM unnest(%s::text[],%s::timestamptz[]) AS seen(id,source_time)
            WHERE identity=seen.id""",
            (received_at, provider, provider, list(verified), list(verified.values())),
        )
        # Allocate against the union of provider listings before admitting new games.
        tracked = list(self.live_tracking_ids(c))
        c.execute(
            """DELETE FROM live_tracking t WHERE GREATEST(allocated_at,source_updated_at)<=%s
            AND (NOT(source_match_id=ANY(%s::text[])) OR NOT EXISTS(
                SELECT FROM catalog cat WHERE cat.present
                  AND cat.snapshot->>'source_match_id'=t.source_match_id))""",
            (received_at, tracked),
        )

    @staticmethod
    def _quarantine(c, reason, payload, receipt_id=None):
        c.execute(
            "INSERT INTO quarantine(receipt_id,reason,payload) VALUES(%s,%s,%s)",
            (receipt_id, reason, Jsonb(payload)),
        )
        event_id = uid()
        Storage._enqueue(
            c,
            event_id,
            DLQ,
            receipt_id or event_id,
            {
                "schema_version": 1,
                "event_id": event_id,
                "reason": reason,
                "receipt_id": receipt_id,
                "payload": payload,
            },
        )

    @staticmethod
    def _enqueue(c, event_id, topic, key, payload):
        c.execute(
            "INSERT INTO outbox(event_id,topic,event_key,payload) VALUES(%s,%s,%s,%s)",
            (event_id, topic, key, Jsonb(payload)),
        )

    def _admit(self, c, obs, mode, model, receipt_id=None, identity_override=None):
        c.execute(
            "SELECT pg_advisory_xact_lock(81001)"
        )  # global bounded admission + outcome finalization
        identity = identity_override or f"{mode}:{obs['source_lobby_id']}:{obs['source_match_id']}"
        source_identity = identity
        active = None
        if mode == "LIVE_POLL":
            active = c.execute(
                """SELECT d.release_id,d.revision,d.activated_at,m.bundle,
                  m.bundle->>'model_kind' AS model_kind
                FROM model_default d JOIN models m USING(release_id) WHERE d.id=1"""
            ).fetchone()
            active_model = ModelBundle.from_dict(active["bundle"])
            obs = {
                **obs,
                "eligibility_reason": live_eligibility(
                    obs, cohort_supported=supports_live_cohort(active_model.payload, obs["data"])
                ),
            }
        timestamp = parse_time(obs["source_updated_at"])
        reason = obs["eligibility_reason"]
        if (utcnow() - timestamp).total_seconds() > self.settings.stale_seconds:
            reason = reason or "SOURCE_STALE"
        changed = True
        if mode == "LIVE_POLL":
            old = c.execute(
                "SELECT * FROM catalog WHERE identity=%s FOR UPDATE", (identity,)
            ).fetchone()
            provider = obs.get("source_provider", "opendota")
            previous_provider = old["snapshot"].get("source_provider", "opendota") if old else None
            other_provider = old and previous_provider != provider
            if timestamp > parse_time(obs["received_at"]) or timestamp > utcnow():
                self._quarantine(c, "FUTURE_SOURCE_TIMESTAMP", obs, receipt_id)
                if old and not other_provider and old["eligibility_reason"] != "SOURCE_CONFLICT":
                    c.execute(
                        "UPDATE catalog SET eligibility_reason='FUTURE_SOURCE_TIMESTAMP' WHERE identity=%s",
                        (identity,),
                    )
                return None  # invalid data never advances the trusted ordering watermark
            if old:
                if timestamp < old["source_updated_at"]:
                    if not other_provider:
                        self._quarantine(c, "LATE_OBSERVATION", obs, receipt_id)
                    return None
                conflict = (
                    timestamp == old["source_updated_at"]
                    and obs["semantic_hash"] != old["semantic_hash"]
                    and not (reason is None and _ordered_live_tick(old, obs, timestamp))
                )
                regression = obs["game_time_s"] < old["game_time_s"]
                # Lagging mirrors can confirm presence without invalidating the canonical tick.
                score_regression = any(
                    type(obs["data"][key]) is int and type(old["snapshot"]["data"][key]) is int
                    and obs["data"][key] < old["snapshot"]["data"][key]
                    for key in ("radiant_score", "dire_score")
                )
                if other_provider and (conflict or regression or score_regression):
                    return None
                if other_provider and previous_provider in old["present_providers"]:
                    if (timestamp == old["source_updated_at"] and obs["semantic_hash"] == old["semantic_hash"]
                            and old["eligibility_reason"] is None):
                        return None
                    if (reason in ("incomplete_or_duplicate_roster", "invalid_team_roster")
                            or any(obs["data"][k] is None for k in ("radiant_score", "dire_score"))) and (
                        old["eligibility_reason"] is None
                        and all(old["snapshot"]["data"][k] is not None for k in ("radiant_score", "dire_score"))
                        and (utcnow() - old["source_updated_at"]).total_seconds() <= self.settings.stale_seconds
                    ):
                        return None
                if (
                    timestamp == old["source_updated_at"]
                    and old["eligibility_reason"] == "SOURCE_CONFLICT"
                ):
                    return None  # only a newer valid upstream revision resolves the conflict
                if conflict or regression:
                    code = "SOURCE_CONFLICT" if conflict else "CLOCK_REGRESSION"
                    self._quarantine(c, code, obs, receipt_id)
                    c.execute(
                        "UPDATE catalog SET eligibility_reason=%s WHERE identity=%s",
                        (code, identity),
                    )
                    return None
                changed = obs["semantic_hash"] != old["semantic_hash"]
            c.execute(
                """INSERT INTO catalog(identity,snapshot,source_updated_at,semantic_hash,game_time_s,received_at,last_seen_at,
                    eligibility_reason,present_providers,opendota_source_at,steam_source_at,valve_league_source_at,valve_ranked_source_at)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,ARRAY[%s]::text[],%s,%s,%s,%s) ON CONFLICT(identity) DO UPDATE SET
                snapshot=excluded.snapshot,source_updated_at=excluded.source_updated_at,semantic_hash=excluded.semantic_hash,
                game_time_s=excluded.game_time_s,received_at=excluded.received_at,eligibility_reason=excluded.eligibility_reason""",
                (
                    identity,
                    Jsonb(obs),
                    timestamp,
                    obs["semantic_hash"],
                    obs["game_time_s"],
                    parse_time(obs["received_at"]),
                    parse_time(obs["received_at"]),
                    reason,
                    provider,
                    timestamp if provider == "opendota" else None,
                    timestamp if provider == "steam" else None,
                    timestamp if provider == "valve_league" else None,
                    timestamp if provider == "valve_ranked" else None,
                ),
            )
        if reason:
            if mode == "LIVE_POLL" and old and obs["source_match_id"]:
                c.execute(
                    """DELETE FROM live_tracking t WHERE source_match_id=%s
                    AND NOT EXISTS(SELECT FROM catalog cat WHERE cat.identity<>%s AND cat.present
                      AND cat.snapshot->>'source_match_id'=t.source_match_id
                      AND cat.eligibility_reason IS NULL)""",
                    (obs["source_match_id"], source_identity),
                )
            return None
        if (
            mode == "LIVE_POLL"
            and c.execute(
                "SELECT 1 FROM known_completed_matches WHERE source_match_id=%s UNION ALL SELECT 1 FROM match_outcomes WHERE source_match_id=%s",
                (obs["source_match_id"], obs["source_match_id"]),
            ).fetchone()
        ):
            return None
        session = c.execute(
            "SELECT * FROM analysis_sessions WHERE identity=%s FOR UPDATE", (identity,)
        ).fetchone()
        binding = None
        activation_revision = None
        leaving_state_domain = False
        if mode == "LIVE_POLL":
            # A new activation must not bypass a completed, stopped or quarantined game.
            blocked = c.execute(
                """SELECT analysis_session_id FROM analysis_sessions
                WHERE source_mode='LIVE_POLL' AND source_match_id=%s AND
                  (forecast_closed_at IS NOT NULL OR outcome_status='CONFIRMED'
                   OR status IN ('STOPPED','PAUSED','QUARANTINED','COMPLETED','COMPLETED_CONFIRMED'))
                ORDER BY analysis_session_id LIMIT 1 FOR UPDATE""",
                (obs["source_match_id"],),
            ).fetchone()
            if blocked:
                return blocked["analysis_session_id"]
            if not self.has_live_tracking_room(c, obs["source_match_id"]):
                c.execute(
                    "UPDATE catalog SET eligibility_reason='CAPACITY_LIMITED' WHERE identity=%s",
                    (source_identity,),
                )
                return None
            mapped = c.execute(
                """SELECT s.* FROM live_analysis_channels ch JOIN analysis_sessions s
                  ON s.analysis_session_id=ch.analysis_session_id
                WHERE ch.source_identity=%s AND ch.channel='live_state'
                  AND ch.activation_revision=%s AND s.model_release_id=%s FOR UPDATE OF s""",
                (source_identity, active["revision"], active["release_id"]),
            ).fetchone()
            if mapped:
                session = mapped
                identity = mapped["identity"]
            received_after_activation = parse_time(obs["received_at"]) >= active["activated_at"]
            if (
                active["model_kind"] == "live_score_logistic_v1"
                and not received_after_activation
                and not session
            ):
                return None  # A pending pre-activation receipt is not a new live run trigger.
            if active["model_kind"] == "live_score_logistic_v1" and received_after_activation:
                binding = self._binding_choice(c, obs, model, mode)
                chosen = binding[0]
                scores_valid = all(
                    type(obs["data"].get(k)) is int and 0 <= obs["data"][k] <= 200
                    for k in ("radiant_score", "dire_score")
                )
                unsupported = {
                    "FALLBACK_UNSUPPORTED_CLOCK": "unsupported_clock_phase",
                    "FALLBACK_UNKNOWN_PATCH": "unknown_or_incompatible_patch",
                    "FALLBACK_UNSUPPORTED_MODEL_PATCH": "unsupported_model_patch",
                    "FALLBACK_UNSUPPORTED_COHORT": "unsupported_cohort",
                }.get(binding[4])
                if not scores_valid:
                    unsupported = "missing_or_invalid_live_scores"
                if canonical_hash(obs["source_match_id"]) in active_model.payload["known_outcome_match_id_hashes"]:
                    unsupported = "known_training_outcome"
                if unsupported:
                    c.execute(
                        "UPDATE catalog SET eligibility_reason=%s WHERE identity=%s",
                        (unsupported, source_identity),
                    )
                    released = None
                    if session:
                        released = c.execute(
                            "DELETE FROM live_tracking WHERE source_match_id=%s RETURNING source_match_id",
                            (obs["source_match_id"],),
                        ).fetchone()
                    # Preserve the final unavailable observation once for an existing score run.
                    leaving_state_domain = bool(mapped and released and unsupported in (
                        "unsupported_clock_phase", "missing_or_invalid_live_scores"
                    ))
                    if not leaving_state_domain:
                        return None
                elif chosen.release_id == active["release_id"] and binding[4] == "LIVE_STATE_NO_META_V1":
                    activation_revision = active["revision"]
                    identity = (
                        source_identity
                        + ":live_state:"
                        + canonical_hash(
                            [source_identity, active["release_id"], activation_revision]
                        )
                    )
                    session = c.execute(
                        "SELECT * FROM analysis_sessions WHERE identity=%s FOR UPDATE", (identity,)
                    ).fetchone()
                else:
                    return None
        if mode == "LIVE_POLL" and session and activation_revision is None:
            pinned = c.execute(
                "SELECT bundle FROM models WHERE release_id=%s", (session["model_release_id"],)
            ).fetchone()
            if not supports_live_cohort(
                ModelBundle.from_dict(pinned["bundle"]).payload, obs["data"]
            ):
                return None
        if session and (session["forecast_closed_at"] or session["status"] == "QUARANTINED"):
            return session["analysis_session_id"]
        pending = c.execute("SELECT count(*) AS n FROM outbox WHERE sent_at IS NULL").fetchone()[
            "n"
        ]
        if pending >= self.settings.max_pending:
            # Roll back receipt entirely. It remains UNNORMALIZED until capacity returns.
            raise RuntimeError("OUTBOX_BACKPRESSURE")
        if not session:
            model, meta_id, patch_id, binding_time, binding_policy = (
                binding or self._binding_choice(c, obs, model, mode)
            )
            session_id = str(uuid.uuid5(uuid.NAMESPACE_URL, identity))
            c.execute(
                """INSERT INTO analysis_sessions(analysis_session_id,identity,source_mode,source_match_id,source_lobby_id,
                model_release_id,meta_snapshot_id,snapshot,source_updated_at,received_at,
                source_identity,analysis_channel,activation_revision)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                (
                    session_id,
                    identity,
                    mode,
                    obs["source_match_id"],
                    obs["source_lobby_id"],
                    model.release_id,
                    meta_id,
                    Jsonb(obs),
                    timestamp,
                    parse_time(obs["received_at"]),
                    source_identity,
                    "live_state" if activation_revision is not None else None,
                    activation_revision,
                ),
            )
            session = c.execute(
                "SELECT * FROM analysis_sessions WHERE analysis_session_id=%s", (session_id,)
            ).fetchone()
            c.execute(
                "UPDATE analysis_sessions SET binding_created_at=%s,patch_id=%s,binding_policy=%s WHERE analysis_session_id=%s",
                (binding_time, patch_id, binding_policy, session_id),
            )
            session.update(
                binding_created_at=binding_time, patch_id=patch_id, binding_policy=binding_policy
            )
            changed = True
        session_id = session["analysis_session_id"]
        if mode == "LIVE_POLL" and not leaving_state_domain:
            self.track_live_match(c, obs["source_match_id"], timestamp)
        if activation_revision is not None:
            c.execute(
                """INSERT INTO live_analysis_channels
                  (source_identity,channel,analysis_session_id,activation_revision)
                VALUES(%s,'live_state',%s,%s)
                ON CONFLICT(source_identity,channel) DO UPDATE SET
                  analysis_session_id=excluded.analysis_session_id,
                  activation_revision=excluded.activation_revision,mapped_at=clock_timestamp()
                WHERE live_analysis_channels.analysis_session_id<>excluded.analysis_session_id
                   OR live_analysis_channels.activation_revision<>excluded.activation_revision""",
                (source_identity, session_id, activation_revision),
            )
        obs = {
            **obs,
            "patch_id": session.get("patch_id"),
            "binding_created_at": wire(session.get("binding_created_at") or session["created_at"]),
            "source_mode": mode,
        }
        if session.get("meta_snapshot_id"):
            meta_row = c.execute(
                "SELECT payload FROM meta_snapshots WHERE snapshot_id=%s",
                (session["meta_snapshot_id"],),
            ).fetchone()
            obs["quality"] = {
                **obs.get("quality", {}),
                "calendar_hash": meta_row["payload"]["calendar_hash"],
            }
        elif session.get("binding_policy") == "LIVE_STATE_NO_META_V1":
            pinned = c.execute(
                "SELECT bundle->>'calendar_hash' AS calendar_hash FROM models WHERE release_id=%s",
                (session["model_release_id"],),
            ).fetchone()
            obs["quality"] = {
                **obs.get("quality", {}),
                "calendar_hash": pinned["calendar_hash"],
            }
        c.execute(
            """UPDATE analysis_sessions SET snapshot=%s,source_updated_at=%s,received_at=%s WHERE analysis_session_id=%s""",
            (Jsonb(obs), timestamp, parse_time(obs["received_at"]), session_id),
        )
        if not changed:
            return session_id
        event_id = canonical_hash([session_id, obs["source_observation_id"]])
        if c.execute(
            "SELECT 1 FROM source_observations WHERE input_event_id=%s", (event_id,)
        ).fetchone():
            return session_id
        seq = session["next_seq"]
        event = {
            "schema_version": 1,
            "input_event_id": event_id,
            "analysis_session_id": session_id,
            "session_seq": seq,
            "source_mode": mode,
            "model_release_id": session["model_release_id"],
            "meta_snapshot_id": session["meta_snapshot_id"],
            "observation": obs,
            "raw_receipt_id": receipt_id,
        }
        c.execute(
            """INSERT INTO source_observations
            (input_event_id,analysis_session_id,session_seq,payload_hash,payload,admitted_at)
            VALUES(%s,%s,%s,%s,%s,clock_timestamp())""",
            (event_id, session_id, seq, canonical_hash(event), Jsonb(event)),
        )
        self._enqueue(c, event_id, OBSERVATIONS, session_id, event)
        c.execute(
            "UPDATE analysis_sessions SET next_seq=next_seq+1 WHERE analysis_session_id=%s",
            (session_id,),
        )
        return session_id

    def next_outbox(self):
        with self.connect() as c:
            return c.execute(
                "SELECT * FROM outbox WHERE sent_at IS NULL ORDER BY id LIMIT 1"
            ).fetchone()

    def mark_sent(self, row_id):
        with self.connect() as c:
            c.execute("UPDATE outbox SET sent_at=COALESCE(sent_at,now()) WHERE id=%s", (row_id,))

    def checkpoint(self, topic, partition):
        with self.connect() as c:
            row = c.execute(
                "SELECT next_offset FROM consumer_checkpoints WHERE topic=%s AND partition_id=%s",
                (topic, partition),
            ).fetchone()
            return row["next_offset"] if row else 0

    def process_record(self, topic, partition, offset, event, model_cache=None):
        cache = model_cache if model_cache is not None else {}
        with self.connect() as c:
            c.execute(
                "INSERT INTO consumer_checkpoints VALUES(%s,%s,0) ON CONFLICT DO NOTHING",
                (topic, partition),
            )
            cursor = c.execute(
                "SELECT * FROM consumer_checkpoints WHERE topic=%s AND partition_id=%s FOR UPDATE",
                (topic, partition),
            ).fetchone()
            if offset < cursor["next_offset"]:
                return "DUPLICATE_OFFSET"
            if offset > cursor["next_offset"]:
                raise RuntimeError("OFFSET_GAP_RECOVERY_REQUIRED")
            transport = {"topic": topic, "partition": partition, "offset": offset}
            disposition = self._process_event(c, event, cache, transport)
            c.execute(
                "UPDATE consumer_checkpoints SET next_offset=%s WHERE topic=%s AND partition_id=%s",
                (offset + 1, topic, partition),
            )
            return disposition

    def _reject_session_prefix(self, c, session, through_seq, reason):
        """Dispose a broken session explicitly so it cannot starve unrelated partition keys."""
        rows = c.execute(
            "SELECT * FROM source_observations WHERE analysis_session_id=%s AND session_seq BETWEEN %s AND %s ORDER BY session_seq",
            (session["analysis_session_id"], session["next_seq_to_dispose"], through_seq),
        ).fetchall()
        for row in rows:
            c.execute(
                "INSERT INTO consumer_inbox(input_event_id,analysis_session_id,session_seq,payload_hash,disposition) VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                (
                    row["input_event_id"],
                    row["analysis_session_id"],
                    row["session_seq"],
                    row["payload_hash"],
                    reason,
                ),
            )
            observation = row["payload"]["observation"]
            decision_id = canonical_hash([row["input_event_id"], session["model_release_id"]])
            decision = {
                "prediction_revision_id": decision_id,
                "analysis_session_id": row["analysis_session_id"],
                "session_seq": row["session_seq"],
                "source_mode": session["source_mode"],
                **(source_metadata(observation.get("source_provider", "opendota"))
                   if session["source_mode"] == "LIVE_POLL" else {}),
                "game_time_s": observation["game_time_s"],
                "probability_radiant": None,
                "prediction_status": "UNAVAILABLE",
                "reason": reason,
                "source_updated_at": observation["source_updated_at"],
                "received_at": observation["received_at"],
                "inferred_at": utcnow().isoformat(),
                "model_release_id": session["model_release_id"],
                "meta_snapshot_id": session["meta_snapshot_id"],
                "features": {},
                "observed_state": {},
                "model_kind": None,
            }
            c.execute(
                "INSERT INTO decisions(prediction_revision_id,analysis_session_id,session_seq,game_time_s,decision) VALUES(%s,%s,%s,%s,%s)",
                (
                    decision_id,
                    row["analysis_session_id"],
                    row["session_seq"],
                    observation["game_time_s"],
                    Jsonb(decision),
                ),
            )
            self._enqueue(c, decision_id, PREDICTIONS, row["analysis_session_id"], decision)
        c.execute(
            "UPDATE analysis_sessions SET status='QUARANTINED',next_seq_to_dispose=GREATEST(next_seq_to_dispose,%s) WHERE analysis_session_id=%s",
            (through_seq + 1, session["analysis_session_id"]),
        )

    def _process_event(self, c, event, cache, transport):
        if (
            not isinstance(event, dict)
            or event.get("schema_version") != 1
            or not isinstance(event.get("input_event_id"), str)
        ):
            self._quarantine(c, "INVALID_ENVELOPE", {"event": event, "transport": transport})
            return "REJECTED"
        stored = c.execute(
            "SELECT * FROM source_observations WHERE input_event_id=%s", (event["input_event_id"],)
        ).fetchone()
        if not stored:
            self._quarantine(c, "UNKNOWN_INPUT", {"event": event, "transport": transport})
            return "REJECTED"
        session = c.execute(
            "SELECT * FROM analysis_sessions WHERE analysis_session_id=%s FOR UPDATE",
            (stored["analysis_session_id"],),
        ).fetchone()
        digest = canonical_hash(event)
        if digest != stored["payload_hash"]:
            self._quarantine(c, "INPUT_HASH_CONFLICT", {"event": event, "transport": transport})
            self._reject_session_prefix(c, session, stored["session_seq"], "REJECTED_HASH_CONFLICT")
            return "REJECTED"
        if c.execute(
            "SELECT 1 FROM consumer_inbox WHERE input_event_id=%s", (event["input_event_id"],)
        ).fetchone():
            return "DUPLICATE_EVENT"
        seq = event["session_seq"]
        if seq != session["next_seq_to_dispose"]:
            self._quarantine(c, "SESSION_SEQUENCE_GAP", {"event": event, "transport": transport})
            self._reject_session_prefix(c, session, seq, "REJECTED_SEQUENCE_GAP")
            return "REJECTED"
        obs = event["observation"]
        reason = None
        if session["forecast_closed_at"]:
            reason = "SKIPPED_AFTER_TRUTH"
        elif session["status"] == "QUARANTINED":
            reason = "QUARANTINED"
        elif (
            event["source_mode"] == "LIVE_POLL"
            and (utcnow() - parse_time(obs["source_updated_at"])).total_seconds()
            > self.settings.stale_seconds
        ):
            reason = "SOURCE_STALE"
        if reason:
            decision = {
                "probability_radiant": None,
                "prediction_status": "UNAVAILABLE",
                "reason": reason,
                "features": {},
                "model_kind": None,
            }
        else:
            release = session["model_release_id"]
            if release not in cache:
                bundle = c.execute(
                    "SELECT bundle FROM models WHERE release_id=%s", (release,)
                ).fetchone()["bundle"]
                cache[release] = ModelBundle.from_dict(bundle)
            meta = None
            if session["meta_snapshot_id"]:
                meta = c.execute(
                    "SELECT payload FROM meta_snapshots WHERE snapshot_id=%s",
                    (session["meta_snapshot_id"],),
                ).fetchone()["payload"]
            decision = cache[release].predict(obs, meta_snapshot=meta)
        result = {
            **decision,
            "prediction_revision_id": canonical_hash(
                [event["input_event_id"], session["model_release_id"]]
            ),
            "analysis_session_id": session["analysis_session_id"],
            "session_seq": seq,
            "game_time_s": obs["game_time_s"],
            "source_mode": event["source_mode"],
            **(source_metadata(obs.get("source_provider", "opendota"))
               if event["source_mode"] == "LIVE_POLL" else {}),
            "source_updated_at": obs["source_updated_at"],
            "source_semantic_hash": obs["semantic_hash"],
            "received_at": obs["received_at"],
            "inferred_at": utcnow().isoformat(),
            "model_release_id": session["model_release_id"],
            "meta_snapshot_id": session["meta_snapshot_id"],
            "observed_state": {
                k: obs["data"].get(k) for k in ("radiant_score", "dire_score", "radiant_lead_raw")
            },
        }
        c.execute(
            "INSERT INTO decisions(prediction_revision_id,analysis_session_id,session_seq,game_time_s,decision) VALUES(%s,%s,%s,%s,%s)",
            (
                result["prediction_revision_id"],
                session["analysis_session_id"],
                seq,
                obs["game_time_s"],
                Jsonb(result),
            ),
        )
        c.execute(
            "INSERT INTO consumer_inbox(input_event_id,analysis_session_id,session_seq,payload_hash,disposition) VALUES(%s,%s,%s,%s,%s)",
            (
                event["input_event_id"],
                session["analysis_session_id"],
                seq,
                digest,
                result["prediction_status"],
            ),
        )
        c.execute(
            "UPDATE analysis_sessions SET next_seq_to_dispose=next_seq_to_dispose+1 WHERE analysis_session_id=%s",
            (session["analysis_session_id"],),
        )
        self._enqueue(
            c, result["prediction_revision_id"], PREDICTIONS, session["analysis_session_id"], result
        )
        return result["prediction_status"]

    def capture_outcome(self, match_id, raw_body, **kwargs):
        from .outcome_evidence import capture_outcome

        return capture_outcome(self, match_id, raw_body, **kwargs)

    def finalize_outcome(
        self, match_id, result=None, *, raw_body=None, source=None, observed_at=None
    ):
        from .outcome_evidence import normalize_outcome

        if raw_body is not None:
            evidence = self.capture_outcome(
                match_id, raw_body, source=source, observed_at=observed_at
            )
            if evidence is None:
                return False
            result = {**evidence, "match_id": evidence["source_match_id"]}
            source_hash = evidence["source_hash"]
        else:
            # Legacy dict callers can confirm a label, but cannot manufacture raw evidence.
            if normalize_outcome(match_id, result) is None:
                return False
            source_hash = canonical_hash(result)
        with self.connect() as c:
            c.execute("SELECT pg_advisory_xact_lock(81001)")
            sessions = c.execute(
                "SELECT analysis_session_id FROM analysis_sessions WHERE source_match_id=%s AND source_mode='LIVE_POLL' ORDER BY analysis_session_id FOR UPDATE",
                (str(match_id),),
            ).fetchall()
            old = c.execute(
                "SELECT * FROM match_outcomes WHERE source_match_id=%s", (str(match_id),)
            ).fetchone()
            if old and old["radiant_win"] != result["radiant_win"]:
                self._quarantine(
                    c,
                    "OUTCOME_CONFLICT",
                    {"match_id": match_id, "source_hash": source_hash},
                )
                return False
            c.execute(
                "INSERT INTO match_outcomes(source_match_id,radiant_win,source_hash,available_at) VALUES(%s,%s,%s,clock_timestamp()) ON CONFLICT DO NOTHING",
                (str(match_id), result["radiant_win"], source_hash),
            )
            # Preserve the actual canonical revision and its original availability,
            # including legacy confirmations that predate this revision ledger.
            c.execute(
                """INSERT INTO match_outcome_revisions
                (source_match_id,radiant_win,source_hash,available_at)
                SELECT source_match_id,radiant_win,source_hash,available_at
                FROM match_outcomes WHERE source_match_id=%s ON CONFLICT DO NOTHING""",
                (str(match_id),),
            )
            for row in sessions:
                c.execute(
                    "UPDATE analysis_sessions SET forecast_closed_at=COALESCE(forecast_closed_at,clock_timestamp()),status='COMPLETED_CONFIRMED',outcome_status='CONFIRMED' WHERE analysis_session_id=%s",
                    (row["analysis_session_id"],),
                )
        return True

    def outcome_candidate(self):
        with self.connect() as c:
            row = c.execute("""SELECT * FROM analysis_sessions WHERE source_mode='LIVE_POLL' AND forecast_closed_at IS NULL
                AND source_updated_at<now()-interval '3 minutes' AND (next_outcome_check IS NULL OR next_outcome_check<now())
                ORDER BY next_outcome_check NULLS FIRST,created_at LIMIT 1 FOR UPDATE""").fetchone()
            if row:
                delay = min(86400, 900 * 2 ** min(row["outcome_attempts"], 7))
                c.execute(
                    "UPDATE analysis_sessions SET outcome_checked_at=now(),next_outcome_check=%s,outcome_attempts=outcome_attempts+1 WHERE analysis_session_id=%s",
                    (utcnow() + timedelta(seconds=delay), row["analysis_session_id"]),
                )
            return row

    def system_status(self):
        with self.connect() as c:
            active = c.execute(
                "SELECT d.release_id,d.revision,d.activated_at,m.bundle->>'model_kind' AS model_kind,"
                "m.bundle->'training_recipe'->>'recipe_id' AS recipe_id,"
                "m.bundle->'serving_gate' AS serving_gate,m.bundle->'aggregate' AS support,"
                "m.bundle->'experimental_release' AS experimental_release "
                "FROM model_default d JOIN models m USING(release_id) WHERE d.id=1"
            ).fetchone()
            candidate = c.execute(
                "SELECT release_id,mlflow_run_id,registered_at,report->'serving_gate' AS serving_gate,report->'counts' AS counts FROM model_publications ORDER BY registered_at DESC LIMIT 1"
            ).fetchone()
            meta = c.execute(
                """WITH latest AS MATERIALIZED (
                    SELECT snapshot_id,patch_id,cutoff,published_at,payload
                    FROM meta_snapshots ORDER BY published_at DESC,snapshot_id DESC LIMIT 1
                )
                SELECT snapshot_id,patch_id,cutoff,published_at,payload->'aggregate' AS support
                FROM latest"""
            ).fetchone()
            activity_rows = c.execute(
                """SELECT s.source_mode,count(*) AS available_decisions,
                  count(DISTINCT s.analysis_session_id) AS sessions,
                  count(DISTINCT s.source_match_id) AS matches,max(d.created_at) AS last_created_at
                FROM decisions d JOIN analysis_sessions s USING(analysis_session_id)
                JOIN models m ON m.release_id=s.model_release_id
                WHERE m.bundle->>'model_kind'='live_score_logistic_v1'
                  AND d.decision->>'model_release_id'=s.model_release_id AND """
                + LIVE_STATE_AVAILABLE_SQL
                + " GROUP BY s.source_mode"
            ).fetchall()
            activity = {r["source_mode"]: r for r in activity_rows}
            return wire(
                {
                    "starter_demo": c.execute(
                        """SELECT s.analysis_session_id,s.source_mode FROM demo_jobs j
                        JOIN analysis_sessions s USING(analysis_session_id)
                        WHERE j.id=%s AND s.source_mode='SYNTHETIC_DEMO'""", (STARTER_DEMO_ID,),
                    ).fetchone(),
                    "forecast_activity": {
                        "model_kind": "live_score_logistic_v1",
                        "by_source_mode": [
                            activity.get(
                                mode,
                                {
                                    "source_mode": mode,
                                    "available_decisions": 0,
                                    "sessions": 0,
                                    "matches": 0,
                                    "last_created_at": None,
                                },
                            )
                            for mode in ("LIVE_POLL", "SYNTHETIC_DEMO", "HISTORICAL_REPLAY")
                        ],
                    },
                    "status": "ok",
                    "stage": 9,
                    "live_tracking": {
                        "active_matches": len(self.live_tracking_ids(c)),
                        "max_matches": self.settings.max_live_matches,
                    },
                    "active_model": active,
                    "latest_candidate": candidate,
                    "latest_meta": meta,
                    "heartbeats": c.execute("SELECT * FROM heartbeats ORDER BY role").fetchall(),
                    "pending_outbox": c.execute(
                        "SELECT count(*) n FROM outbox WHERE sent_at IS NULL"
                    ).fetchone()["n"],
                    "quarantined": c.execute("SELECT count(*) n FROM quarantine").fetchone()["n"],
                    "capabilities": {
                        "live": True,
                        "synthetic_demo": True,
                        "historical_replay": False,
                        "draft_meta_model": True,
                        "draft_meta_active": bool(
                            active
                            and active["model_kind"] in ("draft_meta_clock_v1", "draft_residual_v2")
                        ),
                        "live_state_active": bool(
                            active and active["model_kind"] == "live_score_logistic_v1"
                        ),
                        "batch_dbt": True,
                        "mlflow_tracking": True,
                    },
                }
            )

    def catalog_coverage(self):
        with self.connect() as c:
            c.execute("SET TRANSACTION READ ONLY")
            c.execute("SET LOCAL statement_timeout = '2000ms'")
            active = c.execute(
                "SELECT m.bundle FROM model_default d JOIN models m USING(release_id) WHERE d.id=1"
            ).fetchone()
            active_model = ModelBundle.from_dict(active["bundle"]) if active else None
            receipts = c.execute(
                """SELECT p.provider,r.received_at,r.raw_body,r.complete FROM unnest(%s::text[]) AS p(provider)
                LEFT JOIN LATERAL (
                    SELECT complete,received_at,CASE WHEN octet_length(raw_body)<=2000000 THEN raw_body END AS raw_body
                    FROM raw_receipts WHERE source_mode='LIVE_POLL' AND status='NORMALIZED'
                    AND source_provider=p.provider ORDER BY received_at DESC,id DESC LIMIT 1
                ) r ON true""", (list(LIVE_ADAPTERS),),
            ).fetchall()
        by_provider = {}
        evaluated_at = utcnow()
        for receipt in receipts:
            provider = receipt["provider"]
            report = {"status": "unavailable", "source": provider, "scope": "latest_successful_live_receipt"}
            if receipt["raw_body"] is not None:
                try:
                    report = live_receipt_coverage(
                        receipt["raw_body"], receipt["received_at"], now=evaluated_at,
                        source_provider=provider, stale_seconds=self.settings.stale_seconds,
                        model_supports_cohort=lambda data: bool(
                            active_model and active_model.model_kind == "live_score_logistic_v1"
                            and supports_live_cohort(active_model.payload, data)
                        ),
                    )
                    report["complete"] = receipt["complete"]
                except (ValueError, TypeError, OverflowError):
                    pass
            by_provider[provider] = report
        return {**by_provider["opendota"], "by_provider": by_provider}

    def catalog(self, cohort="all", scope="all", *, match_id=None, connection=None):
        if scope not in ("all", "live_state"):
            raise ValueError("unsupported forecast scope")
        if cohort not in ("all", "all_pick"):
            raise ValueError("unsupported catalog cohort")
        with self.connect() if connection is None else nullcontext(connection) as c:
            rows = c.execute(
                """SELECT cat.*,s.analysis_session_id,s.status AS session_status,
                  s.outcome_status,s.forecast_closed_at,s.model_release_id,s.binding_policy,
                  s.patch_id AS session_patch_id,m.bundle->>'model_kind' AS model_kind,
                  CASE WHEN m.bundle->>'model_kind'='live_score_logistic_v1'
                    THEN m.bundle END AS model_bundle,
                  CASE WHEN m.bundle->>'model_kind'='live_score_logistic_v1'
                    THEN mapped.analysis_session_id IS NOT NULL ELSE true END AS analysis_current,
                  m.bundle->'serving_gate'->>'status' AS model_validation_status,
                  m.bundle->>'forecast_scope' AS forecast_scope,d.decision,
                  EXISTS(SELECT 1 FROM known_completed_matches k WHERE k.source_match_id=cat.snapshot->>'source_match_id')
                  OR EXISTS(SELECT 1 FROM match_outcomes o WHERE o.source_match_id=cat.snapshot->>'source_match_id') AS known_completed
                FROM catalog cat
                LEFT JOIN model_default active ON active.id=1
                LEFT JOIN live_analysis_channels ch ON ch.source_identity=cat.identity
                  AND ch.channel='live_state' AND ch.activation_revision=active.revision
                LEFT JOIN analysis_sessions mapped ON mapped.analysis_session_id=ch.analysis_session_id
                  AND mapped.model_release_id=active.release_id
                LEFT JOIN analysis_sessions legacy ON legacy.identity=cat.identity
                LEFT JOIN analysis_sessions s ON s.analysis_session_id=
                  COALESCE(mapped.analysis_session_id,legacy.analysis_session_id)
                LEFT JOIN models m ON m.release_id=s.model_release_id
                LEFT JOIN LATERAL(SELECT decision FROM decisions
                  WHERE analysis_session_id=s.analysis_session_id ORDER BY session_seq DESC LIMIT 1) d ON true
                WHERE (%s = 'all' OR cat.snapshot->'data'->>'game_mode' IN ('1','22'))
                  AND (%s = 'all' OR cat.present)
                  AND (%s::text IS NULL OR (cat.identity LIKE 'LIVE_POLL:%%'
                      AND cat.snapshot->>'source_match_id' = %s))
                ORDER BY cat.present DESC,cat.source_updated_at DESC,cat.last_seen_at DESC,cat.identity"""
                + (" LIMIT 200" if scope == "all" else ""),
                (cohort, scope, match_id, match_id),
            ).fetchall()
            result = []
            tracked = self.live_tracking(c)
            policy_cache = {}  # One SELECT snapshot, never shared across requests.
            for row in rows:
                view = wire(
                    {
                        **row["snapshot"],
                        **source_metadata(row["snapshot"].get("source_provider", "opendota")),
                        "identity": row["identity"],
                        "source_identity": row["identity"],
                        "analysis_current": row["analysis_current"],
                        "source_mode": "LIVE_POLL",
                        "present": row["present"],
                        "present_providers": row["present_providers"],
                        "live_freshness_at": row["live_freshness_at"],
                        "analysis_session_id": row["analysis_session_id"],
                        "session_status": row["session_status"],
                        "status": row["session_status"],
                        "outcome_status": row["outcome_status"],
                        "forecast_closed_at": row["forecast_closed_at"],
                        "known_completed": row["known_completed"],
                        "model_release_id": row["model_release_id"],
                        "binding_policy": row["binding_policy"],
                        "patch_id": row["session_patch_id"],
                        "model_kind": row["model_kind"],
                        "model_validation_status": row["model_validation_status"],
                        "forecast_scope": row["forecast_scope"],
                        "eligibility_reason": row["eligibility_reason"]
                        or ("MISSING" if not row["present"] else None)
                        or (
                            "SOURCE_STALE"
                            if row["live_freshness_at"] is None or (utcnow() - row["live_freshness_at"]).total_seconds()
                            > self.settings.stale_seconds
                            else None
                        ),
                        "source_age_s": max(
                            0, (utcnow() - row["source_updated_at"]).total_seconds()
                        ),
                        "last_seen_at": row["last_seen_at"],
                    }
                )
                if row["analysis_session_id"]:
                    self._apply_tracking_capacity(view, tracked)
                view["forecast_availability"] = forecast_availability(
                    view,
                    row["decision"],
                    stale_seconds=self.settings.stale_seconds,
                    model_payload=_state_policy(row["model_bundle"], policy_cache),
                )
                # A catalog card may render only a verified current state probability.
                # Historical/session endpoints keep their original decision history.
                view["current_decision"] = (
                    {
                        key: row["decision"][key]
                        for key in (
                            "analysis_session_id",
                            "prediction_revision_id",
                            "session_seq",
                            "model_kind",
                            "model_release_id",
                            "prediction_status",
                            "probability_radiant",
                            "source_semantic_hash",
                            "source_provider",
                            "source_adapter",
                            "game_time_s",
                            "observed_state",
                            "source_updated_at",
                            "received_at",
                            "inferred_at",
                            "out_of_training_cohort",
                            "model_validation_status",
                            "quality_claim_permitted",
                            "forecast_scope",
                            "training_cohort",
                            "supported_serving_domain",
                        )
                        if key in row["decision"]
                    }
                    if view["forecast_availability"]["available_current_forecast"]
                    else None
                )
                if scope == "all" or view["forecast_availability"]["can_forecast"]:
                    result.append(view)
                if len(result) >= 200:
                    break
            return result

    def match_lookup(self, match_id):
        """Resolve a real match across saved data, independent of list pagination."""
        with self.connect() as c:
            c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            rows = self.catalog(match_id=match_id, connection=c)
            item = next(
                (row for row in rows if row["forecast_availability"]["can_forecast"]),
                rows[0] if rows else None,
            )
            current_session = (
                item["analysis_session_id"]
                if item and item["forecast_availability"]["can_forecast"]
                else None
            )
            session = c.execute(
                """SELECT s.analysis_session_id FROM analysis_sessions s
                WHERE s.source_mode='LIVE_POLL' AND s.source_match_id=%s
                  AND EXISTS (SELECT 1 FROM source_observations o
                              WHERE o.analysis_session_id=s.analysis_session_id)
                ORDER BY (s.analysis_session_id=%s) DESC,s.source_updated_at DESC,
                         s.created_at DESC,s.analysis_session_id
                LIMIT 1""",
                (match_id, current_session),
            ).fetchone()
            # CURRENT jobs belong to their continuously updated analysis session.
            # Archived jobs can point directly at an immutable completed calculation.
            job = c.execute(
                """SELECT job_id FROM on_demand_jobs WHERE source_match_id=%s
                  AND source_identity LIKE 'LIVE_POLL:%%' AND purpose='ARCHIVED_SNAPSHOT_ESTIMATE'
                  AND status='SUCCEEDED' AND result->>'prediction_status'='AVAILABLE'
                  AND result->>'model_kind'='live_score_logistic_v1'
                ORDER BY snapshot->>'source_updated_at' DESC,completed_at DESC,job_id LIMIT 1""",
                (match_id,),
            ).fetchone()
            completed = c.execute(
                """SELECT EXISTS(SELECT 1 FROM known_completed_matches WHERE source_match_id=%s)
                OR EXISTS(SELECT 1 FROM match_outcomes WHERE source_match_id=%s) AS known""",
                (match_id, match_id),
            ).fetchone()["known"]
            imported = c.execute(
                "SELECT view, refresh_due FROM opendota_cached_matches WHERE match_id=%s AND view IS NOT NULL",
                (match_id,),
            ).fetchone()
        if not (item or job or session or completed or imported):
            return None
        return {
            "match_id": match_id,
            "session_id": session["analysis_session_id"] if session else None,
            "job_id": str(job["job_id"]) if job else None,
            "catalog_item": item,
            "known_completed": completed or bool(imported),
            **({"imported_match": imported["view"], "import_refresh_due": imported["refresh_due"]}
               if imported else {}),
        }

    def _session_view(self, c, row, policy_cache=None, tracked=None):
        if not row:
            return None
        sid = row["analysis_session_id"]
        latest = c.execute(
            """SELECT d.decision,
              CASE WHEN m.bundle->>'model_kind'='live_score_logistic_v1' THEN m.bundle END AS model_bundle,
              m.bundle->>'model_kind' AS model_kind,
              m.bundle->'serving_gate'->>'status' AS model_validation_status,
              m.bundle->>'forecast_scope' AS forecast_scope,
              m.bundle->>'model_kind'='live_score_logistic_v1' AND EXISTS(
                SELECT 1 FROM decisions d WHERE d.analysis_session_id=%s AND """
            + LIVE_STATE_AVAILABLE_SQL
            + """ AND d.decision->>'model_release_id'=m.release_id
              ) AS has_saved_live_state_forecast
              FROM models m LEFT JOIN LATERAL(SELECT decision FROM decisions
                WHERE analysis_session_id=%s ORDER BY session_seq DESC LIMIT 1) d ON true
              WHERE m.release_id=%s""",
            (sid, sid, row["model_release_id"]),
        ).fetchone()
        good = c.execute(
            "SELECT decision FROM decisions WHERE analysis_session_id=%s AND decision->>'prediction_status'='AVAILABLE' ORDER BY session_seq DESC LIMIT 1",
            (sid,),
        ).fetchone()
        view = {
            **row,
            **row["snapshot"],
            "has_saved_live_state_forecast": bool(
                row["source_mode"] == "LIVE_POLL"
                and latest
                and latest["has_saved_live_state_forecast"]
            ),
            "current_decision": latest["decision"] if latest else None,
            "model_kind": latest["model_kind"] if latest else None,
            "model_validation_status": latest["model_validation_status"] if latest else None,
            "forecast_scope": latest["forecast_scope"] if latest else None,
            "last_available_prediction": good["decision"] if good else None,
            "source_age_s": max(0, (utcnow() - row["source_updated_at"]).total_seconds()),
        }
        source_identity = row.get("source_identity") or row["identity"]
        view.update(
            identity=source_identity,
            source_identity=source_identity,
            analysis_identity=row["identity"],
        )
        if row["source_mode"] == "LIVE_POLL":
            view.update(source_metadata(row["snapshot"].get("source_provider", "opendota")))
            current = c.execute(
                """SELECT s.analysis_session_id FROM live_analysis_channels ch
                JOIN analysis_sessions s ON s.analysis_session_id=ch.analysis_session_id
                JOIN model_default d ON d.id=1 AND d.release_id=s.model_release_id
                  AND d.revision=ch.activation_revision
                WHERE ch.source_identity=%s AND ch.channel='live_state'""",
                (source_identity,),
            ).fetchone()
            view["analysis_current"] = (
                current["analysis_session_id"] == sid
                if current
                else row["identity"] == source_identity
                and view["model_kind"] != "live_score_logistic_v1"
            )
        # Control-plane eligibility may change without a new prediction.
        cat = c.execute(
            "SELECT eligibility_reason,present,live_freshness_at FROM catalog WHERE identity=%s", (source_identity,)
        ).fetchone()
        if cat:
            view["present"] = cat["present"]
            view["live_freshness_at"] = cat["live_freshness_at"]
            view["eligibility_reason"] = cat["eligibility_reason"] or (
                "MISSING" if not cat["present"] else None
            )
            if cat["present"] and (cat["live_freshness_at"] is None or
                (utcnow() - cat["live_freshness_at"]).total_seconds() > self.settings.stale_seconds):
                view["eligibility_reason"] = "SOURCE_STALE"
        if (
            row["source_mode"] == "LIVE_POLL"
            and view["source_age_s"] > self.settings.stale_seconds
            and not row["forecast_closed_at"]
        ):
            view["eligibility_reason"] = "SOURCE_STALE"
        if row["source_mode"] == "LIVE_POLL" and not row["forecast_closed_at"]:
            self._apply_tracking_capacity(view, self.live_tracking(c) if tracked is None else tracked)
        if row["outcome_status"] == "CONFIRMED":
            label = c.execute(
                "SELECT radiant_win FROM match_outcomes WHERE source_match_id=%s",
                (row["source_match_id"],),
            ).fetchone()
            view["radiant_win"] = label["radiant_win"] if label else None
        del view["snapshot"]
        view = wire(view)
        view["forecast_availability"] = forecast_availability(
            view,
            view["current_decision"],
            stale_seconds=self.settings.stale_seconds,
            model_payload=_state_policy(latest["model_bundle"], policy_cache) if latest else None,
        )
        return view

    def sessions(self, source_mode=None, scope="all"):
        if scope not in ("all", "live_state"):
            raise ValueError("unsupported forecast scope")
        with self.connect() as c:
            c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            rows = c.execute(
                """SELECT s.* FROM analysis_sessions s JOIN models m ON m.release_id=s.model_release_id
                WHERE (%s::text IS NULL OR s.source_mode=%s)
                  AND (%s='all' OR (s.source_mode='LIVE_POLL'
                    AND m.bundle->>'model_kind'='live_score_logistic_v1'
                    AND EXISTS(SELECT 1 FROM decisions d WHERE d.analysis_session_id=s.analysis_session_id
                      AND d.decision->>'model_release_id'=s.model_release_id AND """
                + LIVE_STATE_AVAILABLE_SQL
                + """))) ORDER BY s.created_at DESC LIMIT 200""",
                (source_mode, source_mode, scope),
            ).fetchall()
            policy_cache = {}
            tracked = self.live_tracking(c)
            return [self._session_view(c, r, policy_cache, tracked) for r in rows]

    def session(self, session_id):
        with self.connect() as c:
            return self._session_view(
                c,
                c.execute(
                    "SELECT * FROM analysis_sessions WHERE analysis_session_id=%s", (session_id,)
                ).fetchone(),
            )

    def decisions(self, session_id, after_sequence=0, limit=200):
        with self.connect() as c:
            view = self._session_view(
                c,
                c.execute(
                    "SELECT * FROM analysis_sessions WHERE analysis_session_id=%s", (session_id,)
                ).fetchone(),
            )
            if view is None:
                return None
            rows = c.execute(
                "SELECT decision FROM decisions WHERE analysis_session_id=%s AND session_seq>%s ORDER BY session_seq LIMIT %s",
                (session_id, after_sequence, limit),
            ).fetchall()
            items = [r["decision"] for r in rows]
            return {
                "items": items,
                "next_cursor": items[-1]["session_seq"] if items else after_sequence,
                "current_decision": view["current_decision"],
                "last_available_prediction": view["last_available_prediction"],
                "source_age_s": view["source_age_s"],
                "eligibility_reason": view.get("eligibility_reason"),
                "status": view["status"],
            }

    def _seed_starter_demo(self, c, model):
        job = c.execute(
            """INSERT INTO demo_jobs(id,idempotency_key) VALUES(%s,'starter-score-v1')
            ON CONFLICT DO NOTHING RETURNING *""", (STARTER_DEMO_ID,),
        ).fetchone()
        if job:
            self._emit_demo_frame(c, job, model)

    def _emit_demo_frame(self, c, job, model):
        obs = normalize_live(demo_frame(job["id"], job["next_frame"]), utcnow())
        if job["id"] == STARTER_DEMO_ID:
            obs["quality"].update(patch_resolution="synthetic_fixture", fixture_patch_id=STARTER_PATCH)
        session = self._admit(
            c, obs, "SYNTHETIC_DEMO", model, identity_override="SYNTHETIC_DEMO:" + job["id"]
        )
        c.execute(
            """UPDATE demo_jobs SET next_frame=next_frame+1,due_at=now()+interval '2 seconds',
            analysis_session_id=%s WHERE id=%s""", (session, job["id"]),
        )

    def create_demo(self, idempotency_key):
        with self.connect() as c:
            c.execute("SELECT pg_advisory_xact_lock(81002)")
            row = c.execute(
                "SELECT * FROM demo_jobs WHERE idempotency_key=%s", (idempotency_key,)
            ).fetchone()
            if not row:
                if (
                    c.execute("SELECT count(*) n FROM demo_jobs WHERE state='RUNNING'").fetchone()[
                        "n"
                    ]
                    >= 5
                ):
                    raise ValueError("Demo capacity reached")
                row = c.execute(
                    "INSERT INTO demo_jobs(id,idempotency_key) VALUES(%s,%s) RETURNING *",
                    (uid(), idempotency_key),
                ).fetchone()
            return wire({**row, "source_mode": "SYNTHETIC_DEMO"})

    def demo_tick(self, model):
        with self.connect() as c:
            jobs = c.execute(
                "SELECT * FROM demo_jobs WHERE state='RUNNING' AND due_at<=now() ORDER BY created_at FOR UPDATE"
            ).fetchall()
            for job in jobs:
                if job["next_frame"] >= 12:
                    row = c.execute(
                        "SELECT next_seq,next_seq_to_dispose FROM analysis_sessions WHERE analysis_session_id=%s",
                        (job["analysis_session_id"],),
                    ).fetchone()
                    if row and row["next_seq"] == row["next_seq_to_dispose"]:
                        c.execute(
                            "UPDATE demo_jobs SET state='COMPLETED' WHERE id=%s", (job["id"],)
                        )
                        c.execute(
                            "UPDATE analysis_sessions SET status='COMPLETED' WHERE analysis_session_id=%s",
                            (job["analysis_session_id"],),
                        )
                    continue
                self._emit_demo_frame(c, job, model)
