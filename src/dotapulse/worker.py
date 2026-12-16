"""Singleton bounded loops. Persistent state lives in PG, not process memory."""

from __future__ import annotations

import argparse
import json
import logging
import math
import signal
import threading

import httpx
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from .config import Settings
from .contracts import utcnow
from .model import ModelBundle
from .storage import DLQ, OBSERVATIONS, PREDICTIONS, Storage

LOG = logging.getLogger("dotapulse")
STOP = threading.Event()
SINGLETON_LOCKS = {
    "collector": 82001,
    "relay": 82002,
    "demo": 82003,
    "outcome": 82004,
    "inference": 82005,
    "on_demand": 82006,
    "steam_collector": 82007,
    "league_collector": 82008,
    "ranked_collector": 82009,
}


def decode_record(raw, topic, partition, offset):
    def reject_constant(value):
        raise ValueError("non-finite JSON number")

    def finite_float(value):
        result = float(value)
        if not math.isfinite(result):
            raise ValueError("non-finite JSON number")
        return result

    try:
        return json.loads(raw, parse_constant=reject_constant, parse_float=finite_float)
    except (ValueError, TypeError, UnicodeDecodeError, RecursionError):
        return {
            "invalid_bytes_hex": (raw or b"").hex(),
            "topic": topic,
            "partition": partition,
            "offset": offset,
        }


def fetch(storage, path, *, raw_bytes=False, max_bytes=2_000_000):
    # OpenDota charges Explorer as ten rate-limit units, even for one HTTP call.
    reserved = (
        storage.reserve_request(cost=10)
        if path.split("?", 1)[0].rstrip("/") == "/explorer"
        else storage.reserve_request()
    )
    if not reserved:
        raise RuntimeError("SOURCE_BUDGET_EXHAUSTED")
    settings = storage.settings
    with (
        httpx.Client(timeout=httpx.Timeout(20, connect=8), follow_redirects=False) as client,
        client.stream(
            "GET",
            settings.source_url + path,
            headers={"User-Agent": "DotaPulse-course-project/0.1"},
        ) as response,
    ):
        if response.status_code == 429:
            retry = response.headers.get("retry-after", "300")
            storage.block_source(int(retry) if retry.isdecimal() else 300)
        response.raise_for_status()
        for name, delay in [
            ("x-rate-limit-remaining-day", 86400),
            ("x-rate-limit-remaining-minute", 60),
        ]:
            if response.headers.get(name) == "0":
                storage.block_source(delay)
        chunks = []
        size = 0
        for chunk in response.iter_bytes():
            size += len(chunk)
            if size > max_bytes:
                raise RuntimeError("SOURCE_BODY_TOO_LARGE")
            chunks.append(chunk)
        body = b"".join(chunks)
        return body if raw_bytes else body.decode("utf-8")


def supervise(storage, role, lock_id, interval, operation):
    # Session-level advisory lock lives on a dedicated connection; no network IO in a DB transaction.
    while not STOP.is_set():
        try:
            with storage.connect(autocommit=True) as lease:
                if not lease.execute(
                    "SELECT pg_try_advisory_lock(%s) AS locked", (lock_id,)
                ).fetchone()["locked"]:
                    raise RuntimeError("SINGLETON_OWNER_EXISTS")
                while not STOP.is_set():
                    lease.execute("SELECT 1")
                    try:
                        operation()
                        if role not in ("collector", "steam_collector", "league_collector", "ranked_collector"):
                            storage.heartbeat(role, "ok")
                    except Exception as error:  # noqa: BLE001 - supervise and report worker failures
                        LOG.warning(
                            json.dumps(
                                {
                                    "role": role,
                                    "error": type(error).__name__,
                                    "message": str(error)[:200],
                                }
                            )
                        )
                        storage.heartbeat(
                            role,
                            "degraded",
                            error=type(error).__name__,
                            reason=str(error)[:160],
                        )
                    STOP.wait(interval)
        except Exception as error:  # noqa: BLE001 - supervise and report worker failures
            LOG.warning("%s lease unavailable: %s", role, type(error).__name__)
            STOP.wait(5)


def stream(storage, model):
    from .on_demand import process_next as process_on_demand

    settings = storage.settings
    producer = Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "message.timeout.ms": 15000,
            "queue.buffering.max.messages": 1000,
        }
    )

    def collect():
        storage.process_receipts(model)
        if not settings.live_enabled:
            storage.heartbeat("collector", "disabled", reason="LIVE_DISABLED")
            return
        raw = fetch(storage, "/live")
        storage.save_receipt(raw)
        storage.process_receipts(model)
        storage.heartbeat("collector", "ok", last_success=utcnow().isoformat())

    def relay():
        # One owner and one ACK at a time: preserves each session's enqueue order.
        for _ in range(50):
            if STOP.is_set():
                break
            row = storage.next_outbox()
            if not row:
                break
            result = []
            producer.produce(
                row["topic"],
                key=row["event_key"],
                value=json.dumps(row["payload"], allow_nan=False).encode(),
                on_delivery=lambda error, message, delivered=result: delivered.append(error),
            )
            remaining = producer.flush(16)
            if remaining or not result or result[0]:
                raise RuntimeError("KAFKA_DELIVERY_NOT_CONFIRMED")
            storage.mark_sent(row["id"])  # ACK-before-mark crash intentionally retries identical ID

    def outcomes():
        if not settings.live_enabled:
            return
        row = storage.outcome_candidate()
        if row:
            storage.finalize_outcome(
                row["source_match_id"],
                raw_body=fetch(storage, "/matches/" + row["source_match_id"], raw_bytes=True),
            )

    jobs = [
        ("collector", SINGLETON_LOCKS["collector"], settings.poll_seconds, collect),
        ("relay", SINGLETON_LOCKS["relay"], 0.25, relay),
        ("demo", SINGLETON_LOCKS["demo"], 1, lambda: storage.demo_tick(model)),
        ("outcome", SINGLETON_LOCKS["outcome"], 60, outcomes),
        ("on_demand", SINGLETON_LOCKS["on_demand"], 1, lambda: process_on_demand(storage, model)),
    ]
    threads = [threading.Thread(target=supervise, args=(storage, *job), daemon=True) for job in jobs]
    for thread in threads:
        thread.start()
    while not STOP.wait(1):
        if any(not t.is_alive() for t in threads):
            raise RuntimeError("WORKER_LOOP_DIED")
    for thread in threads:
        thread.join(timeout=25)
    producer.flush(3)


def steam_collector(storage, model):
    from .steam_live import SteamLiveError, fetch_steam_live

    def collect():
        storage.process_receipts(model)
        if not storage.settings.live_enabled:
            storage.heartbeat("steam_collector", "disabled", reason="LIVE_DISABLED")
            return
        retry_at = storage.steam_retry_at()
        if retry_at is not None:
            storage.heartbeat(
                "steam_collector", "degraded", reason="STEAM_BACKOFF", retry_at=retry_at.isoformat()
            )
            return
        try:
            games = fetch_steam_live(storage.settings.steam_key_file)
        except SteamLiveError as exc:
            # Only an upstream cooldown applies to the other Steam API method.
            # The supervisor already spaces this feed's retries after transport errors.
            if exc.retry_after is not None:
                storage.block_steam(exc.retry_after)
            if exc.partial_rows:
                storage.save_receipt(
                    json.dumps(exc.partial_rows, allow_nan=False, separators=(",", ":")),
                    source_provider="steam", complete=False,
                )
                storage.process_receipts(model)
            raise
        if games is None:
            storage.heartbeat("steam_collector", "disabled", reason="STEAM_KEY_MISSING")
            return
        storage.save_receipt(json.dumps(games, allow_nan=False, separators=(",", ":")), source_provider="steam")
        storage.process_receipts(model)
        storage.heartbeat("steam_collector", "ok", last_success=utcnow().isoformat(), rows=len(games))

    # Optional role; a standalone installation can run solely against OpenDota.
    supervise(
        storage, "steam_collector", SINGLETON_LOCKS["steam_collector"],
        storage.settings.poll_seconds, collect,
    )


def league_collector(storage, model):
    from .steam_live import SteamLiveError
    from .valve_league import fetch_valve_league

    rotation = 0

    def collect():
        nonlocal rotation
        role = "league_collector"
        if not storage.settings.live_enabled:
            storage.heartbeat(role, "disabled", reason="LIVE_DISABLED")
            return
        deadlines = [x for x in (storage.league_retry_at(), storage.steam_retry_at()) if x]
        if deadlines:
            storage.heartbeat(role, "degraded", reason="VALVE_BACKOFF", retry_at=max(deadlines).isoformat())
            return
        try:
            result = fetch_valve_league(
                storage.settings.steam_key_file,
                storage.league_priority_match_ids(),
                rotation=rotation,
                stale_seconds=storage.settings.stale_seconds,
            )
        except SteamLiveError as exc:
            if exc.retry_after is not None:
                storage.block_league(exc.retry_after)
            raise
        if result is None:
            storage.heartbeat(role, "disabled", reason="STEAM_KEY_MISSING")
            return
        rotation = result.next_rotation
        if result.retry_after is not None:
            storage.block_league(result.retry_after)
        if not result.complete and not result.rows:
            storage.heartbeat(role, "degraded", reason=result.error or "INCOMPLETE_LEAGUE_POLL")
            return
        storage.save_receipt(
            json.dumps(result.rows, allow_nan=False, separators=(",", ":")),
            source_provider="valve_league", complete=result.complete,
        )
        storage.process_receipts(model)
        details = {"last_success": utcnow().isoformat(), "rows": len(result.rows)}
        if result.error:
            details["reason"] = result.error
        storage.heartbeat(role, "ok" if result.complete else "degraded", **details)

    supervise(storage, "league_collector", SINGLETON_LOCKS["league_collector"], storage.settings.poll_seconds, collect)


def ranked_collector(storage, model):
    from .valve_league import fetch_ranked_realtime

    role = "ranked_collector"

    def collect():
        if not storage.settings.live_enabled:
            storage.heartbeat(role, "disabled", reason="LIVE_DISABLED")
            return
        deadline = storage.ranked_retry_at()
        if deadline is not None:
            storage.heartbeat(role, "degraded", reason="VALVE_BACKOFF", retry_at=deadline.isoformat())
            return
        storage.prune_ranked_seeds()
        seeds = storage.ranked_realtime_seeds()
        if not seeds:
            storage.heartbeat(role, "ok", candidates=0)
            return
        result = fetch_ranked_realtime(seeds, stale_seconds=storage.settings.stale_seconds)
        if result.retry_after is not None:
            storage.block_ranked(result.retry_after)
        storage.record_ranked_detail_attempts(result.attempted_match_ids)
        if result.complete or result.rows or result.ended:
            storage.save_receipt(
                json.dumps(result.rows, allow_nan=False, separators=(",", ":")),
                source_provider="valve_ranked", complete=result.complete,
                ranked_ends=result.ended,
            )
            storage.process_receipts(model)
        details = {"candidates": len(seeds), "attempted": len(result.attempted_match_ids),
                   "rows": len(result.rows), "ended": len(result.ended)}
        if result.complete or result.rows or result.ended:
            details["last_success"] = utcnow().isoformat()
        if result.error:
            details["reason"] = result.error
        storage.heartbeat(role, "ok" if result.complete else "degraded", **details)

    # Discovery runs once per minute. A selected server can publish several frames between listings.
    supervise(storage, role, SINGLETON_LOCKS[role], max(30, storage.settings.poll_seconds / 2), collect)


def inference(storage):
    consumer = Consumer(
        {
            "bootstrap.servers": storage.settings.kafka_bootstrap,
            "group.id": "dotapulse-inference-v1",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "error",
            "max.poll.interval.ms": 120000,
            "session.timeout.ms": 15000,
        }
    )
    cache = {}

    def assign(c, partitions):
        for part in partitions:
            offset = storage.checkpoint(part.topic, part.partition)
            low, high = c.get_watermark_offsets(part, timeout=10)
            if not low <= offset <= high:
                raise RuntimeError("CHECKPOINT_OUTSIDE_RETENTION")
            part.offset = offset
        c.assign(partitions)

    consumer.subscribe([OBSERVATIONS], on_assign=assign)
    try:
        with storage.connect(autocommit=True) as lease:
            if not lease.execute(
                "SELECT pg_try_advisory_lock(%s) AS locked", (SINGLETON_LOCKS["inference"],)
            ).fetchone()[
                "locked"
            ]:
                raise RuntimeError("SINGLETON_OWNER_EXISTS")
            while not STOP.is_set():
                lease.execute("SELECT 1")
                message = consumer.poll(1)
                if message is not None:
                    if message.error():
                        raise RuntimeError(str(message.error()))
                    event = decode_record(
                        message.value(), message.topic(), message.partition(), message.offset()
                    )
                    storage.process_record(
                        message.topic(), message.partition(), message.offset(), event, cache
                    )
                    consumer.commit(
                        offsets=[
                            TopicPartition(
                                message.topic(), message.partition(), message.offset() + 1
                            )
                        ],
                        asynchronous=False,
                    )
                storage.heartbeat("inference", "ok")
    except Exception as error:
        storage.heartbeat(
            "inference", "degraded", error=type(error).__name__, reason=str(error)[:160]
        )
        raise
    finally:
        consumer.close()


def initialize(storage, model):
    storage.initialize(model, install_reviewed_release=True)
    admin = AdminClient({"bootstrap.servers": storage.settings.kafka_bootstrap})
    existing = admin.list_topics(timeout=20).topics
    topics = [
        NewTopic(
            t,
            num_partitions=3,
            replication_factor=1,
            config={
                "retention.ms": "604800000",
                "retention.bytes": "268435456",
                "cleanup.policy": "delete",
            },
        )
        for t in (OBSERVATIONS, PREDICTIONS, DLQ)
        if t not in existing
    ]
    if topics:
        for result in admin.create_topics(topics).values():
            result.result(timeout=30)
    # Never reset/recreate existing topics. Persist their broker identities before consumers run.
    from confluent_kafka import TopicCollection

    descriptions = admin.describe_topics(TopicCollection([OBSERVATIONS, PREDICTIONS, DLQ]))
    with storage.connect() as c:
        c.execute(
            "CREATE TABLE IF NOT EXISTS kafka_topic_ids(topic text PRIMARY KEY,topic_id text NOT NULL)"
        )
        for topic, future in descriptions.items():
            identity = str(future.result(timeout=20).topic_id)
            old = c.execute(
                "SELECT topic_id FROM kafka_topic_ids WHERE topic=%s", (topic,)
            ).fetchone()
            if old and old["topic_id"] != identity:
                raise RuntimeError("TOPIC_RECREATED_EXPLICIT_RECOVERY_REQUIRED")
            c.execute(
                "INSERT INTO kafka_topic_ids VALUES(%s,%s) ON CONFLICT DO NOTHING",
                (topic, identity),
            )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("role", choices=["init", "stream", "steam", "inference", "health"])
    parser.add_argument("health_role", nargs="?", default="stream")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    settings = Settings.from_env()
    storage = Storage(settings.database_url, settings)
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *unused: STOP.set())
    if args.role == "health":
        with storage.connect() as c:
            wanted = (
                ["steam_collector", "league_collector", "ranked_collector"] if args.health_role == "steam_collector"
                else ["inference"] if args.health_role == "inference"
                else ["collector", "relay", "demo", "outcome", "on_demand"]
            )
            rows = c.execute(
                "SELECT role,updated_at FROM heartbeats WHERE role=ANY(%s)", (wanted,)
            ).fetchall()
            if len(rows) != len(wanted) or any(
                (utcnow() - r["updated_at"]).total_seconds() > 150 for r in rows
            ):
                raise SystemExit(1)
    elif args.role == "inference":
        inference(storage)
    else:
        model = ModelBundle.from_path(settings.model_path)
        if args.role == "init":
            initialize(storage, model)
        elif args.role == "steam":
            extra_collectors = [
                threading.Thread(target=fn, args=(storage, model), daemon=True)
                for fn in (league_collector, ranked_collector)
            ]
            for thread in extra_collectors:
                thread.start()
            try:
                steam_collector(storage, model)
            finally:
                STOP.set()
                for thread in extra_collectors:
                    thread.join(timeout=25)
        else:
            stream(storage, model)


if __name__ == "__main__":
    main()
