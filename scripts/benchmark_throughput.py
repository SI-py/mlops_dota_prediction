"""Run from the checkout with Python 3 and Docker Compose.

    docker compose build init    # once, if dotapulse-app:stage2 is absent
    python3 scripts/benchmark_throughput.py

Pass --output PATH to save a new report. By default the result is printed.
The host creates a new internal Compose network and private volumes. Only the
producer and database observer below are benchmark code. The consumer is the
same inference-worker entry point, configuration and DB role as in Compose.
"""

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

MATCHES = 16
FRAMES = 32
POLL_SECONDS = 0.025


def run_in_container():
    from confluent_kafka import Producer

    from dotapulse.config import Settings
    from dotapulse.contracts import normalize_live, utcnow
    from dotapulse.model import ModelBundle
    from dotapulse.storage import OBSERVATIONS, Storage
    from dotapulse.synthetic import STARTER_PATCH, demo_frame

    settings = Settings.from_env()
    storage = Storage(settings.database_url, settings)
    model = ModelBundle.from_path(settings.model_path)
    with storage.connect() as db:
        warmup = db.execute(
            "SELECT event_key, payload FROM outbox WHERE topic=%s", (OBSERVATIONS,)
        ).fetchall()
        if len(warmup) != 1:
            raise RuntimeError("Expected the starter frame in a fresh benchmark database")
        sessions = set()
        for frame in range(FRAMES):
            for i in range(MATCHES):
                obs = normalize_live(demo_frame(f"benchmark-{i}", frame), utcnow())
                obs["quality"].update(
                    patch_resolution="synthetic_fixture", fixture_patch_id=STARTER_PATCH
                )
                sessions.add(storage._admit(db, obs, "SYNTHETIC_DEMO", model))
        rows = db.execute(
            """SELECT event_key, payload FROM outbox
            WHERE topic=%s AND event_key=ANY(%s) ORDER BY id""",
            (OBSERVATIONS, list(sessions)),
        ).fetchall()
    if None in sessions or len(sessions) != MATCHES or len(rows) != MATCHES * FRAMES:
        raise RuntimeError("Incomplete benchmark inputs")

    producer = Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "message.timeout.ms": 15000,
        }
    )

    def publish(records):
        errors = []

        def delivered(error, message):
            if error:
                errors.append(str(error))

        for key, payload in records:
            producer.produce(OBSERVATIONS, key=key, value=payload, on_delivery=delivered)
        if producer.flush(20) or errors:
            raise RuntimeError(f"Kafka delivery failure: {errors}")

    def encode(records):
        return [
            (r["event_key"], json.dumps(r["payload"], allow_nan=False).encode()) for r in records
        ]

    def wait_for_commits(db, keys, expected):
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            row = db.execute(
                """SELECT count(DISTINCT prediction_revision_id) FILTER
                (WHERE decision->>'prediction_status'='AVAILABLE') AS available, count(*) AS total
                FROM decisions WHERE analysis_session_id=ANY(%s)""",
                (keys,),
            ).fetchone()
            if row["total"] == expected:
                if row["available"] != expected:
                    raise RuntimeError(f"Incomplete AVAILABLE decisions: {row}")
                return row["available"]
            time.sleep(POLL_SECONDS)
        raise RuntimeError(f"Decision timeout: {row}")

    records = encode(rows)
    with storage.connect(autocommit=True) as db:
        publish(encode(warmup))
        wait_for_commits(db, [warmup[0]["event_key"]], 1)
        wait_for_commits(db, list(sessions), 0)
        measured_at = utcnow().isoformat()
        start = time.perf_counter()
        publish(records)
        available = wait_for_commits(db, list(sessions), len(records))
        elapsed = time.perf_counter() - start
        releases = db.execute(
            """SELECT DISTINCT decision->>'model_release_id' AS release_id,
            decision->>'model_kind' AS kind FROM decisions WHERE analysis_session_id=ANY(%s)""",
            (list(sessions),),
        ).fetchall()
        pg_version = db.execute("SHOW server_version").fetchone()["server_version"].split()[0]
        if len(releases) != 1 or releases[0]["kind"] != "live_score_logistic_v1":
            raise RuntimeError(f"Unexpected measured model: {releases}")
    metadata = producer.list_topics(OBSERVATIONS, timeout=10)
    return {
        "measured_at_utc": measured_at,
        "path": "Kafka -> inference-worker -> PostgreSQL decisions",
        "load": {
            "mode": "SYNTHETIC_DEMO",
            "delivery": "single unpaced round-robin burst keyed by session",
            "concurrent_matches": MATCHES,
            "events_per_match": FRAMES,
            "input_events": len(records),
            "warmup_events_excluded": 1,
        },
        "measurement": {
            "start": "before first producer.produce",
            "end": "all measured decisions visible to a separate READ COMMITTED connection",
            "distinct_key": "prediction_revision_id",
            "required_status": "AVAILABLE",
            "poll_interval_s": POLL_SECONDS,
            "excluded": "fixture admission and serialization; source polling, outbox relay, HTTP serving and UI",
        },
        "stack": {
            "postgresql": pg_version,
            "brokers": len(metadata.brokers),
            "topic_partitions": len(metadata.topics[OBSERVATIONS].partitions),
            "inference_workers": 1,
            "model": releases[0],
            "network": "internal Docker Compose network, no host ports",
        },
        "result": {
            "unique_committed_available": available,
            "elapsed_s": round(elapsed, 6),
            "decisions_per_s": round(available / elapsed, 3),
        },
        "scope": "One synthetic burst on a shared Docker host. Saturation and sustained production capacity were not tested.",
        "reproduce": "python3 scripts/benchmark_throughput.py",
    }


def run_isolated():
    root = Path(__file__).resolve().parents[1]
    project = "dpbench" + uuid.uuid4().hex[:12]
    image = "dotapulse-app:stage2"
    subprocess.run(["docker", "image", "inspect", image], stdout=subprocess.DEVNULL, check=True)
    engine_format = "{{.ServerVersion}} {{.Architecture}} {{.NCPU}} {{.MemTotal}}"
    version, architecture, cpus, memory = subprocess.check_output(
        ["docker", "info", "--format", engine_format], text=True
    ).split()
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("DOTAPULSE_", "COMPOSE_"))
    }
    env.update(COMPOSE_PROJECT_NAME=project, DOTAPULSE_LIVE_ENABLED="false")
    # Bind this checkout's code and models over the prebuilt dependency image.
    runtime = {
        "image": image,
        "volumes": [f"{root}/src:/app/src:ro", f"{root}/artifacts:/app/artifacts:ro"],
    }
    with tempfile.TemporaryDirectory() as tmp:
        override = Path(tmp) / "bench.json"
        override.write_text(
            json.dumps(
                {
                    "services": {name: runtime for name in ("init", "inference-worker")},
                    "networks": {"default": {"internal": True}},
                }
            )
        )
        compose = [
            "docker",
            "compose",
            "--env-file",
            os.devnull,
            "-p",
            project,
            "-f",
            str(root / "docker-compose.yml"),
            "-f",
            str(override),
        ]
        config = json.loads(
            subprocess.check_output([*compose, "config", "--format", "json"], env=env, text=True)
        )
        kafka_image = config["services"]["kafka"]["image"]
        try:
            subprocess.run(
                [*compose, "up", "-d", "--no-build", "inference-worker"],
                env=env,
                check=True,
                stdout=sys.stderr,
            )
            result = json.loads(
                subprocess.check_output(
                    [
                        *compose,
                        "run",
                        "--rm",
                        "--no-deps",
                        "-T",
                        "-v",
                        f"{Path(__file__).resolve()}:/tmp/benchmark.py:ro",
                        "init",
                        "python",
                        "/tmp/benchmark.py",
                        "--measure",
                    ],
                    env=env,
                    text=True,
                )
            )
        finally:
            subprocess.run([*compose, "down", "--volumes"], env=env, check=True, stdout=sys.stderr)
    result["stack"]["kafka"] = kafka_image.split("@")[0].rsplit(":", 1)[1]
    result["stack"]["docker_engine"] = {
        "ServerVersion": version,
        "Architecture": architecture,
        "NCPU": int(cpus),
        "MemTotal": int(memory),
    }
    return result


if __name__ == "__main__":
    if sys.argv[1:] == ["--measure"] and Path(__file__).resolve() == Path("/tmp/benchmark.py"):
        print(json.dumps(run_in_container()))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--output", type=Path, help="write report to this path")
        options = parser.parse_args()
        report = json.dumps(run_isolated(), indent=2) + "\n"
        if options.output:
            options.output.write_text(report)
        else:
            sys.stdout.write(report)
