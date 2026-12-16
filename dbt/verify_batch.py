"""Destructive integration fixture: pulse_test and a batch_verify_* CH database ONLY.

Run inside the pipeline image against an isolated ClickHouse container. The script
copies dbt to /tmp, generates synthetic fixture cards, and prints aggregate counts;
no source API call and no production dataset or raw identity is used.
"""

import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

import httpx
import psycopg
from psycopg.conninfo import conninfo_to_dict

from dotapulse.batch import BatchStore
from dotapulse.config import Settings
from dotapulse.contracts import utcnow
from dotapulse.model import ModelBundle
from dotapulse.storage import Storage

url = os.environ["DOTAPULSE_TEST_DB"]
assert conninfo_to_dict(url)["dbname"] == "pulse_test", "isolated PostgreSQL test DB required"
ch_database = os.environ["DOTAPULSE_CLICKHOUSE_DATABASE"]
assert ch_database.startswith("batch_verify_"), "dedicated ClickHouse test DB required"
ch_url = os.environ["DOTAPULSE_CLICKHOUSE_URL"]
response = httpx.post(ch_url, params={"query": "CREATE DATABASE " + ch_database}, timeout=30)
response.raise_for_status()
with psycopg.connect(url, autocommit=True) as c:
    c.execute("DROP SCHEMA public CASCADE")
    c.execute("CREATE SCHEMA public")
store = Storage(url, Settings(database_url=url))
store.initialize(ModelBundle.from_path("/app/artifacts/bootstrap_model.json"))
with tempfile.TemporaryDirectory(prefix="batch_verify_") as temporary:
    project = Path(temporary) / "dbt"
    shutil.copytree(
        "/app/dbt", project, ignore=shutil.ignore_patterns("target", "logs", "__pycache__")
    )
    os.environ["DOTAPULSE_DBT_PROJECT_DIR"] = str(project)
    batch = BatchStore(
        url,
        ch_url,
        Path(temporary) / "artifacts",
        {"patches": [{"patch_id": "fixture", "start_time": 1}], "calendar_hash": "fixture"},
    )
    batch.initialize()
    stages = []

    def build(name):
        completed = subprocess.run(
            ["dbt", "build", "--project-dir", str(project), "--profiles-dir", str(project)],
            capture_output=True,
            text=True,
            check=False,
        )
        if completed.returncode:
            print(completed.stdout)
            print(completed.stderr)
            raise AssertionError("dbt failed at " + name)
        gate = batch.validate_dbt_results()
        assert gate["invocation_id"]
        stages.append(name)

    def receive(cards):
        batch.receive(json.dumps(cards))
        batch.normalize_pending()
        batch.project_all()

    def card(mid, days):
        return {
            "match_id": mid,
            "start_time": int(utcnow().timestamp()) - days * 86400,
            "duration": 2400,
            "game_mode": 22,
            "lobby_type": 7,
            "radiant_win": True,
            "radiant_team": [1, 2, 3, 4, 5],
            "dire_team": [6, 7, 8, 9, 10],
        }

    batch.project_all()
    build("empty")
    assert batch.export(require_projected=True)["status"] == "insufficient_data"
    assert batch.meta(require_projected=True)["aggregate"]["matches"] == 0
    first, second = card(1, 5), card(2, 4)
    receive([first, second])
    # Model lost ACK: repeat immutable revisions, then count after FINAL/canonical selection.
    with batch.connect() as c:
        c.execute("UPDATE batch_revisions SET projected_at=NULL")
    batch.project_all()
    build("duplicate_delivery")
    assert batch.export(require_projected=True)["rows"] == 2
    assert batch.meta(require_projected=True)["aggregate"]["matches"] == 2
    first = dict(first, radiant_win=False, start_time=first["start_time"] + 2 * 86400)
    receive([first, dict(second, lobby_type=0)])
    try:
        batch.export(require_projected=True)
        raise AssertionError("publication ignored changed canonical revisions")
    except RuntimeError as error:
        assert "changed since dbt" in str(error)
    build("correction_moved_day_retraction")
    result = batch.export(require_projected=True)
    assert result["rows"] == 1
    snapshot = batch.meta(require_projected=True)
    assert snapshot["aggregate"] == {"matches": 1, "radiant_wins": 0}
    query = "SELECT sum(h.games) AS games,sum(h.wins) AS wins,countIf(h.games=0) AS zero_groups FROM hero_daily h FORMAT JSONEachRow"
    aggregate = json.loads(batch.ch_execute(query))
    assert int(aggregate["games"]) == 10 and int(aggregate["wins"]) == 5
    assert int(aggregate["zero_groups"]) >= 20
    build("idempotent_rerun")
    assert json.loads(batch.ch_execute(query)) == aggregate
    assert batch.export(require_projected=True)["dataset_id"] == result["dataset_id"]
    # A failed DQ run blocks publication even if its canonical table exists.
    path = project / "target/run_results.json"
    original = path.read_text()
    failed = json.loads(original)
    failed["results"][-1]["status"] = "fail"
    path.write_text(json.dumps(failed))
    try:
        batch.export(require_projected=True)
        raise AssertionError("failed DQ report did not block publication")
    except RuntimeError as error:
        assert "incomplete or failed" in str(error)
    path.write_text(original)
    print(
        json.dumps(
            {
                "status": "passed",
                "stages": stages,
                "canonical_matches": result["rows"],
                "hero_daily": aggregate,
                "failed_dq_blocks_publication": True,
                "changed_revision_blocks_publication": True,
            },
            sort_keys=True,
        )
    )
