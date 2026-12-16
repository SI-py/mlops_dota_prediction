"""PostgreSQL regressions; parent runs only against the isolated test database."""

import json
from datetime import timedelta

import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from test_storage import db as db  # noqa: PLC0414 - isolated pytest fixture re-export
from test_storage import frame

from dotapulse.api import create_app
from dotapulse.contracts import normalize_live, utcnow

pytestmark = pytest.mark.integration


def test_all_pick_filter_precedes_limit_and_full_receipt_coverage(db):
    storage, _ = db
    now = utcnow()
    with storage.connect() as c:
        for index in range(207):
            raw = frame()
            raw.update(
                match_id=1000 + index,
                lobby_id=2000 + index,
                game_mode=19 if index < 205 else 22,
                lobby_type=12 if index < 205 else 7,
                last_update_time=int(
                    (now - timedelta(seconds=10 if index < 205 else 100)).timestamp()
                ),
            )
            obs = normalize_live(raw, now)
            c.execute(
                "INSERT INTO catalog(identity,snapshot,source_updated_at,semantic_hash,game_time_s,received_at,last_seen_at) VALUES(%s,%s,%s,%s,%s,%s,%s)",
                (
                    f"LIVE_POLL:{2000 + index}:{1000 + index}",
                    Jsonb(obs),
                    obs["source_updated_at"],
                    obs["semantic_hash"],
                    obs["game_time_s"],
                    now,
                    now,
                ),
            )
    assert len(storage.catalog()) == 200
    assert all(r["data"]["game_mode"] == 19 for r in storage.catalog())
    assert len(storage.catalog(cohort="all_pick")) == 2
    fresh = frame()
    stale = {**fresh, "last_update_time": int((now - timedelta(seconds=500)).timestamp())}
    ordinary = {**fresh, "game_mode": 1, "lobby_type": 0}
    receipt = storage.save_receipt(json.dumps([fresh, stale, ordinary]), received_at=now)
    with storage.connect() as c:
        c.execute("UPDATE raw_receipts SET status='NORMALIZED' WHERE id=%s", (receipt,))
    rejected = storage.save_receipt("invalid", received_at=now + timedelta(seconds=1))
    with storage.connect() as c:
        c.execute("UPDATE raw_receipts SET status='REJECTED' WHERE id=%s", (rejected,))
    with TestClient(create_app(storage)) as client:
        response = client.get("/v1/live/catalog?cohort=all_pick&limit=1")
        assert response.status_code == 200
        value = response.json()
        assert len(value["items"]) == 1 and value["next_cursor"] == 1
        assert value["items"][0]["data"]["game_mode"] == 22
        coverage = value["coverage"]
        assert coverage["total_rows"] == coverage["all_pick_rows"] == 3
        assert coverage["ranked_rows"] == 2
        assert coverage["fresh_rows"] == 2
        assert coverage["fresh_ranked_eligible_rows"] == 1
        assert coverage["received_at"] == now.isoformat()
