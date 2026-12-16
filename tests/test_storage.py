"""Real PostgreSQL integration; isolated pulse_test only, never the demo database."""

import copy
import json
import os

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from dotapulse.config import Settings
from dotapulse.contracts import utcnow
from dotapulse.model import ModelBundle
from dotapulse.storage import Storage
from dotapulse.synthetic import demo_frame

pytestmark = pytest.mark.integration


def empty_database():
    url = os.getenv("DOTAPULSE_TEST_DB")
    if not url:
        pytest.skip("set DOTAPULSE_TEST_DB to an isolated pulse_test database")
    parts = conninfo_to_dict(url)
    assert parts.get("dbname") == "pulse_test", "refuse destructive fixture outside pulse_test"
    with psycopg.connect(make_conninfo(url, dbname="pulse"), autocommit=True) as c:
        if not c.execute("SELECT 1 FROM pg_database WHERE datname='pulse_test'").fetchone():
            c.execute("CREATE DATABASE pulse_test")
    with psycopg.connect(url, autocommit=True) as c:
        c.execute("DROP SCHEMA public CASCADE")
        c.execute("CREATE SCHEMA public")
    store = Storage(url, Settings(database_url=url))
    bundle = ModelBundle.from_path("artifacts/bootstrap_model.json")
    return store, bundle


@pytest.fixture
def db():
    store, bundle = empty_database()
    store.initialize(bundle)
    return store, bundle


def ingest(db, rows):
    store, model = db
    store.save_receipt(json.dumps(rows))
    store.process_receipts(model)
    with store.connect() as c:
        return c.execute(
            "SELECT payload FROM source_observations ORDER BY analysis_session_id,session_seq"
        ).fetchall()


def frame(name="one", step=0):
    raw = demo_frame(name, step)
    raw["last_update_time"] = int(utcnow().timestamp()) - 10 + step
    return raw


def count(store, table):
    with store.connect() as c:
        return c.execute("SELECT count(*) FROM " + table).fetchone()["count"]


def test_pg_commit_then_duplicate_offset_and_delivery_once(db):
    store, _ = db
    events = ingest(db, [frame()])
    event = events[0]["payload"]
    store.process_record("test-topic", 0, 0, event)
    assert store.checkpoint("test-topic", 0) == 1
    assert store.process_record("test-topic", 0, 0, event) == "DUPLICATE_OFFSET"
    assert store.process_record("test-topic", 0, 1, event) == "DUPLICATE_EVENT"
    assert count(store, "decisions") == count(store, "consumer_inbox") == 1
    assert count(store, "outbox") == 2
    assert (
        store.decisions(event["analysis_session_id"])["items"][0]["observed_state"]["radiant_score"]
        == 0
    )


def test_failure_inside_transaction_rolls_back_effect_and_checkpoint(db, monkeypatch):
    store, _ = db
    event = ingest(db, [frame()])[0]["payload"]
    original = store._enqueue
    monkeypatch.setattr(
        store, "_enqueue", lambda *args: (_ for _ in ()).throw(RuntimeError("fault before commit"))
    )
    with pytest.raises(RuntimeError):
        store.process_record("test", 0, 0, event)
    assert count(store, "decisions") == count(store, "consumer_inbox") == 0
    assert store.checkpoint("test", 0) == 0
    monkeypatch.setattr(store, "_enqueue", original)
    store.process_record("test", 0, 0, event)
    assert count(store, "decisions") == 1


def test_duplicate_poll_and_timestamp_only_heartbeat_no_new_decision(db):
    store, _ = db
    raw = frame()
    event = ingest(db, [raw])[0]["payload"]
    store.process_record("semantic-heartbeat", 0, 0, event)
    ingest(db, [raw])
    raw["last_update_time"] += 1
    ingest(db, [raw])
    assert count(store, "analysis_sessions") == 1
    assert count(store, "source_observations") == 1
    session = store.session(event["analysis_session_id"])
    decision = session["current_decision"]
    assert decision["source_semantic_hash"] == session["semantic_hash"]
    assert decision["source_updated_at"] != session["source_updated_at"]
    assert count(store, "decisions") == 1


def test_default_admission_five_shared_matches(db):
    store, _ = db
    rows = [frame(str(i)) for i in range(25)]
    ingest(db, rows)
    ids = {r["analysis_session_id"] for r in store.sessions()}
    assert len(ids) == 5
    ingest(db, list(reversed(rows)))
    assert {r["analysis_session_id"] for r in store.sessions()} == ids
    assert sum(r["eligibility_reason"] == "CAPACITY_LIMITED" for r in store.catalog()) == 20


def test_future_timestamp_does_not_poison_trusted_order(db):
    store, _ = db
    raw = frame()
    future = copy.deepcopy(raw)
    future["last_update_time"] += 3600
    ingest(db, [future])
    assert count(store, "analysis_sessions") == 0
    ingest(db, [raw])
    assert count(store, "analysis_sessions") == 1
    ingest(db, [future])
    raw["last_update_time"] += 1
    raw["game_time"] += 60
    ingest(db, [raw])
    assert count(store, "source_observations") == 2


def test_source_conflict_sticky_until_newer_revision(db):
    store, _ = db
    raw = frame()
    ingest(db, [raw])
    conflict = copy.deepcopy(raw)
    conflict["radiant_score"] = 9
    ingest(db, [conflict])
    ingest(db, [{**raw, "last_update_time": raw["last_update_time"] + 3600}])
    ingest(db, [raw])
    assert store.catalog()[0]["eligibility_reason"] == "SOURCE_CONFLICT"
    raw["last_update_time"] += 1
    raw["game_time"] += 60
    ingest(db, [raw])
    assert store.catalog()[0]["eligibility_reason"] is None


def test_malformed_receipt_is_durable_and_missing_is_not_outcome(db):
    store, model = db
    ingest(db, [frame()])
    store.save_receipt("{bad json")
    store.process_receipts(model)
    assert count(store, "quarantine") == 1
    ingest(db, [])
    assert store.catalog()[0]["eligibility_reason"] == "MISSING"
    assert store.sessions()[0]["outcome_status"] == "PENDING"
    with store.connect() as c:
        c.execute(
            "UPDATE catalog SET source_updated_at=now()-interval '10 minutes',present=true,eligibility_reason=NULL"
        )
    assert store.catalog()[0]["eligibility_reason"] == "SOURCE_STALE"


def test_provider_polls_share_presence_slots_and_advance_one_forecast_series(db):
    from test_live_analysis_runs import activate, state_model

    store, model = db
    activate(store, state_model())
    shared = frame("shared")
    shared.update(game_time=600, radiant_score=5, dire_score=5)
    od_only = frame("od-only")
    steam_only = frame("steam-only")

    def poll(provider, rows):
        store.save_receipt(json.dumps(rows), source_provider=provider)
        store.process_receipts(model)

    def listed():
        return {r["source_match_id"]: set(r["present_providers"]) for r in store.catalog() if r["present"]}

    a, b, d = (str(row["match_id"]) for row in (shared, od_only, steam_only))
    poll("opendota", [shared, od_only])
    poll("steam", [shared, steam_only])
    both = {"opendota", "steam"}
    assert listed() == {a: both, b: {"opendota"}, d: {"steam"}}
    poll("steam", [{"message": "malformed upstream response"}])
    assert listed() == {a: both, b: {"opendota"}, d: {"steam"}}
    assert count(store, "source_observations") == count(store, "analysis_sessions") == 3
    assert store.system_status()["live_tracking"]["active_matches"] == 3
    advanced = {**shared, "game_time": 610, "radiant_score": 8,
                "last_update_time": shared["last_update_time"] + 1}
    poll("steam", [advanced, steam_only])
    # A lagging OpenDota tick cannot rewind Steam's trusted score.
    poll("opendota", [{**shared, "last_update_time": advanced["last_update_time"] + 1}, od_only])
    card = next(r for r in store.catalog() if r["source_match_id"] == a)
    assert card["source_provider"] == "steam" and card["game_time_s"] == 610
    assert card["eligibility_reason"] is None
    with store.connect() as c:
        events = c.execute(
            "SELECT payload FROM source_observations WHERE analysis_session_id=%s ORDER BY session_seq",
            (card["analysis_session_id"],),
        ).fetchall()
    assert [r["payload"]["observation"]["source_provider"] for r in events] == ["opendota", "steam"]
    for offset, event in enumerate(events):
        store.process_record("provider-test", 0, offset, event["payload"])
    decisions = store.decisions(card["analysis_session_id"])["items"]
    assert {r["source_provider"] for r in decisions} == both
    assert len({r["probability_radiant"] for r in decisions}) == 2
    poll("opendota", [])
    assert listed() == {a: {"steam"}, d: {"steam"}}
    assert store.system_status()["live_tracking"]["active_matches"] == 2
    coverage = store.catalog_coverage()
    assert coverage["source"] == "opendota" and coverage["total_rows"] == 0
    assert coverage["by_provider"]["steam"]["total_rows"] == 2
    poll("steam", [])
    assert listed() == {}
    assert store.system_status()["live_tracking"]["active_matches"] == 0


def test_known_outcome_closes_queued_forecast_and_new_binding(db):
    store, _ = db
    raw = frame()
    event = ingest(db, [raw])[0]["payload"]
    assert store.finalize_outcome(
        raw["match_id"], {"match_id": raw["match_id"], "radiant_win": True, "duration": 2000}
    )
    store.process_record("test", 0, 0, event)
    decision = store.decisions(event["analysis_session_id"])["items"][0]
    assert decision["probability_radiant"] is None and decision["reason"] == "SKIPPED_AFTER_TRUTH"
    raw["lobby_id"] = "999123"
    ingest(db, [raw])
    assert count(store, "analysis_sessions") == 1


def test_conflicting_input_quarantines_only_its_session(db):
    store, _ = db
    events = ingest(db, [frame("a"), frame("b")])
    event = events[0]["payload"]
    other = events[1]["payload"]
    corrupt = copy.deepcopy(event)
    corrupt["observation"]["game_time_s"] = 999
    assert store.process_record("test", 0, 0, corrupt) == "REJECTED"
    store.process_record("test", 0, 1, event)
    store.process_record("test", 0, 2, other)
    assert store.checkpoint("test", 0) == 3
    assert count(store, "consumer_inbox") == 2


def test_transport_gap_does_not_advance_checkpoint(db):
    store, _ = db
    event = ingest(db, [frame()])[0]["payload"]
    with pytest.raises(RuntimeError, match="OFFSET_GAP"):
        store.process_record("test", 0, 2, event)
    assert store.checkpoint("test", 0) == 0
    assert count(store, "decisions") == 0


def test_restart_replays_committed_unnormalized_receipt(db):
    store, model = db
    store.save_receipt(json.dumps([frame()]))
    restarted = Storage(store.database_url, store.settings)
    restarted.process_receipts(model)
    assert count(store, "source_observations") == 1
    restarted.process_receipts(model)
    assert count(store, "source_observations") == 1


def test_inference_role_cannot_read_labels_or_raw(db):
    store, _ = db
    url = make_conninfo(store.database_url, user="pulse_scorer", password="scorer_local")
    with psycopg.connect(url) as c:
        assert c.execute("SELECT count(*) FROM models").fetchone()[0] == 1
    for table in ("match_outcomes", "raw_receipts"):
        with psycopg.connect(url) as c, pytest.raises(psycopg.errors.InsufficientPrivilege):
            c.execute("SELECT * FROM " + table)


def test_demo_retry_same_id_and_shared_budget(db):
    store, _ = db
    assert store.create_demo("retry-key")["id"] == store.create_demo("retry-key")["id"]
    store.settings = Settings(database_url=store.database_url, minute_budget=1)
    assert store.reserve_request()
    assert not store.reserve_request()


def test_weighted_source_budget_is_atomic_and_validated(db):
    store, _ = db
    store.settings = Settings(database_url=store.database_url, minute_budget=15, daily_budget=20)
    assert store.reserve_request(cost=10)
    assert not store.reserve_request(cost=10)
    assert count(store, "api_budget") == 10
    assert store.reserve_request(cost=5)
    assert not store.reserve_request()
    assert count(store, "api_budget") == 15
    for bad in (0, -1, 21, True, 1.5):
        with pytest.raises(ValueError):
            store.reserve_request(cost=bad)
    assert count(store, "api_budget") == 15


def test_future_and_incomplete_roster_cannot_poison_identity(db):
    store, _ = db
    healthy = frame()
    bad = copy.deepcopy(healthy)
    bad["players"] = bad["players"][:4]
    bad["last_update_time"] += 3600
    ingest(db, [bad])
    ingest(db, [healthy])
    assert count(store, "analysis_sessions") == 1
    assert store.catalog()[0]["eligibility_reason"] is None


@pytest.mark.parametrize(
    "raw", [b"{bad", b'{"schema_version":1,"input_event_id":"unknown","x":NaN}', b'{"x":Infinity}']
)
def test_invalid_kafka_bytes_have_durable_provenance_and_do_not_block(db, raw):
    from dotapulse.worker import decode_record

    store, _ = db
    store.process_record("test", 0, 0, decode_record(raw, "test", 0, 0))
    assert store.checkpoint("test", 0) == 1
    with store.connect() as c:
        payload = c.execute("SELECT payload FROM quarantine").fetchone()["payload"]
        assert payload["event"]["invalid_bytes_hex"] == raw.hex()
        assert payload["transport"] == {"topic": "test", "partition": 0, "offset": 0}


def test_overflow_json_float_is_quarantined(db):
    from dotapulse.worker import decode_record

    store, _ = db
    raw = b'{"schema_version":1,"input_event_id":"unknown","x":1e9999}'
    store.process_record("test", 0, 0, decode_record(raw, "test", 0, 0))
    assert store.checkpoint("test", 0) == 1
    with store.connect() as c:
        assert (
            c.execute("SELECT payload FROM quarantine").fetchone()["payload"]["event"][
                "invalid_bytes_hex"
            ]
            == raw.hex()
        )


def test_match_lookup_reaches_real_snapshot_beyond_default_catalog(db):
    store, _ = db
    raw = frame("lookup")
    mid = str(raw["match_id"])
    ingest(db, [raw])
    with store.connect() as c:
        # Fill the recent page with distinct, newer rows and put a demo-only ID
        # behind that page too. Exact search must never return that demo row.
        c.execute(
            """INSERT INTO catalog(identity,snapshot,source_updated_at,semantic_hash,
                    game_time_s,received_at,last_seen_at,present)
               SELECT 'LIVE_POLL:99:'||i, jsonb_set(snapshot,'{source_match_id}',to_jsonb(i::text)),
                    now(),semantic_hash,game_time_s,received_at,last_seen_at,true
               FROM catalog CROSS JOIN generate_series(10000,10200) i
               WHERE snapshot->>'source_match_id'=%s""",
            (mid,),
        )
        c.execute(
            """INSERT INTO catalog(identity,snapshot,source_updated_at,semantic_hash,
                    game_time_s,received_at,last_seen_at,present)
               SELECT 'SYNTHETIC_DEMO:999', jsonb_set(snapshot,'{source_match_id}','"999"'),
                    now(),semantic_hash,game_time_s,received_at,last_seen_at,true
               FROM catalog WHERE snapshot->>'source_match_id'=%s""",
            (mid,),
        )
        c.execute("INSERT INTO known_completed_matches VALUES('998', now())")
    assert mid not in {row["source_match_id"] for row in store.catalog()}
    found = store.match_lookup(mid)
    assert found["catalog_item"]["source_match_id"] == mid
    assert found["session_id"] and found["job_id"] is None
    assert store.match_lookup("999") is None
    assert store.match_lookup("998") == {
        "match_id": "998",
        "session_id": None,
        "job_id": None,
        "known_completed": True,
        "catalog_item": None,
    }
