"""Ranked detail continuation and partial poll semantics on isolated PostgreSQL."""

import json
from datetime import timedelta

import pytest
from test_live_analysis_runs import activate, events, state_model
from test_storage import count, db, frame  # noqa: F401

from dotapulse.contracts import utcnow
from dotapulse.on_demand import candidates

pytestmark = pytest.mark.integration


def pub(n):
    return {**frame(f"public-{n}"), "server_steam_id": str(900000 + n), "league_id": 0}


def poll(store, model, provider, rows, *, complete=True):
    store.save_receipt(json.dumps(rows), source_provider=provider, complete=complete)
    store.process_receipts(model)


def test_seeds_survive_top_departure_and_migration_checks_original_time(db):  # noqa: F811
    store, model = db
    good, expired, ambiguous = pub(1), pub(2), pub(3)
    expired["last_update_time"] -= 2500
    poll(store, model, "steam", [good, expired, ambiguous, {**pub(4), "league_id": 1},
                                {**pub(5), "lobby_type": 1}, {**pub(6), "players": pub(6)["players"] * 2},
                                {**pub(7), "server_steam_id": "0"}])
    poll(store, model, "steam", [])
    poll(store, model, "opendota", [{**ambiguous, "server_steam_id": "777"}])
    with store.connect() as c:
        c.execute("DELETE FROM ranked_realtime_seeds")
        c.execute("DELETE FROM schema_versions WHERE version=4")
    store.initialize(model)
    seed, = store.ranked_realtime_seeds()
    assert seed["match_id"] == str(good["match_id"])
    assert seed["lobby_id"] == str(good["lobby_id"])
    assert seed["server_steam_id"] == good["server_steam_id"]
    assert seed["game_time"] == good["game_time"]
    assert seed["last_update_time"] == good["last_update_time"]
    assert len(seed["players"]) == 10 and seed["league_id"] == 0
    with store.connect() as c:
        c.execute("INSERT INTO known_completed_matches VALUES(%s,now())", (seed["match_id"],))
    assert store.ranked_realtime_seeds() == []


def test_partial_ranked_poll_preserves_other_match_without_renewing_its_freshness(db):  # noqa: F811
    store, model = db
    activate(store, state_model())
    rows = [pub(8), pub(9)]
    poll(store, model, "steam", rows)
    poll(store, model, "valve_ranked", rows)
    poll(store, model, "steam", [])
    assert len(store.ranked_realtime_seeds()) == 2
    for i, event in enumerate(events(store)):
        store.process_record("ranked", 0, i, event)
    assert len(store.catalog(scope="live_state")) == 2
    first, other = (str(row["match_id"]) for row in rows)
    original, = store.catalog(match_id=other)
    advanced = {**rows[0], "last_update_time": rows[0]["last_update_time"] + 5, "game_time": 30,
                "radiant_score": 4}
    poll(store, model, "valve_ranked", [advanced], complete=False)
    assert store.catalog_coverage()["by_provider"]["valve_ranked"]["complete"] is False
    updated, = store.catalog(match_id=other)
    assert updated["live_freshness_at"] == original["live_freshness_at"]
    assert updated["forecast_availability"]["status"] == "current"
    assert updated["analysis_session_id"] == original["analysis_session_id"]
    assert count(store, "analysis_sessions") == 2
    last = events(store)[-1]
    assert last["observation"]["source_provider"] == "valve_ranked"
    store.process_record("ranked", 0, 2, last)
    assert store.catalog(match_id=first)[0]["current_decision"]["source_adapter"] == "valve_ranked_realtime_v1"
    assert any(item["provenance"]["source_provider"] == "valve_ranked" for item in candidates(store)["items"])
    with store.connect() as c:
        c.execute("UPDATE catalog SET valve_ranked_source_at=now()-interval '181 seconds' WHERE identity=%s",
                  (original["identity"],))
        c.execute("UPDATE ranked_realtime_seeds SET source_updated_at=now()-interval '41 minutes'")
    expired, = store.catalog(match_id=other)
    assert expired["forecast_availability"]["status"] == "stale"
    assert [s["match_id"] for s in store.ranked_realtime_seeds()] == [first]
    # A direct lookup only has authority over the identities it actually verified.
    poll(store, model, "valve_ranked", [])
    assert store.catalog(match_id=first)[0]["present"]
    seed, = store.ranked_realtime_seeds()
    store.save_receipt("[]", source_provider="valve_ranked", complete=False, ranked_ends=[
        {**seed, "game_state": 6, "last_update_time": int(utcnow().timestamp())}
    ])
    store.process_receipts(model)
    assert store.catalog(match_id=first)[0]["forecast_availability"]["status"] == "source_missing"
    assert not store.ranked_realtime_seeds()


def test_ranked_backoff_independent_of_top_and_league(db):  # noqa: F811
    store, _ = db
    store.block_ranked(120)
    deadline = store.ranked_retry_at()
    assert deadline > utcnow() + timedelta(seconds=115)
    assert store.steam_retry_at() is None and store.league_retry_at() is None
    store.block_ranked(5)
    assert store.ranked_retry_at() == deadline


def test_seed_limit_prioritizes_active_matches_and_drops_verified_late_clock(db):  # noqa: F811
    store, model = db
    activate(store, state_model())
    rows = [pub(i) for i in range(10, 17)]
    poll(store, model, "steam", rows)
    seeds = store.ranked_realtime_seeds()
    assert len(seeds) == 6
    with store.connect() as c:
        assert {s["match_id"] for s in seeds[:5]} == store.live_tracking_ids(c)
        receipt_id = c.execute("SELECT id FROM raw_receipts WHERE source_provider='steam'").fetchone()["id"]
    assert {s["seed_receipt_id"] for s in seeds} == {receipt_id}
    target = next(r for r in rows if str(r["match_id"]) == seeds[0]["match_id"])
    past = {**target, "game_time": 2401, "last_update_time": target["last_update_time"] + 3}
    poll(store, model, "steam", [past])
    assert str(target["match_id"]) not in {s["match_id"] for s in store.ranked_realtime_seeds()}


def test_seed_pruning_preserves_fresh_direct_and_terminal_is_identity_scoped(db):  # noqa: F811
    store, model = db
    rows = [pub(i) for i in range(31, 33)]
    poll(store, model, "steam", rows)
    seeds = store.ranked_realtime_seeds()
    poll(store, model, "valve_ranked", [rows[0]])
    poll(store, model, "steam", [])
    first = str(rows[0]["match_id"])
    seed = next(s for s in seeds if s["match_id"] == first)
    with store.connect() as c:
        c.execute("UPDATE ranked_realtime_seeds SET source_updated_at=now()-interval '41 minutes'")
    store.prune_ranked_seeds()
    assert count(store, "ranked_realtime_seeds") == 1
    # A terminal frame from a different server cannot retire this seed or claim an outcome.
    ended = {**seed, "game_state": 7, "last_update_time": int(utcnow().timestamp())}
    store.save_receipt("[]", source_provider="valve_ranked", ranked_ends=[{**ended, "server_steam_id": "999"}])
    store.process_receipts(model)
    assert store.catalog(match_id=first)[0]["present"]
    store.save_receipt("[]", source_provider="valve_ranked", ranked_ends=[ended])
    store.process_receipts(model)
    assert not store.catalog(match_id=first)[0]["present"]
    assert not store.ranked_realtime_seeds()
    assert count(store, "known_completed_matches") == count(store, "match_outcomes") == 0
    store.prune_ranked_seeds()
    assert count(store, "ranked_realtime_seeds") == 0

def test_native_pregame_and_incomplete_listings_are_only_lookup_seeds(db):  # noqa: F811
    store, model = db
    first, second = pub(61), pub(62)
    for row in (first, second):
        row["last_update_time"] -= 80
    expired = {**pub(63), "players": [], "game_time": -14,
               "last_update_time": int(utcnow().timestamp()) - 6123}
    poll(store, model, "opendota", [expired, {**first, "players": [], "game_time": -14},
                                   {**second, "players": second["players"][:3], "game_time": 10}])
    seeds = {s["match_id"]: s for s in store.ranked_realtime_seeds()}
    assert len(seeds) == 2 and count(store, "analysis_sessions") == 0
    assert seeds[str(first["match_id"])]["game_time"] == -14
    assert len(seeds[str(second["match_id"])]["players"]) == 3
    with store.connect() as c:
        c.execute("DELETE FROM ranked_realtime_seeds")
        c.execute("DELETE FROM schema_versions WHERE version=5")
    store.initialize(model)
    assert {s["match_id"]: s for s in store.ranked_realtime_seeds()} == seeds

    live = {**first, "game_time": 12, "last_update_time": int(utcnow().timestamp()) - 2,
            "seed_receipt_id": seeds[str(first["match_id"])]["seed_receipt_id"]}
    for invalid in ({**live, "server_steam_id": "123"},
                    {**live, "seed_receipt_id": "11223344-2233-4455-6677-8899aabbccdd"}):
        poll(store, model, "valve_ranked", [invalid])
    assert count(store, "analysis_sessions") == 0
    poll(store, model, "valve_ranked", [live, live])
    assert count(store, "source_observations") == count(store, "analysis_sessions") == 1
    confirmed = next(s for s in store.ranked_realtime_seeds() if s["match_id"] == str(first["match_id"]))
    assert len(confirmed["players"]) == 10
    # A different full draft cannot replace what the first detailed response proved.
    swapped = [dict(p) for p in live["players"]]
    swapped[0]["hero_id"], swapped[1]["hero_id"] = swapped[1]["hero_id"], swapped[0]["hero_id"]
    poll(store, model, "valve_ranked", [{**live, "players": swapped, "game_time": 13,
                                        "last_update_time": live["last_update_time"] + 1}])
    assert count(store, "source_observations") == 1

    poll(store, model, "steam", [{**second, "players": [], "game_time": 12,
                                 "last_update_time": second["last_update_time"] + 5}])
    after = next(s for s in store.ranked_realtime_seeds() if s["match_id"] == str(second["match_id"]))
    assert after["players"] == seeds[str(second["match_id"])]["players"]
    conflict = [dict(after["players"][0], hero_id=999)]
    poll(store, model, "steam", [{**second, "players": conflict, "game_time": 15}])
    assert str(second["match_id"]) not in {s["match_id"] for s in store.ranked_realtime_seeds()}


def test_aliases_outside_ranked_request_budget_are_excluded(db):  # noqa: F811
    store, model = db
    rows = [pub(i) for i in range(70, 79)]
    rows[-1]["server_steam_id"] = rows[0]["server_steam_id"]
    poll(store, model, "steam", [{**r, "players": []} for r in rows])
    assert len(store.ranked_realtime_seeds()) == 6
    assert rows[0]["server_steam_id"] not in {s["server_steam_id"] for s in store.ranked_realtime_seeds()}

def test_pending_seeds_rotate_across_polls_while_active_and_fresh_direct_keep_slots(db):  # noqa: F811
    store, model = db
    tracked, direct = pub(80), pub(81)
    pending = [{**pub(n), "game_time": -14, "players": []} for n in range(82, 91)]
    poll(store, model, "steam", [tracked, direct, *pending])
    poll(store, model, "valve_ranked", [direct])
    with store.connect() as c:
        c.execute("DELETE FROM live_tracking WHERE source_match_id=%s", (str(direct["match_id"]),))
    expected = {str(r["match_id"]) for r in pending}
    attempted = set()
    for _ in range(3):
        seeds = store.ranked_realtime_seeds()
        assert len(seeds) == 6
        ids = [r["match_id"] for r in seeds[:5]]
        assert ids[:2] == [str(tracked["match_id"]), str(direct["match_id"])]
        assert not attempted.intersection(ids[2:])
        attempted.update(ids[2:])
        store.record_ranked_detail_attempts(ids)
        with store.connect() as c:
            n = c.execute("SELECT count(*) AS n FROM ranked_realtime_seeds WHERE last_detail_attempt_at IS NOT NULL").fetchone()["n"]
            assert n == 2 + len(attempted)
    assert attempted == expected
