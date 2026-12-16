"""Valve League receipts and shared capacity against isolated PostgreSQL."""

import json
from dataclasses import replace
from datetime import timedelta

import pytest
from test_live_analysis_runs import activate, events
from test_live_transfer_routing import transfer_model
from test_storage import count, db, frame  # noqa: F401

from dotapulse.contracts import archived_source_metadata, normalize_live, utcnow
from dotapulse.on_demand import candidates

pytestmark = pytest.mark.integration


def league_frame(name):
    return {**frame(name), "league_id": 17678, "lobby_type": 1}


def poll(store, model, provider, rows):
    store.save_receipt(json.dumps(rows), source_provider=provider)
    store.process_receipts(model)


def test_league_cross_source_provenance_and_freshness(db):  # noqa: F811
    store, model = db
    activate(store, transfer_model())
    row = league_frame("league")
    poll(store, model, "valve_league", [row])
    event, = events(store)
    assert archived_source_metadata(event["observation"]) == {
        "source_provider": "valve_league", "source_adapter": "valve_league_realtime_v1",
    }
    assert store.process_record("league-test", 0, 0, event) == "AVAILABLE"
    card, = store.catalog(cohort="all_pick", scope="live_state")
    assert card["league_id"] == 17678
    assert card["current_decision"]["out_of_training_cohort"] is True
    assert card["current_decision"]["source_provider"] == "valve_league"
    match_id = str(row["match_id"])
    assert store.league_priority_match_ids() == [match_id]
    assert store.catalog_coverage()["by_provider"]["valve_league"]["fresh_active_model_eligible_rows"] == 1
    candidate, = candidates(store)["items"]
    assert candidate["provenance"]["source_provider"] == "valve_league"
    assert candidate["league_id"] == 17678
    poll(store, model, "steam", [row])
    poll(store, model, "opendota", [row])
    assert count(store, "analysis_sessions") == count(store, "source_observations") == 1
    assert set(store.catalog()[0]["present_providers"]) == {"steam", "opendota", "valve_league"}
    poll(store, model, "steam", [])
    poll(store, model, "opendota", [{**row, "last_update_time": row["last_update_time"] - 200}])
    assert store.catalog()[0]["forecast_availability"]["status"] == "current"
    poll(store, model, "valve_league", [])
    assert store.catalog()[0]["forecast_availability"]["status"] == "stale"
    assert store.league_priority_match_ids() == []


@pytest.mark.parametrize("cap,league_count", [(1, 0), (3, 2), (5, 2)])
def test_reserves_primary_capacity_and_reclassifies_on_handoff(db, cap, league_count):  # noqa: F811
    store, model = db
    store.settings = replace(store.settings, max_live_matches=cap)
    activate(store, transfer_model())
    rows = [league_frame("league-" + str(i)) for i in range(5)]
    poll(store, model, "valve_league", rows)
    first = set(store.league_priority_match_ids())
    assert len(first) == league_count
    assert {r["source_match_id"] for r in candidates(store)["items"]} == first
    assert sum(r["eligibility_reason"] == "CAPACITY_LIMITED" for r in store.catalog()) == 5 - league_count
    # Fresh primary confirmation makes a match shared. A stale primary listing never does.
    unseen = next(r for r in rows if str(r["match_id"]) not in first)
    expired = {**unseen, "last_update_time": unseen["last_update_time"] - 200}
    poll(store, model, "opendota", [expired])
    with store.connect() as c:
        assert not store.has_live_tracking_room(c, str(unseen["match_id"]))
    poll(store, model, "opendota", [unseen])
    assert store.catalog(match_id=str(unseen["match_id"]))[0]["forecast_availability"]["can_forecast"]
    poll(store, model, "opendota", [])
    with store.connect() as c:
        assert len(store.live_tracking_ids(c)) == league_count
    ranked = frame("ranked-" + str(cap))
    poll(store, model, "steam", [ranked])
    with store.connect() as c:
        assert str(ranked["match_id"]) in store.live_tracking_ids(c)
        assert len(store.live_tracking_ids(c)) <= cap


def test_upgrades_old_provider_constraint_and_preserves_times(db):  # noqa: F811
    store, model = db
    row = frame("old-provider")
    poll(store, model, "steam", [row])
    stamp = store.catalog()[0]["live_freshness_at"]
    with store.connect() as c:
        c.execute("DELETE FROM schema_versions WHERE version IN (3,4)")
        c.execute("ALTER TABLE raw_receipts DROP CONSTRAINT raw_receipts_source_provider_check")
        c.execute("""ALTER TABLE raw_receipts ADD CONSTRAINT raw_receipts_source_provider_check
                     CHECK(source_provider IN ('steam','opendota'))""")
        c.execute("ALTER TABLE catalog DROP COLUMN live_freshness_at")
        c.execute("""ALTER TABLE catalog ADD COLUMN live_freshness_at timestamptz GENERATED ALWAYS AS
                     (least(source_updated_at,greatest(steam_source_at,opendota_source_at))) STORED""")
    store.initialize(model)
    store.initialize(model)
    assert store.catalog()[0]["live_freshness_at"] == stamp
    poll(store, model, "valve_league", [league_frame("added-provider")])
    assert store.catalog_coverage()["by_provider"]["valve_league"]["total_rows"] == 1


def test_league_id_metadata_keeps_cross_source_hash_and_requires_proof():
    fresh = utcnow() - timedelta(seconds=1)
    row = league_frame("native")
    direct = normalize_live(row, fresh, source_provider="valve_league")
    top = normalize_live(row, fresh, source_provider="steam")
    assert direct["semantic_hash"] == top["semantic_hash"]
    assert direct["source_observation_id"] != top["source_observation_id"]
    assert direct["league_id"] == top["league_id"] == row["league_id"]
    with pytest.raises(ValueError, match="league_id"):
        normalize_live({**row, "league_id": None}, fresh, source_provider="valve_league")


def test_league_backoff_persists_independently_of_steam(db):  # noqa: F811
    store, _ = db
    assert store.steam_retry_at() is None and store.league_retry_at() is None
    store.block_league(120)
    deadline = store.league_retry_at()
    assert deadline > utcnow() + timedelta(seconds=115)
    assert store.steam_retry_at() is None
    store.block_league(5)
    store.block_steam(180)
    assert store.steam_retry_at() > deadline
    assert store.league_retry_at() == deadline
