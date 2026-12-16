"""Provider handoff and source time regressions on the isolated pulse_test database."""

import json
from dataclasses import replace

import httpx
import pytest
from test_live_analysis_runs import activate, state_model
from test_storage import count, db, frame  # noqa: F401

from dotapulse import steam_live, worker
from dotapulse.contracts import utcnow
from dotapulse.on_demand import candidates
from dotapulse.storage import Storage

pytestmark = pytest.mark.integration


def test_steam_restart_during_429_preserves_receipts_and_opendota(db, monkeypatch, tmp_path, caplog):  # noqa: F811
    store, model = db
    key = tmp_path / "steam-key"
    settings = replace(store.settings, steam_key_file=str(key))
    polls = []
    monkeypatch.setattr(worker, "supervise", lambda *args: polls.append(args[-1]))

    def restart():
        fresh_store = Storage(store.database_url, settings)
        worker.steam_collector(fresh_store, model)
        return polls.pop()

    raw = frame("dual-feed")
    # A worker committed this receipt just before it stopped.
    store.save_receipt(json.dumps([raw]), source_provider="steam")
    calls = []
    rate_limited = True

    def handle(request):
        if request.url.path.endswith("/live"):
            assert "x-webapi-key" not in request.headers
            return httpx.Response(200, json=[raw])
        partner = request.url.params["partner"]
        calls.append(partner)
        if partner == "2" and rate_limited:
            return httpx.Response(429, headers={"Retry-After": "180"}, text="secret-sentinel")
        return httpx.Response(200, json={"game_list": [raw]})

    client = httpx.Client
    monkeypatch.setattr(httpx, "Client", lambda **kw: client(transport=httpx.MockTransport(handle), **kw))
    poll = restart()
    poll()  # starts without a key
    assert not calls
    assert store.catalog()[0]["present_providers"] == ["steam"]
    key.write_text("secret-sentinel", encoding="ascii")
    with pytest.raises(steam_live.SteamLiveError, match="^STEAM_HTTP_429$"):
        poll()
    assert calls == ["1", "2"]
    assert count(store, "raw_receipts") == 2
    with store.connect() as c:
        assert c.execute("SELECT count(*) AS n FROM raw_receipts WHERE NOT complete").fetchone()["n"] == 1
        assert c.execute(
            "SELECT steam_blocked_until BETWEEN now()+interval '175 seconds' "
            "AND now()+interval '181 seconds' AS honored FROM source_limits WHERE id=1"
        ).fetchone()["honored"]
    poll = restart()
    poll()
    assert calls == ["1", "2"]
    assert count(store, "raw_receipts") == 2

    store.save_receipt(worker.fetch(store, "/live"))
    store.process_receipts(model)
    assert set(store.catalog()[0]["present_providers"]) == {"steam", "opendota"}
    # Advance only the test deadline, then retry with two successful partners.
    with store.connect() as c:
        c.execute("UPDATE source_limits SET steam_blocked_until=now() WHERE id=1")
    rate_limited = False
    poll()
    assert calls == ["1", "2", "1", "2"]
    assert count(store, "raw_receipts") == 4
    assert count(store, "analysis_sessions") == count(store, "source_observations") == 1
    assert count(store, "outbox") == 1
    assert "secret-sentinel" not in caplog.text


@pytest.fixture
def feed(db):  # noqa: F811
    store, model = db
    activate(store, state_model())

    def poll(provider, *rows):
        store.save_receipt(json.dumps(rows), source_provider=provider)
        store.process_receipts(model)
        with store.connect() as c:
            unscored = c.execute(
                """SELECT o.payload FROM source_observations o LEFT JOIN decisions d
                USING (analysis_session_id,session_seq) WHERE d.session_seq IS NULL ORDER BY o.session_seq"""
            ).fetchall()
        for event in unscored:
            payload = event["payload"]
            store.process_record("provider-recovery", 0, payload["session_seq"] - 1, payload)
        card, = store.catalog()
        session = store.session(card["analysis_session_id"])
        assert card["forecast_availability"] == session["forecast_availability"]
        return card

    return store, poll


def assert_state(card, raw, expected_status):
    assert card["game_time_s"] == raw["game_time"]
    assert card["data"]["radiant_score"] == raw["radiant_score"]
    assert card["data"]["dire_score"] == raw["dire_score"]
    assert card["forecast_availability"]["status"] == expected_status
    assert bool(card["current_decision"]) == (expected_status == "current")


@pytest.mark.parametrize("bad_provider", ["steam", "opendota"])
def test_future_tick_then_valid_repeat_and_next_tick(feed, bad_provider):
    store, poll = feed
    valid = {**frame("recovery"), "game_time": 600, "radiant_score": 8, "dire_score": 4}
    first = poll("steam", valid)
    assert_state(first, valid, "current")
    assert_state(poll("opendota", valid), valid, "current")
    future = {**valid, "last_update_time": int(utcnow().timestamp()) + 600,
              "game_time": 899, "radiant_score": 91}
    rejected = poll(bad_provider, future)
    assert_state(rejected, valid, "not_supported" if bad_provider == "steam" else "current")
    assert rejected["source_updated_at"] == first["source_updated_at"]
    repeated = poll("opendota", valid)
    assert_state(repeated, valid, "current")
    assert repeated["current_decision"]["prediction_revision_id"] == first["current_decision"]["prediction_revision_id"]
    following = {**valid, "last_update_time": valid["last_update_time"] + 1,
                 "game_time": 610, "radiant_score": 10}
    assert_state(poll("steam", following), following, "current")
    assert store.system_status()["live_tracking"]["active_matches"] == 1
    decisions = store.decisions(first["analysis_session_id"])["items"]
    assert [r["game_time_s"] for r in decisions] == [600, 610]
    assert decisions[0]["probability_radiant"] != decisions[1]["probability_radiant"]


def test_lagging_provider_and_returning_leader_cannot_rewind_scores(feed):
    store, poll = feed
    valid = {**frame("handoff"), "game_time": 600, "radiant_score": 8, "dire_score": 4}
    first = poll("steam", valid)
    lagging = {**valid, "game_time": 595, "last_update_time": valid["last_update_time"] - 5}
    assert_state(poll("opendota", lagging), valid, "current")
    card = poll("steam")
    assert card["present_providers"] == ["opendota"]
    assert_state(card, valid, "current")
    next_stamp = valid["last_update_time"] + 1
    lower_score = {**valid, "last_update_time": next_stamp, "game_time": 601, "dire_score": 3}
    assert_state(poll("opendota", lower_score), valid, "current")
    caught_up = {**valid, "last_update_time": next_stamp, "game_time": 610, "radiant_score": 9}
    assert_state(poll("opendota", caught_up), caught_up, "current")
    assert_state(poll("steam", valid), caught_up, "current")
    recovered = {**caught_up, "last_update_time": next_stamp + 1, "game_time": 615, "dire_score": 5}
    assert_state(poll("steam", recovered), recovered, "current")
    assert store.system_status()["live_tracking"]["active_matches"] == 1
    assert [r["source_provider"] for r in store.decisions(first["analysis_session_id"])["items"]] == [
        "steam", "opendota", "steam",
    ]


def test_future_only_sighting_cannot_revive_an_absent_current_forecast(feed):
    store, poll = feed
    valid = frame("future-after-disappearance")
    assert_state(poll("steam", valid), valid, "current")
    assert_state(poll("steam"), valid, "source_missing")
    future = {**valid, "last_update_time": int(utcnow().timestamp()) + 600}
    assert_state(poll("opendota", future), valid, "source_missing")
    assert store.system_status()["live_tracking"]["active_matches"] == 0
    assert candidates(store)["items"] == []


def test_stale_mirror_cannot_keep_a_forecast_current_after_fresh_provider_leaves(feed):
    store, poll = feed
    valid = frame("stale-mirror")
    assert_state(poll("steam", valid), valid, "current")
    expired = {**valid, "last_update_time": valid["last_update_time"] - store.settings.stale_seconds}
    assert_state(poll("opendota", expired), valid, "current")
    card = poll("steam")
    assert card["present_providers"] == ["opendota"]
    assert_state(card, valid, "stale")
    assert store.system_status()["live_tracking"]["active_matches"] == 0
    assert candidates(store)["items"] == []
    assert_state(poll("opendota", valid), valid, "current")
    assert store.system_status()["live_tracking"]["active_matches"] == 1
