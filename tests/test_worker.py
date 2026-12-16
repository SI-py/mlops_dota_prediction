"""Worker leases and Steam collector behavior."""

from datetime import UTC, datetime
from unittest.mock import Mock

import pytest

from dotapulse import steam_live, worker
from dotapulse.config import Settings
from dotapulse.observability import ROLES
from dotapulse.valve_league import ValveLeaguePoll
from dotapulse.worker import SINGLETON_LOCKS


def test_worker_singleton_locks_are_distinct_for_all_monitored_roles():
    assert set(SINGLETON_LOCKS) == set(ROLES)
    assert len(set(SINGLETON_LOCKS.values())) == len(SINGLETON_LOCKS)


def test_steam_backoff_and_missing_key_do_not_publish_empty_receipts(monkeypatch):
    storage = Mock(settings=Settings())
    model = object()
    fetch = Mock(side_effect=[steam_live.SteamLiveError("STEAM_HTTP_429", retry_after=180), None, []])
    monkeypatch.setattr(steam_live, "fetch_steam_live", fetch)
    callbacks = []
    monkeypatch.setattr(worker, "supervise", lambda *args: callbacks.append(args[-1]))
    worker.steam_collector(storage, model)
    poll = callbacks[0]
    deadline = datetime.now(UTC)
    storage.steam_retry_at.side_effect = [None, deadline, None, None]
    with pytest.raises(steam_live.SteamLiveError, match="STEAM_HTTP_429"):
        poll()
    storage.block_steam.assert_called_once_with(180)
    poll()
    fetch.assert_called_once()
    storage.heartbeat.assert_called_with(
        "steam_collector", "degraded", reason="STEAM_BACKOFF", retry_at=deadline.isoformat()
    )
    poll()
    storage.heartbeat.assert_called_with("steam_collector", "disabled", reason="STEAM_KEY_MISSING")
    storage.save_receipt.assert_not_called()
    poll()
    storage.save_receipt.assert_called_once_with("[]", source_provider="steam")
    storage.process_receipts.assert_called_with(model)


def test_direct_ranked_poll_saves_verified_partial_frame_and_honors_pause(monkeypatch):
    from dotapulse import valve_league

    storage = Mock(settings=Settings())
    storage.ranked_retry_at.return_value = None
    storage.ranked_realtime_seeds.return_value = [{"match_id": "42"}]
    sample = ValveLeaguePoll([{"match_id": "42"}], False, 0, "VALVE_RANKED_HTTP_429", 75,
                             attempted_match_ids=["42"])
    fetch = Mock(return_value=sample)
    monkeypatch.setattr(valve_league, "fetch_ranked_realtime", fetch)
    monkeypatch.setattr(worker, "supervise", lambda *args: args[-1]())
    worker.ranked_collector(storage, None)
    storage.save_receipt.assert_called_once_with('[{"match_id":"42"}]', source_provider="valve_ranked", complete=False, ranked_ends=[])
    storage.block_ranked.assert_called_once_with(75)
    storage.record_ranked_detail_attempts.assert_called_once_with(["42"])
    storage.ranked_retry_at.return_value = datetime.now(UTC)
    worker.ranked_collector(storage, None)
    assert fetch.call_count == 1


def test_incomplete_league_lookup_preserves_previous_listing(monkeypatch):
    from dotapulse import valve_league

    storage = Mock(settings=Settings())
    storage.league_retry_at.return_value = storage.steam_retry_at.return_value = None
    fetch = Mock(return_value=ValveLeaguePoll([], False, 1, "VALVE_LEAGUE_INCOMPLETE_FRAME"))
    monkeypatch.setattr(valve_league, "fetch_valve_league", fetch)
    monkeypatch.setattr(worker, "supervise", lambda *args: args[-1]())
    worker.league_collector(storage, None)
    storage.save_receipt.assert_not_called()
    storage.heartbeat.assert_called_with("league_collector", "degraded", reason="VALVE_LEAGUE_INCOMPLETE_FRAME")
    fetch.return_value = ValveLeaguePoll([{"match_id": "42"}], False, 2, "VALVE_LEAGUE_TIMEOUT")
    worker.league_collector(storage, None)
    storage.save_receipt.assert_called_once_with('[{"match_id":"42"}]', source_provider="valve_league", complete=False)


def test_steam_transport_failure_does_not_pause_other_feed(monkeypatch):
    storage = Mock(settings=Settings())
    storage.steam_retry_at.return_value = None
    failing = Mock(side_effect=steam_live.SteamLiveError("STEAM_TLS_EOF"))
    monkeypatch.setattr(steam_live, "fetch_steam_live", failing)
    monkeypatch.setattr(worker, "supervise", lambda *args: args[-1]())
    with pytest.raises(steam_live.SteamLiveError):
        worker.steam_collector(storage, None)
    storage.block_steam.assert_not_called()
