"""Network outcomes are mocked; PostgreSQL owns the actual cache and session lock."""

from concurrent.futures import ThreadPoolExecutor
from threading import Event

import httpx
import pytest
from test_storage import db  # noqa: F401

from dotapulse.match_import import MatchImportError, import_match


def test_pending_import_coalesces_then_resolves_via_read_only_lookup(db, monkeypatch):  # noqa: F811
    store, _ = db
    entered, finish = Event(), Event()
    requests = []

    def fetch_once(storage, path, **kwargs):
        requests.append(path)
        entered.set()
        assert finish.wait(4)
        return b'{"match_id":"123","start_time":1,"game_mode":19,"duration":600}'

    monkeypatch.setattr("dotapulse.match_import.fetch", fetch_once)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(import_match, store, "123")
        try:
            assert entered.wait(4)
            with pytest.raises(MatchImportError) as duplicate:
                import_match(store, "123")
            assert duplicate.value.status == 409
        finally:
            finish.set()
        view, created = future.result()
    assert created and view["prediction"]["status"] == "UNAVAILABLE"
    assert store.match_lookup("123")["imported_match"] == view
    assert import_match(store, "123") == (view, False)
    assert requests == ["/matches/123"]


def test_not_published_expires_and_malformed_detail_is_never_cached(db, monkeypatch):  # noqa: F811
    store, _ = db
    calls = []

    def source(storage, path, **kwargs):
        calls.append(path)
        response = httpx.Response(404, request=httpx.Request("GET", "https://example.test/"))
        if len(calls) == 1:
            response.raise_for_status()
        return b'{"match_id":"wrong"}'

    monkeypatch.setattr("dotapulse.match_import.fetch", source)
    for _ in range(2):
        with pytest.raises(MatchImportError) as missing:
            import_match(store, "123")
        assert missing.value.status == 404
    assert store.match_lookup("123") is None
    assert len(calls) == 1
    with store.connect() as conn:
        conn.execute("UPDATE opendota_match_imports SET fetched_at=now()-interval '3 minutes'")
    with pytest.raises(MatchImportError) as invalid:
        import_match(store, "123")
    assert invalid.value.status == 502 and len(calls) == 2
    assert store.match_lookup("123") is None


def test_incomplete_roster_can_be_refetched_without_losing_saved_card(db, monkeypatch):  # noqa: F811
    store, _ = db
    raw = b'{"match_id":"456","start_time":1,"game_mode":22,"lobby_type":7,"duration":600}'
    calls = []

    def source(storage, path, **kwargs):
        calls.append(path)
        if len(calls) == 2:
            raise httpx.ReadTimeout("upstream timeout")
        return raw

    monkeypatch.setattr("dotapulse.match_import.fetch", source)
    view, created = import_match(store, "456")
    assert created and view["prediction"]["reason"] == "invalid_roster"
    assert import_match(store, "456") == (view, False)
    assert not store.match_lookup("456")["import_refresh_due"]
    with store.connect() as conn:
        conn.execute("UPDATE opendota_match_imports SET fetched_at=now()-interval '16 minutes'")
    with pytest.raises(MatchImportError) as error:
        import_match(store, "456")
    assert error.value.status == 502
    existing = store.match_lookup("456")
    assert existing["imported_match"] == view and existing["import_refresh_due"]
    fresh, created = import_match(store, "456")
    assert fresh["match_id"] == "456" and created
    assert not store.match_lookup("456")["import_refresh_due"]


def test_legacy_cached_match_uses_only_confirmed_local_outcome(db, monkeypatch):  # noqa: F811
    store, _ = db
    match_id = "456"
    monkeypatch.setattr(
        "dotapulse.match_import.fetch",
        lambda *a, **k: (
            b'{"match_id":"456","start_time":1,"game_mode":19,"radiant_score":99,"dire_score":1}'
        ),
    )
    import_match(store, match_id)
    with store.connect() as conn:
        conn.execute(
            "UPDATE opendota_match_imports SET view=view-'radiant_win' WHERE match_id=%s",
            (match_id,),
        )
    assert store.match_lookup(match_id)["imported_match"].get("radiant_win") is None
    with store.connect() as conn:
        conn.execute(
            "INSERT INTO match_outcomes(source_match_id,radiant_win,source_hash) VALUES(%s,false,'fixture')",
            (match_id,),
        )
    assert store.match_lookup(match_id)["imported_match"]["radiant_win"] is False
    assert import_match(store, match_id)[0]["radiant_win"] is False


def test_complete_legacy_match_can_request_winner_after_cooldown(db, monkeypatch):  # noqa: F811
    store, _ = db
    match_id = "456"
    calls = []

    def source(*args, **kwargs):
        calls.append("fetch")
        return b'{"match_id":"456","start_time":1,"game_mode":19,"lobby_type":7,"duration":600}'

    monkeypatch.setattr("dotapulse.match_import.fetch", source)
    import_match(store, match_id)
    with store.connect() as conn:
        conn.execute("UPDATE opendota_match_imports SET view=view-'radiant_win'")
    assert not store.match_lookup(match_id)["import_refresh_due"]
    with store.connect() as conn:
        conn.execute("UPDATE opendota_match_imports SET fetched_at=now()-interval '16 minutes'")
    assert store.match_lookup(match_id)["import_refresh_due"]
    assert calls == ["fetch"]
    view, created = import_match(store, match_id)
    assert created and view["radiant_win"] is None
    with store.connect() as conn:
        conn.execute("UPDATE opendota_match_imports SET fetched_at=now()-interval '16 minutes'")
    assert not store.match_lookup(match_id)["import_refresh_due"]
    assert import_match(store, match_id) == (view, False)
    assert calls == ["fetch", "fetch"]
