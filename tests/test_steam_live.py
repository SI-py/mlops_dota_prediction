import json
import logging
import ssl
import traceback
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

import httpx
import pytest

from dotapulse import steam_live
from dotapulse.contracts import normalize_live


@pytest.fixture
def key_file(tmp_path):
    path = tmp_path / "steam_api_key"
    path.write_text("test-only-key\n", encoding="ascii")
    return path


def mock_steam(monkeypatch, handler):
    client = httpx.Client
    monkeypatch.setattr(
        steam_live.httpx,
        "Client",
        lambda **kwargs: client(
            transport=httpx.MockTransport(handler),
            **kwargs,
        ),
    )


def game(**updates):
    # Native types from odota/core's json/toplivegames_api.json.
    return {
        "match_id": "8591964706",
        "lobby_id": "29610055194542853",
        "game_time": 752,
        "last_update_time": 1764981500,
        "lobby_type": 7,
        "game_mode": 22,
        "radiant_score": 8,
        "dire_score": 8,
        "radiant_lead": -1062,
        "delay": 120,
        "players": [{"team": i // 5, "team_slot": i % 5 + 1, "hero_id": i + 1} for i in range(10)],
        **updates,
    }


def test_native_rows_use_key_header_and_only_newer_source_time_wins(monkeypatch, key_file, caplog):
    original = game()
    newest = game(lobby_id=29610055194542853, last_update_time=1764981501.0, radiant_score=9)
    tied = dict(newest, game_time=999, radiant_score=50)
    other_lobby = dict(newest, lobby_id="29610055194542854")
    missing = {"lobby_id": 25, "match_id": 0}
    calls = []

    def handle(request):
        assert request.url.scheme == "https"
        assert request.url.host == "api.steampowered.com"
        assert request.url.path == "/IDOTA2Match_570/GetTopLiveGame/v1/"
        assert list(request.url.params) == ["partner"]
        assert request.headers["x-webapi-key"] == "test-only-key"
        partner = request.url.params["partner"]
        calls.append(partner)
        rows = [original, missing] if partner == "1" else [newest, tied, other_lobby, missing]
        return httpx.Response(200, json={"num_games": 0, "game_list": rows})

    mock_steam(monkeypatch, handle)
    with caplog.at_level(logging.DEBUG):
        rows = steam_live.fetch_steam_live(key_file)
    assert calls == ["1", "2"]
    assert "test-only-key" not in caplog.text
    assert rows == [newest, missing, other_lobby, missing]
    obs = normalize_live(rows[0], datetime.fromtimestamp(1764981502, UTC))
    assert obs["eligibility_reason"] is None
    assert obs["source_lobby_id"] == "29610055194542853"
    assert obs["quality"]["source_age_at_receipt_s"] == 1


def test_equal_timestamp_keeps_partner_one_and_never_completes_row(monkeypatch, key_file):
    row = game()
    del row["radiant_score"]
    del row["game_mode"]

    def handle(request):
        peer = row if request.url.params["partner"] == "1" else game(game_time=1000)
        return httpx.Response(200, json={"game_list": [peer, {"lobby_id": 5}]})

    mock_steam(monkeypatch, handle)
    assert steam_live.fetch_steam_live(key_file) == [row, {"lobby_id": 5}, {"lobby_id": 5}]


def test_disabled_and_invalid_local_files_make_no_request(monkeypatch, key_file):
    monkeypatch.setenv("STEAM_API_KEY", "ignored")
    monkeypatch.setattr(steam_live.httpx, "Client", lambda **kw: pytest.fail("HTTP client opened"))
    assert steam_live.fetch_steam_live(None) is None
    assert steam_live.fetch_steam_live(key_file.parent / "missing") is None
    key_file.write_bytes(b" \r\n")
    assert steam_live.fetch_steam_live(key_file) is None
    key_file.write_bytes(b"test-only-key\r\nwrong")
    with pytest.raises(steam_live.SteamLiveError, match="^STEAM_INVALID_KEY_FILE$"):
        steam_live.fetch_steam_live(key_file)


def test_empty_feed_is_a_success(monkeypatch, key_file):
    mock_steam(monkeypatch, lambda req: httpx.Response(200, json={"game_list": []}))
    assert steam_live.fetch_steam_live(key_file) == []


@pytest.mark.parametrize(
    ("response", "error", "retry"),
    [
        (httpx.Response(302, headers={"Location": "https://example.com/"}), "STEAM_HTTP_302", None),
        (httpx.Response(403, text="test-only-key"), "STEAM_HTTP_403", None),
        (httpx.Response(429, headers={"Retry-After": "75"}), "STEAM_HTTP_429", 75),
        (httpx.Response(429), "STEAM_HTTP_429", 300),
        (httpx.Response(200, json={"result": {}}), "STEAM_INVALID_GAME_LIST", None),
        (httpx.Response(200, json={"game_list": [42]}), "STEAM_INVALID_GAME_LIST", None),
        (httpx.Response(200, text="test-only-key"), "STEAM_INVALID_JSON", None),
        (httpx.Response(200, text='{"game_list":[{"value":1e9999}]}'), "STEAM_INVALID_JSON", None),
    ],
)
def test_second_partner_failure_preserves_successful_rows_and_redacts_errors(
    monkeypatch,
    key_file,
    response,
    error,
    retry,
    caplog,
):
    calls = []

    def handle(request):
        calls.append(request.url.params["partner"])
        if request.url.params["partner"] == "1":
            return httpx.Response(200, json={"game_list": [game()]})
        return response

    mock_steam(monkeypatch, handle)
    with caplog.at_level(logging.DEBUG), pytest.raises(steam_live.SteamLiveError) as caught:
        steam_live.fetch_steam_live(key_file)
    assert caught.value.partial_rows == [game()]
    assert str(caught.value) == error
    assert caught.value.retry_after == retry
    assert calls == ["1", "2"]
    assert "test-only-key" not in caplog.text
    assert "test-only-key" not in "".join(traceback.format_exception(caught.value))


def test_retry_after_supports_http_date(monkeypatch, key_file):
    deadline = datetime.now(UTC) + timedelta(seconds=90)
    mock_steam(
        monkeypatch,
        lambda req: httpx.Response(
            503,
            headers={"retry-after": format_datetime(deadline, usegmt=True)},
        ),
    )
    with pytest.raises(steam_live.SteamLiveError) as caught:
        steam_live.fetch_steam_live(key_file)
    assert 85 <= caught.value.retry_after <= 90


def test_timeout_redacts_original_exception(monkeypatch, key_file):
    def handle(request):
        raise httpx.ReadTimeout(request.headers["x-webapi-key"], request=request)

    mock_steam(monkeypatch, handle)
    with pytest.raises(steam_live.SteamLiveError, match="^STEAM_TIMEOUT$") as caught:
        steam_live.fetch_steam_live(key_file)
    assert "test-only-key" not in "".join(traceback.format_exception(caught.value))


def test_transient_eof_retries_only_the_failed_partner(monkeypatch, key_file):
    calls = []
    sleeps = []
    monkeypatch.setattr(steam_live.time, "sleep", sleeps.append)

    def handle(request):
        partner = request.url.params["partner"]
        calls.append(partner)
        if calls == ["1", "2"]:
            raise httpx.ConnectError("connection dropped") from ssl.SSLEOFError("EOF")
        return httpx.Response(200, json={"game_list": [game(match_id=partner)]})

    mock_steam(monkeypatch, handle)
    assert [r["match_id"] for r in steam_live.fetch_steam_live(key_file)] == ["1", "2"]
    assert calls == ["1", "2", "2"]
    assert sleeps == [0.25]


def test_two_failing_partners_share_only_one_retry(monkeypatch, key_file):
    calls = []
    monkeypatch.setattr(steam_live.time, "sleep", lambda _: None)

    def handle(request):
        calls.append(request.url.params["partner"])
        if calls == ["1", "1"]:
            return httpx.Response(200, json={"game_list": [game()]})
        raise httpx.ReadError("connection dropped") from ssl.SSLEOFError("EOF")

    mock_steam(monkeypatch, handle)
    with pytest.raises(steam_live.SteamLiveError, match="^STEAM_TLS_EOF$"):
        steam_live.fetch_steam_live(key_file)
    assert calls == ["1", "1", "2"]


@pytest.mark.parametrize(
    ("cause", "reason"),
    [
        (ssl.SSLCertVerificationError("invalid cert"), "STEAM_TLS_CERTIFICATE_ERROR"),
        (ssl.SSLError("test-only-key"), "STEAM_TLS_ERROR"),
    ],
)
def test_permanent_tls_failure_fails_immediately_and_is_redacted(
    monkeypatch, key_file, cause, reason
):
    calls = []

    def handle(request):
        calls.append(request.url.params["partner"])
        raise httpx.ConnectError("test-only-key") from cause

    mock_steam(monkeypatch, handle)
    with pytest.raises(steam_live.SteamLiveError, match=f"^{reason}$") as caught:
        steam_live.fetch_steam_live(key_file)
    assert calls == ["1"]
    assert "test-only-key" not in "".join(traceback.format_exception(caught.value))


def test_response_size_bound(monkeypatch, key_file):
    monkeypatch.setattr(steam_live, "_MAX_BODY", 10)
    mock_steam(monkeypatch, lambda req: httpx.Response(200, text=json.dumps({"game_list": []})))
    with pytest.raises(steam_live.SteamLiveError, match="^STEAM_RESPONSE_TOO_LARGE$"):
        steam_live.fetch_steam_live(key_file)

def test_first_region_unavailable_still_fetches_second_region(monkeypatch, key_file):
    calls = []
    monkeypatch.setattr(steam_live.time, "sleep", lambda _: None)

    def handle(request):
        partner = request.url.params["partner"]
        calls.append(partner)
        if partner == "1":
            raise httpx.ReadTimeout("connection interrupted")
        return httpx.Response(200, json={"game_list": [game(match_id="572")]})

    mock_steam(monkeypatch, handle)
    with pytest.raises(steam_live.SteamLiveError, match="STEAM_TIMEOUT") as error:
        steam_live.fetch_steam_live(key_file)
    assert calls == ["1", "1", "2"]
    assert error.value.partial_rows == [game(match_id="572")]
