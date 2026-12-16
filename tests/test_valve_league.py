import copy
import json
import ssl
from types import SimpleNamespace

import httpx
import pytest

from dotapulse import valve_league as league
from dotapulse.contracts import normalize_live, parse_time
from dotapulse.steam_live import SteamLiveError

NOW = 1797356520
MATCH = "9146064131"
SERVER = "90299708935501838"
LOBBY = "30150849671696188"


def frame(match=MATCH, server=SERVER):
    teams = []
    for side, heroes in enumerate(([87, 32, 60, 119, 34], [97, 18, 62, 38, 74]), start=2):
        teams.append(
            {
                "team_number": side,
                "score": side - 2,
                "players": [
                    {"team": side, "team_slot": i, "heroid": hero, "name": "excluded"}
                    for i, hero in enumerate(heroes)
                ],
            }
        )
    return {
        "match": {
            "match_id": match,
            "server_steam_id": server,
            "league_id": 19982,
            "timestamp": 280,
            "game_time": 58,
            "start_timestamp": 1797356180,
            "game_mode": 22,
            "lobby_type": 1,
            "game_state": 5,
        },
        "teams": teams,
        "delta_frame": True,
    }


@pytest.fixture
def feed(monkeypatch, tmp_path):
    key = tmp_path / "key"
    key.write_text("test-only-key")
    monkeypatch.setattr(league, "time", SimpleNamespace(time=lambda: NOW, sleep=lambda _: None))
    client = httpx.Client

    class Feed:
        def __init__(self):
            self.steam = []
            self.valve = []
            self.details = {}
            self.calls = []
            self.failures = {}
            self.steam_response = None

        def add(self, match=MATCH, server=SERVER, lobby=LOBBY):
            self.steam.append(
                {
                    "match_id": int(match),
                    "lobby_id": int(lobby),
                    "league_id": 19982,
                    "stream_delay_s": 60,
                }
            )
            self.valve.append({"match_id": match, "league_id": 19982, "server_steam_id": server})
            self.details[server] = frame(match, server)

        def reply(self, request):
            if request.url.host == "api.steampowered.com":
                assert request.url.path == "/IDOTA2Match_570/GetLiveLeagueGames/v1/"
                assert request.headers["x-webapi-key"] == "test-only-key"
                assert not request.url.params
                self.calls.append("steam")
                data = self.steam_response or {"result": {"games": self.steam}}
            else:
                assert "x-webapi-key" not in request.headers
                assert request.url.host == "www.dota2.com"
                if request.url.path == "/webapi/IDOTA2League/GetLiveGames/v001":
                    self.calls.append("valve")
                    data = {"games": self.valve}
                else:
                    assert request.url.path == "/webapi/IDOTA2DPC/GetRealtimeMatchStats/v001"
                    server = request.url.params["server_steam_id"]
                    self.calls.append(server)
                    data = self.details[server]
            errors = self.failures.get(self.calls[-1])
            if errors:
                raise errors.pop(0)
            if isinstance(data, httpx.Response):
                return data
            return httpx.Response(200, content=json.dumps(data).encode("utf-8"))

        def poll(self, tracked=(), **kwargs):
            return league.fetch_valve_league(key, tracked, **kwargs)

    fixture = Feed()
    monkeypatch.setattr(
        league.httpx,
        "Client",
        lambda **kw: client(transport=httpx.MockTransport(fixture.reply), **kw),
    )
    return fixture


def test_observed_valve_shapes_and_native_lobby_join(feed):
    feed.add()
    poll = feed.poll()
    assert poll.complete and poll.error is None
    assert feed.calls == ["steam", "valve", SERVER]
    (row,) = poll.rows
    assert row["lobby_id"] == LOBBY and row["server_steam_id"] == SERVER
    assert row["league_id"] == 19982 and row["match_id"] == MATCH
    assert (row["game_state"], row["game_mode"], row["lobby_type"]) == (5, 22, 1)
    assert (row["radiant_score"], row["dire_score"]) == (0, 1)
    assert row["last_update_time"] == row["start_timestamp"] + row["timestamp"] == NOW - 60
    assert "excluded" not in json.dumps(row)
    observation = normalize_live(row, parse_time(NOW))
    assert observation["quality"]["source_age_at_receipt_s"] == 60
    assert [p["team_slot"] for p in observation["data"]["players"]] == list(range(1, 6)) * 2
    assert observation["data"]["radiant_lead_raw"] is None


@pytest.mark.parametrize(
    "damage",
    [
        lambda d: d["match"].update(match_id="111"),
        lambda d: d["match"].update(server_steam_id="111"),
        lambda d: d["match"].update(lobby_id="111"),
        lambda d: d["match"].update(league_id=1),
        lambda d: d["match"].update(start_timestamp=NOW + 100),
        lambda d: d["match"].update(start_timestamp=NOW - 500),
        lambda d: d["match"].update(game_time=True),
        lambda d: d["match"].update(game_mode=0),
        lambda d: d["match"].update(game_time=-1),
        lambda d: d["match"].pop("timestamp"),
        lambda d: d["teams"][0].pop("score"),
        lambda d: d["teams"][0].update(score=-1),
        lambda d: d["teams"].pop(),
        lambda d: d["teams"][0]["players"].pop(),
        lambda d: d["teams"][0]["players"][4].update(team_slot=3),
        lambda d: d["teams"][1]["players"][0].update(team=2),
        lambda d: d["teams"][1]["players"][0].update(heroid=87),
    ],
)
def test_partial_or_mismatched_tracked_game_is_inconclusive(feed, damage):
    feed.add()
    damage(feed.details[SERVER])
    poll = feed.poll([MATCH])
    assert not poll.complete and not poll.rows
    assert poll.error == "VALVE_LEAGUE_INCOMPLETE_FRAME"


def test_null_or_throttled_detail_does_not_close_tracked_game(feed):
    feed.add()
    feed.details[SERVER] = None
    assert not feed.poll([MATCH]).complete
    feed.details[SERVER] = httpx.Response(429, headers={"Retry-After": "123"}, text="private")
    feed.add("123", "124", "125")
    poll = feed.poll([MATCH])
    assert not poll.complete and not poll.rows
    assert poll.retry_after == 123 and poll.error == "VALVE_LEAGUE_HTTP_429"
    assert "124" not in feed.calls


@pytest.mark.parametrize(
    "change",
    [
        lambda f: f.valve.clear(),
        lambda f: f.steam.clear(),
        lambda f: f.steam[0].update(lobby_id=False),
        lambda f: f.steam[0].update(lobby_id=str(2**64)),
        lambda f: f.valve[0].update(server_steam_id="https://elsewhere"),
        lambda f: f.valve[0].update(league_id=0),
        lambda f: f.steam[0].update(league_id=1),
        lambda f: f.steam[0].update(server_steam_id="123"),
        lambda f: f.steam.append(copy.copy(f.steam[0])),
    ],
)
def test_inconclusive_listing_does_not_report_disappearance(feed, change):
    feed.add()
    change(feed)
    poll = feed.poll([MATCH])
    assert not poll.complete and not poll.rows
    assert feed.calls == ["steam", "valve"]


@pytest.mark.parametrize(
    "field,value",
    [
        ("game_state", 6),
        ("game_state", 7),
        ("game_mode", 2),
        ("lobby_type", 7),
    ],
)
def test_confirmed_terminal_or_out_of_scope_frame(feed, field, value):
    feed.add()
    feed.details[SERVER]["match"][field] = value
    poll = feed.poll([MATCH])
    assert poll.complete and poll.rows == []


def test_missing_from_both_lists_is_a_successful_empty_poll(feed):
    assert feed.poll([MATCH]) == league.ValveLeaguePoll([], True, 0)


def test_tracked_frame_expires_while_awaiting_second_game(feed, monkeypatch):
    feed.add()
    feed.add("123", "124", "125")
    feed.details["124"]["match"]["start_timestamp"] += 30
    times = iter((NOW, NOW + 100, NOW + 121))
    monkeypatch.setattr(league.time, "time", lambda: next(times))
    poll = feed.poll([MATCH])
    assert not poll.complete
    assert [r["match_id"] for r in poll.rows] == ["123"]


def test_seven_requests_max_rotation_and_retained_priority(feed):
    for i in range(10, 20):
        feed.add(str(i), str(i + 100), str(i + 200))
        feed.details[str(i + 100)]["match"]["game_mode"] = 2
    feed.details["110"]["match"]["game_mode"] = 22
    first = feed.poll(["10"])
    assert feed.calls == ["steam", "valve", "110", "119", "118", "117", "116"]
    assert [r["match_id"] for r in first.rows] == ["10"]
    assert first.next_rotation == 4
    feed.calls.clear()
    feed.details["114"]["match"]["game_mode"] = 22
    second = feed.poll(["10"], rotation=first.next_rotation)
    assert feed.calls == ["steam", "valve", "110", "115", "114"]
    assert [r["match_id"] for r in second.rows] == ["10", "14"]
    feed.calls.clear()
    feed.poll(["14", "10"], rotation=second.next_rotation)
    assert feed.calls == ["steam", "valve", "114", "110"]


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(302, headers={"Location": "https://elsewhere/"}),
        httpx.Response(503, text="test-only-key"),
        httpx.Response(200, text='{"result":{"games":[1e1000]}}'),
        httpx.Response(200, json={"result": {}}),
        httpx.Response(200, json={"result": {"games": [], "status": 15}}),
        httpx.Response(200, json={"result": {"games": [None]}}),
    ],
)
def test_listing_failure_is_not_an_authoritative_receipt(feed, response):
    feed.steam_response = response
    with pytest.raises(SteamLiveError) as caught:
        feed.poll()
    assert "test-only-key" not in str(caught.value)
    assert feed.calls == ["steam"]


def test_disabled_and_size_bounds(feed, monkeypatch):
    assert league.fetch_valve_league(None) is None
    assert feed.calls == []
    monkeypatch.setattr(league, "_MAX_BODY", 3)
    with pytest.raises(SteamLiveError, match="RESPONSE_TOO_LARGE"):
        feed.poll()


def test_valid_clock_after_forecast_window_frees_a_slot(feed):
    feed.add()
    feed.add("123", "124", "125")
    feed.details[SERVER]["match"].update(timestamp=3000, start_timestamp=NOW - 3060, game_time=2400)
    at_limit = feed.poll([MATCH])
    assert [r["match_id"] for r in at_limit.rows] == [MATCH, "123"]
    feed.details[SERVER]["match"]["game_time"] = 2401
    beyond = feed.poll([MATCH])
    assert beyond.complete and [r["match_id"] for r in beyond.rows] == ["123"]
    feed.details[SERVER]["teams"][0].pop("score")
    assert not feed.poll([MATCH]).complete


@pytest.mark.parametrize("error,retry", [(429, 90), (500, None)])
def test_untracked_http_failure_preserves_fresh_confirmed_game(feed, error, retry):
    feed.add()
    feed.add("123", "124", "125")
    feed.details["124"] = httpx.Response(error, headers={"Retry-After": "90"})
    poll = feed.poll([MATCH])
    assert poll.complete and [r["match_id"] for r in poll.rows] == [MATCH]
    assert poll.error == f"VALVE_LEAGUE_HTTP_{error}" and poll.retry_after == retry
    # The same failed server cannot be dropped once it is in the tracked set.
    poll = feed.poll([MATCH, "123"])
    assert not poll.complete


def test_empty_with_failed_exploration_is_not_authoritative(feed):
    feed.add()
    feed.details[SERVER] = httpx.Response(502)
    poll = feed.poll()
    assert not poll.complete and not poll.rows and poll.error == "VALVE_LEAGUE_HTTP_502"


def pub(feed, match=MATCH, server=SERVER, lobby=LOBBY):
    raw = frame(match, server)
    raw["match"].update(league_id=0, lobby_type=7)
    feed.details[server] = raw
    roster = [
        {"team": t["team_number"] - 2, "team_slot": p["team_slot"] + 1, "hero_id": p["heroid"]}
        for t in raw["teams"]
        for p in t["players"]
    ]
    return {
        "match_id": match,
        "lobby_id": lobby,
        "server_steam_id": server,
        "game_mode": 22,
        "lobby_type": 7,
        "league_id": 0,
        "last_update_time": NOW - 150,
        "game_time": 30,
        "players": list(reversed(roster)),
    }


@pytest.mark.parametrize("detail_league", [True, False])
def test_ranked_pub_refresh_from_native_seed_is_secretless_and_repeated_frame_stays_old(
    feed, detail_league, monkeypatch
):
    seed = pub(feed)
    seed["seed_receipt_id"] = "512937dd-1a4f-4e16-a956-2591cd34a91b"
    if not detail_league:
        del feed.details[SERVER]["match"]["league_id"]
    result = league.fetch_ranked_realtime([seed])
    assert result.complete and result.error is None
    (row,) = result.rows
    assert feed.calls == [SERVER]
    assert (row["lobby_id"], row["lobby_type"], row["league_id"]) == (LOBBY, 7, 0)
    assert row["league_id_source"] == ("detail" if detail_league else "native_seed")
    assert row["seed_receipt_id"] == seed["seed_receipt_id"]
    monkeypatch.setattr(league.time, "time", lambda: NOW + 100)
    assert league.fetch_ranked_realtime([seed]).rows == [row]
    monkeypatch.setattr(league.time, "time", lambda: NOW + 121)
    expired = league.fetch_ranked_realtime([seed])
    assert not expired.rows and not expired.complete


@pytest.mark.parametrize(
    "change",
    [
        lambda d: d["match"].update(league_id=None),
        lambda d: d["match"].update(league_id=True),
        lambda d: d["match"].update(league_id=19982),
        lambda d: d["match"].update(lobby_type=1),
        lambda d: d["match"].update(game_time=29),
        lambda d: d["match"].update(match_id="111"),
        lambda d: d["match"].update(timestamp=180),
        lambda d: d["teams"][0]["players"][0].update(heroid=48),
        lambda d: d["teams"][0]["players"][0].update(team_slot=1),
        lambda d: d["teams"][0].pop("score"),
    ],
)
def test_pub_rejects_mismatched_league_identity_draft_and_regressed_clock(feed, change):
    seed = pub(feed)
    change(feed.details[SERVER])
    result = league.fetch_ranked_realtime([seed])
    assert not result.complete and not result.rows


@pytest.mark.parametrize(
    "change",
    [
        lambda s: s.update(lobby_type=0),
        lambda s: s.update(game_mode=1),
        lambda s: s.pop("league_id"),
        lambda s: s.update(seed_receipt_id="untrusted free text"),
        lambda s: s.update(league_id=None),
        lambda s: s.update(server_steam_id="https://elsewhere"),
        lambda s: s.update(last_update_time=NOW + 86400),
        lambda s: s["players"].pop(),
        lambda s: s["players"][0].update(hero_id=87),
    ],
)
def test_bad_public_seed_makes_no_request(feed, change):
    seed = pub(feed)
    change(seed)
    result = league.fetch_ranked_realtime([seed])
    assert not result.complete and not result.rows and not feed.calls


def test_pub_partial_does_not_hide_positive_rows_or_throttle_metadata(feed):
    good = pub(feed)
    throttled = pub(feed, "123", "124", "125")
    feed.details["124"] = httpx.Response(429, headers={"Retry-After": "45"})
    unattempted = pub(feed, "223", "224", "225")
    result = league.fetch_ranked_realtime([good, throttled, unattempted])
    assert result.attempted_match_ids == [good["match_id"], throttled["match_id"]]
    assert not result.complete and [r["match_id"] for r in result.rows] == [MATCH]
    assert result.error == "VALVE_RANKED_HTTP_429" and result.retry_after == 45


def test_pub_budget_is_five_detail_lookups_and_marks_truncation(feed):
    seeds = [pub(feed, str(i), str(i + 10), str(i + 20)) for i in range(1, 7)]
    result = league.fetch_ranked_realtime(seeds)
    assert not result.complete and len(result.rows) == 5
    assert feed.calls == ["11", "12", "13", "14", "15"]
    assert result.attempted_match_ids == ["1", "2", "3", "4", "5"]
    assert result.error == "VALVE_RANKED_SEED_LIMIT"


def test_reused_server_or_lobby_cannot_fuse_pub_seeds(feed):
    a = pub(feed)
    b = pub(feed, "123", SERVER, "125")
    result = league.fetch_ranked_realtime([a, b])
    assert not result.complete and not result.rows and not feed.calls


@pytest.mark.parametrize("state,clock", [(6, 40), (5, 2401)])
def test_end_of_tracking_window_or_terminal_pub_confirmed(feed, state, clock):
    seed = pub(feed)
    feed.details[SERVER]["match"].update(
        start_timestamp=NOW - 3000, timestamp=2940, game_time=clock, game_state=state
    )
    result = league.fetch_ranked_realtime([seed])
    assert result.complete and not result.rows
    assert [r["match_id"] for r in result.ended] == [seed["match_id"]]


def test_stale_or_reused_terminal_frame_cannot_end_ranked_observation(feed):
    seed = pub(feed)
    detail = feed.details[SERVER]
    detail["match"].update(game_state=7, start_timestamp=NOW-2000)
    result = league.fetch_ranked_realtime([seed])
    assert not result.complete and not result.ended
    detail["match"].update(start_timestamp=NOW-320, match_id="123")
    result = league.fetch_ranked_realtime([seed])
    assert not result.complete and not result.ended


def test_real_steam_league_success_status_200(feed):
    feed.add()
    feed.steam_response = {"result": {"status": 200, "games": feed.steam}}
    result = feed.poll()
    assert result.complete and [r["match_id"] for r in result.rows] == [MATCH]
    feed.steam_response["result"]["error"] = "incomplete"
    with pytest.raises(SteamLiveError, match="VALVE_LEAGUE_INVALID_LIST"):
        feed.poll()


def test_one_tls_or_read_timeout_retry_shared_across_listings_and_details(feed):
    feed.add()
    err = httpx.ConnectError("sensitive exception")
    err.__cause__ = ssl.SSLEOFError("EOF")
    feed.failures["steam"] = [err]
    feed.failures[SERVER] = [httpx.ReadTimeout("sensitive exception")]
    result = feed.poll([MATCH])
    assert feed.calls == ["steam", "steam", "valve", SERVER]
    assert not result.complete and result.error == "VALVE_LEAGUE_READ_TIMEOUT"


def test_read_timeout_retries_the_same_pub_server_once(feed):
    seed = pub(feed)
    feed.failures[SERVER] = [httpx.ReadTimeout("connection interrupted")]
    result = league.fetch_ranked_realtime([seed])
    assert result.complete and [r["match_id"] for r in result.rows] == [MATCH]
    assert feed.calls == [SERVER, SERVER]


def test_certificate_failure_in_required_listing_is_final(feed):
    err = httpx.ConnectError("sensitive exception")
    err.__cause__ = ssl.SSLCertVerificationError("sensitive exception")
    feed.failures["steam"] = [err]
    with pytest.raises(SteamLiveError, match="^STEAM_TLS_CERTIFICATE_ERROR$"):
        feed.poll()
    assert feed.calls == ["steam"]

@pytest.mark.parametrize("clock,count", [(-14, 10), (28, 0), (0, 3)])
def test_trusted_early_pub_retried_until_complete(feed, clock, count):
    seed = pub(feed)
    seed.update(game_time=clock, players=seed["players"][:count],
                seed_receipt_id="512937dd-1a4f-4e16-a956-2591cd34a91b")
    detail = feed.details[SERVER]
    detail["match"]["game_state"] = 4
    first = league.fetch_ranked_realtime([seed])
    assert not first.complete and not first.rows and not first.ended
    detail["match"]["game_state"] = 5
    detail["teams"][0]["players"][0]["heroid"] = 0
    assert not league.fetch_ranked_realtime([seed]).rows
    detail["teams"][0]["players"][0]["heroid"] = 87
    assert len(league.fetch_ranked_realtime([seed]).rows) == 1
    assert feed.calls == [SERVER] * 3


def test_partial_draft_still_matches_every_committed_pick_and_id(feed):
    seed = pub(feed)
    seed.update(players=seed["players"][:2], seed_receipt_id="512937dd-1a4f-4e16-a956-2591cd34a91b")
    seed["players"][0]["hero_id"] = 999
    assert not league.fetch_ranked_realtime([seed]).rows
    seed["players"] = []
    feed.details[SERVER]["match"]["lobby_id"] = "1234"
    assert not league.fetch_ranked_realtime([seed]).rows


def test_sixth_seed_cannot_hide_server_reuse_at_budget_boundary(feed):
    seeds = [pub(feed, str(i), str(i + 10), str(i + 20)) for i in range(1, 7)]
    seeds[-1]["server_steam_id"] = seeds[0]["server_steam_id"]
    result = league.fetch_ranked_realtime(seeds)
    assert not result.complete and result.error == "VALVE_RANKED_AMBIGUOUS_SEED"
    assert feed.calls == ["12", "13", "14", "15"]
    assert result.attempted_match_ids == ["2", "3", "4", "5"]
