"""Read confirmed league All Pick frames from Valve's league listings and DPC feed."""

from __future__ import annotations

import json
import time
from collections.abc import Iterable
from dataclasses import dataclass, field
from itertools import islice
from pathlib import Path
from uuid import UUID

import httpx

from .steam_live import SteamLiveError, _finite_number, _read_key, _retry_after, _tls_failure

_STEAM = "https://api.steampowered.com/IDOTA2Match_570/GetLiveLeagueGames/v1/"
_VALVE = "https://www.dota2.com/webapi/IDOTA2League/GetLiveGames/v001"
_DETAILS = "https://www.dota2.com/webapi/IDOTA2DPC/GetRealtimeMatchStats/v001"
_MAX_BODY = 2_000_000
_MAX_ROWS = 1000
_MAX_DETAILS = 5
_MAX_MATCHES = 2
_UINT32 = 2**32 - 1
_UINT64 = 2**64 - 1


@dataclass
class ValveLeaguePoll:
    rows: list[dict]
    complete: bool
    next_rotation: int
    error: str | None = None
    retry_after: int | None = None
    ended: list[dict] = field(default_factory=list)
    attempted_match_ids: list[str] = field(default_factory=list)


def _json(client, url, *, key=None, params=None):
    if key is not None and url != _STEAM:
        raise ValueError("unexpected credential destination")
    try:
        with client.stream(
            "GET", url, headers={"x-webapi-key": key} if key else {}, params=params
        ) as response:
            if response.status_code != 200:
                raise SteamLiveError(
                    f"VALVE_LEAGUE_HTTP_{response.status_code}",
                    retry_after=_retry_after(
                        response.headers.get("retry-after"), response.status_code
                    ),
                )
            body = bytearray()
            for chunk in response.iter_bytes(chunk_size=65536):
                if len(body) + len(chunk) > _MAX_BODY:
                    raise SteamLiveError("VALVE_LEAGUE_RESPONSE_TOO_LARGE")
                body.extend(chunk)
    except httpx.ReadTimeout:
        raise SteamLiveError("VALVE_LEAGUE_READ_TIMEOUT") from None
    except httpx.TimeoutException:
        raise SteamLiveError("VALVE_LEAGUE_TIMEOUT") from None
    except httpx.HTTPError as error:
        raise SteamLiveError(_tls_failure(error) or "VALVE_LEAGUE_TRANSPORT_ERROR") from None
    try:
        return json.loads(body, parse_constant=_finite_number, parse_float=_finite_number)
    except (ValueError, RecursionError):
        raise SteamLiveError("VALVE_LEAGUE_INVALID_JSON") from None


@dataclass
class _PollRequests:
    client: httpx.Client
    retried: bool = False

    def get(self, url, *, key=None, params=None):
        try:
            return _json(self.client, url, key=key, params=params)
        except SteamLiveError as exc:
            if self.retried or str(exc) not in {"STEAM_TLS_EOF", "VALVE_LEAGUE_READ_TIMEOUT"}:
                raise
        # One retry shared by all requests in this poll, always against the same target.
        self.retried = True
        time.sleep(0.25)
        return _json(self.client, url, key=key, params=params)


def _id(value):
    if type(value) not in (int, str):
        return None
    text = str(value)
    if 0 < len(text) <= 20 and text.isascii() and text.isdecimal() and 0 < int(text) <= _UINT64:
        return str(int(text))
    return None


def _uint(value, maximum=_UINT32):
    return type(value) is int and 0 <= value <= maximum


def _list_index(payload):
    rows = payload.get("games") if isinstance(payload, dict) else None
    if (
        not isinstance(rows, list)
        or len(rows) > _MAX_ROWS
        or payload.get("error")
        or type(payload.get("status", 1)) is not int
        or payload.get("status", 1) not in (1, 200)
    ):
        raise SteamLiveError("VALVE_LEAGUE_INVALID_LIST")
    index = {}
    for row in rows:
        if not isinstance(row, dict):
            raise SteamLiveError("VALVE_LEAGUE_INVALID_LIST")
        match = _id(row.get("match_id"))
        if match:
            # Ambiguous entries cannot establish a unique join.
            index[match] = row if match not in index else None
    return index


@dataclass(frozen=True)
class _Identity:
    match: str
    server: str
    league: int
    lobby: str
    delay: int | None


def _join(match, steam, valve):
    if not steam or not valve:
        return None
    league = valve.get("league_id")
    server = _id(valve.get("server_steam_id"))
    lobby = _id(steam.get("lobby_id"))
    if not (server and lobby and _uint(league) and league > 0):
        return None
    if not _uint(steam.get("league_id")) or steam["league_id"] != league:
        return None
    if "server_steam_id" in steam and _id(steam["server_steam_id"]) != server:
        return None
    if "lobby_id" in valve and _id(valve["lobby_id"]) != lobby:
        return None
    delay = steam.get("stream_delay_s")
    return _Identity(match, server, league, lobby, delay if _uint(delay) else None)


class _InvalidFrame(ValueError):
    pass


def _teams(payload):
    teams = payload.get("teams")
    if not isinstance(teams, list) or len(teams) != 2:
        raise _InvalidFrame
    scores, players = {}, []
    for team in teams:
        if not isinstance(team, dict):
            raise _InvalidFrame
        number = team.get("team_number")
        side = team.get("players")
        if (
            not _uint(number)
            or number not in (2, 3)
            or number in scores
            or not _uint(team.get("score"))
            or not isinstance(side, list)
            or len(side) != 5
        ):
            raise _InvalidFrame
        scores[number] = team["score"]
        slots = set()
        for player in side:
            if not isinstance(player, dict):
                raise _InvalidFrame
            slot = player.get("team_slot")
            hero = player.get("heroid")
            if (
                not _uint(slot, 4)
                or slot in slots
                or not _uint(hero)
                or not hero
                or not _uint(player.get("team"))
                or player["team"] != number
            ):
                raise _InvalidFrame
            slots.add(slot)
            players.append({"team": number - 2, "team_slot": slot + 1, "hero_id": hero})
    if len({p["hero_id"] for p in players}) != 10:
        raise _InvalidFrame
    return scores, sorted(players, key=lambda p: (p["team"], p["team_slot"]))


def _frame(identity, payload, stale_seconds, *, ranked_seed=None):
    """None means a confirmed terminal state or out-of-scope game. Unknown is an error."""
    match = payload.get("match") if isinstance(payload, dict) else None
    if (
        not isinstance(match, dict)
        or _id(match.get("match_id")) != identity.match
        or _id(match.get("server_steam_id")) != identity.server
        or ("lobby_id" in match and _id(match["lobby_id"]) != identity.lobby)
    ):
        raise _InvalidFrame
    if "league_id" in match:
        if not _uint(match["league_id"]) or match["league_id"] != identity.league:
            raise _InvalidFrame
    elif ranked_seed is None:
        raise _InvalidFrame
    state, mode, lobby = (match.get(k) for k in ("game_state", "game_mode", "lobby_type"))
    if not all(_uint(n) for n in (state, mode, lobby)):
        raise _InvalidFrame
    if ranked_seed is not None and (mode, lobby) != (22, 7):
        raise _InvalidFrame
    if state in (6, 7) and ranked_seed is None:
        return None
    if state not in (5, 6, 7) or mode == 0:
        raise _InvalidFrame
    if ranked_seed is None and (mode, lobby) != (22, 1):
        return None
    start, offset, clock = (match.get(k) for k in ("start_timestamp", "timestamp", "game_time"))
    if not (_uint(start) and start and _uint(offset) and _uint(clock, 14400) and clock <= offset):
        raise _InvalidFrame
    stamp = start + offset
    if not 0 <= time.time() - stamp <= stale_seconds:
        raise _InvalidFrame
    scores, players = _teams(payload)
    if ranked_seed is not None and (
        not all(p in players for p in ranked_seed["players"])
        or clock < ranked_seed["game_time"]
        or stamp < ranked_seed["last_update_time"]
    ):
        raise _InvalidFrame
    if ranked_seed is None and clock > 2400:
        return None
    return {
        "match_id": identity.match,
        "lobby_id": identity.lobby,
        "server_steam_id": identity.server,
        "league_id": identity.league,
        "league_id_source": "detail" if "league_id" in match else "native_seed",
        "game_mode": mode,
        "lobby_type": lobby,
        "game_state": state,
        "start_timestamp": start,
        "timestamp": offset,
        "last_update_time": stamp,
        "game_time": clock,
        "radiant_score": scores[2],
        "dire_score": scores[3],
        "players": players,
        "delay": identity.delay,
    }


def fetch_valve_league(
    key_file: str | Path | None,
    tracked_match_ids: Iterable[str | int] = (),
    *,
    rotation: int = 0,
    stale_seconds: int = 180,
    timeout: float = 5.0,
) -> ValveLeaguePoll | None:
    """Poll up to two tracked games first, then rotate through the remaining listings.

    A complete poll is authoritative only for matches supplied in tracked_match_ids.
    A failed listing raises SteamLiveError; incomplete tracked details set complete=False.
    Pass next_rotation into the subsequent call, even when no candidate qualified.
    """
    retained = list(dict.fromkeys(_id(value) for value in tracked_match_ids))
    if None in retained or len(retained) > _MAX_MATCHES or not _uint(rotation, _UINT64):
        raise ValueError("invalid league tracking window")
    if not _uint(stale_seconds):
        raise ValueError("invalid league freshness window")
    key = _read_key(key_file)
    if key is None:
        return None
    with httpx.Client(
        timeout=httpx.Timeout(timeout, connect=min(timeout, 3.0)), follow_redirects=False
    ) as client:
        requests = _PollRequests(client)
        envelope = requests.get(_STEAM, key=key)
        steam = _list_index(envelope.get("result") if isinstance(envelope, dict) else None)
        valve = _list_index(requests.get(_VALVE))
        joined = {}
        for match in steam.keys() & valve.keys():
            identity = _join(match, steam[match], valve[match])
            if identity:
                joined[match] = identity
        poll = ValveLeaguePoll([], True, rotation)
        # A retained match missing from both directories is confirmed absent.
        unconfirmed = set(retained) & (steam.keys() | valve.keys())
        if unconfirmed - joined.keys():
            poll.error = "VALVE_LEAGUE_INCOMPLETE_IDENTITY"
        others = sorted(joined.keys() - set(retained), key=int, reverse=True)
        start = rotation % len(others) if others else 0
        order = [m for m in retained if m in joined] + others[start:] + others[:start]
        explored = 0
        for index, match in enumerate(order[:_MAX_DETAILS]):
            if index:
                time.sleep(0.25)
            if match not in retained:
                explored += 1
            try:
                payload = requests.get(_DETAILS, params={"server_steam_id": joined[match].server})
                row = _frame(joined[match], payload, stale_seconds)
            except SteamLiveError as exc:
                poll.error = str(exc)
                poll.retry_after = exc.retry_after
                if exc.retry_after is not None or poll.error == "VALVE_LEAGUE_HTTP_503":
                    break
                continue
            except _InvalidFrame:
                poll.error = poll.error or "VALVE_LEAGUE_INCOMPLETE_FRAME"
                continue
            unconfirmed.discard(match)
            if row is not None:
                poll.rows.append(row)
                if len(poll.rows) >= _MAX_MATCHES:
                    break
        # A previously fresh first response can expire while probing another server.
        completed_at = time.time()
        fresh = []
        for row in poll.rows:
            if 0 <= completed_at - row["last_update_time"] <= stale_seconds:
                fresh.append(row)
            else:
                if row["match_id"] in retained:
                    unconfirmed.add(row["match_id"])
                poll.error = poll.error or "VALVE_LEAGUE_INCOMPLETE_FRAME"
        poll.rows = fresh
        poll.complete = not unconfirmed and (bool(fresh) or poll.error is None)
        poll.next_rotation = (start + explored) % len(others) if others else 0
        return poll


def parse_ranked_seed(seed):
    if not isinstance(seed, dict):
        raise _InvalidFrame
    match, server, lobby = (_id(seed.get(k)) for k in ("match_id", "server_steam_id", "lobby_id"))
    mode, kind, league = (seed.get(k) for k in ("game_mode", "lobby_type", "league_id"))
    if not (match and server and lobby and all(_uint(x) for x in (mode, kind, league))):
        raise _InvalidFrame
    clock = seed.get("game_time")
    if (mode, kind, league) != (22, 7, 0) or type(clock) is not int or not -(2**31) <= clock <= 2400:
        raise _InvalidFrame
    stamp = seed.get("last_update_time")
    if type(stamp) not in (int, float) or not 0 < stamp <= time.time():
        raise _InvalidFrame
    players = seed.get("players")
    if not isinstance(players, list) or len(players) > 10:
        raise _InvalidFrame
    slots, heroes, roster = set(), set(), []
    for p in players:
        if not isinstance(p, dict):
            raise _InvalidFrame
        team, slot, hero = (p.get(k) for k in ("team", "team_slot", "hero_id"))
        if not (_uint(team, 1) and _uint(slot, 5) and slot and _uint(hero)):
            raise _InvalidFrame
        if (team, slot) in slots or (hero and hero in heroes):
            raise _InvalidFrame
        slots.add((team, slot))
        if hero:
            heroes.add(hero)
            roster.append({"team": team, "team_slot": slot, "hero_id": hero})
    # An incomplete native listing is an address for a new lookup only. Its
    # positive picks constrain that lookup. A persisted receipt identifies it.
    if (len(roster) < 10 or clock < 0) and "seed_receipt_id" not in seed:
        raise _InvalidFrame
    delay = seed.get("delay")
    identity = _Identity(match, server, 0, lobby, delay if _uint(delay) else None)
    evidence = {
        "game_time": seed["game_time"],
        "last_update_time": stamp,
        "players": sorted(roster, key=lambda p: (p["team"], p["team_slot"])),
    }
    if "seed_receipt_id" in seed:
        receipt_id = seed["seed_receipt_id"]
        if not isinstance(receipt_id, str) or len(receipt_id) != 36:
            raise _InvalidFrame
        try:
            evidence["seed_receipt_id"] = str(UUID(receipt_id))
        except ValueError:
            raise _InvalidFrame from None
    return identity, evidence


def fetch_ranked_realtime(
    seeds: Iterable[dict], *, stale_seconds: int = 180, timeout: float = 5.0
) -> ValveLeaguePoll:
    """Refresh public ranked matches discovered in a trusted native directory.

    Unknown responses are inconclusive. Positive rows of an incomplete poll are
    usable provided the caller does not infer that omitted matches disappeared.
    """
    if not _uint(stale_seconds):
        raise ValueError("invalid ranked freshness window")
    seeds = list(islice(seeds, _MAX_DETAILS + 1))
    poll = ValveLeaguePoll([], len(seeds) <= _MAX_DETAILS, 0)
    if not poll.complete:
        poll.error = "VALVE_RANKED_SEED_LIMIT"
    candidates = []
    for seed in seeds:
        try:
            candidates.append(parse_ranked_seed(seed))
        except _InvalidFrame:
            poll.complete = False
            poll.error = "VALVE_RANKED_INVALID_SEED"
    if not candidates:
        return poll
    with httpx.Client(
        timeout=httpx.Timeout(timeout, connect=min(timeout, 3.0)), follow_redirects=False
    ) as client:
        requests = _PollRequests(client)
        for index, (identity, evidence) in enumerate(candidates[:_MAX_DETAILS]):
            if any(
                other != index
                and (
                    peer.match == identity.match
                    or peer.lobby == identity.lobby
                    or peer.server == identity.server
                )
                for other, (peer, _) in enumerate(candidates)
            ):
                poll.complete = False
                poll.error = "VALVE_RANKED_AMBIGUOUS_SEED"
                continue
            if index:
                time.sleep(0.25)
            poll.attempted_match_ids.append(identity.match)
            try:
                payload = requests.get(_DETAILS, params={"server_steam_id": identity.server})
                row = _frame(identity, payload, stale_seconds, ranked_seed=evidence)
            except SteamLiveError as exc:
                poll.complete = False
                poll.error = str(exc).replace("VALVE_LEAGUE_", "VALVE_RANKED_")
                poll.retry_after = exc.retry_after
                if exc.retry_after is not None or poll.error == "VALVE_RANKED_HTTP_503":
                    break
                continue
            except _InvalidFrame:
                poll.complete = False
                poll.error = poll.error or "VALVE_RANKED_INCOMPLETE_FRAME"
                continue
            if row:
                if "seed_receipt_id" in evidence:
                    row["seed_receipt_id"] = evidence["seed_receipt_id"]
                if row["game_state"] in (6, 7) or row["game_time"] > 2400:
                    poll.ended.append(row)
                else:
                    poll.rows.append(row)
    completed_at = time.time()
    fresh = [r for r in poll.rows if 0 <= completed_at - r["last_update_time"] <= stale_seconds]
    if len(fresh) != len(poll.rows):
        poll.complete = False
        poll.error = poll.error or "VALVE_RANKED_INCOMPLETE_FRAME"
        poll.rows = fresh
    ended = [r for r in poll.ended if 0 <= completed_at - r["last_update_time"] <= stale_seconds]
    if len(ended) != len(poll.ended):
        poll.complete = False
        poll.error = poll.error or "VALVE_RANKED_INCOMPLETE_FRAME"
        poll.ended = ended
    return poll
