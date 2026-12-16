"""Read Valve's native GetTopLiveGame game_list for both partner regions."""

from __future__ import annotations

import json
import math
import ssl
import time
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from pathlib import Path

import httpx

_URL = "https://api.steampowered.com/IDOTA2Match_570/GetTopLiveGame/v1/"
_MAX_BODY = 2_000_000
_MAX_ROWS = 1000


class SteamLiveError(RuntimeError):
    """Only fixed reason codes and numeric HTTP statuses cross the collector boundary."""

    def __init__(self, reason: str, *, retry_after: int | None = None):
        super().__init__(reason)
        self.retry_after = retry_after
        self.partial_rows: list[dict] = []


def steam_rows(payload: object) -> list[dict]:
    # https://github.com/odota/core/blob/master/json/toplivegames_api.json
    rows = payload.get("game_list") if isinstance(payload, dict) else None
    if (
        not isinstance(rows, list)
        or len(rows) > _MAX_ROWS
        or any(not isinstance(row, dict) for row in rows)
    ):
        raise SteamLiveError("STEAM_INVALID_GAME_LIST")
    return rows


def _read_key(path: str | Path | None) -> str | None:
    if not path:
        return None
    try:
        with Path(path).open("rb") as source:
            data = source.read(1025)
    except FileNotFoundError:
        return None
    except OSError:
        raise SteamLiveError("STEAM_KEY_FILE_UNREADABLE") from None
    if len(data) > 1024:
        raise SteamLiveError("STEAM_INVALID_KEY_FILE")
    key = data.strip()
    if not key:
        return None
    if any(byte < 33 or byte > 126 for byte in key):
        raise SteamLiveError("STEAM_INVALID_KEY_FILE")
    return key.decode("ascii")


def _retry_after(value: str | None, status: int) -> int | None:
    if status not in (429, 503):
        return None
    value = (value or "").strip()
    if value.isascii() and value.isdecimal() and len(value) <= 10:
        return int(value)
    try:
        when = parsedate_to_datetime(value)
        return max(0, math.ceil((when - datetime.now(UTC)).total_seconds()))
    except (ValueError, TypeError, OverflowError):
        return 300 if status == 429 else None


def _finite_number(value: str) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("nonfinite JSON number")
    return number


def _fetch_partner(client: httpx.Client, key: str, partner: int) -> list[dict]:
    with client.stream(
        "GET",
        _URL,
        params={"partner": partner},
        headers={"x-webapi-key": key},
    ) as response:
        if response.status_code != 200:
            raise SteamLiveError(
                f"STEAM_HTTP_{response.status_code}",
                retry_after=_retry_after(response.headers.get("Retry-After"), response.status_code),
            )
        body = bytearray()
        for chunk in response.iter_bytes():
            if len(body) + len(chunk) > _MAX_BODY:
                raise SteamLiveError("STEAM_RESPONSE_TOO_LARGE")
            body.extend(chunk)
    try:
        payload = json.loads(body, parse_constant=_finite_number, parse_float=_finite_number)
    except (ValueError, RecursionError):
        raise SteamLiveError("STEAM_INVALID_JSON") from None
    return steam_rows(payload)


def _positive_id(value: object) -> str | None:
    if type(value) not in (str, int):
        return None
    text = str(value)
    if text.isascii() and text.isdecimal():
        return text.lstrip("0") or None
    return None


def _merge(rows: list[dict]) -> list[dict]:
    merged = []
    positions = {}
    for row in rows:
        lobby = _positive_id(row.get("lobby_id"))
        match = _positive_id(row.get("match_id"))
        if lobby and match:
            identity = (lobby, match)
            if identity in positions:
                i = positions[identity]
                updated, previous = row.get("last_update_time"), merged[i].get("last_update_time")
                if type(updated) in (int, float) and (
                    type(previous) not in (int, float) or updated > previous
                ):
                    merged[i] = row
                continue
            positions[identity] = len(merged)
        merged.append(row)
    if len(merged) > _MAX_ROWS:
        raise SteamLiveError("STEAM_INVALID_GAME_LIST")
    return merged


def _tls_failure(error: BaseException | None) -> str | None:
    # HTTPX and httpcore keep the original SSL failure in the exception chain.
    while error is not None:
        if isinstance(error, ssl.SSLCertVerificationError):
            return "STEAM_TLS_CERTIFICATE_ERROR"
        if isinstance(error, ssl.SSLError):
            if (
                isinstance(error, ssl.SSLEOFError)
                or getattr(error, "reason", None) == "UNEXPECTED_EOF_WHILE_READING"
            ):
                return "STEAM_TLS_EOF"
            return "STEAM_TLS_ERROR"
        error = error.__cause__ or error.__context__
    return None


def fetch_steam_live(key_file: str | Path | None, *, timeout: float = 5.0) -> list[dict] | None:
    """Return one complete native-row list, or None when no key is configured.

    Steam's region feeds overlap. Keep the newest native row per lobby/match and
    preserve partner order on ties. Incomplete identities stay in the receipt.
    """
    key = _read_key(key_file)
    if key is None:
        return None
    rows = []
    transport_error = None
    try:
        with httpx.Client(
            timeout=httpx.Timeout(timeout, connect=min(timeout, 3.0)),
            follow_redirects=False,
        ) as client:
            retried = False
            for partner in (1, 2):
                while True:
                    try:
                        rows.extend(_fetch_partner(client, key, partner))
                        break
                    except (httpx.NetworkError, httpx.TimeoutException, httpx.RemoteProtocolError) as error:
                        tls_reason = _tls_failure(error)
                        if tls_reason not in (None, "STEAM_TLS_EOF"):
                            raise SteamLiveError(tls_reason) from None
                        if not retried:
                            retried = True
                            time.sleep(0.25)
                            continue
                        reason = "STEAM_TIMEOUT" if isinstance(error, httpx.TimeoutException) else "STEAM_TRANSPORT_ERROR"
                        transport_error = SteamLiveError(tls_reason or reason)
                        break
            if transport_error:
                raise transport_error
    except SteamLiveError as error:
        # Only rows parsed from a successful partner response can become positive evidence.
        # The worker marks this receipt partial so another region's games stay present.
        error.partial_rows = _merge(rows)
        raise
    except httpx.HTTPError as error:
        failure = SteamLiveError(_tls_failure(error) or "STEAM_TRANSPORT_ERROR")
        failure.partial_rows = _merge(rows)
        raise failure from None
    return _merge(rows)
