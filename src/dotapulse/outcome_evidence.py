"""Durable completion evidence, isolated from serving and feature vectors."""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import UTC, datetime

from psycopg.types.json import Jsonb

from .contracts import canonical_hash, utcnow

SLOTS = {0, 1, 2, 3, 4, 128, 129, 130, 131, 132}


def match_identity(value):
    if type(value) is int and value > 0:
        return str(value)
    if isinstance(value, str) and value.isascii() and value.isdecimal() and int(value) > 0:
        return str(int(value))
    raise ValueError("invalid_match_id")


def normalize_outcome(match_id, result):
    """Strict safe allowlist. Invalid optional fields remain unknown for DQ exclusion."""
    try:
        mid = match_identity(match_id)
        if not isinstance(result, dict) or match_identity(result.get("match_id")) != mid:
            return None
    except ValueError:
        return None
    if (
        type(result.get("radiant_win")) is not bool
        or type(result.get("duration")) is not int
        or not 0 < result["duration"] <= 2**31 - 1
    ):
        return None
    normalized = {
        "source_match_id": mid,
        "radiant_win": result["radiant_win"],
        "duration": result["duration"],
        "start_time": None,
        "game_mode": None,
        "lobby_type": None,
        "roster": None,
    }
    start = result.get("start_time")
    if type(start) is int and start > 0:
        try:
            datetime.fromtimestamp(start, UTC)
            normalized["start_time"] = start
        except (OverflowError, OSError, ValueError):
            pass
    for field in ("game_mode", "lobby_type"):
        value = result.get(field)
        if type(value) is int and 0 <= value <= 2**31 - 1:
            normalized[field] = value
    players = result.get("players")
    if (
        isinstance(players, list)
        and len(players) == 10
        and all(
            isinstance(player, dict)
            and type(player.get("hero_id")) is int
            and player["hero_id"] > 0
            and type(player.get("player_slot")) is int
            and player["player_slot"] in SLOTS
            for player in players
        )
        and len({p["hero_id"] for p in players}) == 10
        and {p["player_slot"] for p in players} == SLOTS
    ):
        normalized["roster"] = [
            {
                "hero_id": p["hero_id"],
                "team": int(p["player_slot"] >= 128),
                "team_slot": p["player_slot"] % 128 + 1,
                "player_slot": p["player_slot"],
            }
            for p in sorted(players, key=lambda p: p["player_slot"])
        ]
    return normalized


def _reject_constant(_value):
    raise ValueError("non_finite_json")


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate_json_key")
        result[key] = value
    return result


def capture_outcome(storage, match_id, raw_body, *, source=None, observed_at=None):
    """Commit original response bytes before parsing, then append safe evidence.

    Every fetch is a new receipt, including identical bytes. Availability is actual
    database insertion time, never an imported receipt timestamp or match time.
    """
    mid = match_identity(match_id)
    if not isinstance(raw_body, bytes):
        raise TypeError("raw_body must be the received bytes")
    if len(raw_body) > 2_000_000:
        raise ValueError("SOURCE_BODY_TOO_LARGE")
    captured_now = utcnow()
    observed_at = captured_now if observed_at is None else observed_at
    if not isinstance(observed_at, datetime) or observed_at.utcoffset() is None:
        raise ValueError("observed_at must be timezone aware")
    if not datetime(1970, 1, 1, tzinfo=UTC) <= observed_at <= captured_now:
        raise ValueError("observed_at must be a past acquisition timestamp")
    receipt_id = str(uuid.uuid4())
    digest = hashlib.sha256(raw_body).hexdigest()
    source = source or storage.settings.source_url.rstrip("/") + "/matches/" + mid
    with storage.connect() as c:
        c.execute(
            """INSERT INTO outcome_raw_receipts
            (receipt_id,source_match_id,source,observed_at,raw_sha256,raw_body)
            VALUES(%s,%s,%s,%s,%s,%s)""",
            (receipt_id, mid, source, observed_at, digest, raw_body),
        )
    # Separate committed transaction: malformed JSON is durable too.
    try:
        result = json.loads(
            raw_body, parse_constant=_reject_constant, object_pairs_hook=_unique_object
        )
        source_hash = canonical_hash(result)
    except (ValueError, UnicodeDecodeError, RecursionError, OverflowError):
        return None
    normalized = normalize_outcome(mid, result)
    if normalized is None:
        return None
    evidence_id = str(uuid.uuid4())
    with storage.connect() as c:
        row = c.execute(
            """INSERT INTO outcome_evidence_revisions
            (evidence_id,receipt_id,source_match_id,source_hash,radiant_win,duration,
             start_time,game_mode,lobby_type,roster)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING available_at""",
            (
                evidence_id,
                receipt_id,
                mid,
                source_hash,
                normalized["radiant_win"],
                normalized["duration"],
                normalized["start_time"],
                normalized["game_mode"],
                normalized["lobby_type"],
                Jsonb(normalized["roster"]) if normalized["roster"] is not None else None,
            ),
        ).fetchone()
    return {
        **normalized,
        "receipt_id": receipt_id,
        "evidence_id": evidence_id,
        "source_hash": source_hash,
        "raw_sha256": digest,
        "observed_at": observed_at,
        "available_at": row["available_at"],
    }
