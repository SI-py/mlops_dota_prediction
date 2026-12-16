"""Estimate the opening draft of an imported OpenDota match using as-of inputs."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from .contracts import canonical_hash, parse_time, utcnow
from .features_v2 import CONTRACT_V2
from .model import ModelBundle
from .retrospective import HOLDOUT_PATH
from .serving import patch_for_observation


def _integer(value):
    return value if type(value) is int and value >= 0 else None


def _read_detail(match_id, raw_bytes, fetched_at):
    raw = json.loads(raw_bytes)
    if not isinstance(raw, dict) or type(raw.get("match_id")) not in (int, str):
        raise ValueError("invalid_match_detail")
    if str(raw["match_id"]) != match_id:
        raise ValueError("source_match_id_mismatch")
    start = _integer(raw.get("start_time"))
    if not start or start > fetched_at.timestamp():
        raise ValueError("invalid_match_start")

    roster = []
    slots = set()
    players = raw.get("players")
    valid_roster = isinstance(players, list) and len(players) == 10
    for player in players if isinstance(players, list) else ():
        if not isinstance(player, dict):
            valid_roster = False
            continue
        slot, hero = _integer(player.get("player_slot")), _integer(player.get("hero_id"))
        if slot not in (*range(5), *range(128, 133)) or not hero or slot in slots:
            valid_roster = False
            continue
        slots.add(slot)
        roster.append({"hero_id": hero, "team": int(slot >= 128), "team_slot": slot % 128})
    roster.sort(key=lambda player: (player["team"], player["team_slot"]))
    valid_roster = valid_roster and len({p["hero_id"] for p in roster}) == 10
    match = {
        "match_id": match_id,
        "source": "opendota",
        "source_sha256": hashlib.sha256(raw_bytes).hexdigest(),
        "fetched_at": fetched_at.isoformat(),
        "start_time": parse_time(start).isoformat(),
        "duration_s": _integer(raw.get("duration")),
        "game_mode": _integer(raw.get("game_mode")),
        "lobby_type": _integer(raw.get("lobby_type")),
        "players": roster,
        "radiant_score": _integer(raw.get("radiant_score")),
        "dire_score": _integer(raw.get("dire_score")),
        "radiant_win": raw.get("radiant_win") if isinstance(raw.get("radiant_win"), bool) else None,
    }
    # Keep the final scoreboard and outcome outside every model input.
    return match, valid_roster, raw.get("patch")


def _protected(start):
    protocol = json.loads(HOLDOUT_PATH.read_text())
    checksum = protocol.pop("checksum")
    if canonical_hash(protocol) != checksum:
        raise RuntimeError("invalid_holdout_protocol")
    return parse_time(protocol["start_time"]) <= start < parse_time(protocol["end_time_exclusive"])


def _estimate(storage, match, valid_roster, detail_patch):
    result = {
        "status": "UNAVAILABLE",
        "probability_radiant": None,
        "model_kind": CONTRACT_V2,
        "model_release_id": None,
        "meta_snapshot_id": None,
        "current_forecast": False,
        "quality_claim_permitted": False,
        "forecast_origin": "POST_HOC_DRAFT_ESTIMATE",
    }
    if (match["game_mode"], match["lobby_type"]) != (22, 7):
        return {**result, "reason": "unsupported_cohort"}
    if not valid_roster:
        return {**result, "reason": "invalid_roster"}
    start = parse_time(match["start_time"])
    if _protected(start):
        return {**result, "reason": "protected_window"}

    calendar = json.loads(Path(storage.settings.calendar_path).read_text())
    observation = {
        "source_match_id": match["match_id"],
        "binding_created_at": match["start_time"],
        # Reference instant for patch resolution: the beginning of the game.
        "source_updated_at": match["start_time"],
        "game_time_s": 0,
        "data": {key: match[key] for key in ("game_mode", "lobby_type", "players")},
        "quality": {"calendar_hash": calendar["calendar_hash"]},
    }
    patch = patch_for_observation(observation, calendar)
    if patch is None or (detail_patch is not None and str(detail_patch) != patch):
        return {**result, "reason": "unknown_or_incompatible_patch"}
    observation["patch_id"] = patch

    with storage.connect() as c:
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        release = c.execute(
            """SELECT m.bundle,e.occurred_at FROM model_activation_events e
            JOIN models m USING(release_id)
            WHERE e.occurred_at<=%s AND e.operation='EXPERIMENTAL_ACTIVATION'
              AND m.bundle->>'model_kind'=%s
              AND m.bundle->'experimental_release'->>'forecast_scope'='draft_only'
              AND NOT EXISTS (
                  SELECT 1 FROM model_activation_events revoked
                  WHERE revoked.operation='EXPERIMENTAL_ROLLBACK'
                    AND revoked.previous_release_id=e.release_id
                    AND revoked.id>e.id AND revoked.occurred_at<=%s)
            ORDER BY e.occurred_at DESC,e.id DESC LIMIT 1""",
            (start, CONTRACT_V2, start),
        ).fetchone()
        if not release:
            return {**result, "reason": "no_as_of_draft_model"}
        meta = c.execute(
            """SELECT payload FROM meta_snapshots WHERE patch_id=%s AND published_at<=%s
            AND cutoff<=%s ORDER BY cutoff DESC,published_at DESC,snapshot_id DESC LIMIT 1""",
            (patch, start, start),
        ).fetchone()
        # The common path reads a single large JSON payload. If calendars or
        # publication policies changed, find the last compatible snapshot.
        if meta and (
            meta["payload"].get("availability_mode") != "actual"
            or meta["payload"].get("calendar_hash") != calendar["calendar_hash"]
        ):
            meta = c.execute(
                """SELECT payload FROM meta_snapshots WHERE patch_id=%s AND published_at<=%s
                AND cutoff<=%s AND payload->>'availability_mode'='actual'
                AND payload->>'calendar_hash'=%s
                ORDER BY cutoff DESC,published_at DESC,snapshot_id DESC LIMIT 1""",
                (patch, start, start, calendar["calendar_hash"]),
            ).fetchone()

    model = ModelBundle.from_dict(release["bundle"])
    decision = model.predict(observation, meta["payload"] if meta else None)
    return {
        **result,
        "status": decision["prediction_status"],
        "reason": decision["reason"],
        "probability_radiant": decision["probability_radiant"],
        "model_release_id": model.release_id,
        "model_checksum": release["bundle"]["checksum"],
        "model_activated_at": release["occurred_at"].isoformat(),
        "meta_snapshot_id": decision["meta_snapshot_id"],
        "patch_id": patch,
        "patch_source": "calendar_and_match_detail" if detail_patch is not None else "calendar",
    }


def build_imported_match(storage, match_id, raw_bytes):
    """Build a JSON-safe detail card; only the opening roster is passed to the draft model."""
    match, valid_roster, detail_patch = _read_detail(str(match_id), raw_bytes, utcnow())
    match["prediction"] = _estimate(storage, match, valid_roster, detail_patch)
    return match
