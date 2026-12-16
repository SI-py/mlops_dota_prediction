"""Binding-time selection: trusted immutable model/meta, conservative patch routing."""

import json
from pathlib import Path

from .contracts import parse_time, utcnow
from .live_state import supports_live_cohort
from .model import ModelBundle


def patch_for_observation(observation, calendar):
    start = parse_time(observation["source_updated_at"]).timestamp() - max(
        0, observation["game_time_s"]
    )
    patches = sorted(calendar.get("patches", []), key=lambda p: p["start_time"])
    # Declared uncertainty band handles short pauses/delay; this is a calendar bucket, not server build.
    if any(abs(start - p["start_time"]) <= 21600 for p in patches):
        return None
    eligible = [p for p in patches if p["start_time"] <= start]
    return eligible[-1]["patch_id"] if eligible else None


def choose_binding(c, observation, fallback, calendar_path, mode):
    now = utcnow()
    row = c.execute(
        "SELECT m.bundle FROM model_default d JOIN models m USING(release_id) WHERE d.id=1"
    ).fetchone()
    model = ModelBundle.from_dict(row["bundle"]) if row else fallback
    if model.model_kind == "cohort_prior_no_meta_v1":
        return model, None, None, now, "NO_META_PRIOR"
    calendar = json.loads(Path(calendar_path).read_text())
    quality = observation.get("quality", {})
    if mode == "SYNTHETIC_DEMO" and quality.get("patch_resolution") == "synthetic_fixture":
        patch = quality["fixture_patch_id"]
    else:
        patch = patch_for_observation(observation, calendar)
    if patch is None or calendar["calendar_hash"] != model.payload["calendar_hash"]:
        return fallback, None, None, now, "FALLBACK_UNKNOWN_PATCH"
    pilot_patch = model.payload.get("experimental_release", {}).get("patch_id")
    if pilot_patch is not None and pilot_patch != patch:
        return fallback, None, patch, now, "FALLBACK_UNSUPPORTED_MODEL_PATCH"
    if observation["game_time_s"] > model.payload.get("supported_clock_s", [0, 2400])[1]:
        return fallback, None, patch, now, "FALLBACK_UNSUPPORTED_CLOCK"
    if model.model_kind == "live_score_logistic_v1":
        data = observation.get("data", {})
        if not supports_live_cohort(model.payload, data):
            return fallback, None, patch, now, "FALLBACK_UNSUPPORTED_COHORT"
        return model, None, patch, now, "LIVE_STATE_NO_META_V1"
    meta = c.execute(
        """SELECT snapshot_id,payload FROM meta_snapshots
        WHERE patch_id=%s AND published_at<=%s AND cutoff<=%s
        AND payload->>'calendar_hash'=%s AND payload->>'availability_mode'='actual'
        ORDER BY cutoff DESC,published_at DESC LIMIT 1""",
        (patch, now, now, calendar["calendar_hash"]),
    ).fetchone()
    if meta is None:
        return fallback, None, patch, now, "FALLBACK_META_UNAVAILABLE"
    return model, meta["snapshot_id"], patch, now, "META_AS_OF_BINDING_V1"
