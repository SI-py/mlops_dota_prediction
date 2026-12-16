"""An empty or unusable evidence subset must never acquire a PASS gate."""

import hashlib
import importlib.util
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

from dotapulse.audit import atomic_json
from dotapulse.contracts import canonical_hash


@pytest.mark.parametrize(
    "mode,scores,expected",
    [
        (1, (0, 0), "UNVERIFIED"),
        (22, (None, None), "UNVERIFIED"),
        (22, (0, 0), "PASS"),
    ],
)
def test_report_gates_require_actual_support(tmp_path, monkeypatch, mode, scores, expected):
    target = tmp_path / "result.json"
    dataset = tmp_path / "dataset.json"
    folder = tmp_path / "receipts"
    historical = [
        {
            "match_id": "900",
            "start_time": 100,
            "radiant_heroes": list(range(1, 6)),
            "dire_heroes": list(range(6, 11)),
        }
    ]
    atomic_json(dataset, historical)
    plan = {"historical_input_hash": canonical_hash(historical), "requests": []}
    plan["checksum"] = canonical_hash(plan)
    atomic_json(folder / "probe_plan.json", plan)
    received = datetime(2026, 12, 9, 12, tzinfo=UTC)
    raw = [
        {
            "lobby_id": "111",
            "match_id": "123",
            "game_mode": mode,
            "lobby_type": 7,
            "game_time": 600,
            "last_update_time": received.timestamp(),
            "radiant_score": scores[0],
            "dire_score": scores[1],
            "radiant_lead": 0,
            "players": [
                {"hero_id": i + 1, "team": i // 5, "team_slot": i % 5 + 1} for i in range(10)
            ],
        }
    ]
    raw_path = folder / "raw.json"
    atomic_json(raw_path, raw)
    atomic_json(
        folder / "live_manifest.json",
        [
            {
                "endpoint": "live",
                "source_mode": "LIVE_POLL",
                "received_at": received.isoformat(),
                "raw_file": "raw.json",
                "sha256": hashlib.sha256(raw_path.read_bytes()).hexdigest(),
            }
        ],
    )
    atomic_json(folder / "detail_manifest.json", [])
    atomic_json(folder / "probe_summary.json", {"attempts": 0})
    script = Path(__file__).resolve().parents[1] / "scripts" / "audit_live_features.py"
    spec = importlib.util.spec_from_file_location("live_feature_report_script", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(script),
            "--directory",
            str(folder),
            "--dataset",
            str(dataset),
            "--output",
            str(target),
        ],
    )
    module.main()
    result = json.loads(target.read_text())
    assert result["feature_gates"]["draft_sides"]["status"] == "UNVERIFIED"
    assert result["feature_gates"]["own_archived_live_scores"]["status"] == expected
    assert result["status"] == "AUDIT_COMPLETE_STATE_MODEL_TRAINING_BLOCKED"
    assert result["model_trained"] is False
