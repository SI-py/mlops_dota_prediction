import hashlib
import json

import pytest

from dotapulse.data_profile import profile_matches, profile_receipts


def card(match_id=1, **changes):
    return {
        "match_id": match_id,
        "start_time": 1700000000,
        "duration": 2000,
        "game_mode": 22,
        "lobby_type": 7,
        "radiant_win": True,
        "radiant_team": [1, 2, 3, 4, 5],
        "dire_team": [6, 7, 8, 9, 10],
        "avg_rank_tier": 51,
        "num_rank_tier": 2,
        **changes,
    }


def receipts(tmp_path, cards):
    raw = json.dumps(cards).encode()
    digest = hashlib.sha256(raw).hexdigest()
    (tmp_path / "raw.json").write_bytes(raw)
    (tmp_path / "manifest.json").write_text(
        json.dumps(
            [
                {
                    "endpoint": "publicMatches",
                    "sha256": digest,
                    "raw_file": "raw.json",
                    "anchor": 100,
                },
                {"endpoint": "publicMatches", "error": "network_failure"},
            ]
        )
    )


def test_receipt_audit_distinguishes_duplicates_revisions_and_rejections(tmp_path):
    receipts(tmp_path, [card(), card(), card(radiant_win=False), card(2, lobby_type=0)])
    result = profile_receipts(tmp_path)
    assert result["raw_rows"] == 4
    assert result["eligible"]["matches"] == 1
    assert result["conflicting_duplicate_matches"] == 1
    assert result["rejections"] == {"duplicate_match_id": 2, "unsupported_cohort": 1}
    assert result["eligible_rank_players"] == {"2": 1}
    assert result["failed_or_interrupted_receipts"] == 1
    assert result["eligible"]["radiant_wins"] == 0


def test_receipt_audit_verifies_raw_checksum(tmp_path):
    receipts(tmp_path, [card()])
    (tmp_path / "raw.json").write_text("[]")
    with pytest.raises(ValueError, match="raw checksum"):
        profile_receipts(tmp_path)


def test_temporal_coverage_counts_buckets_not_enclosing_span():
    rows = [
        {
            "match_id": str(i),
            "start_time": 1700000000 + offset,
            "radiant_heroes": [1, 2, 3, 4, 5],
            "dire_heroes": [6, 7, 8, 9, 10],
            "radiant_win": True,
        }
        for i, offset in enumerate([0, 1, 3 * 86400])
    ]
    result = profile_matches(rows)
    assert result["observed_days"] == 2
    assert result["calendar_days_inclusive"] == 4
    assert result["occupied_utc_hour_buckets"] == 2
    assert result["actual_availability_fields_present"] == 0


def test_explorer_profile_only_counts_audited_receipts(tmp_path):
    raw = json.dumps(
        {"rows": [card(match_id="1", start_time="1700000000", duration="2000")], "err": None}
    ).encode()
    digest = hashlib.sha256(raw).hexdigest()
    (tmp_path / "raw.json").write_bytes(raw)
    entry = {
        "endpoint": "explorer",
        "sha256": digest,
        "raw_file": "raw.json",
        "success": True,
        "day": "2023-11-14",
    }
    (tmp_path / "manifest.json").write_text(json.dumps([entry]))
    assert profile_receipts(tmp_path)["eligible"]["matches"] == 1
    entry["success"] = False
    (tmp_path / "manifest.json").write_text(json.dumps([entry]))
    report = profile_receipts(tmp_path)
    assert report["eligible"]["matches"] == 0
    assert report["rejections"] == {"unaudited_explorer_row": 1}
