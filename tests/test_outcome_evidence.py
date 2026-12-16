"""Completion evidence DQ plus isolated PostgreSQL durability and authority tests."""

# ruff: noqa: F811

import hashlib
import json
from datetime import timedelta

import psycopg
import pytest
from test_storage import count, db  # noqa: F401

from dotapulse.contracts import canonical_hash, utcnow
from dotapulse.outcome_evidence import normalize_outcome


def detail(**updates):
    return {
        "match_id": 123,
        "radiant_win": True,
        "duration": 2000,
        "start_time": 1700000000,
        "game_mode": 22,
        "lobby_type": 7,
        "players": [
            {"hero_id": i + 1, "player_slot": slot, "account_id": 999, "personaname": "private"}
            for i, slot in enumerate([0, 1, 2, 3, 4, 128, 129, 130, 131, 132])
        ],
        **updates,
    }


@pytest.mark.parametrize("duration", [True, False, 0, -1, 1.5, "2000", None, 2**31])
def test_duration_requires_positive_strict_integer(duration):
    assert normalize_outcome(123, detail(duration=duration)) is None


@pytest.mark.parametrize("updates", [{"match_id": True}, {"match_id": 124}, {"radiant_win": 1}])
def test_identity_and_winner_are_strict(updates):
    assert normalize_outcome(123, detail(**updates)) is None


def test_safe_roster_and_optional_fields():
    result = normalize_outcome("123", detail())
    assert result["roster"][5] == {"hero_id": 6, "player_slot": 128, "team": 1, "team_slot": 1}
    assert "private" not in json.dumps(result) and "account_id" not in json.dumps(result)
    malformed = normalize_outcome(123, detail(start_time=True, game_mode="22", lobby_type=False))
    assert all(malformed[key] is None for key in ("start_time", "game_mode", "lobby_type"))


@pytest.mark.parametrize("mutation", ["missing", "duplicate_slot", "duplicate_hero", "bool_hero"])
def test_incomplete_or_invalid_roster_is_unknown(mutation):
    value = detail()
    if mutation == "missing":
        value["players"].pop()
    elif mutation == "duplicate_slot":
        value["players"][1]["player_slot"] = 0
    elif mutation == "duplicate_hero":
        value["players"][1]["hero_id"] = 1
    else:
        value["players"][1]["hero_id"] = True
    assert normalize_outcome(123, value)["roster"] is None


@pytest.mark.integration
@pytest.mark.parametrize(
    "body",
    [
        b"{bad",
        b"\xff",
        b'{"match_id":123,"radiant_win":true,"duration":true}',
        b'{"match_id":123,"match_id":124}',
        b'{"number":1e999}',
    ],
)
def test_malformed_raw_is_committed_before_validation(db, body):
    store, _ = db
    assert store.finalize_outcome(123, raw_body=body) is False
    assert count(store, "outcome_evidence_revisions") == 0
    assert count(store, "match_outcomes") == 0
    with store.connect() as c:
        row = c.execute("SELECT * FROM outcome_raw_receipts").fetchone()
    assert bytes(row["raw_body"]) == body
    assert row["raw_sha256"] == hashlib.sha256(body).hexdigest()


@pytest.mark.integration
def test_repeated_evidence_is_immutable_and_available_only_now(db):
    store, _ = db
    body = json.dumps(detail()).encode()
    previous_observation = utcnow() - timedelta(days=10)
    before = utcnow()
    first = store.capture_outcome(123, body, observed_at=previous_observation)
    second = store.capture_outcome(123, body)
    assert first["evidence_id"] != second["evidence_id"]
    assert first["available_at"] >= before
    assert first["observed_at"] == previous_observation
    assert first["source_hash"] == canonical_hash(detail())
    assert count(store, "outcome_raw_receipts") == 2
    for table in ("outcome_raw_receipts", "outcome_evidence_revisions"):
        with pytest.raises(psycopg.errors.RaiseException), store.connect() as c:
            c.execute("DELETE FROM " + table)
    with store.connect() as c:
        assert not c.execute(
            "SELECT has_table_privilege('pulse_scorer', 'outcome_raw_receipts', 'SELECT') AS permitted"
        ).fetchone()["permitted"]
        assert not c.execute(
            "SELECT has_table_privilege('pulse_scorer', 'outcome_evidence_revisions', 'SELECT') AS permitted"
        ).fetchone()["permitted"]


@pytest.mark.integration
def test_conflicting_detail_does_not_override_canonical_batch_authority(db):
    store, _ = db
    assert store.finalize_outcome(123, raw_body=json.dumps(detail()).encode())
    assert not store.finalize_outcome(123, raw_body=json.dumps(detail(radiant_win=False)).encode())
    assert count(store, "outcome_evidence_revisions") == 2
    with store.connect() as c:
        assert c.execute("SELECT radiant_win FROM match_outcomes").fetchone()["radiant_win"]
        store.record_batch_outcome(c, {"match_id": 123, "radiant_win": False}, "a" * 64)
    with store.connect() as c:
        assert not c.execute("SELECT radiant_win FROM match_outcomes").fetchone()["radiant_win"]
        assert c.execute("SELECT count(*) AS n FROM match_outcome_revisions").fetchone()["n"] == 2


@pytest.mark.integration
def test_legacy_dict_confirmation_does_not_fabricate_raw_evidence(db):
    store, _ = db
    assert store.finalize_outcome(123, detail())
    assert count(store, "outcome_raw_receipts") == 0
    assert count(store, "outcome_evidence_revisions") == 0


def test_oversized_raw_rejected_before_database_access():
    from dotapulse.outcome_evidence import capture_outcome

    with pytest.raises(ValueError, match="SOURCE_BODY_TOO_LARGE"):
        capture_outcome(None, 123, b" " * 2_000_001)


@pytest.mark.parametrize(
    "observed_at", [utcnow() + timedelta(days=1), utcnow().replace(tzinfo=None), 0]
)
def test_invalid_acquisition_timestamp_rejected_before_database_access(observed_at):
    from dotapulse.outcome_evidence import capture_outcome

    with pytest.raises(ValueError, match="observed_at"):
        capture_outcome(None, 123, b"{}", observed_at=observed_at)


@pytest.mark.integration
def test_confirmed_ledger_is_idempotent_and_rejects_conflict(db):
    store, _ = db
    before = utcnow()
    assert store.finalize_outcome(123, detail())
    assert store.finalize_outcome(123, detail(duration=2100))
    assert not store.finalize_outcome(123, detail(radiant_win=False))
    with store.connect() as c:
        current = c.execute("SELECT * FROM match_outcomes").fetchone()
        revisions = c.execute("SELECT * FROM match_outcome_revisions").fetchall()
    assert len(revisions) == 1
    assert revisions[0]["source_hash"] == canonical_hash(detail())
    assert revisions[0]["radiant_win"] is True
    assert revisions[0]["available_at"] == current["available_at"] >= before


@pytest.mark.integration
def test_legacy_canonical_ledger_keeps_original_availability(db):
    store, _ = db
    original_time = utcnow() - timedelta(days=30)
    with store.connect() as c:
        c.execute(
            "INSERT INTO match_outcomes(source_match_id,radiant_win,source_hash,available_at) VALUES(%s,%s,%s,%s)",
            ("123", True, "b" * 64, original_time),
        )
    assert store.finalize_outcome(123, detail())
    with store.connect() as c:
        revision = c.execute("SELECT * FROM match_outcome_revisions").fetchone()
    assert revision["source_hash"] == "b" * 64
    assert revision["available_at"] == original_time
