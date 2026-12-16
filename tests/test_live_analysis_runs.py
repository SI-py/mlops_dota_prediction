"""Versioned LIVE runs on isolated PG fixtures; never real source/quality evidence."""

import copy
import json
from datetime import timedelta
from pathlib import Path

import pytest
from psycopg.types.json import Jsonb
from test_model_v2 import resign, resign_meta, serving_fixture
from test_storage import db, frame, ingest  # noqa: F401

from dotapulse.contracts import utcnow
from dotapulse.model import ModelBundle
from dotapulse.release import publish_meta

pytestmark = pytest.mark.integration


def state_model():
    return ModelBundle.from_path("artifacts/stage9_state_model.json")


def activate(store, model):
    """Test-only activation under the same production serialization lock."""
    with store.connect() as c:
        c.execute("SELECT pg_advisory_xact_lock(81001)")
        c.execute(
            "INSERT INTO models(release_id,bundle) VALUES(%s,%s) ON CONFLICT DO NOTHING",
            (model.release_id, Jsonb(model.to_dict())),
        )
        return c.execute(
            "UPDATE model_default SET release_id=%s,revision=revision+1,"
            "activated_at=clock_timestamp() WHERE id=1 RETURNING revision",
            (model.release_id,),
        ).fetchone()["revision"]


def events(store):
    with store.connect() as c:
        return [
            r["payload"]
            for r in c.execute(
                "SELECT payload FROM source_observations ORDER BY admitted_at,session_seq"
            ).fetchall()
        ]


def session_row(store, sid):
    with store.connect() as c:
        return c.execute(
            "SELECT * FROM analysis_sessions WHERE analysis_session_id=%s", (sid,)
        ).fetchone()


def count(store, table):
    with store.connect() as c:
        return c.execute("SELECT count(*) n FROM " + table).fetchone()["n"]


def test_old_unknown_hero_draft_gets_new_state_run_on_next_fresh_same_snapshot(db):  # noqa: F811
    store, _fallback = db
    draft, _, meta, _ = serving_fixture()
    calendar_hash = json.loads(Path("artifacts/patch_calendar.json").read_text())["calendar_hash"]
    draft_body = draft.to_dict()
    draft_body["calendar_hash"] = calendar_hash
    draft = ModelBundle.from_dict(resign(draft_body))
    meta["calendar_hash"] = calendar_hash
    publish_meta(store, resign_meta(meta))
    activate(store, draft)
    raw = frame("old-draft-new-state")
    raw["players"][0]["hero_id"] = 155
    ingest(db, [raw])
    old = events(store)[0]
    old_sid = old["analysis_session_id"]
    assert old["model_release_id"] == draft.release_id
    assert store.process_record("versioned", 0, 0, old) == "UNAVAILABLE"
    assert store.session(old_sid)["current_decision"]["reason"] == "unknown_hero"
    old_row = session_row(store, old_sid)
    old_decisions = store.decisions(old_sid)["items"]

    state = state_model()
    revision = activate(store, state)
    assert count(store, "analysis_sessions") == 1  # Activation alone does not replay inputs.
    ingest(db, [raw])  # Identical upstream semantic state still starts the new run.
    new = events(store)[-1]
    sid = new["analysis_session_id"]
    assert sid != old_sid
    assert new["model_release_id"] == state.release_id
    assert new["observation"]["semantic_hash"] == old["observation"]["semantic_hash"]
    assert session_row(store, sid)["activation_revision"] == revision
    assert session_row(store, old_sid) == old_row
    assert store.process_record("versioned", 0, 1, new) == "AVAILABLE"
    assert store.catalog(scope="live_state")[0]["analysis_session_id"] == sid
    assert store.session(sid)["forecast_availability"]["status"] == "current"
    assert store.session(sid)["identity"] == old_row["identity"]
    assert store.session(sid)["analysis_identity"] != old_row["identity"]
    assert store.session(old_sid)["analysis_current"] is False
    assert store.decisions(old_sid)["items"] == old_decisions
    assert session_row(store, old_sid) == old_row
    ingest(db, [raw])
    raw["last_update_time"] += 1
    ingest(db, [raw])
    assert count(store, "analysis_sessions") == count(store, "source_observations") == 2
    assert count(store, "live_analysis_channels") == 1


def test_new_run_mapping_and_first_outbox_event_are_one_transaction(db, monkeypatch):  # noqa: F811
    store, fallback = db
    raw = frame("atomic-new-run")
    ingest(db, [raw])
    old_sid = events(store)[0]["analysis_session_id"]
    activate(store, state_model())
    receipt = store.save_receipt(json.dumps([raw]))
    enqueue = store._enqueue
    monkeypatch.setattr(store, "_enqueue", lambda *a: (_ for _ in ()).throw(RuntimeError("fault")))
    with pytest.raises(RuntimeError, match="fault"):
        store.process_receipts(fallback)
    assert count(store, "analysis_sessions") == count(store, "source_observations") == 1
    assert count(store, "live_analysis_channels") == 0
    with store.connect() as c:
        assert (
            c.execute("SELECT status FROM raw_receipts WHERE id=%s", (receipt,)).fetchone()[
                "status"
            ]
            == "UNNORMALIZED"
        )
    monkeypatch.setattr(store, "_enqueue", enqueue)
    store.process_receipts(fallback)
    sid = events(store)[-1]["analysis_session_id"]
    assert sid != old_sid
    store.process_receipts(fallback)
    ingest(db, [raw])
    assert count(store, "analysis_sessions") == count(store, "source_observations") == 2
    assert count(store, "outbox") == 2


@pytest.mark.parametrize(
    "blocked",
    [
        "STOPPED",
        "QUARANTINED",
        "PAUSED",
        "COMPLETED_CONFIRMED",
        "closed",
        "known_completed",
        "outcome",
    ],
)
def test_new_release_never_reopens_a_globally_blocked_match(db, blocked):  # noqa: F811
    store, _ = db
    raw = frame("blocked-game")
    ingest(db, [raw])
    sid = events(store)[0]["analysis_session_id"]
    with store.connect() as c:
        if blocked == "closed":
            c.execute(
                "UPDATE analysis_sessions SET forecast_closed_at=clock_timestamp() WHERE analysis_session_id=%s",
                (sid,),
            )
        elif blocked == "known_completed":
            c.execute(
                "INSERT INTO known_completed_matches VALUES(%s,clock_timestamp())",
                (raw["match_id"],),
            )
        elif blocked == "outcome":
            c.execute(
                "INSERT INTO match_outcomes(source_match_id,radiant_win,source_hash) VALUES(%s,true,'test')",
                (raw["match_id"],),
            )
        else:
            c.execute(
                "UPDATE analysis_sessions SET status=%s WHERE analysis_session_id=%s",
                (blocked, sid),
            )
    activate(store, state_model())
    ingest(db, [raw])
    another_lobby = copy.deepcopy(raw)
    another_lobby["lobby_id"] = str(int(raw["lobby_id"]) + 1)
    ingest(db, [another_lobby])
    assert count(store, "analysis_sessions") == count(store, "source_observations") == 1
    assert count(store, "live_analysis_channels") == 0


def test_stale_and_pre_activation_receipts_do_not_create_new_state_run(db):  # noqa: F811
    store, fallback = db
    raw = frame("pre-activation")
    ingest(db, [raw])
    store.save_receipt(json.dumps([raw]))
    activate(store, state_model())
    store.process_receipts(fallback)
    assert count(store, "analysis_sessions") == 1
    stale = copy.deepcopy(raw)
    stale["last_update_time"] = int((utcnow() - timedelta(seconds=181)).timestamp())
    ingest(db, [stale])
    assert count(store, "analysis_sessions") == 1
    assert count(store, "live_analysis_channels") == 0
    ingest(db, [raw])
    assert count(store, "analysis_sessions") == 2


def test_capacity_counts_games_not_retained_model_runs(db):  # noqa: F811
    store, _ = db
    raw = [frame("capacity-" + str(i)) for i in range(5)]
    ingest(db, raw)
    activate(store, state_model())
    ingest(db, raw)
    assert count(store, "analysis_sessions") == 10
    assert count(store, "live_analysis_channels") == 5
    assert len({r["source_identity"] for r in store.catalog()}) == 5
    extra = frame("capacity-overflow")
    ingest(db, raw + [extra])
    assert count(store, "analysis_sessions") == 10
    assert sum(r["eligibility_reason"] == "CAPACITY_LIMITED" for r in store.catalog()) == 1


def test_rollback_and_reactivation_keep_old_state_historical_and_use_new_revision(db):  # noqa: F811
    store, fallback = db
    raw = frame("rollback-game")
    ingest(db, [raw])
    legacy_sid = events(store)[0]["analysis_session_id"]
    state = state_model()
    rev1 = activate(store, state)
    ingest(db, [raw])
    first_state = events(store)[-1]
    sid1 = first_state["analysis_session_id"]
    assert store.process_record("rollback", 0, 0, first_state) == "AVAILABLE"
    old_decisions = store.decisions(sid1)["items"]
    activate(store, fallback)
    assert store.catalog()[0]["analysis_session_id"] == legacy_sid
    direct = store.session(sid1)
    assert direct["analysis_current"] is False
    assert direct["forecast_availability"]["reason"] == "analysis_superseded"
    assert direct["last_available_prediction"] is not None
    old_row = session_row(store, sid1)
    raw["last_update_time"] += 1
    ingest(db, [raw])
    assert session_row(store, sid1) == old_row
    rev2 = activate(store, state)
    assert rev2 > rev1
    assert store.catalog()[0]["analysis_session_id"] == legacy_sid
    ingest(db, [raw])
    second_state = events(store)[-1]
    sid2 = second_state["analysis_session_id"]
    assert sid2 not in (sid1, legacy_sid)
    assert session_row(store, sid2)["activation_revision"] == rev2
    assert store.catalog()[0]["analysis_session_id"] == sid2
    assert store.session(sid1)["forecast_availability"]["reason"] == "analysis_superseded"
    assert store.decisions(sid1)["items"] == old_decisions
    assert store.process_record("rollback", 0, 1, second_state) == "AVAILABLE"
    assert store.session(sid2)["forecast_availability"]["status"] == "current"
    # Confirming a real outcome closes every retained LIVE run for this match.
    assert store.finalize_outcome(
        raw["match_id"], {"match_id": raw["match_id"], "radiant_win": True, "duration": 3000}
    )
    with store.connect() as c:
        rows = c.execute(
            "SELECT forecast_closed_at FROM analysis_sessions WHERE source_match_id=%s",
            (raw["match_id"],),
        ).fetchall()
    assert len(rows) == 3 and all(r["forecast_closed_at"] for r in rows)
    activate(store, state)
    ingest(db, [raw])
    assert count(store, "analysis_sessions") == 3


def test_current_binding_fallback_does_not_create_state_run(db, monkeypatch):  # noqa: F811
    store, fallback = db
    raw = frame("fallback-game")
    ingest(db, [raw])
    activate(store, state_model())
    monkeypatch.setattr(
        store,
        "_binding_choice",
        lambda *a: (fallback, None, None, utcnow(), "FALLBACK_UNKNOWN_PATCH"),
    )
    ingest(db, [raw])
    assert count(store, "analysis_sessions") == 1
    assert count(store, "live_analysis_channels") == 0


def test_invalid_first_scores_do_not_open_state_run(db):  # noqa: F811
    store, _ = db
    activate(store, state_model())
    raw = frame("bad-score")
    raw["radiant_score"] = None
    ingest(db, [raw])
    assert count(store, "analysis_sessions") == count(store, "live_analysis_channels") == 0


def test_synthetic_sessions_remain_pinned_without_live_mapping(db):  # noqa: F811
    store, fallback = db
    job = store.create_demo("versioned-synthetic")
    store.demo_tick(fallback)
    old = events(store)[0]
    activate(store, state_model())
    with store.connect() as c:
        c.execute("UPDATE demo_jobs SET due_at=clock_timestamp() WHERE id=%s", (job["id"],))
    store.demo_tick(fallback)
    assert {e["analysis_session_id"] for e in events(store)} == {old["analysis_session_id"]}
    assert {e["model_release_id"] for e in events(store)} == {fallback.release_id}
    assert count(store, "live_analysis_channels") == 0


@pytest.mark.parametrize("problem", ["future", "conflict", "regression", "roster"])
def test_source_quality_guards_precede_new_run_mapping(db, problem):  # noqa: F811
    store, _ = db
    raw = frame("source-guard")
    raw["game_time"] = 600
    ingest(db, [raw])
    activate(store, state_model())
    bad = copy.deepcopy(raw)
    if problem == "future":
        bad["last_update_time"] += 3600
    elif problem == "conflict":
        bad["radiant_score"] += 1
    elif problem == "regression":
        bad["last_update_time"] += 1
        bad["game_time"] = 500
    else:
        bad["players"].pop()
    ingest(db, [bad])
    assert count(store, "analysis_sessions") == 1
    assert count(store, "live_analysis_channels") == 0


def test_unsupported_ranked_games_cannot_fill_state_tracking_slots(db):  # noqa: F811
    store, _fallback = db
    activate(store, state_model())
    late = [{**frame(f"late-{i}"), "game_time": 2401, "lobby_id": str(i+1)} for i in range(6)]
    good = {**frame("quota-good"), "lobby_id": "9", "game_time": 1800}
    ingest(db, [*late, good])
    assert count(store, "analysis_sessions") == 1
    assert {row["source_match_id"] for row in store.sessions()} == {str(good["match_id"])}
    assert store.system_status()["live_tracking"]["active_matches"] == 1
    good.update(game_time=2401, last_update_time=good["last_update_time"]+1)
    ingest(db, [*late, good])
    assert store.system_status()["live_tracking"]["active_matches"] == 0
    assert count(store, "source_observations") == 2  # Final unavailable decision is auditable.
    good.update(game_time=2500, last_update_time=good["last_update_time"]+1)
    ingest(db, [*late, good])
    assert count(store, "source_observations") == 2


def test_coarse_live_timestamp_accepts_a_later_observed_game_tick(db):  # noqa: F811
    store, _ = db
    activate(store, state_model())
    first = frame("rounded-timestamp")
    first.update(
        last_update_time=int(utcnow().timestamp()) // 100 * 100,
        game_time=1269,
        radiant_score=34,
        dire_score=17,
    )
    ingest(db, [first])
    later = {**first, "game_time": 1329, "radiant_score": 36, "dire_score": 18}
    ingest(db, [later])
    ingest(db, [later])
    recorded = events(store)
    assert len(recorded) == 2
    for i, event in enumerate(recorded):
        assert store.process_record("rounded", 0, i, event) == "AVAILABLE"
    current = store.session(recorded[1]["analysis_session_id"])
    decisions = store.decisions(current["analysis_session_id"])["items"]
    assert current["forecast_availability"]["status"] == "current"
    assert decisions[0]["source_updated_at"] == decisions[1]["source_updated_at"]
    assert [row["game_time_s"] for row in decisions] == [1269, 1329]
    assert decisions[0]["probability_radiant"] != decisions[1]["probability_radiant"]


@pytest.mark.parametrize(
    "kind", ["changed_roster", "decreasing_score", "big_clock_jump", "same_receipt", "precise"]
)
def test_coarse_live_timestamp_keeps_ambiguous_states_in_quarantine(db, kind):  # noqa: F811
    store, _ = db
    first = frame("ambiguous-clock")
    stamp = (
        int(utcnow().timestamp()) // 100 * 100 - 1
        if kind == "precise"
        else int(utcnow().timestamp()) // 100 * 100
    )
    first.update(last_update_time=stamp, game_time=200, radiant_score=5, dire_score=3)
    second = {**first, "game_time": 260, "radiant_score": 6}
    if kind == "changed_roster":
        second["players"] = copy.deepcopy(first["players"])
        second["players"][0]["hero_id"] = 155
    if kind == "decreasing_score":
        second["dire_score"] = 2
    if kind == "big_clock_jump":
        second["game_time"] = 800
    if kind == "same_receipt":
        ingest(db, [first, second])
    else:
        ingest(db, [first])
        ingest(db, [second])
    assert len(events(store)) == 1
    assert store.catalog()[0]["eligibility_reason"] == "SOURCE_CONFLICT"
