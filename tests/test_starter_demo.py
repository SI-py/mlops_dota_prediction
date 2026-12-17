import pytest
from test_storage import empty_database

from dotapulse.storage import OBSERVATIONS
from dotapulse.synthetic import STARTER_SCORES


@pytest.mark.integration
def test_starter_uses_the_observation_pipeline_once_and_stays_out_of_live():
    store, fallback = empty_database()
    store.initialize(fallback, install_reviewed_release=True)
    store.initialize(fallback, install_reviewed_release=True)
    starter = store.system_status()["starter_demo"]
    assert starter["source_mode"] == "SYNTHETIC_DEMO"
    sid = starter["analysis_session_id"]
    assert store.session(sid)["next_seq"] == 2
    for offset, score in enumerate(STARTER_SCORES):
        if offset:
            with store.connect() as c:
                c.execute("UPDATE demo_jobs SET due_at=now()")
            store.demo_tick(fallback)
        with store.connect() as c:
            event = c.execute(
                """SELECT payload FROM outbox WHERE topic=%s AND event_key=%s
                AND (payload->>'session_seq')::int=%s""", (OBSERVATIONS, sid, offset + 1),
            ).fetchone()["payload"]
        obs = event["observation"]
        assert obs["source_mode"] == "SYNTHETIC_DEMO"
        assert obs["quality"]["patch_resolution"] == "synthetic_fixture"
        assert (obs["data"]["radiant_score"], obs["data"]["dire_score"]) == score
        assert store.process_record(OBSERVATIONS, 0, offset, event) == "AVAILABLE"
    with store.connect() as c:
        c.execute("UPDATE demo_jobs SET due_at=now()")
    store.demo_tick(fallback)
    store.initialize(fallback, install_reviewed_release=True)
    store.demo_tick(fallback)
    assert store.session(sid)["status"] == "COMPLETED"
    history = store.decisions(sid)["items"]
    assert len(history) == len(STARTER_SCORES)
    assert history[0]["probability_radiant"] == 0.5
    assert history[4]["probability_radiant"] == pytest.approx(0.2638014381)
    assert history[-1]["probability_radiant"] == pytest.approx(0.8190423231)
    assert len({decision["probability_radiant"] for decision in history}) > 2
    assert len(store.sessions(source_mode="SYNTHETIC_DEMO")) == 1
    assert store.sessions(source_mode="LIVE_POLL") == []
    assert store.catalog() == []
    assert store.system_status()["live_tracking"]["active_matches"] == 0
