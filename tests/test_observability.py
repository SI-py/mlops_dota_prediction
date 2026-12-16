"""Pure telemetry contracts: no PostgreSQL or provider access."""

import pytest
from fastapi.testclient import TestClient

from dotapulse.api import create_app
from dotapulse.observability import Exposition, RequestMetrics, sanitize_alerts, scrape


def test_histogram_cumulative_exposition():
    out = Exposition()
    out.histogram(
        "score_probability",
        {"n": 3, "total": 1.6, "b0": 1, "b1": 3},
        (0.5, 1),
        {"source_mode": "LIVE_POLL"},
    )
    text = out.render()
    assert "# TYPE dotapulse_score_probability histogram" in text
    assert 'le="0.5",source_mode="LIVE_POLL"} 1' in text
    assert 'le="+Inf",source_mode="LIVE_POLL"} 3' in text
    assert "# TYPE dotapulse_score_probability_bucket" not in text


def test_database_failure_omits_truth_gauges():
    class Broken:
        def connect(self):
            raise RuntimeError("credential must never appear")

    text = scrape(Broken())
    assert "dotapulse_postgres_up 0" in text
    assert "credential" not in text
    assert "outbox_pending" not in text
    with TestClient(create_app(Broken())) as client:
        response = client.get("/metrics")
        assert response.status_code == 200
        assert "version=0.0.4" in response.headers["content-type"]


def test_route_labels_never_contain_ids():
    class Fake:
        def session(self, session_id):
            return None

    with TestClient(create_app(Fake())) as client:
        client.get("/v1/analysis-sessions/secret-id")
        client.get("/random-secret")
        text = client.get("/metrics").text
    assert 'route="/v1/analysis-sessions/{session_id}"' in text
    assert 'route="unmatched"' in text
    assert "secret" not in text
    assert "dotapulse_api_request_duration_seconds_count" in text


def test_alerts_discard_all_free_text_and_deduplicate():
    alert = {
        "fingerprint": "AABBCCDD",
        "status": "firing",
        "startsAt": "2026-12-10T00:00:00Z",
        "annotations": {"private": "secret"},
        "labels": {"match_id": "123"},
    }
    assert sanitize_alerts({"alerts": [alert, alert]}) == [
        ("aabbccdd", "firing", "2026-12-10T00:00:00+00:00", "OTHER")
    ]
    for payload in (
        {},
        {"alerts": []},
        {"alerts": [{"fingerprint": "secret", "status": "firing"}]},
        {"alerts": [dict(alert, status="other")]},
        {"alerts": [alert] * 101},
    ):
        with pytest.raises(ValueError):
            sanitize_alerts(payload)


def test_webhook_auth_size_and_validation(monkeypatch):
    monkeypatch.setenv("DOTAPULSE_ALERT_WEBHOOK_TOKEN", "local-test-token")
    with TestClient(create_app(object())) as client:
        assert client.post("/internal/alerts/grafana", json={}).status_code == 401
        headers = {"Authorization": "Bearer local-test-token"}
        assert client.post("/internal/alerts/grafana", json={}, headers=headers).status_code == 422
        assert (
            client.post(
                "/internal/alerts/grafana", content="x" * 65537, headers=headers
            ).status_code
            == 413
        )
    monkeypatch.delenv("DOTAPULSE_ALERT_WEBHOOK_TOKEN")
    with TestClient(create_app(object())) as client:
        assert client.post("/internal/alerts/grafana", json={}).status_code == 503


def test_request_metrics_exact_buckets():
    metrics = RequestMetrics()
    metrics.observe("/livez", 200, 0.1)
    metrics.observe("/livez", 200, 0.2)
    text = metrics.render()
    assert 'dotapulse_api_requests_total{route="/livez",status="2xx"} 2' in text
    assert 'le="0.1",route="/livez",status="2xx"} 1' in text


def test_durable_receipt_insert_contract(monkeypatch):
    from dotapulse.observability import store_alerts

    class Connection:
        def __init__(self):
            self.keys = set()
            self.result = None

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, query, parameters=None):
            if parameters is not None:
                assert "ON CONFLICT(fingerprint,state,starts_at) DO NOTHING" in query
                self.result = None if parameters in self.keys else {"id": 1}
                self.keys.add(parameters)
            return self

        def fetchone(self):
            return self.result

    class Storage:
        def __init__(self):
            self.connection = Connection()

        def connect(self):
            return self.connection

    storage = Storage()
    assert (
        store_alerts(storage, [("aabbccdd", "firing", "2026-12-10T00:00:00+00:00", "OTHER")])[
            "inserted"
        ]
        == 1
    )
    assert (
        store_alerts(storage, [("aabbccdd", "firing", "2026-12-10T00:00:00+00:00", "OTHER")])[
            "duplicates"
        ]
        == 1
    )
    assert (
        store_alerts(storage, [("aabbccdd", "resolved", "2026-12-10T00:00:00+00:00", "OTHER")])[
            "inserted"
        ]
        == 1
    )
    monkeypatch.setenv("DOTAPULSE_ALERT_WEBHOOK_TOKEN", "test-local")
    with TestClient(create_app(storage)) as client:
        response = client.post(
            "/internal/alerts/grafana",
            headers={"Authorization": "Bearer test-local"},
            json={
                "alerts": [
                    {
                        "fingerprint": "aabbccdd",
                        "status": "resolved",
                        "startsAt": "2026-12-10T00:00:00Z",
                        "annotations": {"secret": "discard"},
                    }
                ]
            },
        )
        assert response.status_code == 200
        assert response.json() == {"received": 1, "inserted": 0, "duplicates": 1}


def test_episode_timezone_normalization_and_refiring():
    first = {
        "fingerprint": "aabbccdd",
        "status": "firing",
        "startsAt": "2026-12-10T03:00:00+03:00",
        "labels": {"alertname": "DotaPulseInferenceUnavailable"},
    }
    same = dict(first, startsAt="2026-12-10T00:00:00Z")
    assert len(sanitize_alerts({"alerts": [first, same]})) == 1
    later = dict(first, startsAt="2026-12-10T00:05:00Z")
    assert len(sanitize_alerts({"alerts": [first, later]})) == 2
    for timestamp in (None, "2026-12-10T00:00:00", "invalid"):
        with pytest.raises(ValueError):
            sanitize_alerts({"alerts": [dict(first, startsAt=timestamp)]})


def test_current_age_distribution_is_gauge():
    output = Exposition()
    output.source_age({"n": 1, "total": 50, "b0": 1}, (60,))
    text = output.render()
    assert "# TYPE dotapulse_live_source_age_matches gauge" in text
    assert 'dotapulse_live_source_age_matches{max_age_seconds="60"} 1' in text
    assert 'dotapulse_live_source_age_matches{max_age_seconds="+Inf"} 1' in text
    assert "dotapulse_live_source_age_sum_seconds 50" in text
    assert "_bucket" not in text
    assert "histogram" not in text


@pytest.fixture
def monitoring_db():
    # Reuse the isolated pulse_test fixture; parent runs integration tests serially.
    from test_storage import db

    return db.__wrapped__()


@pytest.mark.integration
def test_pg_metrics_empty_and_actual_decision_join(monitoring_db):
    from test_storage import frame, ingest

    from dotapulse.observability import database_metrics

    store, _ = monitoring_db
    text = database_metrics(store).render()
    assert "dotapulse_postgres_up 1" in text
    assert "dotapulse_batch_initialized 0" in text
    assert "dotapulse_batch_pending_revisions" not in text
    assert 'dotapulse_active_model_info{model_kind="prior"} 1' in text
    assert 'role="steam_collector"' not in text
    store.heartbeat("steam_collector", last_success="2026-01-01T00:00:00+00:00")
    text = database_metrics(store).render()
    assert 'dotapulse_worker_healthy{role="steam_collector"} 1' in text
    assert 'dotapulse_live_source_last_success_timestamp_seconds{provider="steam"} 1767225600' in text
    event = ingest(monitoring_db, [frame()])[0]["payload"]
    text = database_metrics(store).render()
    assert 'dotapulse_inference_pending{source_mode="LIVE_POLL"} 1' in text
    store.process_record("metrics-test", 0, 0, event)
    text = database_metrics(store).render()
    assert 'dotapulse_inference_pending{source_mode="LIVE_POLL"} 0' in text
    assert (
        'dotapulse_inference_admission_to_inferred_seconds_count{source_mode="LIVE_POLL"} 1' in text
    )
    with store.connect() as c:
        c.execute("UPDATE source_observations SET admitted_at=NULL")
    text = database_metrics(store).render()
    assert 'dotapulse_inference_legacy_decisions{source_mode="LIVE_POLL"} 1' in text
    assert (
        'dotapulse_inference_admission_to_inferred_seconds_count{source_mode="LIVE_POLL"} 0' in text
    )


@pytest.mark.integration
def test_pg_alert_episode_dedup_immutable_and_scorer_denied(monitoring_db):
    import psycopg

    from dotapulse.observability import store_alerts

    store, bundle = monitoring_db

    def receipt(state, starts_at):
        return sanitize_alerts(
            {"alerts": [{"fingerprint": "aabbccdd", "status": state, "startsAt": starts_at}]}
        )

    first = receipt("firing", "2026-12-10T00:00:00Z")
    assert store_alerts(store, first)["inserted"] == 1
    assert store_alerts(store, first)["duplicates"] == 1
    assert store_alerts(store, receipt("resolved", "2026-12-10T00:00:00Z"))["inserted"] == 1
    assert store_alerts(store, receipt("firing", "2026-12-10T00:05:00Z"))["inserted"] == 1
    store.initialize(bundle)  # Migration rerun preserves receipts and episode uniqueness.
    with store.connect() as c:
        assert c.execute("SELECT count(*) n FROM alert_receipts").fetchone()["n"] == 3
    with pytest.raises(psycopg.errors.RaiseException), store.connect() as c:
        c.execute("UPDATE alert_receipts SET state='resolved'")
    with pytest.raises(psycopg.errors.InsufficientPrivilege), store.connect() as c:
        c.execute("SET LOCAL ROLE pulse_scorer")
        c.execute("SELECT * FROM alert_receipts")
    with pytest.raises(psycopg.errors.InsufficientPrivilege), store.connect() as c:
        c.execute("SET LOCAL ROLE pulse_scorer")
        c.execute("SELECT * FROM match_outcomes")
