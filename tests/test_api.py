"""HTTP contract tests: no network or database required."""

import pytest
from fastapi.testclient import TestClient

from dotapulse.api import create_app


class FakeStorage:
    def __init__(self):
        self.online = True
        self.created = {}
        self.requests = []

    def ping(self):
        return self.online

    def system_status(self):
        return {"source_status": "unavailable", "capabilities": {"synthetic_demo": True}}

    def catalog_coverage(self):
        return {"status": "unavailable"}

    def catalog(self, cohort="all", scope="all"):
        return [{"source_match_id": i} for i in range(3)]

    def sessions(self, source_mode=None):
        items = [
            {"analysis_session_id": "live", "source_mode": "LIVE_POLL"},
            {"analysis_session_id": "demo", "source_mode": "SYNTHETIC_DEMO"},
        ]
        return [item for item in items if source_mode is None or item["source_mode"] == source_mode]

    def session(self, session_id):
        return next(
            (item for item in self.sessions() if item["analysis_session_id"] == session_id), None
        )

    def decisions(self, session_id, after_sequence=0, limit=200):
        self.requests.append((session_id, after_sequence, limit))
        return {
            "items": [],
            "next_cursor": 5,
            "current_decision": {
                "session_seq": 5,
                "probability_radiant": None,
                "reason": "STALE_SOURCE",
            },
            "last_available_prediction": {"session_seq": 4, "probability_radiant": 0.53},
            "source_age_s": 200,
        }

    def create_demo(self, idempotency_key):
        if idempotency_key not in self.created:
            self.created[idempotency_key] = {
                "analysis_session_id": f"demo-{len(self.created)}",
                "source_mode": "SYNTHETIC_DEMO",
            }
        return self.created[idempotency_key]


@pytest.fixture
def pair():
    storage = FakeStorage()
    return TestClient(create_app(storage), raise_server_exceptions=False), storage


def test_liveness_independent_of_readiness(pair):
    client, storage = pair
    assert client.get("/readyz").status_code == 200
    storage.online = False
    assert client.get("/livez").status_code == 200
    assert client.get("/readyz").status_code == 503


def test_swagger_loads_local_assets_and_operational_schema(pair):
    from html.parser import HTMLParser
    from urllib.parse import urljoin, urlsplit

    class AssetLinks(HTMLParser):
        def __init__(self):
            super().__init__()
            self.urls = []

        def handle_starttag(self, tag, attrs):
            attr = {"script": "src", "link": "href"}.get(tag)
            if url := dict(attrs).get(attr):
                self.urls.append(url)

    client, _ = pair
    docs = client.get("/docs")
    assert docs.status_code == 200
    parser = AssetLinks()
    parser.feed(docs.text)
    assert len(parser.urls) == 3
    for url in parser.urls:
        target = urljoin(str(docs.url), url)
        assert urlsplit(target).netloc == docs.url.netloc.decode()
        assert client.get(target).status_code == 200
    assert "./openapi.json" in docs.text
    operation = client.get("/openapi.json").json()["paths"]["/v1/system"]["get"]
    assert operation["operationId"] == "system_v1_system_get"
    payload = operation["responses"]["200"]["content"]["application/json"]
    assert payload["schema"]["type"] == "object"
    assert payload["example"]["active_model"]["model_kind"] == "live_score_logistic_v1"
    assert payload["example"]["forecast_activity"]["by_source_mode"][1] == {
        "source_mode": "SYNTHETIC_DEMO",
        "available_decisions": 12,
    }


def test_live_failure_does_not_change_mode_or_generate_demo(pair):
    client, storage = pair
    assert client.get("/v1/system").json()["source_status"] == "unavailable"
    result = client.get("/v1/analysis-sessions", params={"source_mode": "LIVE_POLL"})
    assert [item["source_mode"] for item in result.json()["items"]] == ["LIVE_POLL"]
    assert not storage.created
    assert result.headers["cache-control"] == "no-store"


def test_source_coverage_does_not_load_catalog_rows(pair, monkeypatch):
    client, storage = pair
    monkeypatch.setattr(storage, "catalog", lambda: pytest.fail("unnecessary catalog scan"))
    assert client.get("/v1/live/coverage").json() == storage.catalog_coverage()



def test_cursor_preserves_current_unavailable_and_last_good(pair):
    client, storage = pair
    response = client.get("/v1/analysis-sessions/live/predictions?after_sequence=4&limit=10")
    assert response.status_code == 200
    data = response.json()
    assert data["current_decision"]["probability_radiant"] is None
    assert data["last_available_prediction"]["probability_radiant"] == 0.53
    assert data["next_cursor"] == 5
    assert storage.requests == [("live", 4, 10)]


@pytest.mark.parametrize(
    "path",
    [
        "/v1/analysis-sessions?source_mode=FAKE",
        "/v1/analysis-sessions?limit=0",
        "/v1/live/catalog?limit=501",
        "/v1/live/catalog?after_index=-1",
        "/v1/analysis-sessions/live/predictions?after_sequence=-1",
        "/v1/analysis-sessions/live/predictions?limit=1001",
    ],
)
def test_invalid_query_rejected(pair, path):
    assert pair[0].get(path).status_code == 422


def test_missing_session(pair):
    client, _ = pair
    assert client.get("/v1/analysis-sessions/missing").status_code == 404
    assert client.get("/v1/analysis-sessions/missing/predictions").status_code == 404


def test_bounded_catalog_pages(pair):
    client, _ = pair
    first = client.get("/v1/live/catalog?limit=2").json()
    assert first["items"] == [{"source_match_id": 0}, {"source_match_id": 1}]
    assert first["next_cursor"] == 2
    second = client.get("/v1/live/catalog?after_index=2&limit=2").json()
    assert second["items"] == [{"source_match_id": 2}]
    assert second["next_cursor"] is None


def test_demo_explicit_and_idempotent(pair):
    client, storage = pair
    first = client.post("/v1/demos", headers={"Idempotency-Key": "scenario-1"})
    second = client.post("/v1/demos", headers={"Idempotency-Key": "scenario-1"})
    assert first.status_code == second.status_code == 202
    assert first.json() == second.json()
    assert first.json()["source_mode"] == "SYNTHETIC_DEMO"
    assert len(storage.created) == 1
    assert client.post("/v1/demos").status_code == 422
    assert client.post("/v1/demos", headers={"Idempotency-Key": " "}).status_code == 422
    assert client.post("/v1/demos", headers={"Idempotency-Key": "x" * 129}).status_code == 422


def test_readiness_exception_and_storage_failure_are_sanitized(pair):
    client, storage = pair

    def broken():
        raise RuntimeError("secret-database-url")

    storage.ping = broken
    assert client.get("/readyz").status_code == 503
    storage.catalog = broken
    response = client.get("/v1/live/catalog")
    assert response.status_code == 503
    assert "secret-database-url" not in response.text


def test_demo_capacity_conflict(pair):
    client, storage = pair

    def full(idempotency_key):
        raise ValueError("Demo capacity reached")

    storage.create_demo = full
    assert client.post("/v1/demos", headers={"Idempotency-Key": "scenario-2"}).status_code == 409


def test_match_lookup_returns_exact_saved_id_or_404(pair):
    client, storage = pair
    pointer = {"match_id": "9131128944", "job_id": "saved"}
    storage.match_lookup = lambda mid: pointer if mid == pointer["match_id"] else None
    assert client.get("/v1/matches/9131128944/lookup").json() == pointer
    assert client.get("/v1/matches/9131128945/lookup").status_code == 404
    assert client.get("/v1/matches/1e9/lookup").status_code == 422
