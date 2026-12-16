"""Explicit, idempotent prediction commands and their bounded same-origin proxy."""

import httpx
from fastapi.testclient import TestClient
from test_api import FakeStorage

from dotapulse.api import create_app
from dotapulse.config import Settings
from dotapulse.webapp import create_app as create_webapp

JOB = "042f52c6-3193-41e6-8896-b3b720755672"


def test_http_command_requires_matching_key_and_gets_never_compute(monkeypatch):
    calls = []
    state = {"job_id": JOB, "status": "QUEUED"}

    def request(storage, candidate):
        calls.append(candidate)
        return state

    monkeypatch.setattr("dotapulse.on_demand.candidates", lambda storage: {"items": []})
    monkeypatch.setattr("dotapulse.on_demand.request_job", request)
    monkeypatch.setattr("dotapulse.on_demand.get_job", lambda storage, jid: state if jid == JOB else None)
    with TestClient(create_app(FakeStorage())) as client:
        assert client.get("/v1/on-demand/candidates").status_code == 200
        assert client.get(f"/v1/on-demand/jobs/{JOB}").json()["status"] == "QUEUED"
        assert calls == []
        path = f"/v1/on-demand/candidates/{JOB}/jobs"
        assert client.post(path).status_code == 422
        assert client.post(path, headers={"Idempotency-Key": "a" * 36}).status_code == 422
        assert calls == []
        response = client.post(path, headers={"Idempotency-Key": JOB})
        assert response.status_code == 202
        assert response.headers["cache-control"] == "no-store"
        state["status"] = "SUCCEEDED"
        assert client.post(path, headers={"Idempotency-Key": JOB}).status_code == 200
        assert calls == [JOB, JOB]
        assert client.get("/v1/on-demand/jobs/00000000-0000-0000-0000-000000000000").status_code == 404
        assert client.get("/v1/on-demand/jobs/not-a-uuid").status_code == 422


def test_command_conflict_and_capacity_have_distinct_http_status(monkeypatch):
    reason = "candidate_changed"

    def request(storage, candidate):
        raise ValueError(reason)

    monkeypatch.setattr("dotapulse.on_demand.request_job", request)
    with TestClient(create_app(FakeStorage())) as client:
        path = f"/v1/on-demand/candidates/{JOB}/jobs"
        assert client.post(path, headers={"Idempotency-Key": JOB}).status_code == 409
        reason = "capacity_exceeded"
        assert client.post(path, headers={"Idempotency-Key": JOB}).status_code == 429
        reason = "live_tracking_capacity"
        response = client.post(path, headers={"Idempotency-Key": JOB})
        assert response.status_code == 429 and response.json()["detail"] == reason


def test_proxy_only_forwards_fixed_paths_and_explicit_matching_key():
    calls = []

    def respond(request):
        calls.append(request)
        return httpx.Response(202 if request.method == "POST" else 200,
                              json={"job_id": JOB, "status": "QUEUED"})

    app = create_webapp(Settings(api_url="http://api:8000"), transport=httpx.MockTransport(respond))
    with TestClient(app) as client:
        assert client.get("/api/v1/on-demand/candidates").status_code == 200
        assert client.get(f"/api/v1/on-demand/jobs/{JOB}").status_code == 200
        assert len(calls) == 2
        path = f"/api/v1/on-demand/candidates/{JOB}/jobs"
        assert client.post(path).status_code == 422
        assert client.post(path + "?source_url=https://example.com", headers={"Idempotency-Key": JOB}).status_code == 422
        assert client.post(path, headers={"Idempotency-Key": "b" * 36}).status_code == 422
        assert len(calls) == 2
        assert client.post(path, headers={"Idempotency-Key": JOB}).status_code == 202
        request = calls[-1]
        assert request.url.host == "api" and request.url.path == f"/v1/on-demand/candidates/{JOB}/jobs"
        assert request.headers["idempotency-key"] == JOB
        assert request.content == b""
        assert not request.url.query
