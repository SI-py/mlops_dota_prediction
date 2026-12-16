import httpx
import pytest
from fastapi.testclient import TestClient
from test_api import FakeStorage

from dotapulse.api import create_app
from dotapulse.config import Settings
from dotapulse.match_import import MatchImportError
from dotapulse.webapp import create_app as create_webapp


def test_import_proxy_only_forwards_an_explicit_numeric_match():
    sent = []

    def respond(request):
        sent.append(request)
        return httpx.Response(201, json={"match_id": "123"})

    app = create_webapp(Settings(api_url="http://api:8000"), transport=httpx.MockTransport(respond))
    with TestClient(app) as client:
        url = "/api/v1/matches/123/import"
        assert client.get(url).status_code == 405
        assert client.post(url).status_code == 422
        assert client.post(url, headers={"Idempotency-Key": "124"}).status_code == 422
        assert client.post(url + "?url=test", headers={"Idempotency-Key": "123"}).status_code == 422
        assert not sent
        assert client.post(url, headers={"Idempotency-Key": "123"}).status_code == 201
        assert sent[0].url.path == "/v1/matches/123/import"
        assert sent[0].headers["Idempotency-Key"] == "123"


@pytest.mark.parametrize("code", [404, 409, 429, 502, 503])
def test_import_errors_preserve_status(monkeypatch, code):
    def fail(storage, mid):
        raise MatchImportError(code, "Import unavailable")

    monkeypatch.setattr("dotapulse.match_import.import_match", fail)
    with TestClient(create_app(FakeStorage())) as client:
        response = client.post("/v1/matches/123/import", headers={"Idempotency-Key": "123"})
        assert response.status_code == code
        assert response.headers["cache-control"] == "no-store"
