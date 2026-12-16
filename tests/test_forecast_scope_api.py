"""Typed product scopes retain the independent diagnostic API routes."""

import httpx
from fastapi.testclient import TestClient
from test_api import FakeStorage

from dotapulse.api import create_app
from dotapulse.config import Settings
from dotapulse.webapp import create_app as create_webapp


class ScopedStorage(FakeStorage):
    def catalog(self, cohort="all", scope="all"):
        self.requests.append(("catalog", cohort, scope))
        return [{"analysis_session_id": "current", "forecast_availability": {"status": "current"}}]

    def sessions(self, source_mode=None, scope="all"):
        self.requests.append(("sessions", source_mode, scope))
        return [{"analysis_session_id": "saved", "has_saved_live_state_forecast": True}]


def test_scope_is_forwarded_before_response_pagination_and_default_keeps_diagnostics():
    storage = ScopedStorage()
    with TestClient(create_app(storage)) as client:
        current = client.get("/v1/live/catalog?cohort=all_pick&scope=live_state&limit=1")
        history = client.get("/v1/analysis-sessions?source_mode=LIVE_POLL&scope=live_state&limit=1")
        assert current.status_code == history.status_code == 200
        assert storage.requests == [
            ("catalog", "all_pick", "live_state"),
            ("sessions", "LIVE_POLL", "live_state"),
        ]
        client.get("/v1/live/catalog")
        client.get("/v1/analysis-sessions?source_mode=SYNTHETIC_DEMO")
        assert storage.requests[-2:] == [
            ("catalog", "all", "all"),
            ("sessions", "SYNTHETIC_DEMO", "all"),
        ]
        for path in ("/v1/live/catalog", "/v1/analysis-sessions"):
            assert client.get(path + "?scope=prior").status_code == 422


def test_ui_proxy_keeps_live_and_demo_scopes_explicit_and_bounded():
    calls = []

    def respond(request):
        calls.append(request)
        return httpx.Response(200, json={"items": [], "next_cursor": None})

    app = create_webapp(Settings(api_url="http://api:8000"), transport=httpx.MockTransport(respond))
    with TestClient(app) as client:
        for path in ("/api/v1/live/catalog", "/api/v1/analysis-sessions"):
            assert client.get(path + "?scope=live_state").status_code == 200
            assert calls[-1].url.params["scope"] == "live_state"
            assert client.get(path + "?scope=other").status_code == 422
            assert client.get(path + "?scope=all&scope=live_state").status_code == 422
        assert (
            client.get("/api/v1/analysis-sessions?source_mode=SYNTHETIC_DEMO&scope=all").status_code
            == 200
        )
        assert calls[-1].url.params["source_mode"] == "SYNTHETIC_DEMO"
        assert calls[-1].url.params["scope"] == "all"
