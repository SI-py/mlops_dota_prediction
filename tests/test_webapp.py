"""UI proxy boundaries and static serving, without live dependencies."""

from dataclasses import replace

import httpx
import pytest
from fastapi.testclient import TestClient

from dotapulse.config import Settings
from dotapulse.webapp import MAX_RESPONSE_BYTES, create_app

SESSION = "83196ae4-400a-44bd-aa8c-345bbaf35b40"


@pytest.mark.parametrize(
    "base,port,expected",
    [
        ("http://localhost:8508", 8800, "http://localhost:8800/docs"),
        ("http://demo.local:18508", 18800, "http://demo.local:18800/docs"),
        ("https://[::1]:18508", 18800, "https://[::1]:18800/docs"),
    ],
)
def test_panel_swagger_link_uses_browser_host_and_published_api_port(base, port, expected):
    with TestClient(create_app(Settings(api_port=port)), base_url=base) as client:
        assert 'href="/swagger">Swagger API</a>' in client.get("/").text
        response = client.get("/swagger", follow_redirects=False)
        assert response.is_redirect
        assert response.headers["location"] == expected


@pytest.fixture
def web_root(tmp_path):
    root = tmp_path / "web"
    root.mkdir()
    (root / "assets").mkdir()
    (root / "index.html").write_text("<!doctype html><title>DotaPulse</title>")
    (root / "app.css").write_text("body {color: white}")
    (root / "app.js").write_text("export const app = true;")
    (root / "helpers.js").write_text("export const helper = true;")
    (root / "assets/heroes.json").write_text('{"1": "Hero"}')
    (tmp_path / "private.txt").write_text("private-test-secret")
    (root / "assets/outside.txt").symlink_to(tmp_path / "private.txt")
    return root


def client_for(web_root, handler):
    return TestClient(
        create_app(
            Settings(api_url="http://local-api:8800"),
            web_root=web_root,
            transport=httpx.MockTransport(handler),
        )
    )


def test_local_files_health_and_traversal(web_root):
    def forbidden(request):
        pytest.fail("Static requests must not contact the API")

    with client_for(web_root, forbidden) as client:
        assert client.get("/").status_code == 200
        assert client.get("/healthz").json() == {"status": "alive"}
        for path in ("/app.css", "/app.js", "/helpers.js", "/assets/heroes.json"):
            assert client.get(path).status_code == 200
        for path in (
            "/assets/%2e%2e/private.txt",
            "/assets/%2e%2e%2f%2e%2e%2fprivate.txt",
            "/assets/outside.txt",
            "/private.txt",
            "/openapi.json",
        ):
            response = client.get(path)
            assert response.status_code == 404
            assert "private-test-secret" not in response.text


def test_fixed_origin_queries_and_no_cookie_or_auth_forwarding(web_root):
    seen = []

    def handler(request):
        seen.append(request)
        assert str(request.url).startswith("http://local-api:8800/v1/")
        assert "authorization" not in request.headers
        assert "cookie" not in request.headers
        assert "x-api-key" not in request.headers
        return httpx.Response(
            200,
            json={"items": [], "next_cursor": None},
            headers={"Set-Cookie": "upstream-secret=value"},
        )

    with client_for(web_root, handler) as client:
        for path in (
            "/api/v1/system",
            "/api/v1/live/catalog?limit=5",
            "/api/v1/analysis-sessions?source_mode=LIVE_POLL&after_index=2&limit=3",
            f"/api/v1/analysis-sessions/{SESSION}",
            "/api/v1/live/coverage",
            f"/api/v1/analysis-sessions/{SESSION}/predictions?after_sequence=7&limit=9",
        ):
            response = client.get(
                path,
                headers={
                    "Authorization": "Bearer private",
                    "Cookie": "browser=secret",
                    "X-Api-Key": "private",
                },
            )
            assert response.status_code == 200
            assert response.headers["cache-control"] == "no-store"
            assert "set-cookie" not in response.headers
        assert seen[-1].url.params == httpx.QueryParams({"after_sequence": 7, "limit": 9})
        assert seen[2].url.params["source_mode"] == "LIVE_POLL"


def test_demo_retry_preserves_idempotency_key_and_status(web_root):
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(202, json={"id": "demo", "state": "RUNNING"})

    with client_for(web_root, handler) as client:
        for _ in range(2):
            response = client.post(
                "/api/v1/demos",
                headers={"Idempotency-Key": "same-command"},
                json={"must_not_forward": "private"},
            )
            assert response.status_code == 202
            assert response.json()["id"] == "demo"
        assert [r.headers["idempotency-key"] for r in seen] == ["same-command"] * 2
        assert all(r.content == b"" for r in seen)
        assert client.post("/api/v1/demos").status_code == 422
        assert client.post("/api/v1/demos", headers={"Idempotency-Key": " "}).status_code == 422
        assert len(seen) == 2


@pytest.mark.parametrize(
    "error,status",
    [
        (httpx.ConnectError("private host details"), 502),
        (httpx.ReadTimeout("private timeout details"), 504),
    ],
)
def test_unreachable_and_timeout_sanitized(web_root, error, status):
    def handler(request):
        raise error

    with client_for(web_root, handler) as client:
        response = client.get("/api/v1/system")
        assert response.status_code == status
        assert response.headers["cache-control"] == "no-store"
        assert "private" not in response.text


@pytest.mark.parametrize(
    "upstream_status,expected",
    [(404, 404), (409, 409), (422, 422), (429, 429), (503, 503), (302, 502)],
)
def test_errors_preserve_status_without_sensitive_body_or_redirect(
    web_root, upstream_status, expected
):
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(
            upstream_status,
            json={"detail": "postgres://private:pulse_local@host", "traceback": "private"},
            headers={"Location": "https://external.invalid", "X-Secret": "private"},
        )

    with client_for(web_root, handler) as client:
        response = client.get("/api/v1/system")
        assert response.status_code == expected
        assert "private" not in response.text
        assert "location" not in response.headers
        assert "x-secret" not in response.headers
        assert len(seen) == 1


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(200, text="not json"),
        httpx.Response(200, content=b"{invalid", headers={"Content-Type": "application/json"}),
        httpx.Response(200, content=b'{"value":NaN}', headers={"Content-Type": "application/json"}),
        httpx.Response(
            200,
            content=b" " * (MAX_RESPONSE_BYTES + 1),
            headers={"Content-Type": "application/json"},
        ),
    ],
)
def test_invalid_or_oversized_upstream_response(web_root, response):
    with client_for(web_root, lambda request: response) as client:
        result = client.get("/api/v1/system")
        assert result.status_code == 502


def test_unsupported_routes_queries_and_methods_never_reach_upstream(web_root):
    def forbidden(request):
        pytest.fail("Unsupported request reached upstream")

    with client_for(web_root, forbidden) as client:
        for path in (
            "/api/metrics",
            "/api/internal/alerts/grafana",
            "/api/v1/analysis-sessions/not-a-uuid",
            "/api/v1/system?url=http://external",
            "/api/v1/live/catalog?limit=501",
            "/api/v1/live/catalog?limit=1&limit=2",
            "/api/v1/analysis-sessions?source_mode=OTHER",
            f"/api/v1/analysis-sessions/{SESSION}/predictions?after_sequence=-1",
            f"/api/v1/analysis-sessions/{SESSION}/predictions?limit=1001",
        ):
            response = client.get(path)
            assert response.status_code in (404, 422)
            assert response.headers["cache-control"] == "no-store"
        assert client.post("/api/v1/system").status_code == 405
        assert client.get("/api/v1/demos").status_code == 405


def test_upstream_url_cannot_embed_credentials(web_root):
    with pytest.raises(ValueError):
        create_app(replace(Settings(), api_url="http://private:pulse_local@api:8000"), web_root=web_root)


def test_local_match_lookup_is_an_exact_read_only_route(web_root):
    calls = []

    def handler(request):
        calls.append((request.method, request.url.path))
        return httpx.Response(200, json={"match_id": "9131128944"})

    with client_for(web_root, handler) as client:
        route = "/api/v1/matches/9131128944/lookup"
        assert client.get(route).json() == {"match_id": "9131128944"}
        assert client.get(route + "?scope=demo").status_code == 422
        assert client.post(route).status_code == 405
        assert client.get("/api/v1/matches/-1/lookup").status_code == 422
    assert calls == [("GET", "/v1/matches/9131128944/lookup")]


@pytest.mark.parametrize(
    "upstream,expected",
    [
        ("live_tracking_capacity", "live_tracking_capacity"),
        ("private error", "prediction_queue_full"),
    ],
)
def test_candidate_capacity_reason_is_allowlisted(web_root, upstream, expected):
    def handler(request):
        return httpx.Response(429, json={"detail": upstream})

    with client_for(web_root, handler) as client:
        response = client.post(
            f"/api/v1/on-demand/candidates/{SESSION}/jobs", headers={"Idempotency-Key": SESSION}
        )
        assert response.status_code == 429
        assert response.json() == {"detail": expected}
