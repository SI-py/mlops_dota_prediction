"""Local UI and a fixed-route proxy to the operational API; no source access."""

import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID

import httpx
from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi import Path as ApiPath
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from .config import Settings

MAX_RESPONSE_BYTES = 4 * 1024 * 1024
SourceMode = Literal["LIVE_POLL", "SYNTHETIC_DEMO", "HISTORICAL_REPLAY"]


def create_app(settings=None, *, web_root=None, transport=None):
    settings = settings or Settings.from_env()
    root = Path(web_root) if web_root is not None else Path(__file__).with_name("web")
    upstream = httpx.URL(settings.api_url)
    if (
        upstream.scheme not in ("http", "https")
        or not upstream.host
        or upstream.username
        or upstream.password
        or upstream.query
        or upstream.fragment
    ):
        raise ValueError("API URL must be a fixed HTTP(S) destination without credentials")
    base_url = str(upstream).rstrip("/")

    @asynccontextmanager
    async def lifespan(app):
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(8.0, connect=2.0, pool=2.0),
            limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
            follow_redirects=False,
            trust_env=False,
            transport=transport,
        ) as client:
            app.state.api_client = client
            yield

    app = FastAPI(
        title="DotaPulse UI", lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None
    )
    static = StaticFiles(directory=root, check_dir=False, follow_symlink=False)

    @app.middleware("http")
    async def response_policy(request, call_next):
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        if request.url.path.startswith("/api/"):
            response.headers["Cache-Control"] = "no-store"
        return response

    def check_query(request, allowed=()):
        keys = list(request.query_params.keys())
        if any(key not in allowed or len(request.query_params.getlist(key)) != 1 for key in keys):
            raise HTTPException(422, "Unsupported or repeated query parameter")

    async def forward(request, path, *, params=None, key=None, timeout=None):
        # Never construct a destination or path from arbitrary user text. UUIDs
        # are normalized by typed handlers; only typed allowlisted queries pass.
        headers = {"Accept": "application/json"}
        if key is not None:
            headers["Idempotency-Key"] = key
        client = request.app.state.api_client
        outgoing = client.build_request(
            request.method, base_url + path, params=params, headers=headers,
            **({"timeout": timeout} if timeout is not None else {})
        )
        # The shared client's cookie jar can receive Set-Cookie from upstream.
        # Explicitly prevent those cookies being replayed for another UI user.
        outgoing.headers.pop("cookie", None)
        outgoing.headers.pop("authorization", None)
        response = None
        try:
            response = await client.send(outgoing, stream=True)
            if not 200 <= response.status_code < 300:
                status = response.status_code if 400 <= response.status_code <= 599 else 502
                if (
                    status == 429
                    and path.startswith("/v1/on-demand/candidates/")
                    and path.endswith("/jobs")
                ):
                    detail = "prediction_queue_full"
                    body = bytearray()
                    async for chunk in response.aiter_bytes():
                        if len(body) + len(chunk) > 1024:
                            break
                        body.extend(chunk)
                    else:
                        try:
                            if json.loads(body) == {"detail": "live_tracking_capacity"}:
                                detail = "live_tracking_capacity"
                        except (ValueError, UnicodeDecodeError):
                            pass
                    return JSONResponse({"detail": detail}, status_code=429)
                detail = {
                    404: "Analysis session not found",
                    409: "Demo command rejected: capacity or state conflict",
                    422: "Operational API rejected the request",
                }.get(status, "Operational API unavailable")
                return JSONResponse({"detail": detail}, status_code=status)
            if (
                response.headers.get("content-type", "").split(";")[0].strip().lower()
                != "application/json"
            ):
                raise ValueError("Invalid upstream content type")
            body = bytearray()
            async for chunk in response.aiter_bytes():
                if len(body) + len(chunk) > MAX_RESPONSE_BYTES:
                    raise ValueError("Upstream response too large")
                body.extend(chunk)
            payload = json.loads(body)
            # JSONResponse rejects NaN/Infinity and never forwards upstream headers.
            return JSONResponse(payload, status_code=response.status_code)
        except httpx.TimeoutException:
            return JSONResponse({"detail": "Operational API timed out"}, status_code=504)
        except (httpx.HTTPError, ValueError, UnicodeDecodeError, RecursionError):
            return JSONResponse({"detail": "Operational API unavailable"}, status_code=502)
        finally:
            if response is not None:
                await response.aclose()

    async def proxy(request, path, *, params=None, key=None, timeout=None):
        try:
            return await asyncio.wait_for(
                forward(request, path, params=params, key=key, timeout=timeout), timeout=timeout or 10.0
            )
        except TimeoutError:
            return JSONResponse({"detail": "Operational API timed out"}, status_code=504)

    @app.get("/healthz")
    async def healthz():
        return {"status": "alive"}

    @app.get("/")
    async def index(request: Request):
        return await static.get_response("index.html", request.scope)

    @app.get("/swagger")
    async def swagger(request: Request):
        public_docs = request.url.replace(port=settings.api_port, path="/docs", query="")
        return RedirectResponse(public_docs)

    @app.get("/app.css")
    async def stylesheet(request: Request):
        return await static.get_response("app.css", request.scope)

    @app.get("/app.js")
    async def javascript(request: Request):
        return await static.get_response("app.js", request.scope)

    @app.get("/helpers.js")
    async def helpers(request: Request):
        return await static.get_response("helpers.js", request.scope)

    @app.get("/api/v1/system")
    async def system(request: Request):
        check_query(request)
        return await proxy(request, "/v1/system")

    @app.get("/api/v1/live/coverage")
    async def live_coverage(request: Request):
        check_query(request)
        return await proxy(request, "/v1/live/coverage")

    @app.get("/api/v1/live/catalog")
    async def catalog(
        request: Request,
        after_index: int = Query(0, ge=0, le=1000000),
        limit: int = Query(100, ge=1, le=500),
        cohort: Literal["all", "all_pick"] = "all",
        scope: Literal["all", "live_state"] = "all",
    ):
        check_query(request, ("after_index", "limit", "cohort", "scope"))
        return await proxy(
            request,
            "/v1/live/catalog",
            params={"after_index": after_index, "limit": limit, "cohort": cohort, "scope": scope},
        )

    @app.get("/api/v1/retrospective/catalog")
    async def retrospective_catalog(request: Request):
        check_query(request)
        return await proxy(request, "/v1/retrospective/catalog")

    @app.get("/api/v1/matches/{match_id}/lookup")
    async def lookup(
        request: Request, match_id: Annotated[str, ApiPath(pattern=r"^[1-9][0-9]{0,19}$")]
    ):
        check_query(request)
        return await proxy(request, f"/v1/matches/{match_id}/lookup")

    @app.post("/api/v1/matches/{match_id}/import")
    async def import_details(
        request: Request,
        match_id: Annotated[str, ApiPath(pattern=r"^[1-9][0-9]{0,19}$")],
        idempotency_key: Annotated[str, Header(min_length=1, max_length=20)],
    ):
        check_query(request)
        if idempotency_key != match_id:
            raise HTTPException(422, "Idempotency-Key must match the match ID")
        return await proxy(request, f"/v1/matches/{match_id}/import", key=match_id, timeout=35.0)

    @app.get("/api/v1/on-demand/candidates")
    async def prediction_candidates(request: Request):
        check_query(request)
        return await proxy(request, "/v1/on-demand/candidates")

    @app.post("/api/v1/on-demand/candidates/{candidate_id}/jobs")
    async def request_prediction(
        request: Request,
        candidate_id: UUID,
        idempotency_key: Annotated[str, Header(min_length=36, max_length=36)],
    ):
        check_query(request)
        if idempotency_key != str(candidate_id):
            raise HTTPException(422, "Idempotency-Key must match the candidate")
        return await proxy(
            request, f"/v1/on-demand/candidates/{candidate_id}/jobs", key=idempotency_key
        )

    @app.get("/api/v1/on-demand/jobs/{job_id}")
    async def prediction_job(request: Request, job_id: UUID):
        check_query(request)
        return await proxy(request, f"/v1/on-demand/jobs/{job_id}")

    @app.get("/api/v1/analysis-sessions")
    async def sessions(
        request: Request,
        source_mode: SourceMode | None = None,
        scope: Literal["all", "live_state"] = "all",
        after_index: int = Query(0, ge=0, le=1000000),
        limit: int = Query(100, ge=1, le=500),
    ):
        check_query(request, ("source_mode", "after_index", "limit", "scope"))
        params = {"after_index": after_index, "limit": limit, "scope": scope}
        if source_mode is not None:
            params["source_mode"] = source_mode
        return await proxy(request, "/v1/analysis-sessions", params=params)

    @app.get("/api/v1/analysis-sessions/{session_id}")
    async def session(request: Request, session_id: UUID):
        check_query(request)
        return await proxy(request, f"/v1/analysis-sessions/{session_id}")

    @app.get("/api/v1/analysis-sessions/{session_id}/predictions")
    async def predictions(
        request: Request,
        session_id: UUID,
        after_sequence: int = Query(0, ge=0, le=2147483647),
        limit: int = Query(200, ge=1, le=1000),
    ):
        check_query(request, ("after_sequence", "limit"))
        return await proxy(
            request,
            f"/v1/analysis-sessions/{session_id}/predictions",
            params={"after_sequence": after_sequence, "limit": limit},
        )

    @app.get("/api/v1/analysis-sessions/{session_id}/retrospective")
    async def retrospective(request: Request, session_id: UUID):
        check_query(request)
        return await proxy(request, f"/v1/analysis-sessions/{session_id}/retrospective")

    @app.post("/api/v1/demos")
    async def demo(
        request: Request, idempotency_key: Annotated[str, Header(min_length=1, max_length=128)]
    ):
        check_query(request)
        if (
            not idempotency_key.strip()
            or not idempotency_key.isascii()
            or not idempotency_key.isprintable()
        ):
            raise HTTPException(422, "Idempotency-Key must contain printable ASCII characters")
        return await proxy(request, "/v1/demos", key=idempotency_key)

    app.mount(
        "/assets",
        StaticFiles(directory=root / "assets", check_dir=False, follow_symlink=False),
        name="assets",
    )
    return app


app = create_app()
