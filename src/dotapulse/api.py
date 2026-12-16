"""Read-only operational API and explicitly requested synthetic scenarios."""

import logging
import os
import secrets
from pathlib import Path
from time import perf_counter
from typing import Annotated, Literal
from uuid import UUID

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi import Path as ApiPath
from fastapi.encoders import jsonable_encoder
from fastapi.openapi.docs import get_swagger_ui_html, get_swagger_ui_oauth2_redirect_html
from fastapi.responses import JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from starlette.concurrency import run_in_threadpool

from dotapulse.config import Settings
from dotapulse.observability import RequestMetrics, sanitize_alerts, scrape, store_alerts
from dotapulse.storage import Storage

logger = logging.getLogger(__name__)
SourceMode = Literal["LIVE_POLL", "SYNTHETIC_DEMO", "HISTORICAL_REPLAY"]


def create_app(storage=None) -> FastAPI:
    app = FastAPI(
        title="DotaPulse",
        version="0.2.0",
        description="Live observations, causal batch meta, and guarded model releases.",
        docs_url=None,
    )
    app.state.storage = (
        storage if storage is not None else Storage(Settings.from_env().database_url)
    )

    app.state.request_metrics = RequestMetrics()

    app.mount(
        "/docs-assets",
        StaticFiles(directory=Path(__file__).with_name("web") / "assets" / "swagger-ui"),
        name="swagger-assets",
    )

    @app.get("/docs", include_in_schema=False)
    def swagger_docs(request: Request):
        root_path = request.scope.get("root_path", "").rstrip("/")
        return get_swagger_ui_html(
            title="DotaPulse · Swagger UI",
            openapi_url="./openapi.json",
            swagger_js_url="./docs-assets/swagger-ui-bundle.js",
            swagger_css_url="./docs-assets/swagger-ui.css",
            swagger_favicon_url="./docs-assets/favicon-32x32.png",
            swagger_ui_parameters={"validatorUrl": None},
            oauth2_redirect_url=root_path + "/docs/oauth2-redirect",
        )

    @app.get("/docs/oauth2-redirect", include_in_schema=False)
    def swagger_oauth_redirect():
        return get_swagger_ui_oauth2_redirect_html()

    @app.exception_handler(Exception)
    async def unavailable(request: Request, exc: Exception):
        logger.exception("API dependency failure: %s", request.url.path)
        return JSONResponse(
            status_code=503,
            content={"detail": "Operational storage unavailable"},
            headers={"Cache-Control": "no-store"},
        )

    @app.middleware("http")
    async def no_stale_cache(request: Request, call_next):
        started = perf_counter()
        status = 503
        try:
            response = await call_next(request)
            status = response.status_code
            response.headers["Cache-Control"] = "no-store"
            return response
        finally:
            route = getattr(request.scope.get("route"), "path", "unmatched")
            app.state.request_metrics.observe(route, status, perf_counter() - started)

    @app.get("/metrics", include_in_schema=False)
    def metrics():
        return Response(
            scrape(app.state.storage) + app.state.request_metrics.render(),
            media_type="text/plain; version=0.0.4; charset=utf-8",
        )

    @app.post("/internal/alerts/grafana", include_in_schema=False)
    async def alert_webhook(request: Request):
        token = os.environ.get("DOTAPULSE_ALERT_WEBHOOK_TOKEN", "")
        if not token:
            raise HTTPException(503, "Alert receiver is not configured")
        supplied = request.headers.get("authorization", "")
        if not secrets.compare_digest(supplied.encode(), ("Bearer " + token).encode()):
            raise HTTPException(401, "Invalid alert authentication")
        body = bytearray()
        async for chunk in request.stream():
            if len(body) + len(chunk) > 65536:
                raise HTTPException(413, "Alert payload too large")
            body.extend(chunk)
        try:
            import json

            receipts = sanitize_alerts(json.loads(body))
        except (ValueError, UnicodeDecodeError, RecursionError) as exc:
            raise HTTPException(422, "Invalid alert payload") from exc
        return await run_in_threadpool(store_alerts, app.state.storage, receipts)

    @app.get("/livez")
    def livez():
        return {"status": "alive"}

    @app.get("/readyz")
    def readyz():
        try:
            if not app.state.storage.ping():
                raise RuntimeError("Storage not ready")
        except Exception as exc:
            raise HTTPException(503, "PostgreSQL unavailable") from exc
        return {"status": "ready", "postgresql": "available"}

    @app.get(
        "/v1/system",
        responses={
            200: {
                "description": (
                    "Состояние сервиса. В примере показана часть полей. "
                    "Счётчики прогнозов по счёту включают все выпуски этой модели."
                ),
                "content": {
                    "application/json": {
                        "schema": {"type": "object", "additionalProperties": True},
                        "example": {
                            "status": "ok",
                            "active_model": {"model_kind": "live_score_logistic_v1"},
                            "forecast_activity": {
                                "model_kind": "live_score_logistic_v1",
                                "by_source_mode": [
                                    {"source_mode": "LIVE_POLL", "available_decisions": 0},
                                    {"source_mode": "SYNTHETIC_DEMO", "available_decisions": 12},
                                    {"source_mode": "HISTORICAL_REPLAY", "available_decisions": 0},
                                ],
                            },
                        },
                    }
                },
            }
        },
    )
    def system():
        return app.state.storage.system_status()

    @app.get("/v1/live/coverage")
    def live_coverage():
        return app.state.storage.catalog_coverage()

    def page(items, after_index, limit):
        selected = items[after_index : after_index + limit]
        end = after_index + len(selected)
        return {"items": selected, "next_cursor": end if end < len(items) else None}

    @app.get("/v1/live/catalog")
    def catalog(
        after_index: int = Query(0, ge=0),
        limit: int = Query(100, ge=1, le=500),
        cohort: Literal["all", "all_pick"] = "all",
        scope: Literal["all", "live_state"] = "all",
    ):
        items = (
            app.state.storage.catalog()
            if cohort == "all" and scope == "all"
            else app.state.storage.catalog(cohort=cohort, scope=scope)
        )
        return {**page(items, after_index, limit), "coverage": app.state.storage.catalog_coverage()}

    @app.get("/v1/retrospective/catalog")
    def retrospective_catalog():
        from .retrospective import retrospective_catalog as archive_summary

        return archive_summary(app.state.storage)

    @app.get("/v1/matches/{match_id}/lookup")
    def lookup(match_id: Annotated[str, ApiPath(pattern=r"^[1-9][0-9]{0,19}$")]):
        result = app.state.storage.match_lookup(match_id)
        if result is None:
            raise HTTPException(404, "Match not found in saved data")
        return result

    @app.post("/v1/matches/{match_id}/import")
    def import_details(
        match_id: Annotated[str, ApiPath(pattern=r"^[1-9][0-9]{0,19}$")],
        idempotency_key: Annotated[str, Header(min_length=1, max_length=20)],
    ):
        from .match_import import MatchImportError, import_match

        if idempotency_key != match_id:
            raise HTTPException(422, "Idempotency-Key must match the match ID")
        try:
            view, created = import_match(app.state.storage, match_id)
        except MatchImportError as exc:
            raise HTTPException(exc.status, str(exc)) from exc
        return JSONResponse(jsonable_encoder(view), status_code=201 if created else 200)

    @app.get("/v1/on-demand/candidates")
    def prediction_candidates():
        from .on_demand import candidates

        return candidates(app.state.storage)

    @app.post("/v1/on-demand/candidates/{candidate_id}/jobs")
    def request_prediction(
        candidate_id: UUID,
        idempotency_key: Annotated[str, Header(min_length=36, max_length=36)],
    ):
        from .on_demand import request_job

        # A non-simple, explicit browser command; identity is supplied by our
        # candidate endpoint, never a client-provided score, model or snapshot.
        if idempotency_key != str(candidate_id):
            raise HTTPException(422, "Idempotency-Key must match the candidate")
        try:
            result = request_job(app.state.storage, str(candidate_id))
        except ValueError as exc:
            code = str(exc)
            if code == "live_tracking_capacity":
                raise HTTPException(429, code) from exc
            if code == "capacity_exceeded":
                raise HTTPException(429, "Prediction queue is full") from exc
            raise HTTPException(409, "Prediction candidate changed or is unavailable") from exc
        return JSONResponse(
            jsonable_encoder(result),
            status_code=202
            if result.get("status") in ("QUEUED", "RUNNING", "WAITING_LIVE")
            else 200,
        )

    @app.get("/v1/on-demand/jobs/{job_id}")
    def prediction_job(job_id: UUID):
        from .on_demand import get_job

        result = get_job(app.state.storage, str(job_id))
        if result is None:
            raise HTTPException(404, "Prediction task not found")
        return result

    @app.get("/v1/analysis-sessions")
    def sessions(
        source_mode: SourceMode | None = None,
        scope: Literal["all", "live_state"] = "all",
        after_index: int = Query(0, ge=0),
        limit: int = Query(100, ge=1, le=500),
    ):
        items = (
            app.state.storage.sessions(source_mode=source_mode)
            if scope == "all"
            else app.state.storage.sessions(source_mode=source_mode, scope=scope)
        )
        return page(items, after_index, limit)

    @app.get("/v1/analysis-sessions/{session_id}")
    def session(session_id: str):
        result = app.state.storage.session(session_id)
        if result is None:
            raise HTTPException(404, "Analysis session not found")
        return result

    @app.get("/v1/analysis-sessions/{session_id}/predictions")
    def predictions(
        session_id: str,
        after_sequence: int = Query(0, ge=0),
        limit: int = Query(200, ge=1, le=1000),
    ):
        if app.state.storage.session(session_id) is None:
            raise HTTPException(404, "Analysis session not found")
        return app.state.storage.decisions(session_id, after_sequence=after_sequence, limit=limit)

    @app.get("/v1/analysis-sessions/{session_id}/retrospective")
    def retrospective(session_id: str):
        from .retrospective import session_retrospective

        result = session_retrospective(app.state.storage, session_id)
        if result is None:
            raise HTTPException(404, "Analysis session not found")
        return result

    @app.post("/v1/demos", status_code=202)
    def demo(idempotency_key: Annotated[str, Header(min_length=1, max_length=128)]):
        if (
            not idempotency_key.strip()
            or not idempotency_key.isascii()
            or not idempotency_key.isprintable()
        ):
            raise HTTPException(422, "Idempotency-Key must contain printable ASCII characters")
        try:
            return app.state.storage.create_demo(idempotency_key=idempotency_key)
        except ValueError as exc:
            raise HTTPException(409, "Demo command rejected: capacity or state conflict") from exc

    return app


app = create_app()
