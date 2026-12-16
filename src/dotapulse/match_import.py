"""User-requested OpenDota imports share the collector's upstream request budget."""

import hashlib

import httpx
from psycopg.types.json import Jsonb

from .worker import fetch


class MatchImportError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


def import_match(storage, match_id):
    from .imported_match import build_imported_match

    # A dedicated session lock coalesces identical requests. Autocommit keeps
    # the network request outside a database transaction. Disconnect releases it.
    with storage.connect(autocommit=True) as conn:
        acquired = conn.execute(
            "SELECT pg_try_advisory_lock(81041, hashtext(%s)) AS ok", (match_id,)
        ).fetchone()["ok"]
        if not acquired:
            raise MatchImportError(409, "Match import in progress")
        cached = conn.execute(
            """SELECT view FROM opendota_cached_matches WHERE match_id=%s AND NOT refresh_due""",
            (match_id,),
        ).fetchone()
        if cached:
            if cached["view"] is None:
                raise MatchImportError(404, "OpenDota has not published this match")
            return cached["view"], False
        if not storage.settings.live_enabled:
            raise MatchImportError(503, "OpenDota access is disabled")
        try:
            raw = fetch(storage, "/matches/" + match_id, raw_bytes=True, max_bytes=8_000_000)
        except httpx.HTTPStatusError as exc:
            status = exc.response.status_code
            if status == 404:
                conn.execute(
                    """INSERT INTO opendota_match_imports(match_id) VALUES (%s)
                       ON CONFLICT(match_id) DO UPDATE SET fetched_at=clock_timestamp()
                       WHERE opendota_match_imports.view IS NULL""",
                    (match_id,),
                )
                raise MatchImportError(404, "OpenDota has not published this match") from exc
            if status == 429:
                raise MatchImportError(429, "OpenDota request limit reached") from exc
            raise MatchImportError(502, "OpenDota could not return match details") from exc
        except httpx.RequestError as exc:
            raise MatchImportError(502, "OpenDota connection failed") from exc
        except RuntimeError as exc:
            if str(exc) == "SOURCE_BUDGET_EXHAUSTED":
                raise MatchImportError(429, "OpenDota request budget exhausted") from exc
            raise MatchImportError(502, "OpenDota response exceeded the size limit") from exc
        try:
            view = build_imported_match(storage, match_id, raw)
        except (ValueError, RecursionError) as exc:
            raise MatchImportError(502, "Invalid OpenDota match details") from exc
        conn.execute(
            """INSERT INTO opendota_match_imports(match_id, view, source_sha256)
               VALUES (%s,%s,%s) ON CONFLICT(match_id) DO UPDATE SET
               fetched_at=clock_timestamp(),view=EXCLUDED.view,source_sha256=EXCLUDED.source_sha256""",
            (match_id, Jsonb(view), hashlib.sha256(raw).hexdigest()),
        )
        if view.get("radiant_win") is None:
            view = conn.execute(
                "SELECT view FROM opendota_cached_matches WHERE match_id=%s", (match_id,)
            ).fetchone()["view"]
        return view, True
