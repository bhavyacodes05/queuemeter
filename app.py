"""Vercel FastAPI entrypoint for QueueMeter's bounded, isolated hosted demos."""

import json
import logging
import os
from threading import Lock
from uuid import UUID, uuid4

from fastapi import FastAPI, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse

from hosted_queue import MAX_BODY, invoke
from queue_meter import ACTIONS, STATIC, QueueConflict

COOKIE = "queuemeter_lab"
logger = logging.getLogger(__name__)
app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

_schema_uris = set()
_schema_lock = Lock()
NO_CACHE = {"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"}


def _pg_connect(uri):
    import psycopg

    return psycopg.connect(uri, connect_timeout=5)


def _ensure_pg_schema(uri):
    with _schema_lock:
        if uri in _schema_uris:
            return
        with _pg_connect(uri) as conn:
            # Prevent concurrent cold starts from racing CREATE TABLE system catalogs.
            conn.execute("SET LOCAL statement_timeout = '4s'")
            conn.execute("SELECT pg_advisory_xact_lock(891460021)")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS queuemeter_demo_sessions (
                    sid uuid PRIMARY KEY,
                    state jsonb NOT NULL,
                    touched_at timestamptz NOT NULL DEFAULT now()
                )
            """)
        _schema_uris.add(uri)


def _postgres_request(uri, sid, path, body, inspect, filter_by):
    from psycopg.types.json import Jsonb

    _ensure_pg_schema(uri)
    with _pg_connect(uri) as conn:
        conn.execute("SET LOCAL lock_timeout = '2s'")
        conn.execute("SET LOCAL statement_timeout = '4s'")
        conn.execute("""
            INSERT INTO queuemeter_demo_sessions(sid, state) VALUES (%s, 'null'::jsonb)
            ON CONFLICT DO NOTHING
        """, (sid,))
        old_state, = conn.execute("""
            SELECT state FROM queuemeter_demo_sessions WHERE sid=%s FOR UPDATE
        """, (sid,)).fetchone()
        response, new_state = invoke(old_state, path, body, inspect, filter_by)
        if old_state != new_state:
            conn.execute("""
                UPDATE queuemeter_demo_sessions SET state=%s, touched_at=now() WHERE sid=%s
            """, (Jsonb(new_state), sid))
    return response


@app.get("/")
def home():
    mode = "postgres" if os.environ.get("DATABASE_URL") else "browser"
    html = (STATIC / "index.html").read_text(encoding="utf-8")
    return HTMLResponse(html.replace('<html lang="en">', f'<html lang="en" data-runtime="{mode}">'),
                        headers={**NO_CACHE, "Content-Security-Policy": "frame-ancestors 'self'"})


@app.get("/app.js")
def javascript():
    return FileResponse(STATIC / "app.js", media_type="text/javascript", headers=NO_CACHE)


@app.get("/style.css")
def stylesheet():
    return FileResponse(STATIC / "style.css", media_type="text/css", headers=NO_CACHE)


@app.post("/api/{action}")
async def api(action: str, request: Request):
    path = f"/api/{action}"
    if path != "/api/state" and path not in ACTIONS:
        return JSONResponse({"error": "Route not found."}, status_code=404, headers=NO_CACHE)
    if request.headers.get("Content-Type", "").split(";")[0].strip().lower() != "application/json":
        return JSONResponse({"error": "Use application/json."}, status_code=415, headers=NO_CACHE)

    query = request.query_params
    raw_id = query.get("inspect", "")
    inspect = int(raw_id) if raw_id.isascii() and raw_id.isdecimal() and len(raw_id) <= 18 else None
    filter_by = "dead" if query.get("filter") == "dead" else "all"
    try:
        raw = bytearray()
        async for chunk in request.stream():
            if len(raw) + len(chunk) > MAX_BODY:
                return JSONResponse({"error": "Demo request is too large."}, status_code=413, headers=NO_CACHE)
            raw.extend(chunk)
        body = json.loads(raw)
        if not isinstance(body, dict):
            raise ValueError("Expected a JSON object.")
        uri = os.environ.get("DATABASE_URL")
        if uri:
            raw_sid = request.cookies.get(COOKIE, "")
            try:
                sid = UUID(raw_sid, version=None)
                if sid.version != 4:
                    raise ValueError("Not a session UUID")
            except (ValueError, AttributeError):
                sid = uuid4()
            result = await run_in_threadpool(_postgres_request, uri, sid, path, body, inspect, filter_by)
            response = JSONResponse(result, headers=NO_CACHE)
            if str(sid) != raw_sid:
                response.set_cookie(COOKIE, str(sid), max_age=86400, httponly=True, samesite="lax",
                                    secure=bool(os.environ.get("VERCEL")) or request.url.scheme == "https")
            return response
        result, state = await run_in_threadpool(invoke, body.get("state"), path, body, inspect, filter_by)
        return JSONResponse({**result, "state": state}, headers=NO_CACHE)
    except QueueConflict as exc:
        return JSONResponse({"error": str(exc)}, status_code=409, headers=NO_CACHE)
    except (ValueError, RecursionError) as error:
        # ValueError from the browser state contains only non-sensitive errors. A
        # decoding error could echo client content, so use a generic message there.
        detail = str(error) if type(error) is ValueError and len(str(error)) < 250 else "Malformed demo request."
        return JSONResponse({"error": detail}, status_code=400, headers=NO_CACHE)
    except Exception as exc:
        # Never return or log connection credentials. Operator notes identify the
        # required table privilege and ways to check the configured database.
        logger.warning("QueueMeter storage request failed (%s)", type(exc).__name__)
        return JSONResponse({"error": "Hosted storage temporarily unavailable. Check deployment settings."},
                            status_code=503, headers=NO_CACHE)
