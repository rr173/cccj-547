"""HTTP API for the calibration access layer (aiohttp).

Business API (used by stations and by the alarm-analysis side):

    PUT    /v1/sites/{site}/buckets/{bucket}/keys/{key}   write calibration value (raw body)
    GET    /v1/sites/{site}/buckets/{bucket}/keys/{key}   read current value (404 if absent)
    DELETE /v1/sites/{site}/buckets/{bucket}/keys/{key}   delete calibration value
    POST   /v1/sites/{site}/cursor                        cursor tracking the site from now
    GET    /v1/sites/{site}/changes?cursor=..&wait=..     ordered changes after the cursor

Operations API (used by the operator):

    POST   /admin/migrate            {"site": "site-a"} -> start online takeover
    GET    /admin/migrations[/{site}]  progress; source_retirable tells when the
                                     old storage can be decommissioned
    POST   /admin/reload             smooth reload of the routing config file
    GET    /admin/routes             effective routing table
    GET    /admin/changes/{site}     full change-log dump (debugging/auditing)
    GET    /healthz
"""

from __future__ import annotations

import base64
import logging

from aiohttp import web

from .changelog import Change
from .errors import (
    BadCursorError,
    CalibrationNotFoundError,
    ConfigError,
    MigrationConflictError,
    MigrationStateError,
    UnknownSiteError,
)
from .router import Router

logger = logging.getLogger(__name__)

MAX_WAIT_SECONDS = 60.0
MAX_LIMIT = 1000


def _change_json(change: Change) -> dict:
    return {
        "cursor": change.cursor,
        "seq": change.seq,
        "site": change.site,
        "bucket": change.bucket,
        "key": change.key,
        "op": change.op,
        "value": base64.b64encode(change.value).decode("ascii") if change.value is not None else None,
    }


def _json(data: object, status: int = 200) -> web.Response:
    return web.json_response(data, status=status)


@web.middleware
async def error_middleware(request: web.Request, handler):
    try:
        return await handler(request)
    except CalibrationNotFoundError as exc:
        return _json({"error": str(exc)}, status=404)
    except UnknownSiteError as exc:
        return _json({"error": str(exc)}, status=404)
    except BadCursorError as exc:
        return _json({"error": str(exc)}, status=400)
    except MigrationConflictError as exc:
        return _json({"error": str(exc)}, status=409)
    except (MigrationStateError, ConfigError) as exc:
        return _json({"error": str(exc)}, status=400)
    except web.HTTPException:
        raise
    except Exception as exc:  # noqa: BLE001 - never leak a bare 500 without a body
        logger.exception("unhandled error on %s %s", request.method, request.path)
        return _json({"error": f"{type(exc).__name__}: {exc}"}, status=500)


def _router(request: web.Request) -> Router:
    return request.app["router"]


# ---------------------------------------------------------------------------
# business API
# ---------------------------------------------------------------------------
async def put_value(request: web.Request) -> web.Response:
    site = request.match_info["site"]
    bucket = request.match_info["bucket"]
    key = request.match_info["key"]
    value = await request.read()
    change = await _router(request).put(site, bucket, key, value)
    return _json({"status": "ok", "seq": change.seq, "cursor": change.cursor})


async def get_value(request: web.Request) -> web.Response:
    site = request.match_info["site"]
    bucket = request.match_info["bucket"]
    key = request.match_info["key"]
    value = await _router(request).get(site, bucket, key)
    return web.Response(body=value, content_type="application/octet-stream")


async def delete_value(request: web.Request) -> web.Response:
    site = request.match_info["site"]
    bucket = request.match_info["bucket"]
    key = request.match_info["key"]
    change = await _router(request).delete(site, bucket, key)
    return _json({"status": "ok", "seq": change.seq, "cursor": change.cursor})


async def create_cursor(request: web.Request) -> web.Response:
    site = request.match_info["site"]
    cursor = await _router(request).cursor_now(site)
    return _json({"cursor": cursor})


async def get_changes(request: web.Request) -> web.Response:
    site = request.match_info["site"]
    cursor = request.query.get("cursor")
    if cursor is None:
        return _json({"error": "missing required query parameter: cursor"}, status=400)
    try:
        wait = min(max(float(request.query.get("wait", "20")), 0.0), MAX_WAIT_SECONDS)
        limit = min(max(int(request.query.get("limit", "100")), 1), MAX_LIMIT)
    except ValueError:
        return _json({"error": "invalid wait/limit parameter"}, status=400)
    found, latest = await _router(request).changes(site, cursor, limit, wait)
    return _json({"changes": [_change_json(c) for c in found], "latest_cursor": latest})


# ---------------------------------------------------------------------------
# operations API
# ---------------------------------------------------------------------------
async def start_migration(request: web.Request) -> web.Response:
    try:
        body = await request.json()
    except Exception:  # noqa: BLE001 - empty/invalid JSON body
        body = {}
    site = body.get("site")
    if not site:
        return _json({"error": "missing required field: site"}, status=400)
    target = body.get("target_servers")
    if target is not None and (not isinstance(target, list) or not all(isinstance(s, str) for s in target)):
        return _json({"error": "target_servers must be a list of URLs"}, status=400)
    migration = _router(request).start_migration(site, target)
    return _json(migration.status(), status=202)


async def list_migrations(request: web.Request) -> web.Response:
    return _json({"migrations": _router(request).migrations_view()})


async def migration_status(request: web.Request) -> web.Response:
    migration = _router(request).migration_status(request.match_info["site"])
    return _json(migration.status())


async def reload_config(request: web.Request) -> web.Response:
    router = _router(request)
    router.reload_from_disk()
    return _json({"status": "ok", "routes": router.routes_view()})


async def list_routes(request: web.Request) -> web.Response:
    return _json({"routes": _router(request).routes_view()})


async def dump_changes(request: web.Request) -> web.Response:
    site = request.match_info["site"]
    router = _router(request)
    router.current_route(site)  # 404 for unknown sites
    try:
        after = max(int(request.query.get("after", "0")), 0)
        limit = min(max(int(request.query.get("limit", "10000")), 1), 100000)
    except ValueError:
        return _json({"error": "invalid after/limit parameter"}, status=400)
    found = router.log.entries_after(site, after, limit)
    return _json({"changes": [_change_json(c) for c in found], "last_seq": router.log.last_seq(site)})


async def healthz(request: web.Request) -> web.Response:
    return _json({"status": "ok"})


def make_app(router: Router, workspace_registry=None) -> web.Application:
    app = web.Application(middlewares=[error_middleware])
    app["router"] = router
    key_pat = r"{key:[-/_=\.a-zA-Z0-9]+}"
    app.router.add_put(f"/v1/sites/{{site}}/buckets/{{bucket}}/keys/{key_pat}", put_value)
    app.router.add_get(f"/v1/sites/{{site}}/buckets/{{bucket}}/keys/{key_pat}", get_value)
    app.router.add_delete(f"/v1/sites/{{site}}/buckets/{{bucket}}/keys/{key_pat}", delete_value)
    app.router.add_post("/v1/sites/{site}/cursor", create_cursor)
    app.router.add_get("/v1/sites/{site}/changes", get_changes)
    app.router.add_post("/admin/migrate", start_migration)
    app.router.add_get("/admin/migrations", list_migrations)
    app.router.add_get("/admin/migrations/{site}", migration_status)
    app.router.add_post("/admin/reload", reload_config)
    app.router.add_get("/admin/routes", list_routes)
    app.router.add_get("/admin/changes/{site}", dump_changes)
    app.router.add_get("/healthz", healthz)
    if workspace_registry is not None:
        # Optional release-workspace subsystem (stdlib durable store behind the
        # same /v1/workspaces contract as the standalone ws_server).
        from .workspace.aiohttp_app import add_workspace_routes

        add_workspace_routes(app, workspace_registry)
    return app
