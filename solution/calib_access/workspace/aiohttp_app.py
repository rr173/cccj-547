"""Optional aiohttp mounting of the release workspace API.

The dependency-free stdlib server (``python -m calib_access.workspace``) is
the reference runtime and what the acceptance harness drives.  This adapter
adds the same :mod:`calib_access.workspace.api` contract to the original
aiohttp access-layer application when aiohttp/nats are installed, so a
deployment that already runs ``python -m calib_access --config ...`` can serve
workspace endpoints on its existing port.
"""

from __future__ import annotations

import asyncio
import logging

from aiohttp import web

from .api import handle_request
from .registry import WorkspaceRegistry

logger = logging.getLogger(__name__)

_WS_ROUTE_TAIL = r"/v1/workspaces{tail:.*}"
_WS_ROUTE_TAIL_SINGULAR = r"/v1/workspace{tail:.*}"


def _response_from_api(resp) -> web.Response:
    content_type = resp.content_type
    charset = None
    if ";" in content_type:
        main, _, params = content_type.partition(";")
        content_type = main.strip()
        for param in params.split(";"):
            if param.strip().lower().startswith("charset="):
                charset = param.split("=", 1)[1].strip()
    kwargs: dict[str, object] = {
        "status": resp.status,
        "body": resp.body,
        "content_type": content_type,
        "headers": dict(resp.headers),
    }
    if charset:
        kwargs["charset"] = charset
    return web.Response(**kwargs)  # type: ignore[arg-type]


def add_workspace_routes(app: web.Application, registry: WorkspaceRegistry) -> None:
    app["workspace_registry"] = registry

    async def _dispatch(request: web.Request) -> web.Response:
        body = await request.read()
        headers = {key: value for key, value in request.headers.items()}
        # The store is synchronous and does file I/O; keep the event loop free.
        api_response = await asyncio.to_thread(
            handle_request, registry, request.method, request.path_qs, headers, body
        )
        return _response_from_api(api_response)

    for route in (_WS_ROUTE_TAIL, _WS_ROUTE_TAIL_SINGULAR):
        for method in ("GET", "POST", "PUT", "DELETE", "PATCH"):
            app.router.add_route(method, route, _dispatch)
    logger.info("release workspace routes mounted under /v1/workspaces on the aiohttp app")
