"""Entry point: python -m calib_access --config routing.json --port 8080"""

from __future__ import annotations

import argparse
import logging

from aiohttp import web

from .backends import BackendPool
from .changelog import ChangeLog
from .router import Router
from .server import make_app


def main() -> None:
    parser = argparse.ArgumentParser(prog="calib_access")
    parser.add_argument("--config", required=True, help="path to the routing config JSON")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--log-level", default="INFO")
    parser.add_argument(
        "--workspace-data-dir",
        default=None,
        help="optional release-workspace data directory; mounts /v1/workspaces on this same port",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=args.log_level,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    pool = BackendPool()
    log = ChangeLog()
    router = Router(args.config, pool, log)

    workspace_registry = None
    if args.workspace_data_dir:
        from .workspace.registry import WorkspaceRegistry

        workspace_registry = WorkspaceRegistry(args.workspace_data_dir)

    app = make_app(router, workspace_registry=workspace_registry)

    async def on_cleanup(app: web.Application) -> None:
        await pool.close()
        if workspace_registry is not None:
            workspace_registry.close_all()

    app.on_cleanup.append(on_cleanup)
    web.run_app(app, host=args.host, port=args.port, print=None)


if __name__ == "__main__":
    main()
