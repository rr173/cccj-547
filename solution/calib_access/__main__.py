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
    args = parser.parse_args()

    logging.basicConfig(
        level=args.log_level,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    pool = BackendPool()
    log = ChangeLog()
    router = Router(args.config, pool, log)
    app = make_app(router)

    async def on_cleanup(app: web.Application) -> None:
        await pool.close()

    app.on_cleanup.append(on_cleanup)
    web.run_app(app, host=args.host, port=args.port, print=None)


if __name__ == "__main__":
    main()
