"""Zero-dependency HTTP frontend for the release workspace.

Run::

    python -m calib_access.workspace --data-dir ./ws-data --host 127.0.0.1 --port 8090
    python -m calib_access.workspace --root /var/lib/calib-ws --port 8090   # single workspace

Uses only the Python standard library so the workspace is testable in the
sealed acceptance image where no third-party packages are installed.  The
request/response contract itself lives in :mod:`calib_access.workspace.api`.
"""

from __future__ import annotations

import argparse
import logging
import signal
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .api import handle_request
from .registry import WorkspaceRegistry

logger = logging.getLogger("calib.workspace")


class WorkspaceHTTPHandler(BaseHTTPRequestHandler):
    server_version = "calib-workspace/1.0"
    protocol_version = "HTTP/1.1"

    # Quieter default logging; the harness also captures stderr to a file.
    def log_message(self, fmt: str, *args: Any) -> None:
        logger.debug("%s - %s", self.address_string(), fmt % args)

    def _serve(self) -> None:
        registry: WorkspaceRegistry = self.server.registry  # type: ignore[attr-defined]
        length = int(self.headers.get("Content-Length") or 0)
        if length < 0:
            length = 0
        if length > 256 * 1024 * 1024:
            length = 256 * 1024 * 1024  # the API rejects oversized bodies anyway
        body = self.rfile.read(length) if length else b""
        headers = {k: v for k, v in self.headers.items()}
        try:
            response = handle_request(registry, self.command, self.path, headers, body)
        except Exception:  # noqa: BLE001 - last-resort guard so the connection closes cleanly
            logger.exception("handler crashed on %s %s", self.command, self.path)
            response = None
            return
        self.send_response(response.status)
        self.send_header("Content-Type", response.content_type)
        self.send_header("Content-Length", str(len(response.body)))
        self.send_header("Server", self.server_version)
        for key, value in response.headers.items():
            self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(response.body)

    do_GET = _serve
    do_POST = _serve
    do_PUT = _serve
    do_DELETE = _serve
    do_PATCH = _serve


class WorkspaceHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, server_address: tuple[str, int], handler_class, registry: WorkspaceRegistry):
        super().__init__(server_address, handler_class)
        self.registry = registry


def build_server(args: argparse.Namespace) -> WorkspaceHTTPServer:
    if args.root:
        registry = WorkspaceRegistry(args.data_dir or str(args.root.parent), fixed_root=args.root)
    else:
        registry = WorkspaceRegistry(args.data_dir)
    httpd = WorkspaceHTTPServer((args.host, args.port), WorkspaceHTTPHandler, registry)
    return httpd


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m calib_access.workspace",
                                     description="Calibration release workspace HTTP service")
    parser.add_argument("--data-dir", default="workspace-data",
                        help="directory holding one subdirectory per workspace (default: ./workspace-data)")
    parser.add_argument("--root", default=None,
                        help="single-workspace mode: this directory IS the workspace root")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8090)
    parser.add_argument("--log-level", default="INFO")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, str(args.log_level).upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    httpd = build_server(args)
    actual_port = httpd.server_address[1]
    logger.info("calib release workspace listening on http://%s:%d (data_dir=%s root=%s)",
                args.host, actual_port, args.data_dir, args.root or "-")
    # Emit a machine-readable ready line for process supervisors/harnesses.
    print(f"CALIB_WS_READY host={args.host} port={actual_port}", flush=True)

    stop = {"done": False}

    def _shutdown(signum, frame):  # noqa: ARG001
        if stop["done"]:
            return
        stop["done"] = True
        logger.info("received signal %s, shutting down", signum)
        threading_shutdown(httpd)

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    try:
        httpd.serve_forever(poll_interval=0.2)
    finally:
        httpd.registry.close_all()
        httpd.server_close()
    return 0


def threading_shutdown(httpd: WorkspaceHTTPServer) -> None:
    import threading

    thread = threading.Thread(target=httpd.shutdown, daemon=True)
    thread.start()


if __name__ == "__main__":
    sys.exit(main())
