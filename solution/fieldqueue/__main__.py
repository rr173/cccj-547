"""``python -m fieldqueue`` -- run the restartable field outgoing gateway.

Example::

    PYTHONPATH=/workspace/solution:/workspace/nats/src \\
        python3 -m fieldqueue --data-dir ./run-queue/queue-disk \\
        --nats-url nats://127.0.0.1:4222 --stream FIELD_GATEWAY \\
        --subject-prefix field.gateway --port 8097
"""

from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import threading
import time

from .sender import SenderThread
from .server import GatewayRuntime
from .store import QueueLocked, QueueStore


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="python -m fieldqueue",
                                description="Restartable field sampling outgoing queue")
    p.add_argument("--data-dir", required=True,
                   default=os.environ.get("FIELDQUEUE_DATA_DIR"),
                   help="local durable queue directory (reopened after restart)")
    p.add_argument("--nats-url", default=os.environ.get("NATS_URL", "nats://127.0.0.1:4222"),
                   help="NATS/JetStream URL (may point at a lossy proxy)")
    p.add_argument("--stream", default=os.environ.get("FIELDQUEUE_STREAM", "FIELD_GATEWAY"),
                   help="existing persistent JetStream stream name")
    p.add_argument("--subject-prefix",
                   default=os.environ.get("FIELDQUEUE_SUBJECT_PREFIX", "field.gateway"),
                   help="gateway-dedicated subject scope; must be covered by the "
                        "stream's subjects (keyed subjects are <prefix>.<src>.<id>)")
    p.add_argument("--host", default=os.environ.get("FIELDQUEUE_HOST", "127.0.0.1"))
    p.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8097")))
    p.add_argument("--publish-timeout", type=float,
                   default=float(os.environ.get("FIELDQUEUE_PUBLISH_TIMEOUT", "6.0")))
    p.add_argument("--verbose", action="store_true")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
    )

    def log(msg: str) -> None:
        print(f"[fieldqueue {time.strftime('%H:%M:%S')}] {msg}", flush=True)

    try:
        store = QueueStore(args.data_dir)
    except QueueLocked as exc:
        log(f"FATAL: {exc}")
        return 2
    except Exception as exc:  # noqa: BLE001
        log(f"FATAL: cannot open queue store: {type(exc).__name__}: {exc}")
        return 2

    sender = SenderThread(
        store,
        nats_url=args.nats_url,
        stream=args.stream,
        subject_prefix=args.subject_prefix,
        publish_timeout=args.publish_timeout,
        log=log,
    )
    runtime = GatewayRuntime(store, sender, host=args.host, port=args.port)

    def _signal_handler(signum: int, _frame: object) -> None:
        log(f"received signal {signum}; shutting down")
        runtime.request_shutdown()

    signal.signal(signal.SIGTERM, _signal_handler)
    signal.signal(signal.SIGINT, _signal_handler)

    sender.start()
    log(
        f"gateway listening on {runtime.url} data_dir={args.data_dir} "
        f"nats={args.nats_url} stream={args.stream} prefix={args.subject_prefix}"
    )
    try:
        runtime.serve_forever()
    finally:
        runtime.close()
        log("gateway stopped")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
