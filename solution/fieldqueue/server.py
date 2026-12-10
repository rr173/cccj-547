"""HTTP front-end for the field outgoing queue (Python stdlib only).

Contract (JSON request/response except raw sample bodies)::

    GET  /healthz
    POST /v1/queue/samples          raw octet-stream + ?source=&accept_id=
                                    or JSON {"source","accept_id","body_b64"}
    GET  /v1/queue/status?source=&accept_id=
    GET  /v1/queue/verify?source=&accept_id>
    GET  /v1/queue/records
    GET  /v1/queue/stats
    POST /v1/queue/handover-lists   {"label": "..."}
    GET  /v1/queue/handover-lists
    GET  /v1/queue/handover-lists/<list_id>/read?offset=&limit=
    POST /v1/queue/reclaim          {"dry_run": false}
    GET  /v1/queue/disk
    POST /v1/admin/shutdown

The server is a ThreadingHTTPServer; the store is thread-safe and the NATS
sender runs on its own loop/thread.
"""

from __future__ import annotations

import base64
import json
import logging
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Optional

from .store import (
    BodyMismatch,
    HandoverListNotFound,
    QueueError,
    QueueLocked,
    QueueStore,
    UnknownAcceptance,
)

LOG = logging.getLogger("fieldqueue.http")


def _json_dumps(obj: Any) -> bytes:
    return (json.dumps(obj, ensure_ascii=False, sort_keys=False) + "\n").encode("utf-8")


class QueueHTTPHandler(BaseHTTPRequestHandler):
    server_version = "FieldQueue/1.0"
    protocol_version = "HTTP/1.1"

    # Quiet default access log; the gateway logs business events itself.
    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A003
        LOG.debug("%s - %s", self.address_string(), fmt % args)

    # ------------------------------------------------------------- helpers

    @property
    def store(self) -> QueueStore:
        return self.server.store  # type: ignore[attr-defined]

    @property
    def sender(self) -> Any:
        return self.server.sender  # type: ignore[attr-defined]

    def _send_json(self, status: int, obj: Any, extra_headers: Optional[dict] = None) -> None:
        data = _json_dumps(obj)
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, str(v))
        self.end_headers()
        try:
            self.wfile.write(data)
        except BrokenPipeError:
            pass

    def _send_error(self, status: int, code: str, message: str, **details: Any) -> None:
        body = {"ok": False, "error": code, "message": message}
        body.update(details)
        self._send_json(status, body)

    def _query(self) -> dict[str, str]:
        parsed = urllib.parse.urlparse(self.path)
        return {k: v[-1] for k, v in urllib.parse.parse_qs(parsed.query, keep_blank_values=True).items()}

    def _path(self) -> str:
        return urllib.parse.urlparse(self.path).path.rstrip("/") or "/"

    def _read_body(self) -> bytes:
        length = int(self.headers.get("Content-Length") or 0)
        if length < 0:
            raise QueueError("invalid Content-Length")
        if length > 256 * 1024 * 1024:  # 256 MiB hard cap per sample
            raise QueueError("sample body too large")
        chunks = []
        remaining = length
        while remaining > 0:
            chunk = self.rfile.read(min(65536, remaining))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)

    def _read_json(self) -> dict[str, Any]:
        raw = self._read_body()
        if not raw:
            return {}
        try:
            obj = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise QueueError(f"invalid JSON body: {exc}") from exc
        if not isinstance(obj, dict):
            raise QueueError("JSON body must be an object")
        return obj

    def _identity_from_request(self, query: dict[str, str], body: dict[str, Any]) -> tuple[str, str]:
        source = query.get("source") or self.headers.get("X-FQ-Source") or body.get("source")
        accept_id = (
            query.get("accept_id")
            or query.get("acceptId")
            or self.headers.get("X-FQ-Accept-Id")
            or self.headers.get("X-FQ-AcceptId")
            or body.get("accept_id")
            or body.get("acceptId")
        )
        if not source or not accept_id:
            raise QueueError("source and accept_id are required")
        return str(source), str(accept_id)

    # ------------------------------------------------------------- routing

    def do_GET(self) -> None:  # noqa: N802
        try:
            path = self._path()
            q = self._query()
            if path == "/healthz":
                self._send_json(200, {"status": "ok", "service": "field-queue",
                                      "time": time.time(), **self.sender.stats_extra()})
            elif path == "/v1/queue/stats":
                self._send_json(200, {"ok": True, **self.store.stats(),
                                      **self.sender.stats_extra()})
            elif path == "/v1/queue/records":
                self._send_json(200, {"ok": True, "records": self.store.all_records()})
            elif path == "/v1/queue/status":
                source, aid = self._identity_from_request(q, {})
                rec = self.store.status(source, aid)
                if rec is None:
                    self._send_error(404, "unknown_acceptance",
                                     f"no acceptance for ({source!r}, {aid!r})")
                else:
                    self._send_json(200, {"ok": True, **rec, **self.sender.stats_extra()})
            elif path == "/v1/queue/verify":
                source, aid = self._identity_from_request(q, {})
                try:
                    result = self.sender.verify(source, aid, timeout=8.0)
                except UnknownAcceptance:
                    self._send_error(404, "unknown_acceptance",
                                     f"no acceptance for ({source!r}, {aid!r})")
                    return
                except Exception as exc:
                    # Verification cross-check failed for transport reasons:
                    # report explicitly unverifiable rather than a false OK.
                    result = {
                        "source": source, "accept_id": aid,
                        "verification": "temporarily_unverifiable",
                        "reason": f"{type(exc).__name__}: {exc}",
                    }
                status = 200 if result.get("verification") != "mismatch" else 409
                self._send_json(status, {"ok": True, **result})
            elif path == "/v1/queue/handover-lists":
                self._send_json(200, {"ok": True, "lists": self.store.list_handover_lists()})
            elif path.startswith("/v1/queue/handover-lists/") and path.endswith("/read"):
                prefix = "/v1/queue/handover-lists/"
                list_id = path[len(prefix) : -len("/read")]
                try:
                    page = self.store.read_handover_list(
                        list_id,
                        offset=int(q.get("offset", "0")),
                        limit=int(q.get("limit", "64")),
                    )
                except HandoverListNotFound as exc:
                    self._send_error(404, "handover_list_not_found", str(exc))
                    return
                except (ValueError, QueueError) as exc:
                    self._send_error(400, "invalid_pagination", str(exc))
                    return
                self._send_json(200, {"ok": True, **page})
            elif path == "/v1/queue/disk":
                self._send_json(200, {"ok": True, "disk": self.store.disk()})
            else:
                self._send_error(404, "not_found", f"unknown path: {self.path}")
        except QueueError as exc:
            self._send_error(400, "invalid_request", str(exc))
        except Exception as exc:  # noqa: BLE001
            LOG.exception("GET %s failed", self.path)
            self._send_error(500, "internal_error", f"{type(exc).__name__}: {exc}")

    def do_POST(self) -> None:  # noqa: N802
        try:
            path = self._path()
            q = self._query()
            if path in ("/v1/queue/samples", "/v1/queue/submit", "/v1/queue/accept"):
                self._handle_submit(q)
            elif path == "/v1/queue/handover-lists":
                body = self._read_json()
                snap = self.store.open_handover_list(label=body.get("label"))
                self._send_json(201, {"ok": True, **snap})
            elif path in ("/v1/queue/reclaim", "/v1/queue/gc"):
                body = self._read_json() if (self.headers.get("Content-Length") or "0") != "0" else {}
                dry = bool(body.get("dry_run", False))
                result = self.store.reclaim(dry_run=dry)
                self._send_json(200, {"ok": True, **result})
            elif path == "/v1/admin/shutdown":
                self._send_json(200, {"ok": True, "shutting_down": True})
                runtime = getattr(self.server, "runtime", None)
                if runtime is not None:
                    threading.Thread(target=runtime.request_shutdown, daemon=True).start()
            else:
                self._send_error(404, "not_found", f"unknown path: {self.path}")
        except BodyMismatch as exc:
            self._send_error(
                409, "body_mismatch", str(exc),
                source=exc.source, accept_id=exc.accept_id,
                expected_sha256=exc.expected_sha, given_sha256=exc.given_sha,
            )
        except QueueLocked as exc:
            self._send_error(503, "queue_locked", str(exc))
        except QueueError as exc:
            self._send_error(400, "invalid_request", str(exc))
        except Exception as exc:  # noqa: BLE001
            LOG.exception("POST %s failed", self.path)
            self._send_error(500, "internal_error", f"{type(exc).__name__}: {exc}")

    def _handle_submit(self, query: dict[str, str]) -> None:
        ctype = (self.headers.get("Content-Type") or "").lower()
        if "application/json" in ctype:
            body_obj = self._read_json()
            source, accept_id = self._identity_from_request(query, body_obj)
            b64 = body_obj.get("body_b64") or body_obj.get("body_base64") or body_obj.get("value_b64")
            if b64 is None:
                raw = body_obj.get("body")
                if isinstance(raw, str):
                    data = raw.encode("utf-8")
                else:
                    raise QueueError("JSON submit requires body_b64")
            else:
                try:
                    data = base64.b64decode(str(b64), validate=True)
                except Exception as exc:
                    raise QueueError(f"invalid body_b64: {exc}") from exc
        else:
            source, accept_id = self._identity_from_request(query, {})
            data = self._read_body()

        rec = self.store.accept(source, accept_id, data)
        status = 200 if rec.get("reused") else 201
        self._send_json(status, {"ok": True, **rec})


class FieldQueueHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, address: tuple[str, int], store: QueueStore, sender: Any):
        super().__init__(address, QueueHTTPHandler)
        self.store = store
        self.sender = sender
        self.runtime: Optional["GatewayRuntime"] = None


class GatewayRuntime:
    """Wires store + sender + HTTP server and owns graceful shutdown."""

    def __init__(self, store: QueueStore, sender: Any, host: str = "127.0.0.1",
                 port: int = 8097):
        self.store = store
        self.sender = sender
        self.httpd = FieldQueueHTTPServer((host, port), store, sender)
        self.httpd.runtime = self
        self.host = host
        self.port = self.httpd.server_address[1]
        self._shutdown_started = threading.Event()

    def serve_forever(self) -> None:
        self.httpd.serve_forever(poll_interval=0.4)

    def request_shutdown(self) -> None:
        if self._shutdown_started.is_set():
            return
        self._shutdown_started.set()

        def _do() -> None:
            try:
                self.httpd.shutdown()
            except Exception:
                LOG.exception("http shutdown error")
            try:
                self.sender.stop()
            except Exception:
                pass

        threading.Thread(target=_do, name="fq-shutdown", daemon=True).start()

    def close(self) -> None:
        try:
            self.httpd.server_close()
        except Exception:
            pass
        try:
            self.sender.stop()
            self.sender.join(timeout=15)
        except Exception:
            pass
        try:
            self.store.close()
        except Exception:
            pass

    @property
    def url(self) -> str:
        return f"http://{self.host}:{self.port}"
