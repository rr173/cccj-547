"""Background sender: durable queue -> JetStream with exactly-once recovery.

The sender is a single worker thread running its own asyncio event loop and one
nats-py connection.  It processes records in local acceptance order, which keeps
per-source (indeed global) stream order aligned with the order acceptances were
durable.

For every not-yet-delivered record it performs **reconcile before publish**:

1. look up the unique keyed subject with ``get_last_msg``; if the original
   message is already in the stream (server wrote it but the ack was lost, or a
   previous process died after the write), verify the body hash and adopt the
   real stream sequence -- no second publish, regardless of whether the server
   dedup window has expired;
2. otherwise publish with a stable ``Nats-Msg-Id`` (server-side dedup fast path
   inside the window) and correlation headers, then persist the receipt
   (sequence) **before** any caller can observe "delivered".

All connection/request failures are retried with backoff; the local queue keeps
accepting meanwhile.
"""

from __future__ import annotations

import asyncio
import hashlib
import threading
import time
from typing import Any, Callable, Optional

from .store import QueueStore, sha256_bytes
from .subjects import (
    HDR_ACCEPT_ID,
    HDR_BODY_SHA256,
    HDR_KEY,
    HDR_MSG_ID,
    HDR_ORDER,
    HDR_SOURCE,
    msg_id_for,
    subject_for,
)

try:  # nats-py is provided by the workspace checkout on PYTHONPATH
    import nats
    from nats.js.errors import NotFoundError as JsNotFoundError
except Exception:  # pragma: no cover - allows store/HTTP tests without nats
    nats = None  # type: ignore[assignment]
    JsNotFoundError = Exception  # type: ignore[assignment,misc]


class ReconcileBodyMismatch(Exception):
    """The stream message found for a key has a different body hash."""


class SenderThread(threading.Thread):
    def __init__(
        self,
        store: QueueStore,
        nats_url: str,
        stream: str,
        subject_prefix: str,
        publish_timeout: float = 6.0,
        log: Optional[Callable[[str], None]] = None,
    ):
        super().__init__(name="fieldqueue-sender", daemon=True)
        self.store = store
        self.nats_url = nats_url
        self.stream = stream
        self.prefix = subject_prefix
        self.publish_timeout = publish_timeout
        self.log = log or (lambda msg: print(f"[fieldqueue-sender] {msg}", flush=True))

        self.loop: Optional[asyncio.AbstractEventLoop] = asyncio.new_event_loop()
        self._loop_ready = threading.Event()
        self._stop = threading.Event()

        self.connected = False
        self.last_error: Optional[str] = None
        self.consecutive_failures = 0
        self.published = 0
        self.reconciled = 0

        self._nc: Any = None
        self._js: Any = None
        self._jsm: Any = None

    # ----------------------------------------------------------- thread control

    def stop(self) -> None:
        self._stop.set()
        # Force the loop to unwind even if a NATS call with its own timeout is
        # in flight; the thread's run() cleans up pending tasks.
        loop = self.loop
        if loop is not None and loop.is_running():
            try:
                loop.call_soon_threadsafe(loop.stop)
            except RuntimeError:
                pass

    def call_async(self, coro: Any, timeout: float = 10.0) -> Any:
        """Run a coroutine on the sender loop and wait for its result."""
        if self.loop is None or not self._loop_ready.wait(timeout=5):
            raise RuntimeError("sender loop is not running")
        fut = asyncio.run_coroutine_threadsafe(coro, self.loop)
        return fut.result(timeout=timeout)

    def run(self) -> None:  # threading.Thread entry
        assert self.loop is not None
        asyncio.set_event_loop(self.loop)
        try:
            self.loop.run_until_complete(self._main())
        except Exception as exc:  # pragma: no cover
            # A forced stop() calls loop.stop() to interrupt in-flight NATS
            # calls; run_until_complete then raises RuntimeError by design.
            if not self._stop.is_set():
                self.log(f"sender loop exited: {type(exc).__name__}: {exc}")
        finally:
            try:
                pending = [t for t in asyncio.all_tasks(self.loop) if not t.done()]
                for task in pending:
                    task.cancel()
                if pending:
                    self.loop.run_until_complete(
                        asyncio.gather(*pending, return_exceptions=True)
                    )
            except Exception:
                pass
            try:
                self.loop.close()
            except Exception:
                pass
            self.loop = None

    async def _interruptible_sleep(self, seconds: float) -> None:
        deadline = time.monotonic() + seconds
        while not self._stop.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            await asyncio.sleep(min(0.1, remaining))

    async def _nats_error_cb(self, exc: Exception) -> None:
        self.last_error = f"nats error: {type(exc).__name__}: {exc}"
        self.log(self.last_error)

    async def _nats_disconnected_cb(self) -> None:
        self.connected = False
        self.log("NATS disconnected; queue keeps accepting, sender will retry")

    async def _nats_reconnected_cb(self) -> None:
        self.connected = True
        self.consecutive_failures = 0
        self.log("NATS reconnected")

    # ------------------------------------------------------------------- main

    async def _main(self) -> None:
        self._loop_ready.set()
        backoff = 0.5
        while not self._stop.is_set():
            if nats is None:
                self.connected = False
                self.last_error = "nats-py is not importable on PYTHONPATH"
                await self._interruptible_sleep(2.0)
                continue
            nc = None
            try:
                nc = await nats.connect(
                    self.nats_url,
                    name="fieldqueue-gateway",
                    connect_timeout=5.0,
                    allow_reconnect=True,
                    reconnect_time_wait=1.0,
                    max_reconnect_attempts=10**6,
                    ping_interval=15,
                    max_outstanding_pings=4,
                    error_cb=self._nats_error_cb,
                    disconnected_cb=self._nats_disconnected_cb,
                    reconnected_cb=self._nats_reconnected_cb,
                )
                self._nc = nc
                self._js = nc.jetstream()
                self._jsm = nc.jsm(timeout=3.0)
                self.connected = True
                self.last_error = None
                self.consecutive_failures = 0
                backoff = 0.5
                self.log(f"connected to {self.nats_url}; stream={self.stream}")
                await self._worker()
            except Exception as exc:
                self.connected = False
                self.last_error = f"{type(exc).__name__}: {exc}"
                self.log(f"connection loop error: {self.last_error}")
            finally:
                self._nc = None
                self._js = None
                self._jsm = None
                self.connected = False
                if nc is not None:
                    try:
                        await nc.close()
                    except Exception:
                        pass
            if self._stop.is_set():
                break
            await self._interruptible_sleep(backoff)
            backoff = min(backoff * 2, 8.0)

    async def _worker(self) -> None:
        while not self._stop.is_set():
            due = self.store.due_records(limit=1)
            if not due:
                await asyncio.sleep(0.15)
                continue
            rec = due[0]
            try:
                how_seq = await self._deliver_one(rec)
                self.consecutive_failures = 0
                if how_seq[0] == "reconcile":
                    self.reconciled += 1
                else:
                    self.published += 1
            except ReconcileBodyMismatch as exc:
                # Never republish a key whose stream copy has different bytes;
                # surface and keep retrying (operator intervention required).
                self.last_error = f"reconcile body mismatch key={rec['key']}: {exc}"
                self.log(f"FATAL {self.last_error}")
                await self._interruptible_sleep(2.0)
            except Exception as exc:
                self.consecutive_failures += 1
                self.last_error = f"{type(exc).__name__}: {exc}"
                self.log(
                    f"delivery retry for {rec['source']}/{rec['aid']} "
                    f"(order={rec['order']}, failures={self.consecutive_failures}): {self.last_error}"
                )
                await self._interruptible_sleep(min(0.5 * self.consecutive_failures, 4.0))
                if self.consecutive_failures >= 8:
                    # Force a fresh connection/manager rather than spinning on a
                    # possibly dead client.
                    raise

    # ------------------------------------------------------------- delivery

    async def _find_existing(self, subject: str) -> Optional[Any]:
        assert self._jsm is not None
        try:
            return await self._jsm.get_last_msg(self.stream, subject)
        except JsNotFoundError:
            return None

    async def _deliver_one(self, rec: dict[str, Any]) -> tuple[str, int]:
        key = rec["key"]
        subject = subject_for(self.prefix, rec["source"], rec["aid"])

        # Step 1: reconcile against the stream.  This is what makes delivery
        # exactly-once after lost acks, dedup-window expiry and process restart.
        existing = await self._find_existing(subject)
        if existing is not None:
            actual_sha = sha256_bytes(existing.data or b"")
            if actual_sha != rec["sha"]:
                raise ReconcileBodyMismatch(
                    f"stream seq={existing.seq} sha={actual_sha[:12]} != "
                    f"local sha={rec['sha'][:12]}"
                )
            self.store.record_receipt(key, int(existing.seq), how="reconcile")
            self.log(
                f"reconciled {rec['source']}/{rec['aid']} -> stream seq "
                f"{existing.seq} (original message recovered)"
            )
            return "reconcile", int(existing.seq)

        # Step 2: first known publication (or the stream was definitively empty
        # for this key).  Stable Msg-Id gives server-side dedup inside the
        # window as defense in depth.
        body = self.store.read_blob(rec["sha"])
        if body is None:
            raise RuntimeError(
                f"body blob missing for key {key} sha={rec['sha']} "
                "(record is still accepted; refusing to publish without bytes)"
            )
        headers = {
            HDR_MSG_ID: msg_id_for(key),
            HDR_KEY: key,
            HDR_SOURCE: _header_token(rec["source"]),
            HDR_ACCEPT_ID: _header_token(rec["aid"]),
            HDR_BODY_SHA256: rec["sha"],
            HDR_ORDER: str(rec["order"]),
        }
        assert self._js is not None
        ack = await self._js.publish(
            subject,
            body,
            headers=headers,
            timeout=self.publish_timeout,
            stream=self.stream,
        )
        how = "publish-duplicate" if getattr(ack, "duplicate", False) else "publish"
        self.store.record_receipt(key, int(ack.seq), how=how)
        self.log(
            f"published {rec['source']}/{rec['aid']} order={rec['order']} "
            f"-> stream seq {ack.seq} ({how})"
        )
        return how, int(ack.seq)

    # -------------------------------------------------------------- verify

    def verify(self, source: str, accept_id: str, timeout: float = 8.0) -> dict[str, Any]:
        return self.call_async(self._verify_async(source, accept_id), timeout=timeout)

    async def _verify_async(self, source: str, accept_id: str) -> dict[str, Any]:
        rec = self.store.status(source, accept_id)
        if rec is None:
            from .store import UnknownAcceptance

            raise UnknownAcceptance(source, accept_id)
        base = {
            "source": source,
            "accept_id": accept_id,
            "record_state": rec["state"],
            "recorded_seq": rec["seq"],
            "expected_sha256": rec["sha"],
            "subject": subject_for(self.prefix, source, accept_id),
        }
        if nats is None or not self.connected or self._jsm is None:
            return {
                **base,
                "verification": "temporarily_unverifiable",
                "reason": "jetstream_disconnected",
            }
        try:
            msg = await asyncio.wait_for(
                self._jsm.get_last_msg(self.stream, base["subject"]), timeout=4.0
            )
        except JsNotFoundError:
            return {**base, "verification": "missing", "reason": "no_message_at_subject"}
        except Exception as exc:
            return {
                **base,
                "verification": "temporarily_unverifiable",
                "reason": f"{type(exc).__name__}: {exc}",
            }
        actual = sha256_bytes(msg.data or b"")
        matches = actual == rec["sha"]
        return {
            **base,
            "verification": "verified" if matches else "mismatch",
            "matches": matches,
            "stream_seq": int(msg.seq),
            "actual_sha256": actual,
        }

    def stats_extra(self) -> dict[str, Any]:
        return {
            "nats_connected": bool(self.connected),
            "sender_last_error": self.last_error,
            "sender_published": self.published,
            "sender_reconciled": self.reconciled,
        }


def _header_token(value: str) -> str:
    # Headers must be ASCII; subjects.encode_token is the same safe encoding.
    from .subjects import encode_token

    return encode_token(value)
