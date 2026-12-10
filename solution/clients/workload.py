"""Continuous calibration workload client for one site.

Issues puts / deletes / gets against the access layer at a fixed rate,
interleaving reads with writes.  Every confirmed mutation's sequence
number (returned by the access layer) is recorded, and every successful
write is immediately read back -- a violation of read-your-writes or any
unexpected HTTP failure is counted and makes the process exit non-zero.

The client is the only business writer for its site (apart from keys the
operator drives directly), so its expectation map is authoritative: a GET
must return exactly the last confirmed value, or 404 after a delete.

Environment:
    ACCESS_URL      e.g. http://access:8080
    SITE            e.g. site-a
    BUCKET          logical bucket (default: calib)
    KEYS            comma-separated probe keys
    RATE_PER_SEC    op rate (default: 5)
    RUN_SECONDS     0 = run until SIGTERM (default: 0)
    LOG_FILE        JSONL op log path
    EXPECTED_FILE   final expectation map output path
    CLIENT_ID       identifier embedded in values
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
import random
import secrets
import signal
import sys
import time

import aiohttp

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger("workload")


class Client:
    def __init__(self) -> None:
        self.base = os.environ["ACCESS_URL"].rstrip("/")
        self.site = os.environ["SITE"]
        self.bucket = os.environ.get("BUCKET", "calib")
        self.keys = [k.strip() for k in os.environ["KEYS"].split(",") if k.strip()]
        self.rate = float(os.environ.get("RATE_PER_SEC", "5"))
        self.run_seconds = float(os.environ.get("RUN_SECONDS", "0"))
        self.log_file = os.environ["LOG_FILE"]
        self.expected_file = os.environ["EXPECTED_FILE"]
        self.client_id = os.environ.get("CLIENT_ID", f"client-{self.site}")
        self.expected: dict[str, bytes | None] = {}
        self.known: set[str] = set()
        self.counter = 0
        self.stats = {
            "puts": 0,
            "deletes": 0,
            "gets": 0,
            "unexpected_failures": 0,
            "mismatches": 0,
        }
        self.stop_event = asyncio.Event()
        self.started_at = time.monotonic()

    def key_url(self, key: str) -> str:
        return f"{self.base}/v1/sites/{self.site}/buckets/{self.bucket}/keys/{key}"

    def record(self, **fields) -> None:
        fields.setdefault("ts", time.time())
        fields.setdefault("client", self.client_id)
        fields.setdefault("site", self.site)
        with open(self.log_file, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(fields) + "\n")

    def unexpected(self, op: str, key: str, detail: str) -> None:
        self.stats["unexpected_failures"] += 1
        self.record(event="unexpected_failure", op=op, key=key, detail=detail)
        logger.error("unexpected failure on %s %s: %s", op, key, detail)

    def mismatch(self, key: str, detail: str) -> None:
        self.stats["mismatches"] += 1
        self.record(event="mismatch", key=key, detail=detail)
        logger.error("mismatch on %s: %s", key, detail)

    async def wait_ready(self, session: aiohttp.ClientSession) -> None:
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            try:
                async with session.get(f"{self.base}/healthz", timeout=aiohttp.ClientTimeout(total=3)) as resp:
                    if resp.status == 200:
                        return
            except Exception:
                pass
            await asyncio.sleep(1)
        raise RuntimeError("access layer did not become ready")

    async def verify_get(self, session: aiohttp.ClientSession, key: str) -> None:
        """Read-after-write / steady-state check against the expectation map."""
        self.stats["gets"] += 1
        try:
            async with session.get(self.key_url(key), timeout=aiohttp.ClientTimeout(total=10)) as resp:
                body = await resp.read()
                status = resp.status
        except Exception as exc:
            self.unexpected("get", key, f"{type(exc).__name__}: {exc}")
            return
        want_known = key in self.known
        want = self.expected.get(key)
        if status == 200:
            if want_known and want is None:
                self.mismatch(key, f"GET returned {body!r} but key was deleted")
            elif want_known and want != body:
                self.mismatch(key, f"GET returned {body!r}, expected {want!r}")
            else:
                self.expected[key] = body
                self.known.add(key)
                self.record(event="adopt", key=key, value=base64.b64encode(body).decode())
        elif status == 404:
            if want_known and want is not None:
                self.mismatch(key, f"GET returned 404, expected {want!r}")
            else:
                self.expected[key] = None
                self.known.add(key)
        else:
            self.unexpected("get", key, f"status {status}: {body!r}")

    async def do_put(self, session: aiohttp.ClientSession, key: str) -> None:
        self.counter += 1
        value = f"{self.client_id}-{self.counter:08d}-{secrets.token_hex(4)}".encode()
        self.stats["puts"] += 1
        try:
            async with session.put(
                self.key_url(key), data=value, timeout=aiohttp.ClientTimeout(total=15)
            ) as resp:
                body = await resp.read()
                status = resp.status
        except Exception as exc:
            self.unexpected("put", key, f"{type(exc).__name__}: {exc}")
            return
        if status != 200:
            self.unexpected("put", key, f"status {status}: {body!r}")
            return
        seq = json.loads(body)["seq"]
        self.expected[key] = value
        self.known.add(key)
        self.record(event="put", key=key, value=base64.b64encode(value).decode(), seq=seq)
        await self.verify_get(session, key)

    async def do_delete(self, session: aiohttp.ClientSession, key: str) -> None:
        self.stats["deletes"] += 1
        try:
            async with session.delete(self.key_url(key), timeout=aiohttp.ClientTimeout(total=15)) as resp:
                body = await resp.read()
                status = resp.status
        except Exception as exc:
            self.unexpected("delete", key, f"{type(exc).__name__}: {exc}")
            return
        if status != 200:
            self.unexpected("delete", key, f"status {status}: {body!r}")
            return
        seq = json.loads(body)["seq"]
        self.expected[key] = None
        self.known.add(key)
        self.record(event="delete", key=key, seq=seq)
        await self.verify_get(session, key)

    async def run(self) -> int:
        timeout = aiohttp.ClientTimeout(total=30)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            await self.wait_ready(session)
            logger.info("workload client %s running for site %s keys=%s", self.client_id, self.site, self.keys)
            interval = 1.0 / self.rate
            rng = random.Random(self.client_id)
            while not self.stop_event.is_set():
                if self.run_seconds and time.monotonic() - self.started_at > self.run_seconds:
                    break
                tick = time.monotonic()
                key = rng.choice(self.keys)
                present = [k for k in self.keys if self.known.__contains__(k) and self.expected.get(k) is not None]
                roll = rng.random()
                if roll < 0.55 or not present:
                    await self.do_put(session, key)
                elif roll < 0.75:
                    await self.do_delete(session, rng.choice(present))
                else:
                    await self.verify_get(session, key)
                elapsed = time.monotonic() - tick
                if elapsed < interval:
                    try:
                        await asyncio.wait_for(self.stop_event.wait(), interval - elapsed)
                    except asyncio.TimeoutError:
                        pass
        self.record(event="stats", **self.stats)
        expected_out = {
            key: ({"value": base64.b64encode(val).decode()} if val is not None else {"deleted": True})
            for key, val in self.expected.items()
            if key in self.known
        }
        with open(self.expected_file, "w", encoding="utf-8") as fh:
            json.dump(expected_out, fh, indent=2)
        logger.info("workload client %s done: %s", self.client_id, self.stats)
        return 0 if self.stats["unexpected_failures"] == 0 and self.stats["mismatches"] == 0 else 1


async def amain() -> int:
    client = Client()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, client.stop_event.set)
    return await client.run()


if __name__ == "__main__":
    sys.exit(asyncio.run(amain()))
