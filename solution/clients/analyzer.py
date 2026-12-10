"""Alarm-analysis client: follows one site's change feed with a durable cursor.

Lifecycle (driven by env timing so the operator can rehearse a cutover):

1. Mint a from-now cursor, then long-poll the change feed, persisting the
   last processed cursor after every change.
2. After OFFLINE_AFTER_SEC, stop polling and stay offline for
   OFFLINE_FOR_SEC (the cutover happens during this window).
3. Resume as a brand-new session: re-read the persisted cursor and keep
   following.  Every confirmed change after the cursor must arrive exactly
   once, in the site's commit order -- including changes whose values were
   later overwritten, deleted or restored.

Environment:
    ACCESS_URL, SITE, BUCKET (informational), LOG_FILE, CURSOR_FILE
    OFFLINE_AFTER_SEC   follow this long before going offline (default 6)
    OFFLINE_FOR_SEC     offline window (default 22)
    RUN_SECONDS         0 = until SIGTERM (default 0)
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import sys
import time

import aiohttp

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger("analyzer")


class Analyzer:
    def __init__(self) -> None:
        self.base = os.environ["ACCESS_URL"].rstrip("/")
        self.site = os.environ["SITE"]
        self.log_file = os.environ["LOG_FILE"]
        self.cursor_file = os.environ["CURSOR_FILE"]
        self.offline_after = float(os.environ.get("OFFLINE_AFTER_SEC", "6"))
        self.offline_for = float(os.environ.get("OFFLINE_FOR_SEC", "22"))
        self.run_seconds = float(os.environ.get("RUN_SECONDS", "0"))
        self.stop_event = asyncio.Event()
        self.started_at = time.monotonic()
        self.received = 0

    def record(self, **fields) -> None:
        fields.setdefault("ts", time.time())
        fields.setdefault("site", self.site)
        with open(self.log_file, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(fields) + "\n")

    def save_cursor(self, cursor: str) -> None:
        tmp = f"{self.cursor_file}.tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(cursor)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.cursor_file)

    def load_cursor(self) -> str:
        with open(self.cursor_file, "r", encoding="utf-8") as fh:
            return fh.read().strip()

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

    async def mint_cursor(self, session: aiohttp.ClientSession) -> str:
        async with session.post(f"{self.base}/v1/sites/{self.site}/cursor") as resp:
            body = await resp.json()
            resp.raise_for_status()
            return body["cursor"]

    async def follow(self, session: aiohttp.ClientSession, cursor: str, until) -> str:
        """Long-poll changes after ``cursor``; ``until()`` says when to pause."""
        while not self.stop_event.is_set() and not until():
            try:
                async with session.get(
                    f"{self.base}/v1/sites/{self.site}/changes",
                    params={"cursor": cursor, "wait": "2", "limit": "500"},
                    timeout=aiohttp.ClientTimeout(total=10),
                ) as resp:
                    body = await resp.json()
                    if resp.status != 200:
                        self.record(event="error", detail=f"changes status {resp.status}: {body}")
                        await asyncio.sleep(1)
                        continue
            except asyncio.TimeoutError:
                continue
            except Exception as exc:
                self.record(event="error", detail=f"{type(exc).__name__}: {exc}")
                await asyncio.sleep(1)
                continue
            for change in body["changes"]:
                self.record(event="change", **change)
                cursor = change["cursor"]
                self.received += 1
                self.save_cursor(cursor)
        return cursor

    async def run(self) -> int:
        timeout = aiohttp.ClientTimeout(total=30)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            await self.wait_ready(session)
            cursor = await self.mint_cursor(session)
            self.record(event="start", cursor=cursor)
            self.save_cursor(cursor)
            logger.info("analyzer following site %s from %s", self.site, cursor)
            deadline = time.monotonic() + self.offline_after
            cursor = await self.follow(session, cursor, lambda: time.monotonic() >= deadline)
        # ---- offline window: no polling; the durable cursor is on disk ----
        self.record(event="offline", cursor=cursor)
        logger.info("analyzer offline at %s for %.0fs", cursor, self.offline_for)
        try:
            await asyncio.wait_for(self.stop_event.wait(), self.offline_for)
        except asyncio.TimeoutError:
            pass
        if self.stop_event.is_set():
            return 0
        # ---- resume as a new session with the original cursor ----
        resumed = self.load_cursor()
        self.record(event="resume", cursor=resumed)
        logger.info("analyzer resuming from %s", resumed)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            def expired() -> bool:
                return bool(self.run_seconds) and time.monotonic() - self.started_at > self.run_seconds

            await self.follow(session, resumed, expired)
        self.record(event="done", received=self.received)
        return 0


async def amain() -> int:
    analyzer = Analyzer()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, analyzer.stop_event.set)
    return await analyzer.run()


if __name__ == "__main__":
    sys.exit(asyncio.run(amain()))
