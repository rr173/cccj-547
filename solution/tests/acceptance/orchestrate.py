"""Acceptance orchestrator: drives the full online-takeover scenario and verifies it.

Scenario (all timings in seconds, env-tunable):

1. Wait for the access layer, then seed both JetStream instances DIRECTLY
   (bypassing the access layer) with pre-existing calibration values:
   site-a's instance gets calib/probe-7=11 and calib/probe-seed=seed-a,
   site-b's instance gets the same logical bucket/keys with 22 / seed-b.
2. Wait until both workload clients are writing (change log grows).
3. POST /admin/reload (smooth reload under traffic).
4. POST /admin/migrate {site: site-a}; once COPYING, drive the probe-7
   story on site-a through the business API: put 12 -> delete -> put 11.
5. Poll until COMPLETED and source_retirable; POST /admin/reload again
   (the migration rewrote the config file; reload must keep the flip).
6. Stop the source JetStream (via --source-stop-cmd).
7. Let everything run; the analyzer (offline during the window) resumes
   with its old cursor by itself.  Then stop clients (--clients-stop-cmd).
8. Verify:
   - workload clients: zero unexpected failures, zero mismatches;
   - the site change logs equal the confirmed business writes exactly
     (order + content; migration copies never appear);
   - the analyzer received exactly the site's confirmed changes after its
     cursor, in order, no gaps/dups, and caught up after resuming;
   - final current values on both sites match the confirmed writes
     (read through the access layer, source already down).

Exit code 0 iff every check passes.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import json
import logging
import os
import subprocess
import sys
import time
from pathlib import Path

import aiohttp

import nats

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger("orchestrator")

SITE_A = "site-a"
SITE_B = "site-b"
BUCKET = "calib"
SPECIAL_KEY = "probe-7"
SEED_KEY = "probe-seed"
RESUME_PROBE_KEY = "probe-resume"


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


class Failure(Exception):
    pass


class Orchestrator:
    def __init__(self, args) -> None:
        self.args = args
        self.base = args.access_url.rstrip("/")
        self.run_dir = Path(args.run_dir)
        self.failures: list[str] = []
        self.special_ops: list[dict] = []  # operator-driven site-a writes
        self.resume_probe: dict | None = None
        self.t0 = time.monotonic()

    def log(self, msg: str, *fmt) -> None:
        logger.info("[t=%5.1fs] " + msg, time.monotonic() - self.t0, *fmt)

    def check(self, cond: bool, label: str, detail: str = "") -> None:
        if cond:
            self.log("CHECK PASS: %s", label)
        else:
            self.failures.append(f"{label}: {detail}")
            self.log("CHECK FAIL: %s -- %s", label, detail)

    # ------------------------------------------------------------------
    async def wait_health(self, session: aiohttp.ClientSession) -> None:
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            try:
                async with session.get(f"{self.base}/healthz", timeout=aiohttp.ClientTimeout(total=3)) as resp:
                    if resp.status == 200:
                        self.log("access layer healthy")
                        return
            except Exception:
                pass
            await asyncio.sleep(1)
        raise Failure("access layer never became healthy")

    async def seed(self) -> None:
        """Pre-existing values, written straight to both JetStream instances."""
        for servers, probe7, seed in (
            (self.args.source_servers, b"11", b"seed-a"),
            (self.args.target_servers, b"22", b"seed-b"),
        ):
            nc = await nats.connect(servers)
            js = nc.jetstream()
            try:
                kv = await js.key_value(BUCKET)
            except Exception:
                kv = await js.create_key_value(bucket=BUCKET)
            await kv.put(SPECIAL_KEY, probe7)
            await kv.put(SEED_KEY, seed)
            await nc.close()
            self.log("seeded %s: %s=%s %s=%s", servers, SPECIAL_KEY, probe7, SEED_KEY, seed)

    async def admin_changes(self, session: aiohttp.ClientSession, site: str) -> list[dict]:
        async with session.get(f"{self.base}/admin/changes/{site}") as resp:
            body = await resp.json()
            resp.raise_for_status()
            return body["changes"]

    async def wait_for_writes(self, session: aiohttp.ClientSession) -> None:
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            a = await self.admin_changes(session, SITE_A)
            b = await self.admin_changes(session, SITE_B)
            if len(a) >= 3 and len(b) >= 3:
                self.log("both clients writing (site-a seq=%d, site-b seq=%d)", len(a), len(b))
                return
            await asyncio.sleep(0.5)
        raise Failure("workload clients did not start writing")

    async def put(self, session: aiohttp.ClientSession, site: str, key: str, value: bytes) -> dict:
        async with session.put(
            f"{self.base}/v1/sites/{site}/buckets/{BUCKET}/keys/{key}", data=value
        ) as resp:
            body = await resp.json()
            if resp.status != 200:
                raise Failure(f"put {site}/{key} failed: {resp.status} {body}")
            return body

    async def delete(self, session: aiohttp.ClientSession, site: str, key: str) -> dict:
        async with session.delete(f"{self.base}/v1/sites/{site}/buckets/{BUCKET}/keys/{key}") as resp:
            body = await resp.json()
            if resp.status != 200:
                raise Failure(f"delete {site}/{key} failed: {resp.status} {body}")
            return body

    async def get(self, session: aiohttp.ClientSession, site: str, key: str) -> bytes | None:
        async with session.get(f"{self.base}/v1/sites/{site}/buckets/{BUCKET}/keys/{key}") as resp:
            if resp.status == 404:
                return None
            resp.raise_for_status()
            return await resp.read()

    async def reload(self, session: aiohttp.ClientSession) -> None:
        async with session.post(f"{self.base}/admin/reload") as resp:
            body = await resp.json()
            if resp.status != 200:
                raise Failure(f"reload failed: {resp.status} {body}")
            self.log("routing reloaded: %s", [r["site"] for r in body["routes"]])

    async def migrate(self, session: aiohttp.ClientSession) -> None:
        async with session.post(f"{self.base}/admin/migrate", json={"site": SITE_A}) as resp:
            body = await resp.json()
            if resp.status != 202:
                raise Failure(f"migrate failed: {resp.status} {body}")
            self.log("migration started: %s", body["state"])

    async def migration_status(self, session: aiohttp.ClientSession) -> dict:
        async with session.get(f"{self.base}/admin/migrations/{SITE_A}") as resp:
            body = await resp.json()
            resp.raise_for_status()
            return body

    async def special_sequence(self, session: aiohttp.ClientSession) -> None:
        """probe-7 on site-a: 11 -> 12 -> deleted -> 11, during the copy phase."""
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            status = await self.migration_status(session)
            if status["state"] in ("copying", "finalizing"):
                break
            await asyncio.sleep(0.05)
        r1 = await self.put(session, SITE_A, SPECIAL_KEY, b"12")
        r2 = await self.delete(session, SITE_A, SPECIAL_KEY)
        r3 = await self.put(session, SITE_A, SPECIAL_KEY, b"11")
        self.special_ops = [
            {"op": "put", "key": SPECIAL_KEY, "value": b64(b"12"), "seq": r1["seq"]},
            {"op": "del", "key": SPECIAL_KEY, "value": None, "seq": r2["seq"]},
            {"op": "put", "key": SPECIAL_KEY, "value": b64(b"11"), "seq": r3["seq"]},
        ]
        self.log("special probe-7 sequence done at seqs %s,%s,%s", r1["seq"], r2["seq"], r3["seq"])

    async def wait_completed(self, session: aiohttp.ClientSession) -> dict:
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            status = await self.migration_status(session)
            if status["state"] == "completed" and status["source_retirable"]:
                self.log(
                    "migration completed: rounds=%s copied=%s source_retirable=%s",
                    status["rounds"],
                    status["copied_keys"],
                    status["source_retirable"],
                )
                return status
            if status["state"] == "failed":
                raise Failure(f"migration failed: {status['error']}")
            await asyncio.sleep(0.2)
        raise Failure("migration did not complete in time")

    def run_cmd(self, cmd: str, label: str) -> None:
        self.log("%s: %s", label, cmd)
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=120)
        if result.returncode != 0:
            raise Failure(f"{label} failed: {result.stderr.strip()}")

    async def wait_analyzer_resumed(self) -> None:
        """The analyzer logs a 'resume' event when it comes back with its old cursor."""
        deadline = time.monotonic() + 90
        analyzer_log = self.run_dir / "analyzer.jsonl"
        while time.monotonic() < deadline:
            if analyzer_log.exists():
                for line in analyzer_log.read_text().splitlines():
                    if line.strip() and json.loads(line).get("event") == "resume":
                        self.log("analyzer resumed with its stored cursor")
                        return
            await asyncio.sleep(0.5)
        raise Failure("analyzer did not resume in time")

    # ------------------------------------------------------------------
    def load_jsonl(self, path: Path) -> list[dict]:
        if not path.exists():
            return []
        return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]

    def verify(self, client_logs: dict[str, list[dict]], analyzer_log: list[dict], admin: dict[str, list[dict]]) -> None:
        # 1. workload clients reported no unexpected failures / mismatches
        for site, lines in client_logs.items():
            stats = [e for e in lines if e.get("event") == "stats"]
            bad = [e for e in lines if e.get("event") in ("unexpected_failure", "mismatch")]
            self.check(not bad, f"{site} client: zero unexpected failures/mismatches", json.dumps(bad[:3]))
            self.check(bool(stats), f"{site} client: finished and wrote stats")

        # 2. change log == confirmed business writes, exactly, per site
        for site, lines in client_logs.items():
            ops = [e for e in lines if e.get("event") in ("put", "delete")]
            confirmed = [
                {
                    "op": "put" if e["event"] == "put" else "del",
                    "key": e["key"],
                    "value": e.get("value"),
                    "seq": e["seq"],
                }
                for e in ops
            ]
            if site == SITE_A:
                confirmed += self.special_ops
            confirmed.sort(key=lambda o: o["seq"])
            got = [
                {"op": c["op"], "key": c["key"], "value": c.get("value"), "seq": c["seq"]}
                for c in admin[site]
            ]
            self.check(
                got == confirmed,
                f"{site} change log == confirmed business writes (migration ops absent)",
                f"log={got[:8]}... confirmed={confirmed[:8]}... lens={len(got)},{len(confirmed)}",
            )
            seqs = [c["seq"] for c in admin[site]]
            self.check(
                seqs == list(range(1, len(seqs) + 1)),
                f"{site} change log sequences contiguous from 1",
                f"first={seqs[:3]} last={seqs[-3:] if seqs else []}",
            )

        # 3. analyzer: exactly the site's changes after its cursor, in order
        start = [e for e in analyzer_log if e.get("event") == "start"]
        self.check(bool(start), "analyzer minted its cursor")
        if start:
            c0_seq = int(start[0]["cursor"].split(":")[1])
            received = [e for e in analyzer_log if e.get("event") == "change"]
            want = [c for c in admin[SITE_A] if c["seq"] > c0_seq]
            got_keys = [
                {"seq": c["seq"], "op": c["op"], "key": c["key"], "value": c.get("value")} for c in received
            ]
            want_keys = [
                {"seq": c["seq"], "op": c["op"], "key": c["key"], "value": c.get("value")} for c in want
            ]
            self.check(
                got_keys == want_keys,
                "analyzer received exactly the site-a changes after its cursor (exactly-once, ordered)",
                f"received={len(got_keys)} want={len(want_keys)} "
                f"first-diff={next((i for i, (g, w) in enumerate(zip(got_keys, want_keys)) if g != w), None)}",
            )
            seqs = [c["seq"] for c in received]
            self.check(
                seqs == sorted(seqs) and len(seqs) == len(set(seqs)),
                "analyzer: no duplicates, in commit order",
            )
            self.check(
                all(c["site"] == SITE_A for c in received),
                "analyzer: no other site's data in the feed",
            )
            # the probe-7 story (put 12, del, put 11) arrived, in order
            story = [(c["op"], c.get("value")) for c in received if c["key"] == SPECIAL_KEY]
            tail = story[-3:] if len(story) >= 3 else story
            self.check(
                tail == [("put", b64(b"12")), ("del", None), ("put", b64(b"11"))],
                "analyzer saw change/delete/recreate of probe-7 in order",
                f"story={story}",
            )
            resume = [e for e in analyzer_log if e.get("event") == "resume"]
            self.check(bool(resume), "analyzer resumed with its stored cursor")
            if resume and admin[SITE_A]:
                self.check(
                    received and received[-1]["seq"] == admin[SITE_A][-1]["seq"],
                    "analyzer caught up with new writes after resuming",
                    f"last received={received[-1]['seq'] if received else None} last admin={admin[SITE_A][-1]['seq']}",
                )
            # the post-resume probe could only arrive by following live writes
            if self.resume_probe is not None:
                want_value = b64(self.resume_probe["value"])
                self.check(
                    any(
                        c["key"] == self.resume_probe["key"] and c.get("value") == want_value
                        for c in received
                    ),
                    "analyzer received a brand-new write after resuming (live follow)",
                )

    async def verify_final_state(self, session: aiohttp.ClientSession) -> None:
        # seeded values survived (site-a's migrated to the target instance)
        self.check(await self.get(session, SITE_A, SEED_KEY) == b"seed-a", "site-a seeded value migrated")
        self.check(await self.get(session, SITE_B, SEED_KEY) == b"seed-b", "site-b seeded value intact")
        # probe-7: site-a recreated as 11; site-b matches client-b's last write
        self.check(await self.get(session, SITE_A, SPECIAL_KEY) == b"11", "site-a probe-7 == 11 after recreate")
        if self.resume_probe is not None:
            self.check(
                await self.get(session, SITE_A, self.resume_probe["key"]) == self.resume_probe["value"],
                "site-a post-resume probe readable on the target",
            )
        for site in (SITE_A, SITE_B):
            expected_file = self.run_dir / f"expected-{site}.json"
            if not expected_file.exists():
                self.check(False, f"{site} expectation map written", "file missing")
                continue
            expected = json.loads(expected_file.read_text())
            for key, want in sorted(expected.items()):
                got = await self.get(session, site, key)
                if "deleted" in want:
                    self.check(got is None, f"final {site}/{key} deleted", f"got={got!r}")
                else:
                    want_bytes = base64.b64decode(want["value"])
                    self.check(got == want_bytes, f"final {site}/{key} == last confirmed write", f"got={got!r} want={want_bytes!r}")

    # ------------------------------------------------------------------
    async def run(self) -> int:
        timeout = aiohttp.ClientTimeout(total=30)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            await self.wait_health(session)
            await self.seed()
            await self.wait_for_writes(session)
            self.log("--- smooth reload under traffic ---")
            await self.reload(session)
            await asyncio.sleep(self.args.settle_before_migrate)
            self.log("--- starting migration of site-a ---")
            await self.migrate(session)
            await self.special_sequence(session)
            self.log("--- smooth reload while migration is copying ---")
            await self.reload(session)
            status = await self.wait_completed(session)
            self.check(status["source_in_flight"] == 0, "old route drained")
            self.log("--- reload with migration-persisted config ---")
            await self.reload(session)
            routes = {}
            async with session.get(f"{self.base}/admin/routes") as resp:
                body = await resp.json()
                routes = {r["site"]: r for r in body["routes"]}
            self.check(
                routes[SITE_A]["servers"] == self.args.target_servers
                and routes[SITE_A]["buckets"].get(BUCKET) == f"{BUCKET}__{SITE_A}",
                "site-a route flipped to target instance with site-owned bucket",
                json.dumps(routes.get(SITE_A)),
            )
            self.check(
                routes[SITE_B]["servers"] == self.args.target_servers
                and routes[SITE_B]["buckets"].get(BUCKET) == BUCKET,
                "site-b route untouched",
                json.dumps(routes.get(SITE_B)),
            )
            self.log("--- stopping source JetStream ---")
            self.run_cmd(self.args.source_stop_cmd, "source stop")
            await asyncio.sleep(self.args.post_stop_run)
            self.log("--- waiting for the analyzer to resume with its old cursor ---")
            await self.wait_analyzer_resumed()
            # Post-resume probe: a brand-new write the analyzer can only see
            # by following the feed live after resuming.
            probe_value = f"post-resume-{int(time.time())}".encode()
            r = await self.put(session, SITE_A, RESUME_PROBE_KEY, probe_value)
            self.special_ops.append({"op": "put", "key": RESUME_PROBE_KEY, "value": b64(probe_value), "seq": r["seq"]})
            self.resume_probe = {"key": RESUME_PROBE_KEY, "value": probe_value}
            self.log("post-resume probe written at seq %s; letting the analyzer follow", r["seq"])
            await asyncio.sleep(4)
            self.log("--- stopping workload clients ---")
            self.run_cmd(self.args.clients_stop_cmd, "clients stop")
            await asyncio.sleep(4)  # let the analyzer drain the feed
            self.log("--- stopping analyzer ---")
            self.run_cmd(self.args.analyzer_stop_cmd, "analyzer stop")
            await asyncio.sleep(2)

            admin = {site: await self.admin_changes(session, site) for site in (SITE_A, SITE_B)}
            client_logs = {
                SITE_A: self.load_jsonl(self.run_dir / "client-a.jsonl"),
                SITE_B: self.load_jsonl(self.run_dir / "client-b.jsonl"),
            }
            analyzer_log = self.load_jsonl(self.run_dir / "analyzer.jsonl")
            self.verify(client_logs, analyzer_log, admin)
            await self.verify_final_state(session)

        if self.failures:
            logger.error("ACCEPTANCE FAILED (%d checks):", len(self.failures))
            for failure in self.failures:
                logger.error("  - %s", failure)
            return 1
        logger.info("ACCEPTANCE PASSED")
        return 0


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--access-url", default=os.environ.get("ACCESS_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--source-servers", nargs="+", default=[os.environ.get("SOURCE_NATS", "nats://127.0.0.1:4222")])
    parser.add_argument("--target-servers", nargs="+", default=[os.environ.get("TARGET_NATS", "nats://127.0.0.1:4223")])
    parser.add_argument("--run-dir", default=os.environ.get("RUN_DIR", "run"))
    parser.add_argument("--source-stop-cmd", required=True)
    parser.add_argument("--clients-stop-cmd", required=True)
    parser.add_argument("--analyzer-stop-cmd", required=True)
    parser.add_argument("--settle-before-migrate", type=float, default=float(os.environ.get("SETTLE_BEFORE_MIGRATE", "6")))
    parser.add_argument("--post-stop-run", type=float, default=float(os.environ.get("POST_STOP_RUN", "2")))
    return parser.parse_args(argv)


def main() -> int:
    args = parse_args()
    orchestrator = Orchestrator(args)
    try:
        return asyncio.run(orchestrator.run())
    except Failure as exc:
        logger.error("ACCEPTANCE ABORTED: %s", exc)
        return 2


if __name__ == "__main__":
    sys.exit(main())
