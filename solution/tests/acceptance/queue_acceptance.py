#!/usr/bin/env python3
"""End-to-end acceptance for the restartable field outgoing queue.

Drives the real gateway subprocess (``python -m fieldqueue``) over HTTP against a
real bundled nats-server + a pre-created persistent JetStream stream, and covers:

* two sources interleaved 512 x 96 KiB independent incompressible samples;
* idempotent retry (same source + accept id + body -> same result), body change
  -> 409, same id-name across sources, distinct ids with identical bodies;
* per-source stream ordering;
* ack loss via a frame-filtering TCP proxy, dedup-window crossing (5 s stream
  window) plus SIGKILL/restart with the same data directory -> original seq
  recovered by reconciliation, exactly one stream copy;
* JetStream outage during which the gateway keeps accepting; explicit
  "temporarily_unverifiable"; recovery and exactly-once delivery;
* two frozen handover lists opened at different times, paged reads, unchanged by
  later progress and by reclaim; readable after crash/restart;
* SIGKILL crash storms during accept/delivery/reclaim with torn-WAL recovery;
* Linux allocated-disk budget: net delta over an empty queue <= 12 MiB including
  temp files and deleted-but-open files.

Usage:
    python3 tests/acceptance/queue_acceptance.py --workdir ./run-queue
    SMOKE=1 ./tests/acceptance/run_queue_acceptance.sh
"""

from __future__ import annotations

import argparse
import asyncio
import gzip
import hashlib
import json
import os
import random
import shutil
import socket
import socketserver
import struct
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path
from queue import Queue

SOLUTION_DIR = Path(__file__).resolve().parents[2]
WORKSPACE = SOLUTION_DIR.parent
NATS_SRC = WORKSPACE / "nats" / "src"
for _p in (str(SOLUTION_DIR), str(NATS_SRC)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from fieldqueue.client import QueueAPIError, QueueClient  # noqa: E402
from fieldqueue.diskutil import disk_report, deleted_open_bytes_all, mib  # noqa: E402
from fieldqueue.subjects import encode_token, subject_for  # noqa: E402

DEFAULT_NATS_SERVER = (
    WORKSPACE
    / ".tools/nats-server/nats-server-v2.10.26-linux-amd64/nats-server"
)
STREAM = "FIELD_GATEWAY"
PREFIX = "field.gateway"
DUP_WINDOW = 5.0
DISK_BUDGET_BYTES = 12 * 1024 * 1024


# --------------------------------------------------------------------------- #
# small helpers
# --------------------------------------------------------------------------- #

def log(msg: str) -> None:
    print(f"[accept {time.strftime('%H:%M:%S')}] {msg}", flush=True)


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = int(s.getsockname()[1])
    s.close()
    return port


def wait_tcp(host: str, port: int, timeout: float = 20.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1.0):
                return True
        except OSError:
            time.sleep(0.2)
    return False


def wait_for(predicate, timeout: float = 120.0, interval: float = 0.2, what: str = "condition"):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(interval)
    raise TimeoutError(f"timed out waiting for {what} (last error: {last!r})")


def shake_body(seed: str, size: int) -> bytes:
    return hashlib.shake_256(seed.encode("utf-8")).digest(size)


class Report:
    def __init__(self) -> None:
        self.checks: list[dict] = []
        self.failures: list[str] = []
        self.started = time.time()
        self.summary: dict = {}

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        ok = bool(ok)
        self.checks.append({"name": name, "ok": ok, "detail": str(detail)[:4000]})
        if ok:
            print(f"  PASS  {name}", flush=True)
        else:
            self.failures.append(name)
            print(f"  FAIL  {name}  -- {str(detail)[:1000]}", flush=True)
        return ok

    def section(self, title: str) -> None:
        print("\n" + "=" * 78, flush=True)
        print(f"  {title}", flush=True)
        print("=" * 78, flush=True)

    @property
    def passed(self) -> bool:
        return not self.failures


# --------------------------------------------------------------------------- #
# NATS server / stream / oracle
# --------------------------------------------------------------------------- #

class NatsServer:
    def __init__(self, workdir: Path, port: int, binary: Path):
        self.workdir = workdir
        self.port = port
        self.binary = binary
        self.data_dir = workdir / "nats-store"
        self.log_path = workdir / "logs" / "nats-server.log"
        self.proc: subprocess.Popen | None = None
        self.logf = None

    def url(self) -> str:
        return f"nats://127.0.0.1:{self.port}"

    def start(self) -> None:
        (self.workdir / "logs").mkdir(parents=True, exist_ok=True)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.logf = open(self.log_path, "ab")
        self.proc = subprocess.Popen(
            [
                str(self.binary), "-js", "-p", str(self.port), "-a", "127.0.0.1",
                "-sd", str(self.data_dir), "-l", str(self.log_path),
            ],
            stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
        )
        if not wait_tcp("127.0.0.1", self.port, 20):
            raise RuntimeError(f"nats-server did not listen on {self.port}; see {self.log_path}")
        time.sleep(0.6)

    def stop(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(8)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(8)
        self.proc = None

    def hard_kill(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(10)
        self.proc = None


async def create_stream_async(url: str) -> None:
    import nats
    from nats.js import api

    nc = await nats.connect(url, connect_timeout=5.0)
    try:
        jsm = nc.jsm()
        try:
            await jsm.delete_stream(STREAM)
        except Exception:
            pass
        await jsm.add_stream(
            config=api.StreamConfig(
                name=STREAM,
                subjects=[f"{PREFIX}.>"],
                storage=api.StorageType.FILE,
                duplicate_window=DUP_WINDOW,
            )
        )
    finally:
        await nc.close()


class Oracle:
    """Independent stream-side oracle using nats-py directly."""

    def __init__(self, url: str):
        self.url = url

    async def _state_async(self) -> dict:
        import nats

        nc = await nats.connect(self.url, connect_timeout=5.0)
        try:
            jsm = nc.jsm(timeout=5.0)
            si = await jsm.stream_info(STREAM)
            return {
                "first_seq": si.state.first_seq,
                "last_seq": si.state.last_seq,
                "messages": si.state.messages,
            }
        finally:
            await nc.close()

    def stream_state(self) -> dict:
        return asyncio.run(self._state_async())

    async def _index_async(self) -> tuple[dict, list[dict], dict]:
        import nats
        from nats.js.errors import NotFoundError

        nc = await nats.connect(self.url, connect_timeout=5.0)
        try:
            jsm = nc.jsm(timeout=5.0)
            si = await jsm.stream_info(STREAM)
            state = {
                "first_seq": si.state.first_seq,
                "last_seq": si.state.last_seq,
                "messages": si.state.messages,
            }
            entries: list[dict] = []
            by_subject: dict[str, list[dict]] = {}
            # An empty stream can report first_seq=last_seq=0; never fetch seq 0.
            if si.state.messages <= 0:
                return by_subject, entries, state
            start = max(1, si.state.first_seq)
            for seq in range(start, si.state.last_seq + 1):
                try:
                    m = await jsm.get_msg(STREAM, seq=seq)
                except NotFoundError:
                    continue
                except Exception:
                    # A seq that is momentarily unavailable must not abort the
                    # whole independent index; the per-key lookups below still
                    # catch any missing/duplicate evidence.
                    continue
                info = {
                    "seq": int(m.seq),
                    "subject": m.subject,
                    "data": m.data or b"",
                    "headers": m.headers or {},
                }
                entries.append(info)
                by_subject.setdefault(m.subject, []).append(info)
            return by_subject, entries, state
        finally:
            await nc.close()

    def index(self) -> tuple[dict, list[dict], dict]:
        import asyncio

        return asyncio.run(self._index_async())

    def subject_messages(self, source: str, accept_id: str) -> list[dict]:
        subj = subject_for(PREFIX, source, accept_id)
        by_subject, _, _ = self.index()
        return by_subject.get(subj, [])


# --------------------------------------------------------------------------- #
# ack-dropping TCP proxy (simulates lost JetStream acks)
# --------------------------------------------------------------------------- #

def _parse_server_frame(buf: bytes):
    """Parse one NATS server->client frame.

    Returns ``(frame_bytes_or_None, consumed, is_puback_json, payload)``.
    """
    nl = buf.find(b"\r\n")
    if nl < 0:
        return None, 0, False, None
    line = buf[:nl]
    if line.startswith(b"MSG "):
        parts = line.split(b" ")
        if len(parts) < 4:
            return None, 0, False, None
        try:
            size = int(parts[3])
        except ValueError:
            return None, 0, False, None
        total = nl + 2 + size + 2  # header line + CRLF + payload + CRLF
        if len(buf) < total:
            return None, 0, False, None
        payload = buf[nl + 2 : nl + 2 + size]
        is_ack = payload[:1] == b"{" and b'"seq"' in payload and b'"stream"' in payload
        return buf[:total], total, is_ack, payload
    if line.startswith(b"HMSG "):
        parts = line.split(b" ")
        if len(parts) < 5:
            return None, 0, False, None
        try:
            total_bytes = int(parts[4])
        except ValueError:
            return None, 0, False, None
        total = nl + 2 + total_bytes + 2
        if len(buf) < total:
            return None, 0, False, None
        return buf[:total], total, False, None
    return buf[: nl + 2], nl + 2, False, None


class AckDropProxy(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, port: int, upstream_host: str, upstream_port: int):
        super().__init__(("127.0.0.1", port), _ProxyHandler)
        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        self.mode = "normal"  # or "drop_acks"
        self.dropped = 0
        self.dropped_acks: list[dict] = []
        self._lock = threading.Lock()

    def start_thread(self) -> None:
        threading.Thread(target=self.serve_forever, name="ack-proxy", daemon=True).start()

    def stop(self) -> None:
        try:
            self.shutdown()
            self.server_close()
        except Exception:
            pass

    def record_drop(self, payload: bytes) -> None:
        with self._lock:
            self.dropped += 1
            try:
                self.dropped_acks.append(json.loads(payload.decode("utf-8")))
            except Exception:
                self.dropped_acks.append({"raw": payload[:200].decode("utf-8", "replace")})


def _pump_raw(src: socket.socket, dst: socket.socket) -> None:
    try:
        while True:
            chunk = src.recv(65536)
            if not chunk:
                break
            dst.sendall(chunk)
    except OSError:
        pass
    finally:
        try:
            dst.shutdown(socket.SHUT_WR)
        except OSError:
            pass


def _pump_filtered(up: socket.socket, cli: socket.socket, proxy: AckDropProxy) -> None:
    buf = b""
    try:
        while True:
            chunk = up.recv(65536)
            if not chunk:
                break
            buf += chunk
            out = b""
            while True:
                frame, consumed, is_ack, payload = _parse_server_frame(buf)
                if frame is None:
                    break
                buf = buf[consumed:]
                if is_ack and proxy.mode == "drop_acks":
                    proxy.record_drop(payload or b"")
                    continue
                out += frame
            if out:
                cli.sendall(out)
    except OSError:
        pass
    finally:
        try:
            cli.shutdown(socket.SHUT_WR)
        except OSError:
            pass


class _ProxyHandler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        try:
            up = socket.create_connection(
                (self.server.upstream_host, self.server.upstream_port), timeout=10
            )
        except OSError:
            return
        t1 = threading.Thread(target=_pump_raw, args=(self.request, up), daemon=True)
        t2 = threading.Thread(
            target=_pump_filtered, args=(up, self.request, self.server), daemon=True
        )
        t1.start()
        t2.start()
        t1.join()
        t2.join()
        try:
            up.close()
        except OSError:
            pass


# --------------------------------------------------------------------------- #
# gateway subprocess
# --------------------------------------------------------------------------- #

class Gateway:
    def __init__(self, name: str, qdir: Path, port: int, nats_url: str,
                 publish_timeout: float = 6.0):
        self.name = name
        self.qdir = Path(qdir)
        self.port = port
        self.nats_url = nats_url
        self.publish_timeout = publish_timeout
        self.proc: subprocess.Popen | None = None
        self.client: QueueClient | None = None
        self.log_path: Path | None = None
        self._logf = None

    def start(self, nats_url: str | None = None) -> "Gateway":
        self.qdir.mkdir(parents=True, exist_ok=True)
        log_dir = self.qdir.parent / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        self.log_path = log_dir / f"{self.name}.log"
        self._logf = open(self.log_path, "ab", buffering=0)
        env = os.environ.copy()
        pp = f"{SOLUTION_DIR}{os.pathsep}{NATS_SRC}"
        env["PYTHONPATH"] = pp + (f"{os.pathsep}{env['PYTHONPATH']}" if env.get("PYTHONPATH") else "")
        env["PYTHONUNBUFFERED"] = "1"
        url = nats_url or self.nats_url
        cmd = [
            sys.executable, "-u", "-m", "fieldqueue",
            "--data-dir", str(self.qdir),
            "--nats-url", url,
            "--stream", STREAM,
            "--subject-prefix", PREFIX,
            "--host", "127.0.0.1",
            "--port", str(self.port),
            "--publish-timeout", str(self.publish_timeout),
        ]
        self.proc = subprocess.Popen(
            cmd, cwd=str(SOLUTION_DIR), stdout=self._logf, stderr=subprocess.STDOUT, env=env
        )
        self.client = QueueClient(f"http://127.0.0.1:{self.port}", timeout=20)
        self.client.wait_healthy(30)
        return self

    @property
    def pid(self) -> int | None:
        return self.proc.pid if self.proc else None

    def alive(self) -> bool:
        return self.proc is not None and self.proc.poll() is None

    def kill(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.kill()
            try:
                self.proc.wait(10)
            except subprocess.TimeoutExpired:
                pass

    def stop(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(10)

    def log_tail(self, n: int = 30) -> str:
        if not self.log_path or not self.log_path.exists():
            return ""
        try:
            lines = self.log_path.read_text(errors="replace").splitlines()
            return "\n".join(lines[-n:])
        except OSError:
            return ""


def wait_delivered(client: QueueClient, source: str, aid: str, timeout: float = 120.0) -> dict:
    def pred():
        st = client.status(source, aid)
        if st and st.get("state") == "delivered" and st.get("seq") is not None:
            return st
        return None
    return wait_for(pred, timeout=timeout, what=f"delivered {source}/{aid}")


# --------------------------------------------------------------------------- #
# phases
# --------------------------------------------------------------------------- #

def phase_disk(ctx: "Ctx") -> None:
    r = ctx.report
    r.section("Phase 1/5 — disk acceptance: 512 x 96 KiB, two sources, two lists, reclaim, <=12 MiB")
    args = ctx.args
    total_n = args.samples
    vsize = args.value_size
    per = total_n // 2

    qdir = ctx.workdir / "queue-disk"
    shutil.rmtree(qdir, ignore_errors=True)
    qdir.mkdir(parents=True)
    baseline = disk_report(qdir, [])["total_allocated_bytes"]
    r.check("disk: empty-queue baseline measured", True, f"baseline_allocated={baseline}")

    gw = Gateway("disk", qdir, ctx.ports["disk"], ctx.server.url(), publish_timeout=8.0).start()
    ctx.gateways.append(gw)

    bodies: dict[tuple[str, str], bytes] = {}
    jobs: list[tuple[int, str, str, bytes]] = []
    for i in range(per):
        for src in ("disk-a", "disk-b"):
            aid = f"sample-{i:04d}"
            body = shake_body(f"{src}|{i}|field-queue-disk-v1", vsize)
            bodies[(src, aid)] = body
            jobs.append((len(jobs), src, aid, body))

    gz_len = len(gzip.compress(bodies[("disk-a", "sample-0000")], compresslevel=9))
    r.check("disk: generated bodies are independent and hard to compress",
            gz_len > vsize * 0.95, f"gzip9={gz_len} vs raw={vsize}")

    gate = threading.Event()
    results: dict[tuple[str, str], dict] = {}
    errors: list[str] = []
    jq: Queue = Queue()
    for job in jobs:
        jq.put(job)
    tail_count = 8  # last 8 jobs stay gated until lists are open and reclaim starts

    def feeder_worker() -> None:
        c = QueueClient(f"http://127.0.0.1:{gw.port}", timeout=30)
        while True:
            try:
                idx, src, aid, body = jq.get_nowait()
            except Exception:
                return
            try:
                if idx >= total_n - tail_count:
                    gate.wait(timeout=180)
                resp = c.submit(src, aid, body, timeout=30)
                results[(src, aid)] = resp
            except Exception as exc:  # noqa: BLE001
                errors.append(f"{src}/{aid}: {type(exc).__name__}: {exc}")
            finally:
                jq.task_done()

    feeders = [threading.Thread(target=feeder_worker, daemon=True) for _ in range(2)]
    for t in feeders:
        t.start()

    # The spec's handover/reclaim point is ">= 500 delivered" out of 512.  For
    # the small --smoke load scale the threshold to the first wave so the same
    # interleaving/timing structure is exercised.
    open_threshold = min(500, total_n - tail_count - 2)

    def _disk_delivered_count():
        d = gw.client.stats()["delivered"]
        return d if d >= open_threshold else 0

    delivered_at_500 = wait_for(_disk_delivered_count, timeout=240,
                                what=f"disk delivered>={open_threshold}")
    r.check("disk: at least 500 samples delivered before opening handover lists",
            delivered_at_500 >= open_threshold,
            f"delivered={delivered_at_500} threshold={open_threshold} "
            f"(threshold scales down only under --smoke) stats={gw.client.stats()}")

    snap1 = gw.client.open_list("officer-A")
    r.check("disk: handover list A opened", snap1.get("list_id", "").startswith("HL-"),
            f"list_id={snap1.get('list_id')} total={snap1.get('total')}")
    page = gw.client.read_list(snap1["list_id"], 0, 32)
    r.check("disk: list A supports paged reads",
            page["total"] == snap1["total"] and len(page["entries"]) == 32 and page["offset"] == 0,
            f"page_total={page['total']} got={len(page['entries'])}")
    snap1_entries = [dict(e) for e in snap1["entries"]]
    snap1_state = { (e["source"], e["accept_id"]): e["state"] for e in snap1_entries }
    snap1_delivered = sum(1 for e in snap1_entries if e["state"] == "delivered")

    wait_for(lambda: gw.client.stats()["delivered"] >= total_n - tail_count,
             timeout=240, what="first wave (504) fully delivered")
    time.sleep(0.4)
    snap2 = gw.client.open_list("officer-B")
    r.check("disk: handover list B opened at a different time",
            snap2.get("list_id") != snap1.get("list_id"),
            f"A={snap1.get('list_id')} B={snap2.get('list_id')} totals A={snap1['total']} B={snap2['total']}")
    snap2_entries = [dict(e) for e in snap2["entries"]]

    # Background batch readers keep reading both lists while reclaim runs.
    read_evidence: dict[str, list] = {}

    def list_reader(tag: str, list_id: str) -> None:
        try:
            for round_i in range(3):
                ents = gw.client.read_all_list(list_id, page_size=40)
                read_evidence[f"{tag}-round{round_i}"] = ents
                time.sleep(0.05)
        except Exception as exc:  # noqa: BLE001
            read_evidence[f"{tag}-error"] = f"{type(exc).__name__}: {exc}"

    rt_a = threading.Thread(target=list_reader, args=("A", snap1["list_id"]), daemon=True)
    rt_b = threading.Thread(target=list_reader, args=("B", snap2["list_id"]), daemon=True)
    rt_a.start()
    rt_b.start()
    time.sleep(0.2)
    gate.set()  # release the final 8 acceptances: accepting continues

    reclaim_rep = gw.client.reclaim(timeout=180)  # reclaim while readers + feeders progress
    r.check("disk: reclaim call succeeded under interleaving",
            reclaim_rep.get("ok", True) and "disk_after" in reclaim_rep,
            f"removed_blobs={reclaim_rep.get('removed_orphan_or_delivered_blobs')} "
            f"freed={reclaim_rep.get('freed_allocated_bytes')} compacted={reclaim_rep.get('wal_compacted')}")

    rt_a.join(90)
    rt_b.join(90)
    for t in feeders:
        t.join(240)

    r.check("disk: all 512 submissions returned acceptance (two sources concurrent)",
            not errors and len(results) == total_n,
            f"results={len(results)}/{total_n} errors={errors[:3]}")
    r.check("disk: background list readers completed without error",
            "A-error" not in read_evidence and "B-error" not in read_evidence,
            str({k: v for k, v in read_evidence.items() if "error" in k}))

    def _all_delivered():
        s = gw.client.stats()
        return s if s["delivered"] >= total_n and s["total"] >= total_n else None

    final_stats = wait_for(_all_delivered, timeout=300, what="all 512 delivered")
    r.check("disk: gateway reports 512 accepted and 512 delivered",
            final_stats["total"] == total_n and final_stats["delivered"] == total_n,
            json.dumps(final_stats))

    # Final sweep of the tail blobs, then measure the budget.
    gw.client.reclaim(timeout=180)
    time.sleep(0.3)
    disk_pid = disk_report(qdir, [gw.pid])
    disk_all_deleted = deleted_open_bytes_all(qdir)
    gw_disk = gw.client.disk()
    delta = disk_pid["total_allocated_bytes"] - baseline
    r.check("disk: net queue allocation over empty queue <= 12 MiB "
            "(tree + temp + deleted-open counted)",
            delta <= DISK_BUDGET_BYTES,
            f"baseline={baseline} final_total={disk_pid['total_allocated_bytes']} "
            f"tree={disk_pid['allocated_bytes']} deleted_open(pid)={disk_pid['deleted_open_bytes']} "
            f"deleted_open(all procs)={disk_all_deleted} delta={delta} bytes = {mib(delta)} MiB "
            f"limit=12 MiB; gateway disk report={gw_disk}")
    r.check("disk: no deleted-but-still-open queue files remain after reclaim",
            disk_pid["deleted_open_bytes"] == 0 and disk_all_deleted == 0,
            f"pid={disk_pid['deleted_open_bytes']} all={disk_all_deleted}")
    ctx.disk_evidence = {
        "samples": total_n, "value_size": vsize,
        "baseline_allocated_bytes": baseline,
        "final_tree_allocated_bytes": disk_pid["allocated_bytes"],
        "final_deleted_open_bytes_pid": disk_pid["deleted_open_bytes"],
        "final_deleted_open_bytes_all": disk_all_deleted,
        "final_total_allocated_bytes": disk_pid["total_allocated_bytes"],
        "delta_bytes": delta, "delta_mib": mib(delta), "limit_mib": 12,
        "reclaim": {k: reclaim_rep.get(k) for k in (
            "removed_tmp_files", "removed_orphan_or_delivered_blobs",
            "freed_allocated_bytes", "wal_compacted")},
        "snap1_list": snap1["list_id"], "snap1_open_delivered": snap1_delivered,
        "snap1_total": snap1["total"], "snap2_list": snap2["list_id"],
        "snap2_total": snap2["total"],
    }

    # Frozen-list verification after all progress + reclaim.
    now1 = gw.client.read_all_list(snap1["list_id"], page_size=64)
    now2 = gw.client.read_all_list(snap2["list_id"], page_size=64)
    r.check("disk: list A still reads exactly the state seen when opened",
            now1 == snap1_entries,
            f"entries_now={len(now1)} entries_then={len(snap1_entries)}")
    r.check("disk: list B still reads exactly the state seen when opened",
            now2 == snap2_entries,
            f"entries_now={len(now2)} entries_then={len(snap2_entries)}")
    # Paging boundaries.
    for lid, snap_e in ((snap1["list_id"], snap1_entries), (snap2["list_id"], snap2_entries)):
        pg = gw.client.read_list(lid, offset=10, limit=7)
        r.check(f"disk: paging boundary read {lid}",
                [e for e in pg["entries"]] == snap_e[10:17],
                f"got {pg['entries'][:2]}")
        pg1 = gw.client.read_list(lid, offset=0, limit=1)
        r.check(f"disk: page size 1 read {lid}", pg1["entries"] == snap_e[:1])

    # Old ids still dedup and report the real sequence after reclaim.
    dedup_keys = [(f"disk-a", f"sample-{i:04d}") for i in range(4)] + \
                 [(f"disk-b", f"sample-{i:04d}") for i in range(4)]
    dedup_ok = True
    dedup_detail = []
    for src, aid in dedup_keys:
        body = bodies[(src, aid)]
        rr = gw.client.submit(src, aid, body, timeout=30)
        st = gw.client.status(src, aid)
        if not (rr.get("reused") and rr["order"] == results[(src, aid)]["order"]
                and st["state"] == "delivered" and isinstance(st["seq"], int)):
            dedup_ok = False
            dedup_detail.append((src, aid, rr, st))
        try:
            gw.client.submit(src, aid, body + b"\x00mut", timeout=30)
            dedup_ok = False
            dedup_detail.append((src, aid, "mutated body accepted"))
        except QueueAPIError as exc:
            if exc.code != "body_mismatch":
                dedup_ok = False
                dedup_detail.append((src, aid, f"wrong error {exc.code}"))
    r.check("disk: reclaimed old ids still dedup to same acceptance/seq and reject changed body",
            dedup_ok, str(dedup_detail[:3]))

    # Independent stream-side oracle: exactly one copy per key, bytes and seqs.
    by_subject, entries, state = Oracle(ctx.server.url()).index()
    r.check("disk: target stream holds exactly the 512 disk messages (once each)",
            state["messages"] == total_n and len(entries) == total_n,
            f"stream state={state} entries={len(entries)}")
    verify_problems = []
    for (src, aid), body in bodies.items():
        subj = subject_for(PREFIX, src, aid)
        msgs = by_subject.get(subj, [])
        if len(msgs) != 1:
            verify_problems.append((src, aid, f"message count={len(msgs)}"))
            continue
        info = msgs[0]
        st = gw.client.status(src, aid)
        if info["data"] != body:
            verify_problems.append((src, aid, "body bytes differ"))
        if info["headers"].get("X-FQ-Body-Sha256") != hashlib.sha256(body).hexdigest():
            verify_problems.append((src, aid, "body hash header differs"))
        if info["headers"].get("X-FQ-Source") != encode_token(src):
            verify_problems.append((src, aid, "source header mismatch"))
        if st["seq"] != info["seq"]:
            verify_problems.append((src, aid, f"gateway seq {st['seq']} != stream seq {info['seq']}"))
    r.check("disk: every sample is retrievable from the stream by source+accept id with original bytes and real seq",
            not verify_problems, f"problems={verify_problems[:5]}")
    v = gw.client.verify("disk-a", "sample-0000", timeout=10)
    r.check("disk: gateway verify API reports verified with matching hash online",
            v.get("verification") == "verified" and v.get("matches") is True
            and v.get("stream_seq") == gw.client.status("disk-a", "sample-0000")["seq"],
            json.dumps(v)[:500])

    gw.stop()
    ctx.disk_gateway_stopped = True


def phase_semantics(ctx: "Ctx") -> None:
    r = ctx.report
    r.section("Phase 2/5 — dedup matrix, cross-source ids, ordering, list freeze, restart")
    qdir = ctx.workdir / "queue-sem"
    shutil.rmtree(qdir, ignore_errors=True)
    gw = Gateway("sem", qdir, ctx.ports["sem"], ctx.server.url(), publish_timeout=6.0).start()
    ctx.gateways.append(gw)
    c = gw.client
    problems = []

    # Basic lifecycle.
    body1 = shake_body("sem-body-1", 4096)
    r1 = c.submit("sem-a", "acc-1", body1)
    if r1.get("state") != "accepted" or r1.get("order") != 1:
        problems.append(f"first accept resp={r1}")
    r2 = c.submit("sem-a", "acc-1", body1)
    if not r2.get("reused") or r2.get("order") != r1["order"]:
        problems.append(f"retry same body not same result: {r2}")
    try:
        c.submit("sem-a", "acc-1", body1 + b"changed")
        problems.append("changed body was accepted")
    except QueueAPIError as exc:
        if exc.status != 409 or exc.code != "body_mismatch":
            problems.append(f"changed body wrong error {exc.status} {exc.code}")
    try:
        c.status("sem-a", "missing")
        problems.append("unknown status did not 404")
    except QueueAPIError as exc:
        if exc.status != 404:
            problems.append(f"unknown status wrong code {exc.status}")

    st = wait_delivered(c, "sem-a", "acc-1", timeout=120)
    r.check("sem: accept/retry/mismatch/unknown matrix and delivery",
            not problems and isinstance(st["seq"], int), "; ".join(problems) or f"seq={st['seq']}")

    # Retry after delivery returns the original result with the same seq.
    r3 = c.submit("sem-a", "acc-1", body1)
    r.check("sem: post-delivery retry returns original acceptance + same stream seq",
            r3.get("reused") and r3.get("state") == "delivered" and r3.get("seq") == st["seq"],
            f"retry={r3} original_seq={st['seq']}")

    # Same accept-id name on different sources, different bodies -> both live.
    bx = shake_body("shared-x", 2048)
    by = shake_body("shared-y", 2048)
    sx = c.submit("src-x", "shared-id", bx)
    sy = c.submit("src-y", "shared-id", by)
    wait_delivered(c, "src-x", "shared-id")
    wait_delivered(c, "src-y", "shared-id")
    r.check("sem: same accept id name on two sources are independent acceptances",
            sx["key"] != sy["key"] and sx["order"] != sy["order"],
            f"orders={sx['order']},{sy['order']}")

    # Distinct accept ids, identical body -> two stream messages.
    same_body = shake_body("identical-bytes", 3000)
    c.submit("src-z", "id-1", same_body)
    c.submit("src-z", "id-2", same_body)
    wait_delivered(c, "src-z", "id-1")
    wait_delivered(c, "src-z", "id-2")

    # Strict per-source ordering with sequential acceptance.
    ord_n = 24
    ord_orders = []
    for i in range(ord_n):
        resp = c.submit("ord", f"o-{i:02d}", shake_body(f"ord-{i}", 1024))
        ord_orders.append(resp["order"])
    for i in range(ord_n):
        wait_delivered(c, "ord", f"o-{i:02d}", timeout=120)

    # Two sources submitting sequentially within each source, concurrently across.
    mix_n = 12
    mix_orders: dict[str, list[int]] = {"mix-a": [], "mix-b": []}
    mix_errs = []

    def mix_source(src: str) -> None:
        cc = QueueClient(f"http://127.0.0.1:{gw.port}", timeout=20)
        for i in range(mix_n):
            try:
                resp = cc.submit(src, f"m-{i:02d}", shake_body(f"mix-{src}-{i}", 768))
                mix_orders[src].append(resp["order"])
            except Exception as exc:  # noqa: BLE001
                mix_errs.append(f"{src}/{i}: {exc}")

    ta = threading.Thread(target=mix_source, args=("mix-a",))
    tb = threading.Thread(target=mix_source, args=("mix-b",))
    ta.start(); tb.start(); ta.join(); tb.join()
    for src in ("mix-a", "mix-b"):
        for i in range(mix_n):
            wait_delivered(c, src, f"m-{i:02d}", timeout=120)

    # Small explicit handover freeze with a state transition.  Compare the whole
    # paged read against the immutable snapshot returned at open (accept ids
    # are only unique per source, so entry-wise full equality is the correct
    # oracle here).
    ls = c.open_list("sem-officer")
    snapshot_entries = [dict(e) for e in ls["entries"]]
    c.submit("list-src", "l-after-open", b"late")
    wait_delivered(c, "list-src", "l-after-open")
    after_read = c.read_all_list(ls["list_id"], 32)
    frozen_ok = after_read == snapshot_entries
    r.check("sem: handover snapshot freezes state at open despite later delivery/accept",
            frozen_ok and len(after_read) == ls["total"],
            f"snapshot_total={ls['total']} read={len(after_read)} equal={frozen_ok}")

    # Reclaim then restart the gateway with the same directory.
    rec = c.reclaim(timeout=120)
    r.check("sem: reclaim works", "disk_after" in rec, json.dumps({k: rec.get(k) for k in
            ("removed_orphan_or_delivered_blobs", "wal_compacted")}))
    seq_before_restart = c.status("sem-a", "acc-1")["seq"]
    list_before_restart = c.read_all_list(ls["list_id"], 64)

    gw.stop()
    time.sleep(0.5)
    gw.start()  # same data dir, same port, same NATS
    c = gw.client
    st_after = c.status("sem-a", "acc-1")
    list_after = c.read_all_list(ls["list_id"], 64)
    retry_after = c.submit("sem-a", "acc-1", body1)
    new_after_restart = c.submit("sem-a", "after-restart", b"post-restart")
    wait_delivered(c, "sem-a", "after-restart", timeout=120)
    r.check("sem: restart preserves delivered sequence, lists and dedup; new sends continue",
            st_after["state"] == "delivered" and st_after["seq"] == seq_before_restart
            and list_after == list_before_restart
            and retry_after.get("reused") and retry_after["seq"] == seq_before_restart
            and c.status("sem-a", "after-restart")["state"] == "delivered",
            f"seq={st_after.get('seq')} before={seq_before_restart} list_equal={list_after == list_before_restart}")

    # Oracle checks for the small semantic matrix.
    by_subject, entries, state = Oracle(ctx.server.url()).index()
    oracle_problems = []
    expected_pairs = [
        ("sem-a", "acc-1", body1), ("src-x", "shared-id", bx), ("src-y", "shared-id", by),
        ("src-z", "id-1", same_body), ("src-z", "id-2", same_body),
        ("list-src", "l-after-open", b"late"),
        ("sem-a", "after-restart", b"post-restart"),
    ]
    for src, aid, body in expected_pairs:
        msgs = by_subject.get(subject_for(PREFIX, src, aid), [])
        if len(msgs) != 1 or msgs[0]["data"] != body:
            oracle_problems.append((src, aid, f"count={len(msgs)}"))
    # Ordering assertions via stream seqs.
    ord_seqs = []
    for i in range(ord_n):
        msgs = by_subject.get(subject_for(PREFIX, "ord", f"o-{i:02d}"), [])
        if len(msgs) != 1:
            oracle_problems.append(("ord", f"o-{i:02d}", f"count={len(msgs)}"))
            ord_seqs.append(None)
        else:
            ord_seqs.append(msgs[0]["seq"])
    if all(s is not None for s in ord_seqs) and ord_seqs != sorted(ord_seqs):
        oracle_problems.append(("ord", "order", f"seqs not increasing: {ord_seqs}"))
    for src in ("mix-a", "mix-b"):
        seqs = []
        for i in range(mix_n):
            msgs = by_subject.get(subject_for(PREFIX, src, f"m-{i:02d}"), [])
            if len(msgs) != 1:
                oracle_problems.append((src, f"m-{i:02d}", f"count={len(msgs)}"))
                seqs.append(None)
            else:
                seqs.append(msgs[0]["seq"])
        if any(s is None for s in seqs) or seqs != sorted(seqs):
            oracle_problems.append((src, "order", f"seqs={seqs}"))
    # Distinct ids same body -> two distinct seqs/subjects.
    z1 = by_subject.get(subject_for(PREFIX, "src-z", "id-1"), [])
    z2 = by_subject.get(subject_for(PREFIX, "src-z", "id-2"), [])
    if len(z1) == 1 and len(z2) == 1 and z1[0]["seq"] == z2[0]["seq"]:
        oracle_problems.append(("src-z", "same-body", "two ids collapsed to one seq"))
    r.check("sem: stream oracle confirms matrix, exactly-once and per-source ordering",
            not oracle_problems and not mix_errs,
            f"problems={oracle_problems[:5]} mix_errs={mix_errs[:2]} stream_state={state}")

    gw.stop()
    ctx.sem_evidence = {"stream_messages_after_sem": state["messages"]}


def phase_faults(ctx: "Ctx") -> None:
    r = ctx.report
    r.section("Phase 3/5 — lost ack, dedup-window crossing + SIGKILL restart, proxy evidence")
    proxy = AckDropProxy(ctx.ports["proxy"], "127.0.0.1", ctx.server.port)
    proxy.start_thread()
    ctx.proxy = proxy
    qdir = ctx.workdir / "queue-fault"
    shutil.rmtree(qdir, ignore_errors=True)
    gw = Gateway("fault", qdir, ctx.ports["fault"],
                 f"nats://127.0.0.1:{ctx.ports['proxy']}", publish_timeout=2.5).start()
    ctx.gateways.append(gw)
    c = gw.client

    # F-A: first ack dropped, proxy restored immediately; gateway reconciles the
    # stored message on retry and adopts the original sequence.
    fa_body = shake_body("fault-fa-1", 4096)
    proxy.mode = "drop_acks"
    c.submit("fault-a", "fa-1", fa_body, timeout=20)
    wait_for(lambda: proxy.dropped >= 1, timeout=30, what="proxy dropped first puback")
    fa_ack = proxy.dropped_acks[-1]
    proxy.mode = "normal"
    fa_st = wait_delivered(c, "fault-a", "fa-1", timeout=90)
    fa_msgs = Oracle(ctx.server.url()).subject_messages("fault-a", "fa-1")
    r.check("fault A: lost ack recovered within/around dedup window with original seq",
            fa_st["seq"] == fa_ack.get("seq") and len(fa_msgs) == 1
            and fa_msgs[0]["seq"] == fa_ack.get("seq") and fa_msgs[0]["data"] == fa_body,
            f"dropped_ack={fa_ack} gateway_seq={fa_st['seq']} stream_copies={len(fa_msgs)}")

    # F-B: ack lost again, gateway SIGKILLed, outage spans the 5 s dedup window,
    # restart with same directory against the real server; reconcile must adopt
    # the original sequence instead of publishing a second copy.
    fb_body = shake_body("fault-fb-1", 8192)
    before_drops = len(proxy.dropped_acks)
    proxy.mode = "drop_acks"
    c.submit("fault-b", "fb-1", fb_body, timeout=20)
    wait_for(lambda: len(proxy.dropped_acks) > before_drops, timeout=30,
             what="proxy dropped fb-1 puback")
    fb_ack = proxy.dropped_acks[-1]
    fb_seq0 = fb_ack.get("seq")
    gw.kill()
    r.check("fault B: gateway SIGKILLed after server stored fb-1 (ack dropped)",
            not gw.alive() and isinstance(fb_seq0, int), f"original stream seq={fb_seq0}")

    log(f"fault B: waiting {DUP_WINDOW + 2:.0f}s to cross the server dedup window "
        f"(window={DUP_WINDOW}s)")
    time.sleep(DUP_WINDOW + 2.0)
    proxy.mode = "normal"

    gw2 = Gateway("fault-restart", qdir, ctx.ports["fault"], ctx.server.url(),
                  publish_timeout=6.0).start()
    ctx.gateways.append(gw2)
    fb_st = wait_delivered(gw2.client, "fault-b", "fb-1", timeout=90)
    fb_msgs = Oracle(ctx.server.url()).subject_messages("fault-b", "fb-1")
    restart_log = gw2.log_tail(60)
    r.check("fault B: after window expiry + restart, original seq recovered and no duplicate",
            fb_st["seq"] == fb_seq0 and len(fb_msgs) == 1
            and fb_msgs[0]["seq"] == fb_seq0 and fb_msgs[0]["data"] == fb_body
            and "reconciled" in restart_log,
            f"orig={fb_seq0} recovered={fb_st['seq']} copies={len(fb_msgs)} "
            f"how={fb_st.get('receipt_how')}; log_tail={restart_log[-400:]}")
    ctx.fault_evidence = {"fa_dropped_ack": fa_ack, "fb_original_seq": fb_seq0,
                          "fb_recovered_seq": fb_st["seq"], "fb_copies": len(fb_msgs),
                          "proxy_dropped_total": proxy.dropped}
    gw2.stop()
    gw.stop()  # already killed; no-op safety
    proxy.stop()
    ctx.proxy = None


def phase_crash(ctx: "Ctx") -> None:
    r = ctx.report
    r.section("Phase 4/5 — SIGKILL storm during accept/delivery/reclaim + handover survival")
    args = ctx.args
    crash_jobs = 24 if args.smoke else 120
    qdir = ctx.workdir / "queue-crash"
    shutil.rmtree(qdir, ignore_errors=True)
    gw = Gateway("crash", qdir, ctx.ports["crash"], ctx.server.url(), publish_timeout=6.0).start()
    ctx.gateways.append(gw)
    c = gw.client
    rng = random.Random(20261210)

    base_n = 24
    for i in range(base_n):
        c.submit("crash-base", f"b-{i:03d}", shake_body(f"crash-base-{i}", 2048))
        wait_delivered(c, "crash-base", f"b-{i:03d}", timeout=120)
    list1 = c.open_list("crash-officer-1")
    list2 = c.open_list("crash-officer-2")
    snap1 = [dict(e) for e in list1["entries"]]
    snap2 = [dict(e) for e in list2["entries"]]
    r.check("crash: two handover lists opened before kill storm",
            list1["total"] == base_n and list2["total"] == base_n,
            f"totals={list1['total']},{list2['total']}")

    confirmed: dict[tuple[str, str], dict] = {}
    driver_errors: list[str] = []
    driver_done = threading.Event()

    def driver() -> None:
        cc = QueueClient(f"http://127.0.0.1:{gw.port}", timeout=6)
        for i in range(crash_jobs):
            src, aid = "crash", f"j-{i:04d}"
            body = shake_body(f"crash-j-{i}", 2048)
            try:
                resp = cc.submit(src, aid, body, timeout=6)
                confirmed[(src, aid)] = resp
            except Exception as exc:  # noqa: BLE001
                driver_errors.append(f"{aid}: {type(exc).__name__}")
            time.sleep(0.12 if not args.smoke else 0.05)
        driver_done.set()

    dt = threading.Thread(target=driver, daemon=True)
    dt.start()
    cycles = 3 if args.smoke else 6
    for cyc in range(cycles):
        time.sleep(rng.uniform(0.2, 0.7))
        gw.kill()
        time.sleep(0.2)
        gw.start()
    driver_done.wait(180)
    dt.join(10)
    if not gw.alive():
        gw.start()
    gw.client.wait_healthy(30)
    r.check("crash: submission driver survived kill/restart cycles",
            driver_done.is_set(), f"driver_errors={len(driver_errors)} confirmed={len(confirmed)}/{crash_jobs}")

    # Retry every planned key after recovery; returned acceptances must keep
    # their original order; unreturned ones may be reused or recreated.
    planned: list[tuple[str, str, bytes]] = [
        ("crash-base", f"b-{i:03d}", shake_body(f"crash-base-{i}", 2048)) for i in range(base_n)
    ]
    planned += [
        ("crash", f"j-{i:04d}", shake_body(f"crash-j-{i}", 2048)) for i in range(crash_jobs)
    ]
    final_order: dict[tuple[str, str], int] = {}
    retry_client = gw.client
    for src, aid, body in planned:
        for attempt in range(30):
            try:
                resp = retry_client.submit(src, aid, body, timeout=20)
                final_order[(src, aid)] = resp["order"]
                break
            except Exception:
                time.sleep(0.5)
        else:
            r.check(f"crash: retry {src}/{aid} eventually accepted", False, "all retries failed")

    preserved = True
    detail = []
    for key, resp in confirmed.items():
        st = gw.client.status(*key)
        if st is None or st["order"] != resp["order"]:
            preserved = False
            detail.append((key, resp.get("order"), st and st.get("order")))
    r.check("crash: every already-returned acceptance preserved with same order",
            preserved, f"violations={detail[:5]} confirmed={len(confirmed)}")

    total_planned = len(planned)
    final_stats = wait_for(
        lambda: (lambda s: s if s["total"] >= total_planned and s["delivered"] >= total_planned else None)(
            gw.client.stats()),
        timeout=300, what="crash all records delivered",
    )
    r.check("crash: all planned acceptances delivered after storm",
            final_stats["delivered"] >= total_planned and final_stats["pending"] == 0,
            json.dumps(final_stats))

    by_subject, entries, state = Oracle(ctx.server.url()).index()
    crash_problems = []
    for src, aid, body in planned:
        msgs = by_subject.get(subject_for(PREFIX, src, aid), [])
        st = gw.client.status(src, aid)
        if len(msgs) != 1:
            crash_problems.append((src, aid, f"copies={len(msgs)}"))
        elif msgs[0]["data"] != body or st is None or st["seq"] != msgs[0]["seq"]:
            crash_problems.append((src, aid, "body/seq mismatch"))
    r.check("crash: each planned sample appears exactly once with correct body/seq after storms",
            not crash_problems, f"problems={crash_problems[:5]} stream={state}")

    # Old lists still readable and byte-identical to pre-storm snapshots.
    r1_now = gw.client.read_all_list(list1["list_id"], 32)
    r2_now = gw.client.read_all_list(list2["list_id"], 32)
    r.check("crash: pre-storm handover lists survive kill storms and reclaim reads",
            r1_now == snap1 and r2_now == snap2,
            f"l1={len(r1_now)}/{len(snap1)} l2={len(r2_now)}/{len(snap2)}")

    # Kill during reclaim a few times, then a final reclaim.
    for i in range(3):
        cc = QueueClient(f"http://127.0.0.1:{gw.port}", timeout=60)
        th = threading.Thread(target=lambda: cc.reclaim(timeout=60), daemon=True)
        th.start()
        time.sleep(rng.uniform(0.05, 0.25))
        gw.kill()
        th.join(15)
        time.sleep(0.2)
        gw.start()
    rec = gw.client.reclaim(timeout=120)
    r.check("crash: reclaim after kill-during-reclaim storm succeeds",
            "disk_after" in rec, json.dumps({k: rec.get(k) for k in ("wal_compacted", "removed_orphan_or_delivered_blobs")}))
    r1_final = gw.client.read_all_list(list1["list_id"], 64)
    dedup_st = gw.client.status("crash-base", "b-000")
    dedup_retry = gw.client.submit("crash-base", "b-000",
                                   shake_body("crash-base-0", 2048), timeout=20)
    disk_crash = disk_report(qdir, [gw.pid])
    r.check("crash: lists/dedup/seq intact after reclaim crashes; no deleted-open files",
            r1_final == snap1 and dedup_st["seq"] is not None
            and dedup_retry.get("reused") and dedup_retry["seq"] == dedup_st["seq"]
            and disk_crash["deleted_open_bytes"] == 0,
            f"list_eq={r1_final == snap1} seq={dedup_st.get('seq')} deleted_open={disk_crash['deleted_open_bytes']}")
    ctx.crash_evidence = {"confirmed": len(confirmed), "driver_errors": len(driver_errors),
                          "planned": total_planned, "disk_delta": disk_crash["total_allocated_bytes"]}
    gw.stop()


def phase_offline(ctx: "Ctx") -> None:
    r = ctx.report
    r.section("Phase 5/5 — JetStream offline acceptance, explicit unverifiable, recovery delivery")
    qdir = ctx.workdir / "queue-offline"
    shutil.rmtree(qdir, ignore_errors=True)
    gw = Gateway("offline", qdir, ctx.ports["offline"], ctx.server.url(), publish_timeout=6.0).start()
    ctx.gateways.append(gw)
    c = gw.client

    # Bring JetStream down; the gateway process keeps running and accepting.
    ctx.server.stop()
    time.sleep(1.0)

    offline_bodies: dict[tuple[str, str], bytes] = {}
    off_results: dict[tuple[str, str], dict] = {}
    off_errors: list[str] = []

    def off_source(src: str) -> None:
        cc = QueueClient(f"http://127.0.0.1:{gw.port}", timeout=30)
        for i in range(4):
            aid = f"o-{i:02d}"
            body = shake_body(f"offline-{src}-{i}", 8192)
            offline_bodies[(src, aid)] = body
            try:
                resp = cc.submit(src, aid, body, timeout=30)
                off_results[(src, aid)] = resp
            except Exception as exc:  # noqa: BLE001
                off_errors.append(f"{src}/{aid}: {type(exc).__name__}: {exc}")

    t_a = threading.Thread(target=off_source, args=("off-a",))
    t_b = threading.Thread(target=off_source, args=("off-b",))
    t_a.start(); t_b.start(); t_a.join(); t_b.join()
    r.check("offline: gateway accepts all 8 samples while JetStream is down",
            not off_errors and len(off_results) == 8,
            f"results={len(off_results)}/8 errors={off_errors[:3]}")

    # Retry semantics work entirely from the local durable store.
    key0 = ("off-a", "o-00")
    same = c.submit(*key0, offline_bodies[key0], timeout=30)
    try:
        c.submit("off-a", "o-00", offline_bodies[key0] + b"x", timeout=30)
        mismatch_ok = False
    except QueueAPIError as exc:
        mismatch_ok = exc.code == "body_mismatch"
    r.check("offline: same-body retry returns same acceptance; changed body rejected while offline",
            same.get("reused") and same["order"] == off_results[key0]["order"] and mismatch_ok,
            f"retry={same.get('reused')} order={same.get('order')} orig={off_results[key0].get('order')} mismatch={mismatch_ok}")

    # Local status is available; stream cross-check is explicitly unverifiable.
    statuses_ok = all(c.status(s, a)["state"] == "accepted" for (s, a) in offline_bodies)
    verify_states = { (s, a): c.verify(s, a, timeout=6).get("verification")
                      for (s, a) in offline_bodies }
    r.check("offline: local status shows accepted; verify explicitly returns temporarily_unverifiable",
            statuses_ok and all(v == "temporarily_unverifiable" for v in verify_states.values()),
            f"verify_states={set(verify_states.values())}")
    def _offline_disconnected_stats():
        s = gw.client.stats()
        return s if s.get("nats_connected") is False else None

    disc_stats = wait_for(_offline_disconnected_stats, timeout=20,
                          what="sender reports disconnected")
    r.check("offline: sender reports JetStream disconnected",
            disc_stats is not None and disc_stats.get("nats_connected") is False,
            f"stats={disc_stats}")

    # Restore JetStream with the same persistent store; delivery must complete.
    ctx.server.start()
    r.check("offline: nats-server back on same port with persistent stream store",
            wait_tcp("127.0.0.1", ctx.server.port, 20), f"port={ctx.server.port}")
    final = wait_for(
        lambda: (lambda s: s if s["delivered"] >= 8 and s["total"] >= 8 else None)(gw.client.stats()),
        timeout=240, what="offline 8 delivered after restore",
    )
    r.check("offline: all 8 accepted samples delivered after network restored",
            final["delivered"] >= 8 and final["pending"] == 0, json.dumps(final))

    by_subject, entries, state = Oracle(ctx.server.url()).index()
    off_problems = []
    order_seqs = {"off-a": [], "off-b": []}
    for (src, aid), body in offline_bodies.items():
        msgs = by_subject.get(subject_for(PREFIX, src, aid), [])
        st = gw.client.status(src, aid)
        if len(msgs) != 1 or msgs[0]["data"] != body or st["seq"] != msgs[0]["seq"]:
            off_problems.append((src, aid, f"copies={len(msgs)}"))
        order_seqs[src].append((int(aid.split("-")[1]), msgs[0]["seq"] if msgs else None))
    for src, pairs in order_seqs.items():
        pairs.sort()
        seqs = [p[1] for p in pairs]
        if any(s is None for s in seqs) or seqs != sorted(seqs):
            off_problems.append((src, "order", str(seqs)))
    verified = all(c.verify(s, a, timeout=10).get("verification") == "verified"
                   for (s, a) in offline_bodies)
    r.check("offline: exactly-once bodies/seqs and per-source ordering after restore; verify verified",
            not off_problems and verified, f"problems={off_problems[:5]} verified={verified}")
    ctx.offline_evidence = {"accepted_while_down": 8, "stream_messages_total": state["messages"]}
    gw.stop()


# --------------------------------------------------------------------------- #
# orchestration
# --------------------------------------------------------------------------- #

class Ctx:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.workdir = Path(args.workdir).resolve()
        (self.workdir / "logs").mkdir(parents=True, exist_ok=True)
        self.report = Report()
        self.server: NatsServer | None = None
        self.gateways: list[Gateway] = []
        self.proxy: AckDropProxy | None = None
        self.ports = {
            "disk": free_port(), "sem": free_port(), "fault": free_port(),
            "crash": free_port(), "offline": free_port(), "proxy": free_port(),
            "nats": free_port(),
        }
        self.disk_evidence: dict = {}
        self.sem_evidence: dict = {}
        self.fault_evidence: dict = {}
        self.crash_evidence: dict = {}
        self.offline_evidence: dict = {}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workdir", default=str(SOLUTION_DIR / "run-queue"))
    ap.add_argument("--nats-server", default=str(DEFAULT_NATS_SERVER))
    ap.add_argument("--samples", type=int, default=512)
    ap.add_argument("--value-size", type=int, default=98304)
    ap.add_argument("--smoke", action="store_true", help="small fast run for development")
    args = ap.parse_args()
    if args.smoke:
        args.samples = min(args.samples, 48)
        args.value_size = min(args.value_size, 4096)

    ctx = Ctx(args)
    r = ctx.report
    log(f"workdir={ctx.workdir}")
    log(f"nats-server binary={args.nats_server} exists={Path(args.nats_server).exists()}")
    log(f"load: samples={args.samples} value_size={args.value_size} smoke={args.smoke}")

    if not Path(args.nats_server).exists():
        log(f"FATAL: nats-server binary not found: {args.nats_server}")
        return 2

    try:
        ctx.server = NatsServer(ctx.workdir, ctx.ports["nats"], Path(args.nats_server))
        ctx.server.start()
        log(f"nats-server up on {ctx.server.url()}")
        asyncio.run(create_stream_async(ctx.server.url()))
        # Verify the pre-existing persistent stream is really there.
        state = Oracle(ctx.server.url()).stream_state()
        log(f"stream {STREAM} ready: subjects={PREFIX}.> dup_window={DUP_WINDOW}s state={state}")

        for phase in (phase_disk, phase_semantics, phase_faults, phase_crash, phase_offline):
            try:
                phase(ctx)
            except Exception as exc:  # noqa: BLE001
                r.check(f"{phase.__name__}:phase-exception", False,
                        f"{type(exc).__name__}: {exc}\n{traceback.format_exc()[-3000:]}")
                traceback.print_exc()
    finally:
        for gw in reversed(ctx.gateways):
            try:
                gw.stop()
            except Exception:
                pass
        if ctx.proxy is not None:
            try:
                ctx.proxy.stop()
            except Exception:
                pass
        if ctx.server is not None:
            try:
                ctx.server.stop()
            except Exception:
                pass

    r.summary = {
        "parameters": {"samples": args.samples, "value_size": args.value_size,
                       "smoke": args.smoke, "stream": STREAM, "subject_prefix": PREFIX,
                       "duplicate_window_seconds": DUP_WINDOW},
        "elapsed_seconds": round(time.time() - r.started, 1),
        "disk": ctx.disk_evidence,
        "semantics": ctx.sem_evidence,
        "faults": ctx.fault_evidence,
        "crash": ctx.crash_evidence,
        "offline": ctx.offline_evidence,
    }
    report_path = ctx.workdir / "queue_acceptance_report.json"
    report = {
        "passed": r.passed,
        "checks_total": len(r.checks),
        "checks_passed": sum(1 for c in r.checks if c["ok"]),
        "failures": r.failures,
        "parameters": r.summary["parameters"],
        "summary": r.summary,
        "checks": r.checks,
    }
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print("\n" + "#" * 78, flush=True)
    print(f"ACCEPTANCE {'PASSED' if r.passed else 'FAILED'}: "
          f"{report['checks_passed']}/{report['checks_total']} checks; "
          f"elapsed {r.summary['elapsed_seconds']}s", flush=True)
    if r.failures:
        print("failures:", flush=True)
        for name in r.failures:
            print(f"  - {name}", flush=True)
    print(f"report: {report_path}", flush=True)
    return 0 if r.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
