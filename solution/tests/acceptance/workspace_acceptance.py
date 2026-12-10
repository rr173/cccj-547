#!/usr/bin/env python3
"""End-to-end acceptance for the calibration **release workspace**.

Implements the full acceptance scenario from the task specification:

* group of 8 probe keys (``probe-1..probe-8``) on two fixed stations
  ``site-a`` (甲) and ``site-b`` (乙), bucket ``calib`` -> 16 coordinates;
* initial version v0 imported from a fixed on-disk source layout (the
  "existing calibration values"; the source directory lives OUTSIDE the
  workspace root and is excluded from the disk budget);
* 1024 publish batches; batch ``b`` rewrites the same-named key
  ``probe-(b % 8 + 1)`` at BOTH stations with an independently generated,
  incompressible 16 KiB value; zero-based versions -> after batch 32 the
  current version is exactly 32 and after batch 1024 it is 1024;
* two verifier sessions opened right after batch 32, both pinned at v32,
  used for many staggered reads;
* validation rejections (stale expected version, out-of-group probe,
  duplicate in batch) and an 8-way CAS race where exactly one batch wins;
* GC interleaved with publisher / session-open / session-read threads, with
  every open session and the current version staying readable;
* SIGKILL crash storms during publish (and GC churn) with restart and
  verification that confirmed state and open/closed sessions survive;
* final GC while the two v32 sessions keep reading; then the hard disk
  criterion: actual allocated bytes of the workspace root (persistent data +
  temp files + deleted-but-open files) must exceed the size right after the
  initial version by at most 8 MiB;
* a final SIGKILL + restart proving the two retained sessions and current
  version remain readable after reopen, and that publishing/GC continue.

Exit code 0 iff every check and the disk bound pass.  Writes a JSON report
next to the workdir and streams a human-readable check log.

Usage:
    python3 tests/acceptance/workspace_acceptance.py [--workdir DIR] [--port P]
                                                    [--batches N] [--value-size B]
"""

from __future__ import annotations

import argparse
import base64
import gzip
import hashlib
import json
import os
import random
import shutil
import socket
import subprocess
import sys
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

SOLUTION_DIR = Path(__file__).resolve().parents[2]
if str(SOLUTION_DIR) not in sys.path:
    sys.path.insert(0, str(SOLUTION_DIR))

from calib_access.workspace.client import ProbeMissing, WorkspaceClient, WsHttpError  # noqa: E402
from calib_access.workspace.diskutil import allocated_tree_bytes, deleted_open_bytes, disk_report  # noqa: E402

SITES = ["site-a", "site-b"]
SITE_CN = {"site-a": "甲站", "site-b": "乙站"}
BUCKET = "calib"
KEY_COUNT = 8
KEYS = [f"probe-{i}" for i in range(1, KEY_COUNT + 1)]
MEMBERS = [{"site": s, "bucket": BUCKET, "key": k} for s in SITES for k in KEYS]
MEMBER_IDS = [f"{m['site']}/{m['bucket']}/{m['key']}" for m in MEMBERS]

DEFAULT_BATCHES = 1024
DEFAULT_VALUE_SIZE = 16 * 1024
DISK_DELTA_LIMIT = 8 * 1024 * 1024

_T0 = time.monotonic()


def log(msg: str) -> None:
    print(f"[t={time.monotonic() - _T0:7.1f}s] {msg}", flush=True)


def gen_value(*parts: Any, size: int = DEFAULT_VALUE_SIZE) -> bytes:
    """Deterministic, domain-separated, cryptographically pseudorandom bytes.

    SHAKE-256 output is independent per domain and does not compress
    (verified separately in the report).
    """
    h = hashlib.shake_256()
    h.update(b"calib-release-workspace-acceptance/v1")
    for part in parts:
        h.update(b"|")
        h.update(str(part).encode("utf-8"))
    return h.digest(size)


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class CheckReport:
    def __init__(self) -> None:
        self.checks: list[dict[str, Any]] = []
        self.failures: list[str] = []

    def check(self, cond: bool, label: str, detail: str = "") -> bool:
        self.checks.append({"label": label, "ok": bool(cond), "detail": detail[:2000]})
        if cond:
            log(f"  CHECK PASS: {label}")
        else:
            self.failures.append(f"{label} :: {detail}")
            log(f"  CHECK FAIL: {label} -- {detail}")
        return bool(cond)

    def section(self, title: str) -> None:
        log(f"==================== {title} ====================")


class ServerProcess:
    def __init__(self, workdir: Path, port: int):
        self.workdir = workdir
        self.data_dir = workdir / "data"
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.log_path = workdir / "logs" / "workspace-server.log"
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self.port = port
        self._log_fh = open(self.log_path, "ab", buffering=0)
        self.proc: subprocess.Popen | None = None

    def start(self) -> WorkspaceClient:
        cmd = [
            sys.executable, "-m", "calib_access.workspace",
            "--data-dir", str(self.data_dir),
            "--host", "127.0.0.1",
            "--port", str(self.port),
            "--log-level", "INFO",
        ]
        env = dict(os.environ)
        env["PYTHONPATH"] = str(SOLUTION_DIR)
        self.proc = subprocess.Popen(
            cmd, cwd=str(SOLUTION_DIR), stdout=self._log_fh, stderr=subprocess.STDOUT,
            env=env, start_new_session=True,
        )
        client = WorkspaceClient(f"http://127.0.0.1:{self.port}", timeout=60)
        client.wait_healthy(timeout=60)
        log(f"server started pid={self.proc.pid} on port {self.port} (log {self.log_path})")
        return client

    def kill9(self) -> None:
        assert self.proc is not None
        self.proc.kill()
        self.proc.wait(timeout=20)
        log(f"server SIGKILLed pid={self.proc.pid}")

    def restart(self) -> WorkspaceClient:
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "calib_access.workspace",
             "--data-dir", str(self.data_dir), "--host", "127.0.0.1",
             "--port", str(self.port), "--log-level", "INFO"],
            cwd=str(SOLUTION_DIR), stdout=self._log_fh, stderr=subprocess.STDOUT,
            env={**os.environ, "PYTHONPATH": str(SOLUTION_DIR)}, start_new_session=True,
        )
        client = WorkspaceClient(f"http://127.0.0.1:{self.port}", timeout=60)
        client.wait_healthy(timeout=60)
        log(f"server restarted pid={self.proc.pid}")
        return client

    def terminate(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=15)
        self._log_fh.close()

    def pid(self) -> int:
        assert self.proc is not None
        return self.proc.pid

    def root_of(self, wid: str) -> Path:
        return self.data_dir / wid


def seed_source(source_dir: Path, value_size: int) -> dict[str, bytes]:
    """Create the fixed source tree with the eight probes at both stations."""
    source_dir.mkdir(parents=True, exist_ok=True)
    oracle_init: dict[str, bytes] = {}
    for site in SITES:
        for key in KEYS:
            value = gen_value("init", site, key, size=value_size)
            path = source_dir / site / BUCKET / key
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(value)
            oracle_init[f"{site}/{BUCKET}/{key}"] = value
    manifest = {
        "bucket": BUCKET, "sites": SITES, "keys": KEYS, "value_size": value_size,
        "sha256": {cid: hashlib.sha256(v).hexdigest() for cid, v in oracle_init.items()},
    }
    (source_dir.parent / "source-manifest.json").write_text(json.dumps(manifest, indent=2))
    return oracle_init


def make_workspace(client: WorkspaceClient, name: str, source_dir: Path,
                   members: list[dict[str, str]] | None = None) -> dict[str, Any]:
    return client.create_workspace(
        name=name, members=members if members is not None else MEMBERS,
        source={"type": "dir", "path": str(source_dir.resolve())},
    )


def expect_ws_error(report: CheckReport, fn, status: int, code: str, label: str) -> WsHttpError | None:
    try:
        fn()
    except WsHttpError as exc:
        report.check(exc.status == status and exc.code == code, label,
                     f"got status={exc.status} code={exc.code} body={exc.body}")
        return exc
    except Exception as exc:  # noqa: BLE001
        report.check(False, label, f"unexpected {type(exc).__name__}: {exc}")
        return None
    report.check(False, label, "request unexpectedly succeeded")
    return None


# ---------------------------------------------------------------------------
# Phase A: functional / validation / concurrency / session / GC interleaving
# ---------------------------------------------------------------------------
def phase_functional(client: WorkspaceClient, source_dir: Path, report: CheckReport) -> None:
    report.section("PHASE A: validation, CAS race, session pinning, GC interleaving")
    ws = make_workspace(client, "func", source_dir)
    wid = ws["workspace_id"]
    report.check(ws["current_version"] == 0 and ws["member_count"] == 16,
                 "func workspace created at version 0 with 16 members", json.dumps({k: ws.get(k) for k in ("current_version", "member_count")}))

    # Initial import matches the source bytes.
    oracle_init = seed_source_oracle(source_dir)
    ok = True
    for cid, want in oracle_init.items():
        site, bucket, key = cid.split("/")
        got = client.read_version_probe(wid, 0, site, bucket, key)
        if got != want:
            ok = False
            report.check(False, f"initial import {cid}", "bytes mismatch")
            break
    report.check(ok, "initial v0 imported all 16 source values byte-for-byte")

    # Rejection matrix.
    expect_ws_error(report,
                    lambda: client.publish(wid, 999, [client.put_change(SITES[0], BUCKET, KEYS[0], b"x")]),
                    409, "stale_version", "stale expected version -> 409 stale_version")
    expect_ws_error(report,
                    lambda: client.publish(wid, 0, [
                        client.put_change(SITES[0], BUCKET, KEYS[0], b"a"),
                        client.delete_change(SITES[0], BUCKET, KEYS[0])]),
                    400, "duplicate_probe_in_batch", "duplicate probe in batch -> 400 duplicate_probe_in_batch")
    expect_ws_error(report,
                    lambda: client.publish(wid, 0, [client.put_change("site-c", BUCKET, "rogue", b"x")]),
                    400, "probe_out_of_group", "out-of-group probe -> 400 probe_out_of_group")
    expect_ws_error(report,
                    lambda: client._request("POST", f"/v1/workspaces/{wid}/releases", payload={"expected_version": 0}),
                    400, "invalid_request", "batch without changes -> 400")
    report.check(client.status(wid)["current_version"] == 0, "all rejected batches left current at v0")

    # 8-way CAS race on the same v0, each batch touching a different probe.
    barrier = threading.Barrier(8)
    race_outcomes: list[tuple[str, Any]] = []
    race_lock = threading.Lock()

    def race_worker(i: int) -> None:
        barrier.wait()
        try:
            r = client.publish(wid, 0, [client.put_change(SITES[0], BUCKET, KEYS[i], f"race-winner-{i}".encode() * 32)])
            with race_lock:
                race_outcomes.append(("ok", r["version"], i))
        except WsHttpError as exc:
            with race_lock:
                race_outcomes.append(("err", exc.code, i))

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(race_worker, range(8)))
    wins = [o for o in race_outcomes if o[0] == "ok"]
    stale = [o for o in race_outcomes if o[1] == "stale_version"]
    report.check(len(wins) == 1 and len(stale) == 7,
                 "8 concurrent same-version batches: exactly one commits, seven get stale_version",
                 json.dumps(race_outcomes))
    winner_i = wins[0][2]
    report.check(client.status(wid)["current_version"] == 1, "race winner advanced current to v1")
    win_value = f"race-winner-{winner_i}".encode() * 32
    got = client.read_version_probe(wid, 1, SITES[0], BUCKET, KEYS[winner_i])
    report.check(got == win_value, "race winner's change is present at v1")
    rejected_ok = True
    for i in range(8):
        if i == winner_i:
            continue
        got = client.read_version_probe(wid, 1, SITES[0], BUCKET, KEYS[i])
        if got != oracle_init[f"{SITES[0]}/{BUCKET}/{KEYS[i]}"]:
            rejected_ok = False
            break
    report.check(rejected_ok, "seven losing batches were wholly rejected (their probes unchanged at v1)")

    # Session pinning across releases.
    f1 = client.open_session(wid, label="func-pin-v1")
    report.check(f1["version"] == 1, "session opened after race pins version 1", str(f1.get("version")))
    marker = b"marker-v2-probe7-" + b"m" * 256
    client.publish(wid, 1, [client.put_change(SITES[0], BUCKET, KEYS[6], marker)])  # probe-7 -> v2
    f2 = client.open_session(wid, label="func-current-v2")
    report.check(f2["version"] == 2, "new session follows current version 2")
    pinned_probe7_v1 = win_value if winner_i == 6 else oracle_init[f"{SITES[0]}/{BUCKET}/{KEYS[6]}"]
    got_f1 = client.read_session_probe(wid, f1["credential"], SITES[0], BUCKET, KEYS[6])
    report.check(got_f1 == pinned_probe7_v1, "old session still reads its pinned v1 bytes after v2 release",
                 f"got {len(got_f1 or b'')} bytes")
    got_f2 = client.read_session_probe(wid, f2["credential"], SITES[0], BUCKET, KEYS[6])
    report.check(got_f2 == marker, "new session reads v2 marker")
    # Delete on site-b/probe-3 at v3; old session unaffected, new session sees missing.
    client.publish(wid, 2, [client.delete_change(SITES[1], BUCKET, KEYS[2])])
    f3 = client.open_session(wid)
    report.check(f3["version"] == 3, "session after delete pins v3")
    report.check(client.read_session_probe(wid, f3["credential"], SITES[1], BUCKET, KEYS[2]) is None,
                 "post-delete session reads missing state (404 -> None)")
    report.check(client.read_session_probe(wid, f2["credential"], SITES[1], BUCKET, KEYS[2])
                 == oracle_init[f"{SITES[1]}/{BUCKET}/{KEYS[2]}"],
                 "v2 session still reads the pre-delete site-b/probe-3 bytes")
    br = client.read_session_many(wid, f3["credential"], [
        {"site": SITES[1], "bucket": BUCKET, "key": KEYS[2]},
        {"site": SITES[0], "bucket": BUCKET, "key": KEYS[0]},
    ])
    report.check(br["reads"][0]["present"] is False and br["reads"][1]["present"] is True,
                 "batch session read reports explicit missing/present flags")
    # Close -> explicit failure; bad credential -> 401.
    client.close_session(wid, f1["credential"])
    expect_ws_error(report,
                    lambda: client.read_session_probe(wid, f1["credential"], SITES[0], BUCKET, KEYS[0]),
                    409, "session_closed", "closed session credential -> 409 session_closed")
    expect_ws_error(report,
                    lambda: client.read_session_probe(wid, "sess-doesnotexist.token", SITES[0], BUCKET, KEYS[0]),
                    401, "invalid_session_credential", "unknown credential -> 401 invalid_session_credential")

    # ---- GC interleaved with publishers + session opens + session reads ----
    report.section("PHASE A2: GC concurrency on a dedicated workspace")
    iw = make_workspace(client, "interleave", source_dir, members=MEMBERS[:4])  # site-a probe-1..4
    iwid = iw["workspace_id"]
    icoords = MEMBERS[:4]
    # Build v1..v3 and pin v3 with a long-lived session.
    v3_values: dict[str, bytes] = {}
    for v in range(1, 4):
        c = icoords[(v - 1) % len(icoords)]
        val = f"interleave-v{v}-".encode() * 64
        v3_values[c["site"] + "/" + c["bucket"] + "/" + c["key"]] = val
        client.publish(iwid, v - 1, [client.put_change(c["site"], c["bucket"], c["key"], val)])
    pin_sess = client.open_session(iwid, label="gc-pinned-v3")
    report.check(pin_sess["version"] == 3, "GC interleave: pin session on v3")
    # The other three coords at v3 still hold their imported/earlier values;
    # capture the whole v3 view through the pinned session as the stability oracle.
    v3_oracle: dict[str, bytes] = {}
    for c in icoords:
        data = client.read_session_probe(iwid, pin_sess["credential"], c["site"], c["bucket"], c["key"])
        v3_oracle[f"{c['site']}/{c['bucket']}/{c['key']}"] = data or b""

    stop = threading.Event()
    read_errors: list[str] = []
    read_count = 0
    rc_lock = threading.Lock()

    def pin_reader(cred: str, tag: str) -> None:
        nonlocal read_count
        rng = random.Random(1000 + len(tag))
        while not stop.is_set():
            c = icoords[rng.randrange(len(icoords))]
            cid = f"{c['site']}/{c['bucket']}/{c['key']}"
            try:
                data = client.read_session_probe(iwid, cred, c["site"], c["bucket"], c["key"])
                with rc_lock:
                    read_count += 1
                if (data or b"") != v3_oracle[cid]:
                    read_errors.append(f"{tag} {cid} changed under pinned version")
                    return
            except WsHttpError as exc:
                read_errors.append(f"{tag} read error {exc.status} {exc.code}")
                return

    def publisher_loop() -> None:
        i = 0
        while not stop.is_set():
            try:
                st = client.status(iwid)
                c = icoords[i % len(icoords)]
                val = f"chaos-pub-{i}-".encode() * 32
                client.publish(iwid, st["current_version"],
                               [client.put_change(c["site"], c["bucket"], c["key"], val)])
                i += 1
            except WsHttpError:
                time.sleep(0.02)
            except Exception:  # noqa: BLE001
                time.sleep(0.02)

    def gc_loop() -> None:
        while not stop.is_set():
            try:
                client.gc(iwid)
            except Exception as exc:  # noqa: BLE001
                read_errors.append(f"gc error: {exc}")
                return
            time.sleep(0.05)

    def open_close_loop() -> None:
        i = 0
        while not stop.is_set():
            try:
                s = client.open_session(iwid, label=f"ephemeral-{i}")
                c = icoords[0]
                client.read_session_probe(iwid, s["credential"], c["site"], c["bucket"], c["key"])
                client.close_session(iwid, s["credential"])
                i += 1
            except Exception as exc:  # noqa: BLE001
                read_errors.append(f"ephemeral session error: {exc}")
                return
            time.sleep(0.03)

    threads = [
        threading.Thread(target=pin_reader, args=(pin_sess["credential"], "reader-1"), daemon=True),
        threading.Thread(target=pin_reader, args=(pin_sess["credential"], "reader-2"), daemon=True),
        threading.Thread(target=publisher_loop, daemon=True),
        threading.Thread(target=gc_loop, daemon=True),
        threading.Thread(target=open_close_loop, daemon=True),
    ]
    for t in threads:
        t.start()
    time.sleep(4.0)
    stop.set()
    for t in threads:
        t.join(timeout=15)
    report.check(not read_errors, "GC/publish/session interleaving: pinned reads stayed consistent",
                 "; ".join(read_errors[:5]))
    report.check(read_count >= 50, f"interleaved session reads executed ({read_count})")

    # Pinned v3 and current still fully readable after the chaos + GC.
    pin_ok = all(
        client.read_session_probe(iwid, pin_sess["credential"], c["site"], c["bucket"], c["key"])
        == v3_oracle[f"{c['site']}/{c['bucket']}/{c['key']}"]
        for c in icoords
    )
    report.check(pin_ok, "pinned v3 session fully readable after interleaved GC/publish")
    cur = client.status(iwid)
    cur_ok = True
    for c in icoords:
        try:
            client.read_version_probe(iwid, cur["current_version"], c["site"], c["bucket"], c["key"])
        except ProbeMissing:
            pass
    report.check(cur_ok and cur["current_version"] > 3,
                 f"current version {cur['current_version']} readable after interleaving")
    client.close_session(iwid, pin_sess["credential"])
    gc_rep = client.gc(iwid)
    versions_after = {v["version"]: v["live"] for v in client.list_versions(iwid)}
    report.check(3 not in versions_after or not versions_after.get(3),
                 "after closing the pinning session and GC, v3 manifest is reclaimed",
                 json.dumps(versions_after))


# ---------------------------------------------------------------------------
# Phase B: SIGKILL crash storms + restart durability
# ---------------------------------------------------------------------------
def phase_crash(server: ServerProcess, client: WorkspaceClient, source_dir: Path,
                report: CheckReport) -> WorkspaceClient:
    report.section("PHASE B: SIGKILL crash storms and restart recovery")
    crash_members = MEMBERS[:8]  # probe-1..probe-4 at both stations
    ws = make_workspace(client, "crash", source_dir, members=crash_members)
    wid = ws["workspace_id"]

    # Confirmed setup history.
    confirmed: list[tuple[int, str, bytes]] = []
    cur_v = 0
    setup_values: dict[str, bytes] = {}
    for i, c in enumerate(crash_members[:6]):
        val = f"crash-setup-{i}-".encode() * 16
        setup_values[c["site"] + "/" + c["bucket"] + "/" + c["key"]] = val
        r = client.publish(wid, cur_v, [client.put_change(c["site"], c["bucket"], c["key"], val)])
        cur_v = r["version"]
        confirmed.append((r["version"], c["site"] + "/" + c["bucket"] + "/" + c["key"], val))
    survive = client.open_session(wid, label="survives-kill")  # pins cur_v
    closed = client.open_session(wid, label="closed-before-kill")
    client.close_session(wid, closed["credential"])
    # The survive session pins the version produced by the last setup publish.
    pin_coord = crash_members[5]
    pin_cid = f"{pin_coord['site']}/{BUCKET}/{pin_coord['key']}"
    pin_expected = setup_values.get(pin_cid)

    for cycle in range(3):
        stop = threading.Event()
        successes: list[tuple[int, str, bytes]] = []
        slog_lock = threading.Lock()

        def storm(cycle_id: int) -> None:
            i = 0
            storm_client = WorkspaceClient(f"http://127.0.0.1:{server.port}", timeout=6)
            while not stop.is_set():
                try:
                    st = storm_client.status(wid)
                    c = crash_members[i % len(crash_members)]
                    val = gen_value("crash-storm", cycle_id, i, size=256)
                    r = storm_client.publish(
                        wid, st["current_version"],
                        [storm_client.put_change(c["site"], c["bucket"], c["key"], val)])
                    with slog_lock:
                        successes.append((r["version"], f"{c['site']}/{c['bucket']}/{c['key']}", val))
                    i += 1
                except Exception:  # noqa: BLE001 - server is about to be killed
                    time.sleep(0.02)

        t = threading.Thread(target=storm, args=(cycle,), daemon=True)
        t.start()
        time.sleep(1.2)
        server.kill9()
        stop.set()
        t.join(timeout=10)
        log(f"  crash cycle {cycle + 1}: storm recorded {len(successes)} confirmed batches before/at kill")

        client = server.restart()
        st = client.status(wid)
        # Current pointer always names a complete, readable manifest.
        cur_readable = True
        for c in crash_members:
            try:
                client.read_version_probe(wid, st["current_version"], c["site"], c["bucket"], c["key"])
            except ProbeMissing:
                pass
            except WsHttpError as exc:
                cur_readable = False
                report.check(False, f"cycle {cycle+1} current v{st['current_version']} readable",
                             f"{exc.status} {exc.code}")
                break
        report.check(cur_readable, f"crash cycle {cycle+1}: current v{st['current_version']} after restart is complete")

        # Every batch that got a success response before the kill is durably
        # present in its immutable version manifest (no partial batch current).
        # Only check versions that survive GC-free crash workspace history;
        # the crash workspace is not GC'd by the storm, so all manifests remain.
        hist_ok = True
        for version, cid, val in successes:
            site, bucket, key = cid.split("/")
            try:
                got = client.read_version_probe(wid, version, site, bucket, key)
            except WsHttpError as exc:
                hist_ok = False
                report.check(False, f"cycle {cycle+1} confirmed v{version} {cid}", f"{exc.code}")
                break
            if got != val:
                hist_ok = False
                report.check(False, f"cycle {cycle+1} confirmed v{version} {cid} bytes", "mismatch")
                break
        report.check(hist_ok, f"crash cycle {cycle+1}: all {len(successes)} confirmed storm batches intact after restart")

        # Pre-kill sessions: open one survives, closed one stays rejected.
        got = client.read_session_probe(wid, survive["credential"], pin_coord["site"], BUCKET, pin_coord["key"])
        report.check(got == pin_expected, f"crash cycle {cycle+1}: pre-kill open session still reads its pinned version",
                     f"got {len(got or b'')} bytes")
        expect_ws_error(report,
                        lambda: client.read_session_probe(wid, closed["credential"], pin_coord["site"], BUCKET, pin_coord["key"]),
                        409, "session_closed", f"crash cycle {cycle+1}: pre-closed session still fails after restart")

        # Service continues: publish + GC after recovery.
        r = client.publish(wid, st["current_version"],
                           [client.put_change(SITES[0], BUCKET, KEYS[0], f"post-crash-{cycle}".encode() * 16)])
        report.check(r["version"] == st["current_version"] + 1,
                     f"crash cycle {cycle+1}: publish continues after restart (v{r['version']})")
        gre = client.gc(wid)
        report.check(r["version"] in gre["live_versions"], f"crash cycle {cycle+1}: GC works after restart")

    return client


# ---------------------------------------------------------------------------
# Phase C: the 8-probe / 1024-batch load + disk budget
# ---------------------------------------------------------------------------
def phase_load(server: ServerProcess, client: WorkspaceClient, source_dir: Path,
               report: CheckReport, batches: int, value_size: int) -> dict[str, Any]:
    report.section(f"PHASE C: acceptance load — {KEY_COUNT} keys x {len(SITES)} stations, {batches} batches x {value_size}B")
    ws = make_workspace(client, "load", source_dir)
    wid = ws["workspace_id"]
    root = server.root_of(wid)

    oracle_init = seed_source_oracle(source_dir)
    base_disk = disk_report(root, [server.pid()])
    base_alloc = base_disk["total_allocated_bytes"]
    log(f"baseline allocated after initial version: {base_alloc} bytes ({base_disk['allocated_bytes']} tree, "
        f"{base_disk['file_count']} files, deleted-open={base_disk['deleted_open_bytes']})")
    report.check(base_alloc < 4 * 1024 * 1024, "baseline workspace is small (<4 MiB)", f"{base_alloc}")

    # Initial version verification + explicit duty-officer retention pin.
    v0_ok = True
    for cid, want in oracle_init.items():
        site, bucket, key = cid.split("/")
        if client.read_version_probe(wid, 0, site, bucket, key) != want:
            v0_ok = False
            break
    report.check(v0_ok, "load workspace v0 == imported source for all 16 coordinates")
    pin = client.add_pin(wid, 0, "duty-officer-initial", reason="值班员保留初版")
    report.check(pin["version"] == 0, "explicit retention pin on initial version v0")

    # Compressibility evidence for the generated values.
    sample = gen_value("compressibility-sample", size=value_size)
    gz = gzip.compress(sample, compresslevel=9)
    report.check(len(gz) > int(value_size * 0.9),
                 f"generated 16KiB values are incompressible (gzip {len(gz)} / {value_size} bytes)")

    # Run the batches; maintain the v32 / v1024 oracles.
    state: dict[str, bytes | None] = {cid: oracle_init[cid] for cid in MEMBER_IDS}
    v32_oracle: dict[str, bytes] | None = None
    sess1 = sess2 = None
    t_start = time.monotonic()
    for b in range(batches):
        key = KEYS[b % KEY_COUNT]
        key_idx = b % KEY_COUNT
        changes = []
        for site in SITES:
            value = gen_value("load-batch", b, site, key, size=value_size)
            changes.append(client.put_change(site, BUCKET, key, value))
            state[f"{site}/{BUCKET}/{key}"] = value
        expected = b  # after b batches the current version is b (v0 initial)
        r = client.publish(wid, expected, changes, batch_id=f"load-batch-{b:05d}")
        if r["version"] != b + 1:
            report.check(False, f"batch {b}: returned version {r['version']} != {b+1}")
            break
        if b == 31:  # the 32nd batch (1-based) just committed -> version 32
            v32_oracle = dict(state)
            sess1 = client.open_session(wid, label="verifier-session-1")
            sess2 = client.open_session(wid, label="verifier-session-2")
            report.check(sess1["version"] == 32 and sess2["version"] == 32,
                         "two verifier sessions opened right after batch 32 both pin version 32",
                         f"{sess1['version']},{sess2['version']}")
        if b % 128 == 127:
            log(f"  batch {b+1}/{batches} committed (version {b+1}), elapsed {time.monotonic()-t_start:.1f}s")
    elapsed = time.monotonic() - t_start
    v1024_oracle = dict(state)
    report.check(client.status(wid)["current_version"] == batches,
                 f"all {batches} batches committed; current version == {batches}",
                 f"elapsed {elapsed:.1f}s")
    log(f"load batches done in {elapsed:.1f}s ({batches/(elapsed or 1):.0f} batches/s)")
    assert v32_oracle is not None and sess1 is not None and sess2 is not None

    # ---- Staggered reads through the two v32 sessions --------------------
    def verify_session_view(wid: str, cred: str, oracle: dict[str, bytes], tag: str, *, repeated: bool = True) -> bool:
        ok = True
        for m in MEMBERS:
            cid = f"{m['site']}/{m['bucket']}/{m['key']}"
            got = client.read_session_probe(wid, cred, m["site"], m["bucket"], m["key"])
            if got != oracle[cid]:
                ok = False
                report.check(False, f"{tag} single read {cid}", f"len got={len(got or b'')} want={len(oracle[cid])}")
                return False
        br = client.read_session_many(wid, cred, [{"site": m["site"], "bucket": m["bucket"], "key": m["key"]} for m in MEMBERS])
        for item, m in zip(br["reads"], MEMBERS):
            cid = f"{m['site']}/{m['bucket']}/{m['key']}"
            want_b64 = base64.b64encode(oracle[cid]).decode()
            if not item["present"] or item["value_b64"] != want_b64:
                ok = False
                report.check(False, f"{tag} batch read {cid}", "mismatch")
                return False
        if repeated:
            for _ in range(3):
                for key in (KEYS[6], KEYS[0]):  # probe-7 (the story key) and probe-1
                    for site in SITES:
                        got = client.read_session_probe(wid, cred, site, BUCKET, key)
                        if got != oracle[f"{site}/{BUCKET}/{key}"]:
                            ok = False
                            report.check(False, f"{tag} repeated read {site}/{key}", "changed")
                            return False
        report.check(ok, f"{tag}: all 16 probes + batch read + repeated reads match pinned v32 bytes")
        return ok

    verify_session_view(wid, sess1["credential"], v32_oracle, "session-1(v32)")
    verify_session_view(wid, sess2["credential"], v32_oracle, "session-2(v32)")

    # Current version and v0 still correct.
    cur_ok = all(
        client.read_version_probe(wid, batches, m["site"], m["bucket"], m["key"]) == v1024_oracle[f"{m['site']}/{BUCKET}/{m['key']}"]
        for m in MEMBERS
    )
    report.check(cur_ok, f"current v{batches} all 16 probes match the latest batch state")
    v0_ok2 = all(
        client.read_version_probe(wid, 0, m["site"], m["bucket"], m["key"]) == oracle_init[f"{m['site']}/{BUCKET}/{m['key']}"]
        for m in MEMBERS
    )
    report.check(v0_ok2, "initial v0 still readable after 1024 batches")
    # Pinning actually isolates sessions from later releases.
    diverged = sum(1 for cid in MEMBER_IDS if v32_oracle[cid] != v1024_oracle[cid])
    report.check(diverged >= 16, f"v32 and current views differ for all {diverged} coordinates (pinning matters)")

    # ---- GC while the two v32 sessions keep reading ----------------------
    stop_readers = threading.Event()
    reader_errors: list[str] = []
    reader_reads = 0
    rlock = threading.Lock()

    def load_reader(cred: str, tag: str) -> None:
        nonlocal reader_reads
        rng = random.Random(20261210 + len(tag))
        while not stop_readers.is_set():
            m = MEMBERS[rng.randrange(len(MEMBERS))]
            cid = f"{m['site']}/{m['bucket']}/{m['key']}"
            try:
                data = client.read_session_probe(wid, cred, m["site"], m["bucket"], m["key"])
                with rlock:
                    reader_reads += 1
                if data != v32_oracle[cid]:
                    reader_errors.append(f"{tag} {cid} mismatch during GC")
                    return
            except WsHttpError as exc:
                reader_errors.append(f"{tag} error {exc.code}")
                return

    rthreads = [
        threading.Thread(target=load_reader, args=(sess1["credential"], "load-r1"), daemon=True),
        threading.Thread(target=load_reader, args=(sess2["credential"], "load-r2"), daemon=True),
    ]
    for t in rthreads:
        t.start()
    gc_rep = client.gc(wid)
    time.sleep(0.2)
    gc_rep2 = client.gc(wid)  # second GC must be safe/idempotent
    stop_readers.set()
    for t in rthreads:
        t.join(timeout=20)
    report.check(not reader_errors, "GC interleaved with v32 session reads without errors", "; ".join(reader_errors[:5]))
    report.check(reader_reads >= 20, f"concurrent session reads during GC ({reader_reads})")
    live = set(gc_rep["live_versions"])
    report.check(live == {0, 32, batches}, f"GC live set is exactly baseline v0, session-pinned v32, current v{batches}",
                 json.dumps(sorted(live)))
    report.check(gc_rep["reclaimed_version_count"] == batches - 2,
                 f"GC reclaimed {gc_rep['reclaimed_version_count']} old manifests (expected {batches - 2})")
    report.check(gc_rep2["reclaimed_version_count"] == 0, "second GC reclaims nothing")

    # Post-GC full verification of the retained sessions + current + baseline.
    verify_session_view(wid, sess1["credential"], v32_oracle, "session-1(v32) after GC", repeated=False)
    verify_session_view(wid, sess2["credential"], v32_oracle, "session-2(v32) after GC", repeated=False)
    post_cur = all(
        client.read_version_probe(wid, batches, m["site"], m["bucket"], m["key"]) == v1024_oracle[f"{m['site']}/{BUCKET}/{m['key']}"]
        for m in MEMBERS
    )
    report.check(post_cur, f"current v{batches} readable and correct after GC")
    post_v0 = all(
        client.read_version_probe(wid, 0, m["site"], m["bucket"], m["key"]) == oracle_init[f"{m['site']}/{BUCKET}/{m['key']}"]
        for m in MEMBERS
    )
    report.check(post_v0, "baseline v0 readable after GC")
    versions = client.list_versions(wid)
    report.check({v["version"] for v in versions} == {0, 32, batches},
                 "only v0, v32 and current manifests remain on disk", json.dumps(versions))

    # ---- Disk budget (the headline acceptance number) --------------------
    time.sleep(0.5)  # let any in-flight reader FDs close
    final_disk = disk_report(root, [server.pid()])
    tree_bytes = allocated_tree_bytes(root)
    deleted_open = deleted_open_bytes(root, [server.pid()])
    delta = final_disk["total_allocated_bytes"] - base_alloc
    report.check(final_disk["deleted_open_bytes"] == 0,
                 "no deleted-but-still-open workspace files held by the server",
                 f"{final_disk['deleted_open_bytes']} bytes")
    tmp_files = sum(1 for _ in (root / "tmp").rglob("*") if _.is_file()) if (root / "tmp").exists() else 0
    report.check(tmp_files == 0, "no leftover temp files after commit/GC/recovery", f"{tmp_files}")
    report.check(delta <= DISK_DELTA_LIMIT,
                 f"allocated workspace growth {delta} bytes ({delta/1024/1024:.3f} MiB) <= 8 MiB over baseline",
                 f"base={base_alloc} final={final_disk['total_allocated_bytes']}")

    # Independent cross-check with GNU du (actual disk usage).
    du = subprocess.run(["du", "-x", "-B1", "--summarize", str(root)], capture_output=True, text=True)
    du_bytes = int(du.stdout.split()[0]) if du.returncode == 0 and du.stdout.strip() else -1
    du_h = subprocess.run(["du", "-x", "-sh", str(root / "blobs"), str(root / "versions"),
                           str(root / "sessions"), str(root / "pins"), str(root / "tmp")],
                          capture_output=True, text=True)
    log(f"disk accounting: base={base_alloc} final(tree={tree_bytes}, deleted-open={deleted_open}) delta={delta}")
    log(f"du -B1 summary={du_bytes} bytes; per-dir:\n{du_h.stdout}")
    blob_files = list((root / "blobs").rglob("*"))
    blob_count = sum(1 for p in blob_files if p.is_file())
    blob_bytes = sum(p.stat().st_blocks * 512 for p in blob_files if p.is_file())
    report.check(abs(du_bytes - tree_bytes) <= 4096 * max(1, final_disk["file_count"]),
                 "st_blocks accounting agrees with GNU du", f"st_blocks={tree_bytes} du={du_bytes}")

    disk_evidence = {
        "root": str(root),
        "baseline_allocated_bytes": base_alloc,
        "final_tree_allocated_bytes": tree_bytes,
        "final_deleted_open_bytes": deleted_open,
        "final_total_allocated_bytes": final_disk["total_allocated_bytes"],
        "delta_bytes": delta,
        "delta_mib": round(delta / 1024 / 1024, 4),
        "limit_mib": 8,
        "du_b1_bytes": du_bytes,
        "blob_file_count": blob_count,
        "blob_allocated_bytes": blob_bytes,
        "gc_removed_blob_count": gc_rep["removed_blob_count"],
        "gc_freed_allocated_bytes": gc_rep["freed_allocated_bytes"],
        "du_per_dir": du_h.stdout.strip(),
        "source_dir_bytes": allocated_tree_bytes(source_dir),
    }
    log("DISK EVIDENCE: " + json.dumps({k: v for k, v in disk_evidence.items() if k != "du_per_dir"}, indent=2))

    # ---- Final force-kill + restart: retained sessions/current survive ----
    report.section("PHASE D: final SIGKILL/restart of the load server")
    server.kill9()
    client = server.restart()
    post1 = all(
        client.read_session_probe(wid, sess1["credential"], m["site"], m["bucket"], m["key"]) == v32_oracle[f"{m['site']}/{BUCKET}/{m['key']}"]
        for m in MEMBERS
    )
    post2 = all(
        client.read_session_probe(wid, sess2["credential"], m["site"], m["bucket"], m["key"]) == v32_oracle[f"{m['site']}/{BUCKET}/{m['key']}"]
        for m in MEMBERS
    )
    post_cur = all(
        client.read_version_probe(wid, batches, m["site"], m["bucket"], m["key"]) == v1024_oracle[f"{m['site']}/{BUCKET}/{m['key']}"]
        for m in MEMBERS
    )
    report.check(post1 and post2, "after final restart both v32 sessions still read their pinned bytes")
    report.check(post_cur, f"after final restart current v{batches} is intact")
    return {"wid": wid, "sess1": sess1["credential"], "sess2": sess2["credential"],
            "v32_oracle": {k: base64.b64encode(v).decode() for k, v in v32_oracle.items()},
            "disk": disk_evidence, "elapsed_batches_s": round(elapsed, 2)}


def seed_source_oracle(source_dir: Path) -> dict[str, bytes]:
    """Re-read the seeded source tree into the same oracle map."""
    oracle: dict[str, bytes] = {}
    for site in SITES:
        for key in KEYS:
            path = source_dir / site / BUCKET / key
            oracle[f"{site}/{BUCKET}/{key}"] = path.read_bytes()
    return oracle


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workdir", default=str(SOLUTION_DIR / "run-workspace"))
    parser.add_argument("--port", type=int, default=0, help="server port (0 = pick free port)")
    parser.add_argument("--batches", type=int, default=DEFAULT_BATCHES)
    parser.add_argument("--value-size", type=int, default=DEFAULT_VALUE_SIZE)
    parser.add_argument("--keep-workdir", action="store_true", help="do not wipe the workdir first")
    args = parser.parse_args(argv)

    workdir = Path(args.workdir).resolve()
    if not args.keep_workdir and workdir.exists():
        # Remove only our managed artifacts.  The shell wrapper may already
        # have opened ``acceptance.log`` via tee; unlinking it would leave a
        # deleted-but-open evidence file, so preserve that name.
        for child in list(workdir.iterdir()):
            if child.name == "acceptance.log":
                continue
            if child.is_dir() and not child.is_symlink():
                shutil.rmtree(child, ignore_errors=True)
            else:
                try:
                    child.unlink()
                except FileNotFoundError:
                    pass
    workdir.mkdir(parents=True, exist_ok=True)
    (workdir / "logs").mkdir(exist_ok=True)

    report = CheckReport()
    source_dir = workdir / "source"
    seed_source(source_dir, args.value_size)
    log(f"source seeded at {source_dir} ({KEY_COUNT} keys x {len(SITES)} stations x {args.value_size}B)")

    port = args.port or free_port()
    server = ServerProcess(workdir, port)
    summary: dict[str, Any] = {}
    try:
        client = server.start()
        phase_functional(client, source_dir, report)
        client = phase_crash(server, client, source_dir, report)
        load_info = phase_load(server, client, source_dir, report, args.batches, args.value_size)
        summary["load"] = {k: v for k, v in load_info.items() if k not in ("v32_oracle",)}
        summary["disk"] = load_info["disk"]
    except Exception:  # noqa: BLE001
        report.check(False, "acceptance harness aborted with exception", traceback.format_exc()[-2000:])
        traceback.print_exc()
    finally:
        server.terminate()

    result = {
        "passed": not report.failures,
        "checks_total": len(report.checks),
        "checks_passed": sum(1 for c in report.checks if c["ok"]),
        "failures": report.failures,
        "parameters": {"batches": args.batches, "value_size": args.value_size,
                       "keys": KEY_COUNT, "sites": SITES, "port": port},
        "summary": summary,
        "checks": report.checks,
    }
    report_path = workdir / "workspace_acceptance_report.json"
    report_path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    log(f"report written to {report_path}")

    if report.failures:
        log(f"ACCEPTANCE FAILED: {len(report.failures)} failing check(s)")
        for f in report.failures:
            log(f"  - {f}")
        return 1
    log(f"ACCEPTANCE PASSED: {len(report.checks)} checks all green")
    return 0


if __name__ == "__main__":
    sys.exit(main())
