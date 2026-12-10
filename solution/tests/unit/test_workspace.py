"""Unit/integration tests for the release workspace subsystem.

Runs with the standard library only::

    cd solution && python3 tests/unit/test_workspace.py
    # or: python3 -m unittest tests.unit.test_workspace -v   (with cwd=solution)

The heavier end-to-end load / disk-budget / crash-orchestration acceptance lives
in tests/acceptance/workspace_acceptance.py.
"""

from __future__ import annotations

import base64
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

SOLUTION_DIR = Path(__file__).resolve().parents[2]
if str(SOLUTION_DIR) not in sys.path:
    sys.path.insert(0, str(SOLUTION_DIR))

from calib_access.workspace.client import WorkspaceClient, WsHttpError  # noqa: E402
from calib_access.workspace.model import Change, Coord  # noqa: E402
from calib_access.workspace.registry import WorkspaceRegistry  # noqa: E402
from calib_access.workspace.server import WorkspaceHTTPHandler, WorkspaceHTTPServer  # noqa: E402
from calib_access.workspace.sources import InlineSource  # noqa: E402
from calib_access.workspace.store import WorkspaceStore  # noqa: E402
from calib_access.workspace.diskutil import allocated_tree_bytes  # noqa: E402

SITE_A = "site-a"
SITE_B = "site-b"
BUCKET = "calib"
KEYS = [f"probe-{i}" for i in range(1, 9)]


def coords_for(keys=KEYS, sites=(SITE_A, SITE_B), bucket=BUCKET):
    return [Coord(site=s, bucket=bucket, key=k) for s in sites for k in keys]


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class StoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "ws"
        # The canonical cross-station pair: same probe key at both sites.
        self.coords = [Coord(SITE_A, BUCKET, KEYS[0]), Coord(SITE_B, BUCKET, KEYS[0])]
        initial = {c.id: f"init-{c.id}".encode() for c in self.coords}
        self.ws = WorkspaceStore.create(
            self.root, name="unit", members=self.coords, source=InlineSource(initial)
        )

    def tearDown(self) -> None:
        self.ws.close()
        self.tmp.cleanup()

    def test_initial_version_is_zero_with_imported_bytes(self):
        self.assertEqual(self.ws.current_version, 0)
        for c in self.coords:
            r = self.ws.read_version_probe(0, c)
            self.assertTrue(r.present)
            self.assertEqual(r.value, f"init-{c.id}".encode())
        # The baseline pin keeps v0 alive.
        pins = {p.name: p.version for p in self.ws.list_pins()}
        self.assertEqual(pins.get("baseline"), 0)

    def test_publish_advances_and_unmentioned_probes_keep_value(self):
        c0 = self.coords[0]
        c1 = self.coords[1]
        new_value = b"new-value-16kiB-" + b"z" * 100
        result = self.ws.publish(0, [Change(coord=c0, op="put", value=new_value)])
        self.assertEqual(result.version, 1)
        self.assertEqual(result.applied, [c0.id])
        self.assertEqual(self.ws.read_current_probe(c0).value, new_value)
        # Unmentioned probe inherits the initial blob reference.
        self.assertEqual(self.ws.read_current_probe(c1).value, f"init-{c1.id}".encode())
        # Old version stays immutable.
        self.assertEqual(self.ws.read_version_probe(0, c0).value, f"init-{c0.id}".encode())

    def test_stale_expected_version_rejects_whole_batch(self):
        self.ws.publish(0, [Change(coord=self.coords[0], op="put", value=b"v1")])
        with self.assertRaises(Exception) as ctx:
            self.ws.publish(0, [Change(coord=self.coords[0], op="put", value=b"late")])
        exc = ctx.exception
        self.assertEqual(getattr(exc, "code", None), "stale_version")
        self.assertEqual(self.ws.current_version, 1)
        self.assertEqual(self.ws.read_current_probe(self.coords[0]).value, b"v1")

    def test_duplicate_probe_in_batch_rejected(self):
        c0 = self.coords[0]
        with self.assertRaises(Exception) as ctx:
            self.ws.publish(0, [
                Change(coord=c0, op="put", value=b"a"),
                Change(coord=c0, op="delete"),
            ])
        self.assertEqual(ctx.exception.code, "duplicate_probe_in_batch")
        self.assertEqual(self.ws.current_version, 0)
        self.assertEqual(self.ws.read_current_probe(c0).value, f"init-{c0.id}".encode())

    def test_out_of_group_rejected(self):
        outsider = Coord(site="site-c", bucket=BUCKET, key="probe-x")
        with self.assertRaises(Exception) as ctx:
            self.ws.publish(0, [Change(coord=outsider, op="put", value=b"x")])
        self.assertEqual(ctx.exception.code, "probe_out_of_group")
        self.assertEqual(self.ws.current_version, 0)

    def test_delete_makes_missing_state(self):
        c0 = self.coords[0]
        self.ws.publish(0, [Change(coord=c0, op="delete")])
        r = self.ws.read_current_probe(c0)
        self.assertFalse(r.present)
        # Recreate works.
        self.ws.publish(1, [Change(coord=c0, op="put", value=b"reborn")])
        self.assertEqual(self.ws.read_current_probe(c0).value, b"reborn")

    def test_concurrent_publishers_same_version_only_one_wins(self):
        coords = coords_for(keys=KEYS[:8])
        root = Path(self.tmp.name) / "race"
        ws = WorkspaceStore.create(root, name="race", members=coords,
                                   source=InlineSource({c.id: b"old" for c in coords}))
        barrier = threading.Barrier(8)
        outcomes = []

        def worker(i):
            barrier.wait()
            try:
                r = ws.publish(0, [Change(coord=coords[i], op="put", value=f"w{i}".encode() * 8)])
                outcomes.append(("ok", r.version, i))
            except Exception as exc:  # noqa: BLE001
                outcomes.append(("err", getattr(exc, "code", str(exc)), i))

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(worker, range(8)))
        ok = [o for o in outcomes if o[0] == "ok"]
        stale = [o for o in outcomes if o[1] == "stale_version"]
        self.assertEqual(len(ok), 1, outcomes)
        self.assertEqual(len(stale), 7, outcomes)
        self.assertEqual(ws.current_version, 1)
        winner_i = ok[0][2]
        self.assertEqual(ws.read_current_probe(coords[winner_i]).value, f"w{winner_i}".encode() * 8)
        for i, c in enumerate(coords):
            if i != winner_i:
                self.assertEqual(ws.read_current_probe(c).value, b"old")
        ws.close()

    def test_sessions_pin_versions_and_close_fails(self):
        c0 = self.coords[0]
        s0 = self.ws.open_session("at-v0")
        self.assertEqual(s0.version, 0)
        self.ws.publish(0, [Change(coord=c0, op="put", value=b"version-1")])
        s1 = self.ws.open_session("at-v1")
        self.assertEqual(s1.version, 1)
        self.ws.publish(1, [Change(coord=c0, op="put", value=b"version-2")])

        # The v0 session still reads the initial bytes; the v1 session reads v1.
        self.assertEqual(self.ws.read_session_probe(s0.credential, c0).value, f"init-{c0.id}".encode())
        self.assertEqual(self.ws.read_session_probe(s1.credential, c0).value, b"version-1")
        # A fresh session follows current v2.
        s2 = self.ws.open_session()
        self.assertEqual(self.ws.read_session_probe(s2.credential, c0).value, b"version-2")

        # Batch read returns explicit per-probe state.
        batch = self.ws.read_session_many(s1.credential, self.coords)
        self.assertEqual([r.present for r in batch], [True, True])
        self.assertEqual(batch[0].value, b"version-1")

        # Closing invalidates the credential with an explicit error.
        rec = self.ws.close_session(s1.credential)
        self.assertTrue(rec.closed)
        with self.assertRaises(Exception) as ctx:
            self.ws.read_session_probe(s1.credential, c0)
        self.assertEqual(ctx.exception.code, "session_closed")
        # Unknown / forged credentials fail authentication.
        with self.assertRaises(Exception) as ctx2:
            self.ws.read_session_probe(f"{s1.session_id}.deadbeef", c0)
        self.assertEqual(ctx2.exception.code, "invalid_session_credential")
        # Other sessions unaffected.
        self.assertEqual(self.ws.read_session_probe(s0.credential, c0).value, f"init-{c0.id}".encode())
        self.ws.close_session(s0.credential)
        self.ws.close_session(s2.credential)

    def test_gc_retains_baseline_open_sessions_and_current(self):
        c0 = self.coords[0]
        # Build versions 1..5; open a session pinned at v3.
        for v in range(1, 6):
            self.ws.publish(v - 1, [Change(coord=c0, op="put", value=f"value-v{v}".encode() * 16)])
        self.assertEqual(self.ws.current_version, 5)
        old_session = self.ws.open_session("pin-v3")
        # Open it AFTER v3? It pins current=5. Instead craft a pin to v3 via API:
        self.ws.add_pin(3, "keep-v3")
        rep = self.ws.gc()
        live = set(rep["live_versions"])
        self.assertEqual(live, {0, 3, 5})
        self.assertIn(1, rep["reclaimed_versions"])
        self.assertIn(4, rep["reclaimed_versions"])
        # Retained versions readable; reclaimed manifest gone.
        self.assertEqual(self.ws.read_version_probe(3, c0).value, b"value-v3" * 16)
        self.assertEqual(self.ws.read_version_probe(5, c0).value, b"value-v5" * 16)
        with self.assertRaises(Exception) as ctx:
            self.ws.read_version_probe(1, c0)
        self.assertEqual(ctx.exception.code, "version_not_found")
        # The session opened at current 5 still works.
        self.assertEqual(self.ws.read_session_probe(old_session.credential, c0).value, b"value-v5" * 16)
        # A second GC is a no-op-ish and stays healthy.
        rep2 = self.ws.gc()
        self.assertEqual(rep2["reclaimed_versions"], [])

    def test_gc_keeps_version_pinned_by_open_session(self):
        c0 = self.coords[0]
        self.ws.publish(0, [Change(coord=c0, op="put", value=b"once")])  # v1
        sess = self.ws.open_session("pins-v1")  # pinned at 1
        for v in range(2, 6):
            self.ws.publish(v - 1, [Change(coord=c0, op="put", value=f"v{v}".encode())])
        rep = self.ws.gc()
        self.assertIn(1, rep["live_versions"])
        self.assertEqual(self.ws.read_session_probe(sess.credential, c0).value, b"once")
        self.ws.close_session(sess.credential)
        rep2 = self.ws.gc()
        self.assertIn(1, rep2["reclaimed_versions"])

    def test_recovery_sweeps_temp_and_orphan_manifest_never_becomes_current(self):
        c0 = self.coords[0]
        self.ws.publish(0, [Change(coord=c0, op="put", value=b"committed-v1")])
        self.ws.close()

        # Simulate a crashed batch that got as far as writing its manifest and
        # blob but never swapped current.json (partial persistent content).
        root = self.root
        orphan_blob = root / "blobs" / "aa" / ("a" * 64)
        orphan_blob.parent.mkdir(parents=True, exist_ok=True)
        orphan_blob.write_bytes(b"orphan-bytes")
        orphan_manifest = root / "versions" / "v0000002.json"
        orphan_manifest.write_text(json.dumps({
            "format": "calib-workspace-manifest/1", "version": 2, "parent": 1,
            "created_at": "x", "batch_id": "crashed",
            "entries": {c.id: {"blob": "a" * 64} for c in self.coords},
        }), encoding="utf-8")
        tmp_leftover = root / "tmp" / "blobs" / "dead.tmp"
        tmp_leftover.parent.mkdir(parents=True, exist_ok=True)
        tmp_leftover.write_bytes(b"partial")

        ws2 = WorkspaceStore.open(root)
        self.assertEqual(ws2.current_version, 1)  # partial batch is NOT current
        self.assertFalse(tmp_leftover.exists())  # temp swept
        # The orphan manifest is complete-but-uncommitted; GC reclaims it.
        rep = ws2.gc()
        self.assertIn(2, rep["reclaimed_versions"])
        self.assertFalse(orphan_manifest.exists())
        # Service continues and CAS from the real current works.
        r = ws2.publish(1, [Change(coord=c0, op="put", value=b"after-recovery")])
        self.assertEqual(r.version, 2)
        ws2.close()

    def test_disk_usage_counts_allocated_blocks(self):
        before = allocated_tree_bytes(self.root)
        self.ws.store_blob(b"x" * 16384)
        after = allocated_tree_bytes(self.root)
        self.assertGreaterEqual(after - before, 16384)


class HttpApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tmp = tempfile.TemporaryDirectory()
        cls.data_dir = Path(cls.tmp.name) / "data"
        cls.registry = WorkspaceRegistry(cls.data_dir)
        cls.port = free_port()
        cls.httpd = WorkspaceHTTPServer(("127.0.0.1", cls.port), WorkspaceHTTPHandler, cls.registry)
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()
        cls.client = WorkspaceClient(f"http://127.0.0.1:{cls.port}", timeout=30)
        cls.client.wait_healthy(timeout=10)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.httpd.shutdown()
        cls.httpd.server_close()
        cls.registry.close_all()
        cls.tmp.cleanup()

    def _create(self, name="http-ws", nkeys=8):
        members = [c.to_dict() for c in coords_for(keys=KEYS[:nkeys])]
        values = [
            {"site": m["site"], "bucket": m["bucket"], "key": m["key"],
             "value_b64": b64(f"seed-{m['site']}-{m['key']}".encode())}
            for m in members
        ]
        return self.client.create_workspace(name=name, members=members,
                                            source={"type": "inline", "values": values})

    def test_health_and_create_status(self):
        self.assertEqual(self.client.health()["status"], "ok")
        ws = self._create("health-ws", nkeys=2)
        self.assertEqual(ws["current_version"], 0)
        self.assertEqual(ws["member_count"], 4)
        status = self.client.status(ws["workspace_id"])
        self.assertEqual(status["current_version"], 0)
        self.assertIn("baseline", [p["name"] for p in status["pins"]])
        ids = [w["workspace_id"] for w in self.client.list_workspaces()]
        self.assertIn(ws["workspace_id"], ids)

    def test_http_publish_validation_and_cas_race(self):
        ws = self._create("race-http", nkeys=8)
        wid = ws["workspace_id"]
        members = ws["members"]
        # Stale expected version.
        with self.assertRaises(WsHttpError) as ctx:
            self.client.publish(wid, 999, [self.client.put_change(SITE_A, BUCKET, KEYS[0], b"x")])
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(ctx.exception.code, "stale_version")
        # Duplicate in batch.
        with self.assertRaises(WsHttpError) as ctx2:
            self.client.publish(wid, 0, [
                self.client.put_change(SITE_A, BUCKET, KEYS[0], b"a"),
                self.client.delete_change(SITE_A, BUCKET, KEYS[0]),
            ])
        self.assertEqual(ctx2.exception.status, 400)
        self.assertEqual(ctx2.exception.code, "duplicate_probe_in_batch")
        # Out of group.
        with self.assertRaises(WsHttpError) as ctx3:
            self.client.publish(wid, 0, [self.client.put_change("site-c", BUCKET, "rogue", b"x")])
        self.assertEqual(ctx3.exception.code, "probe_out_of_group")

        # Eight concurrent valid batches on the same v0, different probes.
        barrier = threading.Barrier(8)
        results = []

        def race(i):
            barrier.wait()
            try:
                r = self.client.publish(wid, 0, [
                    self.client.put_change(SITE_A, BUCKET, KEYS[i], f"race-{i}".encode() * 16)
                ])
                results.append(("ok", r["version"], i))
            except WsHttpError as exc:
                results.append(("err", exc.code, i))

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(race, range(8)))
        ok = [r for r in results if r[0] == "ok"]
        stale = [r for r in results if r[1] == "stale_version"]
        self.assertEqual(len(ok), 1, results)
        self.assertEqual(len(stale), 7, results)
        self.assertEqual(self.client.status(wid)["current_version"], 1)
        winner = ok[0][2]
        got = self.client.read_version_probe(wid, 1, SITE_A, BUCKET, KEYS[winner])
        self.assertEqual(got, f"race-{winner}".encode() * 16)
        # Loser batches were fully rejected.
        for i in range(8):
            if i == winner:
                continue
            got = self.client.read_version_probe(wid, 1, SITE_A, BUCKET, KEYS[i])
            self.assertEqual(got, f"seed-{SITE_A}-{KEYS[i]}".encode())

    def test_http_session_lifecycle_and_gc(self):
        ws = self._create("session-http", nkeys=2)
        wid = ws["workspace_id"]
        cred_resp = self.client.open_session(wid, label="verifier")
        cred = cred_resp["credential"]
        self.assertEqual(cred_resp["version"], 0)
        # Raw read of a seeded probe.
        data = self.client.read_session_probe(wid, cred, SITE_A, BUCKET, KEYS[0])
        self.assertEqual(data, f"seed-{SITE_A}-{KEYS[0]}".encode())
        # Missing probe via session returns None (404 mapped by client).
        self.client.publish(wid, 0, [self.client.delete_change(SITE_B, BUCKET, KEYS[0])])
        # The session is still pinned at v0 where site-b probe-1 had a seed.
        data_b = self.client.read_session_probe(wid, cred, SITE_B, BUCKET, KEYS[0])
        self.assertEqual(data_b, f"seed-{SITE_B}-{KEYS[0]}".encode())
        # A fresh session sees the deletion as missing.
        fresh = self.client.open_session(wid)
        self.assertIsNone(self.client.read_session_probe(
            wid, fresh["credential"], SITE_B, BUCKET, KEYS[0]))
        # Batch read with explicit present flags.
        br = self.client.read_session_many(wid, fresh["credential"], [
            {"site": SITE_A, "bucket": BUCKET, "key": KEYS[0]},
            {"site": SITE_B, "bucket": BUCKET, "key": KEYS[0]},
        ])
        self.assertEqual(br["version"], 1)
        self.assertEqual([(r["present"]) for r in br["reads"]], [True, False])
        # Close then read fails explicitly.
        self.client.close_session(wid, cred)
        with self.assertRaises(WsHttpError) as ctx:
            self.client.read_session_probe(wid, cred, SITE_A, BUCKET, KEYS[0])
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(ctx.exception.code, "session_closed")
        # Bad credential -> 401.
        with self.assertRaises(WsHttpError) as ctx2:
            self.client.read_session_probe(wid, "sess-nope.token", SITE_A, BUCKET, KEYS[0])
        self.assertEqual(ctx2.exception.status, 401)
        # Pin v1 explicitly and run GC; current v1 + baseline v0 remain.
        self.client.add_pin(wid, 1, "keep-one")
        rep = self.client.gc(wid)
        self.assertIn(0, rep["live_versions"])
        self.assertIn(1, rep["live_versions"])
        disk = self.client.disk(wid)
        self.assertGreater(disk["total_allocated_bytes"], 0)
        # Unknown workspace -> 404.
        with self.assertRaises(WsHttpError) as ctx3:
            self.client.status("ws-does-not-exist")
        self.assertEqual(ctx3.exception.status, 404)


class SubprocessCrashTests(unittest.TestCase):
    """Real SIGKILL of the server process and restart with the same data dir."""

    def test_kill9_restart_preserves_committed_state_and_sessions(self):
        tmp = tempfile.TemporaryDirectory()
        data_dir = Path(tmp.name) / "data"
        port = free_port()
        env = dict(os.environ)
        env["PYTHONPATH"] = str(SOLUTION_DIR)
        log = open(Path(tmp.name) / "server.log", "wb")
        cmd = [sys.executable, "-m", "calib_access.workspace",
               "--data-dir", str(data_dir), "--host", "127.0.0.1", "--port", str(port)]
        proc = subprocess.Popen(cmd, cwd=str(SOLUTION_DIR), stdout=log, stderr=subprocess.STDOUT, env=env)
        client = WorkspaceClient(f"http://127.0.0.1:{port}", timeout=15)
        try:
            client.wait_healthy(timeout=30)
            members = [c.to_dict() for c in coords_for(keys=KEYS[:2])]
            ws = client.create_workspace(
                name="crash", members=members,
                source={"type": "inline", "values": [
                    {"site": m["site"], "bucket": m["bucket"], "key": m["key"],
                     "value_b64": b64(f"seed-{i}".encode())} for i, m in enumerate(members)
                ]})
            wid = ws["workspace_id"]
            r1 = client.publish(wid, 0, [client.put_change(SITE_A, BUCKET, KEYS[0], b"batch-one")])
            r2 = client.publish(wid, r1["version"], [client.put_change(SITE_B, BUCKET, KEYS[1], b"batch-two")])
            sess = client.open_session(wid, "survives-kill")
            closed = client.open_session(wid, "will-close")
            client.close_session(wid, closed["credential"])

            proc.kill()  # SIGKILL mid-life (no graceful flush of anything)
            proc.wait(timeout=15)

            proc = subprocess.Popen(cmd, cwd=str(SOLUTION_DIR), stdout=log, stderr=subprocess.STDOUT, env=env)
            client.wait_healthy(timeout=30)
            status = client.status(wid)
            self.assertEqual(status["current_version"], r2["version"])
            # Committed batch content and the surviving session are readable.
            self.assertEqual(client.read_version_probe(wid, r1["version"], SITE_A, BUCKET, KEYS[0]),
                             b"batch-one")
            self.assertEqual(client.read_session_probe(wid, sess["credential"], SITE_A, BUCKET, KEYS[0]),
                             b"batch-one")
            # Closed session still explicitly fails after restart.
            try:
                client.read_session_probe(wid, closed["credential"], SITE_A, BUCKET, KEYS[0])
                self.fail("closed credential still readable after restart")
            except WsHttpError as exc:
                self.assertEqual(exc.code, "session_closed")
            # Continue publishing and GC after recovery.
            r3 = client.publish(wid, status["current_version"],
                                [client.put_change(SITE_A, BUCKET, KEYS[1], b"after-restart")])
            self.assertEqual(r3["version"], r2["version"] + 1)
            rep = client.gc(wid)
            self.assertIn(r3["version"], rep["live_versions"])
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
            log.close()
            tmp.cleanup()


if __name__ == "__main__":
    unittest.main(verbosity=2)
