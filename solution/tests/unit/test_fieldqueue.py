#!/usr/bin/env python3
"""Unit/integration tests for the field outgoing queue core (stdlib only).

Run:  cd solution && python3 tests/unit/test_fieldqueue.py
(or:  python3 -m pytest tests/unit/test_fieldqueue.py)

These tests exercise the durable store, crash/torn-WAL recovery, dedup and
body-mismatch rules, frozen handover snapshots, reclaim/disk accounting and the
HTTP contract in-process.  Real NATS/JetStream behaviour is covered by
tests/acceptance/queue_acceptance.py.
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

SOLUTION_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(SOLUTION_DIR))
NATS_SRC = SOLUTION_DIR.parent / "nats" / "src"
if NATS_SRC.exists():
    sys.path.insert(0, str(NATS_SRC))

from fieldqueue.client import QueueAPIError, QueueClient
from fieldqueue.diskutil import disk_report
from fieldqueue.server import GatewayRuntime
from fieldqueue.sender import SenderThread
from fieldqueue.store import (
    BodyMismatch,
    HandoverListNotFound,
    QueueStore,
    UnknownAcceptance,
    read_frames,
)
from fieldqueue.subjects import decode_token, encode_token, subject_for


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class StoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="fq-unit-")
        self.root = os.path.join(self.tmp, "queue")
        self.store = QueueStore(self.root)

    def tearDown(self) -> None:
        try:
            self.store.close()
        finally:
            shutil.rmtree(self.tmp, ignore_errors=True)

    def test_accept_dedup_and_body_mismatch(self) -> None:
        body = b"sampling-body-001" * 100
        r1 = self.store.accept("site-a", "acc-1", body)
        self.assertFalse(r1["reused"])
        self.assertEqual(r1["order"], 1)
        self.assertEqual(r1["state"], "accepted")
        self.assertIsNone(r1["seq"])
        self.assertEqual(r1["size"], len(body))

        r2 = self.store.accept("site-a", "acc-1", body)
        self.assertTrue(r2["reused"])
        self.assertEqual(r2["key"], r1["key"])
        self.assertEqual(r2["order"], 1)

        with self.assertRaises(BodyMismatch):
            self.store.accept("site-a", "acc-1", body + b"x")

        # Same accept id name on another source is a different acceptance.
        r3 = self.store.accept("site-b", "acc-1", body)
        self.assertFalse(r3["reused"])
        self.assertEqual(r3["order"], 2)
        self.assertNotEqual(r3["key"], r1["key"])

        # Distinct ids with identical bodies are both accepted.
        r4 = self.store.accept("site-a", "acc-2", body)
        r5 = self.store.accept("site-a", "acc-3", body)
        self.assertEqual([r4["order"], r5["order"]], [3, 4])

        self.assertEqual(self.store.stats()["total"], 4)

    def test_identity_validation(self) -> None:
        with self.assertRaises(Exception):
            self.store.accept("", "a", b"x")
        with self.assertRaises(Exception):
            self.store.accept("s", "", b"x")
        with self.assertRaises(Exception):
            self.store.accept("s\n", "a", b"x")

    def test_receipt_persistence_and_reopen(self) -> None:
        self.store.accept("s", "a", b"hello")
        rec = self.store.record_receipt(self.store.status("s", "a")["key"], 4242, "publish")
        self.assertEqual(rec["state"], "delivered")
        self.assertEqual(rec["seq"], 4242)
        # Idempotent receipt.
        rec2 = self.store.record_receipt(rec["key"], 4242, "reconcile")
        self.assertEqual(rec2["seq"], 4242)
        self.store.close()

        store2 = QueueStore(self.root)
        try:
            st = store2.status("s", "a")
            self.assertEqual(st["state"], "delivered")
            self.assertEqual(st["seq"], 4242)
            # New acceptance continues global order.
            r = store2.accept("s", "b", b"world")
            self.assertEqual(r["order"], 2)
            # Delivered key still dedups to the original result.
            again = store2.accept("s", "a", b"hello")
            self.assertTrue(again["reused"])
            self.assertEqual(again["seq"], 4242)
        finally:
            store2.close()

    def test_torn_tail_is_ignored(self) -> None:
        self.store.accept("s", "good-1", b"body-one")
        key_good = self.store.status("s", "good-1")["key"]
        self.store.close()

        wal = os.path.join(self.root, "wal", "seg-00000001.log")
        with open(wal, "ab") as fh:
            # A half-written frame: valid magic + huge length + partial payload.
            fh.write(b"FQUE" + (999999).to_bytes(4, "big") + b"\x01")
            fh.write(b'{"key":"torn",')  # partial JSON
            fh.flush()
            os.fsync(fh.fileno())

        frames, valid_end, size = read_frames(wal)
        self.assertGreater(size, valid_end)
        self.assertEqual(len(frames), 1)  # only the good accept

        store2 = QueueStore(self.root)
        try:
            self.assertIsNotNone(store2.status("s", "good-1"))
            self.assertIsNone(store2.status("s", "torn"))
            # The torn tail was truncated: appending works and the torn key can
            # now be accepted fresh.
            r = store2.accept("s", "torn", b"fresh-body")
            self.assertFalse(r["reused"])
            self.assertEqual(r["order"], 2)
            frames2, _, size2 = read_frames(wal)
            self.assertEqual(len(frames2), 2)
        finally:
            store2.close()
        _ = key_good

    def test_torn_receipt_frame_keeps_record_accepted(self) -> None:
        self.store.accept("s", "a", b"body")
        key = self.store.status("s", "a")["key"]
        self.store.close()
        wal = os.path.join(self.root, "wal", "seg-00000001.log")
        # A complete ACCEPT frame exists; append a torn RECEIPT frame tail.
        with open(wal, "ab") as fh:
            payload = json.dumps({"key": key, "seq": 999}).encode()
            import struct
            import zlib
            fh.write(b"FQUE" + struct.pack(">I", len(payload) + 40) + b"\x02" + payload)
            fh.flush()
            os.fsync(fh.fileno())
        store2 = QueueStore(self.root)
        try:
            st = store2.status("s", "a")
            self.assertEqual(st["state"], "accepted")  # torn receipt ignored
            self.assertIsNone(st["seq"])
            # The receipt can be recorded again and survives another reopen.
            store2.record_receipt(key, 999, how="reconcile")
            store2.close()
            store3 = QueueStore(self.root)
            try:
                st3 = store3.status("s", "a")
                self.assertEqual(st3["state"], "delivered")
                self.assertEqual(st3["seq"], 999)
            finally:
                store3.close()
        finally:
            if not store2._closed:
                store2.close()

    def test_bad_crc_frame_ignored(self) -> None:
        self.store.accept("s", "good", b"x")
        self.store.close()
        wal = os.path.join(self.root, "wal", "seg-00000001.log")
        with open(wal, "ab") as fh:
            # Well-formed frame header but corrupted CRC.
            payload = b'{"key":"bad"}'
            import struct, zlib
            fh.write(b"FQUE" + struct.pack(">I", len(payload)) + b"\x01" + payload
                     + struct.pack(">I", (zlib.crc32(payload) ^ 0xFFFFFFFF) & 0xFFFFFFFF))
        store2 = QueueStore(self.root)
        try:
            self.assertEqual(store2.stats()["total"], 1)
            self.assertIsNone(store2.status("s", "bad"))
        finally:
            store2.close()

    def test_handover_snapshot_is_frozen(self) -> None:
        self.store.accept("s", "a", b"1")
        self.store.accept("s", "b", b"2")
        snap1 = self.store.open_handover_list("officer-A")
        self.assertEqual(snap1["total"], 2)
        self.assertEqual([e["accept_id"] for e in snap1["entries"]], ["a", "b"])

        # Progress after opening must not change the old snapshot.
        key_a = self.store.status("s", "a")["key"]
        self.store.record_receipt(key_a, 101)
        self.store.accept("s", "c", b"3")

        page = self.store.read_handover_list(snap1["list_id"], 0, 1)
        self.assertEqual(page["total"], 2)
        self.assertEqual(page["entries"][0]["state"], "accepted")
        self.assertIsNone(page["entries"][0]["stream_seq"])
        full = self.store.read_handover_list(snap1["list_id"], 0, 64)
        self.assertEqual(full["entries"], snap1["entries"])

        snap2 = self.store.open_handover_list("officer-B")
        self.assertEqual(snap2["total"], 3)
        states = {e["accept_id"]: (e["state"], e["stream_seq"]) for e in snap2["entries"]}
        self.assertEqual(states["a"], ("delivered", 101))
        self.assertEqual(states["b"], ("accepted", None))

        with self.assertRaises(HandoverListNotFound):
            self.store.read_handover_list("HL-999999")

        # Snapshot files survive reopen and remain readable.
        self.store.close()
        store2 = QueueStore(self.root)
        try:
            page = store2.read_handover_list(snap1["list_id"], 0, 64)
            self.assertEqual(page["entries"], snap1["entries"])
        finally:
            store2.close()

    def test_reclaim_keeps_metadata_and_pending_blobs(self) -> None:
        body_delivered = b"d" * 96 * 1024
        body_pending = b"p" * 96 * 1024
        r1 = self.store.accept("s", "d1", body_delivered)
        r2 = self.store.accept("s", "p1", body_pending)
        self.store.record_receipt(r1["key"], 7)

        # An orphan blob (no record) plus a temp file.
        orphan_sha = "a" * 64
        op = self.store.blob_path(orphan_sha)
        os.makedirs(os.path.dirname(op), exist_ok=True)
        with open(op, "wb") as fh:
            fh.write(b"orphan" * 1000)
        with open(os.path.join(self.store.tmp_dir, "leftover.tmp"), "wb") as fh:
            fh.write(b"tmp" * 1000)

        rep = self.store.reclaim()
        self.assertGreaterEqual(rep["removed_orphan_or_delivered_blobs"], 2)  # d1 + orphan
        self.assertGreaterEqual(rep["removed_tmp_files"], 1)
        self.assertFalse(os.path.exists(self.store.blob_path(r1["sha"])))
        self.assertTrue(os.path.exists(self.store.blob_path(r2["sha"])))  # pending kept
        self.assertFalse(os.path.exists(op))

        # Metadata / dedup / sequence survive and the WAL is still appendable.
        st = self.store.status("s", "d1")
        self.assertEqual(st["state"], "delivered")
        self.assertEqual(st["seq"], 7)
        again = self.store.accept("s", "d1", body_delivered)
        self.assertTrue(again["reused"])
        self.assertEqual(again["seq"], 7)
        r3 = self.store.accept("s", "new", b"n")
        self.assertEqual(r3["order"], 3)
        # No deleted-but-open WAL fd in this process after compaction.
        rep2 = self.store.reclaim()
        self.assertEqual(rep2["disk_after"]["deleted_open_bytes"], 0)
        report = disk_report(self.root, [os.getpid()])
        self.assertEqual(report["deleted_open_bytes"], 0)

    def test_disk_accounting_counts_blocks(self) -> None:
        rep = disk_report(self.root, [os.getpid()])
        self.assertGreater(rep["allocated_bytes"], 0)
        self.assertIn("total_allocated_bytes", rep)

    def test_subject_encoding(self) -> None:
        s = subject_for("field.gateway", "site-a", "acc-1")
        self.assertTrue(s.startswith("field.gateway."))
        self.assertNotIn("*", s)
        self.assertNotIn(">", s)
        self.assertEqual(decode_token(encode_token("site-a")), "site-a")
        long_id = "x" * 500
        tok = encode_token(long_id)
        self.assertLessEqual(len(tok), 64)


class FakeSender:
    """Stand-in for SenderThread in HTTP unit tests (no NATS needed)."""

    def __init__(self) -> None:
        self.connected = False

    def stats_extra(self) -> dict:
        return {"nats_connected": False, "sender_last_error": None,
                "sender_published": 0, "sender_reconciled": 0}

    def verify(self, source: str, accept_id: str, timeout: float = 8.0) -> dict:
        return {"source": source, "accept_id": accept_id,
                "verification": "temporarily_unverifiable",
                "reason": "fake sender: no NATS in unit test"}

    def stop(self) -> None:
        pass

    def join(self, timeout: float = None) -> None:
        pass


class HTTPTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="fq-http-")
        self.root = os.path.join(self.tmp, "queue")
        self.store = QueueStore(self.root)
        self.sender = FakeSender()
        self.runtime = GatewayRuntime(self.store, self.sender, "127.0.0.1", free_port())
        threading.Thread(target=self.runtime.serve_forever, daemon=True).start()
        self.client = QueueClient(self.runtime.url, timeout=10)
        self.client.wait_healthy(10)

    def tearDown(self) -> None:
        try:
            self.runtime.request_shutdown()
            time.sleep(0.1)
            self.runtime.close()
        finally:
            shutil.rmtree(self.tmp, ignore_errors=True)

    def test_http_submit_retry_mismatch_status_lists_reclaim(self) -> None:
        body = bytes((i * 37 + 7) & 0xFF for i in range(4096))
        r = self.client.submit("site-a", "acc-1", body)
        self.assertEqual(r["state"], "accepted")
        self.assertFalse(r["reused"])
        r2 = self.client.submit("site-a", "acc-1", body)
        self.assertTrue(r2["reused"])
        self.assertEqual(r2["order"], r["order"])

        with self.assertRaises(QueueAPIError) as cm:
            self.client.submit("site-a", "acc-1", body + b" Different")
        self.assertEqual(cm.exception.status, 409)
        self.assertEqual(cm.exception.code, "body_mismatch")

        st = self.client.status("site-a", "acc-1")
        self.assertEqual(st["state"], "accepted")
        with self.assertRaises(QueueAPIError) as cm2:
            self.client.status("nope", "nope")
        self.assertEqual(cm2.exception.status, 404)

        snap = self.client.open_list("tester")
        self.assertEqual(snap["total"], 1)
        page = self.client.read_list(snap["list_id"], 0, 10)
        self.assertEqual(len(page["entries"]), 1)

        rec = self.client.reclaim()
        self.assertIn("disk_after", rec)
        self.assertEqual(self.client.disk()["deleted_open_bytes"], 0)

        stats = self.client.stats()
        self.assertEqual(stats["total"], 1)
        self.assertIn("nats_connected", stats)

        # JSON envelope submission path.
        rj = self.client.submit_json("site-b", "j-1", b'{"x":1}')
        self.assertEqual(rj["source"], "site-b")
        self.assertEqual(self.client.status("site-b", "j-1")["size"], 7)

    def test_http_verify_offline_is_explicit(self) -> None:
        self.client.submit("s", "v1", b"verify-me")
        v = self.client.verify("s", "v1", timeout=5)
        self.assertEqual(v["verification"], "temporarily_unverifiable")
        self.assertIn("reason", v)


if __name__ == "__main__":
    unittest.main(verbosity=2)
