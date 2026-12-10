"""Offline PublishAuditor tests (stdlib unittest, no server required)."""

from __future__ import annotations

import hashlib
import json
import os
import resource
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from nats.protocol.pub_audit import (  # noqa: E402
    AuditError,
    AuditStatus,
    Direction,
    PublishAuditor,
)

INBOUND = Direction.INBOUND
OUTBOUND = Direction.OUTBOUND


def pub_frame(subject, reply, payload):
    head = f"PUB {subject} {reply} {len(payload)}\r\n".encode()
    return head + payload + b"\r\n"


def hpub_frame(subject, reply, header, payload):
    total = len(header) + len(payload)
    head = f"HPUB {subject} {reply} {len(header)} {total}\r\n".encode()
    return head + header + payload + b"\r\n"


def msg_frame(subject, sid, reply, payload, header=None):
    if header is None:
        head = f"MSG {subject} {sid} {reply} {len(payload)}\r\n".encode()
        return head + payload + b"\r\n"
    total = len(header) + len(payload)
    head = f"HMSG {subject} {sid} {reply} {len(header)} {total}\r\n".encode()
    return head + header + payload + b"\r\n"


def puback(reply, stream, seq, duplicate=False):
    body = json.dumps({"stream": stream, "seq": seq, "duplicate": duplicate}).encode()
    return msg_frame(reply, "1", "", body)


def err_ack(reply, code=500, description="boom"):
    body = json.dumps(
        {"error": {"code": code, "description": description, "type": "io.nats.server.err"}}
    ).encode()
    return msg_frame(reply, "1", "", body)


def feed_fragments(auditor, conn, direction, blob, sizes):
    """Feed blob using successive fragment sizes from the ``sizes`` cycle."""
    pos = 0
    i = 0
    while pos < len(blob):
        size = sizes[i % len(sizes)]
        i += 1
        chunk = blob[pos : pos + size]
        auditor.submit(conn, direction, chunk)
        pos += size


class PublishAuditorTest(unittest.TestCase):
    def test_basic_pub_ack_match(self):
        a = PublishAuditor()
        payload = b"hello world"
        out = pub_frame("ORDERS.new", "$JS.ACK.x.1", payload)
        inb = puback("$JS.ACK.x.1", "ORDERS", 42, True)
        feed_fragments(a, "c1", OUTBOUND, out, [3, 7, 1, 16])
        feed_fragments(a, "c1", INBOUND, inb, [5])
        a.finish("c1", OUTBOUND)
        a.finish("c1", INBOUND)

        (rec,) = a.records()
        self.assertEqual(rec.connection, "c1")
        self.assertEqual(rec.subject, "ORDERS.new")
        self.assertEqual(rec.reply_subject, "$JS.ACK.x.1")
        self.assertEqual(rec.payload_size, len(payload))
        self.assertEqual(rec.payload_sha256, hashlib.sha256(payload).hexdigest())
        self.assertEqual(rec.status, AuditStatus.ACKED)
        self.assertEqual(rec.stream, "ORDERS")
        self.assertEqual(rec.sequence, 42)
        self.assertTrue(rec.duplicate)
        self.assertTrue(rec.confirmed)

    def test_hpub_hash_and_length_cover_payload_only(self):
        a = PublishAuditor()
        header = b"NATS/1.0\r\nK: V\r\n\r\n"
        payload = bytes(range(256)) * 4
        blob = hpub_frame("S", "R.1", header, payload)
        feed_fragments(a, 1, OUTBOUND, blob, [13, 64, 100, 2, 999])
        a.finish(1, OUTBOUND)
        a.finish(1, INBOUND)
        (rec,) = a.records()
        self.assertEqual(rec.payload_size, len(payload))
        self.assertEqual(rec.payload_sha256, hashlib.sha256(payload).hexdigest())
        self.assertNotEqual(rec.payload_sha256, hashlib.sha256(header + payload).hexdigest())
        self.assertEqual(rec.status, AuditStatus.UNCONFIRMED)

    def test_pending_until_inbound_finished(self):
        a = PublishAuditor()
        a.submit("c", OUTBOUND, pub_frame("S", "R", b"x"))
        a.finish("c", OUTBOUND)
        # Inbound still open: more acks could arrive.
        (rec,) = a.records()
        self.assertEqual(rec.status, AuditStatus.PENDING)
        a.finish("c", INBOUND)
        self.assertEqual(a.records()[0].status, AuditStatus.UNCONFIRMED)

    def test_ack_before_publish(self):
        a = PublishAuditor()
        payload = b"data-bytes"
        # Inbound ack fully delivered and closed before the publish completes.
        feed_fragments(a, "c", INBOUND, puback("R.9", "ST", 7), [4, 4])
        a.finish("c", INBOUND)
        self.assertEqual(a.records(), [])
        feed_fragments(a, "c", OUTBOUND, pub_frame("S", "R.9", payload), [2, 30, 5])
        a.finish("c", OUTBOUND)
        (rec,) = a.records()
        self.assertEqual(rec.status, AuditStatus.ACKED)
        self.assertEqual(rec.stream, "ST")
        self.assertEqual(rec.sequence, 7)
        self.assertFalse(rec.duplicate)

    def test_error_json_ack_is_rejection(self):
        a = PublishAuditor()
        a.submit("c", OUTBOUND, pub_frame("S", "R", b"p"))
        a.submit("c", INBOUND, err_ack("R", code=503, description="max messages"))
        a.finish("c", OUTBOUND)
        a.finish("c", INBOUND)
        (rec,) = a.records()
        self.assertEqual(rec.status, AuditStatus.REJECTED)
        self.assertEqual(rec.error_code, 503)
        self.assertEqual(rec.error_description, "max messages")

    def test_hmsg_503_is_rejection(self):
        a = PublishAuditor()
        a.submit("c", OUTBOUND, pub_frame("S", "R", b"p"))
        header = b"NATS/1.0 503 No Responders\r\n\r\n"
        a.submit("c", INBOUND, msg_frame("R", "1", "", b"", header=header))
        a.finish("c", OUTBOUND)
        a.finish("c", INBOUND)
        (rec,) = a.records()
        self.assertEqual(rec.status, AuditStatus.REJECTED)
        self.assertEqual(rec.error_code, 503)
        self.assertIn("No Responders", rec.error_description)

    def test_same_reply_subject_different_connections_do_not_cross_match(self):
        a = PublishAuditor()
        for conn in ("a", "b"):
            a.submit(conn, OUTBOUND, pub_frame("S", "SAME.REPLY", b"payload"))
        # Only connection "a" gets an ack.
        a.submit("a", INBOUND, puback("SAME.REPLY", "ST", 1))
        for conn in ("a", "b"):
            a.finish(conn, OUTBOUND)
            a.finish(conn, INBOUND)
        by_conn = {r.connection: r for r in a.records()}
        self.assertEqual(by_conn["a"].status, AuditStatus.ACKED)
        self.assertEqual(by_conn["b"].status, AuditStatus.UNCONFIRMED)

    def test_ack_without_publish_never_creates_record(self):
        a = PublishAuditor()
        a.submit("c", INBOUND, puback("R.orphan", "ST", 1))
        a.finish("c", INBOUND)
        a.finish("c", OUTBOUND)
        self.assertEqual(a.records(), [])

    def test_unrelated_traffic_and_no_reply_pubs_ignored(self):
        a = PublishAuditor()
        out = (
            b"CONNECT {\"verbose\":false}\r\n"
            b"PING\r\n"
            b"SUB foo 1\r\n"
            b"UNSUB 1 5\r\n"
            b"PUB noreply 9\r\nabcdefghi\r\n"  # no reply subject, not audited
            + pub_frame("S", "R", b"z")
        )
        inb = (
            b"INFO {\"server_id\":\"x\"}\r\n"
            b"PONG\r\n"
            b"+OK\r\n"
            b"-ERR 'some thing'\r\n"
            b"MSG other 2 3\r\nabc\r\n"  # delivery subject matches no reply
            + puback("R", "ST", 9)
        )
        feed_fragments(a, "c", OUTBOUND, out, [11, 1, 33])
        feed_fragments(a, "c", INBOUND, inb, [7, 7, 7, 7])
        a.close("c")
        (rec,) = a.records()
        self.assertEqual(rec.subject, "S")
        self.assertEqual(rec.status, AuditStatus.ACKED)
        self.assertEqual(rec.sequence, 9)

    def test_bad_frame_length_diagnostic(self):
        a = PublishAuditor()
        a.submit("c", OUTBOUND, b"PUB S R 5\r\nab\r\n")
        with self.assertRaises(AuditError) as cm:
            a.finish("c", OUTBOUND)
        self.assertEqual(cm.exception.connection, "c")
        self.assertEqual(cm.exception.direction, OUTBOUND)

        a2 = PublishAuditor()
        with self.assertRaises(AuditError) as cm2:
            a2.submit("c", OUTBOUND, b"PUB S R nope\r\nx\r\n")
        self.assertEqual(cm2.exception.direction, OUTBOUND)

    def test_invalid_header_range_diagnostic(self):
        a = PublishAuditor()
        # header length 0 is invalid; also header larger than total.
        with self.assertRaises(AuditError) as cm:
            a.submit("c", OUTBOUND, b"HPUB S R 0 3\r\nabc\r\n")
        self.assertEqual(cm.exception.direction, OUTBOUND)

        a2 = PublishAuditor()
        with self.assertRaises(AuditError) as cm2:
            a2.submit("c", INBOUND, b"HMSG S 1 R 10 3\r\nabc\r\n")
        self.assertEqual(cm2.exception.direction, INBOUND)

    def test_missing_frame_ending_and_truncation_diagnostics(self):
        a = PublishAuditor()
        a.submit("c", OUTBOUND, b"PUB S R 4\r\nab")
        with self.assertRaises(AuditError) as cm:
            a.finish("c", OUTBOUND)
        self.assertEqual(cm.exception.direction, OUTBOUND)
        self.assertIn("truncated", str(cm.exception))

        a2 = PublishAuditor()
        with self.assertRaises(AuditError) as cm2:
            a2.submit("c2", OUTBOUND, b"PUB S R 4\r\nabcdXX")
        self.assertEqual(cm2.exception.connection, "c2")
        self.assertIn("frame ending", str(cm2.exception))

    def test_dead_connection_isolated_from_others(self):
        a = PublishAuditor()
        # Good record parsed on "bad" before the fatal frame.
        a.submit("bad", OUTBOUND, pub_frame("S", "R.good", b"earlier"))
        a.submit("bad", INBOUND, puback("R.good", "ST", 3))
        with self.assertRaises(AuditError):
            a.submit("bad", OUTBOUND, b"HPUB S R 9 4\r\nbad!\r\n")
        with self.assertRaises(AuditError):
            a.submit("bad", OUTBOUND, b"PUB X Z 1\r\ny\r\n")
        # Earlier complete record remains and is matched.
        (rec,) = a.records("bad")
        self.assertEqual(rec.status, AuditStatus.ACKED)
        self.assertEqual(rec.sequence, 3)
        # Other connection keeps working.
        a.submit("good", OUTBOUND, pub_frame("S2", "R2", b"ok"))
        a.submit("good", INBOUND, puback("R2", "ST2", 10))
        a.close("good")
        self.assertEqual(a.records("good")[0].status, AuditStatus.ACKED)
        # A brand new connection in the same process works too.  With no
        # inbound capture, the record stays pending until that direction is
        # finalized.
        a.submit("fresh", OUTBOUND, pub_frame("S3", "R3", b"new"))
        a.finish("fresh", OUTBOUND)
        self.assertEqual(a.records("fresh")[0].status, AuditStatus.PENDING)
        a.finish("fresh", INBOUND)
        self.assertEqual(a.records("fresh")[0].status, AuditStatus.UNCONFIRMED)

    def test_interleaved_connections_and_directions(self):
        a = PublishAuditor()
        payloads = {f"c{i}": (f"reply-{i}".encode(), os.urandom(1000)) for i in range(5)}
        out_blobs = {
            c: pub_frame("S", r.decode(), p) + b"PING\r\n" for c, (r, p) in payloads.items()
        }
        in_blobs = {
            c: b"PONG\r\n" + puback(r.decode(), "STR", i + 1)
            for i, (c, (r, p)) in enumerate(payloads.items())
        }
        # Round-robin tiny fragments across connections and directions.
        cursors = {}
        blobs = {}
        for c in out_blobs:
            blobs[(c, OUTBOUND)] = out_blobs[c]
            blobs[(c, INBOUND)] = in_blobs[c]
            cursors[(c, OUTBOUND)] = 0
            cursors[(c, INBOUND)] = 0
        size_cycle = [1, 2, 3, 5, 8, 13]
        step = 0
        while any(cursors[k] < len(blobs[k]) for k in blobs):
            for key in list(blobs):
                pos = cursors[key]
                if pos >= len(blobs[key]):
                    continue
                size = size_cycle[step % len(size_cycle)]
                a.submit(key[0], key[1], blobs[key][pos : pos + size])
                cursors[key] = pos + size
                step += 1
        for c in out_blobs:
            a.finish(c, OUTBOUND)
            a.finish(c, INBOUND)
        for i, c in enumerate(payloads):
            (rec,) = a.records(c)
            _, payload = payloads[c]
            self.assertEqual(rec.payload_sha256, hashlib.sha256(payload).hexdigest())
            self.assertEqual(rec.status, AuditStatus.ACKED)
            self.assertEqual(rec.sequence, i + 1)

    def test_arbitrary_payload_bytes_preserved(self):
        a = PublishAuditor()
        payload = bytes(range(256)) + b"\r\nPUB fake R 999\r\n" + b"\x00\xff" * 100
        blob = pub_frame("S", "R", payload)
        # Split inside embedded CRLF and fake control lines.
        feed_fragments(a, "c", OUTBOUND, blob, [17, 63, 257, 9, 500])
        a.finish("c", OUTBOUND)
        a.finish("c", INBOUND)
        (rec,) = a.records()
        self.assertEqual(rec.payload_size, len(payload))
        self.assertEqual(rec.payload_sha256, hashlib.sha256(payload).hexdigest())

    def test_double_finish_and_finish_then_submit(self):
        a = PublishAuditor()
        a.finish("c", OUTBOUND)
        a.finish("c", OUTBOUND)  # idempotent
        with self.assertRaises(AuditError):
            a.submit("c", OUTBOUND, b"PING\r\n")

    def test_empty_payload_and_crlf_split_across_fragments(self):
        a = PublishAuditor()
        blob = pub_frame("S", "R", b"")
        # Fragment boundaries split the final CRLF.
        feed_fragments(a, "c", OUTBOUND, blob, [7, 20, 1, 1])
        a.submit("c", INBOUND, puback("R", "ST", 1))
        a.close("c")
        (rec,) = a.records()
        self.assertEqual(rec.payload_size, 0)
        self.assertEqual(rec.payload_sha256, hashlib.sha256(b"").hexdigest())
        self.assertEqual(rec.status, AuditStatus.ACKED)

    def test_hpub_empty_payload(self):
        a = PublishAuditor()
        header = b"NATS/1.0\r\n\r\n"
        blob = hpub_frame("S", "R", header, b"")
        feed_fragments(a, "c", OUTBOUND, blob, [4, 4, 4, 4, 4])
        a.finish("c", OUTBOUND)
        a.finish("c", INBOUND)
        (rec,) = a.records()
        self.assertEqual(rec.payload_size, 0)
        self.assertEqual(rec.payload_sha256, hashlib.sha256(b"").hexdigest())

    def test_memoryview_and_bytearray_inputs(self):
        a = PublishAuditor()
        blob = pub_frame("S", "R", b"view-me")
        a.submit("c", OUTBOUND, memoryview(blob[:5]))
        a.submit("c", OUTBOUND, bytearray(blob[5:]))
        a.finish("c", OUTBOUND)
        a.finish("c", INBOUND)
        (rec,) = a.records()
        self.assertEqual(rec.payload_sha256, hashlib.sha256(b"view-me").hexdigest())

    def test_unknown_control_lines_tolerated(self):
        a = PublishAuditor()
        a.submit("c", OUTBOUND, b"\r\n")  # bare empty line
        a.submit("c", OUTBOUND, b"WEIRD some args\r\n")
        a.submit("c", OUTBOUND, pub_frame("S", "R", b"x"))
        a.finish("c", OUTBOUND)
        a.finish("c", INBOUND)
        (rec,) = a.records()
        self.assertEqual(rec.subject, "S")
        self.assertEqual(rec.status, AuditStatus.UNCONFIRMED)

    def test_overlong_control_line_is_diagnostic(self):
        a = PublishAuditor(control_line_limit=64)
        with self.assertRaises(AuditError) as cm:
            a.submit("c", OUTBOUND, b"PUB " + b"A" * 100)  # no CRLF, over limit
        self.assertEqual(cm.exception.direction, OUTBOUND)

    def test_non_json_response_is_unrelated_not_rejection(self):
        a = PublishAuditor()
        a.submit("c", OUTBOUND, pub_frame("S", "R", b"p"))
        a.submit("c", INBOUND, msg_frame("R", "1", "", b"not-json-at-all"))
        a.close("c")
        (rec,) = a.records()
        self.assertEqual(rec.status, AuditStatus.UNCONFIRMED)

    def test_puback_missing_fields_is_unrelated(self):
        a = PublishAuditor()
        a.submit("c", OUTBOUND, pub_frame("S", "R", b"p"))
        body = json.dumps({"stream": "ST"}).encode()  # seq missing
        a.submit("c", INBOUND, msg_frame("R", "1", "", body))
        a.close("c")
        (rec,) = a.records()
        self.assertEqual(rec.status, AuditStatus.UNCONFIRMED)

    def test_hpub_header_split_across_fragments_excluded_from_hash(self):
        a = PublishAuditor()
        header = b"NATS/1.0\r\nA: " + b"H" * 300 + b"\r\n\r\n"
        payload = b"P" * 5000
        blob = hpub_frame("S", "R", header, payload)
        feed_fragments(a, "c", OUTBOUND, blob, [19, 37, 128, 255, 511, 1024])
        a.close("c")
        (rec,) = a.records()
        self.assertEqual(rec.payload_size, len(payload))
        self.assertEqual(rec.payload_sha256, hashlib.sha256(payload).hexdigest())

    def test_large_payloads_memory_and_accuracy(self):
        # The handoff scenario: eight connections, one 8 MiB publish each,
        # fragments <= 64 KiB, none finishing early, one ack-first connection
        # and one truncated connection.  Fragments are generated on demand
        # (like reading a live capture), never buffered as full blobs.
        size = 8 * 1024 * 1024
        conns = [f"conn{i}" for i in range(8)]
        chunk = 64 * 1024

        def payload_at(c_index, start, length):
            marker = f"conn{c_index}-".encode()
            # Reconstruct deterministic distinct bytes without storing them.
            out = bytearray()
            pos = start
            while len(out) < length:
                cycle = marker[pos % len(marker) :]
                take = min(length - len(out), len(cycle))
                out += cycle[:take]
                pos += take
            return bytes(out)

        def expected_sha(c_index):
            h = hashlib.sha256()
            remaining = size
            pos = 0
            while remaining:
                take = min(chunk, remaining)
                h.update(payload_at(c_index, pos, take))
                pos += take
                remaining -= take
            return h.hexdigest()

        def frame_prefix(c_index):
            header = (
                b"NATS/1.0\r\nX-Conn: " + str(c_index).encode() + b"\r\n\r\n"
                if c_index % 2
                else None
            )
            reply = f"$JS.ACK.conn{c_index}"
            if header is not None:
                total = len(header) + size
                head = f"HPUB ORDERS.new {reply} {len(header)} {total}\r\n".encode()
                return head + header, len(header)
            return f"PUB ORDERS.new {reply} {size}\r\n".encode(), 0

        def iter_frame_fragments(c_index, truncate_crlf=False):
            prefix, _ = frame_prefix(c_index)
            for i in range(0, len(prefix), chunk):
                yield prefix[i : i + chunk]
            sent = 0
            while sent < size:
                take = min(chunk, size - sent)
                yield payload_at(c_index, sent, take)
                sent += take
            if not truncate_crlf:
                yield b"\r\n"

        auditor = PublishAuditor()

        def current_rss_kib():
            return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

        baseline = current_rss_kib()
        peak_delta = 0

        # Connection 0: inbound ack delivered and finalized first.
        auditor.submit(conns[0], INBOUND, puback(f"$JS.ACK.{conns[0]}", "ORDERS", 100))
        auditor.finish(conns[0], INBOUND)
        for c in conns[1:7]:
            feed_fragments(auditor, c, INBOUND, puback(f"$JS.ACK.{c}", "ORDERS", 200), [37, 37])
            auditor.finish(c, INBOUND)

        # Round-robin one fragment per connection so no publish finishes
        # before the final wave.  conn7 is cut before its trailing CRLF.
        generators = {
            c: iter_frame_fragments(i, truncate_crlf=(c == conns[7]))
            for i, c in enumerate(conns)
        }
        active = set(conns)
        while active:
            for c in list(active):
                try:
                    frag = next(generators[c])
                except StopIteration:
                    active.discard(c)
                    continue
                auditor.submit(c, OUTBOUND, frag)
                peak_delta = max(peak_delta, current_rss_kib() - baseline)

        for c in conns[:7]:
            auditor.finish(c, OUTBOUND)
        with self.assertRaises(AuditError) as cm:
            auditor.finish(conns[7], OUTBOUND)
        self.assertEqual(cm.exception.connection, conns[7])
        self.assertEqual(cm.exception.direction, OUTBOUND)

        # Accuracy: length and digest for every fully delivered publish.
        for i, c in enumerate(conns[:7]):
            (rec,) = auditor.records(c)
            self.assertEqual(rec.payload_size, size)
            self.assertEqual(rec.payload_sha256, expected_sha(i))
            self.assertEqual(rec.status, AuditStatus.ACKED)
            self.assertEqual(rec.reply_subject, f"$JS.ACK.{c}")
        # First connection's early ack matched once its publish arrived.
        self.assertEqual(auditor.records(conns[0])[0].stream, "ORDERS")
        self.assertEqual(auditor.records(conns[0])[0].sequence, 100)
        # Truncated connection produced no record (frame never completed).
        self.assertEqual(auditor.records(conns[7]), [])

        print(
            "\npeak RSS delta during 8x8MiB audit: "
            f"{peak_delta} KiB ({peak_delta / 1024:.1f} MiB)"
        )
        self.assertLess(peak_delta, 20 * 1024)


if __name__ == "__main__":
    unittest.main(verbosity=2)
