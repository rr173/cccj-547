"""Standalone memory/accuracy check for the handoff scenario.

Simulates eight connections with one 8 MiB JetStream publish each, fed in
<= 64 KiB fragments that are generated on demand.  One connection's ack is
delivered before its publish, another is truncated at the publish ending.
Measures the RSS delta against the idle RSS of a freshly initialized auditor.
"""

from __future__ import annotations

import hashlib
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from nats.protocol.pub_audit import AuditError, AuditStatus, Direction, PublishAuditor  # noqa: E402

SIZE = 8 * 1024 * 1024
CHUNK = 64 * 1024
N = 8


def rss_kib() -> int:
    with open(f"/proc/{os.getpid()}/status") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    raise RuntimeError("VmRSS unavailable")


def payload_at(idx, start, length):
    marker = f"conn{idx}-".encode()
    out = bytearray()
    pos = start
    while len(out) < length:
        cycle = marker[pos % len(marker):]
        take = min(length - len(out), len(cycle))
        out += cycle[:take]
        pos += take
    return bytes(out)


def expected_digest(idx):
    h = hashlib.sha256()
    remaining, pos = SIZE, 0
    while remaining:
        take = min(CHUNK, remaining)
        h.update(payload_at(idx, pos, take))
        pos += take
        remaining -= take
    return h.hexdigest()


def iter_outbound(idx, truncated=False):
    reply = f"$JS.ACK.conn{idx}"
    if idx % 2:
        header = b"NATS/1.0\r\nX-C: " + str(idx).encode() + b"\r\n\r\n"
        head = f"HPUB ORDERS.new {reply} {len(header)} {len(header) + SIZE}\r\n".encode()
        prefix = head + header
    else:
        prefix = f"PUB ORDERS.new {reply} {SIZE}\r\n".encode()
    for i in range(0, len(prefix), CHUNK):
        yield prefix[i : i + CHUNK]
    sent = 0
    while sent < SIZE:
        take = min(CHUNK, SIZE - sent)
        yield payload_at(idx, sent, take)
        sent += take
    if not truncated:
        yield b"\r\n"


def ack_frame(reply, seq):
    body = json.dumps({"stream": "ORDERS", "seq": seq, "duplicate": False}).encode()
    return f"MSG {reply} 1 {len(body)}\r\n".encode() + body + b"\r\n"


def main() -> int:
    # Idle baseline: auditor initialized, no captures ingested yet.
    auditor = PublishAuditor()
    baseline = rss_kib()
    peak = baseline

    conns = [f"conn{i}" for i in range(N)]

    # conn0: ack direction completes before the publish is delivered.
    auditor.submit(conns[0], Direction.INBOUND, ack_frame("$JS.ACK.conn0", 1000))
    auditor.finish(conns[0], Direction.INBOUND)
    for i in range(1, N - 1):
        blob = ack_frame(f"$JS.ACK.conn{i}", 2000 + i)
        for j in range(0, len(blob), 333):
            auditor.submit(conns[i], Direction.INBOUND, blob[j : j + 333])
        auditor.finish(conns[i], Direction.INBOUND)

    gens = {
        c: iter_outbound(i, truncated=(i == N - 1))
        for i, c in enumerate(conns)
    }
    active = set(conns)
    while active:
        for c in list(active):
            try:
                frag = next(gens[c])
            except StopIteration:
                active.discard(c)
                continue
            auditor.submit(c, Direction.OUTBOUND, frag)
        peak = max(peak, rss_kib())

    for c in conns[:-1]:
        auditor.finish(c, Direction.OUTBOUND)
    try:
        auditor.finish(conns[-1], Direction.OUTBOUND)
    except AuditError as exc:
        assert exc.connection == conns[-1]
        assert exc.direction == Direction.OUTBOUND
        print(f"truncated connection diagnostic OK: {exc}")
    else:
        print("ERROR: expected truncation diagnostic")
        return 1

    ok = True
    for i, c in enumerate(conns[:-1]):
        (rec,) = auditor.records(c)
        want = expected_digest(i)
        checks = [
            (rec.payload_size == SIZE, "payload size"),
            (rec.payload_sha256 == want, "sha256"),
            (rec.status == AuditStatus.ACKED, "acked"),
            (rec.reply_subject == f"$JS.ACK.conn{i}", "reply subject"),
            (rec.stream == "ORDERS", "stream"),
            (rec.sequence == (1000 if i == 0 else 2000 + i), "seq"),
        ]
        for passed, label in checks:
            if not passed:
                print(f"FAIL {c} {label}: {rec}")
                ok = False
    if auditor.records(conns[-1]):
        print("FAIL: truncated connection produced a record")
        ok = False

    delta = peak - baseline
    print(f"idle RSS={baseline} KiB peak RSS={peak} KiB delta={delta} KiB ({delta / 1024:.2f} MiB)")
    print("RESULT:", "PASS" if ok and delta < 20 * 1024 else "FAIL")
    return 0 if ok and delta < 20 * 1024 else 1


if __name__ == "__main__":
    raise SystemExit(main())
