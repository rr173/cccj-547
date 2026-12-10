# Copyright 2026 The NATS Authors
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""
Offline audit of JetStream publishes from captured NATS protocol bytes.

This module is a standalone, send-free entry point: it parses decrypted NATS
wire protocol captures and never opens a connection or sends anything to a
server.  The caller feeds consecutive byte fragments per connection and
direction (outbound client ``PUB``/``HPUB`` traffic and inbound server
traffic).  Fragments of one direction are ordered but may have any size, the
two directions and different connections may be interleaved, and each
direction may be finalized independently once its capture is complete.

For every client publish carrying a reply subject the auditor records the
connection, publish subject, reply subject, payload length and payload
SHA-256 (headers excluded for ``HPUB``).  When a valid JetStream ``PubAck``
arrives on the matching reply subject of the same connection, the stream
name, sequence and duplicate flag are attached to the record; an error
response on that reply subject is recorded as a rejection.  A publish left
without any valid response once the capture is finished stays unconfirmed.

Payloads are streamed through a hasher instead of being buffered, so auditing
multi-megabyte messages only costs a small constant amount of memory per
in-flight frame.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Dict, Hashable, List, Optional

_CRLF = b"\r\n"
# NATS servers cap protocol control lines at 4096 bytes by default.
DEFAULT_CONTROL_LINE_LIMIT = 4096


class Direction(str, Enum):
    """Traffic direction relative to the captured client."""

    OUTBOUND = "outbound"
    INBOUND = "inbound"


class AuditStatus(str, Enum):
    """Lifecycle state of an audited publish."""

    PENDING = "pending"
    ACKED = "acked"
    REJECTED = "rejected"
    UNCONFIRMED = "unconfirmed"


class AuditError(Exception):
    """Raised when a captured direction contains an unparseable frame.

    The connection and direction that carry the bad frame are always
    available so diagnostics can be attributed precisely.
    """

    def __init__(self, message: str, connection: Any = None, direction: Optional[Direction] = None):
        self.connection = connection
        self.direction = direction
        if direction is None:
            where = f"connection {connection!r}"
        else:
            where = f"connection {connection!r} direction {direction.value}"
        super().__init__(f"nats audit error on {where}: {message}")


@dataclass
class PublishRecord:
    """Audit result for a single client publish that carried a reply subject."""

    connection: Any
    subject: str
    reply_subject: str
    payload_size: int
    payload_sha256: str
    status: AuditStatus = AuditStatus.PENDING
    stream: Optional[str] = None
    sequence: Optional[int] = None
    duplicate: Optional[bool] = None
    error_code: Optional[int] = None
    error_description: Optional[str] = None

    @property
    def confirmed(self) -> bool:
        return self.status == AuditStatus.ACKED


@dataclass
class _PendingResponse:
    """A server response seen before (or without) its matching publish."""

    rejected: bool
    stream: Optional[str] = None
    sequence: Optional[int] = None
    duplicate: Optional[bool] = None
    error_code: Optional[int] = None
    error_description: Optional[str] = None


# Parser states.
_LINE = 1
_PAYLOAD = 2


class _DirectionParser:
    """Incremental frame parser for one direction of one connection.

    Payload bytes are handed to sinks as memoryview slices so that large
    payloads are hashed without ever being copied into a contiguous buffer.
    """

    def __init__(
        self,
        auditor: "PublishAuditor",
        connection: Any,
        direction: Direction,
        line_limit: int,
    ):
        self._auditor = auditor
        self._connection = connection
        self._direction = direction
        self._line_limit = line_limit
        self._buf = bytearray()
        self._state = _LINE
        self._finished = False
        # Frame description while consuming a payload.
        self._frame_op: bytes = b""
        self._frame_subject: bytes = b""
        self._frame_reply: bytes = b""
        self._frame_total = 0
        self._frame_hdr = 0
        self._fed = 0
        # Sink streamed payload bytes into: a hasher, a small staging buffer
        # (inbound frames that carry a reply subject), or None (discard).
        self._sink: Optional[Callable[[memoryview], None]] = None
        self._hasher: Optional[hashlib._Hash] = None
        self._hash_skip = 0
        self._staging: Optional[bytearray] = None

    # -- public API -------------------------------------------------------

    def feed(self, data) -> None:
        if self._finished:
            raise AuditError(
                "capture direction already finalized",
                self._connection,
                self._direction,
            )
        if not data:
            return
        self._buf.extend(data)
        self._pump()

    def close(self) -> None:
        if self._finished:
            return
        if self._state == _PAYLOAD:
            raise AuditError(
                f"truncated {self._frame_op.decode()} frame payload: got {self._fed} of "
                f"{self._frame_total} bytes before stream ended",
                self._connection,
                self._direction,
            )
        if self._buf:
            raise AuditError(
                f"stream ended with {len(self._buf)} unterminated byte(s), missing frame ending",
                self._connection,
                self._direction,
            )
        self._finished = True

    @property
    def finished(self) -> bool:
        return self._finished

    # -- internals --------------------------------------------------------

    def _error(self, message: str) -> AuditError:
        return AuditError(message, self._connection, self._direction)

    def _pump(self) -> None:
        buf = self._buf
        while buf:
            if self._state == _LINE:
                crlf = buf.find(_CRLF)
                if crlf < 0:
                    if len(buf) > self._line_limit:
                        raise self._error(
                            f"control line exceeds {self._line_limit} bytes without a frame ending"
                        )
                    # Wait for the rest of the split control line.
                    return
                line = bytes(buf[:crlf])
                del buf[: crlf + 2]
                if line:
                    self._start_frame(line)
                # Empty lines are tolerated keepalive noise.
            else:
                remaining = self._frame_total - self._fed
                if len(buf) < remaining + 2:
                    take = min(len(buf), remaining)
                    if take:
                        self._write_sink(memoryview(buf)[:take])
                        del buf[:take]
                    # Wait for more payload (and possibly the final CRLF).
                    return
                if buf[remaining : remaining + 2] != _CRLF:
                    raise self._error(
                        f"{self._frame_op.decode()} frame is missing its CRLF frame ending"
                    )
                self._write_sink(memoryview(buf)[:remaining])
                del buf[: remaining + 2]
                self._finish_frame()
                self._state = _LINE

    def _write_sink(self, chunk: memoryview) -> None:
        self._fed += len(chunk)
        if self._sink is not None:
            self._sink(chunk)

    def _start_frame(self, line: bytes) -> None:
        parts = line.split()
        if not parts:
            # A CRLF-delimited line of only whitespace is not a valid frame.
            raise self._error("empty control line where an operation was expected")
        op = parts[0]

        if op in (b"PUB", b"HPUB"):
            self._start_pub_frame(op, parts)
        elif op in (b"MSG", b"HMSG"):
            self._start_msg_frame(op, parts)
        # Any other line-oriented op (CONNECT, INFO, SUB, UNSUB, PING, PONG,
        # +OK, -ERR and unrelated noise) carries no payload frame.

    def _require_args(self, op: bytes, parts: List[bytes], counts) -> None:
        if len(parts) not in counts:
            raise self._error(
                f"malformed {op.decode()} control line: {_line_text(parts)}"
            )

    def _start_pub_frame(self, op: bytes, parts: List[bytes]) -> None:
        if op == b"PUB":
            # PUB <subject> [reply] <nbytes>
            self._require_args(op, parts, (3, 4))
            if len(parts) == 3:
                subject, reply, size_tok = parts[1], b"", parts[2]
                hdr_tok: Optional[bytes] = None
            else:
                subject, reply, size_tok = parts[1], parts[2], parts[3]
        else:
            # HPUB <subject> [reply] <hdr_len> <total_len>
            self._require_args(op, parts, (4, 5))
            if len(parts) == 4:
                subject, reply, hdr_tok, size_tok = parts[1], b"", parts[2], parts[3]
            else:
                subject, reply, hdr_tok, size_tok = parts[1], parts[2], parts[3], parts[4]

        total = _parse_size(size_tok, op, self._connection, self._direction)
        hdr = 0
        if op == b"HPUB":
            hdr = _parse_size(hdr_tok, op, self._connection, self._direction)
            if hdr == 0 or hdr > total:
                raise self._error(
                    f"invalid header range: header length {hdr} outside total frame length {total}"
                )

        self._begin_payload_frame(op, reply, total, hdr)
        if reply:
            # Stream the payload through a hasher; it is never buffered.
            # Header bytes (HPUB) must be skipped.
            self._hasher = hashlib.sha256()
            self._hash_skip = hdr
            self._sink = self._hash_update
        # subject is only needed once, at frame completion.
        self._frame_subject = subject

    def _hash_update(self, chunk: memoryview) -> None:
        if self._hash_skip > 0:
            skipped = min(self._hash_skip, len(chunk))
            self._hash_skip -= skipped
            chunk = chunk[skipped:]
        if chunk:
            self._hasher.update(chunk)

    def _start_msg_frame(self, op: bytes, parts: List[bytes]) -> None:
        # The first subject of an inbound MSG is the delivery subject: for
        # JetStream responses that is the publish's reply subject.  The
        # optional reply-to field is only used for re-delivery and ignored
        # when matching acks back to publishes.
        if op == b"MSG":
            # MSG <subject> <sid> [reply-to] <nbytes>
            self._require_args(op, parts, (4, 5))
            delivery_subject = parts[1]
            size_tok = parts[-1]
            hdr_tok = None
        else:
            # HMSG <subject> <sid> [reply-to] <hdr_len> <total_len>
            self._require_args(op, parts, (5, 6))
            delivery_subject = parts[1]
            hdr_tok, size_tok = parts[-2], parts[-1]

        total = _parse_size(size_tok, op, self._connection, self._direction)
        hdr = 0
        if op == b"HMSG":
            hdr = _parse_size(hdr_tok, op, self._connection, self._direction)
            if hdr == 0 or hdr > total:
                raise self._error(
                    f"invalid header range: header length {hdr} outside total frame length {total}"
                )

        self._begin_payload_frame(op, delivery_subject, total, hdr)
        if delivery_subject:
            # Only frames addressed to a tracked reply subject can be
            # JetStream responses; they are small, so staging them costs
            # bounded memory.
            self._staging = bytearray()
            self._sink = self._staging.extend

    def _begin_payload_frame(self, op: bytes, reply: bytes, total: int, hdr: int) -> None:
        self._frame_op = op
        self._frame_subject = b""
        self._frame_reply = reply
        self._frame_total = total
        self._frame_hdr = hdr
        self._fed = 0
        self._sink = None
        self._hasher = None
        self._hash_skip = 0
        self._staging = None
        self._state = _PAYLOAD

    def _finish_frame(self) -> None:
        op = self._frame_op
        reply = self._frame_reply
        total = self._frame_total
        hdr = self._frame_hdr

        if op in (b"PUB", b"HPUB"):
            if reply:
                payload_size = total - hdr
                digest = self._hasher.hexdigest() if self._hasher is not None else ""
                self._auditor._record_publish(
                    self._connection,
                    self._frame_subject,
                    reply,
                    payload_size,
                    digest,
                )
        else:
            data = bytes(self._staging) if self._staging is not None else b""
            self._auditor._record_inbound(self._connection, op, reply, hdr, data)

        self._frame_op = b""
        self._frame_reply = b""
        self._frame_subject = b""
        self._frame_total = 0
        self._frame_hdr = 0
        self._fed = 0
        self._sink = None
        self._hasher = None
        self._hash_skip = 0
        self._staging = None


def _line_text(parts: List[bytes]) -> str:
    try:
        return b" ".join(parts).decode("utf-8", "replace")
    except Exception:
        return repr(parts)


def _parse_size(
    token: Optional[bytes],
    op: bytes,
    connection: Any,
    direction: Direction,
) -> int:
    if token is None or not token.isdigit():
        raise AuditError(
            f"invalid frame length {token!r} in {op.decode()} frame",
            connection,
            direction,
        )
    return int(token)


class PublishAuditor:
    """Offline JetStream publish auditor over captured protocol bytes.

    One instance audits any number of connections concurrently.  The instance
    never performs network I/O; callers feed decrypted captures through
    :meth:`submit` and signal completion of a direction with :meth:`finish`.
    """

    def __init__(self, control_line_limit: int = DEFAULT_CONTROL_LINE_LIMIT):
        self._line_limit = control_line_limit
        self._connections: Dict[Hashable, _ConnectionState] = {}

    # -- capture ingestion -------------------------------------------------

    def submit(self, connection: Hashable, direction: Direction, data) -> None:
        """Feed the next ordered fragment of one direction of one connection.

        ``data`` may be ``bytes``, ``bytearray`` or ``memoryview``.  Fragments
        may be arbitrarily sized and need not align with frame boundaries.
        Raises :class:`AuditError` (attributed with connection and direction)
        on an unparseable frame; the affected connection is then dead while
        every other connection keeps auditing normally.
        """
        state = self._state(connection)
        parser = state.parser(self, direction, self._line_limit)
        try:
            parser.feed(data)
        except AuditError:
            state.dead = True
            raise

    def finish(self, connection: Hashable, direction: Direction) -> None:
        """Signal that no more fragments will arrive for this direction.

        Raises :class:`AuditError` if the direction ends in the middle of a
        frame or with unterminated bytes (truncated capture / missing frame
        ending).
        """
        state = self._state(connection)
        parser = state.parser(self, direction, self._line_limit)
        try:
            parser.close()
        except AuditError:
            state.dead = True
            raise

    def close(self, connection: Hashable) -> None:
        """Finalize both directions of a connection, if they were created."""
        state = self._connections.get(connection)
        if state is None:
            return
        for direction in (Direction.OUTBOUND, Direction.INBOUND):
            parser = state.parsers.get(direction)
            if parser is not None and not parser.finished:
                self.finish(connection, direction)

    # -- results -----------------------------------------------------------

    def records(self, connection: Optional[Hashable] = None) -> List[PublishRecord]:
        """Return audited publish records, oldest first.

        Pending publishes are reported as :attr:`AuditStatus.UNCONFIRMED`
        once the inbound direction has been finalized (no further acks can
        arrive), otherwise as :attr:`AuditStatus.PENDING`.
        """
        if connection is not None:
            states = (
                [self._connections[connection]] if connection in self._connections else []
            )
        else:
            states = list(self._connections.values())

        result: List[PublishRecord] = []
        for state in states:
            inbound_done = state.is_finished(Direction.INBOUND)
            for record in state.records:
                if record.status == AuditStatus.PENDING and inbound_done:
                    record.status = AuditStatus.UNCONFIRMED
                result.append(record)
        return result

    # -- internals ---------------------------------------------------------

    def _state(self, connection: Hashable) -> "_ConnectionState":
        state = self._connections.get(connection)
        if state is None:
            state = _ConnectionState(connection)
            self._connections[connection] = state
        if state.dead:
            raise AuditError(
                "connection is no longer parseable due to an earlier frame error",
                connection,
            )
        return state

    def _record_publish(
        self,
        connection: Hashable,
        subject: bytes,
        reply: bytes,
        payload_size: int,
        payload_sha256: str,
    ) -> None:
        state = self._connections[connection]
        record = PublishRecord(
            connection=connection,
            subject=subject.decode("utf-8", "replace"),
            reply_subject=reply.decode("utf-8", "replace"),
            payload_size=payload_size,
            payload_sha256=payload_sha256,
        )
        state.records.append(record)
        pending = state.pending_responses.pop(reply, None)
        if pending is not None:
            _apply_response(record, pending)

    def _record_inbound(
        self,
        connection: Hashable,
        op: bytes,
        reply: bytes,
        hdr_len: int,
        frame: bytes,
    ) -> None:
        if not reply:
            return
        state = self._connections[connection]
        header = frame[:hdr_len] if hdr_len else b""
        payload = frame[hdr_len:]

        response = _classify_response(op, header, payload)
        if response is None:
            # Unrelated traffic on some other subscription, or something we
            # cannot interpret as a JetStream response: ignore.
            return

        for record in reversed(state.records):
            if (
                record.status == AuditStatus.PENDING
                and record.reply_subject.encode("utf-8") == reply
            ):
                _apply_response(record, response)
                return
        # Response arrived before (or without) the publish; keep it until the
        # matching publish completes.  Reply subjects are unique per
        # connection for audited JetStream publishes.
        state.pending_responses.setdefault(reply, response)


class _ConnectionState:
    def __init__(self, connection: Any):
        self.connection = connection
        self.parsers: Dict[Direction, _DirectionParser] = {}
        self.records: List[PublishRecord] = []
        self.pending_responses: Dict[bytes, _PendingResponse] = {}
        self.dead = False

    def parser(
        self,
        auditor: "PublishAuditor",
        direction: Direction,
        line_limit: int,
    ) -> "_DirectionParser":
        parser = self.parsers.get(direction)
        if parser is None:
            parser = _DirectionParser(auditor, self.connection, direction, line_limit)
            self.parsers[direction] = parser
        return parser

    def is_finished(self, direction: Direction) -> bool:
        parser = self.parsers.get(direction)
        return parser is not None and parser.finished


def _apply_response(record: PublishRecord, response: _PendingResponse) -> None:
    if response.rejected:
        record.status = AuditStatus.REJECTED
        record.error_code = response.error_code
        record.error_description = response.error_description
        return
    record.status = AuditStatus.ACKED
    record.stream = response.stream
    record.sequence = response.sequence
    record.duplicate = response.duplicate


def _header_status(header: bytes) -> Optional[int]:
    """Return the HTTP-ish status code from a NATS header block."""
    first_line = header.split(_CRLF, 1)[0]
    tokens = first_line.split()
    # NATS/1.0 503 No Responders
    if len(tokens) >= 2 and tokens[1].isdigit():
        return int(tokens[1])
    return None


def _classify_response(op: bytes, header: bytes, payload: bytes) -> Optional[_PendingResponse]:
    status = _header_status(header) if op == b"HMSG" else None
    if status is not None and status >= 400:
        reason = header.split(_CRLF, 1)[0].decode("utf-8", "replace")
        return _PendingResponse(rejected=True, error_code=status, error_description=reason)

    try:
        doc = json.loads(payload.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(doc, dict):
        return None

    err = doc.get("error")
    if isinstance(err, dict) and err.get("description") is not None:
        code = err.get("code")
        if not isinstance(code, int):
            code = err.get("err_code")
        if not isinstance(code, int):
            code = None
        return _PendingResponse(
            rejected=True,
            error_code=code,
            error_description=str(err.get("description")),
        )

    stream = doc.get("stream")
    seq = doc.get("seq")
    if isinstance(stream, str) and isinstance(seq, int) and not isinstance(seq, bool):
        return _PendingResponse(
            rejected=False,
            stream=stream,
            sequence=seq,
            duplicate=bool(doc.get("duplicate", False)),
        )
    return None
