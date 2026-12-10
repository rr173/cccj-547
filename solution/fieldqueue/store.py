"""Durable local queue core for the restartable field outgoing queue.

Persistence layout (all under one data directory)::

    <root>/
      queue.meta.json              # schema/identity, atomic write
      locks/queue.lock             # flock: one gateway process per root
      wal/seg-00000001.log         # append-only framed event log (source of truth)
      blobs/<hh>/<sha256>          # content-addressed raw sample bodies
      lists/HL-000001.json          # immutable handover-list snapshots
      tmp/                         # staged writes / crash leftovers

Crash protocol
--------------
* Every acceptance first durably stores its body blob (temp file + fsync +
  atomic rename + directory fsync) and then appends one checksummed ACCEPT
  frame and fsyncs the WAL.  Success is returned to the caller only after both
  are durable.
* A SIGKILL mid-write can leave a partial final frame.  Recovery validates the
  length and CRC of every frame and stops at the first invalid/torn frame; the
  torn tail is truncated.  A half-written record can therefore never become a
  valid acceptance or receipt.
* Already-returned acceptances and already-reported stream sequences are backed
  by fsync'ed frames, so they survive.  An acceptance whose response was lost
  may either be present (whole effect) or absent (whole discard) -- retrying the
  same ``(source, accept_id, body)`` yields the same record when present and a
  fresh one when absent; a different body for an existing key is rejected.
* Reclaim deletes only body blobs whose every referencing record is already
  delivered (the stream holds the authoritative bytes and the SHA-256 is kept
  for verification), removes temp leftovers and checkpoints the WAL into one
  STATE frame per record via temp + fsync + atomic replace, then reopens the
  append fd so no unlinked-but-open file remains.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import shutil
import struct
import threading
import time
import zlib
from typing import Any, Optional

from . import diskutil
from .subjects import key_id

SCHEMA_VERSION = 1
WAL_NAME = "seg-00000001.log"

# Frame: magic(4) + payload length(u32 BE) + type(u8) + payload + crc32(u32 BE)
_MAGIC = b"FQUE"
_HEADER = struct.Struct(">4sIB")
_CRC = struct.Struct(">I")
_HEADER_SIZE = _HEADER.size  # 9
_CRC_SIZE = _CRC.size  # 4
_MAX_PAYLOAD = 4 * 1024 * 1024  # metadata frames are small; absurd lengths => torn

FT_ACCEPT = 1
FT_RECEIPT = 2
FT_STATE = 3


class QueueError(Exception):
    """Base class for queue store errors."""


class QueueLocked(QueueError):
    """Another gateway process already holds the data directory lock."""


class BodyMismatch(QueueError):
    """Same ``(source, accept_id)`` retried with a different body."""

    def __init__(self, source: str, accept_id: str, expected_sha: str, given_sha: str):
        self.source = source
        self.accept_id = accept_id
        self.expected_sha = expected_sha
        self.given_sha = given_sha
        super().__init__(
            f"body mismatch for ({source!r}, {accept_id!r}): "
            f"existing sha256={expected_sha[:12]}..., given sha256={given_sha[:12]}..."
        )


class UnknownAcceptance(QueueError):
    def __init__(self, source: str, accept_id: str):
        self.source = source
        self.accept_id = accept_id
        super().__init__(f"unknown acceptance ({source!r}, {accept_id!r})")


class HandoverListNotFound(QueueError):
    def __init__(self, list_id: str):
        self.list_id = list_id
        super().__init__(f"handover list not found: {list_id}")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _encode_frame(ftype: int, obj: dict[str, Any]) -> bytes:
    payload = json.dumps(
        obj, ensure_ascii=False, separators=(",", ":"), sort_keys=True
    ).encode("utf-8")
    if len(payload) > _MAX_PAYLOAD:
        raise QueueError(f"frame payload too large: {len(payload)}")
    crc = zlib.crc32(payload) & 0xFFFFFFFF
    return _HEADER.pack(_MAGIC, len(payload), ftype) + payload + _CRC.pack(crc)


def read_frames(path: str) -> tuple[list[tuple[int, dict[str, Any]]], int, int]:
    """Parse all valid frames.

    Returns ``(frames, valid_end_offset, file_size)``.  Parsing stops at the
    first torn/corrupt frame; ``valid_end_offset`` is the byte position just
    after the last fully valid frame.
    """
    try:
        with open(path, "rb") as fh:
            data = fh.read()
    except FileNotFoundError:
        return [], 0, 0
    frames: list[tuple[int, dict[str, Any]]] = []
    off = 0
    n = len(data)
    while off < n:
        if n - off < _HEADER_SIZE:
            break  # torn header
        magic, plen, ftype = _HEADER.unpack_from(data, off)
        if magic != _MAGIC or plen > _MAX_PAYLOAD:
            break  # garbage or a torn length prefix
        frame_end = off + _HEADER_SIZE + plen + _CRC_SIZE
        if frame_end > n:
            break  # torn payload / CRC trailer
        payload = data[off + _HEADER_SIZE : off + _HEADER_SIZE + plen]
        (crc_stored,) = _CRC.unpack_from(data, off + _HEADER_SIZE + plen)
        if (zlib.crc32(payload) & 0xFFFFFFFF) != crc_stored:
            break  # corrupted/torn frame
        try:
            obj = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            break
        if not isinstance(obj, dict):
            break
        frames.append((ftype, obj))
        off = frame_end
    return frames, off, n


class QueueStore:
    """Thread-safe durable queue core.  All public methods are safe to call from
    multiple HTTP worker threads; cross-process exclusion uses ``flock``."""

    def __init__(self, root: str | os.PathLike[str]):
        self.root = os.path.abspath(os.fspath(root))
        self.wal_dir = os.path.join(self.root, "wal")
        self.blob_dir = os.path.join(self.root, "blobs")
        self.list_dir = os.path.join(self.root, "lists")
        self.tmp_dir = os.path.join(self.root, "tmp")
        self.lock_dir = os.path.join(self.root, "locks")
        self.wal_path = os.path.join(self.wal_dir, WAL_NAME)
        self.lock_path = os.path.join(self.lock_dir, "queue.lock")
        self.meta_path = os.path.join(self.root, "queue.meta.json")

        for d in (self.root, self.wal_dir, self.blob_dir, self.list_dir,
                  self.tmp_dir, self.lock_dir):
            os.makedirs(d, exist_ok=True)

        self._lock = threading.RLock()
        self._closed = False
        self._wal_fd: Optional[int] = None
        self._lock_fd: Optional[int] = None

        self.records: dict[str, dict[str, Any]] = {}
        self.lists: dict[str, dict[str, Any]] = {}
        self._next_order = 1
        self._list_seq = 0

        self._acquire_process_lock()
        self._write_meta_if_absent()
        self._recover()
        self._cleanup_staging()
        self._open_wal_append()

    # ------------------------------------------------------------------ setup

    def _acquire_process_lock(self) -> None:
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            os.close(fd)
            raise QueueLocked(
                f"queue directory {self.root} is already opened by another gateway"
            ) from exc
        self._lock_fd = fd
        try:
            os.ftruncate(fd, 0)
            os.write(fd, f"pid={os.getpid()}\n".encode("ascii"))
            os.fsync(fd)
        except OSError:
            pass

    def _write_meta_if_absent(self) -> None:
        if os.path.exists(self.meta_path):
            return
        meta = {
            "schema": SCHEMA_VERSION,
            "queue_id": hashlib.sha256(
                f"{self.root}:{time.time_ns()}".encode()
            ).hexdigest()[:16],
            "created_at": time.time(),
        }
        self._atomic_json(self.meta_path, meta, fsync_dir=self.root)

    def _recover(self) -> None:
        frames, valid_end, size = read_frames(self.wal_path)
        if valid_end < size:
            # Truncate the torn tail so appends never follow garbage.
            fd = os.open(self.wal_path, os.O_RDWR)
            try:
                os.ftruncate(fd, valid_end)
                os.fsync(fd)
            finally:
                os.close(fd)
        for ftype, obj in frames:
            if ftype == FT_ACCEPT:
                self._apply_accept(obj)
            elif ftype == FT_RECEIPT:
                self._apply_receipt(obj)
            elif ftype == FT_STATE:
                self._apply_state(obj)
            # unknown frame types are ignored (forward compatibility)
        max_order = 0
        for rec in self.records.values():
            if int(rec.get("order", 0)) > max_order:
                max_order = int(rec["order"])
        self._next_order = max_order + 1

        for name in sorted(os.listdir(self.list_dir)):
            if not name.endswith(".json"):
                continue
            path = os.path.join(self.list_dir, name)
            try:
                with open(path, "rb") as fh:
                    snap = json.loads(fh.read().decode("utf-8"))
                if isinstance(snap, dict) and snap.get("list_id") and isinstance(
                    snap.get("entries"), list
                ):
                    self.lists[snap["list_id"]] = snap
                    try:
                        num = int(str(snap["list_id"]).split("-")[-1])
                        self._list_seq = max(self._list_seq, num)
                    except (ValueError, IndexError):
                        pass
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                # A list file is only published via atomic rename; an unreadable
                # one is ignored rather than blocking recovery.
                continue

    def _cleanup_staging(self) -> None:
        """Remove leftover temp/staging files from a killed process."""
        for d in (self.tmp_dir, self.wal_dir):
            try:
                names = os.listdir(d)
            except OSError:
                continue
            for name in names:
                path = os.path.join(d, name)
                if d == self.tmp_dir:
                    try:
                        if os.path.isfile(path) or os.path.islink(path):
                            os.unlink(path)
                    except FileNotFoundError:
                        pass
                elif name.endswith((".tmp", ".new", ".compact")) or ".tmp" in name:
                    try:
                        os.unlink(path)
                    except FileNotFoundError:
                        pass

    def _open_wal_append(self) -> None:
        self._wal_fd = os.open(
            self.wal_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644
        )

    # ------------------------------------------------------------- frame apply

    @staticmethod
    def _record_from_obj(obj: dict[str, Any]) -> dict[str, Any]:
        return {
            "key": str(obj["key"]),
            "source": str(obj["source"]),
            "aid": str(obj["aid"]),
            "order": int(obj["order"]),
            "sha": str(obj["sha"]),
            "size": int(obj.get("size", 0)),
            "state": str(obj.get("state", "accepted")),
            "seq": obj.get("seq"),
            "accepted_at": float(obj.get("accepted_at", 0.0)),
            "delivered_at": obj.get("delivered_at"),
            "receipt_how": obj.get("receipt_how"),
        }

    def _apply_accept(self, obj: dict[str, Any]) -> None:
        rec = self._record_from_obj(obj)
        rec["state"] = "accepted"
        rec["seq"] = None
        rec["delivered_at"] = None
        rec["receipt_how"] = None
        self.records[rec["key"]] = rec

    def _apply_receipt(self, obj: dict[str, Any]) -> None:
        key = str(obj["key"])
        rec = self.records.get(key)
        if rec is None:
            # Receipt without its accept frame cannot occur in our protocol;
            # keep a minimal record so the sequence is never lost.
            rec = {
                "key": key, "source": "", "aid": "", "order": 0, "sha": "",
                "size": 0, "state": "delivered", "seq": int(obj["seq"]),
                "accepted_at": 0.0,
                "delivered_at": float(obj.get("delivered_at", time.time())),
                "receipt_how": obj.get("how", "receipt"),
            }
            self.records[key] = rec
            return
        rec["state"] = "delivered"
        rec["seq"] = int(obj["seq"])
        rec["delivered_at"] = float(obj.get("delivered_at", time.time()))
        rec["receipt_how"] = str(obj.get("how", "receipt"))

    def _apply_state(self, obj: dict[str, Any]) -> None:
        rec = self._record_from_obj(obj)
        self.records[rec["key"]] = rec

    # ------------------------------------------------------------- low-level IO

    @staticmethod
    def _write_all(fd: int, data: bytes) -> None:
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short write to queue file")
            view = view[written:]

    def _append_frame(self, ftype: int, obj: dict[str, Any]) -> None:
        assert self._wal_fd is not None
        frame = _encode_frame(ftype, obj)
        self._write_all(self._wal_fd, frame)
        os.fsync(self._wal_fd)

    @staticmethod
    def _fsync_dir(path: str) -> None:
        try:
            fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

    def _atomic_write_bytes(self, dest: str, data: bytes, tmp_prefix: str,
                            fsync_dest_dir: bool = True) -> None:
        tmp = os.path.join(self.tmp_dir, f"{tmp_prefix}-{os.getpid()}-{threading.get_ident()}-{time.time_ns()}.tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        try:
            self._write_all(fd, data)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, dest)
        if fsync_dest_dir:
            self._fsync_dir(os.path.dirname(dest))

    def _atomic_json(self, dest: str, obj: dict[str, Any], fsync_dir: Optional[str] = None) -> None:
        data = (json.dumps(obj, ensure_ascii=False, sort_keys=True) + "\n").encode("utf-8")
        self._atomic_write_bytes(dest, data, "json", fsync_dest_dir=False)
        self._fsync_dir(fsync_dir or os.path.dirname(dest))

    def blob_path(self, sha: str) -> str:
        return os.path.join(self.blob_dir, sha[:2], sha)

    def _store_blob(self, sha: str, body: bytes) -> None:
        dest = self.blob_path(sha)
        if os.path.exists(dest):
            return  # content-addressed: same bytes already durable
        shard = os.path.dirname(dest)
        os.makedirs(shard, exist_ok=True)
        tmp = os.path.join(
            self.tmp_dir, f"blob-{sha}-{os.getpid()}-{threading.get_ident()}-{time.time_ns()}.tmp"
        )
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        try:
            self._write_all(fd, body)
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp, dest)
        self._fsync_dir(shard)
        self._fsync_dir(self.blob_dir)

    def read_blob(self, sha: str) -> Optional[bytes]:
        if not sha:
            return None
        path = self.blob_path(sha)
        try:
            with open(path, "rb") as fh:
                return fh.read()
        except FileNotFoundError:
            return None

    # --------------------------------------------------------------- accept

    @staticmethod
    def _validate_identity(source: Any, accept_id: Any) -> tuple[str, str]:
        if not isinstance(source, str) or not isinstance(accept_id, str):
            raise QueueError("source and accept_id must be strings")
        # Reject protocol-breaking control characters on the raw values before
        # stripping (strip() would otherwise hide a trailing newline).
        for name, value in (("source", source), ("accept_id", accept_id)):
            for ch in ("\r", "\n", "\x00"):
                if ch in value:
                    raise QueueError(f"{name} must not contain control characters")
        source = source.strip()
        accept_id = accept_id.strip()
        if not source or not accept_id:
            raise QueueError("source and accept_id must be non-empty")
        if len(source) > 256 or len(accept_id) > 256:
            raise QueueError("source and accept_id must be at most 256 characters")
        return source, accept_id

    def accept(self, source: str, accept_id: str, body: bytes) -> dict[str, Any]:
        """Accept (or idempotently retry) one sample.

        Returns the public record dict plus ``reused``.  A retry with the same
        identity and identical body returns the original record (same local
        order and, once delivered, the same stream sequence).  A retry with a
        different body raises :class:`BodyMismatch` and changes nothing.
        """
        source, accept_id = self._validate_identity(source, accept_id)
        if not isinstance(body, (bytes, bytearray, memoryview)):
            raise QueueError("body must be bytes")
        body = bytes(body)
        body_sha = sha256_bytes(body)
        key = key_id(source, accept_id)

        with self._lock:
            existing = self.records.get(key)
            if existing is not None:
                if existing["sha"] != body_sha:
                    raise BodyMismatch(source, accept_id, existing["sha"], body_sha)
                result = dict(existing)
                result["reused"] = True
                return result

            order = self._next_order
            now = time.time()
            rec = {
                "key": key,
                "source": source,
                "aid": accept_id,
                "order": order,
                "sha": body_sha,
                "size": len(body),
                "state": "accepted",
                "seq": None,
                "accepted_at": now,
                "delivered_at": None,
                "receipt_how": None,
            }

            # 1) Durable body first (content-addressed; idempotent).
            self._store_blob(body_sha, body)
            # 2) Durable acceptance frame; only then is the acceptance
            #    committed and may the caller receive success.
            self._append_frame(FT_ACCEPT, rec)

            self.records[key] = rec
            self._next_order = order + 1
            result = dict(rec)
            result["reused"] = False
            return result

    # --------------------------------------------------------------- queries

    def status(self, source: str, accept_id: str) -> Optional[dict[str, Any]]:
        source, accept_id = self._validate_identity(source, accept_id)
        key = key_id(source, accept_id)
        with self._lock:
            rec = self.records.get(key)
            return dict(rec) if rec else None

    def get_by_key(self, key: str) -> Optional[dict[str, Any]]:
        with self._lock:
            rec = self.records.get(key)
            return dict(rec) if rec else None

    def require_status(self, source: str, accept_id: str) -> dict[str, Any]:
        rec = self.status(source, accept_id)
        if rec is None:
            raise UnknownAcceptance(source, accept_id)
        return rec

    def all_records(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(r) for r in sorted(self.records.values(), key=lambda r: r["order"])]

    def stats(self) -> dict[str, Any]:
        with self._lock:
            total = len(self.records)
            delivered = sum(1 for r in self.records.values() if r["state"] == "delivered")
            return {
                "total": total,
                "accepted": total - delivered,
                "delivered": delivered,
                "pending": total - delivered,
            }

    def due_records(self, limit: int = 64) -> list[dict[str, Any]]:
        """Oldest accepted-but-not-delivered records, in acceptance order."""
        with self._lock:
            out = [
                dict(r)
                for r in sorted(self.records.values(), key=lambda r: r["order"])
                if r["state"] != "delivered"
            ]
            return out[: max(1, limit)]

    def record_receipt(self, key: str, seq: int, how: str = "publish") -> dict[str, Any]:
        """Persist a delivery receipt (stream sequence) before it is reported."""
        with self._lock:
            rec = self.records.get(key)
            if rec is None:
                raise UnknownAcceptance("", key)
            if rec["state"] == "delivered":
                if int(rec["seq"]) == int(seq):
                    return dict(rec)  # idempotent duplicate receipt
                # Conflicting sequence for the same key is impossible under the
                # keyed-subject + reconcile protocol; keep the first durable one.
                return dict(rec)
            now = time.time()
            self._append_frame(
                FT_RECEIPT,
                {"key": key, "seq": int(seq), "delivered_at": now, "how": how},
            )
            rec["state"] = "delivered"
            rec["seq"] = int(seq)
            rec["delivered_at"] = now
            rec["receipt_how"] = how
            return dict(rec)

    # --------------------------------------------------------- handover lists

    def open_handover_list(self, label: Optional[str] = None) -> dict[str, Any]:
        """Create an immutable snapshot of all acceptances visible now."""
        with self._lock:
            self._list_seq += 1
            list_id = f"HL-{self._list_seq:06d}"
            entries = [
                {
                    "order": r["order"],
                    "source": r["source"],
                    "accept_id": r["aid"],
                    "state": r["state"],
                    "stream_seq": r["seq"],
                }
                for r in sorted(self.records.values(), key=lambda r: r["order"])
            ]
            snap = {
                "list_id": list_id,
                "label": label or f"handover-{self._list_seq}",
                "opened_at": time.time(),
                "total": len(entries),
                "entries": entries,
            }
            # Atomic publish of the snapshot; readers never see a partial list.
            dest = os.path.join(self.list_dir, f"{list_id}.json")
            self._atomic_json(dest, snap, fsync_dir=self.list_dir)
            self.lists[list_id] = snap
            return json.loads(json.dumps(snap))  # deep-ish independent copy

    def list_handover_lists(self) -> list[dict[str, Any]]:
        with self._lock:
            return [
                {
                    "list_id": s["list_id"],
                    "label": s.get("label"),
                    "opened_at": s.get("opened_at"),
                    "total": s.get("total", len(s.get("entries", []))),
                }
                for s in sorted(self.lists.values(), key=lambda s: s["list_id"])
            ]

    def read_handover_list(self, list_id: str, offset: int = 0,
                           limit: int = 64) -> dict[str, Any]:
        with self._lock:
            snap = self.lists.get(list_id)
            if snap is None:
                raise HandoverListNotFound(list_id)
            entries = snap["entries"]
            total = len(entries)
            try:
                offset = int(offset)
                limit = int(limit)
            except (TypeError, ValueError):
                raise QueueError("offset and limit must be integers")
            if offset < 0:
                raise QueueError("offset must be non-negative")
            if limit < 0:
                raise QueueError("limit must be non-negative")
            if limit == 0:
                page = []
            else:
                page = entries[offset : offset + limit]
            return {
                "list_id": list_id,
                "label": snap.get("label"),
                "snapshot_at": snap.get("opened_at"),
                "total": total,
                "offset": offset,
                "limit": limit,
                "entries": [dict(e) for e in page],
            }

    # ------------------------------------------------------------- reclaim

    def _referenced_shas(self) -> dict[str, list[dict[str, Any]]]:
        refs: dict[str, list[dict[str, Any]]] = {}
        for rec in self.records.values():
            refs.setdefault(rec["sha"], []).append(rec)
        return refs

    def reclaim(self, dry_run: bool = False) -> dict[str, Any]:
        """Reclaim local space without touching delivery guarantees.

        Removes body blobs that are no longer needed for sending (every record
        referencing the hash is already delivered and its sequence is durable),
        removes orphan blobs and staging temp files, and checkpoints the WAL.
        Handover snapshots and all dedup metadata (key/source/id/hash/seq) are
        retained, so old ids still dedup and report their real sequence.
        """
        with self._lock:
            if self._closed:
                raise QueueError("store is closed")
            before = diskutil.disk_report(self.root, [os.getpid()])
            result: dict[str, Any] = {
                "dry_run": bool(dry_run),
                "disk_before": before,
                "removed_tmp_files": 0,
                "removed_orphan_or_delivered_blobs": 0,
                "freed_allocated_bytes": 0,
                "empty_shards_removed": 0,
                "wal_compacted": False,
            }

            # 1) Staging leftovers (crash residues).  No staged write can be in
            #    progress because accept() holds this same lock.
            for d in (self.tmp_dir, self.wal_dir):
                try:
                    names = os.listdir(d)
                except OSError:
                    continue
                for name in names:
                    path = os.path.join(d, name)
                    if d == self.wal_dir and not name.endswith((".tmp", ".new", ".compact")) and ".tmp" not in name:
                        continue
                    try:
                        st = os.lstat(path)
                    except FileNotFoundError:
                        continue
                    if os.path.isfile(path) or os.path.islink(path):
                        result["removed_tmp_files"] += 1
                        result["freed_allocated_bytes"] += st.st_blocks * diskutil.BLOCK
                        if not dry_run:
                            os.unlink(path)

            # 2) Blob sweep.
            refs = self._referenced_shas()
            if os.path.isdir(self.blob_dir):
                for shard_name in sorted(os.listdir(self.blob_dir)):
                    shard = os.path.join(self.blob_dir, shard_name)
                    if not os.path.isdir(shard):
                        continue
                    for sha in sorted(os.listdir(shard)):
                        path = os.path.join(shard, sha)
                        if not os.path.isfile(path):
                            continue
                        referenced = refs.get(sha)
                        keep = bool(referenced) and any(
                            r["state"] != "delivered" for r in referenced
                        )
                        if keep:
                            continue
                        try:
                            st = os.lstat(path)
                        except FileNotFoundError:
                            continue
                        result["removed_orphan_or_delivered_blobs"] += 1
                        result["freed_allocated_bytes"] += st.st_blocks * diskutil.BLOCK
                        if not dry_run:
                            os.unlink(path)
                    if not dry_run:
                        try:
                            os.rmdir(shard)
                            result["empty_shards_removed"] += 1
                        except OSError:
                            pass
                if not dry_run:
                    self._fsync_dir(self.blob_dir)

            # 3) WAL checkpoint: one STATE frame per record in order.
            if not dry_run:
                self._compact_wal_locked()
                result["wal_compacted"] = True

            after = diskutil.disk_report(self.root, [os.getpid()])
            result["disk_after"] = after
            result["allocated_delta_bytes"] = after["total_allocated_bytes"] - before["total_allocated_bytes"]
            return result

    def _compact_wal_locked(self) -> None:
        records = sorted(self.records.values(), key=lambda r: r["order"])
        tmp_path = os.path.join(self.wal_dir, f"{WAL_NAME}.compact-{time.time_ns()}.tmp")
        fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        try:
            for rec in records:
                self._write_all(fd, _encode_frame(FT_STATE, rec))
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(tmp_path, self.wal_path)
        self._fsync_dir(self.wal_dir)
        # Reopen the append fd: the previous fd referenced the replaced (now
        # unlinked) inode; closing it releases those blocks immediately so the
        # file is never counted as deleted-but-open.
        if self._wal_fd is not None:
            try:
                os.close(self._wal_fd)
            except OSError:
                pass
        self._wal_fd = os.open(
            self.wal_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644
        )

    def disk(self) -> dict[str, Any]:
        return diskutil.disk_report(self.root, [os.getpid()])

    # --------------------------------------------------------------- shutdown

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            if self._wal_fd is not None:
                try:
                    os.fsync(self._wal_fd)
                    os.close(self._wal_fd)
                except OSError:
                    pass
                self._wal_fd = None
            if self._lock_fd is not None:
                try:
                    fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
                    os.close(self._lock_fd)
                except OSError:
                    pass
                self._lock_fd = None

    def __enter__(self) -> "QueueStore":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
