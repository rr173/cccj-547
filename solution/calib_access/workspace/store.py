"""Durable release-workspace store.

Persistence layout (all under one workspace root)::

    workspace.json              immutable group definition + workspace id
    current.json                commit pointer -> versions/vNNNNNNN.json
    versions/v0000000.json      immutable manifests (v0 = initial import)
    blobs/aa/<sha256hex>        content-addressed raw calibration bytes
    sessions/<sid>.json        session credential record + pinned version
    pins/<name>.json           explicit version retention (baseline + user pins)
    locks/store.lock            cross-process exclusion (flock, released on kill)
    tmp/blobs|manifests/        in-flight writes; never referenced by a commit

Commit protocol (the last step is the atomic ``current.json`` rename, so a
process killed at any earlier point leaves the previous current version in
force and only unreferenced partial content on disk):

1. validate expected version (CAS) and the whole batch (scope + duplicates);
2. write every new blob via temp file + fsync + atomic rename into the CAS
   tree (content-addressed, so a blob is never half-visible under its name);
3. write the new immutable manifest via temp + fsync + rename;
4. atomically replace ``current.json`` and fsync the directory = commit point;
5. update the in-memory current manifest and return the new version.

Mutations are serialized by an in-process RLock; the flock additionally keeps
two server processes from opening the same root.  Reads never take the lock:
manifests and blobs are immutable, and GC only unlinks blobs/manifests that no
live version (current, open sessions or pins) references.
"""

from __future__ import annotations

import fcntl
import hashlib
import hmac
import json
import logging
import os
import secrets
import shutil
import tempfile
import threading
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

from .diskutil import disk_report
from .errors import (
    DuplicateProbeError,
    InvalidRequestError,
    OutOfGroupError,
    SessionAuthError,
    SessionClosedError,
    StaleVersionError,
    VersionNotFoundError,
    WorkspaceBusyError,
    WorkspaceCorruptError,
    WorkspaceExistsError,
    WorkspaceNotFoundError,
)
from .model import (
    FORMAT_WORKSPACE,
    OP_PUT,
    Change,
    Manifest,
    PinRecord,
    SessionRecord,
    WorkspaceSpec,
    now_iso,
    validate_name,
    PIN_NAME_RE,
)
from .sources import Source, build_source

logger = logging.getLogger(__name__)

VERSION_FMT = "v{version:07d}.json"


def fsync_dir(path: str | os.PathLike[str]) -> None:
    """fsync a directory so renames/unlinks inside it are durable."""
    try:
        fd = os.open(os.fspath(path), os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def atomic_write_json(path: Path, obj: Any) -> None:
    """Write JSON to ``path`` durably via a temp file and atomic replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(obj, fh, ensure_ascii=False, indent=2, sort_keys=False)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
        fsync_dir(path.parent)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def read_json(path: Path) -> Any:
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)


def version_filename(version: int) -> str:
    return VERSION_FMT.format(version=version)


def version_from_filename(name: str) -> Optional[int]:
    if not (name.startswith("v") and name.endswith(".json")):
        return None
    body = name[1:-5]
    if not body.isdigit():
        return None
    return int(body)


@dataclass
class PublishResult:
    workspace_id: str
    version: int
    expected_version: int
    batch_id: str
    applied: list[str]

    def to_dict(self) -> dict[str, Any]:
        return {
            "workspace_id": self.workspace_id,
            "version": self.version,
            "expected_version": self.expected_version,
            "batch_id": self.batch_id,
            "applied": self.applied,
            "change_count": len(self.applied),
        }


@dataclass
class SessionCredential:
    credential: str
    session_id: str
    version: int
    record: SessionRecord

    def to_dict(self) -> dict[str, Any]:
        return {
            "workspace_id": None,  # filled by the API layer
            "session_id": self.session_id,
            "credential": self.credential,
            "version": self.version,
            "label": self.record.label,
            "created_at": self.record.created_at,
        }


@dataclass
class ReadResult:
    coord_id: str
    version: int
    present: bool
    value: Optional[bytes] = None
    blob_sha256: Optional[str] = None

    def to_json_item(self) -> dict[str, Any]:
        import base64

        return {
            "coord_id": self.coord_id,
            "version": self.version,
            "present": self.present,
            "value_b64": base64.b64encode(self.value).decode("ascii") if self.value is not None else None,
            "blob_sha256": self.blob_sha256,
        }


class WorkspaceStore:
    """A single release workspace rooted at one directory."""

    def __init__(self, root: str | os.PathLike[str]):
        self.root = Path(root)
        self._lock = threading.RLock()
        self._flock_fd: Optional[int] = None
        self.spec: Optional[WorkspaceSpec] = None
        self._current: Optional[Manifest] = None
        self._source_desc: dict[str, Any] = {"type": "unknown"}

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------
    @property
    def workspace_id(self) -> str:
        assert self.spec is not None
        return self.spec.workspace_id

    @property
    def current_version(self) -> int:
        assert self._current is not None
        return self._current.version

    def _dirs(self) -> dict[str, Path]:
        return {
            "blobs": self.root / "blobs",
            "versions": self.root / "versions",
            "sessions": self.root / "sessions",
            "pins": self.root / "pins",
            "locks": self.root / "locks",
            "tmp": self.root / "tmp",
            "tmp_blobs": self.root / "tmp" / "blobs",
            "tmp_manifests": self.root / "tmp" / "manifests",
        }

    def _acquire_flock(self) -> None:
        d = self._dirs()["locks"]
        d.mkdir(parents=True, exist_ok=True)
        fd = os.open(d / "store.lock", os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            raise WorkspaceBusyError(
                f"workspace {self.root} is already open by another process"
            ) from None
        self._flock_fd = fd

    def close(self) -> None:
        if self._flock_fd is not None:
            try:
                fcntl.flock(self._flock_fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(self._flock_fd)
            except OSError:
                pass
            self._flock_fd = None

    @classmethod
    def create(
        cls,
        root: str | os.PathLike[str],
        *,
        name: str,
        members: list,
        source: Optional[Source] = None,
        workspace_id: Optional[str] = None,
        source_desc: Optional[dict[str, Any]] = None,
    ) -> "WorkspaceStore":
        root = Path(root)
        if root.exists() and any(root.iterdir()):
            raise WorkspaceExistsError(f"workspace root {root} already exists and is not empty")
        root.mkdir(parents=True, exist_ok=True)
        store = cls(root)
        for path in store._dirs().values():
            if path.name in ("blobs", "versions", "sessions", "pins", "locks", "tmp"):
                path.mkdir(parents=True, exist_ok=True)
            else:
                path.mkdir(parents=True, exist_ok=True)
        store._acquire_flock()

        wid = workspace_id or f"ws-{secrets.token_hex(6)}"
        spec = WorkspaceSpec(
            workspace_id=wid,
            name=name or wid,
            members=list(members),
            created_at=now_iso(),
        )
        atomic_write_json(root / "workspace.json", spec.to_dict())
        store.spec = spec
        store._source_desc = source_desc or (source.describe() if source is not None else {"type": "none"})

        # Import the initial snapshot.  The caller guarantees no concurrent
        # writes to the source coordinates during this window.
        entries: dict[str, Optional[dict[str, str]]] = {}
        imported = 0
        for coord in spec.members:
            data = source.read(coord) if source is not None else None
            if data is None:
                entries[coord.id] = None
                continue
            digest = store.store_blob(data)
            entries[coord.id] = {"blob": digest}
            imported += 1

        initial = Manifest(
            version=0,
            parent=None,
            created_at=now_iso(),
            batch_id=f"init-{uuid.uuid4().hex}",
            entries=entries,
        )
        store._write_manifest(initial)
        store._write_current_pointer(initial)
        # The founding version is the retained baseline of the workspace.
        store._write_pin(PinRecord(name="baseline", version=0, created_at=now_iso(),
                                   reason="initial version retained as the workspace baseline"))
        store._current = initial
        logger.info("workspace %s created at %s with %d members (%d imported values)",
                    wid, root, len(spec.members), imported)
        return store

    @classmethod
    def open(cls, root: str | os.PathLike[str]) -> "WorkspaceStore":
        root = Path(root)
        if not (root / "workspace.json").is_file():
            raise WorkspaceNotFoundError(f"no workspace at {root}")
        store = cls(root)
        store._acquire_flock()
        raw_spec = read_json(root / "workspace.json")
        store.spec = WorkspaceSpec.from_dict(raw_spec)
        store._recover_after_crash()
        pointer = read_json(root / "current.json")
        version = int(pointer["version"])
        store._current = store._read_manifest(version)
        logger.info("workspace %s opened at %s (current version %d)",
                    store.workspace_id, root, version)
        return store

    # ------------------------------------------------------------------
    # crash recovery
    # ------------------------------------------------------------------
    def _recover_after_crash(self) -> None:
        """Remove only provably partial in-flight content.

        Temp files are never referenced by a committed manifest.  A manifest
        for a batch whose ``current.json`` swap never happened is left in
        place (it is complete, immutable content) and is reclaimed by GC;
        the atomic current pointer is the sole commit marker.
        """
        tmp = self.root / "tmp"
        if tmp.exists():
            for child in list(tmp.iterdir()):
                try:
                    if child.is_dir() and not child.is_symlink():
                        shutil.rmtree(child, ignore_errors=True)
                    else:
                        child.unlink()
                except OSError as exc:
                    logger.warning("recovery could not remove temp %s: %s", child, exc)
            fsync_dir(tmp)
        if not (self.root / "current.json").is_file():
            raise WorkspaceCorruptError("current.json pointer is missing")

    # ------------------------------------------------------------------
    # low-level persistence
    # ------------------------------------------------------------------
    def store_blob(self, data: bytes, digest: Optional[str] = None) -> str:
        """Durably store raw bytes content-addressed by sha256; return digest."""
        actual = hashlib.sha256(data).hexdigest()
        if digest is not None and digest != actual:
            raise WorkspaceCorruptError("blob digest mismatch before write")
        shard = self.root / "blobs" / actual[:2]
        final = shard / actual
        if final.is_file():
            return actual
        shard.mkdir(parents=True, exist_ok=True)
        tmp_dir = self.root / "tmp" / "blobs"
        tmp_dir.mkdir(parents=True, exist_ok=True)
        tmp_path = tmp_dir / f"{uuid.uuid4().hex}.tmp"
        fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, final)
            fsync_dir(shard)
        except BaseException:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise
        return actual

    def read_blob(self, digest: str, *, verify: bool = True) -> bytes:
        if not isinstance(digest, str) or len(digest) != 64:
            raise WorkspaceCorruptError(f"bad blob reference {digest!r}")
        path = self.root / "blobs" / digest[:2] / digest
        try:
            data = path.read_bytes()
        except FileNotFoundError as exc:
            raise WorkspaceCorruptError(f"blob {digest} is missing") from exc
        if verify and hashlib.sha256(data).hexdigest() != digest:
            raise WorkspaceCorruptError(f"blob {digest} failed content verification")
        return data

    def _manifest_path(self, version: int) -> Path:
        return self.root / "versions" / version_filename(version)

    def _write_manifest(self, manifest: Manifest) -> Path:
        path = self._manifest_path(manifest.version)
        atomic_write_json(path, manifest.to_dict())
        return path

    def _read_manifest(self, version: int) -> Manifest:
        path = self._manifest_path(version)
        if not path.is_file():
            raise VersionNotFoundError(version)
        return Manifest.from_dict(read_json(path))

    def _write_current_pointer(self, manifest: Manifest) -> None:
        pointer = {
            "format": "calib-workspace-current/1",
            "workspace_id": self.workspace_id if self.spec is not None else None,
            "version": manifest.version,
            "manifest": f"versions/{version_filename(manifest.version)}",
            "batch_id": manifest.batch_id,
            "committed_at": manifest.created_at,
        }
        atomic_write_json(self.root / "current.json", pointer)

    def _write_pin(self, pin: PinRecord) -> None:
        validate_name(pin.name, "pin name", PIN_NAME_RE)
        atomic_write_json(self.root / "pins" / f"{pin.name}.json", pin.to_dict())

    def _read_pin_files(self) -> list[PinRecord]:
        out: list[PinRecord] = []
        d = self.root / "pins"
        if not d.is_dir():
            return out
        for path in sorted(d.glob("*.json")):
            try:
                out.append(PinRecord.from_dict(read_json(path)))
            except (OSError, ValueError, KeyError) as exc:
                logger.warning("ignoring unreadable pin %s: %s", path, exc)
        return out

    def _read_session_files(self) -> list[SessionRecord]:
        out: list[SessionRecord] = []
        d = self.root / "sessions"
        if not d.is_dir():
            return out
        for path in sorted(d.glob("*.json")):
            try:
                out.append(SessionRecord.from_dict(read_json(path)))
            except (OSError, ValueError, KeyError) as exc:
                logger.warning("ignoring unreadable session %s: %s", path, exc)
        return out

    # ------------------------------------------------------------------
    # publishing (optimistic concurrency / CAS)
    # ------------------------------------------------------------------
    def publish(self, expected_version: int, changes: list[Change],
                 *, batch_id: Optional[str] = None) -> PublishResult:
        with self._lock:
            current = self._current
            assert current is not None and self.spec is not None
            if isinstance(expected_version, bool) or not isinstance(expected_version, int):
                raise InvalidRequestError("expected_version must be an integer")
            if expected_version != current.version:
                raise StaleVersionError(expected_version, current.version)
            if not isinstance(changes, list) or len(changes) > 10_000:
                raise InvalidRequestError("changes must be a list of at most 10000 entries")

            member_ids = self.spec.member_ids
            seen: set[str] = set()
            prepared: list[tuple[str, str, Optional[bytes], Optional[str]]] = []
            for change in changes:
                cid = change.coord_id
                if cid in seen:
                    raise DuplicateProbeError(cid)
                seen.add(cid)
                if cid not in member_ids:
                    raise OutOfGroupError(cid)
                if change.op == OP_PUT:
                    assert change.value is not None
                    digest = hashlib.sha256(change.value).hexdigest()
                    prepared.append((cid, OP_PUT, change.value, digest))
                else:
                    prepared.append((cid, "delete", None, None))

            # Persist all new content before touching any manifest.
            for _cid, op, data, digest in prepared:
                if op == OP_PUT and data is not None and digest is not None:
                    self.store_blob(data, digest)

            new_version = current.version + 1
            entries = dict(current.entries)
            applied: list[str] = []
            for cid, op, _data, digest in prepared:
                if op == OP_PUT:
                    entries[cid] = {"blob": digest}  # type: ignore[arg-type]
                else:
                    entries[cid] = None
                applied.append(cid)

            manifest = Manifest(
                version=new_version,
                parent=current.version,
                created_at=now_iso(),
                batch_id=batch_id or f"batch-{uuid.uuid4().hex}",
                entries=entries,
            )
            # Commit sequence: manifest first, current pointer last (atomic).
            self._write_manifest(manifest)
            self._write_current_pointer(manifest)
            self._current = manifest
            logger.info("workspace %s published version %d (%d changes)",
                        self.workspace_id, new_version, len(applied))
            return PublishResult(
                workspace_id=self.workspace_id,
                version=new_version,
                expected_version=expected_version,
                batch_id=manifest.batch_id,
                applied=applied,
            )

    def current_manifest(self) -> Manifest:
        assert self._current is not None
        return self._current

    # ------------------------------------------------------------------
    # verification sessions
    # ------------------------------------------------------------------
    def open_session(self, label: Optional[str] = None) -> SessionCredential:
        with self._lock:
            version = self.current_version
            sid = f"sess-{secrets.token_hex(8)}"
            token = secrets.token_urlsafe(24)
            record = SessionRecord(
                session_id=sid,
                token_sha256=hashlib.sha256(token.encode("ascii")).hexdigest(),
                version=version,
                created_at=now_iso(),
                label=label if isinstance(label, str) and len(label) <= 200 else None,
                closed=False,
            )
            atomic_write_json(self.root / "sessions" / f"{sid}.json", record.to_dict())
            credential = f"{sid}.{token}"
            logger.info("session %s opened on workspace %s at version %d", sid, self.workspace_id, version)
            return SessionCredential(credential=credential, session_id=sid, version=version, record=record)

    @staticmethod
    def _parse_credential(credential: str) -> tuple[str, str]:
        if not isinstance(credential, str) or "." not in credential:
            raise SessionAuthError("malformed session credential")
        sid, token = credential.split(".", 1)
        if not sid or not token:
            raise SessionAuthError("malformed session credential")
        return sid, token

    def _authenticate(self, credential: str, *, allow_closed: bool = False) -> SessionRecord:
        sid, token = self._parse_credential(credential)
        path = self.root / "sessions" / f"{sid}.json"
        if not path.is_file():
            raise SessionAuthError("unknown session credential")
        try:
            record = SessionRecord.from_dict(read_json(path))
        except (OSError, ValueError, KeyError) as exc:
            raise SessionAuthError("session record unreadable") from exc
        expected_hash = hashlib.sha256(token.encode("ascii")).hexdigest()
        if not hmac.compare_digest(record.token_sha256, expected_hash):
            raise SessionAuthError("session credential does not match")
        if record.closed and not allow_closed:
            raise SessionClosedError(record.session_id, record.closed_at)
        return record

    def close_session(self, credential: str) -> SessionRecord:
        """End a session.  Idempotent; the old credential then reads fail."""
        with self._lock:
            sid, token = self._parse_credential(credential)
            path = self.root / "sessions" / f"{sid}.json"
            if not path.is_file():
                raise SessionAuthError("unknown session credential")
            record = SessionRecord.from_dict(read_json(path))
            expected_hash = hashlib.sha256(token.encode("ascii")).hexdigest()
            if not hmac.compare_digest(record.token_sha256, expected_hash):
                raise SessionAuthError("session credential does not match")
            if not record.closed:
                record.closed = True
                record.closed_at = now_iso()
                atomic_write_json(path, record.to_dict())
                logger.info("session %s closed on workspace %s", sid, self.workspace_id)
            return record

    def list_sessions(self) -> list[SessionRecord]:
        return self._read_session_files()

    # ------------------------------------------------------------------
    # reads (version-pinned)
    # ------------------------------------------------------------------
    def _check_member(self, coord) -> None:
        assert self.spec is not None
        if coord.id not in self.spec.member_ids:
            raise OutOfGroupError(coord.id)

    def read_session_probe(self, credential: str, coord) -> ReadResult:
        # Take the store lock for the whole materialization so GC (which holds
        # the same lock while unlinking) cannot remove a blob/manifest that an
        # in-flight read is still using.  Reads are small local file reads;
        # HTTP threads keep serving concurrently.
        with self._lock:
            record = self._authenticate(credential)
            self._check_member(coord)
            manifest = self._read_manifest(record.version)
            return self._materialize(manifest, coord.id, record.version)

    def read_session_many(self, credential: str, coords: list) -> list[ReadResult]:
        with self._lock:
            record = self._authenticate(credential)
            for coord in coords:
                self._check_member(coord)
            manifest = self._read_manifest(record.version)
            return [self._materialize(manifest, c.id, record.version) for c in coords]

    def read_version_probe(self, version: int, coord) -> ReadResult:
        """Management/audit read of any retained version (no session needed)."""
        with self._lock:
            self._check_member(coord)
            manifest = self._read_manifest(version)
            return self._materialize(manifest, coord.id, version)

    def read_current_probe(self, coord) -> ReadResult:
        with self._lock:
            self._check_member(coord)
            assert self._current is not None
            return self._materialize(self._current, coord.id, self._current.version)

    def _materialize(self, manifest: Manifest, coord_id: str, version: int) -> ReadResult:
        ref = manifest.entries.get(coord_id)
        if ref is None:
            return ReadResult(coord_id=coord_id, version=version, present=False)
        digest = ref["blob"]
        data = self.read_blob(digest)
        return ReadResult(coord_id=coord_id, version=version, present=True, value=data, blob_sha256=digest)

    # ------------------------------------------------------------------
    # pins
    # ------------------------------------------------------------------
    def add_pin(self, version: int, name: str, reason: Optional[str] = None) -> PinRecord:
        with self._lock:
            if isinstance(version, bool) or not isinstance(version, int):
                raise InvalidRequestError("version must be an integer")
            self._read_manifest(version)  # must exist
            pin = PinRecord(name=name, version=version, created_at=now_iso(), reason=reason)
            self._write_pin(pin)
            return pin

    def list_pins(self) -> list[PinRecord]:
        return self._read_pin_files()

    def remove_pin(self, name: str) -> bool:
        validate_name(name, "pin name", PIN_NAME_RE)
        path = self.root / "pins" / f"{name}.json"
        if not path.is_file():
            return False
        path.unlink()
        fsync_dir(path.parent)
        return True

    # ------------------------------------------------------------------
    # garbage collection / reclamation
    # ------------------------------------------------------------------
    def live_versions(self) -> set[int]:
        live = {self.current_version}
        for rec in self._read_session_files():
            if not rec.closed:
                live.add(rec.version)
        for pin in self._read_pin_files():
            live.add(pin.version)
        return live

    def list_versions(self) -> list[dict[str, Any]]:
        """All manifest versions still on disk, annotated with liveness."""
        live = self.live_versions()
        out: list[dict[str, Any]] = []
        versions_dir = self.root / "versions"
        if versions_dir.is_dir():
            for path in sorted(versions_dir.glob("v*.json")):
                version = version_from_filename(path.name)
                if version is None:
                    continue
                try:
                    manifest = Manifest.from_dict(read_json(path))
                    out.append({
                        "version": version,
                        "manifest": f"versions/{path.name}",
                        "parent": manifest.parent,
                        "batch_id": manifest.batch_id,
                        "created_at": manifest.created_at,
                        "live": version in live,
                    })
                except (OSError, ValueError, KeyError):
                    out.append({"version": version, "manifest": f"versions/{path.name}", "live": False,
                                "error": "unreadable"})
        return out

    def gc(self, *, dry_run: bool = False, include_temp: bool = True) -> dict[str, Any]:
        with self._lock:
            before = disk_report(self.root, [os.getpid()])
            live = self.live_versions()

            # Load every live manifest so we know which blobs are still needed.
            live_manifests: dict[int, Manifest] = {}
            for version in sorted(live):
                live_manifests[version] = self._read_manifest(version)

            reclaimed_versions: list[int] = []
            versions_dir = self.root / "versions"
            if versions_dir.is_dir():
                for path in sorted(versions_dir.glob("v*.json")):
                    version = version_from_filename(path.name)
                    if version is None or version in live:
                        continue
                    if not dry_run:
                        path.unlink()
                    reclaimed_versions.append(version)
                fsync_dir(versions_dir)

            live_digests: set[str] = set()
            for manifest in live_manifests.values():
                for ref in manifest.entries.values():
                    if ref is not None:
                        live_digests.add(ref["blob"])

            removed_blobs: list[str] = []
            freed_bytes = 0
            blobs_dir = self.root / "blobs"
            if blobs_dir.is_dir():
                for path in sorted(blobs_dir.rglob("*")):
                    if not path.is_file():
                        continue
                    digest = path.name
                    if digest in live_digests:
                        continue
                    try:
                        blocks = path.stat().st_blocks
                    except OSError:
                        blocks = 0
                    freed_bytes += blocks * 512
                    if not dry_run:
                        path.unlink()
                    removed_blobs.append(digest)
                # Remove now-empty shard directories.
                for shard in sorted((p for p in blobs_dir.iterdir() if p.is_dir()), reverse=True):
                    try:
                        if not any(shard.iterdir()):
                            shard.rmdir()
                    except OSError:
                        pass
                fsync_dir(blobs_dir)

            removed_temp = 0
            if include_temp and (self.root / "tmp").is_dir():
                for child in list((self.root / "tmp").rglob("*")):
                    if child.is_file() or child.is_symlink():
                        try:
                            removed_temp += 1 if not dry_run else 0
                            if not dry_run:
                                child.unlink()
                        except OSError:
                            pass
                if not dry_run:
                    for d in sorted((self.root / "tmp").rglob("*"), reverse=True):
                        try:
                            if d.is_dir():
                                d.rmdir()
                        except OSError:
                            pass
                    fsync_dir(self.root / "tmp")

            after = disk_report(self.root, [os.getpid()])
            return {
                "workspace_id": self.workspace_id,
                "dry_run": dry_run,
                "live_versions": sorted(live),
                "reclaimed_versions": sorted(reclaimed_versions),
                "reclaimed_version_count": len(reclaimed_versions),
                "removed_blob_count": len(removed_blobs),
                "removed_blob_digests": removed_blobs,
                "freed_allocated_bytes": freed_bytes,
                "removed_temp_files": removed_temp,
                "disk_before": before,
                "disk_after": after,
            }

    def status(self) -> dict[str, Any]:
        sessions = self._read_session_files()
        pins = self._read_pin_files()
        return {
            "workspace_id": self.workspace_id,
            "name": self.spec.name if self.spec else None,
            "created_at": self.spec.created_at if self.spec else None,
            "members": [c.to_dict() for c in self.spec.members] if self.spec else [],
            "member_count": len(self.spec.members) if self.spec else 0,
            "source": self._source_desc,
            "current_version": self.current_version,
            "current_manifest": f"versions/{version_filename(self.current_version)}",
            "pins": [p.to_dict() for p in sorted(pins, key=lambda p: p.name)],
            "sessions": {
                "open": sum(1 for s in sessions if not s.closed),
                "closed": sum(1 for s in sessions if s.closed),
                "items": [s.public_view() for s in sorted(sessions, key=lambda s: s.created_at)],
            },
            "disk": disk_report(self.root, [os.getpid()]),
        }
