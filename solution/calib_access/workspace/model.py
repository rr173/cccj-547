"""Domain model and on-disk JSON formats for release workspaces.

A workspace fixes a *group* of probe coordinates ``(site, bucket, key)``.
Every published version is an immutable manifest mapping each group member
to either a content-addressed blob reference (``{"blob": "<sha256hex>"}``)
or ``None`` (absent: never imported with a value or deleted by a batch).

Version numbering is zero-based: the initial import is version ``0`` and each
successfully committed batch advances the current version by exactly one.
After the 32nd batch the current version is therefore ``32``; after 1024
batches it is ``1024``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

from .errors import InvalidBatchError, InvalidGroupError, InvalidRequestError

FORMAT_WORKSPACE = "calib-workspace/1"
FORMAT_MANIFEST = "calib-workspace-manifest/1"
FORMAT_SESSION = "calib-workspace-session/1"
FORMAT_PIN = "calib-workspace-pin/1"

OP_PUT = "put"
OP_DELETE = "delete"
VALID_OPS = (OP_PUT, OP_DELETE)

# Site/bucket names follow the access layer's routing config rules.
NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
# Probe keys are slightly wider (the historical API allows dots/equals), but
# never path separators or whitespace so coordinate ids stay unambiguous.
KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_=.-]{0,127}$")
PIN_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")

MAX_MEMBERS = 10_000
MAX_CHANGES = 10_000
MAX_VALUE_BYTES = 256 * 1024 * 1024


def now_iso() -> str:
    """UTC timestamp with millisecond precision and a trailing Z."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{datetime.now(timezone.utc).microsecond // 1000:03d}Z"


def validate_name(value: Any, what: str, pattern: re.Pattern[str] = NAME_RE) -> str:
    if not isinstance(value, str) or not pattern.match(value):
        raise InvalidGroupError(f"invalid {what}: {value!r}")
    return value


@dataclass(frozen=True)
class Coord:
    """One calibrated probe location: a station site, a bucket and a key."""

    site: str
    bucket: str
    key: str

    def __post_init__(self) -> None:
        validate_name(self.site, "site name")
        validate_name(self.bucket, "bucket name")
        if not isinstance(self.key, str) or not KEY_RE.match(self.key):
            raise InvalidGroupError(f"invalid probe key: {self.key!r}")

    @property
    def id(self) -> str:
        return f"{self.site}/{self.bucket}/{self.key}"

    def to_dict(self) -> dict[str, str]:
        return {"site": self.site, "bucket": self.bucket, "key": self.key}

    @classmethod
    def from_dict(cls, raw: Any) -> "Coord":
        if not isinstance(raw, dict):
            raise InvalidRequestError("probe coordinate must be an object with site/bucket/key")
        try:
            return cls(site=raw["site"], bucket=raw["bucket"], key=raw["key"])
        except KeyError as exc:
            raise InvalidRequestError(f"coordinate missing field {exc.args[0]!r}") from None

    def filesystem_encoding(self) -> str:
        """Percent-encoding that is safe for the directory source layout."""
        from urllib.parse import quote

        return quote(self.key, safe="")


@dataclass(frozen=True)
class Change:
    """One batch mutation: put raw bytes or delete the coordinate."""

    coord: Coord
    op: str
    value: Optional[bytes] = None

    def __post_init__(self) -> None:
        if self.op not in VALID_OPS:
            raise InvalidBatchError(f"unknown op {self.op!r}; expected 'put' or 'delete'")
        if self.op == OP_PUT:
            if self.value is None or not isinstance(self.value, (bytes, bytearray)):
                raise InvalidBatchError("a put change requires raw bytes")
            if len(self.value) > MAX_VALUE_BYTES:
                raise InvalidBatchError(f"value exceeds {MAX_VALUE_BYTES} bytes")
        elif self.value is not None:
            raise InvalidBatchError("a delete change must not carry a value")

    @property
    def coord_id(self) -> str:
        return self.coord.id


def decode_value(raw: Any) -> bytes:
    """Decode a base64 value supplied by JSON clients (accepts a few aliases)."""
    import base64
    import binascii

    if isinstance(raw, (bytes, bytearray)):
        return bytes(raw)
    if not isinstance(raw, str):
        raise InvalidBatchError("put value must be a base64 string")
    try:
        return base64.b64decode(raw, validate=True)
    except (binascii.Error, ValueError):
        # Be lenient about unpadded / url-safe variants from hand-written clients.
        try:
            padded = raw + "=" * (-len(raw) % 4)
            return base64.urlsafe_b64decode(padded.encode("ascii"))
        except Exception as exc:  # noqa: BLE001
            raise InvalidBatchError("put value is not valid base64") from exc


def change_from_dict(raw: Any) -> Change:
    if not isinstance(raw, dict):
        raise InvalidBatchError("each change must be an object")
    coord_raw = raw.get("coord")
    if coord_raw is None:
        coord_raw = {k: raw.get(k) for k in ("site", "bucket", "key")}
    coord = Coord.from_dict(coord_raw)
    op = raw.get("op")
    if op is None:
        # Convenience: a change carrying value_* defaults to put.
        op = OP_PUT if any(k in raw for k in ("value_b64", "value_base64", "value")) else OP_DELETE
    if op not in VALID_OPS:
        raise InvalidBatchError(f"unknown op {op!r}")
    value: Optional[bytes] = None
    if op == OP_PUT:
        encoded = raw.get("value_b64", raw.get("value_base64", raw.get("value")))
        if encoded is None:
            raise InvalidBatchError(f"put change for {coord.id} requires value_b64")
        value = decode_value(encoded)
    return Change(coord=coord, op=op, value=value)


@dataclass
class Manifest:
    """Immutable snapshot of the whole group at one version."""

    version: int
    entries: dict[str, Optional[dict[str, str]]]
    created_at: str
    batch_id: str
    parent: Optional[int] = None
    fmt: str = FORMAT_MANIFEST

    def to_dict(self) -> dict[str, Any]:
        return {
            "format": self.fmt,
            "version": self.version,
            "parent": self.parent,
            "created_at": self.created_at,
            "batch_id": self.batch_id,
            "entries": self.entries,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "Manifest":
        try:
            version = int(raw["version"])
            entries = raw["entries"]
            if not isinstance(entries, dict):
                raise ValueError("entries must be an object")
            for cid, ref in entries.items():
                if ref is not None and (not isinstance(ref, dict) or not isinstance(ref.get("blob"), str)):
                    raise ValueError(f"bad entry reference for {cid}")
            return cls(
                version=version,
                entries=entries,
                created_at=str(raw.get("created_at", "")),
                batch_id=str(raw.get("batch_id", "")),
                parent=raw.get("parent"),
                fmt=str(raw.get("format", FORMAT_MANIFEST)),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise InvalidRequestError(f"malformed manifest: {exc}") from None


@dataclass
class WorkspaceSpec:
    workspace_id: str
    name: str
    members: list[Coord]
    created_at: str
    fmt: str = FORMAT_WORKSPACE

    @property
    def member_ids(self) -> set[str]:
        return {c.id for c in self.members}

    def to_dict(self) -> dict[str, Any]:
        return {
            "format": self.fmt,
            "id": self.workspace_id,
            "name": self.name,
            "created_at": self.created_at,
            "members": [c.to_dict() for c in self.members],
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "WorkspaceSpec":
        if not isinstance(raw, dict):
            raise InvalidRequestError("workspace.json must be a JSON object")
        members_raw = raw.get("members")
        if not isinstance(members_raw, list) or not members_raw:
            raise InvalidGroupError("workspace group must contain at least one probe coordinate")
        members = [Coord.from_dict(m) for m in members_raw]
        ids = [c.id for c in members]
        if len(set(ids)) != len(ids):
            raise InvalidGroupError("duplicate coordinates in workspace group")
        if len(members) > MAX_MEMBERS:
            raise InvalidGroupError(f"group exceeds {MAX_MEMBERS} members")
        wid = raw.get("id")
        if not isinstance(wid, str) or not re.match(r"^[A-Za-z0-9_.-]{1,96}$", wid):
            raise InvalidGroupError(f"invalid workspace id: {wid!r}")
        name = raw.get("name") or wid
        if not isinstance(name, str) or len(name) > 200:
            raise InvalidGroupError("workspace name must be a string of at most 200 chars")
        return cls(
            workspace_id=wid,
            name=name,
            members=members,
            created_at=str(raw.get("created_at", "")),
            fmt=str(raw.get("format", FORMAT_WORKSPACE)),
        )


@dataclass
class SessionRecord:
    session_id: str
    token_sha256: str
    version: int
    created_at: str
    label: Optional[str] = None
    closed: bool = False
    closed_at: Optional[str] = None
    fmt: str = FORMAT_SESSION

    def to_dict(self) -> dict[str, Any]:
        return {
            "format": self.fmt,
            "session_id": self.session_id,
            "token_sha256": self.token_sha256,
            "version": self.version,
            "label": self.label,
            "created_at": self.created_at,
            "closed": self.closed,
            "closed_at": self.closed_at,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "SessionRecord":
        return cls(
            session_id=str(raw["session_id"]),
            token_sha256=str(raw["token_sha256"]),
            version=int(raw["version"]),
            created_at=str(raw.get("created_at", "")),
            label=raw.get("label"),
            closed=bool(raw.get("closed", False)),
            closed_at=raw.get("closed_at"),
            fmt=str(raw.get("format", FORMAT_SESSION)),
        )

    def public_view(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "version": self.version,
            "label": self.label,
            "created_at": self.created_at,
            "closed": self.closed,
            "closed_at": self.closed_at,
        }


@dataclass
class PinRecord:
    name: str
    version: int
    created_at: str
    reason: Optional[str] = None
    fmt: str = FORMAT_PIN

    def to_dict(self) -> dict[str, Any]:
        return {
            "format": self.fmt,
            "name": self.name,
            "version": self.version,
            "created_at": self.created_at,
            "reason": self.reason,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "PinRecord":
        return cls(
            name=str(raw["name"]),
            version=int(raw["version"]),
            created_at=str(raw.get("created_at", "")),
            reason=raw.get("reason"),
            fmt=str(raw.get("format", FORMAT_PIN)),
        )


def expand_group(raw: dict[str, Any]) -> list[Coord]:
    """Build the member list from either explicit ``members`` or a cartesian
    expansion of ``sites`` x ``buckets`` x ``keys``."""
    members_raw = raw.get("members")
    if members_raw is not None:
        if not isinstance(members_raw, list):
            raise InvalidGroupError("'members' must be a list")
        members = [Coord.from_dict(m) for m in members_raw]
    else:
        sites = raw.get("sites")
        buckets = raw.get("buckets")
        keys = raw.get("keys")
        if not (isinstance(sites, list) and sites and isinstance(buckets, list) and buckets
                and isinstance(keys, list) and keys):
            raise InvalidGroupError(
                "provide 'members' or all of 'sites', 'buckets' and 'keys'"
            )
        members = []
        for site in sites:
            for bucket in buckets:
                for key in keys:
                    members.append(Coord(site=site, bucket=bucket, key=key))
    ids = [c.id for c in members]
    if len(set(ids)) != len(ids):
        raise InvalidGroupError("duplicate coordinates in group definition")
    if not members or len(members) > MAX_MEMBERS:
        raise InvalidGroupError(f"group must have between 1 and {MAX_MEMBERS} members")
    return members
