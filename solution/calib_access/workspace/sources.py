"""Sources from which the initial workspace version is imported.

The task assumes that while the initial version is being built the source
calibration values are not being written.  Three source kinds are supported:

* ``dir``    - a fixed on-disk layout ``<root>/<site>/<bucket>/<key...>``
               (a stand-in for the two stations' fixed storage routing; the
               acceptance load seeds this directly);
* ``http``   - the running ``calib-access`` business API
               (``GET /v1/sites/{site}/buckets/{bucket}/keys/{key}``), so the
               workspace imports the values currently served by the access
               endpoint; a 404 means the coordinate currently has no value;
* ``inline`` - values supplied with the create request (used by unit tests and
               embedded tooling);
* ``none``   - every member starts absent.

A source returns ``None`` for a coordinate that has no current value.
"""

from __future__ import annotations

import base64
import os
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Protocol

from .errors import InvalidRequestError, WorkspaceError
from .model import Coord


class Source(Protocol):
    def read(self, coord: Coord) -> bytes | None: ...

    def describe(self) -> dict[str, Any]: ...


class _BaseSource:
    def describe(self) -> dict[str, Any]:
        return {"type": "unknown"}


class DirSource(_BaseSource):
    """Read raw values from ``<path>/<site>/<bucket>/<percent-encoded-key>``."""

    def __init__(self, path: str | os.PathLike[str]):
        self.root = Path(path)

    def read(self, coord: Coord) -> bytes | None:
        candidate = self.root / coord.site / coord.bucket / coord.filesystem_encoding()
        if not candidate.is_file():
            # Also accept the literal key (keys without special chars are
            # percent-encoded identically, but be forgiving for hand-seeded dirs).
            candidate = self.root / coord.site / coord.bucket / coord.key
            if not candidate.is_file():
                return None
        return candidate.read_bytes()

    def describe(self) -> dict[str, Any]:
        return {"type": "dir", "path": str(self.root)}


class HttpSource(_BaseSource):
    """Read current raw calibration bytes through the calib-access HTTP API."""

    def __init__(self, base_url: str, timeout: float = 30.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def read(self, coord: Coord) -> bytes | None:
        url = (
            f"{self.base_url}/v1/sites/{coord.site}/buckets/{coord.bucket}/keys/"
            f"{urllib.parse.quote(coord.key, safe='')}"
        )
        req = urllib.request.Request(url, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return resp.read()
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            raise WorkspaceError(
                f"source read failed for {coord.id}: HTTP {exc.code}",
                details={"url": url, "status": exc.code},
            ) from exc
        except urllib.error.URLError as exc:
            raise WorkspaceError(f"source unreachable for {coord.id}: {exc.reason}") from exc

    def describe(self) -> dict[str, Any]:
        return {"type": "http", "base_url": self.base_url}


class InlineSource(_BaseSource):
    """Resolve initial values from an explicit ``coord -> bytes`` mapping."""

    def __init__(self, values: dict[str, bytes]):
        self._values = dict(values)

    def read(self, coord: Coord) -> bytes | None:
        return self._values.get(coord.id)

    def describe(self) -> dict[str, Any]:
        return {"type": "inline", "value_count": len(self._values)}


class NoneSource(_BaseSource):
    def read(self, coord: Coord) -> bytes | None:
        return None

    def describe(self) -> dict[str, Any]:
        return {"type": "none"}


def build_source(spec: Any) -> Source:
    """Build a source from the ``source`` object in a create request."""
    if spec is None:
        return NoneSource()
    if not isinstance(spec, dict):
        raise InvalidRequestError("'source' must be an object")
    kind = spec.get("type", "none")
    if kind == "none":
        return NoneSource()
    if kind == "dir":
        path = spec.get("path")
        if not isinstance(path, str) or not path:
            raise InvalidRequestError("source type 'dir' requires an absolute 'path'")
        return DirSource(path)
    if kind == "http":
        base_url = spec.get("base_url") or spec.get("url")
        if not isinstance(base_url, str) or not base_url:
            raise InvalidRequestError("source type 'http' requires 'base_url'")
        return HttpSource(base_url)
    if kind == "inline":
        raw_values = spec.get("values") or spec.get("initial") or []
        values: dict[str, bytes] = {}
        if isinstance(raw_values, dict):
            for cid, encoded in raw_values.items():
                if encoded is None:
                    continue
                values[cid] = base64.b64decode(encoded, validate=True) if isinstance(encoded, str) else bytes(encoded)
        elif isinstance(raw_values, list):
            for item in raw_values:
                coord = Coord.from_dict(item.get("coord", item))
                encoded = item.get("value_b64", item.get("value_base64", item.get("value")))
                if encoded is None:
                    continue
                values[coord.id] = (
                    base64.b64decode(encoded, validate=True) if isinstance(encoded, str) else bytes(encoded)
                )
        else:
            raise InvalidRequestError("inline source 'values' must be a list or object")
        return InlineSource(values)
    raise InvalidRequestError(f"unknown source type {kind!r}; expected dir/http/inline/none")


def source_spec_from_dict(raw: Any) -> dict[str, Any]:
    """Return a JSON-safe description of a source (for workspace status)."""
    if raw is None:
        return {"type": "none"}
    if not isinstance(raw, dict):
        return {"type": "unknown"}
    return dict(raw)
