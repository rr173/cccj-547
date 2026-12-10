"""Registry of workspaces served by one process.

In normal mode each workspace lives in ``<data_dir>/<workspace_id>/``.  In
single-root mode (``fixed_root``) the registry wraps exactly one store rooted
at that directory; every ``get`` call returns it regardless of the id used in
the URL.
"""

from __future__ import annotations

import json
import re
import threading
from pathlib import Path
from typing import Any, Optional

from .errors import InvalidRequestError, WorkspaceNotFoundError
from .model import WorkspaceSpec, expand_group
from .sources import build_source
from .store import WorkspaceStore

# Workspace ids are directory names: no path separators or traversal segments.
WORKSPACE_ID_RE = re.compile(r"^[A-Za-z0-9_.-]{1,96}$")


def _validate_workspace_id(workspace_id: str) -> None:
    if not isinstance(workspace_id, str) or not WORKSPACE_ID_RE.match(workspace_id) \
            or workspace_id in (".", ".."):
        raise WorkspaceNotFoundError(f"workspace {workspace_id!r} does not exist")


class WorkspaceRegistry:
    def __init__(self, data_dir: str | Path, *, fixed_root: Optional[str | Path] = None):
        self.data_dir = Path(data_dir)
        self.fixed_root = Path(fixed_root) if fixed_root is not None else None
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self._stores: dict[str, WorkspaceStore] = {}
        self._lock = threading.Lock()
        self._fixed_store: Optional[WorkspaceStore] = None

    # ------------------------------------------------------------------
    def create_from_request(self, body: dict[str, Any]) -> WorkspaceStore:
        members = expand_group(body)
        source = build_source(body.get("source"))
        source_desc = body.get("source") if isinstance(body.get("source"), dict) else {"type": "none"}
        name = str(body.get("name") or "release-workspace")
        requested_id = body.get("workspace_id") or body.get("id")

        if self.fixed_root is not None:
            root = self.fixed_root
            store = WorkspaceStore.create(
                root, name=name, members=members, source=source,
                workspace_id=str(requested_id) if requested_id else None,
                source_desc=source_desc,
            )
            with self._lock:
                self._fixed_store = store
                self._stores[store.workspace_id] = store
            return store

        wid = str(requested_id) if requested_id else None
        if wid is not None:
            if not WORKSPACE_ID_RE.match(wid) or wid in (".", ".."):
                raise InvalidRequestError(f"invalid workspace_id: {requested_id!r}")
            root = self.data_dir / wid
        else:
            import secrets

            wid = f"ws-{secrets.token_hex(6)}"
            root = self.data_dir / wid
        store = WorkspaceStore.create(
            root, name=name, members=members, source=source,
            workspace_id=wid, source_desc=source_desc,
        )
        with self._lock:
            self._stores[store.workspace_id] = store
        return store

    def get(self, workspace_id: str) -> WorkspaceStore:
        _validate_workspace_id(workspace_id)
        if self.fixed_root is not None:
            with self._lock:
                if self._fixed_store is not None:
                    return self._fixed_store
            if (self.fixed_root / "workspace.json").is_file():
                store = WorkspaceStore.open(self.fixed_root)
                with self._lock:
                    self._fixed_store = store
                    self._stores[store.workspace_id] = store
                return store
            raise WorkspaceNotFoundError(f"no workspace at fixed root {self.fixed_root}")

        with self._lock:
            cached = self._stores.get(workspace_id)
        if cached is not None:
            return cached
        root = self.data_dir / workspace_id
        if not (root / "workspace.json").is_file():
            raise WorkspaceNotFoundError(f"workspace {workspace_id!r} does not exist")
        store = WorkspaceStore.open(root)
        with self._lock:
            self._stores[workspace_id] = store
        return store

    def list_summaries(self) -> list[dict[str, Any]]:
        if self.fixed_root is not None:
            if (self.fixed_root / "workspace.json").is_file():
                store = self.get("default")
                return [_summary(store)]
            return []
        out: list[dict[str, Any]] = []
        for child in sorted(self.data_dir.iterdir()):
            spec_path = child / "workspace.json"
            if not child.is_dir() or not spec_path.is_file():
                continue
            with self._lock:
                store = self._stores.get(child.name)
            if store is None:
                try:
                    raw = json.loads(spec_path.read_text(encoding="utf-8"))
                    spec = WorkspaceSpec.from_dict(raw)
                    pointer = json.loads((child / "current.json").read_text(encoding="utf-8"))
                    out.append({
                        "workspace_id": spec.workspace_id,
                        "name": spec.name,
                        "member_count": len(spec.members),
                        "current_version": int(pointer["version"]),
                        "created_at": spec.created_at,
                    })
                except Exception:  # noqa: BLE001 - list must survive a bad entry
                    out.append({"workspace_id": child.name, "error": "unreadable"})
            else:
                out.append(_summary(store))
        return out

    def close_all(self) -> None:
        with self._lock:
            for store in self._stores.values():
                store.close()
            self._stores.clear()
            self._fixed_store = None


def _summary(store: WorkspaceStore) -> dict[str, Any]:
    status = store.status()
    return {
        "workspace_id": status["workspace_id"],
        "name": status["name"],
        "member_count": status["member_count"],
        "current_version": status["current_version"],
        "created_at": status["created_at"],
        "sessions_open": status["sessions"]["open"],
    }
