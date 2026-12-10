"""Framework-agnostic request dispatch for the workspace HTTP API.

The stdlib ``http.server`` frontend and the optional aiohttp integration both
call :func:`handle_request`; the client and acceptance harness speak the JSON
contract defined here.  Control planes use JSON; probe data reads return raw
``application/octet-stream`` bytes (with version headers).
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass, field
from typing import Any, Mapping
from urllib.parse import parse_qs, unquote, urlsplit

from .errors import (
    InvalidRequestError,
    ProbeAbsentError,
    WorkspaceError,
)
from .model import Coord, change_from_dict
from .registry import WorkspaceRegistry

logger = logging.getLogger(__name__)

MAX_BATCH_READ = 1000
MAX_BODY_BYTES = 256 * 1024 * 1024

API_PREFIXES = (("v1", "workspaces"), ("v1", "workspace"))


@dataclass
class ApiResponse:
    status: int
    body: bytes
    content_type: str = "application/json; charset=utf-8"
    headers: dict[str, str] = field(default_factory=dict)

    @classmethod
    def json(cls, obj: Any, status: int = 200, headers: dict[str, str] | None = None) -> "ApiResponse":
        body = json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8")
        return cls(status=status, body=body, headers=dict(headers or {}))

    @classmethod
    def raw(cls, data: bytes, status: int = 200, headers: dict[str, str] | None = None) -> "ApiResponse":
        return cls(status=status, body=data, content_type="application/octet-stream",
                   headers=dict(headers or {}))


def error_response(exc: WorkspaceError) -> ApiResponse:
    return ApiResponse.json(exc.to_body(), status=exc.http_status)


def _header(headers: Mapping[str, str], name: str) -> str | None:
    """Case-insensitive header lookup (frontends pass lower-cased keys)."""
    if not headers:
        return None
    if name in headers:
        return headers[name]
    low = name.lower()
    for key, value in headers.items():
        if key.lower() == low:
            return value
    return None


def _json_body(body: bytes) -> dict[str, Any]:
    if not body:
        return {}
    if len(body) > MAX_BODY_BYTES:
        raise InvalidRequestError("request body too large")
    try:
        raw = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InvalidRequestError(f"request body is not valid JSON: {exc}") from None
    if not isinstance(raw, dict):
        raise InvalidRequestError("JSON request body must be an object")
    return raw


def _credential(headers: Mapping[str, str], query: Mapping[str, list[str]], body: dict[str, Any]) -> str:
    auth = _header(headers, "Authorization")
    if auth:
        if auth.startswith("Bearer "):
            return auth[len("Bearer "):].strip()
        return auth.strip()
    extra = _header(headers, "X-Session-Credential")
    if extra:
        return extra.strip()
    q = query.get("credential") or query.get("token")
    if q:
        return q[0]
    cred = body.get("credential") or body.get("token")
    if isinstance(cred, str) and cred:
        return cred
    return _missing_credential()


def _missing_credential():
    from .errors import SessionAuthError

    return SessionAuthError("a session credential is required (Authorization: Bearer <credential>)")


def _path_parts(target: str) -> tuple[list[str], Mapping[str, list[str]]]:
    parsed = urlsplit(target)
    parts = [unquote(segment) for segment in parsed.path.split("/") if segment]
    return parts, parse_qs(parsed.query)


def handle_request(
    registry: WorkspaceRegistry,
    method: str,
    target: str,
    headers: Mapping[str, str] | None = None,
    body: bytes = b"",
) -> ApiResponse:
    headers = {k.lower(): v for k, v in (headers or {}).items()}
    method = method.upper()
    try:
        parts, query = _path_parts(target)
        if method == "GET" and parts == ["healthz"]:
            return ApiResponse.json({"status": "ok", "service": "calib-workspace", "pid": os.getpid()})
        if method == "GET" and not parts:
            return ApiResponse.json(_index())

        prefix = _match_prefix(parts)
        if prefix is None:
            return ApiResponse.json({"error": "not_found", "message": f"unknown path {target!r}"}, status=404)
        rest = parts[len(prefix):]

        if not rest:
            return _collection(registry, method, body)
        wid = rest[0]
        store = registry.get(wid)
        return _dispatch_workspace(store, registry, method, rest[1:], query, headers, body)
    except WorkspaceError as exc:
        return error_response(exc)
    except Exception as exc:  # noqa: BLE001 - always return a structured 500
        logger.exception("workspace API failure on %s %s", method, target)
        return ApiResponse.json(
            {"error": "internal_error", "message": f"{type(exc).__name__}: {exc}"}, status=500
        )


def _match_prefix(parts: list[str]) -> tuple[str, ...] | None:
    for prefix in API_PREFIXES:
        if tuple(parts[: len(prefix)]) == prefix:
            return prefix
    return None


def _index() -> dict[str, Any]:
    return {
        "service": "calib-workspace",
        "version": "1.0",
        "endpoints": {
            "create_workspace": "POST /v1/workspaces",
            "list_workspaces": "GET /v1/workspaces",
            "workspace_status": "GET /v1/workspaces/{wid}",
            "publish": "POST /v1/workspaces/{wid}/releases",
            "open_session": "POST /v1/workspaces/{wid}/sessions",
            "session_read": "GET /v1/workspaces/{wid}/session-probes/{site}/{bucket}/{key} "
                            "(Authorization: Bearer <credential>)",
            "session_batch_read": "POST /v1/workspaces/{wid}/session-read",
            "close_session": "POST /v1/workspaces/{wid}/sessions/close",
            "version_read": "GET /v1/workspaces/{wid}/versions/{v}/probes/{site}/{bucket}/{key}",
            "gc": "POST /v1/workspaces/{wid}/gc",
            "pins": "GET|POST /v1/workspaces/{wid}/pins",
            "disk": "GET /v1/workspaces/{wid}/disk",
            "health": "GET /healthz",
        },
    }


def _collection(registry: WorkspaceRegistry, method: str, body: bytes) -> ApiResponse:
    if method == "GET":
        return ApiResponse.json({"workspaces": registry.list_summaries()})
    if method == "POST":
        payload = _json_body(body)
        store = registry.create_from_request(payload)
        status = store.status()
        status["credential_help"] = "open a verification session with POST .../sessions"
        return ApiResponse.json(status, status=201)
    return ApiResponse.json({"error": "method_not_allowed"}, status=405)


def _dispatch_workspace(store, registry, method: str, rest: list[str], query, headers, body: bytes) -> ApiResponse:
    # GET /v1/workspaces/{wid}
    if not rest:
        if method == "GET":
            return ApiResponse.json(store.status())
        return ApiResponse.json({"error": "method_not_allowed"}, status=405)

    head = rest[0]

    if head in ("releases", "publish", "batches"):
        if method != "POST":
            return ApiResponse.json({"error": "method_not_allowed"}, status=405)
        payload = _json_body(body)
        expected = payload.get("expected_version")
        changes_raw = payload.get("changes")
        if not isinstance(changes_raw, list):
            raise InvalidRequestError("'changes' must be a list")
        changes = [change_from_dict(item) for item in changes_raw]
        batch_id = payload.get("batch_id")
        if batch_id is not None and not isinstance(batch_id, str):
            raise InvalidRequestError("batch_id must be a string")
        result = store.publish(expected, changes, batch_id=batch_id)
        return ApiResponse.json(result.to_dict())

    if head == "sessions":
        return _sessions(store, method, rest[1:], query, headers, body)

    if head == "session-probes":
        if method != "GET" or len(rest) != 4:
            return ApiResponse.json({"error": "not_found", "message": "expected /session-probes/{site}/{bucket}/{key}"},
                                    status=404)
        credential = _credential(headers, query, {})
        coord = Coord(site=rest[1], bucket=rest[2], key=rest[3])
        result = store.read_session_probe(credential, coord)
        if not result.present:
            raise ProbeAbsentError(coord.id, result.version)
        return ApiResponse.raw(
            result.value or b"",
            headers={
                "X-Workspace-Version": str(result.version),
                "X-Session-Version": str(result.version),
                "X-Blob-Sha256": result.blob_sha256 or "",
                "Cache-Control": "no-store",
            },
        )

    if head == "session-read":
        if method != "POST":
            return ApiResponse.json({"error": "method_not_allowed"}, status=405)
        payload = _json_body(body)
        credential = _credential(headers, query, payload)
        probes = payload.get("probes")
        if not isinstance(probes, list) or not probes:
            raise InvalidRequestError("'probes' must be a non-empty list")
        if len(probes) > MAX_BATCH_READ:
            raise InvalidRequestError(f"at most {MAX_BATCH_READ} probes per batch read")
        coords = [Coord.from_dict(p) for p in probes]
        results = store.read_session_many(credential, coords)
        return ApiResponse.json({
            "workspace_id": store.workspace_id,
            "version": results[0].version,
            "reads": [r.to_json_item() for r in results],
        })

    if head == "versions":
        return _versions(store, method, rest[1:])

    if head in ("gc", "reclaim"):
        if method != "POST":
            return ApiResponse.json({"error": "method_not_allowed"}, status=405)
        payload = _json_body(body)
        dry_run = bool(payload.get("dry_run", False))
        return ApiResponse.json(store.gc(dry_run=dry_run))

    if head == "pins":
        return _pins(store, method, rest[1:], body)

    if head == "disk":
        if method != "GET":
            return ApiResponse.json({"error": "method_not_allowed"}, status=405)
        report = store.status()["disk"]
        report["server_pid"] = os.getpid()
        return ApiResponse.json(report)

    return ApiResponse.json({"error": "not_found", "message": f"unknown workspace route {rest!r}"}, status=404)


def _sessions(store, method: str, rest: list[str], query, headers, body: bytes) -> ApiResponse:
    # POST /sessions  -> open
    if not rest:
        if method == "POST":
            payload = _json_body(body) if body else {}
            cred = store.open_session(label=payload.get("label"))
            data = cred.to_dict()
            data["workspace_id"] = store.workspace_id
            return ApiResponse.json(data, status=201)
        if method == "GET":
            return ApiResponse.json({"sessions": [s.public_view() for s in store.list_sessions()]})
        return ApiResponse.json({"error": "method_not_allowed"}, status=405)

    if rest[0] == "close" and method == "POST":
        payload = _json_body(body) if body else {}
        credential = _credential(headers, query, payload)
        record = store.close_session(credential)
        return ApiResponse.json({
            "session_id": record.session_id,
            "closed": True,
            "closed_at": record.closed_at,
        })

    # DELETE /sessions/{sid}
    if len(rest) == 1 and method == "DELETE":
        sid = rest[0]
        payload = _json_body(body) if body else {}
        credential = _credential(headers, query, payload)
        record = store.close_session(credential)
        if record.session_id != sid:
            raise InvalidRequestError(
                f"credential belongs to session {record.session_id!r}, not {sid!r}"
            )
        return ApiResponse.json({"session_id": sid, "closed": True, "closed_at": record.closed_at})

    return ApiResponse.json({"error": "not_found", "message": "unknown sessions route"}, status=404)


def _versions(store, method: str, rest: list[str]) -> ApiResponse:
    if not rest:
        if method != "GET":
            return ApiResponse.json({"error": "method_not_allowed"}, status=405)
        return ApiResponse.json({"versions": store.list_versions()})

    # /versions/{v}/probes/{site}/{bucket}/{key}
    if len(rest) == 5 and rest[1] == "probes":
        if method != "GET":
            return ApiResponse.json({"error": "method_not_allowed"}, status=405)
        try:
            version = int(rest[0])
        except ValueError:
            raise InvalidRequestError(f"version must be an integer, got {rest[0]!r}") from None
        coord = Coord(site=rest[2], bucket=rest[3], key=rest[4])
        result = store.read_version_probe(version, coord)
        if not result.present:
            raise ProbeAbsentError(coord.id, version)
        return ApiResponse.raw(
            result.value or b"",
            headers={
                "X-Workspace-Version": str(result.version),
                "X-Blob-Sha256": result.blob_sha256 or "",
                "Cache-Control": "no-store",
            },
        )

    return ApiResponse.json({"error": "not_found", "message": "expected /versions/{v}/probes/{site}/{bucket}/{key}"},
                            status=404)


def _pins(store, method: str, rest: list[str], body: bytes) -> ApiResponse:
    if not rest:
        if method == "GET":
            return ApiResponse.json({"pins": [p.to_dict() for p in store.list_pins()]})
        if method == "POST":
            payload = _json_body(body)
            name = payload.get("name")
            version = payload.get("version")
            reason = payload.get("reason")
            if not isinstance(name, str) or not name:
                raise InvalidRequestError("pin requires a string 'name'")
            pin = store.add_pin(version, name, reason=reason if isinstance(reason, str) else None)
            return ApiResponse.json(pin.to_dict(), status=201)
        return ApiResponse.json({"error": "method_not_allowed"}, status=405)

    if len(rest) == 1 and method == "DELETE":
        deleted = store.remove_pin(rest[0])
        return ApiResponse.json({"name": rest[0], "deleted": deleted})

    return ApiResponse.json({"error": "not_found", "message": "unknown pins route"}, status=404)
