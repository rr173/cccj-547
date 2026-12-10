"""Minimal stdlib HTTP client for the release workspace API.

The acceptance harness and the unit tests use this client; it has no third-party
dependency so it runs under the sealed image's system Python.
"""

from __future__ import annotations

import base64
import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Optional


class WsHttpError(Exception):
    """A non-2xx workspace response."""

    def __init__(self, status: int, code: str, message: str = "", body: Any = None):
        super().__init__(f"HTTP {status} {code}: {message}")
        self.status = status
        self.code = code
        self.message = message
        self.body = body


class ProbeMissing(WsHttpError):
    def __init__(self, status: int, code: str, message: str, body: Any):
        super().__init__(status, code, message, body)


class WorkspaceClient:
    def __init__(self, base_url: str, timeout: float = 120.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    # ------------------------------------------------------------------
    def _request(
        self,
        method: str,
        path: str,
        *,
        payload: Any = None,
        raw: bytes | None = None,
        headers: dict[str, str] | None = None,
        expect_json: bool = True,
    ) -> tuple[int, Any, dict[str, str]]:
        url = self.base_url + path
        data: bytes | None = None
        hdrs = dict(headers or {})
        if raw is not None:
            data = raw
        elif payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            hdrs.setdefault("Content-Type", "application/json; charset=utf-8")
        req = urllib.request.Request(url, data=data, method=method, headers=hdrs)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                status = resp.status
                resp_headers = {k: v for k, v in resp.headers.items()}
                body_bytes = resp.read()
        except urllib.error.HTTPError as exc:
            body_bytes = exc.read()
            resp_headers = {k: v for k, v in (exc.headers.items() if exc.headers else [])}
            status = exc.code
        except urllib.error.URLError as exc:
            raise WsHttpError(0, "connection_error", str(exc.reason)) from exc

        # Error bodies are always JSON, even for raw probe endpoints.
        if status >= 400:
            try:
                err_body = json.loads(body_bytes.decode("utf-8")) if body_bytes else None
            except (UnicodeDecodeError, json.JSONDecodeError):
                err_body = None
            if isinstance(err_body, dict) and "error" in err_body:
                code = str(err_body.get("error"))
                message = str(err_body.get("message", ""))
                if code == "probe_absent_in_version":
                    raise ProbeMissing(status, code, message, err_body)
                raise WsHttpError(status, code, message, err_body)
            raise WsHttpError(
                status, f"http_{status}", body_bytes[:200].decode("utf-8", "replace"), None
            )

        if expect_json:
            try:
                parsed = json.loads(body_bytes.decode("utf-8")) if body_bytes else None
            except (UnicodeDecodeError, json.JSONDecodeError):
                parsed = body_bytes
        else:
            parsed = body_bytes
        return status, parsed, resp_headers

    # ------------------------------------------------------------------
    # workspace management
    # ------------------------------------------------------------------
    def health(self) -> dict[str, Any]:
        _, body, _ = self._request("GET", "/healthz")
        return body

    def wait_healthy(self, timeout: float = 60.0, interval: float = 0.25) -> None:
        import time

        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                if self.health().get("status") == "ok":
                    return
            except WsHttpError as exc:
                last = exc
            time.sleep(interval)
        raise RuntimeError(f"workspace server did not become healthy: {last}")

    def create_workspace(
        self,
        *,
        name: str,
        members: list[dict[str, str]] | None = None,
        sites: list[str] | None = None,
        buckets: list[str] | None = None,
        keys: list[str] | None = None,
        source: dict[str, Any] | None = None,
        workspace_id: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"name": name}
        if members is not None:
            payload["members"] = members
        else:
            payload["sites"] = sites or []
            payload["buckets"] = buckets or []
            payload["keys"] = keys or []
        if source is not None:
            payload["source"] = source
        if workspace_id:
            payload["workspace_id"] = workspace_id
        _, body, _ = self._request("POST", "/v1/workspaces", payload=payload)
        return body

    def list_workspaces(self) -> list[dict[str, Any]]:
        _, body, _ = self._request("GET", "/v1/workspaces")
        return body["workspaces"]

    def status(self, wid: str) -> dict[str, Any]:
        _, body, _ = self._request("GET", f"/v1/workspaces/{urllib.parse.quote(wid, safe='')}")
        return body

    def disk(self, wid: str) -> dict[str, Any]:
        _, body, _ = self._request("GET", f"/v1/workspaces/{wid}/disk")
        return body

    # ------------------------------------------------------------------
    # publishing
    # ------------------------------------------------------------------
    def publish(
        self,
        wid: str,
        expected_version: int,
        changes: list[dict[str, Any]],
        *,
        batch_id: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"expected_version": expected_version, "changes": changes}
        if batch_id:
            payload["batch_id"] = batch_id
        _, body, _ = self._request("POST", f"/v1/workspaces/{wid}/releases", payload=payload)
        return body

    @staticmethod
    def put_change(site: str, bucket: str, key: str, value: bytes) -> dict[str, Any]:
        return {
            "site": site,
            "bucket": bucket,
            "key": key,
            "op": "put",
            "value_b64": base64.b64encode(bytes(value)).decode("ascii"),
        }

    @staticmethod
    def delete_change(site: str, bucket: str, key: str) -> dict[str, Any]:
        return {"site": site, "bucket": bucket, "key": key, "op": "delete"}

    # ------------------------------------------------------------------
    # sessions
    # ------------------------------------------------------------------
    def open_session(self, wid: str, label: str | None = None) -> dict[str, Any]:
        payload = {"label": label} if label else {}
        _, body, _ = self._request("POST", f"/v1/workspaces/{wid}/sessions", payload=payload)
        return body

    def list_sessions(self, wid: str) -> dict[str, Any]:
        _, body, _ = self._request("GET", f"/v1/workspaces/{wid}/sessions")
        return body

    def close_session(self, wid: str, credential: str) -> dict[str, Any]:
        _, body, _ = self._request(
            "POST",
            f"/v1/workspaces/{wid}/sessions/close",
            payload={},
            headers={"Authorization": f"Bearer {credential}"},
        )
        return body

    def read_session_probe(
        self, wid: str, credential: str, site: str, bucket: str, key: str
    ) -> bytes | None:
        """Return the pinned raw bytes, or ``None`` when absent in the version."""
        path = (
            f"/v1/workspaces/{wid}/session-probes/"
            f"{urllib.parse.quote(site, safe='')}/{urllib.parse.quote(bucket, safe='')}/"
            f"{urllib.parse.quote(key, safe='')}"
        )
        try:
            _status, body, headers = self._request(
                "GET", path, headers={"Authorization": f"Bearer {credential}"}, expect_json=False
            )
            return body
        except ProbeMissing:
            return None

    def read_session_many(
        self, wid: str, credential: str, probes: list[dict[str, str]]
    ) -> dict[str, Any]:
        _, body, _ = self._request(
            "POST",
            f"/v1/workspaces/{wid}/session-read",
            payload={"probes": probes},
            headers={"Authorization": f"Bearer {credential}"},
        )
        return body

    # ------------------------------------------------------------------
    # retained-version reads / pins / GC
    # ------------------------------------------------------------------
    def read_version_probe(self, wid: str, version: int, site: str, bucket: str, key: str) -> bytes | None:
        path = (
            f"/v1/workspaces/{wid}/versions/{version}/probes/"
            f"{urllib.parse.quote(site, safe='')}/{urllib.parse.quote(bucket, safe='')}/"
            f"{urllib.parse.quote(key, safe='')}"
        )
        try:
            _status, body, _headers = self._request("GET", path, expect_json=False)
            return body
        except ProbeMissing:
            return None

    def list_versions(self, wid: str) -> list[dict[str, Any]]:
        _, body, _ = self._request("GET", f"/v1/workspaces/{wid}/versions")
        return body["versions"]

    def add_pin(self, wid: str, version: int, name: str, reason: str | None = None) -> dict[str, Any]:
        payload: dict[str, Any] = {"version": version, "name": name}
        if reason:
            payload["reason"] = reason
        _, body, _ = self._request("POST", f"/v1/workspaces/{wid}/pins", payload=payload)
        return body

    def list_pins(self, wid: str) -> list[dict[str, Any]]:
        _, body, _ = self._request("GET", f"/v1/workspaces/{wid}/pins")
        return body["pins"]

    def remove_pin(self, wid: str, name: str) -> dict[str, Any]:
        _, body, _ = self._request("DELETE", f"/v1/workspaces/{wid}/pins/{urllib.parse.quote(name)}")
        return body

    def gc(self, wid: str, dry_run: bool = False) -> dict[str, Any]:
        _, body, _ = self._request(
            "POST", f"/v1/workspaces/{wid}/gc", payload={"dry_run": dry_run}
        )
        return body
