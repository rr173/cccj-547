"""Stdlib urllib client for the field queue HTTP contract."""

from __future__ import annotations

import base64
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Optional


class QueueAPIError(Exception):
    def __init__(self, status: int, code: str, message: str, payload: Optional[dict] = None):
        self.status = status
        self.code = code
        self.message = message
        self.payload = payload or {}
        super().__init__(f"HTTP {status} {code}: {message}")


class QueueClient:
    def __init__(self, base_url: str, timeout: float = 20.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    # ------------------------------------------------------------- low level

    def _request(self, method: str, path: str, query: Optional[dict] = None,
                 body: Optional[bytes] = None, headers: Optional[dict] = None,
                 json_body: Optional[dict] = None) -> dict[str, Any]:
        url = self.base_url + path
        if query:
            url += "?" + urllib.parse.urlencode({k: str(v) for k, v in query.items()})
        hdrs = {"Accept": "application/json"}
        data: Optional[bytes] = None
        if json_body is not None:
            data = json.dumps(json_body).encode("utf-8")
            hdrs["Content-Type"] = "application/json"
        elif body is not None:
            data = body
            hdrs["Content-Type"] = "application/octet-stream"
        if headers:
            hdrs.update(headers)
        req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read()
                if not raw:
                    return {}
                return json.loads(raw.decode("utf-8"))
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            try:
                payload = json.loads(raw.decode("utf-8")) if raw else {}
            except (UnicodeDecodeError, json.JSONDecodeError):
                payload = {"message": raw.decode("utf-8", "replace")}
            raise QueueAPIError(
                exc.code,
                str(payload.get("error", "http_error")),
                str(payload.get("message", exc.reason)),
                payload,
            ) from exc
        except urllib.error.URLError as exc:
            raise QueueAPIError(None, "connection_error", str(exc.reason)) from exc

    # ------------------------------------------------------------- health

    def health(self) -> dict[str, Any]:
        return self._get("/healthz", timeout=5)

    def _get(self, path: str, query: Optional[dict] = None, timeout: Optional[float] = None) -> dict:
        old = self.timeout
        if timeout is not None:
            self.timeout = timeout
        try:
            return self._request("GET", path, query=query)
        finally:
            self.timeout = old

    def wait_healthy(self, timeout: float = 30.0, interval: float = 0.25) -> dict:
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                return self.health()
            except QueueAPIError as exc:
                last = exc
                time.sleep(interval)
        raise RuntimeError(f"gateway did not become healthy within {timeout}s: {last}")

    # ------------------------------------------------------------- samples

    def submit(self, source: str, accept_id: str, body: bytes,
               timeout: Optional[float] = None) -> dict[str, Any]:
        """Raw-byte submission; source/accept id travel as query parameters."""
        old = self.timeout
        if timeout is not None:
            self.timeout = timeout
        try:
            return self._request(
                "POST", "/v1/queue/samples",
                query={"source": source, "accept_id": accept_id},
                body=bytes(body),
            )
        finally:
            self.timeout = old

    def submit_json(self, source: str, accept_id: str, body: bytes) -> dict[str, Any]:
        return self._request(
            "POST", "/v1/queue/samples",
            json_body={"source": source, "accept_id": accept_id,
                       "body_b64": base64.b64encode(bytes(body)).decode("ascii")},
        )

    def status(self, source: str, accept_id: str) -> dict[str, Any]:
        return self._get("/v1/queue/status", {"source": source, "accept_id": accept_id})

    def verify(self, source: str, accept_id: str, timeout: float = 10.0) -> dict[str, Any]:
        return self._get("/v1/queue/verify", {"source": source, "accept_id": accept_id},
                         timeout=timeout)

    def records(self) -> list[dict[str, Any]]:
        return self._get("/v1/queue/records")["records"]

    def stats(self) -> dict[str, Any]:
        return self._get("/v1/queue/stats")

    # ------------------------------------------------------------- lists

    def open_list(self, label: Optional[str] = None) -> dict[str, Any]:
        return self._request("POST", "/v1/queue/handover-lists",
                            json_body={"label": label} if label else {})

    def list_lists(self) -> list[dict[str, Any]]:
        return self._get("/v1/queue/handover-lists")["lists"]

    def read_list(self, list_id: str, offset: int = 0, limit: int = 64) -> dict[str, Any]:
        return self._get(
            f"/v1/queue/handover-lists/{urllib.parse.quote(list_id)}/read",
            {"offset": offset, "limit": limit},
        )

    def read_all_list(self, list_id: str, page_size: int = 64) -> list[dict[str, Any]]:
        """Page through a whole frozen list in batches."""
        first = self.read_list(list_id, 0, page_size)
        total = first["total"]
        entries = list(first["entries"])
        offset = len(entries)
        while offset < total:
            page = self.read_list(list_id, offset, page_size)
            entries.extend(page["entries"])
            offset += len(page["entries"])
            if not page["entries"]:
                break
        return entries

    # ------------------------------------------------------------- ops

    def reclaim(self, dry_run: bool = False, timeout: float = 60.0) -> dict[str, Any]:
        old = self.timeout
        self.timeout = timeout
        try:
            return self._request("POST", "/v1/queue/reclaim",
                                 json_body={"dry_run": dry_run})
        finally:
            self.timeout = old

    def disk(self) -> dict[str, Any]:
        return self._get("/v1/queue/disk")["disk"]

    def shutdown(self) -> dict[str, Any]:
        try:
            return self._request("POST", "/v1/admin/shutdown", json_body={})
        except QueueAPIError:
            return {}
