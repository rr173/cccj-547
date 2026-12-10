"""Typed errors for the release workspace subsystem.

Every error carries a stable ``code`` used by the JSON HTTP API and by the
Python client, plus an HTTP status that matches the semantic rejection
(400 for a bad request/scope, 401/409 for session state, 404 for missing
workspace/version/probe).
"""

from __future__ import annotations

from typing import Any


class WorkspaceError(Exception):
    """Base class for all workspace failures."""

    code = "workspace_error"
    http_status = 400

    def __init__(self, message: str = "", *, details: dict[str, Any] | None = None):
        super().__init__(message or self.code)
        self.message = message or self.code
        self.details: dict[str, Any] = dict(details or {})

    def to_body(self) -> dict[str, Any]:
        body: dict[str, Any] = {"error": self.code, "message": self.message}
        if self.details:
            body["details"] = self.details
        return body


class WorkspaceNotFoundError(WorkspaceError):
    code = "workspace_not_found"
    http_status = 404


class WorkspaceExistsError(WorkspaceError):
    code = "workspace_already_exists"
    http_status = 409


class InvalidGroupError(WorkspaceError):
    code = "invalid_group"
    http_status = 400


class InvalidRequestError(WorkspaceError):
    code = "invalid_request"
    http_status = 400


class InvalidBatchError(WorkspaceError):
    code = "invalid_batch"
    http_status = 400


class DuplicateProbeError(WorkspaceError):
    """The same probe coordinate appears more than once in one batch."""

    code = "duplicate_probe_in_batch"
    http_status = 400

    def __init__(self, coord_id: str):
        super().__init__(f"probe {coord_id!r} appears multiple times in the batch",
                         details={"coord_id": coord_id})
        self.coord_id = coord_id


class OutOfGroupError(WorkspaceError):
    """A referenced (site, bucket, key) is not a member of the workspace group."""

    code = "probe_out_of_group"
    http_status = 400

    def __init__(self, coord_id: str):
        super().__init__(f"probe {coord_id!r} is outside the workspace group",
                         details={"coord_id": coord_id})
        self.coord_id = coord_id


class StaleVersionError(WorkspaceError):
    """The batch's expected current version does not match the live version."""

    code = "stale_version"
    http_status = 409

    def __init__(self, expected: int, current: int):
        super().__init__(
            f"expected version {expected}, but the current version is {current}",
            details={"expected_version": expected, "current_version": current},
        )
        self.expected = expected
        self.current = current


class VersionNotFoundError(WorkspaceError):
    code = "version_not_found"
    http_status = 404

    def __init__(self, version: int):
        super().__init__(f"workspace version {version} is not available (reclaimed or never committed)",
                         details={"version": version})
        self.version = version


class SessionAuthError(WorkspaceError):
    code = "invalid_session_credential"
    http_status = 401


class SessionClosedError(WorkspaceError):
    """The credential belongs to a session that the verifier already ended."""

    code = "session_closed"
    http_status = 409

    def __init__(self, session_id: str, closed_at: str | None = None):
        super().__init__(f"session {session_id} has been closed",
                         details={"session_id": session_id, "closed_at": closed_at})
        self.session_id = session_id


class ProbeAbsentError(WorkspaceError):
    """The probe has no value in the requested version (never written or deleted)."""

    code = "probe_absent_in_version"
    http_status = 404

    def __init__(self, coord_id: str, version: int):
        super().__init__(f"probe {coord_id!r} is absent in version {version}",
                         details={"coord_id": coord_id, "version": version})


class WorkspaceBusyError(WorkspaceError):
    """Another process holds the workspace lock (single active writer)."""

    code = "workspace_busy"
    http_status = 409


class WorkspaceCorruptError(WorkspaceError):
    code = "workspace_corrupt"
    http_status = 500
