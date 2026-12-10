"""Release workspace subsystem for the calibration access endpoint.

A release workspace pins a fixed group of ``(site, bucket, key)`` probes and
stores immutable, content-addressed versions.  Publishers commit batches with
optimistic version checks (whole-batch atomicity); verifiers open credentialed
sessions pinned to a published version and read stable raw bytes; ops can
reclaim versions no session, pin or the current pointer references.

The core (:mod:`calib_access.workspace.store`) is synchronous, stdlib-only and
directly usable as a library; :mod:`calib_access.workspace.server` exposes the
same capabilities over HTTP.
"""

from .client import WorkspaceClient, WsHttpError
from .errors import (
    DuplicateProbeError,
    OutOfGroupError,
    SessionClosedError,
    SessionAuthError,
    StaleVersionError,
    WorkspaceError,
)
from .model import Change, Coord, Manifest, expand_group
from .registry import WorkspaceRegistry
from .store import PublishResult, WorkspaceStore

__all__ = [
    "WorkspaceClient",
    "WsHttpError",
    "WorkspaceError",
    "DuplicateProbeError",
    "OutOfGroupError",
    "SessionClosedError",
    "SessionAuthError",
    "StaleVersionError",
    "Change",
    "Coord",
    "Manifest",
    "expand_group",
    "WorkspaceRegistry",
    "WorkspaceStore",
    "PublishResult",
]

__version__ = "1.0.0"
