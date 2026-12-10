"""Restartable field outgoing queue (现场发件队列) over nats-py JetStream.

The package is split into:

* :mod:`fieldqueue.subjects` -- canonical ``(source, accept_id)`` identity and
  NATS-subject / header encoding;
* :mod:`fieldqueue.diskutil` -- Linux allocated-bytes accounting including
  temp files and unlinked-but-still-open files;
* :mod:`fieldqueue.store` -- the durable, crash-recoverable local queue core
  (framed append-only WAL + content-addressed body blobs + immutable handover
  snapshots + space reclamation), stdlib only and thread-safe;
* :mod:`fieldqueue.sender` -- the asyncio/nats-py sender thread that reconciles
  every pending acceptance against the existing stream before publishing, so
  delivery is exactly-once even when an ack is lost, the server dedup window
  expires and the process restarts;
* :mod:`fieldqueue.server` / :mod:`fieldqueue.__main__` -- the HTTP gateway;
* :mod:`fieldqueue.client` -- a stdlib urllib client used by the acceptance
  harness and operators.

The core store never imports nats, so it can be unit-tested and embedded without
JetStream.
"""

from .store import (
    BodyMismatch,
    HandoverListNotFound,
    QueueLocked,
    QueueStore,
    UnknownAcceptance,
)
from .subjects import key_id, subject_for, decode_token, encode_token

__all__ = [
    "QueueStore",
    "BodyMismatch",
    "UnknownAcceptance",
    "HandoverListNotFound",
    "QueueLocked",
    "key_id",
    "subject_for",
    "encode_token",
    "decode_token",
]

__version__ = "1.0.0"
