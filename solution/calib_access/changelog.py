"""Per-site ordered change log with migration-proof cursors.

The access layer is the single business entry for every managed write, so
it is the natural authority for change ordering: each confirmed write or
delete appends exactly one entry to the owning site's log, in commit order,
before the caller gets its success response.

A cursor is just ``"<site>:<seq>"`` -- the position *after* the last entry
the consumer has processed.  Because the log belongs to the site (not to
any JetStream instance), cursors stay valid across an online storage
takeover: entries appended before, during and after the migration share
one contiguous sequence, and the migration's own internal copy operations
are never logged.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Optional

from .errors import BadCursorError

OP_PUT = "put"
OP_DEL = "del"
OPS = (OP_PUT, OP_DEL)


@dataclass(frozen=True)
class Change:
    seq: int
    site: str
    bucket: str
    key: str
    op: str  # OP_PUT | OP_DEL
    value: Optional[bytes]  # raw value for OP_PUT, None for OP_DEL

    @property
    def cursor(self) -> str:
        return format_cursor(self.site, self.seq)


def format_cursor(site: str, seq: int) -> str:
    return f"{site}:{seq}"


def parse_cursor(raw: str) -> tuple[str, int]:
    if not isinstance(raw, str):
        raise BadCursorError("cursor must be a string")
    site, sep, seq = raw.rpartition(":")
    if not sep or not site or not seq.isdigit():
        raise BadCursorError(f"malformed cursor: {raw!r}")
    return site, int(seq)


class ChangeLog:
    """Append-only, per-site logs of confirmed calibration mutations.

    Kept in the access-layer process: exactly one access instance is in
    service, so this is the single authority for ordering and cursors.
    Entries are contiguous per site (entry at index i has seq i+1) and are
    never truncated.
    """

    def __init__(self) -> None:
        self._entries: dict[str, list[Change]] = {}
        self._events: dict[str, asyncio.Event] = {}

    def _entries_for(self, site: str) -> list[Change]:
        return self._entries.setdefault(site, [])

    def _event_for(self, site: str) -> asyncio.Event:
        return self._events.setdefault(site, asyncio.Event())

    def last_seq(self, site: str) -> int:
        entries = self._entries.get(site)
        return entries[-1].seq if entries else 0

    def append(self, site: str, bucket: str, key: str, op: str, value: Optional[bytes]) -> Change:
        if op not in OPS:
            raise ValueError(f"invalid op: {op!r}")
        if op == OP_DEL:
            value = None
        entries = self._entries_for(site)
        change = Change(seq=len(entries) + 1, site=site, bucket=bucket, key=key, op=op, value=value)
        entries.append(change)
        self._event_for(site).set()
        return change

    def entries_after(self, site: str, after_seq: int, limit: int) -> list[Change]:
        entries = self._entries.get(site)
        if not entries or after_seq >= len(entries):
            return []
        start = max(after_seq, 0)
        return entries[start : start + limit]

    async def wait_after(self, site: str, after_seq: int, limit: int, timeout: float) -> list[Change]:
        """Long-poll for entries past ``after_seq``; returns [] on timeout."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        event = self._event_for(site)
        while True:
            event.clear()
            found = self.entries_after(site, after_seq, limit)
            if found:
                return found
            remaining = deadline - loop.time()
            if remaining <= 0:
                return []
            try:
                await asyncio.wait_for(event.wait(), remaining)
            except asyncio.TimeoutError:
                return self.entries_after(site, after_seq, limit)
