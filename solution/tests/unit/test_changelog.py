"""Unit tests for the per-site change log and cursors."""

import asyncio

import pytest
from calib_access.changelog import OP_DEL, OP_PUT, ChangeLog, format_cursor, parse_cursor
from calib_access.errors import BadCursorError


def test_cursor_roundtrip():
    assert parse_cursor("site-a:42") == ("site-a", 42)
    assert format_cursor("site-a", 42) == "site-a:42"
    with pytest.raises(BadCursorError):
        parse_cursor("nonsense")
    with pytest.raises(BadCursorError):
        parse_cursor("site-a:abc")
    with pytest.raises(BadCursorError):
        parse_cursor(":42")


def test_append_assigns_contiguous_sequences():
    log = ChangeLog()
    c1 = log.append("site-a", "calib", "probe-7", OP_PUT, b"11")
    c2 = log.append("site-a", "calib", "probe-7", OP_PUT, b"12")
    c3 = log.append("site-a", "calib", "probe-7", OP_DEL, None)
    assert (c1.seq, c2.seq, c3.seq) == (1, 2, 3)
    assert c3.value is None
    assert log.last_seq("site-a") == 3
    assert log.last_seq("site-b") == 0


def test_same_bytes_twice_are_two_changes():
    log = ChangeLog()
    log.append("site-a", "calib", "probe-7", OP_PUT, b"11")
    log.append("site-a", "calib", "probe-7", OP_PUT, b"11")
    found = log.entries_after("site-a", 0, 10)
    assert [c.value for c in found] == [b"11", b"11"]


def test_entries_after_is_strict_and_ordered():
    log = ChangeLog()
    for i in range(5):
        log.append("site-a", "calib", f"k{i}", OP_PUT, str(i).encode())
    found = log.entries_after("site-a", 2, 10)
    assert [c.seq for c in found] == [3, 4, 5]
    assert log.entries_after("site-a", 5, 10) == []
    assert log.entries_after("site-a", 99, 10) == []
    limited = log.entries_after("site-a", 0, 2)
    assert [c.seq for c in limited] == [1, 2]


def test_logs_are_isolated_per_site():
    log = ChangeLog()
    log.append("site-a", "calib", "probe-7", OP_PUT, b"11")
    log.append("site-b", "calib", "probe-7", OP_PUT, b"22")
    assert [c.value for c in log.entries_after("site-a", 0, 10)] == [b"11"]
    assert [c.value for c in log.entries_after("site-b", 0, 10)] == [b"22"]


async def test_wait_after_returns_immediately_when_entries_exist():
    log = ChangeLog()
    log.append("site-a", "calib", "k", OP_PUT, b"v")
    found = await log.wait_after("site-a", 0, 10, timeout=0.05)
    assert len(found) == 1


async def test_wait_after_times_out_empty():
    log = ChangeLog()
    found = await log.wait_after("site-a", 0, 10, timeout=0.05)
    assert found == []


async def test_wait_after_wakes_on_append():
    log = ChangeLog()

    async def writer():
        await asyncio.sleep(0.02)
        log.append("site-a", "calib", "k", OP_PUT, b"v")

    task = asyncio.create_task(writer())
    found = await log.wait_after("site-a", 0, 10, timeout=2)
    await task
    assert len(found) == 1
    assert found[0].cursor == "site-a:1"
