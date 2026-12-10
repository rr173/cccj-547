"""Unit tests for online storage takeover (migration) under concurrent traffic."""

import asyncio

import calib_access.migration as migration_mod
import pytest
from calib_access.config import load_config
from calib_access.errors import CalibrationNotFoundError, MigrationConflictError, MigrationStateError
from calib_access.migration import COMPLETED, COPYING
from conftest import DST, SRC


async def _seed_backend(pool, servers, bucket, key, value):
    kv = await pool.kv(servers, bucket)
    await kv.put(key, value)


async def _run_writer(router, confirmed, stop):
    i = 0
    while not stop.is_set():
        i += 1
        key = f"probe-{i % 5}"
        value = f"w{i:06d}".encode()
        await router.put("site-a", "calib", key, value)
        confirmed.append(("put", key, value))
        if i % 7 == 0:
            await router.delete("site-a", "calib", key)
            confirmed.append(("del", key, None))
        await asyncio.sleep(0.002)


async def test_migration_under_concurrent_writes(router):
    pool = router._pool
    # Pre-existing values carried by each site's own JetStream (no log entries).
    await _seed_backend(pool, SRC, "calib", "probe-seed", b"seed-a")
    await _seed_backend(pool, DST, "calib", "probe-seed", b"seed-b")

    # Some traffic before the cursor is minted.
    await router.put("site-a", "calib", "probe-9", b"early")
    cursor0 = await router.cursor_now("site-a")
    seq0 = int(cursor0.split(":")[1])

    confirmed: list[tuple[str, str, bytes | None]] = []
    stop = asyncio.Event()
    writer = asyncio.create_task(_run_writer(router, confirmed, stop))
    try:
        await asyncio.sleep(0.05)  # migration starts while writes are flowing
        migration = router.start_migration("site-a")
        assert migration.active
        await migration.wait_done()
        assert migration.state == COMPLETED, migration.error
        await asyncio.sleep(0.05)  # writes continue after the flip
    finally:
        stop.set()
        await writer

    # The old storage can be retired: route flipped, in-flight drained.
    assert migration.source_retirable
    assert migration.source_in_flight == 0

    # Final state on the target matches every confirmed write plus the seed.
    final: dict[str, bytes] = {"probe-seed": b"seed-a", "probe-9": b"early"}
    for op, key, value in confirmed:
        if op == "put":
            final[key] = value
        else:
            final.pop(key, None)
    target = pool.backend(DST, "calib__site-a")
    assert target.store == final

    # The change log contains exactly the confirmed business writes, in
    # commit order; the migration's own copy operations are absent.
    entries = router.log.entries_after("site-a", 0, 1_000_000)
    business_ops = [("put", "probe-9", b"early")] + confirmed
    assert [e.seq for e in entries] == list(range(1, len(entries) + 1))
    assert [(e.op, e.key, e.value) for e in entries] == [(op, k, v) for op, k, v in business_ops]

    # The pre-migration cursor resumes across the flip: every change after
    # it, exactly once, in order.
    after, _ = await router.changes("site-a", cursor0, limit=1_000_000, wait=0)
    assert [e.seq for e in after] == list(range(seq0 + 1, len(entries) + 1))

    # Read-your-writes keeps working on the target after the flip.
    await router.put("site-a", "calib", "post-flip", b"1")
    assert await router.get("site-a", "calib", "post-flip") == b"1"
    assert target.store["post-flip"] == b"1"

    # Site-b is untouched and both sites keep ownership on the shared instance.
    assert pool.backend(DST, "calib").store == {"probe-seed": b"seed-b"}
    assert router.log.entries_after("site-b", 0, 10) == []
    await router.put("site-a", "calib", "probe-7", b"11")
    await router.put("site-b", "calib", "probe-7", b"22")
    assert pool.backend(DST, "calib__site-a").store["probe-7"] == b"11"
    assert pool.backend(DST, "calib").store["probe-7"] == b"22"

    # The flipped route was persisted and survives a smooth reload.
    cfg = load_config(router._config_path)
    assert cfg.sites["site-a"].servers == DST
    assert cfg.sites["site-a"].buckets == {"calib": "calib__site-a"}
    router.reload_from_disk()
    assert router.current_route("site-a").config.servers == DST


async def test_delete_and_recreate_during_copy(router):
    pool = router._pool
    await _seed_backend(pool, SRC, "calib", "probe-7", b"11")
    cursor0 = await router.cursor_now("site-a")

    stop = asyncio.Event()
    confirmed: list[tuple[str, str, bytes | None]] = []
    writer = asyncio.create_task(_run_writer(router, confirmed, stop))
    try:
        migration = router.start_migration("site-a")
        # The probe-7 story: change, delete, recreate -- while copying.
        await router.put("site-a", "calib", "probe-7", b"12")
        await router.delete("site-a", "calib", "probe-7")
        await router.put("site-a", "calib", "probe-7", b"11")
        await migration.wait_done()
        assert migration.state == COMPLETED, migration.error
    finally:
        stop.set()
        await writer

    assert await router.get("site-a", "calib", "probe-7") == b"11"
    assert pool.backend(DST, "calib__site-a").store["probe-7"] == b"11"
    after, _ = await router.changes("site-a", cursor0, limit=1_000_000, wait=0)
    story = [(e.op, e.value) for e in after if e.key == "probe-7"]
    assert story == [("put", b"12"), ("del", None), ("put", b"11")]


async def test_migration_conflict(router, monkeypatch):
    monkeypatch.setattr(migration_mod, "ROUND_PAUSE_SECONDS", 0.3)
    stop = asyncio.Event()
    confirmed: list[tuple[str, str, bytes | None]] = []
    writer = asyncio.create_task(_run_writer(router, confirmed, stop))
    try:
        first = router.start_migration("site-a")
        while first.state != COPYING:
            await asyncio.sleep(0.01)
        with pytest.raises(MigrationConflictError):
            router.start_migration("site-a")
        monkeypatch.setattr(migration_mod, "ROUND_PAUSE_SECONDS", 0.01)
        await first.wait_done()
        assert first.state == COMPLETED, first.error
        with pytest.raises(MigrationStateError):
            router.start_migration("site-a")
    finally:
        stop.set()
        await writer


async def test_migration_requires_target(router):
    router._migration_target = None
    with pytest.raises(MigrationStateError):
        router.start_migration("site-a")


async def test_migration_with_empty_source_bucket(router):
    migration = router.start_migration("site-a")
    await migration.wait_done()
    assert migration.state == COMPLETED, migration.error
    assert migration.source_retirable
    # Target bucket exists and serves reads (404 for absent keys).
    with pytest.raises(CalibrationNotFoundError):
        await router.get("site-a", "calib", "anything")
