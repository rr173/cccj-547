"""Unit tests for the site router: data plane semantics and change feed."""

import pytest
from calib_access.errors import (
    BadCursorError,
    CalibrationNotFoundError,
    UnknownSiteError,
)


async def test_put_get_delete_roundtrip(router):
    await router.put("site-a", "calib", "probe-7", b"11")
    assert await router.get("site-a", "calib", "probe-7") == b"11"
    await router.delete("site-a", "calib", "probe-7")
    with pytest.raises(CalibrationNotFoundError):
        await router.get("site-a", "calib", "probe-7")
    # re-create after delete reads the new value
    await router.put("site-a", "calib", "probe-7", b"12")
    assert await router.get("site-a", "calib", "probe-7") == b"12"


async def test_get_missing_key_is_not_found(router):
    with pytest.raises(CalibrationNotFoundError):
        await router.get("site-a", "calib", "nope")


async def test_delete_missing_key_is_not_found(router):
    with pytest.raises(CalibrationNotFoundError):
        await router.delete("site-a", "calib", "nope")


async def test_unknown_site(router):
    with pytest.raises(UnknownSiteError):
        await router.get("site-x", "calib", "probe-7")
    with pytest.raises(UnknownSiteError):
        await router.put("site-x", "calib", "probe-7", b"1")


async def test_successful_write_is_visible_to_later_reads(router):
    await router.put("site-a", "calib", "probe-1", b"alpha")
    assert await router.get("site-a", "calib", "probe-1") == b"alpha"
    await router.put("site-a", "calib", "probe-1", b"beta")
    assert await router.get("site-a", "calib", "probe-1") == b"beta"


async def test_sites_keep_ownership_with_identical_bucket_and_key(router):
    # Same logical bucket, same key, colliding local revisions on both sides.
    await router.put("site-a", "calib", "probe-7", b"11")
    await router.put("site-b", "calib", "probe-7", b"22")
    assert await router.get("site-a", "calib", "probe-7") == b"11"
    assert await router.get("site-b", "calib", "probe-7") == b"22"
    await router.delete("site-a", "calib", "probe-7")
    assert await router.get("site-b", "calib", "probe-7") == b"22"
    with pytest.raises(CalibrationNotFoundError):
        await router.get("site-a", "calib", "probe-7")


async def test_write_ordering_and_change_feed(router):
    c1 = await router.put("site-a", "calib", "probe-7", b"11")
    # second write initiated only after the first one returned
    c2 = await router.put("site-a", "calib", "probe-7", b"12")
    assert c1.seq < c2.seq
    cursor = await router.cursor_now("site-a")
    c3 = await router.delete("site-a", "calib", "probe-7")
    c4 = await router.put("site-a", "calib", "probe-7", b"11")
    found, latest = await router.changes("site-a", cursor, limit=10, wait=0)
    assert [c.seq for c in found] == [c3.seq, c4.seq]
    assert found[0].op == "del" and found[0].value is None
    assert found[1].op == "put" and found[1].value == b"11"
    assert latest == c4.cursor
    # already-processed positions are not returned again
    found2, _ = await router.changes("site-a", latest, limit=10, wait=0)
    assert found2 == []


async def test_change_feed_includes_overwritten_and_restored_values(router):
    cursor = await router.cursor_now("site-a")
    await router.put("site-a", "calib", "probe-7", b"11")
    await router.put("site-a", "calib", "probe-7", b"12")
    await router.delete("site-a", "calib", "probe-7")
    await router.put("site-a", "calib", "probe-7", b"11")
    found, _ = await router.changes("site-a", cursor, limit=10, wait=0)
    assert [(c.op, c.value) for c in found] == [
        ("put", b"11"),
        ("put", b"12"),
        ("del", None),
        ("put", b"11"),
    ]


async def test_cursor_site_mismatch_rejected(router):
    await router.put("site-a", "calib", "probe-7", b"11")
    with pytest.raises(BadCursorError):
        await router.changes("site-b", "site-a:1", limit=10, wait=0)


async def test_feed_is_per_site(router):
    await router.put("site-a", "calib", "probe-7", b"11")
    await router.put("site-b", "calib", "probe-7", b"22")
    cursor_a = await router.cursor_now("site-a")
    found_a, _ = await router.changes("site-a", "site-a:0", limit=10, wait=0)
    assert [c.site for c in found_a] == ["site-a"]
    found_b, _ = await router.changes("site-b", "site-b:0", limit=10, wait=0)
    assert [c.value for c in found_b] == [b"22"]
    assert cursor_a == "site-a:1"


async def test_reload_preserves_routes_and_inflight(router, two_site_config):
    route_before = router.current_route("site-a")
    route_before.in_flight += 1  # simulate an in-flight request
    router.reload_from_disk()
    assert router.current_route("site-a") is route_before
    assert router.current_route("site-a").in_flight == 1
    route_before.in_flight -= 1
