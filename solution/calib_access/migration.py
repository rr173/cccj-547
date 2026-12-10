"""Online, one-way storage takeover for one site at a time.

Strategy (all managed writes flow through the single access instance, so
per-site serialization is enough -- no distributed coordination):

1. COPYING: snapshot-diff rounds copy the site's current values from the
   source buckets to site-owned physical buckets on the target instance
   (``<logical>__<site>``).  Business traffic keeps reading and writing
   the source; rounds repeat until one round finds nothing to do, so the
   final locked round is short.
2. FINALIZING: under the site's write lock, run one last authoritative
   diff round (no managed write can interleave now), then atomically flip
   the site's route to the target and persist the new routing config.
3. COMPLETED: writes that returned before the flip are in the copied set;
   later writes go straight to the target.  The change log is site-scoped,
   so cursors keep their meaning across the flip, and the copy operations
   themselves never appear in the change feed.

The old storage is safe to retire once the migration is COMPLETED and the
old route's in-flight counter has drained to zero (``source_retirable``).
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import TYPE_CHECKING, Optional

import nats.js.errors

from .config import SiteConfig

if TYPE_CHECKING:
    from .router import Route, Router

logger = logging.getLogger(__name__)

COPYING = "copying"
FINALIZING = "finalizing"
COMPLETED = "completed"
FAILED = "failed"

# Incremental rounds are only an optimization to keep the final locked
# round short: after at most this many rounds (or one clean round) the
# migration finalizes under the site's write lock regardless.
MAX_INCREMENTAL_ROUNDS = 5
ROUND_PAUSE_SECONDS = 0.2


def migrated_bucket_name(logical: str, site: str) -> str:
    """Physical bucket a site's logical bucket takes over on the target.

    Site-scoped, so two sites keep full ownership of their values even
    when bucket names, keys and local revision numbers collide.
    """
    return f"{logical}__{site}"


async def snapshot(kv) -> dict[str, bytes]:
    """Current key -> value view of one KV bucket (deleted keys excluded)."""
    try:
        keys = await kv.keys()
    except nats.js.errors.NoKeysError:
        return {}
    out: dict[str, bytes] = {}
    for key in keys:
        try:
            entry = await kv.get(key)
        except nats.js.errors.KeyNotFoundError:
            continue  # deleted between keys() and get(); treated as absent
        out[key] = entry.value
    return out


class Migration:
    def __init__(self, router: "Router", site: str, source_route: "Route", target_servers: tuple[str, ...]):
        self._router = router
        self.site = site
        self.source_route = source_route
        self.target_servers = tuple(target_servers)
        self.state = COPYING
        self.error: Optional[str] = None
        self.rounds = 0
        self.copied_keys = 0
        self.started_at = time.time()
        self.finished_at: Optional[float] = None
        self._task: Optional[asyncio.Task] = None

    @property
    def active(self) -> bool:
        return self.state in (COPYING, FINALIZING)

    @property
    def source_in_flight(self) -> int:
        return self.source_route.in_flight

    @property
    def source_retirable(self) -> bool:
        """True once the old storage carries no traffic and holds nothing new."""
        return self.state == COMPLETED and self.source_route.in_flight == 0

    def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name=f"migration-{self.site}")

    async def wait_done(self) -> None:
        if self._task is not None:
            await asyncio.shield(self._task)

    async def _run(self) -> None:
        router = self._router
        src_config = self.source_route.config
        try:
            pairs = []
            for logical, src_physical in src_config.buckets.items():
                dst_physical = migrated_bucket_name(logical, self.site)
                src_kv = await router.pool.kv(src_config.servers, src_physical)
                dst_kv = await router.pool.kv(self.target_servers, dst_physical)
                pairs.append((logical, src_kv, dst_kv))

            # Incremental rounds: converge while business writes continue.
            for _ in range(MAX_INCREMENTAL_ROUNDS):
                dirty = 0
                for _, src_kv, dst_kv in pairs:
                    dirty += await self._diff_round(src_kv, dst_kv)
                self.rounds += 1
                if dirty == 0:
                    break
                await asyncio.sleep(ROUND_PAUSE_SECONDS)

            # Final authoritative round + atomic route flip, serialized
            # against every managed write for this site.
            async with router.site_lock(self.site):
                self.state = FINALIZING
                if router.current_route(self.site) is not self.source_route:
                    raise RuntimeError("routing for the site changed during migration; aborting")
                for _, src_kv, dst_kv in pairs:
                    await self._diff_round(src_kv, dst_kv)
                new_config = SiteConfig(
                    servers=self.target_servers,
                    buckets={logical: migrated_bucket_name(logical, self.site) for logical in src_config.buckets},
                )
                router.flip_route(self.site, new_config)
            self.state = COMPLETED
            logger.info("migration of site %s completed after %s rounds", self.site, self.rounds)
        except Exception as exc:  # noqa: BLE001 - surfaced through status
            self.state = FAILED
            self.error = f"{type(exc).__name__}: {exc}"
            logger.exception("migration of site %s failed", self.site)
        finally:
            self.finished_at = time.time()

    async def _diff_round(self, src_kv, dst_kv) -> int:
        src = await snapshot(src_kv)
        dst = await snapshot(dst_kv)
        changed = 0
        for key, value in src.items():
            if dst.get(key) != value:
                await dst_kv.put(key, value)
                changed += 1
                self.copied_keys += 1
        for key in dst.keys() - src.keys():
            await dst_kv.delete(key)
            changed += 1
        return changed

    def status(self) -> dict:
        return {
            "site": self.site,
            "state": self.state,
            "error": self.error,
            "rounds": self.rounds,
            "copied_keys": self.copied_keys,
            "source_servers": list(self.source_route.config.servers),
            "target_servers": list(self.target_servers),
            "source_in_flight": self.source_in_flight,
            "source_retirable": self.source_retirable,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
        }
