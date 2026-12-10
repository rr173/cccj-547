"""Site router: the single business entry for managed calibration values.

All managed reads/writes go through this object.  Writes and deletes for a
site are serialized through a per-site lock; the change-log entry is
appended under the same lock before the success response, which gives the
ordering guarantee: a write whose success returned before a second write
was initiated always gets the smaller sequence number.

Reads resolve their route once and do not block on the write lock, so they
stay smooth while a migration finalizes.  Any request keeps using the
``Route`` object it resolved at entry, which is what lets in-flight
requests finish normally across configuration reloads and route flips.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Optional

import nats.js.errors

from .backends import BackendPool
from .changelog import OP_DEL, OP_PUT, Change, ChangeLog, format_cursor, parse_cursor
from .config import RoutingConfig, SiteConfig, dump_config, load_config
from .errors import (
    BadCursorError,
    CalibrationNotFoundError,
    MigrationConflictError,
    MigrationStateError,
    UnknownSiteError,
)

if TYPE_CHECKING:
    from .migration import Migration

logger = logging.getLogger(__name__)


class Route:
    """One site's routing-table entry plus its in-flight request counter."""

    __slots__ = ("site", "config", "in_flight")

    def __init__(self, site: str, config: SiteConfig):
        self.site = site
        self.config = config
        self.in_flight = 0

    def view(self) -> dict:
        return {
            "site": self.site,
            "servers": list(self.config.servers),
            "buckets": dict(self.config.buckets),
            "in_flight": self.in_flight,
        }


class Router:
    def __init__(self, config_path: str, pool: BackendPool, log: ChangeLog):
        self._config_path = config_path
        self._pool = pool
        self._log = log
        self._routes: dict[str, Route] = {}
        self._site_locks: dict[str, asyncio.Lock] = {}
        self._migration_target: Optional[tuple[str, ...]] = None
        self._migrations: dict[str, "Migration"] = {}
        self.reload_from_disk()

    # ------------------------------------------------------------------
    # configuration
    # ------------------------------------------------------------------
    @property
    def pool(self) -> BackendPool:
        return self._pool

    @property
    def log(self) -> ChangeLog:
        return self._log

    def reload_from_disk(self) -> None:
        """Re-read the routing config and swap it in atomically.

        Unchanged sites keep their existing ``Route`` object (and its
        in-flight counter), so requests already in flight complete on the
        backends they started with.  Backend connections are pooled and
        are never torn down by a reload.
        """
        config = load_config(self._config_path)
        self._apply_config(config)
        logger.info("routing (re)loaded: sites=%s", sorted(self._routes))

    def _apply_config(self, config: RoutingConfig) -> None:
        routes: dict[str, Route] = {}
        for site, site_config in config.sites.items():
            existing = self._routes.get(site)
            if existing is not None and existing.config == site_config:
                routes[site] = existing
            else:
                routes[site] = Route(site, site_config)
        self._routes = routes
        self._migration_target = config.migration_target_servers

    def _persist_routes(self, routes: dict[str, Route]) -> None:
        config = RoutingConfig(
            sites={site: route.config for site, route in routes.items()},
            migration_target_servers=self._migration_target,
        )
        dump_config(config, self._config_path)

    def routes_view(self) -> list[dict]:
        return [route.view() for _, route in sorted(self._routes.items())]

    # ------------------------------------------------------------------
    # routing primitives
    # ------------------------------------------------------------------
    def site_lock(self, site: str) -> asyncio.Lock:
        lock = self._site_locks.get(site)
        if lock is None:
            lock = self._site_locks[site] = asyncio.Lock()
        return lock

    def current_route(self, site: str) -> Route:
        route = self._routes.get(site)
        if route is None:
            raise UnknownSiteError(site)
        return route

    def flip_route(self, site: str, new_config: SiteConfig) -> Route:
        """Atomically point ``site`` at a new backend and persist the config.

        Called by the migration while holding the site's write lock.  The
        new routing table is persisted first (a reload at any moment stays
        consistent), then swapped in with a single assignment: requests
        that already resolved the old route finish on the old backend and
        every later request uses the new one.
        """
        old_route = self.current_route(site)
        new_routes = dict(self._routes)
        new_routes[site] = Route(site, new_config)
        self._persist_routes(new_routes)
        self._routes = new_routes
        logger.info("site %s re-routed to %s", site, new_config.servers)
        return old_route

    # ------------------------------------------------------------------
    # data plane
    # ------------------------------------------------------------------
    async def get(self, site: str, bucket: str, key: str) -> bytes:
        route = self.current_route(site)
        route.in_flight += 1
        try:
            kv = await self._pool.kv(route.config.servers, route.config.physical_bucket(bucket))
            try:
                entry = await kv.get(key)
            except nats.js.errors.KeyNotFoundError:
                raise CalibrationNotFoundError(site, bucket, key) from None
            return entry.value
        finally:
            route.in_flight -= 1

    async def put(self, site: str, bucket: str, key: str, value: bytes) -> Change:
        async with self.site_lock(site):
            route = self.current_route(site)
            route.in_flight += 1
            try:
                kv = await self._pool.kv(route.config.servers, route.config.physical_bucket(bucket))
                await kv.put(key, value)
            finally:
                route.in_flight -= 1
            return self._log.append(site, bucket, key, OP_PUT, value)

    async def delete(self, site: str, bucket: str, key: str) -> Change:
        async with self.site_lock(site):
            route = self.current_route(site)
            route.in_flight += 1
            try:
                kv = await self._pool.kv(route.config.servers, route.config.physical_bucket(bucket))
                try:
                    await kv.get(key)
                except nats.js.errors.KeyNotFoundError:
                    raise CalibrationNotFoundError(site, bucket, key) from None
                await kv.delete(key)
            finally:
                route.in_flight -= 1
            return self._log.append(site, bucket, key, OP_DEL, None)

    # ------------------------------------------------------------------
    # change feed
    # ------------------------------------------------------------------
    async def cursor_now(self, site: str) -> str:
        """A cursor that tracks this site starting from the current position."""
        async with self.site_lock(site):
            self.current_route(site)
            return format_cursor(site, self._log.last_seq(site))

    async def changes(self, site: str, cursor: str, limit: int, wait: float) -> tuple[list[Change], str]:
        cursor_site, after_seq = parse_cursor(cursor)
        if cursor_site != site:
            raise BadCursorError(f"cursor {cursor!r} does not belong to site {site!r}")
        self.current_route(site)
        if wait > 0:
            found = await self._log.wait_after(site, after_seq, limit, wait)
        else:
            found = self._log.entries_after(site, after_seq, limit)
        latest = found[-1].cursor if found else cursor
        return found, latest

    # ------------------------------------------------------------------
    # migrations
    # ------------------------------------------------------------------
    def start_migration(self, site: str, target_servers: Optional[list[str]] = None) -> "Migration":
        from .migration import Migration

        route = self.current_route(site)
        for migration in self._migrations.values():
            if migration.active:
                raise MigrationConflictError(f"migration for site {migration.site!r} is already in progress")
        previous = self._migrations.get(site)
        if previous is not None and previous.state == "completed":
            raise MigrationStateError(f"site {site!r} has already been migrated")
        target = tuple(target_servers) if target_servers else self._migration_target
        if not target:
            raise MigrationStateError("no migration target servers configured")
        if target == route.config.servers:
            raise MigrationStateError(f"site {site!r} already routes to the migration target")
        migration = Migration(self, site, route, target)
        self._migrations[site] = migration
        migration.start()
        return migration

    def migration_status(self, site: str) -> "Migration":
        migration = self._migrations.get(site)
        if migration is None:
            raise MigrationStateError(f"no migration has been started for site {site!r}")
        return migration

    def migrations_view(self) -> list[dict]:
        return [m.status() for _, m in sorted(self._migrations.items())]
