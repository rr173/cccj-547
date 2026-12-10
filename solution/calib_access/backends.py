"""NATS/JetStream backend connections and KV handles (built on nats-py).

One pooled NATS connection per distinct server set, one KV handle per
(server set, physical bucket).  Buckets are created lazily on first use so
that both pre-existing buckets (created out of band on either instance)
and migration target buckets work without extra provisioning.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Iterable

import nats.js.errors

import nats

logger = logging.getLogger(__name__)


class BackendPool:
    def __init__(self) -> None:
        self._connections: dict[tuple[str, ...], nats.NATS] = {}
        self._kvs: dict[tuple[tuple[str, ...], str], nats.js.kv.KeyValue] = {}
        self._lock = asyncio.Lock()

    @staticmethod
    def _servers_key(servers: Iterable[str]) -> tuple[str, ...]:
        return tuple(sorted(servers))

    async def _connection_locked(self, servers: Iterable[str]) -> nats.NATS:
        key = self._servers_key(servers)
        nc = self._connections.get(key)
        if nc is not None and nc.is_connected:
            return nc

        async def _error_cb(exc: Exception) -> None:
            logger.warning("nats error on %s: %s", key, exc)

        async def _disconnected_cb() -> None:
            logger.warning("nats disconnected: %s", key)

        async def _reconnected_cb() -> None:
            logger.info("nats reconnected: %s", key)

        nc = await nats.connect(
            list(key),
            connect_timeout=5,
            reconnect_time_wait=0.5,
            max_reconnect_attempts=20,
            error_cb=_error_cb,
            disconnected_cb=_disconnected_cb,
            reconnected_cb=_reconnected_cb,
        )
        self._connections[key] = nc
        logger.info("connected to nats: %s", key)
        return nc

    async def kv(self, servers: Iterable[str], bucket: str) -> nats.js.kv.KeyValue:
        key = (self._servers_key(servers), bucket)
        async with self._lock:
            kv = self._kvs.get(key)
            if kv is not None:
                return kv
            nc = await self._connection_locked(key[0])
            js = nc.jetstream()
            try:
                kv = await js.key_value(bucket)
            except nats.js.errors.BucketNotFoundError:
                try:
                    kv = await js.create_key_value(bucket=bucket)
                    logger.info("created KV bucket %s on %s", bucket, key[0])
                except nats.js.errors.BadRequestError:
                    # Lost a create race; bind to the existing bucket.
                    kv = await js.key_value(bucket)
            self._kvs[key] = kv
            return kv

    async def close(self) -> None:
        async with self._lock:
            conns = list(self._connections.values())
            self._connections.clear()
            self._kvs.clear()
        for nc in conns:
            try:
                await nc.close()
            except Exception:  # noqa: BLE001 - best effort shutdown
                logger.exception("error closing nats connection")
