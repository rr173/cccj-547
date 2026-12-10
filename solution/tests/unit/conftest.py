"""Shared fixtures: in-memory fake of the nats-py KV surface used by the access layer."""

from __future__ import annotations

import pathlib
import sys
from types import SimpleNamespace

import pytest

SOLUTION_DIR = pathlib.Path(__file__).resolve().parents[2]
REPO_ROOT = SOLUTION_DIR.parent
for path in (str(SOLUTION_DIR), str(REPO_ROOT / "nats" / "src")):
    if path not in sys.path:
        sys.path.insert(0, path)

import nats.js.errors  # noqa: E402
from calib_access.changelog import ChangeLog  # noqa: E402
from calib_access.router import Router  # noqa: E402


class FakeKV:
    """In-memory stand-in for nats.js.kv.KeyValue (get/put/delete/keys)."""

    def __init__(self) -> None:
        self.store: dict[str, bytes] = {}
        self.revision = 0

    async def get(self, key: str):
        if key not in self.store:
            raise nats.js.errors.KeyNotFoundError()
        return SimpleNamespace(key=key, value=self.store[key], revision=self.revision)

    async def put(self, key: str, value: bytes) -> int:
        self.store[key] = bytes(value)
        self.revision += 1
        return self.revision

    async def delete(self, key: str) -> bool:
        self.store.pop(key, None)
        self.revision += 1
        return True

    async def keys(self):
        if not self.store:
            raise nats.js.errors.NoKeysError()
        return list(self.store.keys())


class FakePool:
    """Maps (servers, bucket) to independent FakeKV instances, like BackendPool."""

    def __init__(self) -> None:
        self.kvs: dict[tuple[tuple[str, ...], str], FakeKV] = {}

    async def kv(self, servers, bucket: str) -> FakeKV:
        key = (tuple(sorted(servers)), bucket)
        return self.kvs.setdefault(key, FakeKV())

    def backend(self, servers, bucket: str) -> FakeKV:
        return self.kvs[(tuple(sorted(servers)), bucket)]

    async def close(self) -> None:
        pass


SRC = ("nats://source:4222",)
DST = ("nats://target:4222",)


def write_config(path, sites, target=None):
    import json

    cfg = {"sites": sites}
    if target:
        cfg["migration"] = {"target_servers": list(target)}
    path.write_text(json.dumps(cfg))
    return str(path)


@pytest.fixture
def two_site_config(tmp_path):
    sites = {
        "site-a": {"servers": list(SRC), "buckets": {"calib": "calib"}},
        "site-b": {"servers": list(DST), "buckets": {"calib": "calib"}},
    }
    return write_config(tmp_path / "routing.json", sites, target=DST)


@pytest.fixture
def router(two_site_config):
    return Router(two_site_config, FakePool(), ChangeLog())
