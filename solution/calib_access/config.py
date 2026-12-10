"""Routing configuration: load, validate and persist.

The routing config maps each site to the JetStream instance(s) that
currently carry its calibration values, plus a per-site mapping from the
logical bucket names used by callers to the physical KV buckets used on
the backend.  Two sites may therefore share one JetStream instance (and
even identical logical bucket names and keys) without their values ever
mixing: each site keeps its own physical bucket.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from typing import Optional

from .errors import ConfigError

BUCKET_RE = re.compile(r"^[a-zA-Z0-9_-]+$")
SITE_RE = re.compile(r"^[a-zA-Z0-9_-]+$")


@dataclass(frozen=True)
class SiteConfig:
    servers: tuple[str, ...]
    # logical bucket name (used by callers) -> physical bucket name (backend)
    buckets: dict[str, str]

    def physical_bucket(self, logical: str) -> str:
        return self.buckets.get(logical, logical)


@dataclass(frozen=True)
class RoutingConfig:
    sites: dict[str, SiteConfig]
    migration_target_servers: Optional[tuple[str, ...]] = None


def _validate_site(site: str, raw: object) -> SiteConfig:
    if not SITE_RE.match(site):
        raise ConfigError(f"invalid site name: {site!r}")
    if not isinstance(raw, dict):
        raise ConfigError(f"site {site!r}: entry must be an object")
    servers = raw.get("servers")
    if not isinstance(servers, list) or not servers or not all(isinstance(s, str) and s for s in servers):
        raise ConfigError(f"site {site!r}: 'servers' must be a non-empty list of URLs")
    buckets = raw.get("buckets", {})
    if not isinstance(buckets, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in buckets.items()):
        raise ConfigError(f"site {site!r}: 'buckets' must be an object mapping logical to physical names")
    for logical, physical in buckets.items():
        if not BUCKET_RE.match(logical):
            raise ConfigError(f"site {site!r}: invalid logical bucket name {logical!r}")
        if not BUCKET_RE.match(physical):
            raise ConfigError(f"site {site!r}: invalid physical bucket name {physical!r}")
    return SiteConfig(servers=tuple(servers), buckets=dict(buckets))


def config_from_dict(raw: object) -> RoutingConfig:
    if not isinstance(raw, dict):
        raise ConfigError("routing config must be a JSON object")
    raw_sites = raw.get("sites")
    if not isinstance(raw_sites, dict) or not raw_sites:
        raise ConfigError("routing config needs a non-empty 'sites' object")
    sites = {site: _validate_site(site, entry) for site, entry in raw_sites.items()}
    target = None
    migration = raw.get("migration")
    if migration is not None:
        if not isinstance(migration, dict):
            raise ConfigError("'migration' must be an object")
        target = migration.get("target_servers")
        if target is not None and (
            not isinstance(target, list) or not target or not all(isinstance(s, str) and s for s in target)
        ):
            raise ConfigError("'migration.target_servers' must be a non-empty list of URLs")
        target = tuple(target) if target else None
    return RoutingConfig(sites=sites, migration_target_servers=target)


def config_to_dict(config: RoutingConfig) -> dict:
    out: dict = {
        "sites": {
            site: {"servers": list(sc.servers), "buckets": dict(sc.buckets)} for site, sc in config.sites.items()
        }
    }
    if config.migration_target_servers:
        out["migration"] = {"target_servers": list(config.migration_target_servers)}
    return out


def load_config(path: str) -> RoutingConfig:
    with open(path, "r", encoding="utf-8") as fh:
        raw = json.load(fh)
    return config_from_dict(raw)


def dump_config(config: RoutingConfig, path: str) -> None:
    """Persist the routing config atomically (write temp file, then replace)."""
    tmp_path = f"{path}.tmp.{os.getpid()}"
    with open(tmp_path, "w", encoding="utf-8") as fh:
        json.dump(config_to_dict(config), fh, indent=2, sort_keys=True)
        fh.write("\n")
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_path, path)
