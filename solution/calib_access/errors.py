"""Error types used across the access layer."""


class AccessError(Exception):
    """Base class for access-layer errors."""


class UnknownSiteError(AccessError):
    """The requested site is not present in the routing configuration."""

    def __init__(self, site: str):
        super().__init__(f"unknown site: {site!r}")
        self.site = site


class CalibrationNotFoundError(AccessError):
    """The requested probe key has no calibration value (never written or deleted)."""

    def __init__(self, site: str, bucket: str, key: str):
        super().__init__(f"no calibration value for {site}/{bucket}/{key}")
        self.site = site
        self.bucket = bucket
        self.key = key


class BadCursorError(AccessError):
    """A change-feed cursor is malformed or belongs to another site."""


class MigrationConflictError(AccessError):
    """A migration is already in progress."""


class MigrationStateError(AccessError):
    """The requested migration operation is not valid in the current state."""


class ConfigError(AccessError):
    """The routing configuration is invalid."""
