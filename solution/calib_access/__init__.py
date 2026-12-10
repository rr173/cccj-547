"""Calibration-value access layer with online storage takeover.

A single in-service access instance fronts one or more JetStream backends
and gives callers a site-scoped calibration API (read / write / delete /
change-feed) on top of nats-py KV.  It supports migrating one site's data
to another JetStream instance online, while keeping every confirmed change
visible to the alarm-analysis side through stable, migration-proof cursors.
"""

__version__ = "0.1.0"
