"""Real Linux disk-allocation accounting for the queue directory.

The 12 MiB acceptance bound is about *allocated* disk (``st_blocks * 512``),
not apparent file sizes.  The measurement deliberately includes:

* every directory and file under the queue root (WAL segments, content-addressed
  blobs, handover snapshots, lock file and anything left in ``tmp/``);
* temp files -- these live inside ``<root>/tmp`` and are therefore counted by
  the tree walk;
* files that have been unlinked but are still held open by a queue process
  (``/proc/<pid>/fd`` symlinks ending in ``(deleted)`` whose target is inside
  the queue root).

This is the same rigorous accounting used by the sibling release-workspace
acceptance.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Iterable

BLOCK = 512


def allocated_tree_bytes(root: str | os.PathLike[str]) -> int:
    """Sum ``st_blocks * 512`` for every directory and file under ``root``.

    ``os.walk`` yields the root itself as the first ``dirpath``, so directory
    blocks (including the root directory) are counted exactly once.
    """
    root = Path(root)
    total = 0
    found = False
    for dirpath, _dirnames, filenames in os.walk(root):
        found = True
        try:
            total += os.lstat(dirpath).st_blocks * BLOCK
        except FileNotFoundError:
            continue
        for name in filenames:
            path = os.path.join(dirpath, name)
            try:
                total += os.lstat(path).st_blocks * BLOCK
            except FileNotFoundError:
                # Unlinked between walk and stat; the open-fd scan catches it.
                continue
    return total if found else 0


def count_files(root: str | os.PathLike[str]) -> int:
    root = Path(root)
    n = 0
    for _dirpath, _dirnames, filenames in os.walk(root):
        n += len(filenames)
    return n


def _deleted_open_for_pid(root_s: str, pid: int) -> int:
    fd_dir = Path(f"/proc/{pid}/fd")
    try:
        entries = list(os.listdir(fd_dir))
    except (FileNotFoundError, PermissionError, ProcessLookupError):
        return 0
    total = 0
    for fd_name in entries:
        link = fd_dir / fd_name
        try:
            target = os.readlink(link)
        except OSError:
            continue
        if "(deleted)" not in target:
            continue
        real = target[: -len(" (deleted)")] if target.endswith(" (deleted)") else target
        if not (real == root_s or real.startswith(root_s + os.sep)):
            continue
        try:
            st = os.stat(link)  # follow the fd to the open inode
        except OSError:
            continue
        total += st.st_blocks * BLOCK
    return total


def deleted_open_bytes(root: str | os.PathLike[str], pids: Iterable[int] = ()) -> int:
    """Allocated bytes of deleted files under ``root`` still open by ``pids``."""
    root_s = os.path.abspath(os.fspath(root))
    return sum(_deleted_open_for_pid(root_s, pid) for pid in pids)


def deleted_open_bytes_all(root: str | os.PathLike[str]) -> int:
    """Scan every visible process for deleted open files belonging to ``root``."""
    root_s = os.path.abspath(os.fspath(root))
    total = 0
    try:
        pids = [int(p) for p in os.listdir("/proc") if p.isdigit()]
    except OSError:
        return 0
    for pid in pids:
        total += _deleted_open_for_pid(root_s, pid)
    return total


def disk_report(root: str | os.PathLike[str], pids: Iterable[int] = ()) -> dict:
    root = Path(root)
    persistent = allocated_tree_bytes(root)
    deleted_open = deleted_open_bytes(root, pids)
    return {
        "root": str(root),
        "allocated_bytes": persistent,
        "file_count": count_files(root),
        "deleted_open_bytes": deleted_open,
        "total_allocated_bytes": persistent + deleted_open,
    }


def mib(n_bytes: int) -> float:
    return round(n_bytes / (1024 * 1024), 4)
