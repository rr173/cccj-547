"""Real on-disk space accounting for a workspace root.

The acceptance budget is about *allocated* disk on Linux (``st_blocks``, which
counts the 512-byte blocks actually consumed), not apparent file sizes.  The
count deliberately includes:

* every persistent file/directory under the workspace root (blobs, manifests,
  session/pin records, current pointer, lock file and anything left in
  ``tmp/``);
* files that have been unlinked but are still held open by a workspace process
  (``/proc/<pid>/fd`` symlinks ending in ``(deleted)``).

The initial import *source* lives outside the workspace root and is therefore
never counted here, as required.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Iterable

BLOCK = 512


def allocated_tree_bytes(root: str | os.PathLike[str]) -> int:
    """Sum ``st_blocks * 512`` for every directory and file under ``root``.

    ``os.walk`` yields the root itself as the first ``dirpath``, so directory
    blocks (including the root directory) are counted exactly once here.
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


def deleted_open_bytes(root: str | os.PathLike[str], pids: Iterable[int] = ()) -> int:
    """Allocated bytes of deleted files under ``root`` still open by ``pids``."""
    root_s = os.path.abspath(os.fspath(root))
    total = 0
    for pid in pids:
        fd_dir = Path(f"/proc/{pid}/fd")
        try:
            entries = list(os.listdir(fd_dir))
        except (FileNotFoundError, PermissionError, ProcessLookupError):
            continue
        for fd_name in entries:
            link = fd_dir / fd_name
            try:
                target = os.readlink(link)
            except OSError:
                continue
            if "(deleted)" not in target:
                continue
            # Strip the " (deleted)" suffix and require the inode to belong to
            # this workspace tree.
            real = target[: -len(" (deleted)")] if target.endswith(" (deleted)") else target
            if not (real == root_s or real.startswith(root_s + os.sep)):
                continue
            try:
                st = os.stat(link)  # follow the fd to the open inode
            except OSError:
                continue
            total += st.st_blocks * BLOCK
    return total


def disk_report(root: str | os.PathLike[str], pids: Iterable[int] = ()) -> dict[str, int]:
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
