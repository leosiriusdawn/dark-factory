"""The one lock that says which process owns a project: its orchestrator, or an operator's command while that is stopped.

It is a ``flock``, so it ends with its process however that ends.
"""

from __future__ import annotations

import fcntl
import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import IO

from shared.project_layout import orchestrator_data_dir

__all__ = ['ProjectLocked', 'acquire_project_lock', 'hold_project_lock', 'project_lock_path']


class ProjectLocked(Exception):
    """Another process owns the project."""

    def __init__(self, holder: str, path: Path) -> None:
        super().__init__(f'{path} is held by: {holder}')
        self.holder = holder
        """What the holder wrote about itself."""
        self.path = path


def project_lock_path(project_root: Path) -> Path:
    return orchestrator_data_dir(project_root) / 'orchestrator.lock'


def acquire_project_lock(project_root: Path) -> IO[str]:
    """Take the lock, which lasts until the returned file is closed or collected; ``ProjectLocked`` when it is taken."""
    path = project_lock_path(project_root)
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_file = _open_keeping_holder(path)
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock_file.seek(0)
        holder = lock_file.read().strip() or '(unknown)'
        lock_file.close()
        raise ProjectLocked(holder, path) from None
    lock_file.truncate(0)
    lock_file.write(f'PID {os.getpid()} started {datetime.now(UTC).isoformat()}')
    lock_file.flush()
    return lock_file


def _open_keeping_holder(path: Path) -> IO[str]:
    """The lock file opened to append, because opening it to write would wipe the line of a holder."""
    return open(path, 'a+')


@contextmanager
def hold_project_lock(project_root: Path) -> Iterator[None]:
    """Own the project for the length of the block; raises ``ProjectLocked`` when another process does."""
    with acquire_project_lock(project_root):
        yield
