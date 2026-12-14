"""Which processes the kernel lists as blocked in flock(2) on a given file.

The kernel lists every blocked flock request in ``/proc/locks``, as a row
``<id>: -> FLOCK <mode> <access> <pid> <maj:min:inode> ...`` under the row of
the lock it waits on. Reading those rows lets a test wait for a real "a process
is queued on this lock" condition instead of sleeping and hoping.
"""

from __future__ import annotations

from pathlib import Path


def flock_waiter_pids(inode: int) -> list[int]:
    """The pids of every process blocked in flock on the file with *inode*.

    Only blocked waiters (``->`` rows) are returned, never the holder. A row's
    device is the superblock's, which can differ from st_dev, so only the
    inode is matched.
    """
    file_id_suffix = f':{inode}'
    pids: list[int] = []
    for line in Path('/proc/locks').read_text().splitlines():
        match line.split():
            case [_, '->', 'FLOCK', _, _, pid, file_id, *_] if file_id.endswith(file_id_suffix):
                pids.append(int(pid))
    return pids
