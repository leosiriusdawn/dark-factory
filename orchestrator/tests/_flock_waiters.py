"""Whether a given process's child is blocked in flock(2) on a given file.

The kernel lists every blocked flock request in ``/proc/locks``, as a row
``<id>: -> FLOCK <mode> <access> <pid> <maj:min:inode> ...`` under the row of
the lock it waits on. Reading those rows lets a test wait for a real "a process
is queued on this lock" condition instead of sleeping and hoping.
"""

from __future__ import annotations

from pathlib import Path

from shared.proc_group import read_stat_fields


def a_child_flock_waits_on(parent: int, inode: int) -> bool:
    """Whether a child of *parent* is blocked in flock on the file with *inode*.

    Only blocked waiters (``->`` rows) count, never the holder. A row's device
    is the superblock's, which can differ from st_dev, so only the inode is
    matched; inode numbers repeat across filesystems, so the parent keeps
    another process's waiter on another file from matching.
    """
    file_id_suffix = f':{inode}'
    for line in Path('/proc/locks').read_text().splitlines():
        match line.split():
            case [_, '->', 'FLOCK', _, _, pid, file_id, *_] if file_id.endswith(file_id_suffix):
                waiter = read_stat_fields(Path('/proc', pid), skip_malformed=True)
                if waiter is not None and waiter.ppid == parent:
                    return True
    return False
