"""The files of /proc and /sys, which the kernel makes up when they are read, and what of their
content a recording stores.

Their inodes live in memory only, and an inode's change time is when the kernel made it, at the first
look since it was last dropped: it says nothing about when the content changed. Three of the files mix
what the machine is with what it is doing right now, and only the first can hold from one run to the
next. A8.4 of plans/verify-result-cache-prd-a8-recorded-runs.md gives the reasons.
"""
from __future__ import annotations

import re
from typing import Final

_MOUNTS: Final = ('/proc', '/sys')
_CPUINFO: Final = '/proc/cpuinfo'
_MEMINFO: Final = re.compile(r'/proc/meminfo|/sys/devices/system/node/node\d+/meminfo')
#: The lines of cpuinfo that follow the processor's speed: now, and as measured at the last boot.
_SPEED: Final = re.compile(rb'(?:cpu MHz|bogomips)\s*:')
#: The lines of a meminfo that say how much there is, rather than how much is in use.
_SIZE: Final = re.compile(rb'(?:Node \d+ )?(?:\w+Total|Hugepagesize):')


def is_kernel_file(path: str) -> bool:
    """Whether the absolute *path*, its symlinks resolved, is /proc, /sys or beneath one of them."""
    return any(path == mount or path.startswith(f'{mount}/') for mount in _MOUNTS)


def what_lasts(path: str, content: bytes) -> bytes:
    """The part of the kernel file *path*'s *content* that describes the machine. A line of cpuinfo
    is left out by name, so an unlisted one costs replays and never hides an input; in a meminfo most
    lines move, so there the lines that stay are named."""
    if path == _CPUINFO:
        return b''.join(line for line in content.splitlines(keepends=True) if not _SPEED.match(line))
    if _MEMINFO.fullmatch(path):
        return b''.join(line for line in content.splitlines(keepends=True) if _SIZE.match(line))
    return content
