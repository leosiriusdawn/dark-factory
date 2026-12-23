"""The orchestrator's own open-file soft limit (RLIMIT_NOFILE).

systemd starts user services with a soft limit of 1024, kept low for
programs that still use select(), and a much larger hard limit. On
2026-10-04 an orchestrator's dispatch burst (agent stdio pipes, verify
spawns, MCP sockets) exhausted those 1024 fds (task 6329). A program that
needs more is expected to raise its own soft limit, and `orchestrator run`
does that at startup with raise_open_file_soft_limit.
"""

from __future__ import annotations

import logging
import resource
from dataclasses import dataclass

logger = logging.getLogger(__name__)

OPEN_FILE_SOFT_LIMIT_TARGET = 65536


@dataclass(frozen=True)
class OpenFileLimit:
    soft: int
    hard: int


def soft_limit_to_raise_to(soft: int, hard: int, target: int) -> int | None:
    """The soft limit to set, or None to leave it alone.

    Never lowers the soft limit, and never sets it past the hard one.
    RLIM_INFINITY (-1 in CPython on Linux) is unlimited, not small.
    """
    if soft == resource.RLIM_INFINITY:
        return None
    ceiling = target if hard == resource.RLIM_INFINITY else min(target, hard)
    return ceiling if soft < ceiling else None


def current_open_file_limit() -> OpenFileLimit:
    """The limit in effect; reading it needs no fd, so it works at EMFILE."""
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    return OpenFileLimit(soft, hard)


def raise_open_file_soft_limit(target: int = OPEN_FILE_SOFT_LIMIT_TARGET) -> OpenFileLimit:
    """Raise the soft limit toward *target* and return the limit now in effect.

    An OSError or ValueError from setrlimit propagates to the caller.
    """
    before = current_open_file_limit()
    new_soft = soft_limit_to_raise_to(before.soft, before.hard, target)
    if new_soft is None:
        logger.debug(
            'open-file soft limit (RLIMIT_NOFILE) left at %d (hard %d)', before.soft, before.hard,
        )
        return before
    resource.setrlimit(resource.RLIMIT_NOFILE, (new_soft, before.hard))
    after = current_open_file_limit()
    logger.info(
        'raised the open-file soft limit (RLIMIT_NOFILE) from %d to %d (hard %d)',
        before.soft, after.soft, after.hard,
    )
    return after
