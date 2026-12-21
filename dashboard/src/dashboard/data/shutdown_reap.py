"""The shutdown reap's one mechanism: cancel tasks and wait, within a bound, for them to end.

Shared by the two lifespan-teardown reaps, ``mcp_client.py::cancel_inflight_exchanges``
and ``mcp_fanout.py::TTLCache.cancel_live_bypasses``. Imports nothing
first-party, so both can import it downward.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from typing import Any

logger = logging.getLogger(__name__)

# How long the reap waits for a cancelled task to actually unwind.
#
# Cancellation is a REQUEST: a task whose cleanup awaits — a `finally` that
# flushes, a shielded section, an anyio cancel scope exiting in the wrong task
# — can take arbitrarily long, or never finish at all. Unbounded, that hangs
# `dashboard.app.lifespan`'s teardown, so the wait degrades to a leak plus a
# journal line naming the tasks. 5s is generous against what the reap actually
# waits for — a cancelled httpx request unwinds in milliseconds — while staying
# far below any sensible process-shutdown patience (systemd's stock
# TimeoutStopSec is 90s). Read at call time, so a test can patch it.
REAP_UNWIND_TIMEOUT_SECONDS = 5.0


async def cancel_and_await(tasks: Mapping[asyncio.Task[Any], str], what: str) -> int:
    """Cancel *tasks* and wait for them to end, within ``REAP_UNWIND_TIMEOUT_SECONDS``.

    The shutdown reap's one mechanism, keyed by each task's label for the
    WARNING. Every outcome is consumed, since nobody awaits a reaped task. A task
    still unwinding at the bound is abandoned, named in one WARNING, and not
    counted: returns how many actually ended.
    """
    for task in tasks:
        task.cancel()
    if not tasks:  # asyncio.wait rejects an empty set
        return 0
    ended, abandoned = await asyncio.wait(tasks, timeout=REAP_UNWIND_TIMEOUT_SECONDS)
    for task in ended:
        if not task.cancelled():
            task.exception()
    if abandoned:
        logger.warning(
            '%d %s did not unwind within %.1fs and are abandoned (%s); '
            'shutdown continues without them',
            len(abandoned),
            what,
            REAP_UNWIND_TIMEOUT_SECONDS,
            ', '.join(sorted({tasks[task] for task in abandoned})),
        )
    return len(ended)
