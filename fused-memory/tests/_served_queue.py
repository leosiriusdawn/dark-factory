"""Queue folders and queue doubles a server has served, for tests that open a FULL maintenance service.

A FULL opening of ``fused_memory.maintenance._utils.maintenance_stores`` refuses
a queue folder no server has ever started
(plans/fm-cross-process-identity-exclusion-prd.md ζ). :func:`serve_queue_folder`
serves a real folder the way a server does. :class:`QueueServedAs` and
:func:`served_queue` stand in for a service double's ``durable_queue``.
"""

from __future__ import annotations

import tempfile
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock

from fused_memory.services.durable_queue import DurableWriteQueue
from fused_memory.services.queue_served_stamp import ServedStamp


async def serve_queue_folder(data_dir: str | Path) -> ServedStamp:
    """Serve *data_dir* as a server does, then close it; return the stamp start() wrote.

    The stamp is written through ``DurableWriteQueue.start()``, so it is the
    very row a server writes. Call it before seeding rows a test wants left
    alone: start() also recovers in_flight rows to pending.
    """
    queue = DurableWriteQueue(data_dir=data_dir, execute_write=AsyncMock())
    await queue.initialize()
    try:
        await queue.start()
        stamp = await queue.served()
    finally:
        await queue.close()
    if stamp is None:
        raise AssertionError(f'DurableWriteQueue.start() left no served stamp in {data_dir}')
    return stamp


class QueueServedAs:
    """A service double's ``durable_queue``, whose ``served()`` answers *stamp*.

    ``QueueServedAs(None)`` is a folder no server has ever started.
    """

    def __init__(self, stamp: ServedStamp | None) -> None:
        self.stamp = stamp

    async def served(self) -> ServedStamp | None:
        return self.stamp


def served_queue() -> QueueServedAs:
    """A ``durable_queue`` double that this process served, now."""
    stamp = ServedStamp.capture(Path(tempfile.gettempdir()), served_at=datetime.now(UTC))
    return QueueServedAs(stamp)
