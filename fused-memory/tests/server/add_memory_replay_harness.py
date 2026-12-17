"""The add_memory replay harness shared by the replay unit suite and the tool-level idempotency suite.

* :func:`open_journal` opens a real ``WriteJournal`` on a test directory and closes it.
* :func:`patient_replay` builds an ``AddMemoryReplay`` whose response deadline never
  expires. A suite that does not test the deadline must not inherit the stock 30 s
  one, or a stalled host turns a replayed ack into an unresolved one.

A plain module rather than a conftest fixture, for the reasons
``tests/reconciliation/consolidator_fixtures.py`` records.
"""

from __future__ import annotations

import math
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path

from fused_memory.server.add_memory_replay import AddMemoryReplay
from fused_memory.services.write_journal import WriteJournal

ONE_HOUR = timedelta(hours=1)
NO_DEADLINE = math.inf


@asynccontextmanager
async def open_journal(path: Path) -> AsyncIterator[WriteJournal]:
    journal = WriteJournal(path)
    await journal.initialize()
    try:
        yield journal
    finally:
        await journal.close()


def patient_replay(journal: WriteJournal | None) -> AddMemoryReplay:
    """A one-hour replay window and no response deadline."""
    return AddMemoryReplay(journal, window=ONE_HOUR, deadline_seconds=NO_DEADLINE)
