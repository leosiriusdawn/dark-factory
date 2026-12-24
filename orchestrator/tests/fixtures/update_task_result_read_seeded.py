"""Seeds test_update_task_result_never_read.py: two reads of an update_task result, one bare await."""
from __future__ import annotations

import asyncio


async def reads_the_result(scheduler) -> None:
    if not await scheduler.update_task('1', {'k': 'v'}, metadata_mode='merge'):
        return


async def gathers_the_result(scheduler) -> None:
    await asyncio.gather(scheduler.update_task('1', {'k': 'v'}, metadata_mode='merge'))


async def awaits_as_a_statement(scheduler) -> None:
    await scheduler.update_task('1', {'k': 'v'}, metadata_mode='merge')
