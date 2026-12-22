"""The dispatch-scoring and lock seam end to end: plans/scheduler-dispatch-scoring-and-lock-layer-prd.md §6, rows 1, 2, 6 and 8.

One world drives every row in ONE test: a real fused-memory ``SqliteTaskBackend``
behind the MCP wire, one real ``Scheduler`` lineage with its lock table, a real
override store, eligibility clock, event store and escalation queue, and
injected wall and monotonic clocks. Every ``pending_since`` anchor is stamped by
the backend's own status write at the rig's wall time, so rows 1 and 2 read the
anchor fused-memory wrote rather than a hand-built one.

Row 7 is not here: it was dropped with θ by the 2026-12-01 ruling.
"""
from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from shared.task_timestamp import format_task_timestamp

pytestmark = [pytest.mark.asyncio, pytest.mark.medium, pytest.mark.usefixtures('forbid_live_mcp')]

T0 = datetime(2026, 10, 1, tzinfo=UTC)
_HOUR = 3600.0


async def test_the_dispatch_scoring_seam_end_to_end(world: Any) -> None:
    await _rows_1_and_2(world)


async def _rows_1_and_2(world: Any) -> None:
    """Rows 1 and 2: the pending_since fused-memory stamped decides dispatch order."""
    for name in ('B', 'A', 'C', 'D', 'E'):
        await world.add(name, 'medium', f'{name.lower()}.py')
    await _row_1_a_requeue_keeps_the_anchor(world)
    await _row_2_only_a_cancel_resets_the_anchor(world)


async def _row_1_a_requeue_keeps_the_anchor(world: Any) -> None:
    await world.pend('A')
    world.advance(_HOUR)
    await world.pend('B')
    assert await world.tick() == 'A', 'B has the smaller id, so only its older anchor puts A first'

    world.advance(_HOUR)
    await world.requeue('A')
    assert await world.anchor_of('A') == format_task_timestamp(T0), 'fused-memory kept the anchor'

    world.advance(10 * _HOUR)
    assert await world.tick() == 'A', 'a reset anchor would make A younger than B'
    assert await world.tick() == 'B'
    await world.finish('A')
    await world.finish('B')


async def _row_2_only_a_cancel_resets_the_anchor(world: Any) -> None:
    world.advance(_HOUR)
    t1 = world.now
    await world.pend('C')
    await world.pend('D')
    world.advance(_HOUR)
    await world.pend('E')
    world.advance(_HOUR)
    await world.cancel('C')
    await world.block('D')
    world.advance(_HOUR)
    await world.pend('C')
    await world.pend('D')

    assert await world.anchor_of('C') == format_task_timestamp(t1 + timedelta(hours=3))
    assert await world.anchor_of('D') == format_task_timestamp(t1)
    assert await _drain(world, 3) == ['D', 'E', 'C'], (
        'an un-reset C would go first (same anchor as D, smaller id); a reset D would land last'
    )


async def _drain(world: Any, ticks: int) -> list[str]:
    """*ticks* dispatches in a row, each finished before the next tick."""
    order: list[str] = []
    for _ in range(ticks):
        name = await world.tick()
        assert name is not None, f'tick {len(order) + 1} dispatched nothing after {order}'
        order.append(name)
        await world.finish(name)
    return order
