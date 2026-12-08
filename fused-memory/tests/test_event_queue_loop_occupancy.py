"""The event-loop thread's occupancy by EventQueue's journal and replay I/O.

The loop serves every MCP request, so a blocking write or a blocking replay on
it stalls them all (INV-8). These tests pin that the queue's durable journal
work and its dead-letter replay never run on the loop thread.
"""

from __future__ import annotations

import asyncio

import pytest
from _dead_letter_helpers import (
    journaled_events,
    make_event,
    parked_queue,
    seed_dead_letters,
)

from fused_memory.models.reconciliation import ReconciliationEvent

pytestmark = pytest.mark.medium


# ── Replay runs off the loop only (B14b) ───────────────────────────────────


@pytest.mark.asyncio
async def test_replay_on_the_event_loop_raises_and_replays_nothing(tmp_path):
    dl = tmp_path / 'dl.jsonl'
    ej = tmp_path / 'ej.db'
    async with parked_queue(dl, ej) as q:
        seed_dead_letters(dl, [make_event() for _ in range(3)])

        with pytest.raises(RuntimeError, match='asyncio.to_thread'):
            q.replay_dead_letters()

        assert len(dl.read_text().strip().splitlines()) == 3
        assert list(tmp_path.glob('*.replaying')) == []
        assert journaled_events(ej) == {}


@pytest.mark.asyncio
async def test_replay_off_the_loop_enqueues_each_dead_lettered_event(tmp_path):
    dl = tmp_path / 'dl.jsonl'
    ej = tmp_path / 'ej.db'
    pushed: list[ReconciliationEvent] = []
    seeded = [make_event() for _ in range(3)]
    async with parked_queue(dl, ej, pushed=pushed) as q:
        seed_dead_letters(dl, seeded)

        counts = await asyncio.to_thread(q.replay_dead_letters)

        assert counts == {'replayed': 3, 'failed': 0}
        assert journaled_events(ej) == {e.id: e for e in seeded}

    assert [e.id for e in pushed] == [e.id for e in seeded]
