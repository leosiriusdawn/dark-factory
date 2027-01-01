"""The durable queue defers a group another process holds (task 13036, PRD γ).

A due row of a group whose identity hold another process holds is not
claimed: its worker waits a poll window holding no slot and spending no
attempt.  A write that loses the race at the identity lock
(ForeignHoldDeferred) goes back to the status it was claimed from, attempts
unchanged.  get_stats names the holder.

Part 1 drives DurableWriteQueue with fake gates and no processes.  Part 2
is PRD rows 10-12: a real child process holds the group's host-wide name and
a real MemoryService runs its queue over mocked backends.
"""

from __future__ import annotations

import contextlib
import logging
import os
import signal
import sqlite3
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock

import pytest
from _fastmcp_tool_result import tool_result_dict
from _fm_helpers import mock_memory_backends
from _fm_polling import poll_until
from _identity_hold_children import holding
from _json_event_records import json_event_records
from _parked_queue_fixtures import Exhausted, RecordingParkPolicy
from _queued_write_fixtures import queued
from shared.testing_fake_clock import FakeClock

from fused_memory.backends.identity_holds import Holder, default_namespace, hold_name
from fused_memory.backends.identity_lock import ForeignHoldDeferred
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.server.tools import create_mcp_server
from fused_memory.services.durable_queue import DurableWriteQueue
from fused_memory.services.foreign_hold_deferrals import ForeignHoldGate
from fused_memory.services.memory_service import MemoryService
from fused_memory.services.queued_writes import QueuedWrite

pytestmark = pytest.mark.medium

_CLOCK_START = 1_800_000_000.0
_POLL_S = 0.02
_WINDOW_S = 0.25
_SERVICE_POLL_S = 0.05
_DEFERRALS_LOGGER = 'fused_memory.services.foreign_hold_deferrals'


def _iso(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, tz=UTC).isoformat()


def _queue(tmp_path, execute_write, **overrides) -> DurableWriteQueue:
    kwargs = {
        'data_dir': tmp_path / 'queue',
        'execute_write': execute_write,
        'workers_per_group': 1,
        'semaphore_limit': 1,
        'max_attempts': 3,
        'retry_base_seconds': 0.01,
        'retry_max_delay_seconds': 0.3,
        'write_timeout_seconds': 2.0,
    }
    kwargs.update(overrides)
    return DurableWriteQueue(**kwargs)


def _write(group_id: str) -> QueuedWrite:
    return queued(
        'add_episode', {'content': f'about {group_id}', 'group_id': group_id, 'name': 'ep'},
        group_id=group_id,
    )


def _row(tmp_path, item_id: int) -> dict:
    db_path = tmp_path / 'queue' / 'write_queue.db'
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute('SELECT * FROM write_queue WHERE id = ?', (item_id,)).fetchone()
    assert row is not None
    return dict(row)


def _status_is(tmp_path, item_id: int, status: str):
    return lambda: _row(tmp_path, item_id)['status'] == status


def _episode_rows(tmp_path, group_id: str) -> list[dict]:
    db_path = tmp_path / 'queue' / 'write_queue.db'
    with contextlib.closing(sqlite3.connect(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT * FROM write_queue WHERE group_id = ? AND operation = 'add_episode' "
            'ORDER BY id',
            (group_id,),
        ).fetchall()
    return [dict(row) for row in rows]


def _episodes_completed(tmp_path, group_id: str):
    def completed() -> bool:
        rows = _episode_rows(tmp_path, group_id)
        return bool(rows) and all(row['status'] == 'completed' for row in rows)

    return completed


class _HeldGroups:
    """A dict-backed gate: the groups in ``held`` are held by pid 4242, stopped or not.

    A group in ``gaps`` reads unheld to the claim gate once: a probe landing in a
    gap between two holds.
    """

    def __init__(self, *held: str, state: str = 'S', alarm_after_seconds: float = 1800.0) -> None:
        self.held = set(held)
        self.gaps: set[str] = set()
        self.state = state
        self.alarm_after_seconds = alarm_after_seconds
        self.asked: list[str] = []

    def claim_gate(self, group_id: str) -> bool:
        self.asked.append(group_id)
        if group_id in self.gaps:
            self.gaps.discard(group_id)
            return False
        return group_id in self.held

    def holder_of(self, group_id: str) -> Holder | None:
        return Holder(pid=4242, state=self.state) if group_id in self.held else None

    def gate(self) -> ForeignHoldGate:
        return ForeignHoldGate(
            claim_gate=self.claim_gate,
            holder_of=self.holder_of,
            poll_seconds=_POLL_S,
            alarm_after_seconds=self.alarm_after_seconds,
        )


def _recording_execute(*side_effects: BaseException | None) -> tuple[AsyncMock, list[str]]:
    """execute_write recording each group it ran; it raises *side_effects* in turn, then succeeds."""
    ran: list[str] = []
    pending = list(side_effects)

    async def execute(value: QueuedWrite) -> None:
        ran.append(value.envelope.group_id)
        outcome = pending.pop(0) if pending else None
        if outcome is not None:
            raise outcome

    return AsyncMock(side_effect=execute), ran


def _foreign_hold_open(q: DurableWriteQueue, group_id: str):
    async def stats_with_hold() -> dict | None:
        stats = await q.get_stats(group_id=group_id)
        return stats if stats['foreign_hold'] is not None else None

    return stats_with_hold


class TestClaimGate:
    @pytest.mark.asyncio
    async def test_a_held_groups_row_waits_unclaimed_while_another_group_takes_the_slot(
        self, tmp_path, caplog,
    ):
        caplog.set_level(logging.INFO, logger=_DEFERRALS_LOGGER)
        clock = FakeClock(_CLOCK_START)
        groups = _HeldGroups('g')
        execute, ran = _recording_execute()
        q = _queue(tmp_path, execute, foreign_hold_gate=groups.gate(), clock=clock)
        await q.initialize()
        await q.start()
        try:
            g_row = await q.enqueue(_write('g'))
            h_row = await q.enqueue(_write('h'))
            await poll_until(_status_is(tmp_path, h_row, 'completed'))
            g_stats = await poll_until(
                _foreign_hold_open(q, 'g'), message='no deferral opened for the held group',
            )

            assert _row(tmp_path, g_row)['status'] == 'pending'
            assert _row(tmp_path, g_row)['attempts'] == 0
            assert 'g' not in ran
            assert g_stats['foreign_hold'] == {
                'pid': 4242, 'state': 'S', 'since': _iso(_CLOCK_START),
            }
            assert (await q.get_stats(group_id='h'))['foreign_hold'] is None
            assert set((await q.get_stats())['foreign_holds']) == {'g'}

            groups.held.clear()
            await poll_until(_status_is(tmp_path, g_row, 'completed'))
            await poll_until(
                lambda: json_event_records(caplog, 'queue_foreign_hold_deferral_ended'),
                message='the deferral never ended once the write ran',
            )

            assert _row(tmp_path, g_row)['attempts'] == 1
            assert (await q.get_stats(group_id='g'))['foreign_hold'] is None
            assert len(json_event_records(caplog, 'queue_foreign_hold_deferral_ended')) == 1
        finally:
            await q.close()

    @pytest.mark.asyncio
    async def test_an_idle_group_is_never_gated_and_never_deferred(self, tmp_path):
        groups = _HeldGroups()
        execute, _ran = _recording_execute()
        q = _queue(tmp_path, execute, foreign_hold_gate=groups.gate())
        await q.initialize()
        await q.start()
        try:
            idle_row = await q.enqueue(_write('idle'))
            await poll_until(_status_is(tmp_path, idle_row, 'completed'))
            groups.held.add('idle')
            asked_while_idle = groups.asked.count('idle')

            h_row = await q.enqueue(_write('h'))
            await poll_until(_status_is(tmp_path, h_row, 'completed'))

            assert groups.asked.count('idle') == asked_while_idle == 1
            assert (await q.get_stats(group_id='idle'))['foreign_hold'] is None
            assert (await q.get_stats())['foreign_holds'] == {}
        finally:
            await q.close()

    @pytest.mark.asyncio
    async def test_with_no_gate_no_group_is_deferred(self, tmp_path):
        execute, _ran = _recording_execute()
        q = _queue(tmp_path, execute)
        await q.initialize()
        await q.start()
        try:
            g_row = await q.enqueue(_write('g'))
            await poll_until(_status_is(tmp_path, g_row, 'completed'))

            assert (await q.get_stats(group_id='g'))['foreign_hold'] is None
            assert (await q.get_stats())['foreign_holds'] == {}
        finally:
            await q.close()


class TestLostRace:
    @pytest.mark.asyncio
    async def test_a_deferred_write_returns_to_pending_with_no_attempt_spent(
        self, tmp_path, caplog,
    ):
        caplog.set_level(logging.INFO, logger='fused_memory.services.durable_queue')
        clock = FakeClock(_CLOCK_START)
        policy = RecordingParkPolicy()
        on_terminal, on_dead_letter = AsyncMock(), AsyncMock()
        execute, ran = _recording_execute(ForeignHoldDeferred('g', window_s=_WINDOW_S))
        q = _queue(
            tmp_path, execute, clock=clock, park_policy=policy,
            on_terminal=on_terminal, on_dead_letter=on_dead_letter,
        )
        await q.initialize()
        await q.start()
        try:
            g_row = await q.enqueue(_write('g'))
            await poll_until(lambda: ran == ['g'] and _row(tmp_path, g_row)['status'] == 'pending')
            await poll_until(
                lambda: any(
                    f'Item {g_row} ' in message and 'group_id=g' in message and 'deferred' in message
                    for message in (record.getMessage() for record in caplog.records)
                ),
                message='the lost race was never logged as a deferral',
            )

            row = _row(tmp_path, g_row)
            assert row['attempts'] == 0
            assert row['next_retry_at'] == clock.now + _WINDOW_S
            assert row['error'] is None
            on_terminal.assert_not_awaited()
            on_dead_letter.assert_not_awaited()
            assert policy.parked == []

            h_row = await q.enqueue(_write('h'))
            await poll_until(_status_is(tmp_path, h_row, 'completed'))

            clock.advance(_WINDOW_S)
            await poll_until(_status_is(tmp_path, g_row, 'completed'))
            assert _row(tmp_path, g_row)['attempts'] == 1
        finally:
            await q.close()

    @pytest.mark.asyncio
    async def test_a_deferred_parked_re_probe_stays_parked(self, tmp_path):
        clock = FakeClock(_CLOCK_START)
        policy = RecordingParkPolicy(retry_at=clock)
        execute, ran = _recording_execute(
            Exhausted('no credits remaining'), ForeignHoldDeferred('g', window_s=_WINDOW_S),
        )
        q = _queue(tmp_path, execute, clock=clock, park_policy=policy)
        await q.initialize()
        await q.start()
        try:
            g_row = await q.enqueue(_write('g'))
            await poll_until(lambda: len(ran) == 2 and _row(tmp_path, g_row)['status'] == 'parked')

            row = _row(tmp_path, g_row)
            assert row['attempts'] == 0
            assert row['next_retry_at'] == clock.now + _WINDOW_S
            assert row['error'].startswith('parked (test-park)')
            assert len(policy.parked) == 1
        finally:
            await q.close()


class TestLostRaceInsideADeferral:
    @pytest.mark.asyncio
    async def test_a_race_lost_in_a_gap_between_holds_keeps_the_deferral_and_its_alarm(
        self, tmp_path, caplog,
    ):
        caplog.set_level(logging.INFO, logger=_DEFERRALS_LOGGER)
        alarm_after_s = 60.0
        clock = FakeClock(_CLOCK_START)
        groups = _HeldGroups('g', alarm_after_seconds=alarm_after_s)
        execute, ran = _recording_execute(ForeignHoldDeferred('g', window_s=_WINDOW_S))
        q = _queue(tmp_path, execute, foreign_hold_gate=groups.gate(), clock=clock)
        await q.initialize()
        await q.start()
        try:
            g_row = await q.enqueue(_write('g'))
            await poll_until(_foreign_hold_open(q, 'g'))

            groups.gaps.add('g')
            await poll_until(lambda: ran == ['g'] and _row(tmp_path, g_row)['status'] == 'pending')
            clock.advance(_WINDOW_S)
            asked_after_the_race = len(groups.asked)
            await poll_until(lambda: len(groups.asked) > asked_after_the_race)

            assert (await q.get_stats(group_id='g'))['foreign_hold']['since'] == _iso(_CLOCK_START)
            assert json_event_records(caplog, 'queue_foreign_hold_deferral_ended') == []

            clock.advance(alarm_after_s + 1 - _WINDOW_S)
            (alarm,) = await poll_until(
                lambda: json_event_records(caplog, 'queue_foreign_hold_alarm'),
                message='no alarm at since + alarm_after_seconds',
            )

            assert alarm['deferred_s'] == alarm_after_s + 1
            assert len(json_event_records(caplog, 'queue_foreign_hold_deferral_started')) == 1
            assert _row(tmp_path, g_row)['attempts'] == 0
        finally:
            await q.close()


def _service_config(config: FusedMemoryConfig, **queue_overrides: float) -> FusedMemoryConfig:
    """One queue slot, one worker per group, and a short foreign-hold poll."""
    config.queue.semaphore_limit = 1
    config.queue.workers_per_group = 1
    config.queue.foreign_hold_poll_seconds = _SERVICE_POLL_S
    for leaf, value in queue_overrides.items():
        setattr(config.queue, leaf, value)
    return config


@contextlib.asynccontextmanager
async def _running(svc: MemoryService) -> AsyncIterator[MemoryService]:
    await svc.initialize()
    try:
        await svc.start()
        yield svc
    finally:
        await svc.close()


def _graphiti_groups(graphiti: MagicMock) -> list[str]:
    return [call.kwargs['group_id'] for call in graphiti.add_episode.await_args_list]


def _host_wide_name(group_id: str) -> str:
    return hold_name(default_namespace(), group_id)


def _referent_sources_counted(svc: MemoryService) -> int:
    """INV-4's in-process count of add_episode attempts, every referent source summed."""
    return sum(svc.identity.counts.referent_sources.values())


class TestPrdBoundaryRows:
    """PRD γ rows 10-12: another process H holds group g's identity hold."""

    @pytest.mark.asyncio
    async def test_row_10_the_worker_defers_g_holding_no_slot(
        self, tmp_path, mock_config, build_memory_service,
    ):
        backends = mock_memory_backends()
        svc = build_memory_service(_service_config(mock_config), **backends)

        async with _running(svc):
            with holding(_host_wide_name('g')) as holder:
                await svc.add_episode(content='about g', project_id='g')
                await svc.add_episode(content='about h', project_id='h')
                await poll_until(_episodes_completed(tmp_path, 'h'))
                stats = await poll_until(
                    _foreign_hold_open(svc.durable_queue, 'g'),
                    message='the queue never reported the foreign hold on g',
                )
                tool_stats = tool_result_dict(await create_mcp_server(svc)._tool_manager.call_tool(
                    'get_queue_stats', {'project_id': 'g'},
                ))

                (g_row,) = _episode_rows(tmp_path, 'g')
                assert (g_row['status'], g_row['attempts']) == ('pending', 0)
                assert 'g' not in _graphiti_groups(backends['graphiti'])
                assert stats['foreign_hold']['pid'] == holder.pid
                assert tool_stats['foreign_hold']['pid'] == holder.pid

            await poll_until(_episodes_completed(tmp_path, 'g'))
            (g_row,) = _episode_rows(tmp_path, 'g')
            assert g_row['attempts'] == 1

    @pytest.mark.asyncio
    async def test_row_11_a_race_lost_at_the_identity_lock_spends_no_attempt(
        self, tmp_path, mock_config, build_memory_service,
    ):
        clock = FakeClock(_CLOCK_START)
        backends = mock_memory_backends()
        backends['graphiti'].foreign_hold = lambda group_id: False
        svc = build_memory_service(_service_config(mock_config), queue_clock=clock, **backends)
        deferred_until = _CLOCK_START + _SERVICE_POLL_S

        async with _running(svc):
            attempts_counted = _referent_sources_counted(svc)
            with holding(_host_wide_name('g')):
                await svc.add_episode(content='about g', project_id='g')
                await poll_until(
                    lambda: [(row['status'], row['next_retry_at'])
                             for row in _episode_rows(tmp_path, 'g')]
                    == [('pending', deferred_until)],
                    message="g's row was never returned to pending one window out",
                )

                (g_row,) = _episode_rows(tmp_path, 'g')
                assert g_row['attempts'] == 0
                assert 'g' not in _graphiti_groups(backends['graphiti'])
                assert _referent_sources_counted(svc) == attempts_counted

                await svc.add_episode(content='about h', project_id='h')
                await poll_until(_episodes_completed(tmp_path, 'h'))
                assert _referent_sources_counted(svc) == attempts_counted + 1

            clock.advance(_SERVICE_POLL_S)
            await poll_until(_episodes_completed(tmp_path, 'g'))
            (g_row,) = _episode_rows(tmp_path, 'g')
            assert g_row['attempts'] == 1
            assert _referent_sources_counted(svc) == attempts_counted + 2

    @pytest.mark.asyncio
    async def test_row_12_a_stopped_holder_raises_one_alarm_naming_state_t(
        self, tmp_path, mock_config, build_memory_service, caplog,
    ):
        caplog.set_level(logging.INFO, logger=_DEFERRALS_LOGGER)
        clock = FakeClock(_CLOCK_START)
        backends = mock_memory_backends()
        real_foreign_hold = backends['graphiti'].foreign_hold
        gate_calls: list[str] = []

        def counting_foreign_hold(group_id: str) -> bool:
            gate_calls.append(group_id)
            return real_foreign_hold(group_id)

        backends['graphiti'].foreign_hold = counting_foreign_hold
        config = _service_config(mock_config, foreign_hold_alarm_seconds=60.0)
        svc = build_memory_service(config, queue_clock=clock, **backends)

        async with _running(svc):
            with holding(_host_wide_name('g')) as holder:
                os.kill(holder.pid, signal.SIGSTOP)
                os.waitpid(holder.pid, os.WUNTRACED)
                await svc.add_episode(content='about g', project_id='g')
                stats = await poll_until(_foreign_hold_open(svc.durable_queue, 'g'))
                assert (stats['foreign_hold']['pid'], stats['foreign_hold']['state']) == (
                    holder.pid, 'T',
                )

                clock.advance(61.0)
                (alarm,) = await poll_until(
                    lambda: json_event_records(caplog, 'queue_foreign_hold_alarm'),
                    message='no queue_foreign_hold_alarm past the alarm age',
                )
                assert (alarm['holder_pid'], alarm['holder_state']) == (holder.pid, 'T')

                polls_at_alarm = len(gate_calls)
                await poll_until(lambda: len(gate_calls) >= polls_at_alarm + 3)
                assert len(json_event_records(caplog, 'queue_foreign_hold_alarm')) == 1
