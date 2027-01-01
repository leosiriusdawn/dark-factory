"""One cost row for each remote attempt, whoever writes it (remote-agent-workers-prd.md §5.7, task 15642)."""

from __future__ import annotations

import dataclasses
import sqlite3
from collections.abc import AsyncIterator
from contextlib import closing
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _agent_attempt_fakes import CHARGE, NOW, TIP, record_in
from _agent_worker_peer import review_spec, stored_review
from shared.cgroup_placement import AttemptResources, CgroupCapture
from shared.cli_result import AgentResult
from shared.cost_store import CostStore

from orchestrator.agent_attempt_state import AttemptRecord, AttemptState
from orchestrator.agent_charges import AttemptCharges, ChargeNotRecorded
from orchestrator.agent_collection import CollectedAttempt
from orchestrator.agent_protocol import AttemptOutcome, Completed, Interrupted

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_RESULT = AgentResult(
    success=True, output='done', cost_usd=0.42, duration_ms=61000, input_tokens=10, output_tokens=20,
    cache_read_tokens=30, cache_create_tokens=40, session_id='the-session', model_id='claude-opus-5',
    sysprompt_sha='5' * 64,
    cgroup_resources=AttemptResources(
        cgroup_capture=CgroupCapture.EXIT, cgroup_capture_reason='read at exit', cpu_usec=4200,
        memory_peak_bytes=1, swap_peak_bytes=2, cpu_stall_some_usec=3, memory_stall_some_usec=4,
        memory_stall_full_usec=5, io_stall_some_usec=6))


def _attempt(
    root: Path, outcome: AttemptOutcome, **record: Any,
) -> tuple[AttemptRecord, CollectedAttempt]:
    """An attempt that ran for a minute and ended with *outcome*."""
    attempt, result = stored_review(root, review_spec(tip_sha=TIP), {}, outcome=outcome)
    assert attempt.sealed is not None
    sealed = attempt.sealed.model_copy(update={'at': NOW + timedelta(seconds=61)})
    return attempt.model_copy(update={'charge': CHARGE, 'started_at': NOW, 'sealed': sealed, **record}), result


@pytest.fixture
def completed(tmp_path: Path) -> tuple[AttemptRecord, CollectedAttempt]:
    return _attempt(tmp_path / 'results', Completed(result=_RESULT))


@pytest.fixture
def interrupted(tmp_path: Path) -> tuple[AttemptRecord, CollectedAttempt]:
    return _attempt(tmp_path / 'results', Interrupted(reason='cancelled'))


@pytest_asyncio.fixture
async def store(tmp_path: Path) -> AsyncIterator[CostStore]:
    async with CostStore(tmp_path / 'runs.db') as opened:
        yield opened


def _rows(store: CostStore) -> list[dict[str, Any]]:
    with closing(sqlite3.connect(store.db_path)) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(row) for row in conn.execute('SELECT * FROM invocations ORDER BY id')]


async def _save_as_its_caller(store: CostStore, record: AttemptRecord) -> None:
    """The row of a workflow that got the result, which differs from recovery's in what only it knows."""
    await store.save_invocation(
        run_id='the-callers', task_id=record.identity.task_id, project_id=record.identity.project_id,
        account_name='max-e', model='opus', role='reviewer_comprehensive', cost_usd=0.42, input_tokens=10,
        output_tokens=20, cache_read_tokens=30, cache_create_tokens=40, duration_ms=61000, capped=False,
        started_at='2026-12-30T11:59:00+00:00', completed_at='2026-12-30T12:01:00+00:00',
        attempt_request_id=str(record.ref.request_id))


class TestACompletedAttempt:
    async def test_gets_the_row_its_caller_would_have_written(
        self, store: CostStore, completed: tuple[AttemptRecord, CollectedAttempt],
    ) -> None:
        record, result = completed
        await AttemptCharges(lambda: store).ensure(record, result)

        [row] = _rows(store)
        request = record.ref.request_id
        expected = {
            'run_id': CHARGE.run_id, 'account_name': CHARGE.account_name, 'model': CHARGE.model, 'role': CHARGE.role,
            'billing_mode': 'pool', 'task_id': '42', 'project_id': 'dark_factory',
            'cost_usd': 0.42, 'cost_known': 1, 'duration_ms': 61000, 'input_tokens': 10, 'output_tokens': 20,
            'cache_read_tokens': 30, 'cache_create_tokens': 40, 'model_id': 'claude-opus-5',
            'session_id': 'the-session', 'sysprompt_sha': '5' * 64, 'cpu_usec': 4200, 'resumed': 0,
            'capped': 0, 'capped_reason': None,
            'started_at': NOW.isoformat(), 'completed_at': (NOW + timedelta(seconds=61)).isoformat(),
            'attempt_request_id': str(request), 'invocation_id': request.hex, 'attempt': 1, 'returned': 0,
        }
        assert {name: row[name] for name in expected} == expected

    async def test_is_not_charged_again_once_its_caller_did(
        self, store: CostStore, completed: tuple[AttemptRecord, CollectedAttempt],
    ) -> None:
        await _save_as_its_caller(store, completed[0])
        before = _rows(store)
        await AttemptCharges(lambda: store).ensure(*completed)
        assert _rows(store) == before

    async def test_is_charged_once_by_a_recovery_that_starts_over(
        self, store: CostStore, completed: tuple[AttemptRecord, CollectedAttempt],
    ) -> None:
        for _ in range(2):
            await AttemptCharges(lambda: store).ensure(*completed)
        assert len(_rows(store)) == 1

    async def test_that_a_configured_ceiling_ended_says_so(self, store: CostStore, tmp_path: Path) -> None:
        capped = dataclasses.replace(_RESULT, success=False, subtype='error_max_turns')
        await AttemptCharges(lambda: store).ensure(*_attempt(tmp_path / 'results', Completed(result=capped)))
        [row] = _rows(store)
        assert (row['capped'], row['capped_reason']) == (1, 'turns')


class TestAnUnknownCost:
    async def test_of_an_interrupted_or_an_abandoned_attempt_is_no_zero(
        self, store: CostStore, interrupted: tuple[AttemptRecord, CollectedAttempt],
    ) -> None:
        abandoned = record_in(AttemptState.ABANDONED).model_copy(update={'charge': CHARGE})
        charges = AttemptCharges(lambda: store)
        await charges.ensure(*interrupted)
        await charges.ensure(abandoned, None)

        rows = _rows(store)
        assert [(row['cost_usd'], row['cost_known'], row['returned']) for row in rows] == [(0.0, 0, 0)] * 2
        assert [row['attempt_request_id'] for row in rows] == [
            str(interrupted[0].ref.request_id), str(abandoned.ref.request_id)]
        assert all(row['session_id'] for row in rows)

    async def test_stays_the_only_row_when_the_result_turns_up(
        self, store: CostStore, completed: tuple[AttemptRecord, CollectedAttempt],
    ) -> None:
        record, result = completed
        charges = AttemptCharges(lambda: store)
        await charges.ensure(record, None)
        await charges.ensure(record, result)
        [row] = _rows(store)
        assert row['cost_known'] == 0


class TestWhatCannotBeCharged:
    async def test_without_a_basis(
        self, store: CostStore, completed: tuple[AttemptRecord, CollectedAttempt],
    ) -> None:
        record, result = completed
        with pytest.raises(ChargeNotRecorded, match=str(record.ref.request_id)):
            await AttemptCharges(lambda: store).ensure(record.model_copy(update={'charge': None}), result)
        assert _rows(store) == []

    async def test_without_a_store(self, completed: tuple[AttemptRecord, CollectedAttempt]) -> None:
        with pytest.raises(ChargeNotRecorded, match=str(completed[0].ref.request_id)):
            await AttemptCharges(lambda: None).ensure(*completed)

    async def test_while_the_store_fails(
        self, store: CostStore, completed: tuple[AttemptRecord, CollectedAttempt],
    ) -> None:
        await store.close()
        with pytest.raises(ChargeNotRecorded, match=str(completed[0].ref.request_id)):
            await AttemptCharges(lambda: store).ensure(*completed)


async def test_an_attempt_that_never_launched_is_not_charged(store: CostStore) -> None:
    released = record_in(AttemptState.RELEASED).model_copy(update={'charge': CHARGE})
    await AttemptCharges(lambda: store).ensure(released, None)
    assert _rows(store) == []
