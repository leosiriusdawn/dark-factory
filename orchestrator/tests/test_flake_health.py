"""Tests for the flake-ledger health sweep (task 3792, θ; plans/flake-ledger-prd.md §5.6).

The subject is ``orchestrator/src/orchestrator/flake_health.py``.  Every assertion reads
a public surface: a real ledger seeded with raw sqlite (``_flake_ledger_seed``), a real
``EscalationQueue``, the pass report and the owner fake's own call records.

Every async class carries ``@pytest.mark.asyncio`` and every sync test sits in a class
without it (pytest-asyncio STRICT; see test_flake_report.py's module docstring).
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import sqlite3
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pytest
from _flake_ledger_fakes import FakeLedgerTaskClient
from _flake_ledger_seed import REIFY_ROOT_TEST_COMMAND, seed_debt, seed_occurrence
from escalation.categories import EscalationCategory
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.task_submit import SubmitOutcome

from orchestrator import flake_report
from orchestrator.config import FlakeLedgerConfig, OrchestratorConfig
from orchestrator.flake_debt_acceptance import DebtAcceptance, accept_debt
from orchestrator.flake_health import (
    HEALTH_ESCALATION_ROLE,
    NON_CONVERGENCE_ROWS_PER_PASS,
    FlakeHealthSweep,
    HealthPassReport,
)
from orchestrator.flake_ledger import (
    UNKNOWN_TEST_ID,
    DebtContext,
    DebtTrigger,
    DueItem,
    FlakeCallSite,
    FlakeVerdict,
    build_deflake_task_arguments,
    enqueue_debt,
    ensure_schema,
    open_debt,
    read_debt,
)
from orchestrator.isolated_rerun_reach import rerun_unreachable_by_call_site

NOW = datetime(2026, 10, 18, 12, 0, tzinfo=UTC)
PROJECT = 'dark_factory'


def _cfg(**overrides: Any) -> FlakeLedgerConfig:
    """Every knob pinned explicitly, so no assertion here leans on a code default."""
    values: dict[str, Any] = {
        'enabled': True,
        'debt_age_escalate_days': 3,
        'gate_blind_rate_threshold': 0.25,
        'gate_blind_min_observations': 8,
        'gate_blind_window_hours': 168,
        'systemic_distinct_tests': 4,
        'systemic_window_minutes': 60,
        'health_sweep_interval_secs': 900.0,
    }
    values.update(overrides)
    return FlakeLedgerConfig(**values)


class _Clock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **delta: float) -> None:
        self.now += timedelta(**delta)


class _OwnerTasks:
    """The sweep's ``FlakeLedgerTaskClient``: ``get_task`` / ``get_statuses`` answer from
    ``{id: {'status', 'metadata'}}`` and record every call.  ``on_call(method)`` runs
    before each answer, so a test can change the ledger mid-pass.  The sweep must never
    file a task, so ``submit_task`` and ``commit_planning`` raise."""

    def __init__(self, tasks: dict[str, dict] | None = None) -> None:
        self.tasks = dict(tasks or {})
        self.statuses_unreachable = False
        self.task_unreachable = False
        self.on_call: Callable[[str], None] | None = None
        self.task_calls: list[str] = []
        self.statuses_calls: list[list[str]] = []

    def _enter(self, method: str) -> None:
        if self.on_call is not None:
            self.on_call(method)

    async def get_statuses(self, ids: list[str]) -> tuple[dict[str, str], Exception | None]:
        self.statuses_calls.append(list(ids))
        self._enter('get_statuses')
        if self.statuses_unreachable:
            return {}, ConnectionError('unreachable')
        return {i: self.tasks[i]['status'] for i in ids if i in self.tasks}, None

    async def get_task(self, task_id: str) -> tuple[dict | None, Exception | None]:
        self.task_calls.append(task_id)
        self._enter('get_task')
        if self.task_unreachable:
            return None, ConnectionError('unreachable')
        task = self.tasks.get(task_id)
        if task is None:
            return None, None
        return {'id': task_id, 'status': task['status'], 'metadata': task.get('metadata', {})}, None

    async def submit_task(self, arguments: dict) -> SubmitOutcome:
        raise AssertionError('the health sweep must never file a task')

    async def commit_planning(self, task_ids: list[str]) -> None:
        raise AssertionError('the health sweep must never commit planning')

    async def find_tasks_by_metadata(
        self, key: str, value: str | None, statuses: Sequence[str], *, include_value: bool = False,
    ) -> tuple[list[dict], Exception | None]:
        return [], None

    async def merge_task_metadata(
        self, task_id: str, metadata: dict, *, additive: bool,
    ) -> Exception | None:
        return None


def _ledger(tmp_path: Path) -> Path:
    db_path = tmp_path / 'runs.db'
    ensure_schema(db_path)
    return db_path


def _seed_unconfirmable(
    db_path: Path,
    count: int,
    *,
    call_site: str = FlakeCallSite.merge_gate,
    before: datetime = NOW,
) -> None:
    for i in range(count):
        seed_occurrence(
            db_path,
            test_id=UNKNOWN_TEST_ID,
            observed_at=(before - timedelta(hours=1, minutes=i)).isoformat(),
            verdict=FlakeVerdict.unconfirmable,
            call_site=call_site,
        )


def _pending(queue: EscalationQueue, category: str | None = None) -> list[Escalation]:
    return [e for e in queue.get_pending() if category is None or e.category == category]


def _resolve(queue: EscalationQueue, record: Escalation) -> None:
    """Close *record* as a human does; a level-2 close must state its class."""
    queue.resolve(record.id, 'looked at it', resolved_by='interactive', resolution_class='actionable')


def _gate_blind_bucket_after(now: datetime, window_hours: int) -> datetime:
    """One hour into the epoch-aligned gate-blind bucket that follows *now*'s."""
    width = window_hours * 3600
    start = (math.floor(now.timestamp() / width) + 1) * width
    return datetime.fromtimestamp(start, UTC) + timedelta(hours=1)


def _seed_spike(
    db_path: Path,
    test_ids: list[str],
    *,
    start: datetime,
    step_minutes: int = 2,
    call_site: str = FlakeCallSite.merge_gate,
    psi_on_first: float | None = None,
) -> None:
    """One ``passes_in_isolation`` suppression per test, *step_minutes* apart from *start*."""
    for i, test_id in enumerate(test_ids):
        seed_occurrence(
            db_path,
            test_id=test_id,
            observed_at=(start + timedelta(minutes=step_minutes * i)).isoformat(),
            call_site=call_site,
            psi=psi_on_first if i == 0 else None,
        )


def _tests(count: int, prefix: str = 'spike') -> list[str]:
    return [f'orchestrator/tests/test_{prefix}.py::test_{i}' for i in range(count)]


class _SweepFixture:
    """One sweep instance over one ledger and one queue, ticked as the harness would."""

    def __init__(self, tmp_path: Path) -> None:
        self.db_path = _ledger(tmp_path)
        self.queue = EscalationQueue(tmp_path / 'esc')
        self.clock = _Clock(NOW)
        self.tasks = _OwnerTasks()
        self.sweep = FlakeHealthSweep(clock=self.clock)

    async def tick(
        self,
        cfg: FlakeLedgerConfig,
        *,
        db_path: Path | None = None,
        without_queue: bool = False,
        rerun_unreachable_by_call_site: Mapping[str, str] = MappingProxyType({}),
    ):
        return await self.sweep.run_tick(
            self.db_path if db_path is None else db_path,
            PROJECT,
            cfg,
            task_client=self.tasks,
            escalation_queue=None if without_queue else self.queue,
            filing_claimant_run_id=None,
            rerun_unreachable_by_call_site=rerun_unreachable_by_call_site,
        )


@pytest.fixture
def fx(tmp_path: Path) -> _SweepFixture:
    return _SweepFixture(tmp_path)


GATE_BLIND = EscalationCategory.FLAKE_LEDGER_GATE_BLIND
SYSTEMIC = EscalationCategory.FLAKE_LEDGER_SYSTEMIC
NON_CONVERGENCE = EscalationCategory.FLAKE_LEDGER_NON_CONVERGENCE


@pytest.mark.asyncio
class TestGateBlind:
    async def test_a_blind_call_site_files_one_born_at_l2_record(self, fx):
        _seed_unconfirmable(fx.db_path, 8)

        await fx.tick(_cfg())

        (record,) = _pending(fx.queue)
        assert record.level == 2
        assert record.severity == 'critical'
        assert record.agent_role == HEALTH_ESCALATION_ROLE == 'orchestrator-flake-ledger-health'
        assert record.category == GATE_BLIND
        assert 'merge_gate' in record.summary
        assert '1.00' in record.summary
        assert '0.25' in record.summary
        assert record.id.startswith(f'esc-{record.task_id}-')

    async def test_a_second_pass_in_the_same_window_files_nothing(self, fx):
        _seed_unconfirmable(fx.db_path, 8)
        await fx.tick(_cfg())
        fx.clock.advance(seconds=901)

        report = await fx.tick(_cfg())

        assert len(_pending(fx.queue)) == 1
        assert report is not None
        assert report.filed == ()
        assert report.deduped == 1

    async def test_a_resolved_record_is_not_refiled_in_the_same_window(self, fx):
        _seed_unconfirmable(fx.db_path, 8)
        await fx.tick(_cfg())
        (record,) = _pending(fx.queue)
        _resolve(fx.queue, record)
        fx.clock.advance(seconds=901)

        await fx.tick(_cfg())

        assert _pending(fx.queue) == []

    async def test_the_next_window_files_again_while_the_condition_holds(self, fx):
        _seed_unconfirmable(fx.db_path, 8)
        await fx.tick(_cfg())
        (first,) = _pending(fx.queue)
        _resolve(fx.queue, first)
        fx.clock.now = _gate_blind_bucket_after(NOW, 168)

        await fx.tick(_cfg())

        (second,) = _pending(fx.queue, GATE_BLIND)
        assert second.task_id != first.task_id

    async def test_below_the_observation_floor_files_nothing(self, fx):
        _seed_unconfirmable(fx.db_path, 7)

        await fx.tick(_cfg())

        assert _pending(fx.queue) == []

    async def test_call_sites_are_never_summed(self, fx):
        _seed_unconfirmable(fx.db_path, 8, call_site=FlakeCallSite.offline_lane)

        await fx.tick(_cfg())

        (record,) = _pending(fx.queue)
        assert 'offline_lane' in record.summary
        assert 'merge_gate' not in record.summary


# reify's 2026-08-30..12-07 merge_gate unconfirmable mix, scaled down to twelve rows.
_REIFY_UNCONFIRMABLE_REASONS = (
    ('no_recoverable_node_ids',) * 8
    + ('other_leg_failed',) * 2
    + ('leg_without_verdict:lint_error',) * 2
)


def _seed_reify_shaped_history(db_path: Path, *, before: datetime = NOW) -> None:
    """Twelve merge_gate unconfirmables naming no test, one minute apart, in the window."""
    for i, reason in enumerate(_REIFY_UNCONFIRMABLE_REASONS):
        seed_occurrence(
            db_path,
            test_id=UNKNOWN_TEST_ID,
            observed_at=(before - timedelta(hours=1, minutes=i)).isoformat(),
            verdict=FlakeVerdict.unconfirmable,
            detail=json.dumps({'unconfirmable_reason': reason}),
        )


def _reify(tmp_path: Path) -> Mapping[str, str]:
    """The production mapping for a reify-shaped config: no module, an opaque root command."""
    return rerun_unreachable_by_call_site(
        OrchestratorConfig(project_root=tmp_path, test_command=REIFY_ROOT_TEST_COMMAND),
    )


@pytest.mark.asyncio
class TestGateBlindNotApplicable:
    """Task 13157: a call site whose isolated rerun cannot run any of the project's tests
    is reported as not applicable, not escalated as blind."""

    async def test_a_reify_shaped_history_files_nothing(self, fx, tmp_path):
        _seed_reify_shaped_history(fx.db_path)

        report = await fx.tick(_cfg(), rerun_unreachable_by_call_site=_reify(tmp_path))

        assert report == HealthPassReport(filed=(), deduped=0)
        assert _pending(fx.queue) == []

    async def test_the_same_history_at_a_pytest_project_still_files(self, fx):
        _seed_reify_shaped_history(fx.db_path)

        report = await fx.tick(_cfg())

        (record,) = _pending(fx.queue)
        assert record.category == GATE_BLIND
        assert record.level == 2
        assert record.severity == 'critical'
        assert 'merge_gate' in record.summary
        assert report is not None
        assert len(report.filed) == 1, report

    async def test_a_not_applicable_merge_gate_does_not_silence_another_call_site(
        self, fx, tmp_path,
    ):
        _seed_reify_shaped_history(fx.db_path)
        _seed_unconfirmable(fx.db_path, 8, call_site=FlakeCallSite.offline_lane)

        await fx.tick(_cfg(), rerun_unreachable_by_call_site=_reify(tmp_path))

        (record,) = _pending(fx.queue)
        assert 'offline_lane' in record.summary
        assert 'merge_gate' not in record.summary

    async def test_the_merge_gate_detail_says_it_fails_closed(self, fx):
        _seed_reify_shaped_history(fx.db_path)
        _seed_unconfirmable(fx.db_path, 8, call_site=FlakeCallSite.offline_lane)

        await fx.tick(_cfg())

        by_site = {
            site: record for record in _pending(fx.queue, GATE_BLIND)
            for site in ('merge_gate', 'offline_lane') if site in record.summary
        }
        assert set(by_site) == {'merge_gate', 'offline_lane'}, by_site
        assert 'fails closed' in by_site['merge_gate'].detail, by_site['merge_gate'].detail
        for record in by_site.values():
            assert 'suppressing failures it cannot see' not in record.detail, record.detail
        assert 'fails closed' not in by_site['offline_lane'].detail


@pytest.mark.asyncio
class TestTickGating:
    async def test_a_tick_before_the_interval_does_nothing_until_a_reload_shortens_it(self, fx):
        assert await fx.tick(_cfg()) is not None
        _seed_unconfirmable(fx.db_path, 8)
        fx.clock.advance(seconds=60)

        assert await fx.tick(_cfg()) is None
        assert _pending(fx.queue) == []

        fx.clock.advance(seconds=60)
        assert await fx.tick(_cfg(health_sweep_interval_secs=100.0)) is not None
        assert len(_pending(fx.queue, GATE_BLIND)) == 1

    async def test_disabled_reads_no_ledger_and_files_nothing(self, fx, monkeypatch):
        reads: list[Path] = []

        def _recording_build_report(db_path: Path, **kwargs: object):
            reads.append(db_path)
            raise AssertionError('a disabled sweep read the ledger')

        monkeypatch.setattr(flake_report, 'build_report', _recording_build_report)
        _seed_unconfirmable(fx.db_path, 8)

        assert await fx.tick(_cfg(enabled=False)) is None
        assert reads == []
        assert _pending(fx.queue) == []

    async def test_an_absent_ledger_files_nothing_and_creates_nothing(self, fx, tmp_path):
        absent = tmp_path / 'project' / 'data' / 'orchestrator' / 'runs.db'

        await fx.tick(_cfg(), db_path=absent)

        assert _pending(fx.queue) == []
        assert not absent.exists()
        assert not (tmp_path / 'project').exists()

    async def test_no_queue_logs_the_decision_and_does_not_raise(self, fx, caplog):
        _seed_unconfirmable(fx.db_path, 8)

        with caplog.at_level(logging.WARNING, logger='orchestrator.flake_health'):
            await fx.tick(_cfg(), without_queue=True)

        warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        assert any('merge_gate' in m and GATE_BLIND in m for m in warnings), warnings


@pytest.mark.asyncio
class TestSystemic:
    async def test_four_distinct_tests_in_an_hour_file_one_record_quoting_psi(self, fx):
        start = NOW - timedelta(minutes=50)
        _seed_spike(fx.db_path, _tests(4), start=start, step_minutes=10, psi_on_first=72.5)

        await fx.tick(_cfg())

        (record,) = _pending(fx.queue)
        assert record.category == SYSTEMIC
        assert record.level == 2
        assert record.severity == 'critical'
        assert 'merge_gate' in record.summary
        assert '4 distinct' in record.summary
        assert 'threshold 4' in record.detail
        assert start.isoformat() in record.detail
        assert '72.5' in record.detail
        assert record.id.startswith(f'esc-{record.task_id}-')

    async def test_an_unmeasured_psi_neither_trips_nor_blocks_the_alarm(self, fx):
        _seed_spike(fx.db_path, _tests(4), start=NOW - timedelta(minutes=30))

        await fx.tick(_cfg())

        (record,) = _pending(fx.queue, SYSTEMIC)
        assert 'not measured' in record.detail

    async def test_three_distinct_tests_file_nothing(self, fx):
        _seed_spike(fx.db_path, _tests(3), start=NOW - timedelta(minutes=30))

        await fx.tick(_cfg())

        assert _pending(fx.queue) == []

    async def test_one_test_suppressed_six_times_is_not_systemic(self, fx):
        _seed_spike(fx.db_path, _tests(1) * 6, start=NOW - timedelta(minutes=30))

        await fx.tick(_cfg())

        assert _pending(fx.queue, SYSTEMIC) == []

    async def test_one_spike_files_once_across_passes_and_a_bucket_boundary(self, fx):
        # Peak start 11:50 at the first pass.  Five more tests from 12:57, past the end of
        # every window holding the first four, make the window starting 12:57 the peak:
        # the next hour bucket.  Still one episode.
        _seed_spike(fx.db_path, _tests(4), start=NOW - timedelta(minutes=10))
        await fx.tick(_cfg())
        fx.clock.advance(seconds=901)
        await fx.tick(_cfg())
        assert len(_pending(fx.queue, SYSTEMIC)) == 1

        _seed_spike(fx.db_path, _tests(5, 'later'), start=NOW + timedelta(minutes=57), step_minutes=1)
        fx.clock.now = NOW + timedelta(minutes=62)
        report = await fx.tick(_cfg())

        assert len(_pending(fx.queue, SYSTEMIC)) == 1
        assert report is not None
        assert report.filed == ()

    async def test_a_spike_older_than_the_recent_horizon_files_nothing(self, fx):
        horizon_hours = math.ceil((60 * 60 + 900) / 3600)
        _seed_spike(
            fx.db_path, _tests(4), start=NOW - timedelta(hours=horizon_hours, minutes=30),
        )

        await fx.tick(_cfg())

        assert _pending(fx.queue, SYSTEMIC) == []

    async def test_an_old_large_spike_does_not_mask_a_new_small_one(self, fx):
        _seed_spike(fx.db_path, _tests(8, 'old'), start=NOW - timedelta(days=3))
        fresh = NOW - timedelta(minutes=20)
        _seed_spike(fx.db_path, _tests(4), start=fresh)

        await fx.tick(_cfg())

        (record,) = _pending(fx.queue, SYSTEMIC)
        assert fresh.isoformat() in record.detail

    async def test_b11_fresh_debt_on_spiking_tests_files_systemic_alone_as_class_2_is_age_only(
        self, fx,
    ):
        spiking = _tests(4)
        for test_id in spiking:
            seed_debt(fx.db_path, test_id=test_id,
                      opened_at=(NOW - timedelta(minutes=10)).isoformat())
        fx.tasks.tasks['3552'] = {'status': 'pending'}
        _seed_spike(fx.db_path, spiking, start=NOW - timedelta(minutes=30))

        await fx.tick(_cfg())

        assert len(_pending(fx.queue, SYSTEMIC)) == 1
        assert _pending(fx.queue, NON_CONVERGENCE) == []

    async def test_call_sites_are_judged_apart(self, fx):
        _seed_spike(fx.db_path, _tests(4), start=NOW - timedelta(minutes=30),
                    call_site=FlakeCallSite.offline_lane)

        await fx.tick(_cfg())

        (record,) = _pending(fx.queue, SYSTEMIC)
        assert 'offline_lane' in record.summary
        assert 'merge_gate' not in record.summary


A = 'orchestrator/tests/test_x.py::test_a'
B = 'orchestrator/tests/test_x.py::test_b'


def _writer_metadata(db_path: Path, test_id: str) -> dict:
    """The metadata the ledger's own writer stamps on *test_id*'s de-flake owner, so the
    sweep's origin read is checked against the real keys, not a copy of them."""
    row = read_debt(db_path, test_id)
    assert row is not None
    context = DebtContext(
        call_site=FlakeCallSite.offline_lane, trigger=DebtTrigger.cleared, command='verify-x',
    )
    return build_deflake_task_arguments(row, context)['metadata']


def _days_ago(days: float) -> str:
    return (NOW - timedelta(days=days)).isoformat()


def _stamp_resolved(db_path: Path, test_id: str) -> None:
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            'UPDATE flake_debt SET resolved_at = ? WHERE test_id = ?', (NOW.isoformat(), test_id),
        )
        conn.commit()
    finally:
        conn.close()


def _reassign_at(db_path: Path, test_id: str, owner_assigned_at: str) -> None:
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            'UPDATE flake_debt SET owner_assigned_at = ? WHERE test_id = ?',
            (owner_assigned_at, test_id),
        )
        conn.commit()
    finally:
        conn.close()


def _reopen_as_cycle(db_path: Path, test_id: str, open_count: int) -> None:
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            'UPDATE flake_debt SET open_count = ? WHERE test_id = ?', (open_count, test_id),
        )
        conn.commit()
    finally:
        conn.close()


async def _recur(fx, cancelled_owner: str = '9001') -> None:
    """*A* is suppressed again at the sweep clock's instant: open_debt replaces the
    cancelled *cancelled_owner* with a pending deflake-1 in the same cycle, claimed at
    that instant, and the next pass is due."""
    await open_debt(
        fx.db_path, PROJECT, A,
        task_client=FakeLedgerTaskClient(statuses={cancelled_owner: 'cancelled'}),
        now=fx.clock.now,
    )
    fx.tasks.tasks['deflake-1'] = {'status': 'pending'}
    fx.clock.advance(seconds=901)


async def _quiet_until_the_replacement_stalls(fx) -> None:
    """The pass after a recurrence files nothing for deflake-1 and never reads it: the
    owner has held the row for one sweep interval, not the backstop age.  Then the clock
    passes the backstop measured from the recurrence."""
    assert await fx.tick(_cfg()) == HealthPassReport(filed=(), deduped=0)
    assert not any('deflake-1' in e.detail for e in _pending(fx.queue, NON_CONVERGENCE))
    assert 'deflake-1' not in fx.tasks.task_calls
    fx.clock.advance(days=3, minutes=1)


def _dismiss(queue: EscalationQueue, record: Escalation) -> None:
    queue.resolve(
        record.id, "won't fix", dismiss=True, resolved_by='interactive',
        resolution_class='benign',
    )


@pytest.mark.asyncio
class TestNonConvergence:
    async def test_an_over_age_row_files_one_record_naming_its_origin(self, fx):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id='9001')
        fx.tasks.tasks['9001'] = {'status': 'pending', 'metadata': _writer_metadata(fx.db_path, A)}
        pending_at_reread: list[int] = []
        fx.tasks.on_call = lambda method: (
            pending_at_reread.append(len(_pending(fx.queue))) if method == 'get_task' else None
        )

        await fx.tick(_cfg())

        (record,) = _pending(fx.queue)
        assert record.category == NON_CONVERGENCE
        assert record.level == 2
        assert record.severity == 'critical'
        assert A in record.summary
        assert '4d' in record.summary
        for fact in ('3 days', '9001', 'open_count 1', 'offline_lane', 'cleared', 'verify-x'):
            assert fact in record.detail, fact
        assert f'since its cycle opened at {_days_ago(4)}' in record.detail
        assert 'age from opened_at' in record.evidence[0]['measured_at']
        assert 'owner_assigned_at=not recorded' in record.evidence[0]['measured_at']
        assert fx.tasks.task_calls == ['9001']
        assert pending_at_reread == [0]

    async def test_one_record_per_cycle_even_after_it_is_resolved(self, fx):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id='9001')
        fx.tasks.tasks['9001'] = {'status': 'pending'}
        await fx.tick(_cfg())
        fx.clock.advance(seconds=901)
        await fx.tick(_cfg())
        (record,) = _pending(fx.queue, NON_CONVERGENCE)

        _resolve(fx.queue, record)
        fx.clock.advance(seconds=901)
        await fx.tick(_cfg())

        assert _pending(fx.queue) == []
        assert fx.tasks.task_calls == ['9001']

    async def test_rows_past_the_cap_are_reached_once_the_oldest_are_covered(self, fx):
        cap = NON_CONVERGENCE_ROWS_PER_PASS
        test_ids = [f'orchestrator/tests/test_cap.py::test_{i:03d}' for i in range(cap + 1)]
        for i, test_id in enumerate(test_ids):
            seed_debt(
                fx.db_path, test_id=test_id,
                opened_at=(NOW - timedelta(days=4) + timedelta(minutes=i)).isoformat(),
                owner_task_id=str(9000 + i),
            )
            fx.tasks.tasks[str(9000 + i)] = {'status': 'pending'}
        newest = test_ids[cap]

        await fx.tick(_cfg())

        first = _pending(fx.queue, NON_CONVERGENCE)
        assert len(first) == cap
        assert not any(newest in record.summary for record in first)

        for record in first:
            _resolve(fx.queue, record)
        fx.tasks.task_calls.clear()
        fx.clock.advance(seconds=901)
        report = await fx.tick(_cfg())

        (record,) = _pending(fx.queue, NON_CONVERGENCE)
        assert newest in record.summary
        assert fx.tasks.task_calls == [str(9000 + cap)]
        assert report is not None
        assert len(report.filed) == 1
        assert report.deduped == cap

    async def test_a_reloaded_age_threshold_applies_at_the_next_pass(self, fx):
        seed_debt(fx.db_path, test_id=B, opened_at=_days_ago(2), owner_task_id='9001')
        fx.tasks.tasks['9001'] = {'status': 'pending'}
        await fx.tick(_cfg(debt_age_escalate_days=3))
        assert _pending(fx.queue) == []

        fx.clock.advance(seconds=901)
        await fx.tick(_cfg(debt_age_escalate_days=1))

        (record,) = _pending(fx.queue, NON_CONVERGENCE)
        assert B in record.summary

    async def test_a_row_resolved_after_the_report_read_is_not_escalated(self, fx):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id='9001')
        fx.tasks.tasks['9001'] = {'status': 'pending'}
        fx.tasks.on_call = lambda method: (
            _stamp_resolved(fx.db_path, A) if method == 'get_statuses' else None
        )

        await fx.tick(_cfg())

        assert _pending(fx.queue) == []

    async def test_a_row_whose_owner_was_reassigned_after_the_report_read_is_not_escalated(
        self, fx,
    ):
        seed_debt(
            fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id='9001',
            owner_assigned_at=_days_ago(4),
        )
        fx.tasks.tasks['9001'] = {'status': 'pending'}
        fx.tasks.on_call = lambda method: (
            _reassign_at(fx.db_path, A, NOW.isoformat()) if method == 'get_statuses' else None
        )

        await fx.tick(_cfg())

        assert _pending(fx.queue) == []

    async def test_a_done_owner_is_closed_not_escalated(self, fx):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id='9001')
        fx.tasks.tasks['9001'] = {'status': 'done'}

        await fx.tick(_cfg())

        assert _pending(fx.queue) == []
        row = read_debt(fx.db_path, A)
        assert row is not None
        assert row.resolved_at is not None

    async def test_a_done_owner_is_read_once_so_a_later_failed_read_cannot_escalate(self, fx):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id='9001')
        fx.tasks.tasks['9001'] = {'status': 'done'}
        fx.tasks.on_call = lambda method: setattr(
            fx.tasks, 'task_unreachable', len(fx.tasks.task_calls) > 1,
        )

        await fx.tick(_cfg())

        assert _pending(fx.queue) == []
        assert fx.tasks.task_calls == ['9001']
        row = read_debt(fx.db_path, A)
        assert row is not None
        assert row.resolved_at is not None

    async def test_an_unreadable_owner_stops_class_2_for_the_pass(self, fx):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(5), owner_task_id='9001')
        seed_debt(fx.db_path, test_id=B, opened_at=_days_ago(4), owner_task_id='9002')
        fx.tasks.tasks.update({'9001': {'status': 'pending'}, '9002': {'status': 'pending'}})
        fx.tasks.task_unreachable = True

        await fx.tick(_cfg())

        assert _pending(fx.queue) == []
        assert len(fx.tasks.task_calls) == 1

    async def test_a_cancelled_owner_over_age_is_escalated_as_gone(self, fx):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id='9001')
        fx.tasks.tasks['9001'] = {'status': 'cancelled'}

        await fx.tick(_cfg())

        (record,) = _pending(fx.queue, NON_CONVERGENCE)
        assert 'cancelled' in record.detail

    async def test_an_unowned_row_with_a_pending_filing_is_left_to_the_drain(self, fx):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id=None)
        enqueue_debt(
            fx.db_path, PROJECT,
            [DueItem(test_id=A, observed_at=_days_ago(4), call_site=FlakeCallSite.merge_gate,
                     head=None, observing_task_id=None)],
            now=NOW - timedelta(days=4),
        )

        await fx.tick(_cfg())

        assert _pending(fx.queue) == []

    async def test_an_unowned_row_with_no_pending_filing_is_escalated(self, fx):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id=None)

        await fx.tick(_cfg())

        (record,) = _pending(fx.queue, NON_CONVERGENCE)
        assert 'no owner' in record.detail

    async def test_a_failed_batch_owner_read_skips_class_2_but_not_class_1(self, fx):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id='9001')
        fx.tasks.tasks['9001'] = {'status': 'pending'}
        _seed_unconfirmable(fx.db_path, 8)
        fx.tasks.statuses_unreachable = True

        await fx.tick(_cfg())

        assert len(_pending(fx.queue, GATE_BLIND)) == 1
        assert _pending(fx.queue, NON_CONVERGENCE) == []

    async def test_a_new_cycle_files_a_new_record(self, fx):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id='9001')
        fx.tasks.tasks['9001'] = {'status': 'pending'}
        await fx.tick(_cfg())
        (first,) = _pending(fx.queue, NON_CONVERGENCE)
        _resolve(fx.queue, first)

        _reopen_as_cycle(fx.db_path, A, 2)
        fx.clock.advance(seconds=901)
        await fx.tick(_cfg())

        (second,) = _pending(fx.queue, NON_CONVERGENCE)
        assert second.task_id != first.task_id
        assert 'open_count 2' in second.detail

    async def test_a_replacement_owner_in_an_alarmed_cycle_files_once_it_stalls_then_dedupes(
        self, fx,
    ):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id='9001')
        fx.tasks.tasks['9001'] = {'status': 'cancelled'}
        await fx.tick(_cfg())
        (first,) = _pending(fx.queue, NON_CONVERGENCE)
        _dismiss(fx.queue, first)

        await _recur(fx)
        await _quiet_until_the_replacement_stalls(fx)
        report = await fx.tick(_cfg())

        (second,) = _pending(fx.queue, NON_CONVERGENCE)
        assert report == HealthPassReport(filed=(second.task_id,), deduped=0)
        assert second.task_id != first.task_id
        assert 'deflake-1' in second.detail
        row = read_debt(fx.db_path, A)
        assert row is not None and row.owner_assigned_at is not None
        assert (
            f'since the ledger assigned owner task deflake-1 at {row.owner_assigned_at}'
            in second.detail
        )
        assert f'cycle opened at {_days_ago(4)}' in second.detail
        assert 'stalled 3d 0h' in second.summary
        assert 'age from owner_assigned_at' in second.evidence[0]['measured_at']
        assert f'owner_assigned_at={row.owner_assigned_at}' in second.evidence[0]['measured_at']
        assert f'opened_at={_days_ago(4)}' in second.evidence[0]['measured_at']

        fx.clock.advance(seconds=901)
        assert await fx.tick(_cfg()) == HealthPassReport(filed=(), deduped=1)
        assert len(_pending(fx.queue, NON_CONVERGENCE)) == 1

    async def test_a_young_owner_in_an_old_cycle_files_nothing(self, fx):
        seed_debt(
            fx.db_path, test_id=A, opened_at=_days_ago(10), owner_task_id='9001',
            owner_assigned_at=_days_ago(1),
        )
        fx.tasks.tasks['9001'] = {'status': 'pending'}

        report = await fx.tick(_cfg())

        assert report == HealthPassReport(filed=(), deduped=0)
        assert _pending(fx.queue, NON_CONVERGENCE) == []
        assert fx.tasks.task_calls == []

    async def test_a_dismissed_record_still_covers_its_unchanged_owner(self, fx):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id='9001')
        fx.tasks.tasks['9001'] = {'status': 'pending'}
        await fx.tick(_cfg())
        (record,) = _pending(fx.queue, NON_CONVERGENCE)
        _dismiss(fx.queue, record)

        fx.clock.advance(seconds=901)
        report = await fx.tick(_cfg())

        assert report == HealthPassReport(filed=(), deduped=1)
        assert _pending(fx.queue, NON_CONVERGENCE) == []
        assert fx.tasks.task_calls == ['9001']


async def _accept_as_wont_fix(db_path: Path, test_id: str, owner: str) -> None:
    """Record a won't-fix acceptance the way the operator verb does, over a cancelled
    *owner*."""
    accepted = await accept_debt(
        db_path, test_id, ruling='Leo 2026-11-28, item 731',
        task_client=FakeLedgerTaskClient(statuses={owner: 'cancelled'}), now=NOW,
        owner_read_budget_secs=flake_report.DEFAULT_OWNER_READ_BUDGET_SECS,
    )
    assert isinstance(accepted, DebtAcceptance), accepted


@pytest.mark.asyncio
class TestWontFixAcceptance:
    """Task 13113: a won't-fix acceptance retires a cancelled owner's row from the age
    backstop, and only that row, only while it is that cycle with that cancelled owner."""

    async def _accepted_cancelled_row(self, fx, test_id: str = A, owner: str = '9001',
                                      *, days: float = 4) -> None:
        seed_debt(fx.db_path, test_id=test_id, opened_at=_days_ago(days), owner_task_id=owner)
        fx.tasks.tasks[owner] = {'status': 'cancelled'}
        await _accept_as_wont_fix(fx.db_path, test_id, owner)

    async def test_an_accepted_row_is_neither_re_read_nor_filed(self, fx):
        await self._accepted_cancelled_row(fx)

        report = await fx.tick(_cfg())

        assert report == HealthPassReport(filed=(), deduped=0)
        assert _pending(fx.queue, NON_CONVERGENCE) == []
        assert fx.tasks.task_calls == []

    async def test_a_recurrence_in_a_cycle_that_never_alarmed_files_for_the_fresh_owner_once_it_stalls(
        self, fx,
    ):
        await self._accepted_cancelled_row(fx)
        assert await fx.tick(_cfg()) == HealthPassReport(filed=(), deduped=0)

        await _recur(fx)
        await _quiet_until_the_replacement_stalls(fx)
        report = await fx.tick(_cfg())

        (record,) = _pending(fx.queue, NON_CONVERGENCE)
        assert report == HealthPassReport(filed=(record.task_id,), deduped=0)
        assert A in record.summary
        assert 'deflake-1' in record.detail

    async def test_a_recurrence_in_a_cycle_whose_alarm_was_dismissed_files_for_the_fresh_owner_once_it_stalls(
        self, fx,
    ):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id='9001')
        fx.tasks.tasks['9001'] = {'status': 'cancelled'}
        await fx.tick(_cfg())
        (alarm,) = _pending(fx.queue, NON_CONVERGENCE)
        _dismiss(fx.queue, alarm)
        await _accept_as_wont_fix(fx.db_path, A, '9001')

        await _recur(fx)
        await _quiet_until_the_replacement_stalls(fx)
        report = await fx.tick(_cfg())

        (record,) = _pending(fx.queue, NON_CONVERGENCE)
        assert report == HealthPassReport(filed=(record.task_id,), deduped=0)
        assert record.task_id != alarm.task_id
        assert 'deflake-1' in record.detail
        assert 'open_count 1' in record.detail

    async def test_an_acceptance_of_an_earlier_cycle_does_not_cover_the_next(self, fx):
        await self._accepted_cancelled_row(fx)
        _reopen_as_cycle(fx.db_path, A, 2)

        report = await fx.tick(_cfg())

        (record,) = _pending(fx.queue, NON_CONVERGENCE)
        assert report == HealthPassReport(filed=(record.task_id,), deduped=0)
        assert 'open_count 2' in record.detail
        assert 'task 9001, cancelled or gone' in record.detail

    async def test_an_un_cancelled_owner_is_not_covered_by_its_acceptance(self, fx):
        await self._accepted_cancelled_row(fx)
        fx.tasks.tasks['9001'] = {'status': 'pending'}

        report = await fx.tick(_cfg())

        (record,) = _pending(fx.queue, NON_CONVERGENCE)
        assert report == HealthPassReport(filed=(record.task_id,), deduped=0)
        assert 'task 9001, open' in record.detail

    async def test_accepted_rows_take_no_slot_in_the_per_pass_cap(self, fx):
        cap = NON_CONVERGENCE_ROWS_PER_PASS
        for i in range(cap):
            await self._accepted_cancelled_row(
                fx, f'orchestrator/tests/test_cap.py::test_{i:03d}', str(8000 + i), days=5,
            )
        seed_debt(fx.db_path, test_id=B, opened_at=_days_ago(4), owner_task_id='9002')
        fx.tasks.tasks['9002'] = {'status': 'pending'}

        report = await fx.tick(_cfg())

        (record,) = _pending(fx.queue, NON_CONVERGENCE)
        assert report == HealthPassReport(filed=(record.task_id,), deduped=0)
        assert B in record.summary
        assert fx.tasks.task_calls == ['9002']


def _pre_owner_record(
    queue: EscalationQueue, test_id: str, open_count: int, owner: str, *, dismissed: bool,
) -> Escalation:
    """A class-2 record in the production shape the sweep wrote before task 13174 keyed
    the identity on the owner: the (test, cycle) task id, as files such as
    esc-flake-ledger-non-convergence-a34a7658183d8ecc-cycle-1-1.json carry it, naming its
    owner only in the evidence ref.  The task id is spelled here, not derived from
    flake_health, so the test pins compatibility with records already on disk."""
    token = hashlib.sha256(test_id.encode()).hexdigest()[:16]
    task_id = f'flake-ledger-non-convergence-{token}-cycle-{open_count}'
    record = Escalation(
        id=queue.make_id(task_id),
        task_id=task_id,
        agent_role=HEALTH_ESCALATION_ROLE,
        severity='critical',
        level=2,
        category=NON_CONVERGENCE,
        summary=f'Flake debt not converging: {test_id} open 4d (cycle {open_count}, backstop 3d)',
        detail=f'{test_id} has held open flake debt past the backstop. Owner: task {owner}.',
        evidence=[{
            'observation': f'{test_id} open 4d > 3d, open_count {open_count}',
            'measured_at': f'read at {NOW.isoformat()}',
            'ref': f'owner_task_id={owner}',
        }],
    )
    queue.submit(record)
    if dismissed:
        _dismiss(queue, record)
    return record


@pytest.mark.asyncio
class TestRecordsFiledBeforeOwnerKeying:
    """A class-2 record filed under the pre-13174 (test, cycle) task id keeps covering
    the owner its evidence names, and only that owner."""

    async def test_a_dismissed_pre_owner_record_covers_the_owner_it_names(self, fx):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id='9001')
        fx.tasks.tasks['9001'] = {'status': 'pending'}
        _pre_owner_record(fx.queue, A, 1, '9001', dismissed=True)

        report = await fx.tick(_cfg())

        assert report == HealthPassReport(filed=(), deduped=1)
        assert _pending(fx.queue, NON_CONVERGENCE) == []
        assert fx.tasks.task_calls == []

    async def test_a_pending_pre_owner_record_covers_the_owner_it_names(self, fx):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id='9001')
        fx.tasks.tasks['9001'] = {'status': 'pending'}
        old = _pre_owner_record(fx.queue, A, 1, '9001', dismissed=False)

        report = await fx.tick(_cfg())

        assert report == HealthPassReport(filed=(), deduped=1)
        assert [e.task_id for e in _pending(fx.queue, NON_CONVERGENCE)] == [old.task_id]

    async def test_a_pre_owner_record_for_a_replaced_owner_does_not_cover_the_replacement(
        self, fx,
    ):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id='9001')
        fx.tasks.tasks['9001'] = {'status': 'cancelled'}
        _pre_owner_record(fx.queue, A, 1, '9001', dismissed=True)
        await _accept_as_wont_fix(fx.db_path, A, '9001')
        assert await fx.tick(_cfg()) == HealthPassReport(filed=(), deduped=0)

        await _recur(fx)
        await _quiet_until_the_replacement_stalls(fx)
        report = await fx.tick(_cfg())

        (record,) = _pending(fx.queue, NON_CONVERGENCE)
        assert report == HealthPassReport(filed=(record.task_id,), deduped=0)
        assert 'deflake-1' in record.detail

    async def test_a_pending_pre_owner_record_for_a_replaced_owner_does_not_cover_the_replacement(
        self, fx,
    ):
        seed_debt(fx.db_path, test_id=A, opened_at=_days_ago(4), owner_task_id='9001')
        fx.tasks.tasks['9001'] = {'status': 'cancelled'}
        old = _pre_owner_record(fx.queue, A, 1, '9001', dismissed=False)
        await _accept_as_wont_fix(fx.db_path, A, '9001')

        await _recur(fx)
        await _quiet_until_the_replacement_stalls(fx)
        report = await fx.tick(_cfg())

        pending = {e.task_id: e for e in _pending(fx.queue, NON_CONVERGENCE)}
        (new_id,) = set(pending) - {old.task_id}
        assert report == HealthPassReport(filed=(new_id,), deduped=0)
        assert old.task_id in pending
        assert 'deflake-1' in pending[new_id].detail
