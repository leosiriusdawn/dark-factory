"""Tests for the flake-debt drain (task 6934, ε0; plans/offline-lane-red-path-prd.md D6).

The drain turns each due item an observation left on the ledger's due list into one
``open_debt`` call, then settles or backs off the item.  Every assertion reads a public
surface: the ledger's readers, the pass report, a real ``EscalationQueue`` and the fakes'
own records.  The ledger is never faked.

This file imports no lane module and no ``git_ops`` — the ancestry port is faked here —
so the merge-lane ratchet does not sweep it.  Every async class carries
``@pytest.mark.asyncio`` (strict mode; see test_flake_ledger.py's module docstring).
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import threading
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _flake_golden import merge_gate_regression_detail
from _flake_ledger_fakes import FakeLedgerTaskClient, RecordingQueue
from escalation.filing import SentinelSubject, subject_for
from escalation.models import Sentinel
from escalation.queue import EscalationQueue
from shared.task_deferral import UntilConditionDeferral, record_to_json
from shared.task_submit import SubmitOutcome

from orchestrator import flake_debt_drain
from orchestrator.failing_test_owner import FAILING_TEST_KEYS, FailingTest, owner_metadata
from orchestrator.flake_debt_drain import (
    REGRESSED_AFTER_RESOLUTION,
    STALE_DUE_ESCALATION_ROLE,
    STALE_DUE_ESCALATION_SENTINEL,
    AncestryPort,
    DrainPassReport,
    DrainStop,
    DueFailure,
    call_site_evidence,
    run_drain_pass,
)
from orchestrator.flake_ledger import (
    NEVER_WIDEN_A_TIMEOUT,
    DebtContext,
    DebtTrigger,
    DueItem,
    DueRow,
    FlakeCallSite,
    FlakeLedgerTaskClient,
    build_deflake_task_arguments,
    debt_context_to_json,
    enqueue_debt,
    list_open_debt,
    open_debt,
    read_debt,
    read_due_items,
    resolve_debt,
)

T0 = datetime(2026, 10, 18, 12, 0, tzinfo=UTC)
_FAR = T0 + timedelta(days=3650)
PROJECT = 'dark_factory'
TASK_ID = '7001'
A = 'orchestrator/tests/test_x.py::test_a'
B = 'orchestrator/tests/test_x.py::test_b'
C = 'orchestrator/tests/test_x.py::test_c'
FIX = 'f1' * 20
STALE_HEAD = 'a' * 40
GOOD_HEAD = 'b' * 40
UNREAD_HEAD = 'c' * 40


class _RaisingTaskClient:
    """A client whose every method raises: a partial or broken adapter."""

    async def submit_task(self, arguments: dict) -> SubmitOutcome:
        raise RuntimeError('submit_task exploded')

    async def get_statuses(self, ids: list[str]) -> tuple[dict[str, str], Exception | None]:
        raise RuntimeError('get_statuses exploded')

    async def get_task(self, task_id: str) -> tuple[dict | None, Exception | None]:
        raise RuntimeError('get_task exploded')

    async def commit_planning(self, task_ids: list[str]) -> None:
        raise RuntimeError('commit_planning exploded')

    async def find_tasks_by_metadata(
        self, key: str, value: str | None, statuses: Sequence[str], *, include_value: bool = False,
    ) -> tuple[list[dict], Exception | None]:
        raise RuntimeError('find_tasks_by_metadata exploded')

    async def merge_task_metadata(
        self, task_id: str, metadata: dict, *, additive: bool,
    ) -> Exception | None:
        raise RuntimeError('merge_task_metadata exploded')


class _FakeAncestry:
    """The drain's ancestry port: ``{(commit, head): True | False | None}``, *default* for
    any other pair, every call recorded."""

    def __init__(
        self, answers: dict[tuple[str, str], bool | None] | None = None, *, default: bool = True,
    ) -> None:
        self.answers = dict(answers or {})
        self.default = default
        self.calls: list[tuple[str, str]] = []

    async def is_ancestor_checked(self, ancestor: str, descendant: str) -> bool | None:
        self.calls.append((ancestor, descendant))
        return self.answers.get((ancestor, descendant), self.default)


class _ThreadRecordingQueue(RecordingQueue):
    """A recording queue that also keeps the thread each submit ran on, by record id."""

    def __init__(self, queue_dir: Path) -> None:
        super().__init__(queue_dir)
        self.submit_threads: dict[str, int] = {}

    def submit(self, escalation) -> str:
        self.submit_threads[escalation.id] = threading.get_ident()
        return super().submit(escalation)


class _Clock:
    def __init__(self, now: datetime = T0) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, delta: timedelta) -> None:
        self.now += delta


def _db(tmp_path: Path) -> Path:
    return tmp_path / 'runs.db'


def _observed(n: int) -> str:
    return (T0 - timedelta(hours=1) + timedelta(seconds=n)).isoformat()


def _enqueue(
    db: Path, test_id: str, n: int, *, at: datetime, head: str | None = GOOD_HEAD,
    call_site: str = 'merge_gate', context: str = '{}',
) -> None:
    enqueue_debt(
        db,
        PROJECT,
        [DueItem(test_id, _observed(n), call_site, head, TASK_ID, context)],
        now=at,
    )


def _items(db: Path) -> list[DueRow]:
    items = read_due_items(db, now=_FAR, limit=10_000)
    assert items is not None
    return items


def _item(db: Path, test_id: str) -> DueRow:
    (item,) = [i for i in _items(db) if i.test_id == test_id]
    return item


async def _pass(
    db: Path,
    client: FlakeLedgerTaskClient,
    clock: _Clock,
    *,
    git: AncestryPort | None = None,
    queue: EscalationQueue | None = None,
) -> DrainPassReport:
    return await run_drain_pass(
        db, PROJECT, task_client=client, git=git, escalation_queue=queue, clock=clock,
    )


async def _owned(db: Path, client: FakeLedgerTaskClient, clock: _Clock, test_id: str, n: int) -> str:
    """Open *test_id*'s first cycle through the drain and return its owner."""
    _enqueue(db, test_id, n, at=clock.now)
    await _pass(db, client, clock)
    row = read_debt(db, test_id)
    assert row is not None and row.owner_task_id is not None, row
    return row.owner_task_id


@pytest.mark.asyncio
class TestFakeConformance:
    async def test_the_fakes_satisfy_their_protocols_statically(self) -> None:
        client: FlakeLedgerTaskClient = FakeLedgerTaskClient()
        git: AncestryPort = _FakeAncestry()
        assert await client.get_statuses(['x']) == ({}, None)
        assert await git.is_ancestor_checked('a', 'b') is True


@pytest.mark.asyncio
class TestDrainFilesTheOwner:
    async def test_an_enqueued_item_gets_an_owner_and_leaves_the_list(self, tmp_path: Path) -> None:
        db, clock = _db(tmp_path), _Clock()
        client = FakeLedgerTaskClient(status_after_submit='deferred')
        _enqueue(db, A, 0, at=clock.now)

        report = await _pass(db, client, clock)

        assert report == DrainPassReport(attempted=1, settled=1, failed=0, stop=None)
        row = read_debt(db, A)
        assert row is not None and row.owner_task_id == 'deflake-1'
        assert client.status('deflake-1') == 'pending'
        assert _items(db) == []

    async def test_a_deferred_owner_stays_due_and_the_retry_completes_it(
        self, tmp_path: Path,
    ) -> None:
        db, clock = _db(tmp_path), _Clock()
        client = FakeLedgerTaskClient(status_after_submit='deferred', planning_commits=False)
        _enqueue(db, A, 0, at=clock.now)

        await _pass(db, client, clock)

        item = _item(db, A)
        assert (item.attempts, item.last_error) == (1, DueFailure.OWNER_DEFERRED.value)
        client.planning_commits = True
        clock.advance(timedelta(minutes=6))
        await _pass(db, client, clock)

        assert _items(db) == []
        assert client.filed == ['deflake-1'], 'the retry completes the owner, files no second'
        assert client.status('deflake-1') == 'pending'

    async def test_an_owner_held_by_its_deferral_settles_the_item(
        self, tmp_path: Path,
    ) -> None:
        """An owner parked by an until_condition hold answers for its debt: the ledger
        keeps it and commits nothing, so the drain's verdict is the ledger's and the item
        settles rather than retrying OWNER_DEFERRED until the hold is lifted."""
        db, clock = _db(tmp_path), _Clock()
        held = UntilConditionDeferral(
            condition='the flaky fixture is rewritten upstream',
            deferred_at=clock.now,
            stamped_at=clock.now,
            stamped_by='claude-interactive',
        )
        client = FakeLedgerTaskClient(
            status_after_submit='deferred',
            planning_commits=False,
            deferrals={'deflake-1': record_to_json(held)},
        )
        _enqueue(db, A, 0, at=clock.now)

        report = await _pass(db, client, clock)

        assert report.settled == 1
        assert _items(db) == []
        assert client.filed == ['deflake-1'], 'a held owner is kept, never refiled'
        assert client.status('deflake-1') == 'deferred'
        row = read_debt(db, A)
        assert row is not None and row.owner_task_id == 'deflake-1'

    async def test_a_failed_filing_stays_due_until_the_backoff_and_files_once(
        self, tmp_path: Path,
    ) -> None:
        db, clock = _db(tmp_path), _Clock()
        client = FakeLedgerTaskClient(unreachable=True)
        _enqueue(db, A, 0, at=clock.now)

        assert (await _pass(db, client, clock)).failed == 1
        client.unreachable = False
        clock.advance(timedelta(minutes=1))
        assert (await _pass(db, client, clock)).attempted == 0, 'not retried before the backoff'
        clock.advance(timedelta(minutes=5))
        assert (await _pass(db, client, clock)).settled == 1

        assert client.filed == ['deflake-1']
        row = read_debt(db, A)
        assert row is not None and row.owner_task_id == 'deflake-1'
        assert _items(db) == []

    async def test_a_drain_cut_off_after_the_owner_pointer_files_no_second_task(
        self, tmp_path: Path,
    ) -> None:
        db, clock = _db(tmp_path), _Clock()
        client = FakeLedgerTaskClient(status_after_submit='deferred', commit_hangs=True)
        _enqueue(db, A, 0, at=clock.now)

        drain = asyncio.create_task(_pass(db, client, clock))
        await client.commit_entered.wait()
        drain.cancel()
        with pytest.raises(asyncio.CancelledError):
            await drain

        row = read_debt(db, A)
        assert row is not None and row.owner_task_id == 'deflake-1', 'the pointer is written'
        assert [i.attempts for i in _items(db)] == [0], 'the item is still listed'
        assert len(client.submit_calls) == 1

        client.commit_hangs = False
        await _pass(db, client, clock)

        assert len(client.submit_calls) == 1, 'the retry completes the owner, files no second'
        assert client.status('deflake-1') == 'pending'
        assert _items(db) == []

    async def test_more_than_a_pass_of_items_take_two_passes_and_lose_none(
        self, tmp_path: Path,
    ) -> None:
        db, clock = _db(tmp_path), _Clock()
        client = FakeLedgerTaskClient()
        tests = [f'orchestrator/tests/test_many.py::test_{i:02d}' for i in range(60)]
        for i, test_id in enumerate(tests):
            _enqueue(db, test_id, i, at=clock.now)

        first = await _pass(db, client, clock)
        assert (first.attempted, first.settled) == (50, 50)
        assert len(_items(db)) == 10
        second = await _pass(db, client, clock)
        assert (second.attempted, second.settled) == (10, 10)

        assert _items(db) == []
        owners = {test_id: getattr(read_debt(db, test_id), 'owner_task_id', None) for test_id in tests}
        assert all(owners.values()), owners
        assert len(set(owners.values())) == 60

    async def test_an_item_with_no_head_runs_no_stale_head_check(self, tmp_path: Path) -> None:
        db, clock = _db(tmp_path), _Clock()
        client, git = FakeLedgerTaskClient(), _FakeAncestry(default=False)
        queue = RecordingQueue(tmp_path / 'queue')
        owner = await _owned(db, client, clock, A, 0)
        client.finish(owner, commit=FIX)
        _enqueue(db, A, 1, at=clock.now, head=None)

        await _pass(db, client, clock, git=git, queue=queue)

        assert git.calls == []
        row = read_debt(db, A)
        assert row is not None and row.open_count == 2, 'no head is no check: it re-enters'
        assert len(queue.regressions()) == 1


@pytest.mark.asyncio
class TestRegressionFromTheDrain:
    """Task η's ``regressed_after_resolution`` escalation, now raised from the drain:
    born at level 2, ``critical``, deduped per (test, cycle), the wording unchanged, the
    head and observing task taken from the due item."""

    async def _regress(
        self, db: Path, client: FakeLedgerTaskClient, clock: _Clock, queue, test_id: str = A,
        *, n: int = 0, commit: str | None = FIX,
    ) -> None:
        """Cycle 1 for *test_id*, its owner finished with *commit*, then a re-entry."""
        owner = await _owned(db, client, clock, test_id, n)
        client.finish(owner, commit=commit)
        _enqueue(db, test_id, n + 1, at=clock.now)
        await _pass(db, client, clock, queue=queue)

    async def test_a_re_entry_raises_one_l2_citing_the_fix_and_the_item(
        self, tmp_path: Path,
    ) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        queue = RecordingQueue(tmp_path / 'queue')

        await self._regress(db, client, clock, queue)

        row = read_debt(db, A)
        assert row is not None and row.open_count == 2 and row.owner_task_id == 'deflake-2'
        (esc,) = queue.regressions()
        assert (esc.level, esc.severity, esc.agent_role) == (
            2, 'critical', 'orchestrator-flake-ledger',
        )
        assert REGRESSED_AFTER_RESOLUTION == 'regressed_after_resolution'
        assert esc.summary == f'Flake regressed after its fix: {A} re-entered flake debt (cycle 2)'
        assert esc.detail.startswith(
            f'{A} flaked again after its de-flake fix landed. The flake ledger closed its debt '
            'cycle when the de-flake task was observed done, and a merge-gate suppression has '
            'now RE-OPENED it: this is cycle 2 of the same debt, and the fix below did not hold.'
        ), esc.detail
        for line in (
            f'  prior resolving commit:  {FIX}\n',
            f'  prior resolved_at:       {row.prior_resolved_at}  (when the ledger OBSERVED',
            f'  opened_at:               {row.opened_at}\n',
            '  open_count:              2\n',
            f'  observed at merge_sha:   {GOOD_HEAD}\n',
            f'  observing task_id:       {TASK_ID}\n',
            f'  observed_at:             {_observed(1)}\n',
            NEVER_WIDEN_A_TIMEOUT,
        ):
            assert line in esc.detail, (line, esc.detail)
        assert any(FIX in entry['ref'] for entry in esc.evidence), esc.evidence
        assert _items(db) == []

    async def test_a_merge_gate_re_entry_detail_is_byte_identical(self, tmp_path: Path) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        queue = RecordingQueue(tmp_path / 'queue')
        owner = await _owned(db, client, clock, A, 0)
        client.finish(owner, commit=FIX)
        _enqueue(db, A, 1, at=clock.now)
        item = _item(db, A)

        await _pass(db, client, clock, queue=queue)

        row = read_debt(db, A)
        assert row is not None
        (esc,) = queue.regressions()
        assert esc.detail == merge_gate_regression_detail(row, item)
        assert esc.evidence[0] == {
            'observation': (
                f'{A} re-entered flake debt: open_count 2, prior cycle resolved at '
                f'{row.prior_resolved_at}'
            ),
            'measured_at': f'opened_at={row.opened_at}',
            'ref': f'prior_resolving_commit={FIX}',
        }
        assert esc.evidence[1] == {
            'observation': 're-entry observed at call site merge_gate',
            'measured_at': f'observed_at={item.observed_at}',
            'ref': 'call_site=merge_gate',
        }
        assert len(esc.evidence) == 2
        assert (esc.category, esc.agent_role, esc.severity, esc.level) == (
            REGRESSED_AFTER_RESOLUTION, 'orchestrator-flake-ledger', 'critical', 2,
        )
        assert esc.task_id == f'flake-regressed-after-resolution:{A}:cycle-2'
        assert esc.summary == f'Flake regressed after its fix: {A} re-entered flake debt (cycle 2)'

    async def test_an_item_context_reaches_the_filed_task(self, tmp_path: Path) -> None:
        import dataclasses

        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        cleared = DebtContext(
            call_site=FlakeCallSite.offline_lane,
            trigger=DebtTrigger.cleared,
            command='qdrant-integration',
            heads=(GOOD_HEAD,),
            pass_ids=('p1',),
        )
        _enqueue(
            db, A, 0, at=clock.now, call_site='offline_lane', context=debt_context_to_json(cleared),
        )

        await _pass(db, client, clock)

        row = read_debt(db, A)
        assert row is not None
        (block,) = client.submit_calls
        assert block == build_deflake_task_arguments(
            dataclasses.replace(row, owner_task_id=None), cleared,
        )
        assert block['title'].endswith(', cycle 1')
        assert (
            block['metadata']['flake_debt_call_site'],
            block['metadata']['flake_debt_trigger'],
            block['metadata']['flake_debt_command'],
        ) == ('offline_lane', 'cleared', 'qdrant-integration')

    async def test_an_empty_context_files_the_merge_gate_text(self, tmp_path: Path) -> None:
        import dataclasses

        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        _enqueue(db, A, 0, at=clock.now, context='{}')

        await _pass(db, client, clock)

        row = read_debt(db, A)
        assert row is not None
        assert client.submit_calls == [
            build_deflake_task_arguments(dataclasses.replace(row, owner_task_id=None)),
        ]

    async def test_a_malformed_context_still_gets_an_owner(self, tmp_path: Path, caplog) -> None:
        """The owner invariant (§5.9) outranks the wording."""
        import dataclasses

        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        _enqueue(db, A, 0, at=clock.now, call_site='offline_lane', context='{"call_site": 1}')

        with caplog.at_level(logging.WARNING, logger='orchestrator.flake_ledger'):
            report = await _pass(db, client, clock)

        row = read_debt(db, A)
        assert row is not None and row.owner_task_id == 'deflake-1'
        assert client.submit_calls == [
            build_deflake_task_arguments(dataclasses.replace(row, owner_task_id=None)),
        ]
        assert report.settled == 1 and _items(db) == []
        assert 'debt context' in caplog.text

    async def test_a_call_site_with_no_row_is_worded_neutrally(self, tmp_path: Path) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        queue = RecordingQueue(tmp_path / 'queue')
        owner = await _owned(db, client, clock, A, 0)
        client.finish(owner, commit=FIX)
        _enqueue(db, A, 1, at=clock.now, call_site='main_probe')
        item = _item(db, A)

        await _pass(db, client, clock, queue=queue)

        (esc,) = queue.regressions()
        assert 'main_probe' in esc.detail
        assert 'merge-gate suppression' not in esc.detail
        assert call_site_evidence('main_probe', observed_at=item.observed_at) in esc.evidence

    async def test_a_context_naming_another_call_site_is_dropped(
        self, tmp_path: Path, caplog,
    ) -> None:
        """The item's call site is the one source: a merge-gate item carrying a lane
        context is filed and escalated as the merge gate's, never half of each."""
        import dataclasses

        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        queue = RecordingQueue(tmp_path / 'queue')
        owner = await _owned(db, client, clock, A, 0)
        client.finish(owner, commit=FIX)
        lane = DebtContext(call_site=FlakeCallSite.offline_lane, trigger=DebtTrigger.cleared)
        _enqueue(db, A, 1, at=clock.now, context=debt_context_to_json(lane))
        item = _item(db, A)

        with caplog.at_level(logging.WARNING, logger='orchestrator.flake_ledger'):
            await _pass(db, client, clock, queue=queue)

        row = read_debt(db, A)
        assert row is not None
        assert client.submit_calls[-1] == build_deflake_task_arguments(
            dataclasses.replace(row, owner_task_id=None),
        )
        (esc,) = queue.regressions()
        assert esc.detail == merge_gate_regression_detail(row, item)
        assert 'call_site=offline_lane on a due item at call_site=merge_gate' in caplog.text

    async def test_a_failed_first_filing_and_a_hand_resolve_still_raise_one_escalation(
        self, tmp_path: Path,
    ) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        queue = RecordingQueue(tmp_path / 'queue')
        owner = await _owned(db, client, clock, A, 0)
        client.finish(owner, commit=FIX)
        _enqueue(db, A, 1, at=clock.now)
        client.submit_raises = ConnectionError('fused-memory went away mid-filing')

        await _pass(db, client, clock, queue=queue)

        (esc,) = queue.regressions()
        assert _item(db, A).last_error == DueFailure.TASK_CLIENT_FAILED.value
        queue.resolve(esc.id, 'looked at it by hand', resolved_by='interactive', resolution_class='actionable')
        client.submit_raises = None
        clock.advance(timedelta(minutes=6))
        await _pass(db, client, clock, queue=queue)

        assert len(queue.regressions()) == 1, 'the retry is not a second re-entry'
        assert client.filed == [owner, 'deflake-2'], 'one task for the new cycle'
        row = read_debt(db, A)
        assert row is not None and row.open_count == 2 and row.owner_task_id == 'deflake-2'
        assert _items(db) == []

    async def test_each_test_and_cycle_dedups_on_its_own_sentinel(self, tmp_path: Path) -> None:
        clock = _Clock()
        queue = RecordingQueue(tmp_path / 'queue')
        db, client = _db(tmp_path), FakeLedgerTaskClient()
        await self._regress(db, client, clock, queue)
        replay_db = tmp_path / 'replay' / 'runs.db'
        await self._regress(replay_db, FakeLedgerTaskClient(), clock, queue)
        client.finish('deflake-2', commit='e' * 40)
        _enqueue(db, A, 2, at=clock.now)
        await _pass(db, client, clock, queue=queue)
        await self._regress(db, client, clock, queue, B, n=10, commit='d' * 40)

        filed = [(e.task_id, e.summary, e.evidence[0]['ref']) for e in queue.regressions()]
        assert len(filed) == 3, filed
        for (task_id, summary, ref), (test_id, cycle, commit) in zip(
            filed, [(A, 2, FIX), (A, 3, 'e' * 40), (B, 2, 'd' * 40)], strict=True,
        ):
            assert test_id in task_id and f'cycle-{cycle}' in task_id, task_id
            assert f'(cycle {cycle})' in summary, summary
            assert commit in ref, ref

    async def test_the_regression_is_written_off_the_loop_through_the_registered_prefix(
        self, tmp_path: Path,
    ) -> None:
        loop_thread = threading.get_ident()
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        queue = _ThreadRecordingQueue(tmp_path / 'queue')

        await self._regress(db, client, clock, queue)

        (esc,) = queue.regressions()
        assert queue.submit_threads[esc.id] != loop_thread
        assert (esc.level, esc.severity, esc.agent_role) == (
            2, 'critical', 'orchestrator-flake-ledger',
        )
        assert esc.task_id == f'flake-regressed-after-resolution:{A}:cycle-2'
        assert esc.id.startswith('esc-flake-regressed-after-resolution-'), esc.id
        subject = subject_for(esc.task_id)
        assert isinstance(subject, SentinelSubject)
        assert subject.sentinel is Sentinel.FLAKE_REGRESSED_AFTER_RESOLUTION

    async def test_a_commitless_resolution_is_named_as_such(self, tmp_path: Path) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        queue = RecordingQueue(tmp_path / 'queue')

        await self._regress(db, client, clock, queue, commit=None)

        (esc,) = queue.regressions()
        assert 'none recorded' in esc.detail, esc.detail
        assert 'None' not in esc.detail, esc.detail
        assert all('None' not in entry['ref'] for entry in esc.evidence), esc.evidence

    async def test_no_queue_still_re_enters_and_is_loud(self, tmp_path: Path, caplog) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()

        with caplog.at_level(logging.WARNING, logger='orchestrator.flake_debt_drain'):
            await self._regress(db, client, clock, None)

        row = read_debt(db, A)
        assert row is not None and row.open_count == 2
        warned = [
            r.getMessage() for r in caplog.records
            if r.levelno == logging.WARNING and r.name == 'orchestrator.flake_debt_drain'
        ]
        assert len(warned) == 1, caplog.text
        assert A in warned[0] and REGRESSED_AFTER_RESOLUTION in warned[0]
        assert GOOD_HEAD in warned[0] and TASK_ID in warned[0]

    async def test_a_first_item_and_a_repeat_raise_no_regression(self, tmp_path: Path) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        queue = RecordingQueue(tmp_path / 'queue')

        await _owned(db, client, clock, A, 0)
        _enqueue(db, A, 1, at=clock.now)
        await _pass(db, client, clock, queue=queue)

        row = read_debt(db, A)
        assert row is not None and row.open_count == 1
        assert queue.submitted == []
        assert client.filed == ['deflake-1']

    async def test_a_raising_queue_costs_only_the_regression_signal(
        self, tmp_path: Path, caplog,
    ) -> None:
        class _RaisingQueue(RecordingQueue):
            def submit(self, escalation) -> str:
                raise RuntimeError('escalation queue unavailable')

        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()

        with caplog.at_level(logging.WARNING):
            await self._regress(db, client, clock, _RaisingQueue(tmp_path / 'queue'))

        row = read_debt(db, A)
        assert row is not None and row.open_count == 2 and row.owner_task_id == 'deflake-2'
        assert _items(db) == []
        assert 'escalation queue unavailable' in caplog.text


@pytest.mark.asyncio
class TestStaleHead:
    """PRD D6: evidence from a head that lacks a finished de-flake owner's fix closes
    that owner's cycle and never re-opens it as a regression (scenario 40)."""

    async def test_merge_gate_form_closes_the_cycle_and_a_fixed_head_re_enters_once(
        self, tmp_path: Path,
    ) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        git = _FakeAncestry({(FIX, STALE_HEAD): False, (FIX, GOOD_HEAD): True})
        queue = RecordingQueue(tmp_path / 'queue')
        owner = await _owned(db, client, clock, A, 0)
        client.finish(owner, commit=FIX)
        _enqueue(db, A, 1, at=clock.now, head=STALE_HEAD)

        await _pass(db, client, clock, git=git, queue=queue)

        row = read_debt(db, A)
        assert row is not None
        assert row.resolved_at is not None and row.open_count == 1
        assert row.prior_resolving_commit == FIX
        assert queue.submitted == []
        assert _items(db) == []
        assert client.filed == [owner]

        _enqueue(db, A, 2, at=clock.now, head=GOOD_HEAD)
        await _pass(db, client, clock, git=git, queue=queue)

        row = read_debt(db, A)
        assert row is not None and row.open_count == 2 and row.resolved_at is None
        assert len(queue.regressions()) == 1
        assert client.filed == [owner, 'deflake-2']

    async def test_a_re_entry_files_under_a_title_the_store_does_not_fold_onto_the_done_owner(
        self, tmp_path: Path,
    ) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient(folds_titles=True)
        git = _FakeAncestry({(FIX, GOOD_HEAD): True})
        owner = await _owned(db, client, clock, A, 0)
        client.finish(owner, commit=FIX)
        _enqueue(db, A, 1, at=clock.now, head=GOOD_HEAD)

        report = await _pass(db, client, clock, git=git, queue=RecordingQueue(tmp_path / 'queue'))

        row = read_debt(db, A)
        assert row is not None and row.open_count == 2
        assert row.owner_task_id == 'deflake-2', 'the new cycle has its own owner'
        assert (report.failed, report.stop) == (0, None) and _items(db) == []

    async def test_drain_timing_form_an_owner_done_after_the_enqueue_closes_the_cycle(
        self, tmp_path: Path,
    ) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        git = _FakeAncestry({(FIX, STALE_HEAD): False})
        queue = RecordingQueue(tmp_path / 'queue')
        owner = await _owned(db, client, clock, A, 0)
        _enqueue(db, A, 1, at=clock.now, head=STALE_HEAD)
        client.finish(owner, commit=FIX)

        await _pass(db, client, clock, git=git, queue=queue)

        row = read_debt(db, A)
        assert row is not None and row.resolved_at is not None and row.open_count == 1
        assert queue.submitted == []
        assert _items(db) == []

    async def test_a_second_stale_item_of_a_closed_cycle_is_dropped(self, tmp_path: Path) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        git = _FakeAncestry({(FIX, STALE_HEAD): False})
        queue = RecordingQueue(tmp_path / 'queue')
        owner = await _owned(db, client, clock, A, 0)
        client.finish(owner, commit=FIX)
        _enqueue(db, A, 1, at=clock.now, head=STALE_HEAD)
        _enqueue(db, A, 2, at=clock.now, head=STALE_HEAD)

        report = await _pass(db, client, clock, git=git, queue=queue)

        assert (report.attempted, report.settled) == (2, 2)
        row = read_debt(db, A)
        assert row is not None and row.resolved_at is not None and row.open_count == 1
        assert queue.submitted == []
        assert _items(db) == []
        assert git.calls == [(FIX, STALE_HEAD), (FIX, STALE_HEAD)]

    async def test_a_closed_cycle_with_no_recorded_commit_re_enters(self, tmp_path: Path) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        git = _FakeAncestry(default=False)
        queue = RecordingQueue(tmp_path / 'queue')
        owner = await _owned(db, client, clock, A, 0)
        client.finish(owner)
        assert await resolve_debt(db, PROJECT, A, task_client=client)
        _enqueue(db, A, 1, at=clock.now, head=STALE_HEAD)

        await _pass(db, client, clock, git=git, queue=queue)

        row = read_debt(db, A)
        assert row is not None and row.open_count == 2, 'no fix commit counts as contained'
        assert git.calls == []
        assert len(queue.regressions()) == 1

    @pytest.mark.parametrize('form', ['open_row', 'resolved_row'])
    async def test_an_unreadable_ancestry_leaves_the_item_due_and_the_row_unchanged(
        self, tmp_path: Path, form: str,
    ) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        git = _FakeAncestry({(FIX, UNREAD_HEAD): None})
        queue = RecordingQueue(tmp_path / 'queue')
        owner = await _owned(db, client, clock, A, 0)
        client.finish(owner, commit=FIX)
        if form == 'resolved_row':
            assert await resolve_debt(db, PROJECT, A, task_client=client)
        _enqueue(db, A, 1, at=clock.now, head=UNREAD_HEAD)
        before = read_debt(db, A)

        await _pass(db, client, clock, git=git, queue=queue)

        assert read_debt(db, A) == before
        item = _item(db, A)
        assert (item.attempts, item.last_error) == (1, DueFailure.ANCESTRY_UNREADABLE.value)
        assert queue.submitted == []


@pytest.mark.asyncio
class TestPassBounds:
    async def test_a_tests_later_item_waits_while_its_earlier_one_fails(
        self, tmp_path: Path,
    ) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        git = _FakeAncestry({(FIX, UNREAD_HEAD): None})
        owner = await _owned(db, client, clock, A, 0)
        client.finish(owner, commit=FIX)
        assert await resolve_debt(db, PROJECT, A, task_client=client)
        _enqueue(db, A, 1, at=clock.now, head=UNREAD_HEAD)
        _enqueue(db, A, 2, at=clock.now, head=GOOD_HEAD)
        _enqueue(db, B, 3, at=clock.now, head=None)

        within = await _pass(db, client, clock, git=git)

        assert (within.attempted, within.settled, within.failed) == (2, 1, 1)
        assert [(i.observed_at, i.attempts) for i in _items(db)] == [
            (_observed(1), 1), (_observed(2), 0),
        ]
        clock.advance(timedelta(minutes=1))
        across = await _pass(db, client, clock, git=git)
        assert across.attempted == 0, 'the later item waits behind the backed-off one'
        assert [i.attempts for i in _items(db)] == [1, 0]

        git.answers[(FIX, UNREAD_HEAD)] = True
        clock.advance(timedelta(minutes=5))
        assert (await _pass(db, client, clock, git=git)).settled == 2
        assert _items(db) == []

    async def test_the_backoff_doubles_to_an_hour(self, tmp_path: Path) -> None:
        db, clock = _db(tmp_path), _Clock()
        client = FakeLedgerTaskClient(unreachable=True)
        _enqueue(db, A, 0, at=clock.now)

        delays = []
        for _ in range(6):
            await _pass(db, client, clock)
            due = datetime.fromisoformat(_item(db, A).next_attempt_at)
            delays.append(due - clock.now)
            clock.now = due

        assert delays == [timedelta(minutes=m) for m in (5, 10, 20, 40, 60, 60)]
        assert _item(db, A).attempts == 6

    async def test_a_pass_stops_at_the_first_transport_failure(self, tmp_path: Path) -> None:
        db, clock = _db(tmp_path), _Clock()
        client = FakeLedgerTaskClient(unreachable=True)
        for n, test_id in enumerate((A, B, C)):
            _enqueue(db, test_id, n, at=clock.now)

        report = await _pass(db, client, clock)

        assert report == DrainPassReport(
            attempted=1, settled=0, failed=1, stop=DrainStop.TASK_CLIENT_FAILED,
        )
        assert {i.test_id: i.attempts for i in _items(db)} == {A: 1, B: 0, C: 0}

    async def test_a_pass_stops_at_its_time_budget(self, tmp_path: Path) -> None:
        db, clock = _db(tmp_path), _Clock()
        client = FakeLedgerTaskClient(on_call=lambda: clock.advance(timedelta(minutes=2)))
        for n, test_id in enumerate((A, B, C)):
            _enqueue(db, test_id, n, at=clock.now)

        report = await _pass(db, client, clock)

        assert report == DrainPassReport(attempted=1, settled=1, failed=0, stop=DrainStop.BUDGET)
        assert {i.test_id: i.attempts for i in _items(db)} == {B: 0, C: 0}

    async def test_a_pass_never_raises(self, tmp_path: Path) -> None:
        db, clock = _db(tmp_path), _Clock()
        _enqueue(db, A, 0, at=clock.now)

        broken: FlakeLedgerTaskClient = _RaisingTaskClient()
        raising = await _pass(db, broken, clock)

        assert (raising.failed, raising.stop) == (1, DrainStop.TASK_CLIENT_FAILED)
        assert _item(db, A).last_error == DueFailure.TASK_CLIENT_FAILED.value
        unopenable = tmp_path / 'not-a-db'
        unopenable.mkdir()
        assert await _pass(unopenable, FakeLedgerTaskClient(), clock) == DrainPassReport(
            0, 0, 0, DrainStop.LEDGER_UNREADABLE,
        )


@pytest.mark.asyncio
class TestStaleItemEscalation:
    """Scenario 41, merge-gate half: fused-memory unreachable, then answering."""

    async def test_one_record_names_the_stale_items_and_the_drain_resolves_it(
        self, tmp_path: Path,
    ) -> None:
        db, clock = _db(tmp_path), _Clock()
        client = FakeLedgerTaskClient(unreachable=True)
        queue = RecordingQueue(tmp_path / 'queue')

        async def _at(minutes: int) -> None:
            clock.now = T0 + timedelta(minutes=minutes)
            await _pass(db, client, clock, queue=queue)

        _enqueue(db, A, 0, at=T0)
        await _at(0)
        await _at(29)
        assert queue.stale_records() == [], 'nothing escalates before 30 minutes'

        await _at(31)
        (first,) = queue.stale_records()
        assert (first.level, first.severity, first.category, first.agent_role) == (
            1, 'blocking', 'infra_issue', STALE_DUE_ESCALATION_ROLE,
        )
        assert first.summary.startswith('1 flake-debt item(s) waiting over 30 min'), first.summary
        assert A in first.summary and T0.isoformat() in first.summary
        assert DueFailure.TASK_CLIENT_FAILED.value in first.summary
        assert _item(db, A).escalation_id == first.id

        await _at(32)
        record = queue.get(first.id)
        assert record is not None and record.amendments == [], 'no change appends nothing'

        queue.resolve(first.id, 'looked at it by hand', resolved_by='interactive')
        await _at(33)
        assert queue.stale_records() == [], 'not re-opened for the items it named'

        _enqueue(db, B, 1, at=T0 + timedelta(minutes=33))
        await _at(65)
        (second,) = queue.stale_records()
        assert second.id != first.id
        assert second.summary.startswith('2 flake-debt item(s)'), second.summary
        assert _item(db, B).escalation_id == second.id
        await _at(66)
        record = queue.get(second.id)
        assert record is not None and record.amendments == []

        _enqueue(db, C, 2, at=T0 + timedelta(minutes=66))
        await _at(97)
        record = queue.get(second.id)
        assert record is not None and len(record.amendments) == 1, 'a changed summary amends'
        assert record.amendments[-1]['summary'].startswith('3 flake-debt item(s)')
        assert _item(db, C).escalation_id == second.id

        client.unreachable = False
        await _at(140)
        assert _items(db) == []
        for test_id in (A, B, C):
            row = read_debt(db, test_id)
            assert row is not None and row.owner_task_id is not None, row
        await _at(141)

        assert queue.stale_records() == []
        resolved = queue.get(second.id)
        assert resolved is not None and resolved.status == 'resolved'
        assert resolved.resolved_by == STALE_DUE_ESCALATION_ROLE
        assert len([e for e in queue.submitted if e.task_id == STALE_DUE_ESCALATION_SENTINEL]) == 2

    async def test_the_stale_record_is_written_off_the_loop_carrying_the_claimant(
        self, tmp_path: Path,
    ) -> None:
        loop_thread = threading.get_ident()
        db, clock = _db(tmp_path), _Clock(T0 + timedelta(minutes=31))
        client = FakeLedgerTaskClient(unreachable=True)
        queue = _ThreadRecordingQueue(tmp_path / 'queue')
        _enqueue(db, A, 0, at=T0)

        await run_drain_pass(
            db, PROJECT, task_client=client, git=None, escalation_queue=queue,
            filing_claimant_run_id='run-9810', clock=clock,
        )

        (stale,) = queue.stale_records()
        assert queue.submit_threads[stale.id] != loop_thread
        assert stale.filing_claimant_run_id == 'run-9810'
        assert (stale.level, stale.severity, stale.category, stale.agent_role) == (
            1, 'blocking', 'infra_issue', STALE_DUE_ESCALATION_ROLE,
        )

    async def test_a_parked_stale_record_closes_with_a_resolution_class(
        self, tmp_path: Path,
    ) -> None:
        """A watcher's park promotes the record to level 2, whose close must be classified."""
        db, clock = _db(tmp_path), _Clock()
        client = FakeLedgerTaskClient(unreachable=True)
        queue = RecordingQueue(tmp_path / 'queue')

        async def _at(minutes: int) -> None:
            clock.now = T0 + timedelta(minutes=minutes)
            await _pass(db, client, clock, queue=queue)

        _enqueue(db, A, 0, at=T0)
        await _at(0)
        await _at(31)
        (stale,) = queue.stale_records()
        queue.park(stale.id, 'parked for a human')

        client.unreachable = False
        await _at(140)
        await _at(141)

        closed = queue.get(stale.id)
        assert closed is not None
        assert closed.status != 'pending'
        assert closed.resolution_class is not None

    async def test_the_stale_record_is_filed_before_any_client_call(self, tmp_path: Path) -> None:
        db, clock = _db(tmp_path), _Clock()
        client = FakeLedgerTaskClient(submit_hangs=True)
        queue = RecordingQueue(tmp_path / 'queue')
        _enqueue(db, A, 0, at=T0 - timedelta(minutes=31))

        drain = asyncio.create_task(_pass(db, client, clock, queue=queue))
        await client.submit_entered.wait()
        try:
            assert len(queue.stale_records()) == 1
        finally:
            drain.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await drain


@pytest.mark.asyncio
class TestTaskClientBounds:
    """The drain's own backstops on the task client: a call that outlives
    ``_TASK_CLIENT_CALL_TIMEOUT_SECS`` fails the attempt, and a cancellation inside a
    call is recorded as a failure and still propagates."""

    async def test_a_hung_client_call_fails_the_attempt_and_stops_the_pass(
        self, tmp_path: Path, monkeypatch,
    ) -> None:
        monkeypatch.setattr(flake_debt_drain, '_TASK_CLIENT_CALL_TIMEOUT_SECS', 0.05)
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient(submit_hangs=True)
        _enqueue(db, A, 0, at=clock.now)
        _enqueue(db, B, 1, at=clock.now)

        report = await asyncio.wait_for(_pass(db, client, clock), timeout=10)

        assert report.stop is DrainStop.TASK_CLIENT_FAILED
        assert (report.attempted, report.failed) == (1, 1), 'the pass stops at the first'
        assert _item(db, A).last_error == DueFailure.TASK_CLIENT_FAILED.value
        assert len(client.submit_calls) == 1

    async def test_a_cancellation_inside_a_client_call_propagates(self, tmp_path: Path) -> None:
        db, clock = _db(tmp_path), _Clock()
        client = FakeLedgerTaskClient(submit_raises=asyncio.CancelledError())
        _enqueue(db, A, 0, at=clock.now)

        with pytest.raises(asyncio.CancelledError):
            await _pass(db, client, clock)

        assert [i.attempts for i in _items(db)] == [0], 'the cancelled attempt is not recorded'

    async def test_a_read_the_ledger_cancels_at_its_budget_counts_as_a_client_failure(
        self, tmp_path: Path, monkeypatch,
    ) -> None:
        """The ledger bounds its owner read and cancels the call when the budget expires;
        the drain must still read that as the task client failing, not as a clean read."""
        monkeypatch.setattr(
            flake_debt_drain, 'open_debt', functools.partial(open_debt, resolve_budget_secs=0.05),
        )
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        owner = await _owned(db, client, clock, A, 0)
        client.finish(owner, commit=FIX)
        client.get_task_hangs = True
        _enqueue(db, A, 1, at=clock.now)

        report = await asyncio.wait_for(_pass(db, client, clock), timeout=10)

        assert report.stop is DrainStop.TASK_CLIENT_FAILED
        assert _item(db, A).last_error == DueFailure.TASK_CLIENT_FAILED.value



class _IndexFaultClient(FakeLedgerTaskClient):
    """The ledger fake, with an owner index that can fail: *lookup* and *write* name a
    fault ('raises', 'error', 'hangs'), *owner* is an open task indexed for :data:`A`."""

    def __init__(self, *, lookup: str | None = None, write: str | None = None,
                 owner: str | None = None) -> None:
        super().__init__(statuses={owner: 'pending'} if owner else None)
        self.lookup, self.write, self.owner = lookup, write, owner
        self.lookup_calls: list[tuple[str, str | None, tuple[str, ...], bool]] = []
        self.write_calls: list[tuple[str, dict, bool]] = []

    @staticmethod
    async def _fault(kind: str | None, name: str) -> Exception | None:
        if kind == 'hangs':
            await asyncio.Event().wait()
        if kind == 'raises':
            raise RuntimeError(f'{name} exploded')
        return ConnectionError(f'{name} unreachable') if kind == 'error' else None

    async def find_tasks_by_metadata(
        self, key: str, value: str | None, statuses: Sequence[str], *, include_value: bool = False,
    ) -> tuple[list[dict], Exception | None]:
        self.lookup_calls.append((key, value, tuple(statuses), include_value))
        if (error := await self._fault(self.lookup, 'find_tasks_by_metadata')) is not None:
            return [], error
        if self.owner is None:
            return [], None
        keys = owner_metadata([FailingTest.parse(A)])[FAILING_TEST_KEYS]
        return [{'task_id': self.owner, 'status': 'pending', 'matched_value': keys}], None

    async def merge_task_metadata(
        self, task_id: str, metadata: dict, *, additive: bool,
    ) -> Exception | None:
        self.write_calls.append((task_id, metadata, additive))
        return await self._fault(self.write, 'merge_task_metadata')


@pytest.mark.asyncio
class TestTheOwnerIndexSeamIsWatched:
    """The drain watches the two owner-index methods as it watches the other four: a
    raise, a timeout or an error half fails the attempt, in band, and it is retried."""

    async def test_both_methods_are_forwarded_include_value_too(self, tmp_path: Path) -> None:
        db, clock, client = _db(tmp_path), _Clock(), _IndexFaultClient(owner='9001')
        _enqueue(db, A, 0, at=clock.now)

        report = await _pass(db, client, clock)

        assert report == DrainPassReport(attempted=1, settled=1, failed=0, stop=None)
        assert [call[3] for call in client.lookup_calls] == [True]
        assert [call[0] for call in client.write_calls] == ['9001']
        assert client.filed == []

    @pytest.mark.parametrize(('lookup', 'write'), [
        ('raises', None), ('error', None), (None, 'raises'), (None, 'error'),
        pytest.param('hangs', None, marks=pytest.mark.timing(reason='the drain per-call timeout is the behaviour under test')),
        pytest.param(None, 'hangs', marks=pytest.mark.timing(reason='the drain per-call timeout is the behaviour under test')),
    ])
    async def test_a_failure_fails_the_attempt_and_is_retried_with_backoff(
        self, tmp_path: Path, monkeypatch, lookup: str | None, write: str | None,
    ) -> None:
        if 'hangs' in (lookup, write):
            monkeypatch.setattr(flake_debt_drain, '_TASK_CLIENT_CALL_TIMEOUT_SECS', 0.05)
        db, clock = _db(tmp_path), _Clock()
        client = _IndexFaultClient(lookup=lookup, write=write, owner='9001')
        _enqueue(db, A, 0, at=clock.now)

        report = await _pass(db, client, clock)

        assert (report.attempted, report.failed, report.stop) == (1, 1, DrainStop.TASK_CLIENT_FAILED)
        assert _item(db, A).last_error == DueFailure.TASK_CLIENT_FAILED.value
        assert client.filed == []
        client.lookup = client.write = None
        clock.advance(timedelta(minutes=1))
        assert (await _pass(db, client, clock)).attempted == 0, 'not retried before the backoff'
        clock.advance(timedelta(minutes=5))
        assert (await _pass(db, client, clock)).settled == 1
        row = read_debt(db, A)
        assert row is not None and row.owner_task_id == '9001'
        assert _items(db) == []


# ---------------------------------------------------------------------------
# The eager resolution sweep (plans/flake-ledger-prd.md task θ, task 8409)
# ---------------------------------------------------------------------------


async def _resolution_pass(
    db: Path,
    client: FlakeLedgerTaskClient,
    clock: _Clock,
    sweep: flake_debt_drain.DebtResolutionSweep | None = None,
) -> flake_debt_drain.ResolutionPassReport:
    return await (sweep or flake_debt_drain.DebtResolutionSweep()).run_pass(
        db, PROJECT, task_client=client, clock=clock,
    )


async def _open_owned(db: Path, client: FakeLedgerTaskClient, test_id: str) -> str:
    """Open *test_id*'s first cycle through the real ``open_debt`` and return its owner."""
    await open_debt(db, PROJECT, test_id, task_client=client)
    row = read_debt(db, test_id)
    assert row is not None and row.owner_task_id is not None, row
    return row.owner_task_id


def _resolved(db: Path, test_id: str) -> bool:
    row = read_debt(db, test_id)
    assert row is not None, test_id
    return row.resolved_at is not None


@pytest.mark.asyncio
class TestResolutionSweep:
    async def test_a_pass_closes_every_open_cycle_whose_owner_is_done(
        self, tmp_path: Path,
    ) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        owner_a = await _open_owned(db, client, A)
        owner_b = await _open_owned(db, client, B)
        await open_debt(db, PROJECT, C)
        client.finish(owner_a, commit=FIX)
        reads, filings = len(client.task_calls), len(client.submit_calls)

        report = await _resolution_pass(db, client, clock)

        assert report == flake_debt_drain.ResolutionPassReport(
            examined=2, resolved=1, owner_unreadable=0, stop=None,
        )
        row_a = read_debt(db, A)
        assert row_a is not None and row_a.resolved_at is not None
        assert row_a.prior_resolving_commit == FIX
        assert not _resolved(db, B) and not _resolved(db, C)
        assert A not in [row.test_id for row in list_open_debt(db)]
        assert client.task_calls[reads:] == [owner_a, owner_b], 'the unowned row is never read'
        assert client.submit_calls[filings:] == [], 'the pass files nothing'

    async def test_a_second_pass_finds_nothing_left_to_close(self, tmp_path: Path) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        owner_a = await _open_owned(db, client, A)
        owner_b = await _open_owned(db, client, B)
        await open_debt(db, PROJECT, C)
        client.finish(owner_a, commit=FIX)
        sweep = flake_debt_drain.DebtResolutionSweep()
        await _resolution_pass(db, client, clock, sweep)
        reads = len(client.task_calls)

        again = await _resolution_pass(db, client, clock, sweep)

        assert again == flake_debt_drain.ResolutionPassReport(
            examined=1, resolved=0, owner_unreadable=0, stop=None,
        )
        assert client.task_calls[reads:] == [owner_b]


def _numbered(n: int) -> str:
    return f'orchestrator/tests/test_x.py::test_{n:03d}'


@pytest.mark.asyncio
class TestResolutionPassBounds:
    async def test_an_unreadable_owner_stops_the_pass_and_is_counted(
        self, tmp_path: Path,
    ) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        for test_id in (A, B, C):
            client.finish(await _open_owned(db, client, test_id), commit=FIX)
        client.unreachable = True
        reads = len(client.task_calls)

        report = await _resolution_pass(db, client, clock)

        assert report == flake_debt_drain.ResolutionPassReport(
            examined=1, resolved=0, owner_unreadable=1, stop=DrainStop.TASK_CLIENT_FAILED,
        )
        assert report.event_data() == {
            'examined': 1, 'resolved': 0, 'owner_unreadable': 1, 'stop': 'task_client_failed',
        }
        assert not any(_resolved(db, test_id) for test_id in (A, B, C))
        assert len(client.task_calls[reads:]) == 1

    async def test_a_pass_stops_at_its_time_budget(self, tmp_path: Path) -> None:
        db, clock, seeding = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        owners = [await _open_owned(db, seeding, test_id) for test_id in (A, B, C)]
        client = FakeLedgerTaskClient(
            statuses={owner: 'done' for owner in owners},
            on_call=lambda: clock.advance(timedelta(minutes=3)),
        )

        report = await _resolution_pass(db, client, clock)

        assert report == flake_debt_drain.ResolutionPassReport(
            examined=2, resolved=2, owner_unreadable=0, stop=DrainStop.BUDGET,
        )
        assert (_resolved(db, A), _resolved(db, B), _resolved(db, C)) == (True, True, False)

    async def test_a_pass_examines_at_most_fifty_rows(self, tmp_path: Path) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        owners = [await _open_owned(db, client, _numbered(n)) for n in range(51)]
        reads = len(client.task_calls)

        report = await _resolution_pass(db, client, clock)

        assert report.examined == 50
        assert owners[50] not in client.task_calls[reads:]

    async def test_a_resolution_pass_never_raises(self, tmp_path: Path) -> None:
        clock = _Clock()
        unopenable = tmp_path / 'not-a-db'
        unopenable.mkdir()
        assert await _resolution_pass(
            unopenable, FakeLedgerTaskClient(), clock,
        ) == flake_debt_drain.ResolutionPassReport(0, 0, 0, DrainStop.LEDGER_UNREADABLE)

        db = _db(tmp_path)
        await _open_owned(db, FakeLedgerTaskClient(), A)
        broken: FlakeLedgerTaskClient = _RaisingTaskClient()
        assert await _resolution_pass(db, broken, clock) == flake_debt_drain.ResolutionPassReport(
            examined=1, resolved=0, owner_unreadable=1, stop=DrainStop.TASK_CLIENT_FAILED,
        )

    async def test_a_cancellation_inside_a_resolution_pass_propagates(
        self, tmp_path: Path,
    ) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        await _open_owned(db, client, A)
        client.get_task_hangs = True

        sweep = asyncio.create_task(_resolution_pass(db, client, clock))
        await client.get_task_entered.wait()
        sweep.cancel()

        with pytest.raises(asyncio.CancelledError):
            await sweep


@pytest.mark.asyncio
class TestResolutionSweepResumes:
    """One sweep across passes: a window that rows with open owners fill must not starve
    the rows behind it."""

    async def test_the_next_pass_resumes_after_the_fiftieth_row_and_then_wraps(
        self, tmp_path: Path,
    ) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        owners = [await _open_owned(db, client, _numbered(n)) for n in range(51)]
        sweep = flake_debt_drain.DebtResolutionSweep()

        assert (await _resolution_pass(db, client, clock, sweep)).examined == 50
        reads = len(client.task_calls)
        assert (await _resolution_pass(db, client, clock, sweep)).examined == 1
        assert client.task_calls[reads:] == [owners[50]]
        reads = len(client.task_calls)
        assert (await _resolution_pass(db, client, clock, sweep)).examined == 50
        assert client.task_calls[reads] == owners[0], 'the window wrapped'

    async def test_the_pass_after_an_unreadable_owner_resumes_past_it(
        self, tmp_path: Path,
    ) -> None:
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        owner_a, owner_b, owner_c = [await _open_owned(db, client, t) for t in (A, B, C)]
        for owner in (owner_a, owner_b, owner_c):
            client.finish(owner, commit=FIX)
        sweep = flake_debt_drain.DebtResolutionSweep()
        client.unreachable = True
        assert (await _resolution_pass(db, client, clock, sweep)).owner_unreadable == 1
        client.unreachable = False
        reads = len(client.task_calls)

        past = await _resolution_pass(db, client, clock, sweep)

        assert past == flake_debt_drain.ResolutionPassReport(
            examined=2, resolved=2, owner_unreadable=0, stop=None,
        )
        assert client.task_calls[reads:] == [owner_b, owner_c]
        assert (await _resolution_pass(db, client, clock, sweep)).resolved == 1
        assert _resolved(db, A)

    async def test_an_unreadable_ledger_is_reported_and_keeps_the_cursor(
        self, tmp_path: Path,
    ) -> None:
        """A failed ledger read is not an empty backlog: the report says so, and the next
        pass resumes where the last readable one stopped."""
        db, clock, client = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        owners = [await _open_owned(db, client, _numbered(n)) for n in range(51)]
        unopenable = tmp_path / 'not-a-db'
        unopenable.mkdir()
        sweep = flake_debt_drain.DebtResolutionSweep()
        assert (await _resolution_pass(db, client, clock, sweep)).examined == 50

        unread = await _resolution_pass(unopenable, client, clock, sweep)

        assert unread == flake_debt_drain.ResolutionPassReport(
            0, 0, 0, DrainStop.LEDGER_UNREADABLE,
        )
        assert unread.event_data()['stop'] == 'ledger_unreadable'
        reads = len(client.task_calls)
        assert (await _resolution_pass(db, client, clock, sweep)).examined == 1
        assert client.task_calls[reads:] == [owners[50]]

    async def test_the_pass_after_a_budget_stop_starts_at_the_row_it_did_not_reach(
        self, tmp_path: Path,
    ) -> None:
        """A and B stay open through the budget-stopped pass, so only the cursor, not
        the open set, can make the next pass start at C."""
        db, clock, seeding = _db(tmp_path), _Clock(), FakeLedgerTaskClient()
        owners = [await _open_owned(db, seeding, test_id) for test_id in (A, B, C)]
        slow = FakeLedgerTaskClient(
            statuses={owner: 'pending' for owner in owners},
            on_call=lambda: clock.advance(timedelta(minutes=3)),
        )
        sweep = flake_debt_drain.DebtResolutionSweep()
        assert await _resolution_pass(db, slow, clock, sweep) == (
            flake_debt_drain.ResolutionPassReport(
                examined=2, resolved=0, owner_unreadable=0, stop=DrainStop.BUDGET,
            )
        )
        client = FakeLedgerTaskClient(statuses={owner: 'done' for owner in owners})

        resumed = await _resolution_pass(db, client, clock, sweep)

        assert client.task_calls == [owners[2]]
        assert resumed == flake_debt_drain.ResolutionPassReport(
            examined=1, resolved=1, owner_unreadable=0, stop=None,
        )
        assert (_resolved(db, A), _resolved(db, B), _resolved(db, C)) == (False, False, True)
