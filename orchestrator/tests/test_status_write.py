"""orchestrator.status_write: the typed outcome of a task status write."""

from __future__ import annotations

import asyncio
import dataclasses
import logging
from pathlib import Path
from typing import Any

import pytest
from escalation.categories import EscalationCategory
from escalation.filing import (
    EscalationDraft,
    EscalationFiler,
    Filed,
    FilingFailed,
    FilingPolicy,
    OpenAtLevel,
    Suppressed,
    TaskSubject,
)
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.task_statuses import TaskStatus

from orchestrator.scheduler import DoneGateRejection, TerminalExitRejection
from orchestrator.status_write import (
    Failed,
    FileAndBlockOutcome,
    Rejected,
    Written,
    file_and_block,
    write_status,
)

_SITE = 'TestSite.write'


class _FakeStore:
    """A row-holding store: get_task answers the row, set_task_status records or raises."""

    def __init__(self, row: dict | None = None, *, raises: BaseException | None = None) -> None:
        self.row = row
        self.raises = raises
        self.status_calls: list[tuple[tuple, dict]] = []
        self.get_calls: list[str] = []

    async def get_task(self, task_id: str, /) -> dict | None:
        self.get_calls.append(task_id)
        return None if self.row is None else dict(self.row)

    async def set_task_status(self, task_id: str, status: TaskStatus, /, **kwargs) -> None:
        self.status_calls.append(((task_id, status), kwargs))
        if self.raises is not None:
            raise self.raises
        if self.row is not None:
            self.row['status'] = status


def _messages_at(caplog: pytest.LogCaptureFixture, level: int) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.levelno == level and r.name == 'orchestrator.status_write'
    ]


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return _messages_at(caplog, logging.WARNING)


class TestWriteStatus:
    @pytest.mark.asyncio
    async def test_a_clean_write_is_written_and_passes_only_positional_arguments(self) -> None:
        store = _FakeStore({'id': '42', 'status': 'pending'})

        outcome = await write_status(store, '42', TaskStatus.BLOCKED, site=_SITE)

        assert outcome == Written()
        assert store.status_calls == [(('42', 'blocked'), {})]

    @pytest.mark.asyncio
    async def test_done_provenance_is_forwarded_only_when_given(self) -> None:
        store = _FakeStore({'id': '42', 'status': 'pending'})
        provenance = {'kind': 'deterministic_runner', 'actor': 'x'}

        outcome = await write_status(store, '42', TaskStatus.DONE, site=_SITE, done_provenance=provenance)

        assert outcome == Written()
        assert store.status_calls == [(('42', 'done'), {'done_provenance': provenance})]

    @pytest.mark.asyncio
    async def test_a_refusal_for_a_terminal_row_is_rejected_and_logged_at_info(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        refusal = TerminalExitRejection('42', old_status='cancelled', target_status='blocked', raw='{}')
        store = _FakeStore({'id': '42', 'status': 'cancelled'}, raises=refusal)

        with caplog.at_level(logging.INFO, logger='orchestrator.status_write'):
            outcome = await write_status(store, '42', TaskStatus.BLOCKED, site=_SITE)

        assert isinstance(outcome, Rejected)
        assert outcome.error is refusal
        assert outcome.error.row_already_terminal is True
        assert _warnings(caplog) == []
        infos = _messages_at(caplog, logging.INFO)
        assert len(infos) == 1
        for fragment in ('42', 'blocked', 'terminal_exit_rejected', _SITE):
            assert fragment in infos[0]

    @pytest.mark.asyncio
    async def test_a_refusal_for_a_live_row_is_rejected_and_warned(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        refusal = DoneGateRejection('42', ['missing.py'], raw='{}')
        store = _FakeStore({'id': '42', 'status': 'pending'}, raises=refusal)

        with caplog.at_level(logging.INFO, logger='orchestrator.status_write'):
            outcome = await write_status(store, '42', TaskStatus.DONE, site=_SITE)

        assert isinstance(outcome, Rejected)
        assert outcome.error is refusal
        warnings = _warnings(caplog)
        assert len(warnings) == 1
        for fragment in ('42', 'done', 'done_gate_missing_files', _SITE):
            assert fragment in warnings[0]

    @pytest.mark.asyncio
    async def test_any_other_exception_is_failed_and_warned(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        boom = RuntimeError('fused-memory unreachable')
        store = _FakeStore({'id': '42', 'status': 'pending'}, raises=boom)

        with caplog.at_level(logging.WARNING, logger='orchestrator.status_write'):
            outcome = await write_status(store, '42', TaskStatus.BLOCKED, site=_SITE)

        assert isinstance(outcome, Failed)
        assert outcome.exc is boom
        warnings = _warnings(caplog)
        assert len(warnings) == 1
        for fragment in ('42', 'blocked', 'RuntimeError', _SITE):
            assert fragment in warnings[0]

    @pytest.mark.asyncio
    async def test_cancellation_propagates(self) -> None:
        store = _FakeStore({'id': '42', 'status': 'pending'}, raises=asyncio.CancelledError())

        with pytest.raises(asyncio.CancelledError):
            await write_status(store, '42', TaskStatus.BLOCKED, site=_SITE)

    @pytest.mark.parametrize('outcome', [
        Written(),
        Rejected(error=TerminalExitRejection('42', old_status='done', target_status='blocked', raw='')),
        Failed(exc=RuntimeError('x')),
    ])
    def test_the_outcomes_are_frozen_dataclasses(self, outcome: Written | Rejected | Failed) -> None:
        assert dataclasses.is_dataclass(outcome)
        fields = dataclasses.fields(outcome)
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(outcome, fields[0].name if fields else 'anything', None)


_ROLE = 'orchestrator-deterministic'
_OWN_ROLE_OPEN = FilingPolicy(dedup=OpenAtLevel(any_level=True, agent_role=_ROLE))


def _draft(summary: str = 'deploy script failed') -> EscalationDraft:
    return EscalationDraft(
        subject=TaskSubject('42'), agent_role=_ROLE, severity='critical',
        category=EscalationCategory.INFRA_ISSUE, summary=summary, detail='rc=1',
    )


class _RaisingQueue(EscalationQueue):
    """A queue whose every submit raises, as a full disk would."""

    def submit(self, escalation: Escalation) -> str:
        raise OSError(f'no space left writing {escalation.id}')


class _ResolveRaisingQueue(EscalationQueue):
    """A queue that files, but whose every resolve raises, as a full disk would."""

    def resolve(self, *args: Any, **kwargs: Any) -> Escalation | None:
        raise OSError('no space left resolving')


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


def _filed_id(outcome: FileAndBlockOutcome) -> str:
    assert isinstance(outcome.filing, Filed)
    return outcome.filing.id


def _read(queue: EscalationQueue, esc_id: str) -> Escalation:
    record = queue.get(esc_id)
    assert record is not None
    return record


async def _file_and_block(
    queue: EscalationQueue, store: _FakeStore, *, policy: FilingPolicy | None = None, before_block=None,
) -> FileAndBlockOutcome:
    return await file_and_block(
        EscalationFiler(queue), store, '42', _draft(), policy or FilingPolicy.none(),
        expected_status=TaskStatus.PENDING, site=_SITE, before_block=before_block,
    )


class TestFileAndBlock:
    @pytest.mark.asyncio
    async def test_a_pending_row_is_filed_then_blocked(self, queue: EscalationQueue) -> None:
        store = _FakeStore({'id': '42', 'status': 'pending'})

        outcome = await _file_and_block(queue, store)

        assert outcome.block == Written()
        assert _read(queue, _filed_id(outcome)).status == 'pending'
        assert store.status_calls == [(('42', 'blocked'), {})]

    @pytest.mark.asyncio
    async def test_a_row_moved_to_deferred_is_not_blocked_and_the_filing_stays_open(
        self, queue: EscalationQueue, caplog: pytest.LogCaptureFixture,
    ) -> None:
        store = _FakeStore({'id': '42', 'status': 'deferred'})

        with caplog.at_level(logging.INFO, logger='orchestrator.status_write'):
            outcome = await _file_and_block(queue, store)

        assert outcome.block is None
        assert store.status_calls == []
        esc_id = _filed_id(outcome)
        assert _read(queue, esc_id).status == 'pending'
        infos = _messages_at(caplog, logging.INFO)
        assert len(infos) == 1
        assert 'status is deferred, expected pending' in infos[0]
        for fragment in ('42', esc_id):
            assert fragment in infos[0]

    @pytest.mark.asyncio
    async def test_a_cancelled_row_is_not_blocked_and_the_filing_is_resolved_benign(
        self, queue: EscalationQueue,
    ) -> None:
        store = _FakeStore({'id': '42', 'status': 'cancelled'})

        outcome = await _file_and_block(queue, store)

        assert outcome.block is None
        assert store.status_calls == []
        record = _read(queue, _filed_id(outcome))
        assert record.status == 'resolved'
        assert record.resolution_class == 'benign'
        assert record.resolved_by == _SITE

    @pytest.mark.asyncio
    async def test_a_block_refused_for_a_terminal_row_resolves_the_filing_benign(
        self, queue: EscalationQueue, caplog: pytest.LogCaptureFixture,
    ) -> None:
        refusal = TerminalExitRejection('42', old_status='cancelled', target_status='blocked', raw='{}')
        store = _FakeStore({'id': '42', 'status': 'pending'}, raises=refusal)

        with caplog.at_level(logging.INFO, logger='orchestrator.status_write'):
            outcome = await _file_and_block(queue, store)

        assert isinstance(outcome.block, Rejected)
        assert outcome.block.error is refusal
        record = _read(queue, _filed_id(outcome))
        assert record.status == 'resolved'
        assert record.resolution_class == 'benign'
        assert _warnings(caplog) == []
        assert any('terminal_exit_rejected' in m for m in _messages_at(caplog, logging.INFO))

    @pytest.mark.asyncio
    async def test_a_resolve_that_raises_is_logged_and_the_filing_stays_open(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        queue = _ResolveRaisingQueue(tmp_path / 'esc')
        store = _FakeStore({'id': '42', 'status': 'cancelled'})

        with caplog.at_level(logging.INFO, logger='orchestrator.status_write'):
            outcome = await _file_and_block(queue, store)

        assert outcome.block is None
        assert store.status_calls == []
        esc_id = _filed_id(outcome)
        assert _read(queue, esc_id).status == 'pending'
        errors = _messages_at(caplog, logging.ERROR)
        assert len(errors) == 1
        for fragment in (esc_id, '42', _SITE):
            assert fragment in errors[0]

    @pytest.mark.asyncio
    async def test_before_block_runs_after_the_filing_and_before_the_reread(
        self, queue: EscalationQueue,
    ) -> None:
        store = _FakeStore({'id': '42', 'status': 'pending'})
        seen: list[str] = []

        async def before_block() -> None:
            open_records = queue.find_open('42', level=None)
            assert [r.category for r in open_records] == ['infra_issue']
            assert store.get_calls == []
            assert store.status_calls == []
            seen.append(open_records[0].id)
            assert store.row is not None
            store.row['status'] = 'cancelled'

        outcome = await _file_and_block(queue, store, before_block=before_block)

        assert seen == [_filed_id(outcome)]
        assert outcome.block is None
        assert store.status_calls == []
        assert _read(queue, seen[0]).resolution_class == 'benign'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('row', [None, {'id': '42'}])
    async def test_an_unreadable_status_proceeds_to_the_block(
        self, queue: EscalationQueue, row: dict | None,
    ) -> None:
        store = _FakeStore(row)

        outcome = await _file_and_block(queue, store)

        assert outcome.block == Written()
        assert store.status_calls == [(('42', 'blocked'), {})]

    @pytest.mark.asyncio
    async def test_a_suppressed_filing_still_blocks(self, queue: EscalationQueue) -> None:
        existing = await EscalationFiler(queue).file(_draft('earlier'), FilingPolicy.none())
        store = _FakeStore({'id': '42', 'status': 'pending'})

        outcome = await _file_and_block(queue, store, policy=_OWN_ROLE_OPEN)

        assert isinstance(outcome.filing, Suppressed)
        assert isinstance(existing, Filed)
        assert outcome.filing.open_id == existing.id
        assert outcome.block == Written()

    @pytest.mark.asyncio
    async def test_a_suppressed_filing_on_a_terminal_row_leaves_the_open_record_alone(
        self, queue: EscalationQueue,
    ) -> None:
        existing = await EscalationFiler(queue).file(_draft('earlier'), FilingPolicy.none())
        assert isinstance(existing, Filed)
        store = _FakeStore({'id': '42', 'status': 'cancelled'})

        outcome = await _file_and_block(queue, store, policy=_OWN_ROLE_OPEN)

        assert isinstance(outcome.filing, Suppressed)
        assert outcome.block is None
        assert _read(queue, existing.id).status == 'pending'

    @pytest.mark.asyncio
    async def test_a_failed_filing_propagates_before_any_store_call(self, tmp_path: Path) -> None:
        store = _FakeStore({'id': '42', 'status': 'pending'})
        hook_calls: list[str] = []

        async def before_block() -> None:
            hook_calls.append('ran')

        with pytest.raises(FilingFailed):
            await _file_and_block(_RaisingQueue(tmp_path / 'esc'), store, before_block=before_block)

        assert store.get_calls == []
        assert store.status_calls == []
        assert hook_calls == []
