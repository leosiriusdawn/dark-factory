"""orchestrator.status_write: the typed outcome of a task status write."""

from __future__ import annotations

import asyncio
import dataclasses
import logging

import pytest
from shared.task_statuses import TaskStatus

from orchestrator.scheduler import TerminalExitRejection
from orchestrator.status_write import Failed, Rejected, Written, write_status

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


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.levelno == logging.WARNING and r.name == 'orchestrator.status_write'
    ]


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
    async def test_a_terminal_exit_refusal_is_rejected_and_warned(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        refusal = TerminalExitRejection('42', old_status='cancelled', target_status='blocked', raw='{}')
        store = _FakeStore({'id': '42', 'status': 'cancelled'}, raises=refusal)

        with caplog.at_level(logging.WARNING, logger='orchestrator.status_write'):
            outcome = await write_status(store, '42', TaskStatus.BLOCKED, site=_SITE)

        assert isinstance(outcome, Rejected)
        assert outcome.error is refusal
        assert outcome.error.row_already_terminal is True
        warnings = _warnings(caplog)
        assert len(warnings) == 1
        for fragment in ('42', 'blocked', 'terminal_exit_rejected', _SITE):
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
