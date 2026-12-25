"""file_storm_once over a real queue: one open alarm per burst, never a dropped one.

Both guards' servers exercise the filer end to end
(``test_markup_middleware_registration.py`` and
``test_uuid_prefix_guard_registration.py``). This file covers what no server
reaches on its own: a queue read that fails, a burst of another outcome
folding into an open alarm, a note about it that cannot land, and the alarm
record's persisted fields and writer (the filing door, S1 beta).
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
from _submit_callers import record_submit_callers

from escalation import guard_storm_alarm
from escalation.categories import EscalationCategory
from escalation.filing import EscalationFiler, SentinelSubject
from escalation.guard_storm_alarm import GuardStormAlarm, file_storm_once
from escalation.models import Escalation, Sentinel
from escalation.queue import AmendResult, EscalationQueue

pytestmark = pytest.mark.asyncio

ALARM = GuardStormAlarm(
    anchor=SentinelSubject(Sentinel.UUID_PREFIX_STORM),
    category=EscalationCategory.UUID_PREFIX_STORM,
    agent_role='test-guard',
    condition='the test burst is active',
    suggested_action='nothing; this alarm is a test fixture',
)
RECORD = {
    'error_type': 'uuid_prefix_boundary_storm',
    'count': 3,
    'threshold': 3,
    'window_seconds': 3600,
    'outcome': 'resolver_unavailable',
    'project': 'reify',
}
TIMED_OUT = {**RECORD, 'reason': 'timed_out'}
UNREACHABLE = {**RECORD, 'reason': 'unreachable'}


class _UnreadableQueue(EscalationQueue):
    """A real queue whose pending-record read fails, as an unreadable queue dir would."""

    def get_by_task(
        self, task_id: str, status: str | None = None, level: int | None = None,
        agent_role: str | None = None,
    ) -> list[Escalation]:
        raise OSError(f'cannot list pending records for {task_id}')


class _UnamendableQueue(EscalationQueue):
    """A real queue whose amend fails, as an unwritable record would."""

    def amend(
        self, escalation_id: str, *, root_cause: str = '', summary: str = '',
        detail: str = '', options: list[str] | None = None, agent_role: str = '',
    ) -> AmendResult:
        raise OSError(f'cannot rewrite {escalation_id}')


class _ResolvedMeanwhileQueue(EscalationQueue):
    """A real queue whose open alarm is resolved between the pending read and the note."""

    def amend(
        self, escalation_id: str, *, root_cause: str = '', summary: str = '',
        detail: str = '', options: list[str] | None = None, agent_role: str = '',
    ) -> AmendResult:
        self.resolve(escalation_id, 'resolved by an operator meanwhile')
        return super().amend(
            escalation_id, root_cause=root_cause, summary=summary, detail=detail,
            options=options, agent_role=agent_role,
        )


class _UnrereadableQueue(EscalationQueue):
    """A real queue whose re-read of one named record fails, as an unreadable record file would."""

    unreadable: frozenset[str] = frozenset()

    def get(self, escalation_id: str) -> Escalation | None:
        if escalation_id in self.unreadable:
            raise OSError(f'cannot read {escalation_id}')
        return super().get(escalation_id)


def _pending_alarms(queue_dir: Path) -> list[Escalation]:
    return sorted(
        EscalationQueue(queue_dir).get_by_task(ALARM.anchor.task_id, status='pending'),
        key=lambda esc: esc.id,
    )


def _notes(alarm: Escalation) -> list[str]:
    return [note.get('summary', '') for note in alarm.amendments]


def _warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        record for record in caplog.records
        if record.name == guard_storm_alarm.__name__ and record.levelno == logging.WARNING
    ]


async def test_a_second_fire_folds_into_the_open_alarm(tmp_path: Path):
    filer = EscalationFiler(EscalationQueue(tmp_path))

    first = await file_storm_once(filer, ALARM, RECORD)
    second = await file_storm_once(filer, ALARM, RECORD)

    assert second == first
    assert [esc.id for esc in _pending_alarms(tmp_path)] == [first]


async def test_a_fold_of_the_outcome_the_alarm_names_adds_no_note(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
):
    caplog.set_level(logging.INFO, logger=guard_storm_alarm.__name__)
    filer = EscalationFiler(EscalationQueue(tmp_path))

    await file_storm_once(filer, ALARM, TIMED_OUT)
    await file_storm_once(filer, ALARM, TIMED_OUT)

    [alarm] = _pending_alarms(tmp_path)
    assert _notes(alarm) == []
    assert _warnings(caplog) == []


async def test_a_fold_of_another_outcome_is_noted_on_the_open_alarm_once(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
):
    """A slow resolver's alarm must not keep saying "slow" once it is down."""
    caplog.set_level(logging.INFO, logger=guard_storm_alarm.__name__)
    filer = EscalationFiler(EscalationQueue(tmp_path))
    first = await file_storm_once(filer, ALARM, TIMED_OUT)
    assert first is not None

    folded = [await file_storm_once(filer, ALARM, record) for record in (UNREACHABLE, UNREACHABLE, TIMED_OUT)]

    assert folded == [first] * 3
    [alarm] = _pending_alarms(tmp_path)
    assert ' resolver_unavailable (timed_out) MCP call(s) ' in alarm.summary
    [note] = _notes(alarm)
    assert ' resolver_unavailable (unreachable) MCP call(s) ' in note
    [warning] = _warnings(caplog)
    assert first in warning.getMessage()
    assert 'resolver_unavailable (unreachable)' in warning.getMessage()


@pytest.mark.parametrize('queue_type', [_UnamendableQueue, _ResolvedMeanwhileQueue])
async def test_a_new_outcome_that_cannot_be_noted_files_an_alarm_of_its_own(
    tmp_path: Path, queue_type: type[EscalationQueue],
):
    filer = EscalationFiler(queue_type(tmp_path))
    first = await file_storm_once(filer, ALARM, TIMED_OUT)

    second = await file_storm_once(filer, ALARM, UNREACHABLE)

    assert second is not None and second != first
    [own] = [esc for esc in _pending_alarms(tmp_path) if esc.id == second]
    assert ' resolver_unavailable (unreachable) MCP call(s) ' in own.summary


async def test_a_failed_re_read_of_the_open_alarm_files_the_burst_rather_than_raising(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
):
    """_folded's queue.get is guarded like its amend: the alarm is never lost to it."""
    caplog.set_level(logging.ERROR, logger=guard_storm_alarm.__name__)
    queue = _UnrereadableQueue(tmp_path)
    filer = EscalationFiler(queue)
    first = await file_storm_once(filer, ALARM, TIMED_OUT)
    assert first is not None
    queue.unreadable = frozenset({first})

    second = await file_storm_once(filer, ALARM, UNREACHABLE)

    assert second is not None and second != first
    [own] = [esc for esc in _pending_alarms(tmp_path) if esc.id == second]
    assert ' resolver_unavailable (unreachable) MCP call(s) ' in own.summary
    [error] = [
        record for record in caplog.records
        if record.name == guard_storm_alarm.__name__ and record.levelno == logging.ERROR
    ]
    assert first in error.getMessage()
    assert error.exc_info is not None


async def test_the_summary_names_the_reason_when_the_record_carries_one(tmp_path: Path):
    await file_storm_once(EscalationFiler(EscalationQueue(tmp_path)), ALARM, TIMED_OUT)

    [alarm] = _pending_alarms(tmp_path)
    assert 'resolver_unavailable (timed_out)' in alarm.summary


async def test_a_reasonless_record_keeps_its_summary(tmp_path: Path):
    await file_storm_once(EscalationFiler(EscalationQueue(tmp_path)), ALARM, RECORD)

    [alarm] = _pending_alarms(tmp_path)
    assert 'resolver_unavailable MCP call(s)' in alarm.summary


async def test_a_failed_read_files_the_alarm_rather_than_dropping_it(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
):
    caplog.set_level(logging.ERROR, logger=guard_storm_alarm.__name__)

    filed = await file_storm_once(EscalationFiler(_UnreadableQueue(tmp_path)), ALARM, RECORD)

    alarms = _pending_alarms(tmp_path)
    assert [esc.id for esc in alarms] == [filed]
    assert (alarms[0].category, alarms[0].agent_role, alarms[0].level) == (
        ALARM.category, ALARM.agent_role, 1,
    )
    errors = [
        record for record in caplog.records
        if record.name == guard_storm_alarm.__name__ and record.levelno == logging.ERROR
    ]
    assert len(errors) == 1
    assert errors[0].exc_info is not None


async def test_the_filed_alarm_keeps_its_persisted_fields(tmp_path: Path):
    filed = await file_storm_once(EscalationFiler(EscalationQueue(tmp_path)), ALARM, RECORD)

    [alarm] = _pending_alarms(tmp_path)
    assert alarm.id == filed
    assert alarm.task_id == Sentinel.UUID_PREFIX_STORM.value
    assert (alarm.category, alarm.agent_role) == (ALARM.category, ALARM.agent_role)
    assert alarm.severity == 'blocking'
    assert alarm.level == 1
    assert alarm.summary == (
        "3 resolver_unavailable MCP call(s) in 3600s for project='reify' "
        '\u2014 the test burst is active'
    )
    assert alarm.detail == '\n'.join([
        'count=3',
        "error_type='uuid_prefix_boundary_storm'",
        "outcome='resolver_unavailable'",
        "project='reify'",
        'threshold=3',
        'window_seconds=3600',
    ])
    assert alarm.suggested_action == ALARM.suggested_action
    assert alarm.filing_claimant_run_id is None


async def test_the_alarm_is_written_by_the_filing_door(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    callers = record_submit_callers(monkeypatch)

    await file_storm_once(EscalationFiler(EscalationQueue(tmp_path)), ALARM, RECORD)

    assert callers == ['escalation.filing']
