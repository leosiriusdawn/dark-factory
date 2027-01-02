"""The offline lane's recording of one class of test units (plans/verify-result-cache-prd-a8-recorded-runs.md
A8.5 "Where recording happens"): a class whose units are expensive to trace runs unobserved in every
verify, and is recorded here, on the landed head.

record_offline runs the project's own command in one session that lists only that class, on and observed.
So a unit whose recording holds replays at once, and only the rest are run and traced. The command is
started as a merge verify's test command is, since a unit's whole environment is part of what a recording
compares. What its session brought is admitted into the dispatcher's registry through the one admission
sequence (admit.py), citing an event of its own. Its divergences are pinned there and then; the
dispatcher files and tells them after its next verify.

It prints only comments that name no test, and its command's output goes to a log: the lane would read a
failing test out of either. A unit that fails is a verify's finding and changes nothing here.
"""
from __future__ import annotations

import asyncio
import os
import uuid
from collections import Counter
from collections.abc import Awaitable
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Final, Protocol

from shared.lane_probe import NO_VERDICT_EXIT_STATUS

from orchestrator.config import OrchestratorConfig
from orchestrator.deployed_sha import checkout_head
from orchestrator.event_store import EventStore, EventType
from orchestrator.pytest_temp_root import private_pytest_temp_root
from orchestrator.verify import PER_LEG_VARIABLES, _run_cmd
from orchestrator.verify_cache.audit_run import gate_env_overlay
from orchestrator.verify_cache.observed_pass import say
from orchestrator.verify_cache.units.dispatch import Off, TestUnitsAccess, VerifySessions
from orchestrator.verify_cache.units.documents import (
    NotRecordedReason,
    SessionReport,
    TestUnitClass,
    TestUnitDecision,
    TestUnitEnding,
)
from orchestrator.verify_cache.units.verify_record import CacheUse, LegSession, SessionUse
from orchestrator.verify_evidence import Leg

#: How much of the lane's own limit on a run its command may take: the rest is for stopping the collector
#: and admitting what it recorded.
TIME_LIMIT_SHARE: Final = 0.9

#: Why a unit that ran is rightly not recorded, which is no fault of the cache's: it failed, the policy
#: never traces it, or it is of another class.
_RIGHTLY_NOT_RECORDED: Final = frozenset({
    NotRecordedReason.FAILED, NotRecordedReason.NEVER_TRACE, NotRecordedReason.CLASS_OFF,
})


@dataclass(frozen=True)
class OfflineRecording:
    """One recording of *unit_class* in *tree*: the project's *command* that runs its units, for at most
    *timeout_secs*, its output in *log_path*. That lies outside the tree, which a unit may list."""

    tree: Path
    unit_class: TestUnitClass
    command: str
    timeout_secs: float
    log_path: Path


class RecordOutcome(StrEnum):
    RECORDED = 'recorded'
    """The command ran its units in the session, and what they brought is admitted."""
    NOTHING_TO_DO = 'nothing_to_do'
    """The class is not to be recorded here, or the cache is off by rule: nothing was started."""
    FAILED = 'failed'
    """It was to record the class and could not."""


class RunCommand(Protocol):
    """verify.py::_run_cmd as it is called here: the exit status, the output, and whether it timed out."""

    def __call__(
        self, cmd: str, cwd: Path, timeout: float, *, env: dict[str, str], log_path: Path,
    ) -> Awaitable[tuple[int, str, bool]]: ...


@dataclass(frozen=True)
class _Ended:
    """How the command ended, and the session it was handed."""

    exit_status: int
    stopped: bool
    session: LegSession


def new_run_id() -> str:
    """The run id of one recording command, which its event and its recordings carry."""
    return f'offline-record-{uuid.uuid4().hex[:12]}'


def exit_status(outcome: RecordOutcome, *, lane_reads_no_verdict: bool) -> int:
    """What the command exits with for *outcome*: no verdict when there was nothing to do and the lane reads that."""
    if outcome is RecordOutcome.NOTHING_TO_DO:
        return NO_VERDICT_EXIT_STATUS if lane_reads_no_verdict else 0
    return 0 if outcome is RecordOutcome.RECORDED else 1


async def record_offline(
    what: OfflineRecording, config: OrchestratorConfig, access: TestUnitsAccess, events: EventStore, *,
    run_command: RunCommand = _run_cmd,
) -> RecordOutcome:
    """Record *what* into *access*'s registry, citing an event written to *events*."""
    say(f'{what.unit_class.value} units of {what.tree}, recorded into {access.store.path}')
    unlisted = _not_to_record(what.unit_class, config)
    if unlisted is not None:
        return _said(RecordOutcome.NOTHING_TO_DO, unlisted)
    head_sha = await asyncio.to_thread(checkout_head, what.tree)
    async with access.prepare_recording(config.verify_cache, unit_class=what.unit_class, worktree=what.tree) as sessions:
        ran = await _run(what, config, sessions, run_command)
        if isinstance(ran, Off):
            by_rule = LegSession.off(None, Leg.TEST, ran.reason).cache_use is CacheUse.NOT_ASKED
            return _said(
                RecordOutcome.NOTHING_TO_DO if by_rule else RecordOutcome.FAILED,
                f'the cache is off: {ran.reason.value}' + ('' if ran.detail is None else f', {ran.detail}'))
        record = sessions.record([ran.session])
    event_id = events.emit(EventType.test_unit_recording, data={
        'unit_class': what.unit_class.value, 'head_sha': head_sha, 'exit_status': ran.exit_status,
        'stopped': ran.stopped, 'test_unit': record.event_fields(),
    })
    _say_what_ran(what, ran)
    if event_id is None:
        return _said(RecordOutcome.FAILED, 'its event could not be written, so nothing may be recorded')
    try:
        await access.admit_or_raise(record, evidence_event_id=event_id, run_id=events.run_id)
    except Exception as exc:
        return _said(RecordOutcome.FAILED, f'what it brought was not admitted: {type(exc).__name__}: {exc}')
    why = _why_failed(ran, what.unit_class)
    return _said(RecordOutcome.RECORDED, f'event {event_id}') if why is None else _said(RecordOutcome.FAILED, why)


def _not_to_record(unit_class: TestUnitClass, config: OrchestratorConfig) -> str | None:
    """Why *config* does not have *unit_class* recorded here; None when it does."""
    if unit_class not in config.verify_cache.allowed_test_unit_classes():
        return f'verify_cache.units_{unit_class.value} is off'
    if unit_class not in config.verify_cache.units_offline_recording:
        return f'verify_cache.units_offline_recording does not list {unit_class.value}, so verifies record it'
    return None


async def _run(
    what: OfflineRecording, config: OrchestratorConfig, sessions: VerifySessions, run_command: RunCommand,
) -> _Ended | Off:
    """The project's command run in a session of *sessions*, or why it was handed none and not started."""
    env = gate_env_overlay(config, None)
    what.log_path.parent.mkdir(parents=True, exist_ok=True)
    async with (
        private_pytest_temp_root() as temp_root,
        sessions.session(
            None, Leg.TEST, leg_env=env, first_of_leg=True, timeout=what.timeout_secs,
            dispatcher_variables=PER_LEG_VARIABLES,
        ) as handed,
    ):
        if isinstance(handed.session, Off):
            return handed.session
        env = handed.export_into(temp_root.export_into(env, overlaid_on=os.environ))
        status, _output, stopped = await run_command(
            what.command, what.tree, what.timeout_secs, env=env, log_path=what.log_path)
        return _Ended(status, stopped, await handed.ended(timed_out=stopped))


def _why_failed(ran: _Ended, unit_class: TestUnitClass) -> str | None:
    """Why *ran* did not record *unit_class* although it was to; None when it did, whatever its units'
    results."""
    session = ran.session
    if ran.stopped:
        return 'the command was stopped at its time limit'
    if session.use is SessionUse.UNUSED:
        return 'the command never used the session: it ran no unit under $DF_VERIFY_UNITS'
    if session.report is None:
        return f'the session left no complete report: {session.reason}'
    if untraced := session.report.not_recorded.get(NotRecordedReason.UNTRACED, 0):
        return f'{untraced} units ran without a tracer'
    if session.cache_use is not CacheUse.USED:
        return 'the cache could not be used' + (' after its canary failed' if session.canary_failed else '')
    if all(unit.unit_class is not unit_class for unit in session.report.units):
        return f'the command ran no {unit_class.value} unit'
    if ran.exit_status != 0 and not session.failed_units:
        return f'the command exited {ran.exit_status} though no unit failed'
    return _why_none_recorded(session.report, unit_class)


def _why_none_recorded(report: SessionReport, unit_class: TestUnitClass) -> str | None:
    """Why *report* brought nothing of *unit_class* though units of it passed: no recording, and none that
    replayed. None when it brought something, or when nothing that passed was to be recorded."""
    passed = sum(1 for unit in report.units if unit.unit_class is unit_class and unit.ended is TestUnitEnding.PASSED)
    replayed = any(unit.decision is TestUnitDecision.REPLAY for unit in report.units)
    if report.recordings or replayed or not passed:
        return None
    if report.not_recorded and report.not_recorded.keys() <= _RIGHTLY_NOT_RECORDED:
        return None
    return f'none of the {passed} {unit_class.value} units that passed was recorded ({_not_recorded(report)})'


def _not_recorded(report: SessionReport) -> str:
    counts = ', '.join(f'{reason.value} {count}' for reason, count in sorted(report.not_recorded.items()))
    return f'not recorded: {counts or "nothing says why"}'


def _say_what_ran(what: OfflineRecording, ran: _Ended) -> None:
    """The command's end and its units in numbers, and what went wrong with the cache in it."""
    say(f'the command exited {ran.exit_status}, its output in {what.log_path}')
    report = ran.session.report
    if report is not None:
        decided = Counter(unit.decision for unit in report.units)
        failed = sum(1 for unit in report.units if unit.ended is TestUnitEnding.FAILED)
        say(f'{decided[TestUnitDecision.REPLAY]} replayed, {decided[TestUnitDecision.RUN]} ran, {failed} failed, '
            f'{len(report.recordings)} recorded, {len(report.divergences)} divergences')
        if report.not_recorded:
            say(_not_recorded(report))
    for fault in ran.session.faults:
        say(f'fault: {fault}')


def _said(outcome: RecordOutcome, why: str) -> RecordOutcome:
    say(f'{outcome.value}: {why}')
    return outcome
