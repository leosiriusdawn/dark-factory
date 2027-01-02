"""How a held attempt and a benched host appear on the escalation ladder, and how they leave it.

There is one level-1 record per held attempt, filed on its task, and one per
bench, filed on the host's own sentinel. Each is deduplicated for its whole
life, so filing again after a crash answers with the record that is already
there. ``agent_recovery.py`` decides when; nothing here reads the journal.

Contract: ``plans/remote-agent-workers-prd.md`` §4.
"""

from __future__ import annotations

import asyncio
import logging
import shlex
from collections.abc import Awaitable, Callable
from typing import Any, Final

from escalation.categories import EscalationCategory
from escalation.filing import (
    EscalationDraft,
    EscalationFiler,
    Filed,
    FilingPolicy,
    OpenAtLevel,
    SentinelSubject,
    Suppressed,
    TaskSubject,
    TerminalTask,
)
from escalation.models import Escalation, Sentinel
from escalation.queue import EscalationQueue
from shared.task_statuses import TaskStatus

from orchestrator.agent_attempt_state import AttemptRecord, TerminationKind
from orchestrator.agent_host_health import HostHealth
from orchestrator.agent_recovery_ports import Ruling
from orchestrator.recovery_pins import records_pin_blocked_recovery
from orchestrator.sentinel_alarm_wrappers import discharge_sentinel_wrappers

__all__ = ['AttemptEscalations']

logger = logging.getLogger(__name__)

_ROLE: Final = 'orchestrator-agent-recovery'
_CATEGORY: Final = EscalationCategory.INFRA_ISSUE
#: Where a workflow leaves its task. In any other status someone else has decided on the task, or it has ended.
_GIVEN_UP_BY_A_WORKFLOW: Final = frozenset({TaskStatus.PENDING, TaskStatus.IN_PROGRESS})
#: At every level, because parking a record raises it to level 2 and leaves it open.
_HOLD_POLICY: Final = FilingPolicy(
    dedup=OpenAtLevel(category=_CATEGORY, agent_role=_ROLE, same_fingerprint=True, any_level=True),
    level=1, terminal_task=TerminalTask.FILE)
_BENCH_POLICY: Final = FilingPolicy(
    dedup=OpenAtLevel(category=_CATEGORY, agent_role=_ROLE, any_level=True), level=1)


class AttemptEscalations:
    """The ``agent_recovery_ports.py::RecoveryEscalations`` over this project's escalation queue and task store."""

    def __init__(
        self, *, queue: Callable[[], EscalationQueue | None],
        task_status: Callable[[str], Awaitable[str | None]], block_task: Callable[[str], Awaitable[None]],
        filing_claimant: Callable[[], str | None],
    ) -> None:
        """*queue* answers None while there is none; *filing_claimant* names this process on what it files."""
        self._queue = queue
        self._task_status = task_status
        self._block_task = block_task
        self._filing_claimant = filing_claimant

    async def hand_over(self, record: AttemptRecord, detail: str) -> str | None:
        """Block the task a workflow gave up, then file the one record of this hold; its id, or None when none was filed."""
        if self._queue() is None:
            return None
        task_id = record.identity.task_id
        await self._block(task_id)
        return await self._file(EscalationDraft(
            subject=TaskSubject(task_id), agent_role=_ROLE, severity='blocking', category=_CATEGORY,
            summary=f'Remote attempt of task {task_id} on {record.host.name} is held: {record.require_hold().cause.reason}',
            detail=_hold_detail(record, detail), suggested_action='recover_or_abandon_agent_attempt',
            project_id=record.identity.project_id, dedupe_fingerprint=_fingerprint(record),
            filing_claimant_run_id=self._filing_claimant(),
        ), _HOLD_POLICY)

    async def ruling_on(self, escalation_id: str) -> Ruling | None:
        queue = self._queue()
        if queue is None:
            return None
        try:
            record = await asyncio.to_thread(queue.get, escalation_id)
        except (OSError, UnicodeDecodeError) as unreadable:
            logger.warning('escalation %s cannot be read: %s', escalation_id, unreadable)
            return None
        if record is None:
            logger.warning('escalation %s cannot be found, so its attempt waits for an operator', escalation_id)
            return None
        if record.status == 'pending':
            return None
        return Ruling(resolver=record.resolved_by or 'unknown', text=record.resolution or str(record.status))

    async def close(self, record: AttemptRecord, resolution: str) -> None:
        """Resolve what is open about *record*'s attempt; its blocked task resumes once no other record holds it."""
        await self._close(record.identity.task_id, resolution, fingerprint=_fingerprint(record))

    async def raise_bench(self, health: HostHealth) -> str | None:
        return await self._file(EscalationDraft(
            subject=_bench(health.host), agent_role=_ROLE, severity='blocking', category=_CATEGORY,
            summary=f'Agent host {health.host} is benched after {health.failures} failures in a row',
            detail=_bench_detail(health), suggested_action='recheck_agent_host',
            filing_claimant_run_id=self._filing_claimant(),
        ), _BENCH_POLICY)

    async def clear_bench(self, host: str) -> None:
        await self._close(_bench(host).task_id, f'{host} passed its recheck', fingerprint=None)

    async def _block(self, task_id: str) -> None:
        """Mark the task as waiting for a person, unless somebody else decided on it; the fence holds it either way."""
        try:
            if await self._task_status(task_id) in _GIVEN_UP_BY_A_WORKFLOW:
                await self._block_task(task_id)
        except Exception as error:
            logger.warning('task %s could not be written blocked: %s', task_id, error)

    async def _file(self, draft: EscalationDraft, policy: FilingPolicy) -> str | None:
        queue = self._queue()
        if queue is None:
            return None
        try:
            outcome = await EscalationFiler(queue).file(draft, policy)
        except Exception:
            logger.exception('the escalation about %s was not filed', draft.subject.task_id)
            return None
        match outcome:
            case Filed(id=escalation_id) | Suppressed(open_id=escalation_id):
                return escalation_id
            case _:
                logger.error('the escalation about %s is not known to be filed: %s', draft.subject.task_id, outcome)
                return None

    async def _close(self, subject: str, resolution: str, *, fingerprint: str | None) -> None:
        queue = self._queue()
        if queue is not None:
            await asyncio.to_thread(_resolve_own, queue, subject, resolution, fingerprint)


class _LastOneResumes:
    """Closes records so that only the last one that holds a task puts it back to pending.

    A record that leaves another one holding its task is closed with
    ``close_only``, as the other may be somebody's deliberate park. This is
    the part of the queue that ``discharge_sentinel_wrappers`` uses.
    """

    def __init__(self, queue: EscalationQueue) -> None:
        self._queue = queue

    def get(self, escalation_id: str) -> Escalation | None:
        return self._queue.get(escalation_id)

    def resolve(self, escalation_id: str, resolution: str, **how: Any) -> None:
        if (record := self._queue.get(escalation_id)) is None:
            return
        others = [
            other for other in self._queue.get_by_task(record.task_id, status='pending') if other.id != escalation_id]
        held = records_pin_blocked_recovery(record.task_id, others, live_claimant=False)
        self._queue.resolve(
            escalation_id, resolution, resolution_action='close_only' if held else 'resume', **how)


def _resolve_own(queue: EscalationQueue, subject: str, resolution: str, fingerprint: str | None) -> None:
    """Resolve recovery's open records about *subject*, and then a wrapper that holds nothing else."""
    own = queue.find_open(subject, level=None, agent_role=_ROLE, dedupe_fingerprint=fingerprint)
    closer = _LastOneResumes(queue)
    for record in own:
        closer.resolve(record.id, resolution, resolved_by=_ROLE, resolution_class='benign')
    if own:
        discharge_sentinel_wrappers(
            closer, queue.get_pending(), alarm_role=_ROLE, sentinel=subject, resolution=resolution)


def _fingerprint(record: AttemptRecord) -> str:
    return f'agent-attempt:{record.ref.request_id}:{record.ref.generation}'


def _bench(host: str) -> SentinelSubject:
    return SentinelSubject(Sentinel.AGENT_HOST_BENCHED, host)


def _hold_detail(record: AttemptRecord, detail: str) -> str:
    cause, answer = record.require_hold().cause, record.last_answer
    observed = 'no worker has answered' if answer is None else (
        f'at {answer.at.isoformat()} the worker said {answer.event.process}: {answer.event.detail}')
    attempt = f'--request {record.ref.request_id} --generation {record.ref.generation}'
    unsettled = record.open_effects
    told = ''.join(f' --effect {shlex.quote(effect.call.call_id)}=OUTCOME' for effect in unsettled)
    return '\n'.join((
        f'Project {record.identity.project_id}, task {record.identity.task_id}, role {record.identity.role}',
        f'Attempt {record.ref.request_id}, generation {record.ref.generation}, on host {record.host.name}',
        f'Held as {cause.reason}: {cause.detail}',
        f'Now: {detail}',
        f'Last observation: {observed}',
        *(f'Open tool {effect.named}: {effect.outcome or "no answer yet"}' for effect in unsettled),
        f'Next action: {cause.next_action}',
        '',
        'The task stays fenced: nothing is launched for it and its checkout is kept until this attempt ends.',
        'Resolving or dismissing this record orders one more recovery window; it does not lift the fence.',
        '',
        'Try again now:',
        f'  orchestrator agent-host recover {attempt}',
        *(() if not unsettled else (
            'Say what each open tool call did, with applied or not_applied for its OUTCOME, here and below. '
            'This lets the stored result be published:',
            f'  orchestrator agent-host recover {attempt}{told}')),
        'Give the work up, with proof that the old worker cannot act any more:',
        f'  orchestrator agent-host abandon {attempt}{told} --reason TEXT --loss TEXT '
        f'--terminated {{{"|".join(TerminationKind)}}} --evidence TEXT',
    ))


def _bench_detail(health: HostHealth) -> str:
    return '\n'.join((
        f'{health.host} failed {health.failures} times in a row and is benched since {health.benched_at}.',
        f'Last failure: {health.last_failure}',
        '',
        'It gets no new attempt until a recheck passes:',
        f'  orchestrator agent-host check --host {health.host}',
        'Recovery still asks it about the attempts it holds.',
    ))
