"""The cancelled-parent backstop: name, once, what a cancel left undispositioned.

Contract: plans/cancel-with-children-prd.md §4.11.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Final, Protocol

from shared.cancel_dispositions import (
    CALLER_ACTIONS,
    CANCEL_CHILDREN_SKILL,
    CancelAction,
    CancelChildrenInvalid,
    CancelChildrenView,
    ChildRelation,
    ChildRow,
    DispositionSource,
    parse_superseded_by,
    rows_to_json,
)

from fused_memory.middleware.cancel_children_gate import ExecutionOutcome
from fused_memory.middleware.metadata_dict import raw_metadata_dict
from fused_memory.middleware.task_interceptor import interceptor_write_succeeded
from fused_memory.models.scope import ProjectRoot
from fused_memory.reconciliation.journal import ReconciliationJournal
from fused_memory.reconciliation.reconciler_escalation import (
    EscalationQueueFactory,
    file_reconciler_l1,
)
from fused_memory.reconciliation.write_outcome import write_error_code
from fused_memory.services.orchestrator_detector import is_orchestrator_live_for

__all__ = [
    'BACKSTOP_AGENT_ID',
    'AbortReason',
    'BackstopTasks',
    'CancelBackstop',
    'MootRoute',
    'Residual',
    'Skip',
    'StampOutcome',
    'SweepAction',
    'classify',
]

logger = logging.getLogger(__name__)

BACKSTOP_AGENT_ID: Final = 'reconciliation-sweep'


class SweepAction(StrEnum):
    """Every action and journal ``type`` the backstop emits."""

    SKIPPED_SUPERSEDER = 'descendant_skipped_superseder'
    SKIPPED_DISPOSITIONED = 'descendant_skipped_dispositioned'
    SKIPPED_ALREADY_REPOINTED = 'descendant_skipped_already_repointed'
    SKIPPED_SETTLED = 'descendant_skipped_settled'
    CANCELLED = 'descendant_cancelled'
    BLOCKED = 'descendant_blocked'
    ESCALATED = 'descendant_escalated'
    ABORTED = 'sweep_aborted'
    BLOCK_METADATA_STAMP = 'block_metadata_stamp'


class StampOutcome(StrEnum):
    """A block route's metadata stamp that did not land, carried as ``metadata_stamp``."""

    REJECTED = 'rejected'
    FAILED = 'failed'


class AbortReason(StrEnum):
    PARENT_UNREADABLE = 'parent_unreadable'
    PARENT_NOT_CANCELLED = 'parent_not_cancelled'
    ENUMERATION_FAILED = 'enumeration_failed'


class BackstopTasks(Protocol):
    """The interceptor seams the backstop goes through, so every gate and lock still runs."""

    async def get_task(self, task_id: str, project_root: str, tag: str | None = None) -> dict: ...

    async def get_cancel_children(
        self,
        task_id: str,
        project_root: str,
        superseded_by: list[int] | None = None,
        tag: str | None = None,
        *,
        agent_id: str | None = None,
    ) -> dict: ...

    async def set_task_status(
        self,
        task_id: str,
        status: str,
        project_root: str,
        tag: str | None = None,
        *,
        claimant_run_id: str | None = ...,
        heartbeat_at: str | None = ...,
        agent_id: str | None = None,
        children: dict | None = None,
        _disposition_source: DispositionSource = ...,
    ) -> dict:
        """The claimant pair is never passed; it is declared because the interceptor
        defaults it with an untyped sentinel that pyright would otherwise check."""
        ...

    async def update_task(
        self, task_id: str, project_root: str, *, metadata: str, append: bool,
    ) -> dict: ...


@dataclass(frozen=True)
class Skip:
    action: SweepAction
    disposition: CancelAction | None = None


@dataclass(frozen=True)
class MootRoute:
    """A review follow-up with nothing of its scope on main: the backstop moots it late."""


@dataclass(frozen=True)
class Residual:
    co_cancel_failed: bool


def _co_cancel_failed(row: ChildRow) -> bool:
    """A live child whose entry for this parent is co_cancelled: its own cancel did not land."""
    disposition = row.existing_disposition
    return disposition is not None and disposition.action == CancelAction.CO_CANCELLED


def _is_moot_candidate(row: ChildRow) -> bool:
    return (
        row.relation in (ChildRelation.SPAWNED_FROM, ChildRelation.BOTH)
        and bool(row.escalation_id)
        and row.declared_files_missing_from_main_total == row.declared_files_total
        and not row.has_live_children
    )


def classify(row: ChildRow) -> Skip | MootRoute | Residual:
    """PRD §4.11's per-child decision; the first rule that matches wins."""
    disposition = row.existing_disposition
    if row.named_superseder:
        return Skip(SweepAction.SKIPPED_SUPERSEDER)
    if disposition is not None and disposition.action in CALLER_ACTIONS:
        return Skip(SweepAction.SKIPPED_DISPOSITIONED, disposition.action)
    if row.depends_on_superseder:
        return Skip(SweepAction.SKIPPED_ALREADY_REPOINTED)
    if _is_moot_candidate(row):
        return MootRoute()
    return Residual(co_cancel_failed=_co_cancel_failed(row))


@dataclass(frozen=True)
class _Reading:
    """One enumeration of the parent's live children and when it was taken."""

    rows: tuple[ChildRow, ...]
    measured_at: str


def _keys(rows: Sequence[ChildRow]) -> list[str]:
    return [row.key for row in rows]


def _moot_reason(row: ChildRow, parent_id: str) -> str:
    return (
        f'review follow-up ({row.escalation_id}) of cancelled task {parent_id}: none of its '
        f'{row.declared_files_total} declared files is on main and it has no live children'
    )


def render_summary(parent_id: str, residue: Sequence[ChildRow]) -> str:
    return f'Cancelled task {parent_id} left {len(residue)} live child(ren) undispositioned'


def render_detail(
    parent_id: str, residue: Sequence[ChildRow], blocked: Sequence[str] = (),
) -> str:
    lines = [
        f'Task {parent_id} was cancelled without a disposition for every live child.',
        f'Undispositioned children: {", ".join(_keys(residue))}.',
    ]
    co_cancel_failed = [row for row in residue if _co_cancel_failed(row)]
    if co_cancel_failed:
        lines.append(
            'Co-cancelled with the parent, but their own cancel did not land: '
            f'{", ".join(_keys(co_cancel_failed))}.'
        )
    if blocked:
        lines.append(f'Blocked in-band, as no orchestrator was live: {", ".join(blocked)}.')
    lines.append(
        f'Resolve with `{CANCEL_CHILDREN_SKILL} {parent_id} --late`, then close_only; '
        'never abandon.'
    )
    return '\n'.join(lines)


def _observation(row: ChildRow) -> str:
    disposition = row.existing_disposition
    return (
        f'task {row.key} {row.title!r} is {row.status}, relation {row.relation}; '
        f'{row.declared_files_missing_from_main_total} of {row.declared_files_total} '
        f'declared files missing from main; has_live_children={row.has_live_children}; '
        f'escalation_id={row.escalation_id}; '
        f'existing_disposition={None if disposition is None else disposition.action}; '
        f'co_cancel_failed={_co_cancel_failed(row)}'
    )


def render_evidence(residue: Sequence[ChildRow], measured_at: str) -> list[dict[str, str]]:
    return [
        {
            'observation': _observation(row),
            'measured_at': measured_at,
            'ref': f'task:{row.project_id}:{row.id}',
        }
        for row in residue
    ]


class CancelBackstop:
    """One cancelled parent's sweep: skip what was dispositioned, name the rest once."""

    def __init__(
        self,
        *,
        tasks: BackstopTasks,
        journal: ReconciliationJournal,
        escalation_queue_factory: EscalationQueueFactory | None,
    ) -> None:
        self._tasks = tasks
        self._journal = journal
        self._escalation_queue_factory = escalation_queue_factory

    async def sweep(
        self, *, parent_id: str, project_root: ProjectRoot, run_id: str,
    ) -> list[dict]:
        """Every action taken for *parent_id*'s live children; failures are contained."""
        if not parent_id.isdecimal():
            return []
        try:
            parent = await self._tasks.get_task(parent_id, project_root)
        except Exception as exc:
            logger.warning('cancel_backstop: parent %s unreadable: %s', parent_id, exc)
            return [_aborted(parent_id, AbortReason.PARENT_UNREADABLE)]
        if parent.get('status') != 'cancelled':
            return [_aborted(parent_id, AbortReason.PARENT_NOT_CANCELLED)]
        superseded_by = _superseded_by(parent, parent_id)
        reading = await self._read(parent_id, project_root, superseded_by)
        if reading is None:
            return [_aborted(parent_id, AbortReason.ENUMERATION_FAILED)]
        actions: list[dict] = []
        candidates: list[ChildRow] = []
        moot: list[ChildRow] = []
        for row in reading.rows:
            verdict = classify(row)
            if isinstance(verdict, Skip):
                actions.append(await self._skip(row, verdict, parent_id=parent_id, run_id=run_id))
                continue
            candidates.append(row)
            if isinstance(verdict, MootRoute):
                moot.append(row)
        if not candidates:
            return actions
        mooted: list[dict] = []
        if moot:
            mooted = await self._moot(
                moot, parent_id=parent_id, project_root=project_root, run_id=run_id,
            )
        actions.extend(mooted)
        skipped, residue, measured_at = await self._corroborate(
            candidates, reading,
            parent_id=parent_id, project_root=project_root,
            superseded_by=superseded_by, run_id=run_id,
            settled_by_moot=frozenset(action['task_id'] for action in mooted),
        )
        actions.extend(skipped)
        if not residue:
            return actions
        blocked: list[dict] = []
        if not await asyncio.to_thread(is_orchestrator_live_for, project_root):
            blocked = await self._block_dependents(
                residue, parent_id=parent_id, project_root=project_root, run_id=run_id,
            )
        actions.extend(blocked)
        actions.extend(await self._file(
            residue, parent_id=parent_id, project_root=project_root,
            run_id=run_id, measured_at=measured_at,
            blocked=[action['task_id'] for action in blocked],
        ))
        return actions

    async def _read(
        self, parent_id: str, project_root: ProjectRoot, superseded_by: tuple[int, ...],
    ) -> _Reading | None:
        measured_at = datetime.now(UTC).isoformat()
        try:
            raw = await self._tasks.get_cancel_children(
                parent_id, project_root,
                superseded_by=list(superseded_by) or None, agent_id=BACKSTOP_AGENT_ID,
            )
            if 'error' in raw:
                logger.warning('cancel_backstop: get_cancel_children refused %s: %r', parent_id, raw)
                return None
            view = CancelChildrenView.model_validate(raw)
        except Exception as exc:
            logger.warning(
                'cancel_backstop: enumerating the children of cancelled parent %s failed: %s',
                parent_id, exc,
            )
            return None
        return _Reading(rows=view.children, measured_at=measured_at)

    async def _corroborate(
        self,
        candidates: Sequence[ChildRow],
        first: _Reading,
        *,
        parent_id: str,
        project_root: ProjectRoot,
        superseded_by: tuple[int, ...],
        run_id: str,
        settled_by_moot: frozenset[str],
    ) -> tuple[list[dict], list[ChildRow], str]:
        """The one live re-read: each candidate's fresh row decides, an absent one is settled,
        silently when the moot route already reported it. A failed re-read keeps the first
        read's rows (fail open)."""
        fresh = await self._read(parent_id, project_root, superseded_by)
        if fresh is None:
            logger.warning(
                'cancel_backstop: re-read for parent %s failed; filing from the first read',
                parent_id,
            )
            return [], list(candidates), first.measured_at
        by_key = {row.key: row for row in fresh.rows}
        skipped: list[dict] = []
        residue: list[ChildRow] = []
        for candidate in candidates:
            row = by_key.get(candidate.key)
            if row is None and candidate.key in settled_by_moot:
                continue
            verdict = Skip(SweepAction.SKIPPED_SETTLED) if row is None else classify(row)
            if isinstance(verdict, Skip):
                skipped.append(await self._skip(
                    row or candidate, verdict, parent_id=parent_id, run_id=run_id,
                ))
            else:
                residue.append(row or candidate)
        return skipped, residue, fresh.measured_at

    async def _moot(
        self, rows: Sequence[ChildRow], *, parent_id: str, project_root: ProjectRoot, run_id: str,
    ) -> list[dict]:
        """ONE late moot call on the parent, stamped by the backstop; an action per child it
        cancelled. A refusal or raise is journalled; the re-read makes any child still live
        residue."""
        attempt: dict[str, Any] = {
            'type': SweepAction.CANCELLED, 'parent_id': parent_id, 'task_ids': _keys(rows),
        }
        try:
            resp = await self._tasks.set_task_status(
                parent_id, 'cancelled', project_root,
                children={
                    row.key: {'action': 'moot', 'reason': _moot_reason(row, parent_id)}
                    for row in rows
                },
                agent_id=BACKSTOP_AGENT_ID,
                _disposition_source=DispositionSource.BACKSTOP,
            )
        except Exception as exc:
            logger.warning('cancel_backstop: late moot for parent %s failed: %s', parent_id, exc)
            await self._journal.add_run_action(
                run_id, 'skip', 'taskmaster', 'set_task_status',
                {**attempt, 'error': str(exc)[:200]}, causation_id=run_id,
            )
            return []
        if not interceptor_write_succeeded(resp):
            error_code = write_error_code(resp)
            logger.warning(
                'cancel_backstop: late moot for parent %s refused: %s', parent_id, error_code,
            )
            await self._journal.add_run_action(
                run_id, 'skip', 'taskmaster', 'set_task_status',
                {**attempt, 'error': error_code}, causation_id=run_id,
            )
        actions: list[dict] = []
        for executed in resp.get('executed', ()):
            if executed.get('outcome') != ExecutionOutcome.CANCELLED:
                continue
            action = {
                'type': SweepAction.CANCELLED,
                'task_id': str(executed['child']),
                'parent_id': parent_id,
            }
            await self._journal.add_run_action(
                run_id, 'write', 'taskmaster', 'set_task_status', action, causation_id=run_id,
            )
            actions.append(action)
        return actions

    async def _block_dependents(
        self,
        residue: Sequence[ChildRow],
        *,
        parent_id: str,
        project_root: ProjectRoot,
        run_id: str,
    ) -> list[dict]:
        """With no live orchestrator to see the record, block each dependent residue child
        in-band too; a spawned_from-only or external child is only named."""
        actions: list[dict] = []
        for row in residue:
            if row.relation not in (ChildRelation.DEPENDENT, ChildRelation.BOTH):
                continue
            action = await self._block(
                row, parent_id=parent_id, project_root=project_root, run_id=run_id,
            )
            if action is not None:
                actions.append(action)
        return actions

    async def _block(
        self, row: ChildRow, *, parent_id: str, project_root: ProjectRoot, run_id: str,
    ) -> dict | None:
        """Block one child, then stamp the keys targeted.py::_unblock_veto_reason reads. The
        stamp follows only a landed flip, so those keys appear only on tasks this route
        blocked; a stamp that does not land never downgrades the flip."""
        attempt: dict[str, Any] = {
            'task_id': row.key, 'parent_id': parent_id, 'type': SweepAction.BLOCKED,
        }
        try:
            resp = await self._tasks.set_task_status(row.key, 'blocked', project_root)
        except Exception as exc:
            logger.warning(
                'cancel_backstop: block of %s (parent %s) failed: %s', row.key, parent_id, exc,
            )
            await self._journal.add_run_action(
                run_id, 'skip', 'taskmaster', 'set_task_status',
                {**attempt, 'error': str(exc)[:200]}, causation_id=run_id,
            )
            return None
        if not interceptor_write_succeeded(resp):
            error_code = write_error_code(resp)
            logger.warning(
                'cancel_backstop: block of %s (parent %s) refused: %s',
                row.key, parent_id, error_code,
            )
            await self._journal.add_run_action(
                run_id, 'skip', 'taskmaster', 'set_task_status',
                {**attempt, 'error': error_code}, causation_id=run_id,
            )
            return None
        await self._journal.add_run_action(
            run_id, 'write', 'taskmaster', 'set_task_status',
            {**attempt, 'new_status': 'blocked'}, causation_id=run_id,
        )
        action: dict[str, Any] = {
            'type': SweepAction.BLOCKED, 'task_id': row.key, 'parent_id': parent_id,
        }
        stamp = await self._stamp_block(
            row, parent_id=parent_id, project_root=project_root, run_id=run_id,
        )
        if stamp is not None:
            action['metadata_stamp'] = stamp
        return action

    async def _stamp_block(
        self, row: ChildRow, *, parent_id: str, project_root: ProjectRoot, run_id: str,
    ) -> StampOutcome | None:
        metadata: dict[str, Any] = {
            'parent_cancelled': parent_id,
            'needs_recheck_against_main': True,
            'parent_cancelled_relation': row.relation.value,
        }
        if row.escalation_id:
            metadata['review_escalation_id'] = row.escalation_id
        detail: dict[str, Any] = {
            'task_id': row.key, 'parent_id': parent_id, 'type': SweepAction.BLOCK_METADATA_STAMP,
        }
        try:
            resp = await self._tasks.update_task(
                row.key, project_root, metadata=json.dumps(metadata), append=True,
            )
        except Exception as exc:
            logger.warning(
                'cancel_backstop: block stamp of %s (parent %s) failed: %s',
                row.key, parent_id, exc,
            )
            await self._journal.add_run_action(
                run_id, 'skip', 'taskmaster', 'update_task',
                {**detail, 'error': str(exc)[:200]}, causation_id=run_id,
            )
            return StampOutcome.FAILED
        if not interceptor_write_succeeded(resp):
            error_code = write_error_code(resp)
            logger.warning(
                'cancel_backstop: block stamp of %s (parent %s) refused: %s',
                row.key, parent_id, error_code,
            )
            await self._journal.add_run_action(
                run_id, 'skip', 'taskmaster', 'update_task',
                {**detail, 'error': error_code}, causation_id=run_id,
            )
            return StampOutcome.REJECTED
        await self._journal.add_run_action(
            run_id, 'write', 'taskmaster', 'update_task', detail, causation_id=run_id,
        )
        return None

    async def _skip(self, row: ChildRow, skip: Skip, *, parent_id: str, run_id: str) -> dict:
        action: dict[str, Any] = {'type': skip.action, 'task_id': row.key, 'parent_id': parent_id}
        if skip.disposition is not None:
            action['action'] = skip.disposition.value
        await self._journal.add_run_action(
            run_id, 'skip', 'taskmaster', 'cancel_backstop', action, causation_id=run_id,
        )
        return action

    async def _file(
        self,
        residue: Sequence[ChildRow],
        *,
        parent_id: str,
        project_root: ProjectRoot,
        run_id: str,
        measured_at: str,
        blocked: Sequence[str],
    ) -> list[dict]:
        """ONE residue record on the parent; its journal row, or a skip row on a raise."""
        factory = self._escalation_queue_factory
        if factory is None:
            logger.debug(
                'cancel_backstop: escalation package unavailable; no residue record for %s',
                parent_id,
            )
            return []
        filing: dict[str, Any] = {
            'type': SweepAction.ESCALATED,
            'parent_id': parent_id,
            'task_ids': _keys(residue),
            'co_cancel_failed': [row.key for row in residue if _co_cancel_failed(row)],
        }
        try:
            escalation_id = await asyncio.to_thread(
                file_reconciler_l1, factory, project_root,
                task_id=parent_id,
                severity='blocking',
                category='scope_violation',
                summary=render_summary(parent_id, residue),
                detail=render_detail(parent_id, residue, blocked),
                suggested_action=f'{CANCEL_CHILDREN_SKILL} {parent_id} --late',
                evidence=render_evidence(residue, measured_at),
                cancel_children=rows_to_json(residue),
            )
        except Exception as exc:
            logger.warning(
                'cancel_backstop: residue record for parent %s not filed: %s', parent_id, exc,
            )
            await self._journal.add_run_action(
                run_id, 'skip', 'escalation', 'submit',
                {**filing, 'error': str(exc)[:200]}, causation_id=run_id,
            )
            return []
        filed = {**filing, 'escalation_id': escalation_id}
        await self._journal.add_run_action(
            run_id, 'write', 'escalation', 'submit', filed, causation_id=run_id,
        )
        return [filed]


def _aborted(parent_id: str, reason: AbortReason) -> dict:
    return {'type': SweepAction.ABORTED, 'reason': reason, 'parent_id': parent_id}


def _superseded_by(parent: dict, parent_id: str) -> tuple[int, ...]:
    raw = raw_metadata_dict(parent.get('metadata'), source='cancel_backstop').get('superseded_by')
    if raw is None:
        return ()
    try:
        return parse_superseded_by(raw, parent_id=int(parent_id))
    except CancelChildrenInvalid as exc:
        logger.warning(
            'cancel_backstop: parent %s superseded_by %r unreadable, read as none: %s',
            parent_id, raw, exc,
        )
        return ()
