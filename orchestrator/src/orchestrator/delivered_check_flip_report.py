"""File one report per (owner, check) that a landing flipped from DELIVERED to FAILED.

The report reaches the watcher before any dependent blocks: the scheduler's delivered-check
gate waits ``delivered_checks.grace_cycles`` failing ticks first. It is filed against the
OWNER, the task whose metadata a repair edits, under ``delivered_check_flipped``; there is no
blocked dependent yet, so it is not a ``dependency_capability`` record. Detection is
:mod:`orchestrator.delivered_check_flips`; this module adds the task-store join, the text and
the filing, and never fails the landing that triggered it.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any, Literal, Protocol

from escalation.categories import EscalationCategory
from escalation.models import DeliveredCheckOwner, Escalation
from shared.capability_manifest import CHECK_SUBJECT_FIELD
from shared.declared_checks import declared_checks
from shared.task_fields import dependency_ids
from shared.task_metadata_wire import coerce_task_metadata
from shared.task_statuses import ACTIVE

from orchestrator import git_ops
from orchestrator.delivered_check_flips import CheckFlip, CheckOwner, Runner, detect_check_flips
from orchestrator.delivered_check_owner import (
    derive_check_owner,
    render_declaration_sites,
    verify_check_owner,
)
from orchestrator.task_status import TERMINAL_STATUSES
from orchestrator.triage_text import clip_summary

__all__ = [
    'FILER_ROLE',
    'OPEN_FIELDS',
    'OWNER_FIELDS',
    'FlipEscalations',
    'FlipTaskStore',
    'owners_with_open_dependents',
    'read_check_owners',
    'report_check_flips',
]

logger = logging.getLogger(__name__)

FILER_ROLE = 'orchestrator-check-flip'
OPEN_FIELDS = ('id', 'status', 'dependencies')
OWNER_FIELDS = ('id', 'status', 'metadata.delivered_checks', 'metadata.prd_path')

_CATEGORY = EscalationCategory.DELIVERED_CHECK_FLIPPED.value


class FlipTaskStore(Protocol):
    async def get_tasks(
        self,
        *,
        statuses: Iterable[str] | None = ...,
        ids: Iterable[str] | None = ...,
        fields: Iterable[str] | None = ...,
        distinguish_failure: Literal[True],
    ) -> list[dict] | None: ...


class FlipEscalations(Protocol):
    def get_by_task(self, task_id: str, status: str | None = ...) -> list[Escalation]: ...
    def make_id(self, key: str) -> str: ...
    def submit(self, escalation: Escalation) -> str: ...


def owners_with_open_dependents(
    open_tasks: Iterable[Mapping[str, Any]],
    owner_rows: Iterable[Mapping[str, Any]],
) -> tuple[CheckOwner, ...]:
    """Each terminal owner row declaring checks, joined to the open tasks depending on it."""
    dependents: dict[str, list[str]] = {}
    for task in open_tasks:
        for dep_id in dependency_ids(task):
            waiting = dependents.setdefault(dep_id, [])
            if str(task.get('id')) not in waiting:
                waiting.append(str(task.get('id')))
    owners: list[CheckOwner] = []
    for row in owner_rows:
        task_id = str(row.get('id'))
        metadata = coerce_task_metadata(row.get('metadata'))
        if (
            row.get('status') not in TERMINAL_STATUSES
            or metadata is None
            or not declared_checks(metadata).checks
            or not dependents.get(task_id)
        ):
            continue
        owners.append(CheckOwner(task_id, metadata, tuple(dependents[task_id])))
    return tuple(owners)


async def read_check_owners(tasks: FlipTaskStore) -> tuple[CheckOwner, ...] | None:
    """Every terminal owner with an open dependent, from two projected reads; ``None`` when a read fails."""
    open_tasks = await tasks.get_tasks(
        statuses=sorted(ACTIVE), fields=list(OPEN_FIELDS), distinguish_failure=True,
    )
    if open_tasks is None:
        return None
    referenced = sorted({dep_id for task in open_tasks for dep_id in dependency_ids(task)})
    if not referenced:
        return ()
    owner_rows = await tasks.get_tasks(
        statuses=sorted(TERMINAL_STATUSES), ids=referenced, fields=list(OWNER_FIELDS),
        distinguish_failure=True,
    )
    if owner_rows is None:
        return None
    return owners_with_open_dependents(open_tasks, owner_rows)


async def report_check_flips(
    *,
    merging_task_id: str,
    base_sha: str,
    head_sha: str,
    tasks: FlipTaskStore,
    escalations: FlipEscalations | None,
    project_root: str | Path,
    check_timeout_secs: float,
    runner: Runner = git_ops._run,
) -> tuple[CheckFlip, ...]:
    """Detect the flips of landing *base_sha*..*head_sha* and file one record per new
    (owner, check). Returns the flips. Never raises."""
    try:
        owners = await read_check_owners(tasks)
        if owners is None:
            logger.warning(
                'delivered-check flip report for task %s: task store read failed; nothing checked',
                merging_task_id,
            )
            return ()
        flips = await detect_check_flips(
            owners, base_sha=base_sha, head_sha=head_sha, project_root=project_root,
            check_timeout_secs=check_timeout_secs, runner=runner,
        )
        if escalations is not None:
            metadata_of = {owner.task_id: owner.metadata for owner in owners}
            for flip in flips:
                await _file_flip(
                    flip, escalations, owner_metadata=metadata_of[flip.owner_id],
                    merging_task_id=merging_task_id, base_sha=base_sha, head_sha=head_sha,
                    project_root=project_root,
                )
        return flips
    except Exception:
        logger.warning(
            'delivered-check flip report for task %s failed', merging_task_id, exc_info=True,
        )
        return ()


async def _file_flip(
    flip: CheckFlip,
    escalations: FlipEscalations,
    *,
    owner_metadata: Mapping[str, Any],
    merging_task_id: str,
    base_sha: str,
    head_sha: str,
    project_root: str | Path,
) -> None:
    if _already_reported(flip, escalations):
        return
    owner = derive_check_owner(
        dep_id=flip.owner_id, dep_metadata=owner_metadata, check_name=flip.check_name,
        project_root=project_root,
    )
    try:
        owner = await asyncio.to_thread(
            verify_check_owner, owner, project_root=project_root, ref=head_sha,
        )
    except Exception:
        logger.warning('delivered-check flip: owner verification failed for %r', owner, exc_info=True)
    summary, detail = _render_flip(
        flip, owner, merging_task_id=merging_task_id, base_sha=base_sha, head_sha=head_sha,
    )
    try:
        escalations.submit(Escalation(
            id=escalations.make_id(flip.owner_id),
            task_id=flip.owner_id,
            agent_role=FILER_ROLE,
            severity='blocking',
            category=_CATEGORY,
            summary=summary,
            detail=detail,
            suggested_action='manual_intervention',
            level=1,
            delivered_check_owner=owner,
        ))
    except Exception:
        logger.warning(
            'delivered-check flip: filing failed for task %s check %r',
            flip.owner_id, flip.check_name, exc_info=True,
        )
        return
    logger.info(
        'delivered-check flip: task %s flipped check %r of task %s; filed for %d open dependents',
        merging_task_id, flip.check_name, flip.owner_id, len(flip.open_dependents),
    )


def _already_reported(flip: CheckFlip, escalations: FlipEscalations) -> bool:
    return any(
        record.category == _CATEGORY
        and record.delivered_check_owner is not None
        and record.delivered_check_owner['check_name'] == flip.check_name
        for record in escalations.get_by_task(flip.owner_id, status='pending')
    )


def _render_flip(
    flip: CheckFlip,
    owner: DeliveredCheckOwner,
    *,
    merging_task_id: str,
    base_sha: str,
    head_sha: str,
) -> tuple[str, str]:
    o = flip.owner_id
    name = flip.check_name
    base12, head12 = base_sha[:12], head_sha[:12]
    check = flip.check
    kind = check.get('kind')
    summary = clip_summary(
        f'DELIVERED_CHECK_FLIPPED: task {merging_task_id} flipped check {name!r} of task {o} '
        f'from DELIVERED to FAILED ({len(flip.open_dependents)} open dependents)'
    )
    lines = [
        f'Landing: task {merging_task_id} advanced main {base12}..{head12}.',
        f'Delivered check {name!r} (kind={kind}) of task {o} is DELIVERED at {base12} '
        f'and FAILED at {head12}.',
    ]
    subject_field = CHECK_SUBJECT_FIELD.get(str(kind or ''), 'pattern')
    if subject_field != 'paths':
        lines.append(f'{subject_field}: {check.get(subject_field)}')
    lines.append(f'paths: {check.get("paths", [])}')
    lines.append(f'expect: {check.get("expect")}')
    lines.append(
        'Open dependents: ' + ', '.join(f'task {t}' for t in flip.open_dependents)
        + '. The delivered-check gate blocks each of them after delivered_checks.grace_cycles '
        'failing ticks.'
    )
    lines.append(render_declaration_sites(owner))
    lines.append(
        f'Reading: if the capability still exists on main in another form, correct the check '
        f"at task {o}'s sites above. If task {merging_task_id} removed the capability, the "
        f"dependents' premise went with it, and that is a question about task "
        f"{merging_task_id}'s change."
    )
    return summary, '\n'.join(lines)

