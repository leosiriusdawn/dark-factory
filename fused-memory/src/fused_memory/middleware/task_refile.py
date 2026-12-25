"""Moving a misfiled task into another project: the refile saga (task 3124).

fused-memory is the one process holding every project's task backend and the
known-projects map, so it is where a task can be copied into another project,
its dependents re-pointed and the source cancelled. :meth:`TaskRefile.preview`
reports what a refile would do and writes nothing; the tools that expose it are
bound in ``fused_memory/server/refile_tools.py``.

Every read goes through the TaskInterceptor, so the refile sees exactly what the
task tools see. The link between the two tasks is the pair of metadata keys in
``shared/src/shared/task_refile.py``.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Any, Final, Protocol

from escalation.models import MOOT_TERMINAL_SUBJECT, Escalation
from escalation.queue import EscalationQueue
from pydantic import ValidationError
from shared.cancel_dispositions import (
    CancelChildrenView,
    CancelReason,
    CancelReasonKind,
    ChildRelation,
    ChildRow,
    qualified_task_ref,
)
from shared.escalation_endpoint import ORCHESTRATOR_CONFIG_NAME, escalation_url_for_root
from shared.external_dep import ExternalDep
from shared.project_layout import escalation_queue_dir
from shared.task_refile import CROSS_REPO_REFILE_OF_KEY, REFILED_AS_KEY
from shared.task_statuses import TERMINAL, TaskStatus

from fused_memory.backends.task_backend_errors import TaskNotFoundError
from fused_memory.backends.task_backend_types import MetadataLookupResult
from fused_memory.models.scope import resolve_project_id

__all__ = [
    'NEW_TASK_PLACEHOLDER', 'REFILEABLE_STATUSES', 'RefilePlan', 'RefileRefusalCode',
    'RefileWarningCode', 'TaskRefile',
]

NEW_TASK_PLACEHOLDER: Final = '<new>'
"""How a plan spells the id of a destination that does not exist yet."""

REFILEABLE_STATUSES: Final = frozenset({TaskStatus.PENDING, TaskStatus.BLOCKED, TaskStatus.DEFERRED})
"""A source in any other status is owned by a live workflow, or has already landed."""

_COPIED_FIELDS: Final = ('title', 'description', 'details', 'priority')
_EXTERNAL_DEPS_KEY: Final = 'external_deps'


class RefileRefusalCode(StrEnum):
    SAME_PROJECT = 'same_project'
    UNKNOWN_SOURCE_PROJECT = 'unknown_source_project'
    UNKNOWN_DESTINATION_PROJECT = 'unknown_destination_project'
    SOURCE_ID_INVALID = 'source_id_invalid'
    SOURCE_NOT_FOUND = 'source_not_found'
    SOURCE_STATUS_NOT_REFILEABLE = 'source_status_not_refileable'
    SOURCE_TASK_KIND_NOT_NORMAL = 'source_task_kind_not_normal'
    REASON_INVALID = 'reason_invalid'
    CHILDREN_UNREADABLE = 'children_unreadable'
    EXTERNAL_DEPENDENTS_UNCHECKED = 'external_dependents_unchecked'


class RefileWarningCode(StrEnum):
    ESCALATION_ENDPOINT_UNKNOWN = 'escalation_endpoint_unknown'


@dataclass(frozen=True)
class Notice:
    """A refusal or a warning: a stable code and the sentence a reader acts on."""

    code: RefileRefusalCode | RefileWarningCode
    detail: str

    def to_json(self) -> dict[str, str]:
        return {'code': self.code.value, 'detail': self.detail}


class RefileReader(Protocol):
    """The TaskInterceptor reads a refile makes."""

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

    async def find_tasks_by_metadata(
        self, project_root: str, key: str, value: str | int | None = None, *,
        statuses: list[str] | None = None,
    ) -> MetadataLookupResult: ...


@dataclass(frozen=True)
class Endpoint:
    """One side of a refile: a project and, once it exists, the task in it."""

    project_id: str
    project_root: str
    task_id: int | None = None

    def ref(self) -> str:
        task = NEW_TASK_PLACEHOLDER if self.task_id is None else str(self.task_id)
        return f'{self.project_id}:{task}'

    def spelled_from(self, project_id: str) -> str:
        """This task as an edge from a task in *project_id*: bare at home, qualified abroad."""
        if project_id != self.project_id:
            return self.ref()
        return NEW_TASK_PLACEHOLDER if self.task_id is None else str(self.task_id)


@dataclass(frozen=True)
class Repoint:
    """One live dependent's edge moving from the source onto the destination."""

    project_id: str
    task_id: int
    relation: ChildRelation
    add: str
    remove: str

    def to_json(self) -> dict[str, Any]:
        return {
            'project_id': self.project_id, 'task_id': self.task_id,
            'relation': self.relation.value, 'add': self.add, 'remove': self.remove,
        }


def _escalation_json(record: Escalation, source: Endpoint, destination: Endpoint) -> dict[str, Any]:
    """One open source escalation, with the resolve_issue arguments that close it.

    project_root makes resolve_issue refuse the close on any server but the
    source project's, where an escalation with the same id may name another task.
    """
    return {
        'id': record.id,
        'level': record.level,
        'category': str(record.category),
        'summary': record.summary,
        'close': {
            'escalation_id': record.id,
            'action': 'close_only',
            'resolution_class': MOOT_TERMINAL_SUBJECT,
            'project_root': source.project_root,
            'resolution': f'The task was refiled as {destination.ref()}; its work continues there.',
        },
    }


@dataclass(frozen=True)
class RefilePlan:
    """What a refile of *source* into *destination* does, or why it may not."""

    source: Endpoint
    destination: Endpoint
    refusals: tuple[Notice, ...]
    source_task: Mapping[str, Any] = field(default_factory=dict)
    dependencies: tuple[str, ...] = ()
    repoint: tuple[Repoint, ...] = ()
    kept_children: tuple[ChildRow, ...] = ()
    reason: CancelReason | None = None
    open_escalations: tuple[Escalation, ...] = ()
    escalation_url: str | None = None
    warnings: tuple[Notice, ...] = ()

    @property
    def source_ref(self) -> str:
        return self.source.ref()

    @property
    def draft(self) -> dict[str, Any]:
        """The destination's create arguments: the source's text, and only the link metadata."""
        copied = {name: self.source_task.get(name) for name in _COPIED_FIELDS}
        return {**copied, 'metadata': {CROSS_REPO_REFILE_OF_KEY: self.source_ref}}

    @property
    def dropped_metadata_keys(self) -> list[str]:
        return sorted(self.source_task.get('metadata') or {})

    def to_reply(self, outcome: str) -> dict[str, Any]:
        return {
            'outcome': 'refused' if self.refusals else outcome,
            'refusals': [refusal.to_json() for refusal in self.refusals],
            'source': {
                'project_id': self.source.project_id,
                'project_root': self.source.project_root,
                'task_id': self.source.task_id,
                'ref': self.source_ref,
                'status': self.source_task.get('status'),
            },
            'destination': {
                'project_id': self.destination.project_id,
                'project_root': self.destination.project_root,
                'task_id': self.destination.task_id,
                'draft': self.draft if self.source_task else None,
            },
            'dropped_metadata_keys': self.dropped_metadata_keys,
            'dependencies': list(self.dependencies),
            'repoint': [row.to_json() for row in self.repoint],
            'open_escalations': [
                _escalation_json(record, self.source, self.destination)
                for record in self.open_escalations
            ],
            'escalation_server': {'project_root': self.source.project_root, 'url': self.escalation_url},
            'warnings': [warning.to_json() for warning in self.warnings],
            'kept_children': [
                {'project_id': row.project_id, 'task_id': row.id, 'title': row.title,
                 'status': row.status.value}
                for row in self.kept_children
            ],
        }


class TaskRefile:
    """The refile saga over one TaskInterceptor and the known-projects map."""

    def __init__(self, reader: RefileReader, known_projects: Mapping[str, str]) -> None:
        self._reader = reader
        self._known_projects = known_projects

    async def preview(
        self, *, source_root: str, source_task_id: int, dest_root: str, reason: str,
    ) -> dict[str, Any]:
        """What a refile with these arguments would do, and every reason it would refuse; writes nothing."""
        return (await self.plan(
            source_root=source_root, source_task_id=source_task_id,
            dest_root=dest_root, reason=reason,
        )).to_reply('preview')

    async def plan(
        self, *, source_root: str, source_task_id: int, dest_root: str, reason: str,
    ) -> RefilePlan:
        source = Endpoint(resolve_project_id(source_root), source_root, source_task_id)
        destination = Endpoint(resolve_project_id(dest_root), dest_root)
        refusals = [*self._project_refusals(source, destination)]
        parsed_reason = _parse_reason(reason, refusals)
        if isinstance(source_task_id, bool) or source_task_id <= 0:
            refusals.append(Notice(
                RefileRefusalCode.SOURCE_ID_INVALID,
                f'source_task_id must be a positive top-level task id, got {source_task_id!r}',
            ))
            return RefilePlan(source, destination, tuple(refusals))
        try:
            task = await self._reader.get_task(str(source_task_id), source_root)
        except TaskNotFoundError:
            refusals.append(Notice(
                RefileRefusalCode.SOURCE_NOT_FOUND, f'{source.ref()} does not exist',
            ))
            return RefilePlan(source, destination, tuple(refusals))
        if not refusals:
            destination = await self._found_destination(source, destination)
        refusals.extend(_task_refusals(task, source, destination))
        children = await self._children(source, refusals)
        open_escalations, escalation_url = await asyncio.gather(
            asyncio.to_thread(_pending_escalations, source),
            asyncio.to_thread(escalation_url_for_root, Path(source.project_root)),
        )
        return RefilePlan(
            source=source,
            destination=destination,
            refusals=tuple(refusals),
            source_task=task,
            dependencies=await self._translated_dependencies(task, source, destination),
            repoint=tuple(
                _repoint(row, source, destination) for row in children
                if row.relation != ChildRelation.SPAWNED_FROM
            ),
            kept_children=tuple(row for row in children if row.relation == ChildRelation.SPAWNED_FROM),
            reason=parsed_reason,
            open_escalations=open_escalations,
            escalation_url=escalation_url,
            warnings=() if escalation_url else (_unknown_endpoint_warning(source),),
        )

    def _project_refusals(self, source: Endpoint, destination: Endpoint) -> list[Notice]:
        refusals = []
        if _same_root(source.project_root, destination.project_root):
            refusals.append(Notice(
                RefileRefusalCode.SAME_PROJECT,
                f'the destination is the source project {source.project_id!r}',
            ))
        for endpoint, code in (
            (source, RefileRefusalCode.UNKNOWN_SOURCE_PROJECT),
            (destination, RefileRefusalCode.UNKNOWN_DESTINATION_PROJECT),
        ):
            if not self._is_known(endpoint):
                refusals.append(Notice(
                    code,
                    f'{endpoint.project_id!r} ({endpoint.project_root}) is not a project this '
                    f'server knows; known: {sorted(self._known_projects)}',
                ))
        return refusals

    def _is_known(self, endpoint: Endpoint) -> bool:
        """Known by root as well as id: two checkouts can share a directory name."""
        known_root = self._known_projects.get(endpoint.project_id)
        return known_root is not None and _same_root(known_root, endpoint.project_root)

    async def _found_destination(self, source: Endpoint, destination: Endpoint) -> Endpoint:
        """The destination a previous refile of *source* created, found by its marker."""
        found = await self._reader.find_tasks_by_metadata(
            destination.project_root, CROSS_REPO_REFILE_OF_KEY, source.ref(),
        )
        live = [row['task_id'] for row in found['results'] if row['status'] != TaskStatus.CANCELLED]
        if not live:
            return destination
        return Endpoint(destination.project_id, destination.project_root, min(live))

    async def _children(self, source: Endpoint, refusals: list[Notice]) -> tuple[ChildRow, ...]:
        answer = await self._reader.get_cancel_children(str(source.task_id), source.project_root)
        if 'error' in answer:
            refusals.append(Notice(RefileRefusalCode.CHILDREN_UNREADABLE, str(answer['error'])))
            return ()
        view = CancelChildrenView.model_validate(answer)
        if not view.external_dependents_checked:
            refusals.append(Notice(
                RefileRefusalCode.EXTERNAL_DEPENDENTS_UNCHECKED,
                'another project could not be read for dependents of the source, so a '
                'dependent there could be left waiting on a cancelled task',
            ))
        return view.children

    async def _translated_dependencies(
        self, task: Mapping[str, Any], source: Endpoint, destination: Endpoint,
    ) -> tuple[str, ...]:
        """The source's live dependencies, each spelled as the destination must name it."""
        translated: list[str] = []
        for dep in task.get('dependencies') or ():
            if await self._is_live(str(dep), source.project_root):
                translated.append(qualified_task_ref(source.project_id, int(dep)))
        for wire in (task.get('metadata') or {}).get(_EXTERNAL_DEPS_KEY) or ():
            dep = ExternalDep.parse(str(wire))
            root = self._known_projects.get(dep.project_id)
            if root is not None and not await self._is_live(dep.task_id, root):
                continue
            translated.append(dep.task_id if dep.project_id == destination.project_id else dep.render())
        return tuple(translated)

    async def _is_live(self, task_id: str, project_root: str) -> bool:
        try:
            dep = await self._reader.get_task(task_id, project_root)
        except TaskNotFoundError:
            return False
        return dep.get('status') not in TERMINAL


def _pending_escalations(source: Endpoint) -> tuple[Escalation, ...]:
    """Read by the source's root, so another project's record for the same id is never seen."""
    queue = EscalationQueue(escalation_queue_dir(source.project_root))
    return tuple(queue.get_by_task(str(source.task_id), status='pending'))


def _unknown_endpoint_warning(source: Endpoint) -> Notice:
    return Notice(
        RefileWarningCode.ESCALATION_ENDPOINT_UNKNOWN,
        f'{source.project_root}/{ORCHESTRATOR_CONFIG_NAME} names no escalation port, so no '
        "escalation server URL is known for the source's open escalations",
    )


def _same_root(left: str, right: str) -> bool:
    return Path(left).resolve() == Path(right).resolve()


def _parse_reason(reason: str, refusals: list[Notice]) -> CancelReason | None:
    if not reason.strip():
        refusals.append(Notice(RefileRefusalCode.REASON_INVALID, 'reason must not be empty'))
        return None
    try:
        return CancelReason(kind=CancelReasonKind.REFILED, note=reason)
    except ValidationError as invalid:
        refusals.append(Notice(RefileRefusalCode.REASON_INVALID, str(invalid.errors()[0]['msg'])))
        return None


def _task_refusals(
    task: Mapping[str, Any], source: Endpoint, destination: Endpoint,
) -> list[Notice]:
    refusals = []
    status = task.get('status')
    metadata = task.get('metadata') or {}
    resuming = (
        status == TaskStatus.CANCELLED
        and destination.task_id is not None
        and metadata.get(REFILED_AS_KEY) == destination.ref()
    )
    if status not in REFILEABLE_STATUSES and not resuming:
        refusals.append(Notice(
            RefileRefusalCode.SOURCE_STATUS_NOT_REFILEABLE,
            f'{source.ref()} is {status!r}; refileable statuses are '
            f'{sorted(s.value for s in REFILEABLE_STATUSES)}',
        ))
    task_kind = metadata.get('task_kind', 'normal')
    if task_kind != 'normal':
        refusals.append(Notice(
            RefileRefusalCode.SOURCE_TASK_KIND_NOT_NORMAL,
            f'{source.ref()} has task_kind {task_kind!r}; only a normal task is refiled',
        ))
    return refusals


def _repoint(row: ChildRow, source: Endpoint, destination: Endpoint) -> Repoint:
    return Repoint(
        project_id=row.project_id,
        task_id=row.id,
        relation=row.relation,
        add=destination.spelled_from(row.project_id),
        remove=source.spelled_from(row.project_id),
    )
