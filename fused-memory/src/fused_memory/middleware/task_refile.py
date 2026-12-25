"""Moving a misfiled task into another project: the refile saga (task 3124).

fused-memory is the one process holding every project's task backend and the
known-projects map, so it is where a task can be copied into another project,
its dependents re-pointed and the source cancelled. :meth:`TaskRefile.preview`
reports what a refile would do and writes nothing; :meth:`TaskRefile.refile`
does it. The tools that expose them are bound in
``fused_memory/server/refile_tools.py``.

A refile spans two projects and several writes, so it is resumed from ground
truth rather than from a journal: the destination is found by its
``cross_repo_refile_of`` marker, each later step is skipped once the stores show
it landed, and re-running the same call is both the resume and the confirmation.
It never reports success while the source still has a pending escalation: it
lists them with the arguments that close them on the source project's server,
and closing them is the caller's.

Every read goes through the TaskInterceptor, so the refile sees exactly what the
task tools see. The link between the two tasks is the pair of metadata keys in
``shared/src/shared/task_refile.py``.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Mapping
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
from shared.mcp_envelope import write_failure_reason
from shared.project_layout import escalation_queue_dir
from shared.task_deferral import PlanningDeferral, parse_record
from shared.task_metadata_wire import MetadataMode
from shared.task_refile import CROSS_REPO_REFILE_OF_KEY, REFILED_AS_KEY
from shared.task_statuses import TERMINAL, TaskStatus

from fused_memory.backends.task_backend_errors import TaskNotFoundError
from fused_memory.backends.task_backend_types import MetadataLookupResult
from fused_memory.middleware.deferral_gate import StatusWriteScope
from fused_memory.models.scope import resolve_project_id

__all__ = [
    'NEW_TASK_PLACEHOLDER', 'REFILEABLE_STATUSES', 'RefileOutcome', 'RefilePlan',
    'RefileRefusalCode', 'RefileRequest', 'RefileStep', 'RefileWarningCode', 'TaskRefile',
]

NEW_TASK_PLACEHOLDER: Final = '<new>'
"""How a plan spells the id of a destination that does not exist yet."""

REFILEABLE_STATUSES: Final = frozenset({TaskStatus.PENDING, TaskStatus.BLOCKED, TaskStatus.DEFERRED})
"""A source in any other status is owned by a live workflow, or has already landed."""

_COPIED_FIELDS: Final = ('title', 'description', 'details', 'priority')
_EXTERNAL_DEPS_KEY: Final = 'external_deps'
_DEFERRAL_KEY: Final = 'deferral'
_KEPT_RELATIONS: Final = frozenset({ChildRelation.SPAWNED_FROM, ChildRelation.BOTH})
"""A child spawned from the source stays on it once cancelled; a BOTH child is re-pointed first."""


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
    DEST_TASK_NOT_FOUND = 'dest_task_not_found'
    DEST_TASK_CANCELLED = 'dest_task_cancelled'
    DEST_MARKER_CONFLICT = 'dest_marker_conflict'
    DEST_REFILE_OF_ANOTHER_SOURCE = 'dest_refile_of_another_source'
    DEPENDENT_PROJECT_UNKNOWN = 'dependent_project_unknown'


class RefileWarningCode(StrEnum):
    ESCALATION_ENDPOINT_UNKNOWN = 'escalation_endpoint_unknown'
    POSSIBLE_SCOPE_MISMATCH = 'possible_scope_mismatch'
    DESTINATION_HELD = 'destination_held'


class RefileOutcome(StrEnum):
    PREVIEW = 'preview'
    COMPLETE = 'complete'
    AWAITING_ESCALATION_CLOSURE = 'awaiting_escalation_closure'
    FAILED = 'failed'
    REFUSED = 'refused'


class RefileStep(StrEnum):
    """The saga's writes, in the order they run."""

    CREATE_DESTINATION = 'create_destination'
    STAMP_DESTINATION = 'stamp_destination'
    ADD_DEPENDENCIES = 'add_dependencies'
    COMMIT_DESTINATION = 'commit_destination'
    VERIFY_DESTINATION = 'verify_destination'
    REPOINT_DEPENDENTS = 'repoint_dependents'
    STAMP_SOURCE = 'stamp_source'
    CANCEL_SOURCE = 'cancel_source'


_SCOPE_MISMATCH_KEY: Final = 'possible_scope_mismatch'


@dataclass(frozen=True)
class RefileRequest:
    """One refile's arguments. *dest_task_id* adopts that existing task instead of creating one."""

    source_root: str
    source_task_id: int
    dest_root: str
    reason: str
    dest_task_id: int | None = None


@dataclass(frozen=True)
class Notice:
    """A refusal or a warning: a stable code and the sentence a reader acts on."""

    code: RefileRefusalCode | RefileWarningCode
    detail: str

    def to_json(self) -> dict[str, str]:
        return {'code': self.code.value, 'detail': self.detail}


class RefileStore(Protocol):
    """The TaskInterceptor reads and writes a refile makes."""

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

    async def submit_task(self, project_root: str, *, agent_id: str | None = None, **kwargs: Any) -> dict: ...

    async def add_dependency(self, task_id: str, depends_on: str, project_root: str) -> dict: ...

    async def remove_dependency(self, task_id: str, depends_on: str, project_root: str) -> dict: ...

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
        scope: StatusWriteScope = StatusWriteScope.STATUS,
        children: dict | None = None,
        cancel_reason: dict | None = None,
    ) -> dict: ...

    async def update_task(
        self, task_id: str, project_root: str, *, agent_id: str | None = None,
        metadata_mode: MetadataMode | None = None, **kwargs: Any,
    ) -> dict: ...

    async def index_committed_tasks(self, tasks: list[dict], project_root: str) -> None: ...


@dataclass(frozen=True)
class Endpoint:
    """One side of a refile: a project and, once it exists, the task in it."""

    project_id: str
    project_root: str
    task_id: int | None = None

    def ref(self) -> str:
        task = NEW_TASK_PLACEHOLDER if self.task_id is None else str(self.task_id)
        return f'{self.project_id}:{task}'

    def at(self, task_id: int) -> Endpoint:
        return Endpoint(self.project_id, self.project_root, task_id)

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
    adopting: bool = False
    marker_row_status: str | None = None

    @property
    def source_ref(self) -> str:
        return self.source.ref()

    @property
    def draft(self) -> dict[str, Any]:
        """The destination's create arguments: the source's text, and only the link metadata."""
        copied = {name: self.source_task.get(name) for name in _COPIED_FIELDS}
        return {**copied, 'metadata': {CROSS_REPO_REFILE_OF_KEY: self.source_ref}}

    @property
    def refile_in_progress(self) -> dict[str, Any] | None:
        """An earlier refile created the destination but has not yet cancelled the source."""
        if self.marker_row_status is None or self.source_task.get('status') == TaskStatus.CANCELLED:
            return None
        return {'task_id': self.destination.task_id, 'status': self.marker_row_status}

    @property
    def dropped_metadata_keys(self) -> list[str]:
        return sorted(self.source_task.get('metadata') or {})

    def to_reply(self, outcome: RefileOutcome) -> dict[str, Any]:
        return {
            'outcome': (RefileOutcome.REFUSED if self.refusals else outcome).value,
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
                'adopting': self.adopting,
                'draft': self.draft if self.source_task and not self.adopting else None,
            },
            'refile_in_progress': self.refile_in_progress,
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

    def __init__(self, store: RefileStore, known_projects: Mapping[str, str]) -> None:
        self._store = store
        self._known_projects = known_projects
        self._locks: dict[str, asyncio.Lock] = {}

    async def refile(self, request: RefileRequest, *, agent_id: str | None = None) -> dict[str, Any]:
        """Move the source into the destination, or resume and confirm a move already begun.

        Refuses, writing nothing, wherever :meth:`preview` would. One source's
        refiles run one at a time, so a concurrent call finds the first one's
        destination rather than creating a second.
        """
        key = f'{resolve_project_id(request.source_root)}:{request.source_task_id}'
        async with self._locks.setdefault(key, asyncio.Lock()):
            plan = await self.plan(request)
            if plan.refusals:
                return plan.to_reply(RefileOutcome.REFUSED)
            run = _RefileRun(self._store, self._known_projects, plan, agent_id)
            try:
                return await run.execute()
            except _StepFailed as failed:
                return run.failure_reply(failed)

    async def preview(self, request: RefileRequest) -> dict[str, Any]:
        """What a refile with these arguments would do, and every reason it would refuse; writes nothing."""
        return (await self.plan(request)).to_reply(RefileOutcome.PREVIEW)

    async def plan(self, request: RefileRequest) -> RefilePlan:
        source_root, source_task_id = request.source_root, request.source_task_id
        source = Endpoint(resolve_project_id(source_root), source_root, source_task_id)
        destination = Endpoint(resolve_project_id(request.dest_root), request.dest_root)
        refusals = await asyncio.to_thread(self._project_refusals, source, destination)
        parsed_reason = _parse_reason(request.reason, refusals)
        if isinstance(source_task_id, bool) or source_task_id <= 0:
            refusals.append(Notice(
                RefileRefusalCode.SOURCE_ID_INVALID,
                f'source_task_id must be a positive top-level task id, got {source_task_id!r}',
            ))
            return RefilePlan(source, destination, tuple(refusals))
        try:
            task = await self._store.get_task(str(source_task_id), source_root)
        except TaskNotFoundError:
            refusals.append(Notice(
                RefileRefusalCode.SOURCE_NOT_FOUND, f'{source.ref()} does not exist',
            ))
            return RefilePlan(source, destination, tuple(refusals))
        marker_row_status = None
        if not refusals:
            destination, marker_row_status = await self._destination(
                source, destination, request.dest_task_id, refusals,
            )
        adopting = request.dest_task_id is not None
        refusals.extend(_task_refusals(task, source, destination))
        children = await self._children(source, refusals)
        repoint = tuple(
            _repoint(row, source, destination) for row in children
            if row.relation != ChildRelation.SPAWNED_FROM
        )
        refusals.extend(self._unknown_dependent_projects(repoint))
        open_escalations, escalation_url = await asyncio.gather(
            asyncio.to_thread(_pending_escalations, source),
            asyncio.to_thread(escalation_url_for_root, Path(source.project_root)),
        )
        return RefilePlan(
            source=source,
            destination=destination,
            refusals=tuple(refusals),
            source_task=task,
            dependencies=() if adopting else await self._translated_dependencies(
                task, source, destination,
            ),
            repoint=repoint,
            kept_children=tuple(row for row in children if row.relation in _KEPT_RELATIONS),
            reason=parsed_reason,
            open_escalations=open_escalations,
            escalation_url=escalation_url,
            warnings=() if escalation_url else (_unknown_endpoint_warning(source),),
            adopting=adopting,
            marker_row_status=marker_row_status,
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

    def _unknown_dependent_projects(self, repoint: tuple[Repoint, ...]) -> list[Notice]:
        """The cancel gate reads dependents in every registered project, not only the known ones."""
        return [
            Notice(
                RefileRefusalCode.DEPENDENT_PROJECT_UNKNOWN,
                f'dependent {row.project_id}:{row.task_id} is in a project this server cannot '
                f'write; known: {sorted(self._known_projects)}',
            )
            for row in repoint if row.project_id not in self._known_projects
        ]

    def _is_known(self, endpoint: Endpoint) -> bool:
        """Known by root as well as id: two checkouts can share a directory name."""
        known_root = self._known_projects.get(endpoint.project_id)
        return known_root is not None and _same_root(known_root, endpoint.project_root)

    async def _destination(
        self, source: Endpoint, destination: Endpoint, adopt: int | None, refusals: list[Notice],
    ) -> tuple[Endpoint, str | None]:
        """The destination, and the status of the live marker row an earlier refile left.

        Without *adopt* it is that marker row, or the one still to be created. With it, it
        is the existing task *adopt*, provided it is live and no other row carries the marker.
        """
        found = await self._store.find_tasks_by_metadata(
            destination.project_root, CROSS_REPO_REFILE_OF_KEY, source.ref(),
        )
        live = sorted(
            (int(row['task_id']), str(row['status'])) for row in found['results']
            if row['status'] != TaskStatus.CANCELLED
        )
        if adopt is None:
            return (destination.at(live[0][0]), live[0][1]) if live else (destination, None)
        adopted = destination.at(adopt)
        try:
            task = await self._store.get_task(str(adopt), destination.project_root)
        except TaskNotFoundError:
            refusals.append(Notice(RefileRefusalCode.DEST_TASK_NOT_FOUND, f'{adopted.ref()} does not exist'))
            return adopted, None
        if task.get('status') == TaskStatus.CANCELLED:
            refusals.append(Notice(
                RefileRefusalCode.DEST_TASK_CANCELLED, f'{adopted.ref()} is cancelled; adopt a live task',
            ))
        refile_of = (task.get('metadata') or {}).get(CROSS_REPO_REFILE_OF_KEY)
        if refile_of not in (None, source.ref()):
            refusals.append(Notice(
                RefileRefusalCode.DEST_REFILE_OF_ANOTHER_SOURCE,
                f'{adopted.ref()} is already the refile of {refile_of}; its '
                f'{CROSS_REPO_REFILE_OF_KEY} back pointer names one source only',
            ))
        others = [destination.at(task_id).ref() for task_id, _ in live if task_id != adopt]
        if others:
            refusals.append(Notice(
                RefileRefusalCode.DEST_MARKER_CONFLICT,
                f'{others} already carry {CROSS_REPO_REFILE_OF_KEY}={source.ref()}: an earlier '
                'refile created its own destination',
            ))
        marked = dict(live).get(adopt)
        return adopted, marked

    async def _children(self, source: Endpoint, refusals: list[Notice]) -> tuple[ChildRow, ...]:
        answer = await self._store.get_cancel_children(str(source.task_id), source.project_root)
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
            dep = await self._store.get_task(task_id, project_root)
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


class _StepFailed(Exception):
    """A saga write that did not land; *reply* is what the store answered."""

    def __init__(self, step: RefileStep, reply: object) -> None:
        super().__init__(f'{step.value}: {reply!r}')
        self.step = step
        self.reply = reply


class _RefileRun:
    """One pass of the saga over *plan*, skipping each step the stores show has landed."""

    def __init__(
        self, store: RefileStore, known_projects: Mapping[str, str], plan: RefilePlan,
        agent_id: str | None,
    ) -> None:
        self._store = store
        self._known_projects = known_projects
        self._plan = plan
        self._agent_id = agent_id
        self._destination = plan.destination
        self._landed: list[RefileStep] = []
        self._warnings = list(plan.warnings)

    @property
    def _source(self) -> Endpoint:
        return self._plan.source

    async def execute(self) -> dict[str, Any]:
        if self._plan.adopting:
            destination_task = await self._ensure_adopted()
        else:
            destination_task = await self._ensure_committed(await self._ensure_destination())
        self._verify(destination_task)
        repointed, repend_required = await self._repoint_dependents()
        source_task = await self._store.get_task(str(self._source.task_id), self._source.project_root)
        await self._stamp_source(source_task)
        await self._cancel_source(source_task)
        open_escalations = await asyncio.to_thread(_pending_escalations, self._source)
        outcome = (
            RefileOutcome.AWAITING_ESCALATION_CLOSURE if open_escalations else RefileOutcome.COMPLETE
        )
        return {
            'outcome': outcome.value,
            **({'success': True} if outcome == RefileOutcome.COMPLETE else {}),
            **self._identity(),
            'landed': [step.value for step in self._landed],
            'dropped_metadata_keys': self._plan.dropped_metadata_keys,
            'repointed': [row.to_json() for row in repointed],
            'repend_required': [row.to_json() for row in repend_required],
            'open_escalations': [
                _escalation_json(record, self._source, self._destination)
                for record in open_escalations
            ],
            'escalation_server': {
                'project_root': self._source.project_root, 'url': self._plan.escalation_url,
            },
            'warnings': [warning.to_json() for warning in self._warnings],
        }

    def failure_reply(self, failed: _StepFailed) -> dict[str, Any]:
        return {
            'outcome': RefileOutcome.FAILED.value,
            'step': failed.step.value,
            'reply': failed.reply,
            'landed': [step.value for step in self._landed],
            **self._identity(),
        }

    def _identity(self) -> dict[str, Any]:
        return {
            'source_ref': self._source.ref(),
            'dest_project_id': self._destination.project_id,
            'dest_task_id': self._destination.task_id,
            'dest_ref': self._destination.ref() if self._destination.task_id is not None else None,
        }

    async def _write(self, step: RefileStep, write: Awaitable[object]) -> Any:
        try:
            reply = await write
        except Exception as raised:  # the saga reports what landed rather than raising past it
            raise _StepFailed(step, {'error': str(raised), 'error_type': type(raised).__name__}) from raised
        if write_failure_reason(reply) is not None:
            raise _StepFailed(step, reply)
        return reply

    async def _read_destination(self) -> dict:
        assert self._destination.task_id is not None
        return await self._store.get_task(str(self._destination.task_id), self._destination.project_root)

    async def _ensure_destination(self) -> dict:
        if self._destination.task_id is None:
            draft = {name: value for name, value in self._plan.draft.items() if value is not None}
            created = await self._write(RefileStep.CREATE_DESTINATION, self._store.submit_task(
                self._destination.project_root, agent_id=self._agent_id, planning_mode=True, **draft,
            ))
            self._destination = self._destination.at(int(created['task_id']))
            self._landed.append(RefileStep.CREATE_DESTINATION)
        return await self._read_destination()

    async def _ensure_adopted(self) -> dict:
        """An adopted task gains only the marker: its own dependencies and status stay as they are."""
        task = await self._read_destination()
        if (task.get('metadata') or {}).get(CROSS_REPO_REFILE_OF_KEY) == self._source.ref():
            return task
        await self._write(RefileStep.STAMP_DESTINATION, self._store.update_task(
            str(self._destination.task_id), self._destination.project_root, agent_id=self._agent_id,
            metadata={CROSS_REPO_REFILE_OF_KEY: self._source.ref()}, metadata_mode='merge',
        ))
        self._landed.append(RefileStep.STAMP_DESTINATION)
        return await self._read_destination()

    async def _ensure_committed(self, task: dict) -> dict:
        """A destination still under its planning hold gets its dependencies, then is released.

        Any other hold is not this refile's to release: an operator deferred the destination,
        or it is a task an earlier refile adopted. It stays deferred, and a warning says so.
        """
        if task.get('status') != TaskStatus.DEFERRED:
            return task
        if not isinstance(parse_record((task.get('metadata') or {}).get(_DEFERRAL_KEY)), PlanningDeferral):
            self._warnings.append(Notice(
                RefileWarningCode.DESTINATION_HELD,
                f'{self._destination.ref()} is deferred under a hold this refile did not place, so '
                'it was neither given dependencies nor released',
            ))
            return task
        destination_id = str(self._destination.task_id)
        root = self._destination.project_root
        missing = [dep for dep in self._plan.dependencies if not _has_edge(task, dep)]
        for dep in missing:
            await self._write(
                RefileStep.ADD_DEPENDENCIES, self._store.add_dependency(destination_id, dep, root),
            )
        if missing:
            self._landed.append(RefileStep.ADD_DEPENDENCIES)
        await self._write(RefileStep.COMMIT_DESTINATION, self._store.set_task_status(
            destination_id, TaskStatus.PENDING.value, root,
            agent_id=self._agent_id, scope=StatusWriteScope.COMMIT_PLANNING,
        ))
        committed = await self._read_destination()
        await self._store.index_committed_tasks([committed], root)
        self._landed.append(RefileStep.COMMIT_DESTINATION)
        return committed

    def _verify(self, task: dict) -> None:
        """No source write happens unless the destination reads back as this refile's."""
        metadata = task.get('metadata') or {}
        if (
            metadata.get(CROSS_REPO_REFILE_OF_KEY) != self._source.ref()
            or task.get('status') == TaskStatus.CANCELLED
        ):
            raise _StepFailed(RefileStep.VERIFY_DESTINATION, {
                'error': f'{self._destination.ref()} does not read back as the live refile of '
                         f'{self._source.ref()}',
                'status': task.get('status'),
                CROSS_REPO_REFILE_OF_KEY: metadata.get(CROSS_REPO_REFILE_OF_KEY),
            })
        if _SCOPE_MISMATCH_KEY in metadata:
            self._warnings.append(Notice(
                RefileWarningCode.POSSIBLE_SCOPE_MISMATCH,
                f"the path guard stamped {self._destination.ref()} {_SCOPE_MISMATCH_KEY}: its copied "
                "text names paths it judged foreign to the destination; dispatch is not blocked",
            ))

    async def _live_children(self) -> tuple[ChildRow, ...]:
        answer = await self._store.get_cancel_children(
            str(self._source.task_id), self._source.project_root, agent_id=self._agent_id,
        )
        if 'error' in answer:
            raise _StepFailed(RefileStep.REPOINT_DEPENDENTS, answer)
        return CancelChildrenView.model_validate(answer).children

    async def _repoint_dependents(self) -> tuple[list[Repoint], list[Repoint]]:
        """Each dependent gains its edge onto the destination before it loses the source's."""
        repointed: list[Repoint] = []
        repend_required: list[Repoint] = []
        for row in await self._live_children():
            if row.relation == ChildRelation.SPAWNED_FROM:
                continue
            move = _repoint(row, self._source, self._destination)
            root = self._known_projects.get(row.project_id)
            if root is None:
                raise _StepFailed(RefileStep.REPOINT_DEPENDENTS, {
                    'error': f'{row.project_id!r} is not a project this server can write',
                    'dependent': move.to_json(),
                })
            await self._write(
                RefileStep.REPOINT_DEPENDENTS, self._store.add_dependency(str(row.id), move.add, root),
            )
            await self._write(
                RefileStep.REPOINT_DEPENDENTS, self._store.remove_dependency(str(row.id), move.remove, root),
            )
            repointed.append(move)
            if row.status == TaskStatus.BLOCKED:
                repend_required.append(move)
        if repointed:
            self._landed.append(RefileStep.REPOINT_DEPENDENTS)
        return repointed, repend_required

    async def _stamp_source(self, source_task: Mapping[str, Any]) -> None:
        if (source_task.get('metadata') or {}).get(REFILED_AS_KEY) == self._destination.ref():
            return
        await self._write(RefileStep.STAMP_SOURCE, self._store.update_task(
            str(self._source.task_id), self._source.project_root, agent_id=self._agent_id,
            metadata={REFILED_AS_KEY: self._destination.ref()}, metadata_mode='merge',
        ))
        self._landed.append(RefileStep.STAMP_SOURCE)

    async def _cancel_source(self, source_task: Mapping[str, Any]) -> None:
        """Cancelled with kind 'refiled', keeping its spawned-only children.

        A dependent that gained its edge onto the source after the re-point fails the
        re-point step instead of being kept, so a re-run moves it too.
        """
        if source_task.get('status') == TaskStatus.CANCELLED:
            return
        assert self._plan.reason is not None
        live = await self._live_children()
        unmoved = [row for row in live if row.relation != ChildRelation.SPAWNED_FROM]
        if unmoved:
            raise _StepFailed(RefileStep.REPOINT_DEPENDENTS, {
                'error': 'dependents gained an edge onto the source after the re-point; re-run',
                'dependents': [_repoint(row, self._source, self._destination).to_json() for row in unmoved],
            })
        keep = {
            'action': 'keep',
            'reason': f'spawned from {self._source.ref()}, which was refiled as {self._destination.ref()}',
        }
        children = {row.key: keep for row in live}
        await self._write(RefileStep.CANCEL_SOURCE, self._store.set_task_status(
            str(self._source.task_id), TaskStatus.CANCELLED.value, self._source.project_root,
            agent_id=self._agent_id, children=children or None,
            cancel_reason=self._plan.reason.model_dump(mode='json', exclude_defaults=True),
        ))
        self._landed.append(RefileStep.CANCEL_SOURCE)


def _has_edge(task: Mapping[str, Any], dep: str) -> bool:
    """Whether *task* already depends on *dep*, spelled as add_dependency takes it."""
    if ':' not in dep:
        return dep in {str(existing) for existing in task.get('dependencies') or ()}
    wanted = ExternalDep.parse(dep).render()
    return wanted in {
        ExternalDep.parse(str(wire)).render()
        for wire in (task.get('metadata') or {}).get(_EXTERNAL_DEPS_KEY) or ()
    }
