"""The cancel-with-children gate: who a parent's children are, and what a cancel must say of each.

Contract: plans/cancel-with-children-prd.md §4.3–§4.10.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Collection, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

from shared.cancel_dispositions import (
    CANCEL_CHILDREN_SKILL,
    CHILD_CANCELLING_ACTIONS,
    MISSING_FILES_CAP,
    PAYLOAD_ID_CAP,
    CancelAction,
    CancelChildrenInvalid,
    CancelChildrenInvalidReason,
    CancelChildrenRefusalCode,
    CancelChildrenView,
    CancelDispositionEntryVariant,
    ChildDispositionVariant,
    ChildKey,
    ChildRelation,
    ChildRow,
    DispositionSource,
    ExternalChild,
    InvalidEntries,
    KeepDisposition,
    RepointEntry,
    capped,
    check_targets,
    children_to_json,
    co_cancelled_entry,
    entries_to_json,
    entry_for_parent,
    parse_children,
    parse_entries,
    parse_superseded_by,
    qualified_task_ref,
    rows_to_json,
    sibling_lookup_values,
    stamp_entry,
    with_entry,
)
from shared.followup_hold_records import FOLLOWUP_HOLD_METADATA_KEY
from shared.mcp_envelope import write_failure_reason
from shared.task_statuses import ACTIVE, TERMINAL, TaskStatus

from fused_memory.backends.metadata_lookup import DEFAULT_LOOKUP_LIMIT
from fused_memory.backends.task_backend_errors import TaskNotFoundError
from fused_memory.backends.task_backend_protocol import TaskBackendProtocol
from fused_memory.backends.task_backend_types import MetadataLookupRow
from fused_memory.middleware.followup_hold import held_by, is_holder
from fused_memory.middleware.lock_charter_guard import extract_files
from fused_memory.middleware.metadata_dict import raw_metadata_dict
from fused_memory.models.scope import known_project_roots_from_env, resolve_project_id

if TYPE_CHECKING:
    from fused_memory.config.schema import FusedMemoryConfig

logger = logging.getLogger(__name__)

_LIVE_STATUSES = sorted(status.value for status in ACTIVE)
_HELD_FIELDS = ('id', 'status', 'dependencies', f'metadata.{FOLLOWUP_HOLD_METADATA_KEY}')
LOOKUP_PAGE = 2 * DEFAULT_LOOKUP_LIMIT


class KnownRootsSource(Protocol):
    def known_project_roots(self) -> Mapping[str, str]: ...


class JournalRow(Protocol):
    """The shape of TaskInterceptor._log_write_op_row, the one write_op row writer."""

    async def __call__(
        self,
        operation: str,
        project_root: str | None,
        params: dict[str, Any],
        *,
        agent_id: str | None,
        causation_id: str | None = None,
        success: bool = True,
        error: str | None = None,
    ) -> str: ...


def known_roots_reader(policy: KnownRootsSource | None) -> Callable[[], Mapping[str, str]]:
    """Every known project's root: the registry's when it knows any, else the env's."""

    def read() -> Mapping[str, str]:
        registered = policy.known_project_roots() if policy is not None else {}
        if registered:
            return registered
        return {resolve_project_id(root): root for root in known_project_roots_from_env()}

    return read


def enforce_reader(config: FusedMemoryConfig | None) -> Callable[[], bool]:
    """cancel_children.enforce, read on every call so a hot reload is observed."""
    return lambda: config is not None and config.cancel_children.enforce


def status_is_live(status: str | None) -> bool:
    """A stored status's liveness. A status the read did not return (None) counts as live,
    so a task of unknown status is never waved through."""
    return status is None or status not in TERMINAL


def _stored_entries(metadata: object) -> tuple[CancelDispositionEntryVariant, ...] | InvalidEntries:
    raw = raw_metadata_dict(metadata, source='cancel_children_gate').get('cancel_dispositions')
    return parse_entries(raw)


def disposition_for_parent(
    metadata: object, project_id: str, parent_id: int,
) -> CancelDispositionEntryVariant | None:
    """The cancel_dispositions entry the parent stamped on this metadata, if any."""
    entries = _stored_entries(metadata)
    if isinstance(entries, InvalidEntries):
        logger.warning(
            'cancel_children: unreadable cancel_dispositions read as no entry for %s: %s',
            qualified_task_ref(project_id, parent_id), entries.detail,
        )
        return None
    return entry_for_parent(entries, qualified_task_ref(project_id, parent_id))


def stamped_dispositions(
    stored_metadata: object, entry: CancelDispositionEntryVariant,
) -> list[dict[str, Any]] | CancelChildrenInvalid:
    """The child's cancel_dispositions with *entry* as its parent's one; never overwrites an unreadable list.

    Two different parents of one child cancelled concurrently can race this
    read-modify-write: accepted, plans/cancel-with-children-prd.md §10 T5.
    """
    entries = _stored_entries(stored_metadata)
    if isinstance(entries, InvalidEntries):
        return CancelChildrenInvalid(
            CancelChildrenInvalidReason.INVALID_VALUE, 'cancel_dispositions', entries.detail,
        )
    return entries_to_json(with_entry(entries, entry))


def _same_disposition(
    existing: CancelDispositionEntryVariant | None, entry: CancelDispositionEntryVariant,
) -> bool:
    stamp = {'stamped_at', 'stamped_by', 'source'}
    return existing is not None and (
        existing.model_dump(exclude=stamp) == entry.model_dump(exclude=stamp)
    )


@dataclass(frozen=True)
class Relative:
    """A task related to the parent, of any status, and where it lives; ``held`` when it is
    parked behind the parent as the parent's held follow-up."""

    key: ChildKey
    relation: ChildRelation
    status: str | None
    project_root: str
    held: bool = False

    @property
    def task_id(self) -> int:
        return self.key.task_id if isinstance(self.key, ExternalChild) else self.key

    @property
    def live(self) -> bool:
        return status_is_live(self.status)


def _key_order(key: ChildKey) -> tuple[bool, int, str]:
    if isinstance(key, ExternalChild):
        return True, 0, key.key
    return False, key, ''


def key_text(key: ChildKey) -> str:
    return key.key if isinstance(key, ExternalChild) else str(key)


def _ordered_text(keys: Collection[ChildKey]) -> tuple[str, ...]:
    return tuple(key_text(key) for key in sorted(keys, key=_key_order))


@dataclass(frozen=True)
class Family:
    """One fresh enumeration of a parent's relatives (PRD §4.3), project-wide reads included."""

    parent_id: int
    project_id: str
    project_root: str
    relatives: tuple[Relative, ...]
    external_dependents_checked: bool
    known_roots: int
    depends_on: Mapping[int, tuple[int, ...]]
    statuses: Mapping[int, str]
    with_live_children: frozenset[int] | None

    @property
    def live(self) -> tuple[Relative, ...]:
        return tuple(relative for relative in self.relatives if relative.live)

    @property
    def to_disposition(self) -> tuple[Relative, ...]:
        """PRD §4.3's L."""
        return tuple(relative for relative in self.live if not relative.held)

    def task_is_live(self, task: int) -> bool:
        """A local task's liveness from the store, relative or only stamped (PRD §4.3's V)."""
        return status_is_live(self.statuses.get(task))

    def has_live_children(self, task: int) -> bool:
        if self.with_live_children is None:
            raise ValueError(f'family of {self.parent_id} was enumerated without its live children')
        return task in self.with_live_children

    def find(self, key: ChildKey) -> Relative | None:
        return next((relative for relative in self.relatives if relative.key == key), None)


async def find_all(
    reader: TaskBackendProtocol,
    project_root: str,
    key: str,
    value: str | int | None,
    *,
    tag: str | None,
    statuses: list[str] | None = None,
    include_value: bool = False,
    page_size: int = LOOKUP_PAGE,
) -> list[MetadataLookupRow]:
    """Every match of one metadata lookup, paged on its total so none is cut off."""
    if page_size < 1:
        raise ValueError(f'find_all page_size must be at least 1, got {page_size}')
    rows: list[MetadataLookupRow] = []
    while True:
        page = await reader.find_tasks_by_metadata(
            project_root, key, value,
            statuses=statuses, limit=page_size, offset=len(rows), tag=tag,
            include_value=include_value,
        )
        rows.extend(page['results'])
        if not page['results'] or len(rows) >= page['total']:
            return rows


def _as_task_id(value: object) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, str) and value.isdecimal():
        return int(value)
    return None


async def _spawned_from(
    reader: TaskBackendProtocol, root: str, parent_id: int, tag: str | None,
) -> dict[int, str]:
    found: dict[int, str] = {}
    for value in sibling_lookup_values(str(parent_id)):
        for row in await find_all(reader, root, 'spawned_from', value, tag=tag):
            found[row['task_id']] = row['status']
    return found


async def _live_spawners(
    reader: TaskBackendProtocol, root: str, tag: str | None,
) -> frozenset[int]:
    """Every task some LIVE task names as its spawned_from: one project-wide presence read."""
    rows = await find_all(
        reader, root, 'spawned_from', None,
        tag=tag, statuses=_LIVE_STATUSES, include_value=True,
    )
    spawners = (_as_task_id(row.get('matched_value')) for row in rows)
    return frozenset(task for task in spawners if task is not None)


async def _external_dependents(
    reader: TaskBackendProtocol,
    project_id: str,
    parent_id: int,
    other_roots: Mapping[str, str],
    tag: str | None,
) -> tuple[tuple[Relative, ...], bool]:
    """Tasks in other projects whose external_deps name the parent, and whether every root
    was read. An unreadable root is skipped, the readable roots' dependents kept."""
    ref = qualified_task_ref(project_id, parent_id)
    found: list[Relative] = []
    checked = True
    for other_id, other_root in sorted(other_roots.items()):
        try:
            rows = await find_all(reader, other_root, 'external_deps', ref, tag=tag)
        except Exception:
            logger.warning(
                'cancel_children: external dependents of %s unreadable in %s',
                ref, other_root, exc_info=True,
            )
            checked = False
            continue
        found.extend(
            Relative(
                key=ExternalChild(project_id=other_id, task_id=row['task_id']),
                relation=ChildRelation.EXTERNAL_DEPENDENT,
                status=row['status'],
                project_root=other_root,
            )
            for row in rows
        )
    return tuple(found), checked


async def _held_behind(
    reader: TaskBackendProtocol,
    project_root: str,
    parent_id: int,
    tag: str | None,
    parent: Mapping[str, Any] | None,
) -> frozenset[int]:
    """The follow-ups parked behind the parent: none unless the parent is a follow-up holder."""
    if parent is None:
        try:
            parent = await reader.get_task(str(parent_id), project_root, tag)
        except TaskNotFoundError:
            return frozenset()
    if not is_holder(parent):
        return frozenset()
    rows = (await reader.get_tasks(project_root, tag, statuses=_LIVE_STATUSES, fields=_HELD_FIELDS))['tasks']
    return frozenset(int(str(row['id'])) for row in rows if held_by(row) == parent_id)


def _relation(spawned: bool, dependent: bool) -> ChildRelation:
    if spawned and dependent:
        return ChildRelation.BOTH
    return ChildRelation.SPAWNED_FROM if spawned else ChildRelation.DEPENDENT


async def family_with_live_children(
    reader: TaskBackendProtocol, family: Family, tag: str | None,
) -> Family:
    """The family with the tasks that have live children of their own: a project-wide read."""
    depended_on_by_live = {
        dep
        for task, deps in family.depends_on.items()
        if status_is_live(family.statuses.get(task))
        for dep in deps
    }
    spawners = await _live_spawners(reader, family.project_root, tag)
    return replace(family, with_live_children=frozenset(depended_on_by_live | spawners))


async def enumerate_family(
    reader: TaskBackendProtocol,
    *,
    parent_id: int,
    project_root: str,
    tag: str | None,
    known_roots: Mapping[str, str],
    read_live_children: bool = True,
    parent: Mapping[str, Any] | None = None,
) -> Family:
    """The parent's relatives of every status, read fresh from the store, a holder's held
    follow-ups marked held; without read_live_children the family cannot say which tasks
    have live children. *parent* is the parent's row when the caller has just read it."""
    project_id = resolve_project_id(project_root)
    spawned = await _spawned_from(reader, project_root, parent_id, tag)
    edges = await reader.get_dependency_edges(project_root, tag)
    depends_on = {task: tuple(deps) for task, deps in edges.items()}
    statuses = {
        int(task): status
        for task, status in (await reader.get_statuses_raw(project_root, tag)).items()
        if task.isdecimal()
    }
    dependents = {task for task, deps in depends_on.items() if parent_id in deps}
    held = await _held_behind(reader, project_root, parent_id, tag, parent)
    local = tuple(
        Relative(
            key=task,
            relation=_relation(task in spawned, task in dependents),
            status=statuses.get(task, spawned.get(task)),
            project_root=project_root,
            held=task in held,
        )
        for task in sorted(set(spawned) | dependents)
        if task != parent_id
    )
    other_roots = {
        other_id: root for other_id, root in known_roots.items() if other_id != project_id
    }
    external, external_checked = (
        await _external_dependents(reader, project_id, parent_id, other_roots, tag)
        if known_roots
        else ((), False)
    )
    family = Family(
        parent_id=parent_id,
        project_id=project_id,
        project_root=project_root,
        relatives=local + external,
        external_dependents_checked=external_checked,
        known_roots=len(known_roots),
        depends_on=depends_on,
        statuses=statuses,
        with_live_children=None,
    )
    return await family_with_live_children(reader, family, tag) if read_live_children else family


def _missing_from_main(project_root: str, declared: list[str]) -> list[str]:
    root = Path(project_root)
    return [path for path in declared if not (root / path).exists()]


def _external_deps(metadata: dict[str, Any]) -> list[str]:
    raw = metadata.get('external_deps')
    return [ref for ref in raw if isinstance(ref, str)] if isinstance(raw, list) else []


async def child_row(
    reader: TaskBackendProtocol,
    family: Family,
    relative: Relative,
    *,
    superseded_by: tuple[int, ...],
    tag: str | None,
) -> ChildRow:
    """One child's mechanically decidable facts, read fresh in its own project."""
    task = await reader.get_task(str(relative.task_id), relative.project_root, tag)
    metadata = raw_metadata_dict(task.get('metadata'), source='cancel_children_gate')
    declared = extract_files(metadata)
    missing = await asyncio.to_thread(_missing_from_main, relative.project_root, declared)
    escalation_id = metadata.get('escalation_id')
    if isinstance(relative.key, ExternalChild):
        superseder_refs = {qualified_task_ref(family.project_id, s) for s in superseded_by}
        depends_on_superseder = bool(superseder_refs & set(_external_deps(metadata)))
        named, has_live_children = False, False
        project_id = relative.key.project_id
    else:
        deps = family.depends_on.get(relative.key, ())
        depends_on_superseder = any(s in deps for s in superseded_by)
        named = relative.key in superseded_by
        has_live_children = family.has_live_children(relative.key)
        project_id = family.project_id
    return ChildRow(
        id=relative.task_id,
        project_id=project_id,
        title=str(task.get('title') or ''),
        status=TaskStatus(task.get('status', relative.status)),
        relation=relative.relation,
        declared_files_total=len(declared),
        declared_files_missing_from_main=tuple(missing[:MISSING_FILES_CAP]),
        declared_files_missing_from_main_total=len(missing),
        depends_on_superseder=depends_on_superseder,
        named_superseder=named,
        has_live_children=has_live_children,
        escalation_id=escalation_id if isinstance(escalation_id, str) else None,
        existing_disposition=disposition_for_parent(
            metadata, family.project_id, family.parent_id,
        ),
    )


async def live_rows(
    reader: TaskBackendProtocol,
    family: Family,
    *,
    superseded_by: tuple[int, ...],
    tag: str | None,
    limit: int | None = None,
) -> tuple[ChildRow, ...]:
    """The first *limit* live children's rows in key order (all of them by default)."""
    ordered = sorted(family.to_disposition, key=lambda relative: _key_order(relative.key))[:limit]
    return tuple([
        await child_row(reader, family, relative, superseded_by=superseded_by, tag=tag)
        for relative in ordered
    ])


async def _capped_children(
    reader: TaskBackendProtocol, family: Family, request: CancelRequest,
) -> dict[str, Any]:
    """The payload's children in capped()'s shape, reading only the rows the cap keeps."""
    rows = await live_rows(
        reader, family,
        superseded_by=request.superseded_by, tag=request.tag, limit=PAYLOAD_ID_CAP,
    )
    return {'children': rows_to_json(rows), 'children_total': len(family.to_disposition)}


def parse_parent_id(task_id: str) -> int:
    if not task_id.isdecimal() or int(task_id) < 1:
        raise CancelChildrenInvalid(CancelChildrenInvalidReason.INVALID_VALUE, 'task_id', task_id)
    return int(task_id)


@dataclass(frozen=True)
class CancelRequest:
    """One parent's cancel as the gate sees it: parsed, never yet checked against the store."""

    task_id: str
    parent_id: int
    project_root: str
    project_id: str
    tag: str | None
    children: Mapping[ChildKey, ChildDispositionVariant]
    superseded_by: tuple[int, ...]
    co_cancelled: frozenset[int]
    reopens: bool
    cause: CancelDispositionEntryVariant | None
    agent_id: str | None
    batch_ids: frozenset[int] = frozenset()
    source: DispositionSource = DispositionSource.CANCELLER

    @property
    def names_children(self) -> bool:
        return bool(self.children or self.co_cancelled)

    @property
    def carries_dispositions(self) -> bool:
        return self.names_children or bool(self.superseded_by)


def _co_cancelled(raw: object, *, parent_id: int) -> frozenset[int]:
    ids = list(raw) if isinstance(raw, list | tuple) else None
    if ids is None or not all(
        isinstance(task, int) and not isinstance(task, bool) and task > 0 for task in ids
    ):
        raise CancelChildrenInvalid(CancelChildrenInvalidReason.INVALID_VALUE, 'co_cancelled', raw)
    if parent_id in ids:
        raise CancelChildrenInvalid(
            CancelChildrenInvalidReason.CHILD_IS_PARENT, 'co_cancelled', parent_id,
        )
    return frozenset(ids)


def parse_cancel_request(
    *,
    task_id: str,
    status: str,
    project_root: str,
    tag: str | None,
    children: object,
    superseded_by: object,
    co_cancelled: object,
    reopens: bool,
    cause: CancelDispositionEntryVariant | None,
    agent_id: str | None,
    batch_ids: frozenset[int] = frozenset(),
    source: DispositionSource = DispositionSource.CANCELLER,
) -> CancelRequest | dict[str, Any]:
    """The request, or the cancel_children_invalid refusal for a malformed one.

    batch_ids are the decimal ids of the comma-separated call this one belongs to; source
    is what every entry the request stamps records.
    """
    try:
        carried = (children, superseded_by, co_cancelled)
        if status != TaskStatus.CANCELLED and any(arg is not None for arg in carried):
            raise CancelChildrenInvalid(CancelChildrenInvalidReason.INVALID_VALUE, 'status', status)
        parent_id = parse_parent_id(task_id)
        project_id = resolve_project_id(project_root)
        return CancelRequest(
            task_id=task_id,
            parent_id=parent_id,
            project_root=project_root,
            project_id=project_id,
            tag=tag,
            children=(
                {} if children is None
                else parse_children(children, parent_id=parent_id, parent_project_id=project_id)
            ),
            superseded_by=(
                () if superseded_by is None
                else parse_superseded_by(superseded_by, parent_id=parent_id)
            ),
            co_cancelled=(
                frozenset() if co_cancelled is None
                else _co_cancelled(co_cancelled, parent_id=parent_id)
            ),
            reopens=reopens,
            cause=cause,
            agent_id=agent_id,
            batch_ids=batch_ids,
            source=source,
        )
    except CancelChildrenInvalid as invalid:
        return invalid.to_error_dict(task_id=task_id)


@dataclass(frozen=True)
class Unknown:
    keys: tuple[str, ...]


@dataclass(frozen=True)
class Nested:
    child: int


@dataclass(frozen=True)
class Undispositioned:
    uncovered: frozenset[ChildKey]
    defaulted_keep: tuple[str, ...]
    already_terminal: tuple[str, ...] = ()

    @property
    def keys(self) -> tuple[str, ...]:
        return _ordered_text(self.uncovered)


@dataclass(frozen=True)
class Covered:
    already_terminal: tuple[str, ...]
    defaulted_keep: tuple[str, ...]


Coverage = Unknown | CancelChildrenInvalid | Nested | Undispositioned | Covered


def _target_status(family: Family) -> dict[int, TaskStatus | None]:
    vocabulary = {status.value for status in TaskStatus}
    return {
        task: TaskStatus(status) if status in vocabulary else None
        for task, status in family.statuses.items()
    }


def _defaulted_keep(family: Family, request: CancelRequest) -> set[ChildKey]:
    to_disposition = {relative.key for relative in family.to_disposition}
    return {
        task for task in request.superseded_by
        if task in to_disposition and task not in request.children
    }


def _uncovered(
    family: Family, request: CancelRequest, dispositioned: Collection[ChildKey],
) -> tuple[set[ChildKey], set[ChildKey]]:
    """The live children nothing covers, and the named superseders defaulted to keep."""
    to_disposition = {relative.key for relative in family.to_disposition}
    defaulted_keep = _defaulted_keep(family, request)
    uncovered = to_disposition - set(dispositioned) - defaulted_keep - request.co_cancelled
    return uncovered, defaulted_keep


def coverage(
    request: CancelRequest, family: Family, *, stamped: Collection[ChildKey],
) -> Coverage:
    """Whether the request disposes of every live child: one verdict, first failure wins.

    stamped names the tasks already carrying an entry for this parent; with the
    relatives of any status they are the keys a request may name (PRD §4.3's V).
    """
    relatives = {relative.key: relative for relative in family.relatives}
    named: set[ChildKey] = {*request.children, *request.co_cancelled}
    unknown = named - relatives.keys() - set(stamped)
    if unknown:
        return Unknown(_ordered_text(unknown))
    try:
        check_targets(
            request.children,
            request.superseded_by,
            parent_id=request.parent_id,
            co_cancelled=request.co_cancelled,
            target_status=_target_status(family),
            depends_on=family.depends_on,
        )
    except CancelChildrenInvalid as invalid:
        return invalid
    for child in sorted(key for key in request.children if isinstance(key, int)):
        cancelling = request.children[child].action in CHILD_CANCELLING_ACTIONS
        if cancelling and family.task_is_live(child) and family.has_live_children(child):
            return Nested(child)
    undispositioned, defaulted_keep = _uncovered(family, request, request.children)
    terminal = {
        key for key in (*request.children, *request.co_cancelled)
        if key in relatives and not relatives[key].live
    }
    if undispositioned:
        return Undispositioned(
            frozenset(undispositioned), _ordered_text(defaulted_keep), _ordered_text(terminal),
        )
    return Covered(_ordered_text(terminal), _ordered_text(defaulted_keep))


def _refusal(code: CancelChildrenRefusalCode, task_id: str, hint: str, **fields: Any) -> dict:
    return {
        'success': False,
        'error': code.value,
        'error_type': code.error_type,
        'task_id': task_id,
        **fields,
        'hint': hint,
    }


def _undispositioned_hint(request: CancelRequest) -> str:
    if request.batch_ids:
        return (
            f'A comma-separated cancel carries no dispositions: cancel {request.task_id} singly '
            f'with children={{...}} covering undispositioned (see {CANCEL_CHILDREN_SKILL} '
            f'{request.task_id}). Nothing was written for it.'
        )
    return (
        f'Run {CANCEL_CHILDREN_SKILL} {request.task_id}; or pass children={{...}} with a '
        'disposition for every id in undispositioned; or, for an L2-held task, '
        "resolve_issue(action='abandon', children=...). Nothing was written."
    )


def _after_execution_hint(request: CancelRequest) -> str:
    if request.batch_ids:
        retry = (
            f'cancel {request.task_id} singly with children={{...}} covering undispositioned'
        )
    else:
        retry = 'retry with a disposition added for every id in undispositioned'
    return (
        f'Task {request.task_id} is unchanged; the children in executed were written, but a '
        f'live child with no disposition was found after they were: {retry} '
        f'(see {CANCEL_CHILDREN_SKILL} {request.task_id}). Executed steps converge.'
    )


def _observed_hint(request: CancelRequest) -> str:
    return (
        f'Observe mode (cancel_children.enforce off): task {request.task_id} was cancelled '
        'with the live children in undispositioned left without a disposition; with enforce '
        f'on this cancel would be refused (see {CANCEL_CHILDREN_SKILL} {request.task_id}).'
    )


def _with_batch(
    request: CancelRequest, family: Family, stamped: Mapping[ChildKey, Stamped],
) -> CancelRequest:
    """PRD §4.10: the batch members that are this parent's relatives are co-cancelled with it;
    the others are parents of their own, not errors."""
    relatives = {relative.key for relative in family.relatives} | set(stamped)
    batch = {
        task for task in request.batch_ids if task != request.parent_id and task in relatives
    }
    return replace(request, co_cancelled=request.co_cancelled | batch) if batch else request


@dataclass(frozen=True)
class Stamped:
    """A task carrying an entry for the parent: where it lives, and the entry."""

    project_root: str
    entry: CancelDispositionEntryVariant


async def _stamped_for_parent(
    reader: TaskBackendProtocol, request: CancelRequest, known_roots: Mapping[str, str],
) -> dict[ChildKey, Stamped]:
    """Every task, in any readable known project, carrying an entry for this parent.

    An unreadable foreign root is skipped, as _external_dependents skips it: a stale
    registration must not turn every cancel into an exception. The parent's own root is
    read unguarded, since enumeration has already read it."""
    roots = {**known_roots, request.project_id: request.project_root}
    stamped: dict[ChildKey, Stamped] = {}
    for project_id, root in sorted(roots.items()):
        try:
            rows = await find_all(
                reader, root, 'cancel_dispositions', None, tag=request.tag, include_value=True,
            )
        except Exception:
            if project_id == request.project_id:
                raise
            logger.warning(
                'cancel_children: dispositions for %s unreadable in %s',
                qualified_task_ref(request.project_id, request.parent_id), root, exc_info=True,
            )
            continue
        for row in rows:
            metadata = {'cancel_dispositions': row.get('matched_value')}
            entry = disposition_for_parent(metadata, request.project_id, request.parent_id)
            if entry is None:
                continue
            key: ChildKey = (
                row['task_id'] if project_id == request.project_id
                else ExternalChild(project_id=project_id, task_id=row['task_id'])
            )
            stamped[key] = Stamped(project_root=root, entry=entry)
    return stamped


def _stamp_covers(key: ChildKey, stamped: Stamped, family: Family) -> bool:
    """A live child's entry disposes of it: keep, or repoint with no edge to the parent left."""
    if stamped.entry.action == CancelAction.KEEP:
        return True
    return (
        stamped.entry.action == CancelAction.REPOINT
        and not isinstance(key, ExternalChild)
        and family.parent_id not in family.depends_on.get(key, ())
    )


class TaskWriter(Protocol):
    """The interceptor's public writes the executor goes through, so every gate still runs."""

    async def add_dependency(
        self, task_id: str, depends_on: str, project_root: str, tag: str | None = None,
    ) -> dict: ...

    async def remove_dependency(
        self, task_id: str, depends_on: str, project_root: str, tag: str | None = None,
    ) -> dict: ...

    async def update_task(
        self,
        task_id: str,
        project_root: str,
        *,
        agent_id: str | None = None,
        metadata: str,
        metadata_mode: str,
        tag: str | None,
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
        _cancel_cause: CancelDispositionEntryVariant | None = None,
    ) -> dict:
        """The claimant pair is never passed; it is declared because the interceptor
        defaults it with an untyped sentinel that pyright would otherwise check."""
        ...


class ExecutionStep(StrEnum):
    READ = 'read'
    ADD_DEPENDENCY = 'add_dependency'
    REMOVE_DEPENDENCY = 'remove_dependency'
    STAMP = 'stamp'
    SET_TASK_STATUS = 'set_task_status'


class ExecutionOutcome(StrEnum):
    STAMPED = 'stamped'
    UNCHANGED = 'unchanged'
    REPOINTED = 'repointed'
    CANCELLED = 'cancelled'
    ALREADY_TERMINAL = 'already_terminal'


@dataclass(frozen=True)
class Executed:
    child: str
    action: CancelAction
    outcome: ExecutionOutcome

    def to_json(self) -> dict[str, str]:
        return {'child': self.child, 'action': self.action.value, 'outcome': self.outcome.value}


def executed_fields(executed: Sequence[Executed]) -> dict[str, Any]:
    """executed as a caller sees it: capped, with its total."""
    return capped('executed', [item.to_json() for item in executed])


@dataclass(frozen=True)
class ExecutionFailed:
    """A child write that failed: what ran before it, and the step that stopped the run."""

    task_id: str
    executed: tuple[Executed, ...]
    child: str
    step: ExecutionStep
    error: str

    def to_error_dict(self) -> dict[str, Any]:
        return _refusal(
            CancelChildrenRefusalCode.EXECUTION_FAILED,
            self.task_id,
            f'Task {self.task_id} is unchanged; the children in executed were written. '
            'Retry the same call: executed steps converge.',
            **executed_fields(self.executed),
            failed={'child': self.child, 'step': self.step.value, 'error': self.error},
        )


class _StepFailed(Exception):
    def __init__(self, step: ExecutionStep, error: str) -> None:
        super().__init__(error)
        self.step = step
        self.error = error


@dataclass(frozen=True)
class _Planned:
    """One child the executor writes: its key, its project's root and the entry it gets."""

    key: ChildKey
    project_root: str
    entry: CancelDispositionEntryVariant

    @property
    def task_id(self) -> str:
        return str(self.key.task_id if isinstance(self.key, ExternalChild) else self.key)


@dataclass(frozen=True)
class CancelPlan:
    """What the gate did before the parent's own transition, and what that transition records.

    prechecked_undispositioned is what the pre-check found nothing covering, which observe
    mode lets through: the verifier's would-refuse row names it alongside its own finding.
    """

    request: CancelRequest
    executed: tuple[Executed, ...]
    defaulted_keep: tuple[str, ...]
    already_terminal: tuple[str, ...]
    reports_children: bool
    prechecked_undispositioned: frozenset[ChildKey] = frozenset()

    @property
    def cause(self) -> CancelDispositionEntryVariant | None:
        return self.request.cause

    def parent_audit_fields(self) -> dict[str, Any]:
        superseded_by = list(self.request.superseded_by)
        return {'superseded_by': superseded_by} if superseded_by else {}

    def journal_params(self) -> dict[str, Any]:
        if not self.reports_children:
            return {}
        return {
            'children': children_to_json(self.request.children),
            'superseded_by': list(self.request.superseded_by),
            'executed': [executed.to_json() for executed in self.executed],
        }

    def executed_fields(self) -> dict[str, Any]:
        return executed_fields(self.executed)

    def result_fields(self) -> dict[str, Any]:
        if not self.reports_children:
            return {}
        return {
            **self.executed_fields(),
            **capped('defaulted_keep', self.defaulted_keep),
            **capped('already_terminal', self.already_terminal),
        }


Transition = Callable[[CancelPlan | None], Awaitable[dict[str, Any]]]


async def _write_step(step: ExecutionStep, write: Awaitable[dict]) -> None:
    """Await one child write; a raised error or a refusing reply stops the run at *step*."""
    try:
        reply = await write
    except Exception as exc:
        raise _StepFailed(step, f'{type(exc).__name__}: {exc}') from exc
    if (reason := write_failure_reason(reply)) is not None:
        raise _StepFailed(step, reason)


def _points_at_parent(task: Mapping[str, Any], planned: _Planned, request: CancelRequest) -> bool:
    if isinstance(planned.key, ExternalChild):
        metadata = raw_metadata_dict(task.get('metadata'), source='cancel_children_gate')
        return qualified_task_ref(request.project_id, request.parent_id) in _external_deps(metadata)
    return any(_as_task_id(dep) == request.parent_id for dep in task.get('dependencies') or ())


def _parent_dependency(planned: _Planned, request: CancelRequest, target: int) -> str:
    """How the child's own project spells a dependency on *target* in the parent's project."""
    if isinstance(planned.key, ExternalChild):
        return qualified_task_ref(request.project_id, target)
    return str(target)


async def _execute_one(
    planned: _Planned,
    request: CancelRequest,
    *,
    reader: TaskBackendProtocol,
    writer: TaskWriter,
) -> ExecutionOutcome:
    try:
        task = await reader.get_task(planned.task_id, planned.project_root, request.tag)
    except Exception as exc:
        raise _StepFailed(ExecutionStep.READ, f'{type(exc).__name__}: {exc}') from exc
    if not status_is_live(task.get('status')):
        return ExecutionOutcome.ALREADY_TERMINAL
    entry = planned.entry
    if entry.action in CHILD_CANCELLING_ACTIONS:
        await _write_step(ExecutionStep.SET_TASK_STATUS, writer.set_task_status(
            planned.task_id, TaskStatus.CANCELLED.value, planned.project_root, request.tag,
            agent_id=request.agent_id, _cancel_cause=entry,
        ))
        return ExecutionOutcome.CANCELLED
    existing = disposition_for_parent(task.get('metadata'), request.project_id, request.parent_id)
    unchanged = _same_disposition(existing, entry)
    if isinstance(entry, RepointEntry):
        if unchanged and not _points_at_parent(task, planned, request):
            return ExecutionOutcome.UNCHANGED
        for target in entry.onto:
            await _write_step(ExecutionStep.ADD_DEPENDENCY, writer.add_dependency(
                planned.task_id, _parent_dependency(planned, request, target),
                planned.project_root, request.tag,
            ))
        await _write_step(ExecutionStep.REMOVE_DEPENDENCY, writer.remove_dependency(
            planned.task_id, _parent_dependency(planned, request, request.parent_id),
            planned.project_root, request.tag,
        ))
        if not unchanged:
            await _stamp(planned, request, task, writer)
        return ExecutionOutcome.REPOINTED
    if unchanged:
        return ExecutionOutcome.UNCHANGED
    await _stamp(planned, request, task, writer)
    return ExecutionOutcome.STAMPED


async def _stamp(
    planned: _Planned, request: CancelRequest, task: Mapping[str, Any], writer: TaskWriter,
) -> None:
    stamps = stamped_dispositions(task.get('metadata'), planned.entry)
    if isinstance(stamps, CancelChildrenInvalid):
        raise _StepFailed(ExecutionStep.STAMP, str(stamps))
    await _write_step(ExecutionStep.STAMP, writer.update_task(
        planned.task_id,
        planned.project_root,
        agent_id=request.agent_id,
        metadata=json.dumps({'cancel_dispositions': stamps}),
        metadata_mode='merge',
        tag=request.tag,
    ))


def _planned_writes(
    request: CancelRequest, family: Family, stamped: Mapping[ChildKey, Stamped],
) -> tuple[_Planned, ...]:
    """Each child's entry in execution order: local ids ascending, then external keys."""
    parent = qualified_task_ref(request.project_id, request.parent_id)
    stamp: dict[str, Any] = {
        'parent': parent,
        'stamped_at': datetime.now(UTC),
        'stamped_by': request.agent_id,
        'source': request.source,
    }
    entries: dict[ChildKey, CancelDispositionEntryVariant] = {
        key: stamp_entry(disposition, **stamp) for key, disposition in request.children.items()
    }
    for key in _defaulted_keep(family, request):
        entries[key] = stamp_entry(KeepDisposition(), **stamp)
    live_keys = {relative.key for relative in family.live}
    for key in (task for task in request.co_cancelled if task in live_keys):
        entries[key] = co_cancelled_entry(**stamp)

    def root_of(key: ChildKey) -> str:
        relative = family.find(key)
        return relative.project_root if relative is not None else stamped[key].project_root

    return tuple(
        _Planned(key=key, project_root=root_of(key), entry=entry)
        for key, entry in sorted(entries.items(), key=lambda item: _key_order(item[0]))
    )


async def _execute(
    planned: tuple[_Planned, ...],
    request: CancelRequest,
    *,
    reader: TaskBackendProtocol,
    writer: TaskWriter,
) -> tuple[Executed, ...] | ExecutionFailed:
    """Run every planned write in order; the first failure stops the run."""
    executed: list[Executed] = []
    for item in planned:
        child = key_text(item.key)
        try:
            outcome = await _execute_one(item, request, reader=reader, writer=writer)
        except _StepFailed as failed:
            return ExecutionFailed(
                task_id=request.task_id,
                executed=tuple(executed),
                child=child,
                step=failed.step,
                error=failed.error,
            )
        executed.append(Executed(child=child, action=item.entry.action, outcome=outcome))
    return tuple(executed)


async def _stamp_superseded_by(
    request: CancelRequest, parent: Mapping[str, Any], writer: TaskWriter,
) -> bool:
    """Write a cancelled parent's superseded_by; whether it landed is the write's own answer."""
    superseded_by = list(request.superseded_by)
    stored = raw_metadata_dict(parent.get('metadata'), source='cancel_children_gate')
    if stored.get('superseded_by') == superseded_by:
        return True
    try:
        await _write_step(ExecutionStep.STAMP, writer.update_task(
            request.task_id,
            request.project_root,
            agent_id=request.agent_id,
            metadata=json.dumps({'superseded_by': superseded_by}),
            metadata_mode='merge',
            tag=request.tag,
        ))
    except _StepFailed as failed:
        logger.warning(
            'cancel_children: superseded_by not stamped on cancelled task %s: %s',
            request.task_id, failed.error,
        )
        return False
    return True


@dataclass
class _KeyedLock:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    holders: int = 0


class CancelChildrenGate:
    """The gate the interceptor runs on every cancel, and the per-parent locks it runs under."""

    def __init__(
        self,
        *,
        known_roots: Callable[[], Mapping[str, str]],
        enforce: Callable[[], bool],
        journal: JournalRow,
    ) -> None:
        self._known_roots = known_roots
        self._enforce = enforce
        self._journal = journal
        self._locks: dict[tuple[str, int], _KeyedLock] = {}

    @asynccontextmanager
    async def parent_lock(self, project_id: str, parent_id: int) -> AsyncIterator[None]:
        """Serialize every gate run on one parent; the key is dropped once nobody holds or waits."""
        key = (project_id, parent_id)
        keyed = self._locks.setdefault(key, _KeyedLock())
        keyed.holders += 1
        try:
            async with keyed.lock:
                yield
        finally:
            keyed.holders -= 1
            if keyed.holders == 0:
                del self._locks[key]

    async def enumerate(
        self,
        reader: TaskBackendProtocol,
        *,
        parent_id: int,
        project_root: str,
        tag: str | None,
        agent_id: str | None,
        known_roots: Mapping[str, str],
        parent: Mapping[str, Any],
    ) -> Family:
        family = await enumerate_family(
            reader,
            parent_id=parent_id,
            project_root=project_root,
            tag=tag,
            known_roots=known_roots,
            parent=parent,
        )
        if not family.external_dependents_checked:
            await self._journal(
                'cancel_children_external_unchecked',
                project_root,
                {
                    'task_id': str(parent_id),
                    'project_id': family.project_id,
                    'known_roots': family.known_roots,
                },
                agent_id=agent_id,
            )
        return family

    async def view(
        self,
        reader: TaskBackendProtocol,
        *,
        task_id: str,
        project_root: str,
        superseded_by: object,
        tag: str | None,
        agent_id: str | None,
    ) -> dict[str, Any]:
        """get_cancel_children's answer: every live child with its facts, or a refusal."""
        try:
            parent_id = parse_parent_id(task_id)
            superseders = (
                () if superseded_by is None
                else parse_superseded_by(superseded_by, parent_id=parent_id)
            )
        except CancelChildrenInvalid as invalid:
            return invalid.to_error_dict(task_id=task_id)
        parent = await reader.get_task(task_id, project_root, tag)
        family = await self.enumerate(
            reader,
            parent_id=parent_id,
            project_root=project_root,
            tag=tag,
            agent_id=agent_id,
            known_roots=self._known_roots(),
            parent=parent,
        )
        view = CancelChildrenView(
            task_id=parent_id,
            project_id=family.project_id,
            status=TaskStatus(parent['status']),
            children=await live_rows(reader, family, superseded_by=superseders, tag=tag),
            superseded_by=superseders,
            external_dependents_checked=family.external_dependents_checked,
            enforce=self._enforce(),
        )
        return view.model_dump(mode='json')

    async def cancel(
        self,
        request: CancelRequest,
        *,
        reader: TaskBackendProtocol,
        writer: TaskWriter,
        transition: Transition,
    ) -> dict[str, Any]:
        """Run under the caller-held parent lock: refuse, or execute the dispositions and
        hand the parent to *transition* with the plan its write records. The backstop only
        ever acts late, so a backstop request on a parent not (or no longer) cancelled is
        refused here, under the lock, before anything is written."""
        parent = await reader.get_task(request.task_id, request.project_root, request.tag)
        status = parent.get('status')
        if request.source == DispositionSource.BACKSTOP and status != TaskStatus.CANCELLED:
            return CancelChildrenInvalid(
                CancelChildrenInvalidReason.INVALID_VALUE, 'status', status,
            ).to_error_dict(task_id=request.task_id)
        if status == TaskStatus.CANCELLED and request.carries_dispositions:
            return await self._late(
                request, parent, reader=reader, writer=writer, transition=transition,
            )
        if status == TaskStatus.CANCELLED or (status == TaskStatus.DONE and not request.reopens):
            return await transition(None)
        family, stamped = await self._family_and_stamped(request, reader, parent)
        request = _with_batch(request, family, stamped)
        verdict = coverage(request, family, stamped=stamped.keys())
        if not isinstance(verdict, Covered | Undispositioned) or (
            isinstance(verdict, Undispositioned) and self._enforce()
        ):
            return await self._refusal_payload(verdict, request, family, reader)
        executed = await _execute(
            _planned_writes(request, family, stamped), request, reader=reader, writer=writer,
        )
        if isinstance(executed, ExecutionFailed):
            return executed.to_error_dict()
        plan = CancelPlan(
            request=request,
            executed=executed,
            defaulted_keep=verdict.defaulted_keep,
            already_terminal=verdict.already_terminal,
            reports_children=bool(family.to_disposition) or request.names_children,
            prechecked_undispositioned=(
                verdict.uncovered if isinstance(verdict, Undispositioned) else frozenset()
            ),
        )
        result = await transition(plan)
        if write_failure_reason(result) is not None:
            return {**result, **plan.executed_fields()} if plan.executed else result
        return {**result, **plan.result_fields()}

    async def _family_and_stamped(
        self, request: CancelRequest, reader: TaskBackendProtocol, parent: Mapping[str, Any],
    ) -> tuple[Family, dict[ChildKey, Stamped]]:
        known_roots = self._known_roots()
        family = await self.enumerate(
            reader,
            parent_id=request.parent_id,
            project_root=request.project_root,
            tag=request.tag,
            agent_id=request.agent_id,
            known_roots=known_roots,
            parent=parent,
        )
        stamped = (
            await _stamped_for_parent(reader, request, known_roots)
            if request.names_children or request.batch_ids else {}
        )
        return family, stamped

    async def _late(
        self,
        request: CancelRequest,
        parent: Mapping[str, Any],
        *,
        reader: TaskBackendProtocol,
        writer: TaskWriter,
        transition: Transition,
    ) -> dict[str, Any]:
        """PRD §4.9: dispositions for a parent already cancelled. Only the subset named is
        executed (no coverage). A follow-up holder's own transition then runs with no plan,
        after the child writes and never around them, so ``release_holder`` finishes a
        release that stopped partway."""
        family, stamped = await self._family_and_stamped(request, reader, parent)
        verdict = coverage(request, family, stamped=stamped.keys())
        if not isinstance(verdict, Covered | Undispositioned):
            return await self._refusal_payload(verdict, request, family, reader)
        executed = await _execute(
            _planned_writes(request, family, stamped), request, reader=reader, writer=writer,
        )
        if isinstance(executed, ExecutionFailed):
            return executed.to_error_dict()
        result: dict[str, Any] = {
            'success': True,
            'no_op': True,
            'late_disposition': True,
            'task_id': request.task_id,
            **executed_fields(executed),
        }
        if request.superseded_by:
            result['superseded_by_stamped'] = await _stamp_superseded_by(
                request, parent, writer,
            )
        if not is_holder(parent):
            return result
        released = await transition(None)
        if write_failure_reason(released) is not None:
            return {**released, **executed_fields(executed)}
        return {**released, **result}

    async def verify(self, plan: CancelPlan, reader: TaskBackendProtocol) -> dict[str, Any] | None:
        """The second enforcement point, under the parent's write lock: every live child,
        read fresh, carries a covering entry or is named by the plan. In observe mode the
        refusal it would return, naming what the pre-check let through as well, is
        journalled as the one cancel_children_would_refuse row."""
        request = plan.request
        known_roots = self._known_roots()
        family = await enumerate_family(
            reader,
            parent_id=request.parent_id,
            project_root=request.project_root,
            tag=request.tag,
            known_roots=known_roots,
            read_live_children=False,
        )
        uncovered: set[ChildKey] = set()
        defaulted_keep: set[ChildKey] = set()
        if family.to_disposition:
            stamped = await _stamped_for_parent(reader, request, known_roots)
            dispositioned = [
                key for key, stamp in stamped.items() if _stamp_covers(key, stamp, family)
            ]
            uncovered, defaulted_keep = _uncovered(family, request, dispositioned)
        undispositioned = uncovered | plan.prechecked_undispositioned
        if not undispositioned:
            return None
        family = await family_with_live_children(reader, family, request.tag)
        verdict = Undispositioned(frozenset(undispositioned), _ordered_text(defaulted_keep))
        enforce = self._enforce()
        refusal = await self._undispositioned_payload(
            verdict, request, family, reader, executed=plan.executed, observed=not enforce,
        )
        if enforce:
            return refusal
        await self._journal(
            'cancel_children_would_refuse', request.project_root, refusal,
            agent_id=request.agent_id,
        )
        return None

    async def _refusal_payload(
        self,
        verdict: Unknown | CancelChildrenInvalid | Nested | Undispositioned,
        request: CancelRequest,
        family: Family,
        reader: TaskBackendProtocol,
    ) -> dict[str, Any]:
        if isinstance(verdict, CancelChildrenInvalid):
            return verdict.to_error_dict(task_id=request.task_id)
        if isinstance(verdict, Nested):
            return await self._nested_payload(verdict, request, reader)
        if isinstance(verdict, Undispositioned):
            return await self._undispositioned_payload(
                verdict, request, family, reader, executed=(),
            )
        return _refusal(
            CancelChildrenRefusalCode.UNKNOWN,
            request.task_id,
            f'Every children key and co_cancelled id must name a task spawned from, '
            f'depending on, or stamped by task {request.task_id}; '
            f'get_cancel_children lists them. Nothing was written.',
            **capped('unknown', verdict.keys),
            **await _capped_children(reader, family, request),
        )

    async def _undispositioned_payload(
        self,
        verdict: Undispositioned,
        request: CancelRequest,
        family: Family,
        reader: TaskBackendProtocol,
        *,
        executed: tuple[Executed, ...],
        observed: bool = False,
    ) -> dict[str, Any]:
        """executed is what the executor ran before this refusal; observed marks the row an
        observe-mode cancel journals instead of refusing, since that cancel goes ahead."""
        if observed:
            hint = _observed_hint(request)
        elif executed:
            hint = _after_execution_hint(request)
        else:
            hint = _undispositioned_hint(request)
        written = executed_fields(executed) if executed else {}
        return _refusal(
            CancelChildrenRefusalCode.UNDISPOSITIONED,
            request.task_id,
            hint,
            **await _capped_children(reader, family, request),
            **capped('undispositioned', verdict.keys),
            **capped('defaulted_keep', verdict.defaulted_keep),
            **written,
            external_dependents_checked=family.external_dependents_checked,
            skill=CANCEL_CHILDREN_SKILL,
        )

    async def _nested_payload(
        self, verdict: Nested, request: CancelRequest, reader: TaskBackendProtocol,
    ) -> dict[str, Any]:
        child_family = await enumerate_family(
            reader,
            parent_id=verdict.child,
            project_root=request.project_root,
            tag=request.tag,
            known_roots={},
        )
        grandchildren = await live_rows(reader, child_family, superseded_by=(), tag=request.tag)
        return _refusal(
            CancelChildrenRefusalCode.NESTED,
            request.task_id,
            f'Task {verdict.child} has live children of its own: cancel them first with their '
            f'own dispositions (bottom-up), then fold or moot {verdict.child}. Nothing was written.',
            child=str(verdict.child),
            **capped('grandchildren', rows_to_json(grandchildren)),
        )
