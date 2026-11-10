"""The cancel-with-children gate: who a parent's children are, and what a cancel must say of each.

Contract: plans/cancel-with-children-prd.md §4.3–§4.10.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from shared.cancel_dispositions import (
    MISSING_FILES_CAP,
    CancelChildrenInvalid,
    CancelChildrenInvalidReason,
    CancelChildrenView,
    CancelDispositionEntryVariant,
    ChildKey,
    ChildRelation,
    ChildRow,
    ExternalChild,
    InvalidEntries,
    entry_for_parent,
    parse_entries,
    parse_superseded_by,
    qualified_task_ref,
    sibling_lookup_values,
)
from shared.task_statuses import ACTIVE, TERMINAL, TaskStatus

from fused_memory.backends.metadata_lookup import DEFAULT_LOOKUP_LIMIT
from fused_memory.backends.task_backend_protocol import TaskBackendProtocol
from fused_memory.backends.task_backend_types import MetadataLookupRow
from fused_memory.middleware.lock_charter_guard import extract_files
from fused_memory.middleware.metadata_dict import raw_metadata_dict
from fused_memory.models.scope import known_project_roots_from_env, resolve_project_id

logger = logging.getLogger(__name__)

_LIVE_STATUSES = sorted(status.value for status in ACTIVE)
_LOOKUP_PAGE = 2 * DEFAULT_LOOKUP_LIMIT


class KnownRootsSource(Protocol):
    def known_project_roots(self) -> Mapping[str, str]: ...


class _ConfigWithCancelChildren(Protocol):
    @property
    def cancel_children(self) -> Any: ...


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


def enforce_reader(config: _ConfigWithCancelChildren | None) -> Callable[[], bool]:
    """cancel_children.enforce, read on every call so a hot reload is observed."""
    return lambda: config is not None and bool(config.cancel_children.enforce)


def is_live(status: str) -> bool:
    return status not in TERMINAL


def disposition_for_parent(
    metadata: object, project_id: str, parent_id: int,
) -> CancelDispositionEntryVariant | None:
    """The cancel_dispositions entry the parent stamped on this metadata, if any."""
    raw = raw_metadata_dict(metadata, source='cancel_children_gate').get('cancel_dispositions')
    entries = parse_entries(raw)
    if isinstance(entries, InvalidEntries):
        logger.warning(
            'cancel_children: unreadable cancel_dispositions read as no entry for %s: %s',
            qualified_task_ref(project_id, parent_id), entries.detail,
        )
        return None
    return entry_for_parent(entries, qualified_task_ref(project_id, parent_id))


@dataclass(frozen=True)
class Relative:
    """A task related to the parent, of any status, and where it lives."""

    key: ChildKey
    relation: ChildRelation
    status: str
    project_root: str

    @property
    def task_id(self) -> int:
        return self.key.task_id if isinstance(self.key, ExternalChild) else self.key

    @property
    def live(self) -> bool:
        return is_live(self.status)


def _key_order(key: ChildKey) -> tuple[bool, int, str]:
    if isinstance(key, ExternalChild):
        return True, 0, key.key
    return False, key, ''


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
    with_live_children: frozenset[int]

    @property
    def live(self) -> tuple[Relative, ...]:
        return tuple(relative for relative in self.relatives if relative.live)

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
) -> list[MetadataLookupRow]:
    """Every match of one metadata lookup, paged on its total so none is cut off."""
    rows: list[MetadataLookupRow] = []
    while True:
        page = await reader.find_tasks_by_metadata(
            project_root, key, value,
            statuses=statuses, limit=_LOOKUP_PAGE, offset=len(rows), tag=tag,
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
) -> tuple[Relative, ...] | None:
    """Tasks in other projects whose external_deps name the parent; None when a read failed."""
    ref = qualified_task_ref(project_id, parent_id)
    found: list[Relative] = []
    for other_id, other_root in sorted(other_roots.items()):
        try:
            rows = await find_all(reader, other_root, 'external_deps', ref, tag=tag)
        except Exception:
            logger.warning(
                'cancel_children: external dependents of %s unreadable in %s',
                ref, other_root, exc_info=True,
            )
            return None
        found.extend(
            Relative(
                key=ExternalChild(project_id=other_id, task_id=row['task_id']),
                relation=ChildRelation.EXTERNAL_DEPENDENT,
                status=row['status'],
                project_root=other_root,
            )
            for row in rows
        )
    return tuple(found)


def _relation(spawned: bool, dependent: bool) -> ChildRelation:
    if spawned and dependent:
        return ChildRelation.BOTH
    return ChildRelation.SPAWNED_FROM if spawned else ChildRelation.DEPENDENT


async def enumerate_family(
    reader: TaskBackendProtocol,
    *,
    parent_id: int,
    project_root: str,
    tag: str | None,
    known_roots: Mapping[str, str],
) -> Family:
    """The parent's relatives of every status, read fresh from the store."""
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
    local = tuple(
        Relative(
            key=task,
            relation=_relation(task in spawned, task in dependents),
            status=statuses.get(task, spawned.get(task, TaskStatus.DONE)),
            project_root=project_root,
        )
        for task in sorted(set(spawned) | dependents)
        if task != parent_id
    )
    other_roots = {
        other_id: root for other_id, root in known_roots.items() if other_id != project_id
    }
    external = (
        await _external_dependents(reader, project_id, parent_id, other_roots, tag)
        if known_roots
        else None
    )
    live_dependents_of = {
        dep
        for task, deps in depends_on.items()
        if is_live(statuses.get(task, TaskStatus.DONE))
        for dep in deps
    }
    return Family(
        parent_id=parent_id,
        project_id=project_id,
        project_root=project_root,
        relatives=local + (external or ()),
        external_dependents_checked=external is not None,
        known_roots=len(known_roots),
        depends_on=depends_on,
        statuses=statuses,
        with_live_children=frozenset(
            live_dependents_of | await _live_spawners(reader, project_root, tag)
        ),
    )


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
    missing = _missing_from_main(relative.project_root, declared)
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
        has_live_children = relative.key in family.with_live_children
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
) -> tuple[ChildRow, ...]:
    ordered = sorted(family.live, key=lambda relative: _key_order(relative.key))
    return tuple([
        await child_row(reader, family, relative, superseded_by=superseded_by, tag=tag)
        for relative in ordered
    ])


def parse_parent_id(task_id: str) -> int:
    if not task_id.isdecimal() or int(task_id) < 1:
        raise CancelChildrenInvalid(CancelChildrenInvalidReason.INVALID_VALUE, 'task_id', task_id)
    return int(task_id)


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
        self, reader: TaskBackendProtocol, *, parent_id: int, project_root: str, tag: str | None,
        agent_id: str | None,
    ) -> Family:
        family = await enumerate_family(
            reader,
            parent_id=parent_id,
            project_root=project_root,
            tag=tag,
            known_roots=self._known_roots(),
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
            reader, parent_id=parent_id, project_root=project_root, tag=tag, agent_id=agent_id,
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
