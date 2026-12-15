"""The briefing's task-store reads about the tasks related to a dispatch, and the blocks that print them (plans/fused-recall-relations-and-routes-prd.md C6)."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, TypeVar

from shared.elision import word_boundary_head
from shared.project_id import normalize_project_id

from orchestrator.agents.live_task_status import (
    ITEM_JOIN,
    Lookup,
    TaskRef,
    lookup_fields_defect,
    parse_task_ref,
    short_commit,
    titled_label,
)
from orchestrator.agents.memory_recall import MemoryFailure

logger = logging.getLogger(__name__)

ToolCall = Callable[[str, dict[str, Any], str], Awaitable[str | MemoryFailure]]
"""Calls one fused-memory tool with (tool_name, arguments, subject): its reply text, or why there is none."""

REASON_LIMIT = 200
"""The most characters of a could-not-be-read reason a block prints."""

DEPENDENCIES_LABEL = '**Dependencies:**'
RELATED_TASKS_HEADING = '# Related tasks'
SIMILAR_TASKS_LABEL = '**Most similar other tasks**'
SIMILAR_TASKS_LIMIT = 5
LANDED_CHANGES_LABEL = '**Tasks that recently landed changes to your files**'
LANDED_TASKS_LIMIT = 5
LANDED_WINDOW = timedelta(days=14)

_T = TypeVar('_T')


@dataclass(frozen=True)
class Caller:
    """Who asks, sent with every read for attribution: the prompt's agent id and its task."""

    agent_id: str
    task_id: str | None

    def arguments(self) -> dict[str, str]:
        named = {'caller_agent_id': self.agent_id}
        if self.task_id is not None:
            named['caller_task_id'] = self.task_id
        return named


@dataclass(frozen=True)
class ReadFailed:
    """A read that produced nothing usable, with why, as one bounded line."""

    reason: str

    def __post_init__(self) -> None:
        one_line = ' '.join(str(self.reason).split())
        if not one_line:
            raise ValueError(f'ReadFailed needs a non-empty reason, got {self.reason!r}')
        if len(one_line) > REASON_LIMIT:
            one_line = word_boundary_head(one_line, REASON_LIMIT - 1) + '…'
        object.__setattr__(self, 'reason', one_line)


@dataclass(frozen=True)
class DependencyFact:
    ref: TaskRef
    lookup: Lookup
    status: str | None
    title: str | None
    reason: str | None

    def __post_init__(self) -> None:
        broken = lookup_fields_defect(self.lookup, self.status, self.reason)
        if broken is not None:
            raise ValueError(f'DependencyFact for {self.ref!r} breaks an invariant: {broken}')


@dataclass(frozen=True)
class DependencyFacts:
    facts: tuple[DependencyFact, ...]


SimilarHit = tuple[TaskRef, str | None, str | None]
"""A task like the dispatched one: its ref, title, and status (None when the task no longer exists)."""


@dataclass(frozen=True)
class _SimilarTasks:
    read_at: datetime
    """When the reply arrived, by the orchestrator's clock: a search_tasks reply carries no read_at."""
    hits: tuple[SimilarHit, ...]


@dataclass(frozen=True)
class _LandedTask:
    ref: TaskRef
    title: str | None
    commit: str
    landed_at: datetime
    matched_paths: tuple[str, ...]


@dataclass(frozen=True)
class _LandedChanges:
    indexed_through: datetime | None
    """None when no landing was ever recorded, which is not "nothing landed on these files"."""
    unindexed_merged_tasks: int
    tasks: tuple[_LandedTask, ...]
    omitted: int

    def __post_init__(self) -> None:
        if self.unindexed_merged_tasks < 0 or self.omitted < 0:
            raise ValueError(
                'unindexed_merged_tasks and omitted are not negative '
                f'(got {self.unindexed_merged_tasks}, {self.omitted})'
            )


def dependency_refs(task: Mapping[str, Any]) -> tuple[str, ...]:
    """The task's dependencies as refs, in order: each a bare id or a 'project:id'."""
    return tuple(
        str(dep.get('id', dep)) if isinstance(dep, Mapping) else str(dep)
        for dep in task.get('dependencies') or ()
    )


class RelatedTaskReads:
    """Reads, through *call_tool*, what the task store says about the tasks related to a dispatch."""

    def __init__(
        self,
        call_tool: ToolCall,
        project_id: str,
        project_root: str | Path,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ):
        self._call_tool = call_tool
        self._project_id = project_id
        self._project_root = str(project_root)
        self._clock = clock

    async def dependency_facts(
        self, refs: Sequence[str], caller: Caller,
    ) -> DependencyFacts | ReadFailed | None:
        """The live facts of *refs*; None when there are none to read."""
        if not refs:
            return None
        arguments = {'refs': list(refs), 'project_id': self._project_id, **caller.arguments()}
        reply = await self._call_tool('get_task_facts', arguments, f'Task-store read of dependencies {list(refs)}')
        return _parsed('get_task_facts', reply, _dependency_facts)

    async def related_section(self, landed_paths: Sequence[str], caller: Caller) -> str:
        """The '# Related tasks' section for the caller's task; '' when the caller has no task."""
        task_id = caller.task_id
        if task_id is None:
            return ''
        similar_read = self._similar_tasks(task_id, caller)
        if not landed_paths:
            return _compose(_render_similar_tasks(await similar_read))
        similar, landed = await asyncio.gather(
            similar_read, self._landed_changes(task_id, landed_paths, caller),
        )
        return _compose(_render_similar_tasks(similar), _render_landed_changes(landed))

    async def _similar_tasks(self, task_id: str, caller: Caller) -> _SimilarTasks | ReadFailed:
        arguments = {
            'project_root': self._project_root,
            'similar_to': task_id,
            'limit': SIMILAR_TASKS_LIMIT,
            **caller.arguments(),
        }
        reply = await self._call_tool('search_tasks', arguments, f'Task-store search for tasks similar to {task_id}')
        read_at = self._clock()
        project = normalize_project_id(self._project_id)
        return _parsed('search_tasks', reply, lambda payload: _similar_tasks(payload, read_at, project))

    async def _landed_changes(
        self, task_id: str, paths: Sequence[str], caller: Caller,
    ) -> _LandedChanges | ReadFailed:
        arguments = {
            'paths': list(paths),
            'project_root': self._project_root,
            'since': (self._clock() - LANDED_WINDOW).isoformat(),
            'exclude_task_ids': [task_id],
            'limit': LANDED_TASKS_LIMIT,
            **caller.arguments(),
        }
        reply = await self._call_tool(
            'find_tasks_by_landed_files', arguments, f'Task-store read of tasks that landed on {len(paths)} files',
        )
        project = normalize_project_id(self._project_id)
        return _parsed('find_tasks_by_landed_files', reply, lambda payload: _landed_changes(payload, project))


def _compose(*blocks: str) -> str:
    return '\n\n'.join([RELATED_TASKS_HEADING, *blocks])


def _parsed(tool_name: str, reply: str | MemoryFailure, parse: Callable[[Mapping[str, Any]], _T]) -> _T | ReadFailed:
    """*reply* parsed by *parse*, or why it could not be; never raises."""
    if isinstance(reply, MemoryFailure):
        return ReadFailed(reply.value)
    try:
        payload = json.loads(reply)
    except ValueError:
        return _malformed(tool_name, f'not JSON: {reply!r}')
    if not isinstance(payload, Mapping):
        return _malformed(tool_name, f'not a JSON object: {payload!r}')
    if 'error' in payload:
        return ReadFailed(f'{payload.get("error_type", "error")}: {payload["error"]}')
    try:
        return parse(payload)
    except (ValueError, TypeError, KeyError) as exc:
        return _malformed(tool_name, str(exc))


def _malformed(tool_name: str, defect: str) -> ReadFailed:
    logger.warning(f'{tool_name} answered a malformed reply: {defect}')
    return ReadFailed(f'malformed reply: {defect}')


def _dependency_facts(payload: Mapping[str, Any]) -> DependencyFacts:
    return DependencyFacts(
        facts=tuple(_dependency_fact(entry, f'tasks[{i}]') for i, entry in enumerate(_list(payload, 'tasks'))),
    )


def _dependency_fact(value: object, where: str) -> DependencyFact:
    entry = _mapping(value, where)
    lookup = entry.get('lookup')
    try:
        member = Lookup(lookup)
    except ValueError:
        raise ValueError(f'{where}.lookup is not one of {[m.value for m in Lookup]} (got {lookup!r})') from None
    return DependencyFact(
        ref=parse_task_ref(entry.get('ref'), f'{where}.ref'),
        lookup=member,
        status=_optional_text(entry, 'status', where),
        title=_optional_text(entry, 'title', where),
        reason=_optional_text(entry, 'reason', where),
    )


def _similar_tasks(payload: Mapping[str, Any], read_at: datetime, project: str) -> _SimilarTasks | ReadFailed:
    if payload.get('degraded'):
        return ReadFailed('the task corpus could not be searched (degraded reply)')
    return _SimilarTasks(
        read_at=read_at,
        hits=tuple(_similar_hit(hit, f'results[{i}]', project) for i, hit in enumerate(_list(payload, 'results'))),
    )


def _similar_hit(value: object, where: str, project: str) -> SimilarHit:
    hit = _mapping(value, where)
    return (
        TaskRef(project, _task_id(hit.get('task_id'), f'{where}.task_id')),
        _optional_text(hit, 'title', where),
        _optional_text(hit, 'status', where),
    )


def _landed_changes(payload: Mapping[str, Any], project: str) -> _LandedChanges:
    indexed_through = payload.get('indexed_through')
    return _LandedChanges(
        indexed_through=None if indexed_through is None else _aware_time(indexed_through, 'indexed_through'),
        unindexed_merged_tasks=_count(payload, 'unindexed_merged_tasks'),
        tasks=tuple(_landed_task(task, f'tasks[{i}]', project) for i, task in enumerate(_list(payload, 'tasks'))),
        omitted=_count(payload, 'omitted'),
    )


def _landed_task(value: object, where: str, project: str) -> _LandedTask:
    task = _mapping(value, where)
    commit = task.get('commit')
    if not isinstance(commit, str) or not commit:
        raise TypeError(f'{where}.commit is not a commit SHA: {commit!r}')
    paths = task.get('matched_paths')
    if not isinstance(paths, list) or not all(isinstance(path, str) for path in paths):
        raise TypeError(f'{where}.matched_paths is not a list of paths: {paths!r}')
    return _LandedTask(
        ref=TaskRef(project, _task_id(task.get('task_id'), f'{where}.task_id')),
        title=_optional_text(task, 'title', where),
        commit=commit,
        landed_at=_aware_time(task.get('landed_at'), f'{where}.landed_at'),
        matched_paths=tuple(paths),
    )


def _count(mapping: Mapping[str, Any], key: str) -> int:
    value = mapping.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f'{key} is not an integer: {value!r}')
    return value


def _task_id(value: object, where: str) -> str:
    if isinstance(value, int) and not isinstance(value, bool):
        value = str(value)
    if not isinstance(value, str) or not value:
        raise TypeError(f'{where} is not a task id: {value!r}')
    return value


def _aware_time(value: object, where: str) -> datetime:
    if not isinstance(value, str):
        raise TypeError(f'{where} is not a string: {value!r}')
    try:
        instant = datetime.fromisoformat(value)
    except ValueError:
        raise ValueError(f'{where} is not an ISO-8601 time: {value!r}') from None
    if instant.utcoffset() is None:
        raise ValueError(f'{where} has no UTC offset: {value!r}')
    return instant


def _mapping(value: object, where: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise TypeError(f'{where} is not a JSON object: {value!r}')
    return value


def _list(mapping: Mapping[str, Any], key: str) -> list[Any]:
    value = mapping.get(key)
    if not isinstance(value, list):
        raise TypeError(f'{key} is not a list: {value!r}')
    return value


def _optional_text(mapping: Mapping[str, Any], key: str, where: str) -> str | None:
    value = mapping.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f'{where}.{key} is not a string: {value!r}')
    return value


def render_dependency_line(
    refs: Sequence[str], facts: DependencyFacts | ReadFailed | None, project_id: str,
) -> str:
    """The task block's dependency line: titled and with status when read, bare ids when not; '' with no refs."""
    if not refs:
        return ''
    bare = f'{DEPENDENCIES_LABEL} {", ".join(refs)}'
    if facts is None:
        return bare
    if isinstance(facts, ReadFailed):
        return f'{bare} (title and status could not be read: {facts.reason})'
    if not facts.facts:
        return f'{bare} (title and status could not be read: the reply named none of them)'
    project = normalize_project_id(project_id)
    answered = {_normalized(fact.ref) for fact in facts.facts}
    unanswered = [ref for ref in refs if _requested_ref(ref, project) not in answered]
    items = [
        *(_dependency_item(fact, project) for fact in facts.facts),
        *(f'{_requested_label(ref, project)} (not answered)' for ref in unanswered),
    ]
    return f'{DEPENDENCIES_LABEL} {ITEM_JOIN.join(items)}'


def _normalized(ref: TaskRef) -> TaskRef:
    return TaskRef(normalize_project_id(ref.project_id), ref.task_id)


def _requested_ref(ref: str, project: str) -> TaskRef | None:
    """*ref* as the task store names it: a bare id is in *project*; None for a ref no task could have."""
    try:
        return _normalized(parse_task_ref(ref, 'dependency') if ':' in ref else TaskRef(project, ref))
    except ValueError:
        return None


def _requested_label(ref: str, project: str) -> str:
    requested = _requested_ref(ref, project)
    return ref if requested is None else titled_label(requested, None, project)


def _dependency_item(fact: DependencyFact, project: str) -> str:
    if fact.lookup is Lookup.FOUND:
        return f'{titled_label(fact.ref, fact.title, project)} ({fact.status})'
    label = titled_label(fact.ref, None, project)
    if fact.lookup is Lookup.NO_SUCH_TASK:
        return f'{label} (no such task)'
    return f'{label} (could not check: {fact.reason})'


def _render_similar_tasks(similar: _SimilarTasks | ReadFailed) -> str:
    if isinstance(similar, ReadFailed):
        return f'{SIMILAR_TASKS_LABEL} could not be read: {similar.reason}'
    if not similar.hits:
        return f'{SIMILAR_TASKS_LABEL}: none found'
    header = (
        f'{SIMILAR_TASKS_LABEL} (by task text; status read from the task store at '
        f'{similar.read_at.astimezone(UTC):%H:%M}Z)'
    )
    return '\n'.join([header, *(_similar_item(hit) for hit in similar.hits)])


def _similar_item(hit: SimilarHit) -> str:
    ref, title, status = hit
    return f'- {titled_label(ref, title, ref.project_id)} ({"no such task" if status is None else status})'


def _render_landed_changes(landed: _LandedChanges | ReadFailed) -> str:
    if isinstance(landed, ReadFailed):
        return f'{LANDED_CHANGES_LABEL} could not be read: {landed.reason}'
    unindexed = _unindexed(landed.unindexed_merged_tasks)
    if landed.indexed_through is None:
        never = f'{LANDED_CHANGES_LABEL}: no landing has been recorded yet'
        return f'{never}; {unindexed}' if unindexed else never
    window = f'{LANDED_CHANGES_LABEL} (last {LANDED_WINDOW.days} days)'
    lines = [window + ': none'] if not landed.tasks and not landed.omitted else [
        window, *(_landed_item(task) for task in landed.tasks),
    ]
    if landed.omitted:
        lines.append(f'- and {landed.omitted} more')
    if unindexed:
        lines.append(f'- {unindexed}, so this list may be incomplete')
    return '\n'.join(lines)


def _landed_item(task: _LandedTask) -> str:
    landed = f'landed {task.landed_at.astimezone(UTC):%m-%d}, {short_commit(task.commit)}'
    return f'- {titled_label(task.ref, task.title, task.ref.project_id)} ({landed}): {", ".join(task.matched_paths)}'


def _unindexed(count: int) -> str:
    if not count:
        return ''
    return f'{count} merged task{" is" if count == 1 else "s are"} not in the index yet'
