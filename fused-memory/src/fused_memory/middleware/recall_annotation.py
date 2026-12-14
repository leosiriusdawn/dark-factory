"""Bind recalled results to tasks and render their live facts.

Contracts: plans/live-task-facts-at-recall-prd.md C2 and C4, and the declared
relations' readings of plans/fused-recall-relations-and-routes-prd.md C3.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from types import MappingProxyType
from typing import Any

from shared.task_statuses import TaskStatus

from fused_memory.memory_metadata import is_completion_record
from fused_memory.middleware.task_facts import Lookup, TaskFacts, TaskRef
from fused_memory.models.memory import MemoryResult
from fused_memory.utils.canonical_labels import Referent, parse_node_name, scan_content
from fused_memory.utils.clip_disclosure import fit_at_word
from fused_memory.utils.referent_resolution import Relation
from fused_memory.utils.validation import canonicalize_project_id

__all__ = [
    'MAX_RESULTS_SCANNED',
    'MAX_TASKS',
    'Binding',
    'BoundTask',
    'FactsUnavailable',
    'Reading',
    'ResultLink',
    'TaskBindings',
    'bind_tasks',
    'relation_reading',
    'render_task_facts',
]

MAX_TASKS = 40
MAX_RESULTS_SCANNED = 100


class Binding(StrEnum):
    STRUCTURAL = 'structural'
    MENTIONED = 'mentioned'


class Reading(StrEnum):
    """What a declared relation means now, given the task's live status."""

    BLOCKER_CLEARED = 'blocker cleared'
    BLOCKER_WITHDRAWN = 'blocker withdrawn'
    BLOCKER_OPEN = 'blocker open'
    FIX_LANDED = 'fix landed'
    FIX_ABANDONED = 'fix abandoned'
    FIX_NOT_LANDED = 'fix not landed'


#: Relation -> (reading when done, when cancelled, at any other status).
_READINGS: Mapping[Relation, tuple[Reading, Reading, Reading]] = MappingProxyType({
    Relation.BLOCKER: (Reading.BLOCKER_CLEARED, Reading.BLOCKER_WITHDRAWN, Reading.BLOCKER_OPEN),
    Relation.FIX: (Reading.FIX_LANDED, Reading.FIX_ABANDONED, Reading.FIX_NOT_LANDED),
})


def relation_reading(relation: Relation | None, facts: TaskFacts) -> Reading | None:
    """The reading of *relation* on a task whose live facts are *facts*; None when there is none."""
    row = _READINGS.get(relation) if relation is not None else None
    if row is None or facts.lookup is not Lookup.FOUND:
        return None
    done, cancelled, other = row
    if facts.status == TaskStatus.DONE:
        return done
    if facts.status == TaskStatus.CANCELLED:
        return cancelled
    return other


@dataclass(frozen=True)
class ResultLink:
    """How one result ties to a task: its binding, and the relation its writer declared.

    ``result_id`` is '' only for a write echo whose reply named no id.
    """

    result_id: str
    binding: Binding
    relation: Relation | None

    def __post_init__(self) -> None:
        if self.relation is not None and self.binding is not Binding.STRUCTURAL:
            raise ValueError(
                'ResultLink carries a relation only on a STRUCTURAL link '
                f'(result_id={self.result_id!r}, binding={self.binding.value}, relation={self.relation.value})'
            )


@dataclass(frozen=True)
class BoundTask:
    ref: TaskRef
    links: tuple[ResultLink, ...]

    def __post_init__(self) -> None:
        broken = _bound_task_defect(self)
        if broken is not None:
            raise ValueError(f'BoundTask for {self.ref!r} breaks an invariant: {broken}')

    @property
    def binding(self) -> Binding:
        """STRUCTURAL if any result ties structurally, else MENTIONED."""
        if any(link.binding is Binding.STRUCTURAL for link in self.links):
            return Binding.STRUCTURAL
        return Binding.MENTIONED

    @property
    def result_ids(self) -> tuple[str, ...]:
        return tuple(link.result_id for link in self.links)


def _bound_task_defect(bound: BoundTask) -> str | None:
    if not bound.links:
        return f'links is non-empty (got {bound.links!r})'
    repeated = [result_id for result_id, seen in Counter(bound.result_ids).items() if seen > 1]
    if repeated:
        return f'each result id appears once among links (repeated: {repeated!r})'
    return None


@dataclass(frozen=True)
class TaskBindings:
    tasks: tuple[BoundTask, ...]
    ambiguous: tuple[str, ...]
    omitted_tasks: int
    results_not_scanned: int

    def __post_init__(self) -> None:
        broken = _bindings_defect(self)
        if broken is not None:
            raise ValueError(f'TaskBindings breaks an invariant: {broken}')


def _bindings_defect(bindings: TaskBindings) -> str | None:
    count = len(bindings.tasks)
    if count > MAX_TASKS:
        return f'at most MAX_TASKS={MAX_TASKS} tasks (got {count})'
    if bindings.omitted_tasks < 0:
        return f'omitted_tasks is not negative (got {bindings.omitted_tasks})'
    if bindings.results_not_scanned < 0:
        return f'results_not_scanned is not negative (got {bindings.results_not_scanned})'
    if bindings.omitted_tasks and count < MAX_TASKS:
        return (
            f'omitted_tasks is 0 unless MAX_TASKS={MAX_TASKS} tasks are kept '
            f'(omitted_tasks={bindings.omitted_tasks}, tasks={count})'
        )
    duplicates = [ref for ref, seen in Counter(bound.ref for bound in bindings.tasks).items() if seen > 1]
    if duplicates:
        return f'each ref appears once (duplicates: {duplicates!r})'
    kinds = [bound.binding for bound in bindings.tasks]
    if kinds != sorted(kinds, key=_is_mentioned):
        return f'STRUCTURAL entries come before MENTIONED ones (got {[kind.value for kind in kinds]})'
    return _ambiguous_defect(bindings)


def _ambiguous_defect(bindings: TaskBindings) -> str | None:
    if len(set(bindings.ambiguous)) != len(bindings.ambiguous):
        return f'each ambiguous number appears once (got {bindings.ambiguous!r})'
    looked_up = sorted(set(bindings.ambiguous) & _bound_numbers(bindings.tasks))
    if looked_up:
        return f'an ambiguous number is never a bound task_id (got {looked_up!r})'
    return None


def _bound_numbers(tasks: Sequence[BoundTask]) -> set[str]:
    return {bound.ref.task_id for bound in tasks}


def _is_mentioned(binding: Binding) -> bool:
    return binding is Binding.MENTIONED


#: One source's tie of a result to a task; a relation only from a declared link.
_Link = tuple[TaskRef, Binding, Relation | None]


def bind_tasks(
    results: Sequence[MemoryResult], *, project_id: str, known_projects: Mapping[str, str],
) -> TaskBindings:
    """The tasks the first MAX_RESULTS_SCANNED *results* are about or mention:
    structural first, then by first result rank, the first MAX_TASKS kept.

    *project_id* always counts as registered, so an empty or unusable
    *known_projects* narrows the scan instead of letting any text qualifier
    ('localhost:6379') mint a task.
    """
    project = canonicalize_project_id(project_id)
    registry = (*known_projects, project)
    links: list[tuple[str, _Link]] = []
    ambiguous: dict[str, None] = {}
    for result in results[:MAX_RESULTS_SCANNED]:
        scan = scan_content(result.content, group_id=project, known_project_ids=registry)
        links.extend((result.id, link) for link in _result_links(result, scan.refs, project))
        ambiguous.update(dict.fromkeys(referent.number for referent in scan.ambiguous))
    tasks = _merge(links)
    kept = tasks[:MAX_TASKS]
    looked_up = _bound_numbers(kept)
    return TaskBindings(
        tasks=tuple(kept),
        ambiguous=tuple(number for number in ambiguous if number not in looked_up),
        omitted_tasks=max(0, len(tasks) - MAX_TASKS),
        results_not_scanned=max(0, len(results) - MAX_RESULTS_SCANNED),
    )


def _result_links(result: MemoryResult, mentions: Sequence[Referent], project: str) -> Iterator[_Link]:
    for name in result.entities:
        referent = parse_node_name(name)
        if referent is not None:
            yield _task_ref(referent, project), Binding.STRUCTURAL, None
    completed = _completion_task_id(result.metadata)
    if completed is not None:
        yield TaskRef(project, completed), Binding.STRUCTURAL, None
    for declared in result.declared_links:
        yield _task_ref(declared.referent, project), Binding.STRUCTURAL, declared.relation
    for referent in mentions:
        yield _task_ref(referent, project), Binding.MENTIONED, None


def _task_ref(referent: Referent, project: str) -> TaskRef:
    return TaskRef(referent.project_id or project, referent.number)


def _completion_task_id(metadata: Mapping[str, Any]) -> str | None:
    if not is_completion_record(metadata):
        return None
    task_id = metadata.get('task_id')
    if isinstance(task_id, int) and not isinstance(task_id, bool):
        return str(task_id)
    return task_id if isinstance(task_id, str) and task_id else None


def _merge(links: Sequence[tuple[str, _Link]]) -> list[BoundTask]:
    """One entry per ref, one link per (ref, result) in rank order: STRUCTURAL if any
    of that result's sources says so, carrying the relation that result declared."""
    ties: dict[TaskRef, dict[str, tuple[Binding, Relation | None]]] = {}
    for result_id, (ref, binding, relation) in links:
        per_result = ties.setdefault(ref, {})
        kept_binding, kept_relation = per_result.get(result_id, (Binding.MENTIONED, None))
        per_result[result_id] = (
            Binding.STRUCTURAL if Binding.STRUCTURAL in (binding, kept_binding) else Binding.MENTIONED,
            kept_relation if relation is None else relation,
        )
    tasks = [
        BoundTask(ref, tuple(
            ResultLink(result_id, binding, relation)
            for result_id, (binding, relation) in per_result.items()
        ))
        for ref, per_result in ties.items()
    ]
    return sorted(tasks, key=lambda bound: _is_mentioned(bound.binding))


@dataclass(frozen=True)
class FactsUnavailable:
    reason: str

    def __post_init__(self) -> None:
        if not self.reason:
            raise ValueError(f'FactsUnavailable.reason must be non-empty, got {self.reason!r}')


_TITLE_LIMIT = 60
_ITEM_JOIN = ' · '


def render_task_facts(
    bindings: TaskBindings,
    facts: Mapping[TaskRef, TaskFacts] | FactsUnavailable,
    *,
    project_id: str,
    read_at: datetime,
) -> str:
    """The C4 briefing block for *bindings*, or '' when there is nothing to report."""
    if read_at.tzinfo is None or read_at.utcoffset() is None:
        raise ValueError(f'render_task_facts needs an aware read_at, got {read_at!r}')
    if isinstance(facts, FactsUnavailable):
        return f'**Live task status** could not be read from the task store: {facts.reason}'
    missing = [bound.ref for bound in bindings.tasks if bound.ref not in facts]
    if missing:
        raise ValueError(f'render_task_facts has no facts for bound refs {missing!r}')
    project = canonicalize_project_id(project_id)
    lines = [
        *_group_lines(bindings.tasks, facts, project),
        *_trailing_lines(bindings),
    ]
    if not lines:
        return ''
    return '\n'.join([_header(read_at), *lines])


def _header(read_at: datetime) -> str:
    return (
        f'**Live task status** (read from the task store at {read_at.astimezone(UTC):%H:%M}Z; '
        'status words inside the memory text below are history)'
    )


def _group_lines(
    tasks: Sequence[BoundTask], facts: Mapping[TaskRef, TaskFacts], project: str,
) -> Iterator[str]:
    by_status: dict[str, list[str]] = {}
    mentioned: list[str] = []
    no_such: list[str] = []
    unchecked: list[str] = []
    for bound in tasks:
        fact = facts[bound.ref]
        label = _label(bound.ref, project)
        if fact.lookup is Lookup.NO_SUCH_TASK:
            no_such.append(label)
        elif fact.lookup is Lookup.COULD_NOT_CHECK:
            unchecked.append(f'{label} ({fact.reason})')
        elif bound.binding is Binding.STRUCTURAL:
            by_status.setdefault(str(fact.status), []).append(_found_item(bound, fact, project))
        else:
            mentioned.append(f'{_titled(label, fact.title)} ({fact.status})')
    for status, items in by_status.items():
        yield _line(status, items)
    for heading, items in (
        ('mentioned in the text only, check the title', mentioned),
        ('no such task', no_such),
        ('could not check', unchecked),
    ):
        if items:
            yield _line(heading, items)


def _found_item(bound: BoundTask, fact: TaskFacts, project: str) -> str:
    item = _titled(_label(fact.ref, project), fact.title) + _finished(fact) + _declared(bound.links, fact)
    if fact.waits_on:
        waits = ', '.join(f'{_label(ref, project)} ({status})' for ref, status in fact.waits_on)
        item += f', waits on {waits}'
    return item


def _finished(fact: TaskFacts) -> str:
    parts: list[str] = []
    if fact.finished_how:
        parts.append(fact.finished_how.replace('_', ' '))
    if fact.finished_commit:
        parts.append(fact.finished_commit[:10])
    return f' ({" ".join(parts)})' if parts else ''


def _declared(links: Sequence[ResultLink], fact: TaskFacts) -> str:
    """' (declared R: reading)' or ' (declared R)' per distinct relation, in link order."""
    relations = dict.fromkeys(link.relation for link in links if link.relation is not None)
    parts: list[str] = []
    for relation in relations:
        reading = relation_reading(relation, fact)
        parts.append(f' (declared {relation}: {reading})' if reading is not None else f' (declared {relation})')
    return ''.join(parts)


def _titled(label: str, title: str | None) -> str:
    if title is None:
        return label
    one_line = ' '.join(title.split()).replace('"', "'")
    return f'{label} "{fit_at_word(one_line, _TITLE_LIMIT)}"'


def _label(ref: TaskRef, project: str) -> str:
    return ref.task_id if ref.project_id == project else f'{ref.project_id}:{ref.task_id}'


def _line(heading: str, items: Sequence[str]) -> str:
    return f'- {heading}: {_ITEM_JOIN.join(items)}'


def _trailing_lines(bindings: TaskBindings) -> Iterator[str]:
    if bindings.ambiguous:
        yield f'- ambiguous, not looked up: {", ".join(bindings.ambiguous)}'
    overflow: list[str] = []
    if bindings.omitted_tasks:
        overflow.append(_count(bindings.omitted_tasks, 'more task', 'more tasks'))
    if bindings.results_not_scanned:
        overflow.append(_count(bindings.results_not_scanned, 'result not scanned', 'results not scanned'))
    if overflow:
        yield f'- not shown: {"; ".join(overflow)}'


def _count(n: int, singular: str, plural: str) -> str:
    return f'{n} {singular if n == 1 else plural}'
