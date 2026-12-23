"""The orchestrator's reader and renderer of fused-memory's C3 ``task_facts`` reply field (plans/live-task-facts-at-recall-prd.md C3/C4)."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, TypeVar

from shared.elision import word_boundary_head
from shared.project_id import normalize_project_id

__all__ = [
    'ITEM_JOIN',
    'TASK_FACTS_KEY',
    'Binding',
    'FactsUnavailable',
    'LiveTaskFacts',
    'Lookup',
    'Relation',
    'ResultLink',
    'TaskRef',
    'TaskStatusEntry',
    'combine_task_facts',
    'lookup_fields_defect',
    'parse_task_facts',
    'parse_task_ref',
    'render_live_task_status',
    'short_commit',
    'titled_label',
]

TASK_FACTS_KEY = 'task_facts'


class Binding(StrEnum):
    STRUCTURAL = 'structural'
    MENTIONED = 'mentioned'


class Lookup(StrEnum):
    FOUND = 'found'
    NO_SUCH_TASK = 'no_such_task'
    COULD_NOT_CHECK = 'could_not_check'


class Relation(StrEnum):
    """How a memory leans on a task it declares: fused-memory's four words, spelled a second time.

    fused-memory's copy is fused-memory/src/fused_memory/utils/referent_resolution.py::Relation;
    shared/tests/fixtures/task_facts/README.md says how the two are kept from drifting apart.
    """

    BLOCKER = 'blocker'
    CAUSE = 'cause'
    FIX = 'fix'
    RELEVANT = 'relevant'


@dataclass(frozen=True)
class ResultLink:
    """How one result ties to a task: its binding, the relation declared, and the server's reading of it."""

    result_id: str
    binding: Binding
    relation: Relation | None
    reading: str | None

    def __post_init__(self) -> None:
        broken = _link_defect(self.binding, self.relation, self.reading)
        if broken is not None:
            raise ValueError(f'ResultLink {self.result_id!r} breaks an invariant: {broken}')


def _link_defect(binding: Binding, relation: Relation | None, reading: str | None) -> str | None:
    """C3's rules that a reading comes only with a relation and a relation only on a structural link: the broken rule, or None."""
    if reading is not None and relation is None:
        return f'a reading only with a relation (reading={reading!r})'
    if relation is not None and binding is not Binding.STRUCTURAL:
        return f'a relation only on a structural link (binding={binding.value}, relation={relation.value})'
    return None


@dataclass(frozen=True)
class TaskRef:
    """A task as the C3 wire's ``'project:id'`` ref names it, split once at the boundary."""

    project_id: str
    task_id: str

    def __post_init__(self) -> None:
        if not self.project_id or not self.task_id:
            raise ValueError(
                f'TaskRef needs a non-empty project_id and task_id, got {self.project_id!r}, {self.task_id!r}',
            )


WaitsOn = tuple[tuple[TaskRef, str], ...]
"""Each task a found task waits on, with its status."""


@dataclass(frozen=True)
class TaskStatusEntry:
    ref: TaskRef
    binding: Binding
    lookup: Lookup
    status: str | None
    title: str | None
    reason: str | None
    waits_on: WaitsOn
    finished_how: str | None
    finished_commit: str | None
    links: tuple[ResultLink, ...] = ()
    """One per result tying the task; () when the server sent no links."""

    def __post_init__(self) -> None:
        broken = _entry_defect(self)
        if broken is not None:
            raise ValueError(f'TaskStatusEntry for {self.ref!r} breaks an invariant: {broken}')


def _entry_defect(entry: TaskStatusEntry) -> str | None:
    refs = [entry.ref, *(ref for ref, _ in entry.waits_on)]
    if not all(isinstance(ref, TaskRef) for ref in refs):
        return f'the ref and every waits_on ref are TaskRefs (got {refs!r})'
    if not isinstance(entry.binding, Binding) or not isinstance(entry.lookup, Lookup):
        return f'binding and lookup are enum members (got {entry.binding!r}, {entry.lookup!r})'
    if not all(isinstance(link, ResultLink) for link in entry.links):
        return f'every link is a ResultLink (got {entry.links!r})'
    return lookup_fields_defect(entry.lookup, entry.status, entry.reason)


def lookup_fields_defect(lookup: Lookup, status: str | None, reason: str | None) -> str | None:
    """C3's rule that status is set iff FOUND and reason iff COULD_NOT_CHECK: the broken rule with the offending values, or None."""
    if (reason is not None) != (lookup is Lookup.COULD_NOT_CHECK):
        return f'reason is set iff COULD_NOT_CHECK (lookup={lookup}, reason={reason!r})'
    if (status is not None) != (lookup is Lookup.FOUND):
        return f'status is set iff FOUND (lookup={lookup}, status={status!r})'
    return None


@dataclass(frozen=True)
class LiveTaskFacts:
    read_at: datetime
    tasks: tuple[TaskStatusEntry, ...]
    ambiguous: tuple[str, ...]
    omitted_tasks: int
    results_not_scanned: int
    unread: tuple[str, ...] = ()
    """Why the rest of a combined dispatch's fields could not be read; () for one reply's field."""

    def __post_init__(self) -> None:
        broken = _facts_defect(self)
        if broken is not None:
            raise ValueError(f'LiveTaskFacts breaks an invariant: {broken}')


def _facts_defect(facts: LiveTaskFacts) -> str | None:
    if facts.read_at.tzinfo is None or facts.read_at.utcoffset() is None:
        return f'read_at is aware (got {facts.read_at!r})'
    if facts.omitted_tasks < 0:
        return f'omitted_tasks is not negative (got {facts.omitted_tasks})'
    if facts.results_not_scanned < 0:
        return f'results_not_scanned is not negative (got {facts.results_not_scanned})'
    if not all(facts.unread):
        return f'every unread reason is non-empty (got {facts.unread!r})'
    return None


@dataclass(frozen=True)
class FactsUnavailable:
    reason: str
    malformed: bool = False
    """True when a reply's own field broke the C3 shape, rather than the server reporting it could not read."""

    def __post_init__(self) -> None:
        if not self.reason:
            raise ValueError(f'FactsUnavailable.reason must be non-empty, got {self.reason!r}')


def parse_task_facts(value: object) -> LiveTaskFacts | FactsUnavailable:
    """One reply's ``task_facts`` field as typed facts; never raises.

    A field that breaks the C3 shape is :class:`FactsUnavailable` naming the
    defect and the offending value, so the reader is told the facts could not
    be read rather than shown nothing.
    """
    try:
        return _parse(value)
    except (ValueError, TypeError, KeyError) as exc:
        return FactsUnavailable(f"the memory reply's task_facts field is malformed: {exc}", malformed=True)


def _parse(value: object) -> LiveTaskFacts | FactsUnavailable:
    if not isinstance(value, Mapping):
        raise TypeError(f'the field is not a JSON object: {value!r}')
    if 'unavailable' in value:
        return FactsUnavailable(_text(value, 'unavailable', 'the field'))
    return LiveTaskFacts(
        read_at=_read_at(value.get('read_at')),
        tasks=tuple(_entry(item, f'tasks[{index}]') for index, item in enumerate(_list(value, 'tasks'))),
        ambiguous=tuple(_text_item(item, f'ambiguous[{index}]') for index, item in enumerate(_list(value, 'ambiguous'))),
        omitted_tasks=_whole_number(value, 'omitted_tasks'),
        results_not_scanned=_whole_number(value, 'results_not_scanned'),
    )


def _entry(value: object, where: str) -> TaskStatusEntry:
    entry = _mapping(value, where)
    finished_how, finished_commit = _finished_parts(entry.get('finished'), f'{where}.finished')
    return TaskStatusEntry(
        ref=parse_task_ref(entry.get('ref'), f'{where}.ref'),
        binding=_member(Binding, entry, 'binding', where),
        lookup=_member(Lookup, entry, 'lookup', where),
        status=_optional_text(entry, 'status', where),
        title=_optional_text(entry, 'title', where),
        reason=_optional_text(entry, 'reason', where),
        waits_on=_waits_on(entry.get('waits_on', []), f'{where}.waits_on'),
        finished_how=finished_how,
        finished_commit=finished_commit,
        links=_links(entry.get('links', []), f'{where}.links'),
    )


def _links(value: object, where: str) -> tuple[ResultLink, ...]:
    if not isinstance(value, list):
        raise TypeError(f'{where} is not a list: {value!r}')
    return tuple(_link(item, f'{where}[{index}]') for index, item in enumerate(value))


def _link(value: object, where: str) -> ResultLink:
    link = _mapping(value, where)
    binding = _member(Binding, link, 'binding', where)
    relation = _optional_member(Relation, link, 'relation', where)
    reading = _optional_text(link, 'reading', where)
    broken = _link_defect(binding, relation, reading)
    if broken is not None:
        raise ValueError(f'{where}: {broken}')
    return ResultLink(_text(link, 'result_id', where), binding, relation, reading)


def _waits_on(value: object, where: str) -> WaitsOn:
    if not isinstance(value, list):
        raise TypeError(f'{where} is not a list: {value!r}')
    waiting = [_mapping(item, f'{where}[{index}]') for index, item in enumerate(value)]
    return tuple(
        (parse_task_ref(item.get('ref'), f'{where}[{index}].ref'), _text(item, 'status', f'{where}[{index}]'))
        for index, item in enumerate(waiting)
    )


def _finished_parts(value: object, where: str) -> tuple[str | None, str | None]:
    if value is None:
        return None, None
    finished = _mapping(value, where)
    return _optional_text(finished, 'how', where), _optional_text(finished, 'commit', where)


def _read_at(value: object) -> datetime:
    if not isinstance(value, str):
        raise TypeError(f'read_at is not a string: {value!r}')
    try:
        read_at = datetime.fromisoformat(value)
    except ValueError:
        raise ValueError(f'read_at is not an ISO-8601 time: {value!r}') from None
    if read_at.tzinfo is None or read_at.utcoffset() is None:
        raise ValueError(f'read_at has no UTC offset: {value!r}')
    return read_at


def parse_task_ref(value: object, where: str) -> TaskRef:
    if isinstance(value, str):
        project_id, colon, task_id = value.partition(':')
        if colon and project_id and task_id:
            return TaskRef(project_id, task_id)
    raise ValueError(f"{where} is not a 'project:id' ref: {value!r}")


_E = TypeVar('_E', bound=StrEnum)


def _member(kind: type[_E], mapping: Mapping[str, Any], key: str, where: str) -> _E:
    value = mapping.get(key)
    try:
        return kind(value)
    except ValueError:
        allowed = [member.value for member in kind]
        raise ValueError(f'{where}.{key} is not one of {allowed} (got {value!r})') from None


def _optional_member(kind: type[_E], mapping: Mapping[str, Any], key: str, where: str) -> _E | None:
    return None if mapping.get(key) is None else _member(kind, mapping, key, where)


def _mapping(value: object, where: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise TypeError(f'{where} is not a JSON object: {value!r}')
    return value


def _list(mapping: Mapping[str, Any], key: str) -> list[Any]:
    value = mapping.get(key)
    if not isinstance(value, list):
        raise TypeError(f'{key} is not a list: {value!r}')
    return value


def _text(mapping: Mapping[str, Any], key: str, where: str) -> str:
    return _text_item(mapping.get(key), f'{where}.{key}')


def _text_item(value: object, where: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f'{where} is not a string: {value!r}')
    return value


def _optional_text(mapping: Mapping[str, Any], key: str, where: str) -> str | None:
    value = mapping.get(key)
    return None if value is None else _text_item(value, f'{where}.{key}')


def _whole_number(mapping: Mapping[str, Any], key: str) -> int:
    value = mapping.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f'{key} is not an integer: {value!r}')
    return value


def combine_task_facts(
    fields: Sequence[LiveTaskFacts | FactsUnavailable],
) -> LiveTaskFacts | FactsUnavailable | None:
    """One dispatch's reply fields as the one block its briefing prints; None when no reply carried one.

    A ref several replies name appears once: structural if any bound it so,
    answered by whichever reply could check it, with every reply's links, each link's reading
    agreeing with the facts kept. A mix of readable and
    unreadable fields keeps what was read and names the rest in ``unread``.
    """
    available = [field for field in fields if isinstance(field, LiveTaskFacts)]
    unread = tuple(dict.fromkeys(reason for field in fields for reason in _unread_reasons(field)))
    if not available:
        return FactsUnavailable('; '.join(unread)) if unread else None
    tasks = _merged_entries(available)
    return LiveTaskFacts(
        read_at=min(field.read_at for field in available),
        tasks=tasks,
        ambiguous=_merged_ambiguous(available, tasks),
        omitted_tasks=sum(field.omitted_tasks for field in available),
        results_not_scanned=sum(field.results_not_scanned for field in available),
        unread=unread,
    )


def _unread_reasons(field: LiveTaskFacts | FactsUnavailable) -> tuple[str, ...]:
    return (field.reason,) if isinstance(field, FactsUnavailable) else field.unread


def _merged_entries(fields: Sequence[LiveTaskFacts]) -> tuple[TaskStatusEntry, ...]:
    """Each ref once, at its first position, structural entries ahead of mentioned ones."""
    merged: dict[TaskRef, TaskStatusEntry] = {}
    for field in fields:
        for entry in field.tasks:
            kept = merged.get(entry.ref)
            merged[entry.ref] = entry if kept is None else _merged_entry(kept, entry)
    return tuple(sorted(merged.values(), key=lambda entry: entry.binding is Binding.MENTIONED))


def _merged_entry(kept: TaskStatusEntry, later: TaskStatusEntry) -> TaskStatusEntry:
    unanswered = kept.lookup is Lookup.COULD_NOT_CHECK and later.lookup is not Lookup.COULD_NOT_CHECK
    answered, other = (later, kept) if unanswered else (kept, later)
    structural = Binding.STRUCTURAL in (kept.binding, later.binding)
    reread = _reread_links(other, answered)
    return replace(
        answered,
        binding=Binding.STRUCTURAL if structural else Binding.MENTIONED,
        links=tuple(dict.fromkeys((*reread, *answered.links) if unanswered else (*answered.links, *reread))),
    )


def _reread_links(other: TaskStatusEntry, answered: TaskStatusEntry) -> tuple[ResultLink, ...]:
    """*other*'s links with readings that agree with *answered*'s facts, which the merged entry keeps.

    A reading follows from the lookup and status alone, so when those match
    *other*'s readings stand; otherwise each takes *answered*'s reading of the
    same relation, or none when *answered* reads no such relation.
    """
    if (other.lookup, other.status) == (answered.lookup, answered.status):
        return other.links
    readings = {link.relation: link.reading for link in answered.links if link.relation is not None}
    return tuple(
        replace(link, reading=readings.get(link.relation)) if link.relation is not None else link
        for link in other.links
    )


def _merged_ambiguous(fields: Sequence[LiveTaskFacts], tasks: Sequence[TaskStatusEntry]) -> tuple[str, ...]:
    """Every field's ambiguous numbers in order, once each, minus any merged task's id."""
    bound = {entry.ref.task_id for entry in tasks}
    numbers = dict.fromkeys(number for field in fields for number in field.ambiguous)
    return tuple(number for number in numbers if number not in bound)


TITLE_LIMIT = 60
"""The most characters of a task's title the block shows, as fused-memory's renderer does."""

ITEM_JOIN = ' · '
_MENTIONED_HEADING = 'mentioned in the text only, check the title'


def render_live_task_status(
    facts: LiveTaskFacts | FactsUnavailable, *, project_id: str, own_task_id: str | None,
) -> str:
    """The C4 block for *facts*, '' when nothing is left to report.

    The dispatched task *own_task_id* is left out: its own facts are the
    briefing's subject, not something the recalled memory mentions. Groups,
    labels and wording match fused-memory's render_task_facts; the shared
    fixture under shared/tests/fixtures/task_facts/ pins that agreement.
    """
    if isinstance(facts, FactsUnavailable):
        return f'**Live task status** could not be read from the task store: {facts.reason}'
    project = normalize_project_id(project_id)
    own = TaskRef(project, own_task_id) if own_task_id else None
    shown = [entry for entry in facts.tasks if entry.ref != own]
    lines = [*_group_lines(shown, project), *_trailing_lines(facts)]
    if not lines:
        return ''
    return '\n'.join([_header(facts.read_at), *lines])


def _header(read_at: datetime) -> str:
    return (
        f'**Live task status** (read from the task store at {read_at.astimezone(UTC):%H:%M}Z; '
        'status words inside the memory text below are history)'
    )


def _group_lines(entries: Sequence[TaskStatusEntry], project: str) -> Iterator[str]:
    found = [entry for entry in entries if entry.lookup is Lookup.FOUND]
    yield from _status_lines([entry for entry in found if entry.binding is Binding.STRUCTURAL], project)
    yield from _line_if(_MENTIONED_HEADING, [
        f'{_titled(entry, project)} ({entry.status})' for entry in found if entry.binding is Binding.MENTIONED
    ])
    yield from _line_if('no such task', [
        _label(entry.ref, project) for entry in entries if entry.lookup is Lookup.NO_SUCH_TASK
    ])
    yield from _line_if('could not check', [
        f'{_label(entry.ref, project)} ({entry.reason})'
        for entry in entries if entry.lookup is Lookup.COULD_NOT_CHECK
    ])


def _status_lines(structural: Sequence[TaskStatusEntry], project: str) -> Iterator[str]:
    """One line per status, statuses in first-seen order."""
    by_status: dict[str, list[str]] = {}
    for entry in structural:
        by_status.setdefault(str(entry.status), []).append(_found_item(entry, project))
    for status, items in by_status.items():
        yield _line(status, items)


def _found_item(entry: TaskStatusEntry, project: str) -> str:
    return _titled(entry, project) + _finished(entry) + _declared(entry) + _waits(entry, project)


def _declared(entry: TaskStatusEntry) -> str:
    """' (declared R: reading)' or ' (declared R)' per distinct (relation, reading) the links carry, in link order."""
    declarations = dict.fromkeys((link.relation, link.reading) for link in entry.links if link.relation is not None)
    return ''.join(
        f' (declared {relation}: {reading})' if reading is not None else f' (declared {relation})'
        for relation, reading in declarations
    )


def _finished(entry: TaskStatusEntry) -> str:
    parts: list[str] = []
    if entry.finished_how:
        parts.append(entry.finished_how.replace('_', ' '))
    if entry.finished_commit:
        parts.append(short_commit(entry.finished_commit))
    return f' ({" ".join(parts)})' if parts else ''


def _waits(entry: TaskStatusEntry, project: str) -> str:
    if not entry.waits_on:
        return ''
    return ', waits on ' + ', '.join(f'{_label(ref, project)} ({status})' for ref, status in entry.waits_on)


def short_commit(sha: str) -> str:
    """A commit as every task block abbreviates it."""
    return sha[:10]


def _titled(entry: TaskStatusEntry, project: str) -> str:
    return titled_label(entry.ref, entry.title, project)


def titled_label(ref: TaskRef, title: str | None, project: str) -> str:
    """*ref*'s label, then its title made one line, double quotes made single, and fitted to TITLE_LIMIT."""
    label = _label(ref, project)
    if title is None:
        return label
    one_line = ' '.join(title.split()).replace('"', "'")
    return f'{label} "{_fit_title(one_line)}"'


def _fit_title(title: str) -> str:
    """At most TITLE_LIMIT characters ending in '…', cut back to a word where that keeps over half."""
    if len(title) <= TITLE_LIMIT:
        return title
    return word_boundary_head(title, TITLE_LIMIT - 1) + '…'


def _label(ref: TaskRef, project: str) -> str:
    """The bare task id for *project*'s own task, else the whole 'project:id' ref."""
    return ref.task_id if ref.project_id == project else f'{ref.project_id}:{ref.task_id}'


def _line_if(heading: str, items: Sequence[str]) -> Iterator[str]:
    if items:
        yield _line(heading, items)


def _line(heading: str, items: Sequence[str]) -> str:
    return f'- {heading}: {ITEM_JOIN.join(items)}'


def _trailing_lines(facts: LiveTaskFacts) -> Iterator[str]:
    if facts.ambiguous:
        yield f'- ambiguous, not looked up: {", ".join(facts.ambiguous)}'
    overflow: list[str] = []
    if facts.omitted_tasks:
        overflow.append(_counted(facts.omitted_tasks, 'more task', 'more tasks'))
    if facts.results_not_scanned:
        overflow.append(_counted(facts.results_not_scanned, 'result not scanned', 'results not scanned'))
    if overflow:
        yield f'- not shown: {"; ".join(overflow)}'
    if facts.unread:
        yield f'- could not be read for part of the recalled memory: {"; ".join(facts.unread)}'


def _counted(n: int, singular: str, plural: str) -> str:
    return f'{n} {singular if n == 1 else plural}'
