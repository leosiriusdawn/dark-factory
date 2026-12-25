"""The ``task_facts`` field of a read or write tool's reply: plans/live-task-facts-at-recall-prd.md C3.

Also the get_task_facts reply, whose entries are the field's less their binding:
plans/fused-recall-relations-and-routes-prd.md C4.

A write reply carries the field only when it is unavailable or names a task or an ambiguous number.
"""

from __future__ import annotations

import logging
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import Any, NamedTuple

from fused_memory.middleware.recall_annotation import (
    BoundTask,
    ResultLink,
    TaskBindings,
    bind_tasks,
    relation_reading,
)
from fused_memory.middleware.task_facts import (
    NO_TASK_STORE,
    Lookup,
    TaskFacts,
    TaskFactsReader,
    TaskRef,
    read_task_facts,
)
from fused_memory.models.enums import SourceStore
from fused_memory.models.memory import MemoryResult
from fused_memory.utils.referent_resolution import parse_declaration
from fused_memory.utils.relation_reading import Reading

logger = logging.getLogger(__name__)

__all__ = [
    'MAX_TASK_FACTS_REFS',
    'entity_task_facts',
    'episode_task_facts',
    'node_task_facts',
    'parse_task_fact_refs',
    'task_facts_by_ref',
    'task_facts_entry',
    'task_facts_field',
    'written_task_facts',
]

MAX_TASK_FACTS_REFS = 100


def parse_task_fact_refs(ref_texts: Sequence[str | int], *, default_project_id: str) -> tuple[TaskRef, ...]:
    """The distinct refs *ref_texts* name, in order of first appearance; an int is a bare id.

    ValueError names every malformed text, or the bound when more than
    MAX_TASK_FACTS_REFS distinct refs are asked for.
    """
    refs: dict[TaskRef, None] = {}
    malformed: list[str] = []
    for text in ref_texts:
        try:
            refs[TaskRef.parse(str(text), default_project_id=default_project_id)] = None
        except ValueError as exc:
            malformed.append(str(exc))
    if malformed:
        raise ValueError('; '.join(malformed))
    if len(refs) > MAX_TASK_FACTS_REFS:
        raise ValueError(f'{len(refs)} distinct task refs asked for; at most {MAX_TASK_FACTS_REFS} are accepted')
    return tuple(refs)


async def task_facts_by_ref(
    refs: Sequence[TaskRef], *, reader: TaskFactsReader | None, known_projects: Mapping[str, str],
) -> dict[str, Any]:
    """One ``task_facts_entry`` per ref, in order, from one read."""
    read_at = datetime.now(UTC)
    facts = await read_task_facts(refs, reader=reader, known_projects=known_projects)
    return {
        'read_at': read_at.isoformat(timespec='seconds'),
        'tasks': [task_facts_entry(facts[ref]) for ref in refs],
    }


class SearchTaskFacts(NamedTuple):
    """A search reply's ``task_facts`` field, and how many of its links showed each relation reading."""

    field: dict[str, Any]
    readings: Counter[Reading]


async def task_facts_field(
    results: Sequence[MemoryResult],
    *,
    project_id: str,
    reader: TaskFactsReader | None,
    known_projects: Mapping[str, str],
    declared_links_unavailable: str | None = None,
) -> SearchTaskFacts:
    """The live facts of the tasks *results* are about or mention, as the C3 JSON value, with its reading counts.

    The field is ``{'unavailable': reason}``, counting no readings, when no
    task store is configured or the join itself faulted; never raises.
    *declared_links_unavailable* is why the results' declared links could not
    be read, reported at the top level.
    """
    return await _counted_field(
        lambda: results, project_id=project_id, reader=reader, known_projects=known_projects,
        declared_links_unavailable=declared_links_unavailable,
    )


async def entity_task_facts(
    reply: Mapping[str, Any],
    *,
    project_id: str,
    reader: TaskFactsReader | None,
    known_projects: Mapping[str, str],
) -> dict[str, Any]:
    """``task_facts_field`` over get_entity's nodes, then its edges; never raises."""
    return await _contained_field(
        lambda: _entity_reply_results(reply),
        project_id=project_id, reader=reader, known_projects=known_projects,
    )


async def node_task_facts(
    node: Mapping[str, Any],
    *,
    project_id: str,
    reader: TaskFactsReader | None,
    known_projects: Mapping[str, str],
) -> dict[str, Any]:
    """``task_facts_field`` over one looked-up graph node; never raises."""
    return await _contained_field(
        lambda: [_node_result(node)], project_id=project_id, reader=reader, known_projects=known_projects,
    )


async def episode_task_facts(
    episodes: Sequence[Mapping[str, Any]],
    *,
    project_id: str,
    reader: TaskFactsReader | None,
    known_projects: Mapping[str, str],
) -> dict[str, Any]:
    """``task_facts_field`` over get_episodes' episodes; never raises."""
    return await _contained_field(
        lambda: _episode_results(episodes),
        project_id=project_id, reader=reader, known_projects=known_projects,
    )


async def written_task_facts(
    content: str,
    *,
    written_ids: Sequence[str],
    declared: Any,
    metadata: Mapping[str, Any] | None,
    project_id: str,
    reader: TaskFactsReader | None,
    known_projects: Mapping[str, str],
) -> dict[str, Any] | None:
    """``task_facts_field`` over the text a write just stored, or None when it names nothing.

    Declared tasks and a completion record's task bind structural, tasks the
    text names bind mentioned; never raises.
    """
    field = await _contained_field(
        lambda: _written_results(
            content, written_ids=written_ids, declared=declared,
            metadata=metadata, project_id=project_id,
        ),
        project_id=project_id, reader=reader, known_projects=known_projects,
    )
    if 'unavailable' in field or field['tasks'] or field['ambiguous']:
        return field
    return None


async def _contained_field(
    results_of_reply: Callable[[], Sequence[MemoryResult]],
    *,
    project_id: str,
    reader: TaskFactsReader | None,
    known_projects: Mapping[str, str],
) -> dict[str, Any]:
    counted = await _counted_field(
        results_of_reply, project_id=project_id, reader=reader, known_projects=known_projects,
    )
    return counted.field


async def _counted_field(
    results_of_reply: Callable[[], Sequence[MemoryResult]],
    *,
    project_id: str,
    reader: TaskFactsReader | None,
    known_projects: Mapping[str, str],
    declared_links_unavailable: str | None = None,
) -> SearchTaskFacts:
    if reader is None:
        return SearchTaskFacts({'unavailable': NO_TASK_STORE}, Counter())
    try:
        bindings = bind_tasks(results_of_reply(), project_id=project_id, known_projects=known_projects)
        read_at = datetime.now(UTC)
        facts = await read_task_facts(
            [bound.ref for bound in bindings.tasks], reader=reader, known_projects=known_projects,
        )
        return SearchTaskFacts(
            _serialize(bindings, facts, read_at, declared_links_unavailable), _readings(bindings, facts),
        )
    except Exception as exc:
        logger.warning('task facts join failed', exc_info=True)
        return SearchTaskFacts({'unavailable': f'task facts join failed: {type(exc).__name__}: {exc}'}, Counter())


def _readings(bindings: TaskBindings, facts: Mapping[TaskRef, TaskFacts]) -> Counter[Reading]:
    readings = (relation_reading(link.relation, facts[bound.ref]) for bound in bindings.tasks for link in bound.links)
    return Counter(reading for reading in readings if reading is not None)


def _serialize(
    bindings: TaskBindings,
    facts: Mapping[TaskRef, TaskFacts],
    read_at: datetime,
    declared_links_unavailable: str | None,
) -> dict[str, Any]:
    field: dict[str, Any] = {
        'read_at': read_at.isoformat(timespec='seconds'),
        'tasks': [_task_entry(bound, facts[bound.ref]) for bound in bindings.tasks],
        'ambiguous': list(bindings.ambiguous),
        'omitted_tasks': bindings.omitted_tasks,
        'results_not_scanned': bindings.results_not_scanned,
    }
    if declared_links_unavailable is not None:
        field['declared_links_unavailable'] = declared_links_unavailable
    return field


def _task_entry(bound: BoundTask, fact: TaskFacts) -> dict[str, Any]:
    return {
        'ref': _ref(bound.ref),
        'binding': bound.binding.value,
        'result_ids': list(bound.result_ids),
        'links': [_link_entry(link, fact) for link in bound.links],
        **task_facts_entry(fact),
    }


def _link_entry(link: ResultLink, fact: TaskFacts) -> dict[str, Any]:
    reading = relation_reading(link.relation, fact)
    return {
        'result_id': link.result_id,
        'binding': link.binding.value,
        'relation': None if link.relation is None else link.relation.value,
        'reading': None if reading is None else reading.value,
    }


def task_facts_entry(fact: TaskFacts) -> dict[str, Any]:
    """One task's facts: ref and lookup, then the found fields or the could-not-check reason."""
    entry: dict[str, Any] = {'ref': _ref(fact.ref), 'lookup': fact.lookup.value}
    if fact.lookup is Lookup.FOUND:
        entry.update(
            status=fact.status,
            title=fact.title,
            waits_on=[{'ref': _ref(ref), 'status': status} for ref, status in fact.waits_on],
            finished=_finished(fact),
        )
    elif fact.lookup is Lookup.COULD_NOT_CHECK:
        entry['reason'] = fact.reason
    return entry


def _finished(fact: TaskFacts) -> dict[str, str | None] | None:
    if fact.finished_how is None and fact.finished_commit is None:
        return None
    return {'how': fact.finished_how, 'commit': fact.finished_commit}


def _ref(ref: TaskRef) -> str:
    return f'{ref.project_id}:{ref.task_id}'


def _node_result(node: Mapping[str, Any]) -> MemoryResult:
    """A looked-up graph node as a result whose entities name the node itself."""
    name = node.get('name')
    return MemoryResult(
        id=str(node.get('uuid') or ''),
        content=node.get('summary') or '',
        source_store=SourceStore.graphiti,
        entities=[name] if isinstance(name, str) and name else [],
    )


def _entity_reply_results(reply: Mapping[str, Any]) -> list[MemoryResult]:
    """get_entity's nodes, then its edges, as results."""
    return [
        *(_node_result(node) for node in reply.get('nodes', [])),
        *(
            MemoryResult(
                id=str(edge.get('uuid') or ''), content=edge.get('fact') or '',
                source_store=SourceStore.graphiti,
            )
            for edge in reply.get('edges', [])
        ),
    ]


def _written_results(
    content: str,
    *,
    written_ids: Sequence[str],
    declared: Any,
    metadata: Mapping[str, Any] | None,
    project_id: str,
) -> list[MemoryResult]:
    """One result per written id (one with id '' when the reply names none), declaring the declared task links.

    The join reads only id, content, metadata and declared links, so ``source_store`` is a placeholder.
    """
    declared_links = () if declared is None else parse_declaration(declared, group_id=project_id).task_links
    return [
        MemoryResult(
            id=written_id, content=content, source_store=SourceStore.mem0,
            metadata=dict(metadata or {}), declared_links=declared_links,
        )
        for written_id in (written_ids or [''])
    ]


def _episode_results(episodes: Sequence[Mapping[str, Any]]) -> list[MemoryResult]:
    """get_episodes' episodes as results."""
    return [
        MemoryResult(
            id=str(episode.get('uuid') or ''), content=episode.get('content') or '',
            source_store=SourceStore.graphiti,
        )
        for episode in episodes
    ]
