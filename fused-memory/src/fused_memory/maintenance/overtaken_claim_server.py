"""The overtaken-claim adjudicator's port onto the running server.

Contract: ``plans/fused-recall-relations-and-routes-prd.md`` C7. The job reads
note text, task facts, landed-task titles and a note's existing amendments
through the server's tools, and writes only through ``add_memory``, so the
server's write journal and authorisation apply. :class:`ClaimsServer` is that
port, over an injected ``link_heal_store.ToolCaller``.

A read that gets no usable answer raises ``StoreReadFailed``: unknown is never
absent. A write that does not land is an :class:`AmendmentReply` naming why.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import Any

from fused_memory.maintenance.link_heal_store import (
    LinkHealStore,
    LiveRecord,
    StoreReadFailed,
    ToolCaller,
)
from fused_memory.maintenance.overtaken_claim_candidates import SOURCE, SOURCE_KEY
from fused_memory.models.enums import MEM0_PRIMARY, MemoryCategory
from fused_memory.server.grouped_read import AMENDMENT_KIND, PARENT_ID_KEY
from fused_memory.utils.canonical_labels import Referent, parse_node_name

TASK_FACTS_TOOL = 'get_task_facts'
LANDED_FILES_TOOL = 'find_tasks_by_landed_files'
METADATA_LOOKUP_TOOL = 'get_memories_by_metadata'
ADD_TOOL = 'add_memory'

#: The most refs one ``get_task_facts`` call takes.
TASK_FACTS_CHUNK = 100
#: The most landed tasks one ``find_tasks_by_landed_files`` call returns.
LANDED_TASKS_LIMIT = 100
#: The most amendments one parent is read for; a longer list is no answer.
AMENDMENTS_LIMIT = 1000

KIND_KEY = 'kind'
#: The keys :meth:`ClaimsServer.add_amendment` stamps; a request cannot set them.
PORT_STAMPED_KEYS: frozenset[str] = frozenset({PARENT_ID_KEY, KIND_KEY, SOURCE_KEY})


class TaskLookup(StrEnum):
    FOUND = 'found'
    NO_SUCH_TASK = 'no_such_task'
    COULD_NOT_CHECK = 'could_not_check'


@dataclass(frozen=True)
class TaskFactsView:
    """The facts of one task the judge sees and the write path re-reads."""

    lookup: TaskLookup
    status: str | None
    title: str | None
    finished_how: str | None


@dataclass(frozen=True)
class ExistingAmendment:
    """An amendment the server already holds under a parent."""

    memory_id: str
    metadata: Mapping[str, Any]

    def __post_init__(self) -> None:
        object.__setattr__(self, 'metadata', MappingProxyType(dict(self.metadata)))


def _qualified_task(ref: str) -> Referent:
    referent = parse_node_name(ref)
    if referent is None or not referent.project_id:
        raise ValueError(f"an amendment's task ref must read 'project:id', got {ref!r}")
    return referent


@dataclass(frozen=True)
class AmendmentRequest:
    """One amendment to attach under *parent_id*, declaring its tasks and files with no relation."""

    parent_id: str
    text: str
    category: MemoryCategory
    agent_id: str
    metadata: Mapping[str, Any] = field(default_factory=dict)
    task_refs: tuple[str, ...] = ()
    file_paths: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.text.strip():
            raise ValueError(f'an amendment needs non-empty text, got {self.text!r}')
        if self.category not in MEM0_PRIMARY:
            notes = sorted(category.value for category in MEM0_PRIMARY)
            raise ValueError(
                f"an amendment's category must be a notes category {notes}, "
                f'got {self.category.value!r}',
            )
        if stamped := sorted(PORT_STAMPED_KEYS & set(self.metadata)):
            raise ValueError(f'an amendment request cannot set the port-stamped keys {stamped}')
        for ref in self.task_refs:
            _qualified_task(ref)
        object.__setattr__(self, 'metadata', MappingProxyType(dict(self.metadata)))

    def entities(self) -> list[dict[str, str]]:
        tasks = [
            {'kind': 'task', 'id': referent.number, 'project_id': referent.project_id}
            for referent in map(_qualified_task, self.task_refs)
        ]
        return [*tasks, *({'kind': 'file', 'path': path} for path in self.file_paths)]

    def stored_metadata(self) -> dict[str, Any]:
        return {
            **self.metadata,
            PARENT_ID_KEY: self.parent_id,
            KIND_KEY: AMENDMENT_KIND,
            SOURCE_KEY: SOURCE,
        }


@dataclass(frozen=True)
class AmendmentReply:
    """What one ``add_memory`` call came to; ``landed`` False is a failed write."""

    landed: bool
    memory_id: str | None = None
    error_type: str | None = None
    error: str | None = None


def _refs_subject(refs: Sequence[str]) -> str:
    return refs[0] if len(refs) == 1 else f'{refs[0]} and {len(refs) - 1} more refs'


def _task_facts_view(entry: Mapping[str, Any], tool: str) -> tuple[str, TaskFactsView]:
    ref, lookup = entry.get('ref'), entry.get('lookup')
    if not isinstance(ref, str) or lookup not in set(TaskLookup):
        raise StoreReadFailed(tool, str(ref), 'MalformedReply', f'entry {dict(entry)!r}')
    finished = entry.get('finished') or {}
    return ref, TaskFactsView(
        lookup=TaskLookup(lookup),
        status=entry.get('status'),
        title=entry.get('title'),
        finished_how=finished.get('how'),
    )


def _amendment_reply(reply: dict[str, Any] | None) -> AmendmentReply:
    if reply is None:
        return AmendmentReply(landed=False, error_type='NoReply', error='the server sent no tool reply')
    if reply.get('error_type'):
        return AmendmentReply(
            landed=False, error_type=str(reply['error_type']), error=str(reply.get('error', '')),
        )
    memory_ids = reply.get('memory_ids')
    if not isinstance(memory_ids, list) or not memory_ids or not isinstance(memory_ids[0], str):
        return AmendmentReply(landed=False, error_type='NoMemoryId', error=repr(reply)[:200])
    return AmendmentReply(landed=True, memory_id=memory_ids[0])


class ClaimsServer:
    """Reads and writes through the running server's tools only."""

    def __init__(self, call_tool: ToolCaller) -> None:
        self._call_tool = call_tool
        self._notes = LinkHealStore(call_tool)

    async def read_note(self, project_id: str, note_id: str) -> LiveRecord | None:
        """The note as ``get_memory_by_id`` returns it; ``None`` on a genuine miss."""
        return await self._notes.read(project_id, note_id)

    async def task_facts(self, refs: Sequence[str], project_id: str) -> dict[str, TaskFactsView]:
        """The facts of every ``project:id`` ref, keyed by the ref, in calls of at most 100."""
        distinct = list(dict.fromkeys(refs))
        facts: dict[str, TaskFactsView] = {}
        for start in range(0, len(distinct), TASK_FACTS_CHUNK):
            chunk = distinct[start:start + TASK_FACTS_CHUNK]
            reply = await self._ask(
                TASK_FACTS_TOOL, {'refs': chunk, 'project_id': project_id}, _refs_subject(chunk),
            )
            entries = reply.get('tasks')
            if not isinstance(entries, list):
                raise StoreReadFailed(TASK_FACTS_TOOL, _refs_subject(chunk), 'MalformedReply', 'no tasks list')
            facts.update(_task_facts_view(entry, TASK_FACTS_TOOL) for entry in entries)
        return facts

    async def landed_task_titles(
        self, project_root: str, path: str, *, since: datetime,
    ) -> tuple[str, ...]:
        """The titles of the tasks whose merges landed on *path* at or after *since*, best first."""
        reply = await self._ask(
            LANDED_FILES_TOOL,
            {
                'paths': [path], 'project_root': project_root,
                'since': since.isoformat(), 'limit': LANDED_TASKS_LIMIT,
            },
            path,
        )
        tasks = reply.get('tasks')
        if not isinstance(tasks, list):
            raise StoreReadFailed(LANDED_FILES_TOOL, path, 'MalformedReply', 'no tasks list')
        return tuple(task['title'] for task in tasks if isinstance(task.get('title'), str))

    async def amendments_of(self, project_id: str, parent_id: str) -> tuple[ExistingAmendment, ...]:
        """Every amendment the adjudicator attached under *parent_id*."""
        reply = await self._ask(
            METADATA_LOOKUP_TOOL,
            {
                'project_id': project_id,
                'filters': {PARENT_ID_KEY: parent_id, SOURCE_KEY: SOURCE},
                'limit': AMENDMENTS_LIMIT,
            },
            parent_id,
        )
        memories = reply.get('memories')
        if not isinstance(memories, list):
            raise StoreReadFailed(METADATA_LOOKUP_TOOL, parent_id, 'MalformedReply', 'no memories list')
        if reply.get('truncated'):
            raise StoreReadFailed(
                METADATA_LOOKUP_TOOL, parent_id, 'TruncatedReply',
                f'more than {AMENDMENTS_LIMIT} amendments; a partial list cannot dedupe',
            )
        return tuple(
            ExistingAmendment(memory_id=str(memory['id']), metadata=memory.get('metadata') or {})
            for memory in memories
        )

    async def add_amendment(self, project_id: str, request: AmendmentRequest) -> AmendmentReply:
        """Send *request* as exactly one ``add_memory`` call."""
        arguments = {
            'content': request.text,
            'project_id': project_id,
            'category': request.category.value,
            'agent_id': request.agent_id,
            'metadata': request.stored_metadata(),
            'entities': request.entities(),
        }
        try:
            reply = await self._call_tool(ADD_TOOL, arguments)
        except Exception as exc:  # a raised write is a failed write
            return AmendmentReply(landed=False, error_type=type(exc).__name__, error=str(exc))
        return _amendment_reply(reply)

    async def _ask(self, tool: str, arguments: dict[str, Any], subject: str) -> dict[str, Any]:
        try:
            reply = await self._call_tool(tool, arguments)
        except Exception as exc:  # unknown is not absent
            raise StoreReadFailed(tool, subject, type(exc).__name__, str(exc)) from exc
        if reply is None:
            raise StoreReadFailed(tool, subject, 'NoReply', 'the server sent no tool reply')
        if reply.get('error_type'):
            raise StoreReadFailed(tool, subject, str(reply['error_type']), str(reply.get('error', '')))
        return reply
