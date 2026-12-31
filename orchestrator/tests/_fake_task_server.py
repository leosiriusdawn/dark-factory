"""A fake fused-memory task server for tests: the task and ticket tools a filing lane command calls.

Serve it over a real loopback socket with ``fake.serve()`` (a
``shared.testing_mcp_stub.StubMcpServer`` whose tool handler is
:meth:`FakeTaskServer.handler`), so the code under test crosses the real MCP
client stack. Tasks and tickets live in memory; every tool call is recorded.
"""

from __future__ import annotations

import copy
import itertools
import threading
from collections import Counter
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from shared.testing_mcp_stub import StubMcpServer

__all__ = ['FILED_AT', 'FakeTaskServer']

FINDING_KEY = 'x_finding_key'
#: The instant every write has when the test gives the fake no clock.
FILED_AT = datetime(2026, 1, 1, tzinfo=UTC)
_DEFAULT_LIMIT = 50


@dataclass
class _Ticket:
    arguments: dict[str, Any]
    answers: list[dict[str, Any]]
    served: int = 0
    created_task_id: str | None = None


class FakeTaskServer:
    """Tasks ``{id: {id, status, title, description, priority, metadata, updatedAt}}`` and the tickets
    that create them. A task a submission created is in the store of the project_root it named, and
    no other project's calls see it; a seeded task is in every store unless seeded into one. As in the
    real store, every write of a task moves its updatedAt, to what *clock* says.

    Thread-safe: the stub answers each request on its own handler thread.
    """

    def __init__(self, clock: Callable[[], datetime] = lambda: FILED_AT) -> None:
        self.clock = clock
        self._lock = threading.Lock()
        self._tasks: dict[str, dict[str, Any]] = {}
        self._roots: dict[str, str | None] = {}
        self._created: list[str] = []
        self._tickets: dict[str, _Ticket] = {}
        self._scripts: dict[str, list[dict[str, Any]]] = {}
        self._refused_lookups: set[str] = set()
        self._claims_more_carriers = False
        self._refusals: Counter[str] = Counter()
        self._calls: list[tuple[str, dict[str, Any]]] = []
        self._answering = threading.Event()
        self._answering.set()
        self._holds_a_call = threading.Event()
        self._task_ids = itertools.count(1)
        self._ticket_ids = itertools.count(1)

    # --- test-side API --------------------------------------------------------

    def serve(self) -> StubMcpServer:
        return StubMcpServer(stateful=False, tools=self.handler)

    @contextmanager
    def holding(self) -> Iterator[threading.Event]:
        """Answer no call while entered, and every one held on leaving; the event yielded is set once a
        call is held."""
        self._holds_a_call.clear()
        self._answering.clear()
        try:
            yield self._holds_a_call
        finally:
            self._answering.set()

    def seed(
        self, status: str, metadata: Mapping[str, Any], title: str = 'seeded task', project_root: str | None = None,
        details: str | None = None,
    ) -> str:
        with self._lock:
            return self._add_task(
                {'status': status, 'title': title, 'description': '', 'priority': 'medium',
                 'metadata': copy.deepcopy(dict(metadata)),
                 **({} if details is None else {'details': details})}, project_root,
            )

    def set_status(self, task_id: str, status: str, at: datetime | None = None) -> None:
        with self._lock:
            self._tasks[task_id].update(status=status, updatedAt=_wire_time(self.clock() if at is None else at))

    def remove(self, task_id: str) -> None:
        with self._lock:
            del self._tasks[task_id]

    def script_next_ticket(self, finding_key: str, *answers: Mapping[str, Any]) -> None:
        """Script the resolve answers of the next submit_task carrying *finding_key*; the last repeats."""
        if not answers:
            raise ValueError(f'script at least one resolve answer for {finding_key!r}')
        with self._lock:
            self._scripts[finding_key] = [dict(answer) for answer in answers]

    def curate(self) -> tuple[str, ...]:
        """Create the task of every ticket whose last answer is a plain ``created``, as the curator does between
        two calls: it is in its store before anyone resolves the ticket. The ids of those tasks."""
        with self._lock:
            return tuple(
                self._task_created_by(ticket) for ticket in self._tickets.values()
                if ticket.answers[-1] == {'status': 'created'}
            )

    def refuse_lookup(self, finding_key: str) -> None:
        """Answer find_tasks_by_metadata for *finding_key* with a tool error."""
        with self._lock:
            self._refused_lookups.add(finding_key)

    def claim_more_carriers(self) -> None:
        """From now on, say every find_tasks_by_metadata reply has more, whatever it returned: paging never ends."""
        with self._lock:
            self._claims_more_carriers = True

    def refuse_next(self, tool: str) -> None:
        """Answer the next call of *tool* with a tool error; a second call refuses one more."""
        with self._lock:
            self._refusals[tool] += 1

    def task(self, task_id: str) -> dict[str, Any]:
        with self._lock:
            return copy.deepcopy(self._tasks[task_id])

    def created_tasks(self, project_root: str | None = None) -> tuple[dict[str, Any], ...]:
        """The tasks a resolved ticket created, in creation order; only those in *project_root*'s
        store when it is given."""
        with self._lock:
            return tuple(
                copy.deepcopy(self._tasks[task_id]) for task_id in self._created
                if project_root is None or self._roots[task_id] == project_root
            )

    def submitted_keys(self) -> tuple[str, ...]:
        """Every finding key carried by every submit_task call, in arrival order."""
        return tuple(
            key for arguments in self.calls('submit_task')
            for key in _keys_of(arguments.get('metadata', {}).get(FINDING_KEY))
        )

    def calls(self, name: str | None = None) -> tuple[dict[str, Any], ...]:
        """The arguments of each call of tool *name* (of every tool when None), in arrival order."""
        with self._lock:
            return tuple(
                copy.deepcopy(arguments) for called, arguments in self._calls
                if name is None or called == name
            )

    # --- served tools ---------------------------------------------------------

    def handler(self, name: str, arguments: Mapping[str, Any]) -> Mapping[str, Any]:
        tools: dict[str, Callable[[dict[str, Any]], dict[str, Any]]] = {
            'find_tasks_by_metadata': self._find_tasks_by_metadata,
            'submit_task': self._submit_task,
            'resolve_ticket': self._resolve_ticket,
            'get_task': self._get_task,
            'get_tasks': self._get_tasks,
            'update_task': self._update_task,
        }
        if not self._answering.is_set():
            self._holds_a_call.set()
            self._answering.wait()
        with self._lock:
            self._calls.append((name, copy.deepcopy(dict(arguments))))
            tool = tools.get(name)
            if tool is None:
                return {'error': f'the fake task server serves no tool {name!r}', 'error_type': 'ToolError'}
            if self._refusals[name]:
                self._refusals[name] -= 1
                return {'error': f'scripted refusal of {name}', 'error_type': 'ToolError'}
            return tool(copy.deepcopy(dict(arguments)))

    def _find_tasks_by_metadata(self, arguments: dict[str, Any]) -> dict[str, Any]:
        key = arguments['key']
        has_value = 'value' in arguments
        if has_value and arguments['value'] in self._refused_lookups:
            return {'error': f'scripted lookup refusal for {arguments["value"]!r}', 'error_type': 'ToolError'}
        statuses = arguments.get('statuses')
        limit = arguments.get('limit', _DEFAULT_LIMIT)
        offset = arguments.get('offset', 0)
        matching = [
            task for task in self._tasks.values()
            if self._in_store(task['id'], arguments) and key in task['metadata']
            and (not has_value or arguments['value'] in _keys_of(task['metadata'][key]))
            and (statuses is None or task['status'] in statuses)
        ]
        return {
            'results': [
                {'task_id': task['id'], 'title': task['title'], 'status': task['status'],
                 'priority': task['priority']}
                for task in matching[offset:offset + limit]
            ],
            'tasks_with_key': len(matching),
            'pagination': {
                'offset': offset, 'limit': limit,
                'has_more': self._claims_more_carriers or len(matching) > offset + limit,
            },
        }

    def _submit_task(self, arguments: dict[str, Any]) -> dict[str, Any]:
        ticket = f'tkt_{next(self._ticket_ids)}'
        keys = _keys_of(arguments.get('metadata', {}).get(FINDING_KEY))
        scripted = next((key for key in keys if key in self._scripts), None)
        answers = self._scripts.pop(scripted) if scripted is not None else [{'status': 'created'}]
        self._tickets[ticket] = _Ticket(arguments=arguments, answers=answers)
        return {'ticket': ticket, 'status': 'pending'}

    def _resolve_ticket(self, arguments: dict[str, Any]) -> dict[str, Any]:
        ticket_id = arguments['ticket']
        ticket = self._tickets.get(ticket_id)
        if ticket is None:
            return {'status': 'failed', 'reason': 'unknown_ticket', 'ticket': ticket_id}
        answer = dict(ticket.answers[min(ticket.served, len(ticket.answers) - 1)])
        ticket.served += 1
        if answer['status'] == 'created' and 'task_id' not in answer:
            answer['task_id'] = self._task_created_by(ticket)
        return {**answer, 'ticket': ticket_id}

    def _get_task(self, arguments: dict[str, Any]) -> dict[str, Any]:
        task = self._stored(arguments)
        if task is None:
            return {'error': f'task {arguments["id"]!r} not found', 'error_type': 'TaskNotFound'}
        return copy.deepcopy(task)

    def _get_tasks(self, arguments: dict[str, Any]) -> dict[str, Any]:
        """The rows of the asked ids the project's store holds, each cut to the asked fields and its id."""
        kept = {'id', *arguments['fields']}
        return {'tasks': [
            {name: value for name, value in self._tasks[task_id].items() if name in kept}
            for task_id in map(str, arguments['ids'])
            if task_id in self._tasks and self._in_store(task_id, arguments)
        ]}

    def _update_task(self, arguments: dict[str, Any]) -> dict[str, Any]:
        task = self._stored(arguments)
        if task is None:
            return {'error': f'task {arguments["id"]!r} not found', 'error_type': 'TaskNotFound'}
        if arguments.get('metadata_mode') != 'merge':
            return {
                'error': f'the fake serves only metadata_mode merge: {arguments.get("metadata_mode")!r}',
                'error_type': 'ToolError',
            }
        task['metadata'].update(arguments.get('metadata', {}))
        if 'details' in arguments:
            before = task.get('details') if arguments.get('text_mode', 'replace') == 'append' else None
            task['details'] = f'{before}\n\n{arguments["details"]}' if before else arguments['details']
        task['updatedAt'] = _wire_time(self.clock())
        return copy.deepcopy(task)

    # --- internals ------------------------------------------------------------

    def _in_store(self, task_id: str, arguments: Mapping[str, Any]) -> bool:
        return self._roots[task_id] in (None, arguments['project_root'])

    def _stored(self, arguments: Mapping[str, Any]) -> dict[str, Any] | None:
        task_id = str(arguments['id'])
        return self._tasks[task_id] if task_id in self._tasks and self._in_store(task_id, arguments) else None

    def _task_created_by(self, ticket: _Ticket) -> str:
        if ticket.created_task_id is None:
            submitted = ticket.arguments
            ticket.created_task_id = self._add_task({
                'status': 'pending',
                'title': submitted.get('title', ''),
                'description': submitted.get('description', ''),
                'priority': submitted.get('priority', 'medium'),
                'metadata': copy.deepcopy(submitted.get('metadata', {})),
                **({'details': submitted['details']} if 'details' in submitted else {}),
            }, submitted['project_root'])
            self._created.append(ticket.created_task_id)
        return ticket.created_task_id

    def _add_task(self, task: dict[str, Any], project_root: str | None) -> str:
        task_id = str(next(self._task_ids))
        self._tasks[task_id] = {'id': task_id, **task, 'updatedAt': _wire_time(self.clock())}
        self._roots[task_id] = project_root
        return task_id


def _wire_time(at: datetime) -> str:
    """*at* as the task store writes a row's time."""
    return at.astimezone(UTC).isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def _keys_of(value: object) -> tuple[str, ...]:
    if isinstance(value, str):
        return (value,)
    if isinstance(value, list):
        return tuple(item for item in value if isinstance(item, str))
    return ()
