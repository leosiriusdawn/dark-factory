"""An in-memory task store speaking the scheduler's ``dispatch_tool``/``submit_task`` seam.

The REAL ``orchestrator/src/orchestrator/chronic_flake.py::SchedulerChronicFlakeTaskClient``
runs over it, so a test drives a filer through its production adapter.  Its answers
mirror the fused-memory tools: ``find_tasks_by_metadata`` (equality, list membership or
presence, ``include_value``), ``get_task``, ``get_statuses``, ``update_task``
(``merge``/``additive``) and ``commit_planning``.
"""

from __future__ import annotations

import asyncio
import copy
import json
from collections.abc import Awaitable, Callable

from shared.mcp_envelope import McpErrorType
from shared.task_submit import SubmitFailed, SubmittedTask

from orchestrator.main_health_fix_owner import SIGNATURE_KEY


def _envelope(payload: dict) -> dict:
    return {'result': {'content': [{'type': 'text', 'text': json.dumps(payload)}]}}


def _holds(held: object, value: object) -> bool:
    """fused-memory's match: a scalar by equality, a list by membership."""
    if isinstance(held, list):
        return value in held
    return held == value


def additive_union(old: object, new: object) -> object:
    """fused-memory's ``additive`` write: lists union in order, dicts recurse, the old scalar wins."""
    if isinstance(old, list) and isinstance(new, list):
        return old + [item for item in new if item not in old]
    if isinstance(old, dict) and isinstance(new, dict):
        merged = dict(old)
        for key, value in new.items():
            merged[key] = additive_union(old[key], value) if key in old else copy.deepcopy(value)
        return merged
    return old


class FakeTaskStore:
    """An in-memory task store speaking the scheduler's dispatch_tool/submit_task seam."""

    def __init__(
        self, *, lookup_fails: bool = False, submit_fails: bool = False, commit_fails: bool = False,
        grant_fails: bool = False, update_fails: bool = False,
    ) -> None:
        self.tasks: dict[str, dict] = {}
        self.submits: list[dict] = []
        self.dispatched: list[str] = []
        self.lookups: list[str] = []
        self.failing_lookup_keys: set[str] = set()
        self.precedence_grants: list[tuple[str, str]] = []
        self.lookup_fails = lookup_fails
        self.submit_fails = submit_fails
        self.commit_fails = commit_fails
        self.grant_fails = grant_fails
        self.update_fails = update_fails
        self.combine_into: str | None = None
        self.before_next_lookup: Callable[[], Awaitable[None]] | None = None
        """Awaited once, before the next ``find_tasks_by_metadata`` answers: a rival's move."""

    def add(self, *, status: str, metadata: dict) -> str:
        task_id = str(9000 + len(self.tasks))
        self.tasks[task_id] = {'status': status, 'metadata': copy.deepcopy(metadata)}
        return task_id

    def set_status(self, task_id: str, status: str, **metadata: object) -> None:
        """Move *task_id* to *status*, stamping *metadata* (e.g. a ``done_provenance``)."""
        task = self.tasks[task_id]
        task['status'] = status
        task['metadata'].update(metadata)

    def open_owners(self, signature: str) -> list[str]:
        return [
            tid for tid, task in self.tasks.items()
            if task['metadata'].get(SIGNATURE_KEY) == signature
            and task['status'] not in ('done', 'cancelled')
        ]

    async def dispatch_tool(self, name: str, arguments: dict, *, timeout: float = 15) -> dict:
        await asyncio.sleep(0)
        self.dispatched.append(name)
        if name == 'find_tasks_by_metadata':
            if (rival := self.before_next_lookup) is not None:
                self.before_next_lookup = None
                await rival()
            return _envelope(self._find(arguments))
        if name == 'get_task':
            task = self.tasks.get(str(arguments['id']))
            if task is None:
                return _envelope({'error': 'no such task', 'error_type': McpErrorType.TASK_NOT_FOUND.value})
            return _envelope({'data': {'id': str(arguments['id']), **copy.deepcopy(task)}})
        if name == 'get_statuses':
            statuses = {
                tid: self.tasks[tid]['status'] for tid in map(str, arguments['ids'])
                if tid in self.tasks
            }
            return _envelope({
                'statuses': statuses,
                'pagination': {'has_more': False, 'returned': len(statuses), 'total': len(statuses)},
            })
        if name == 'update_task':
            return _envelope(self._update(arguments))
        if name == 'commit_planning':
            return _envelope(self._commit_planning(arguments))
        raise AssertionError(f'unexpected tool {name}')

    def _find(self, arguments: dict) -> dict:
        """``find_tasks_by_metadata``: no ``value`` is a presence lookup."""
        key = arguments['key']
        self.lookups.append(key)
        if self.lookup_fails or key in self.failing_lookup_keys:
            return {'error': 'store unavailable', 'error_type': 'BackendError'}
        rows = []
        for tid, task in sorted(self.tasks.items()):
            metadata = task['metadata']
            if task['status'] not in arguments['statuses'] or key not in metadata:
                continue
            if 'value' in arguments and not _holds(metadata[key], arguments['value']):
                continue
            row = {'task_id': int(tid), 'status': task['status']}
            if arguments.get('include_value'):
                row['matched_value'] = copy.deepcopy(metadata[key])
            rows.append(row)
        return {'results': rows, 'pagination': {'has_more': False}}

    def _update(self, arguments: dict) -> dict:
        """``update_task`` metadata: ``merge`` is shallow last-write-wins, ``additive`` a union."""
        if self.update_fails:
            return {'error': 'store unavailable', 'error_type': 'BackendError'}
        task = self.tasks[str(arguments['id'])]
        incoming = arguments['metadata']
        if arguments['metadata_mode'] == 'additive':
            task['metadata'] = additive_union(task['metadata'], incoming)
        else:
            task['metadata'] = {**task['metadata'], **copy.deepcopy(incoming)}
        return {'success': True, 'task_id': str(arguments['id'])}

    def _commit_planning(self, arguments: dict) -> dict:
        """Like fused-memory: only a planning hold (or none) is released."""
        if self.commit_fails:
            return {'error': 'timed out', 'error_type': 'TimeoutError'}
        for tid in arguments['task_ids'].split(','):
            task = self.tasks[tid]
            if task['metadata'].get('deferral', {'kind': 'planning'})['kind'] != 'planning':
                return {'error': 'not a planning hold', 'error_type': 'DeferralInvalid'}
            if task['status'] == 'deferred':
                task['status'] = arguments['target_status']
                task['metadata'].pop('deferral', None)
        return {'success': True}

    async def submit_task(self, arguments: dict, *, timeout: float = 30) -> SubmittedTask | SubmitFailed:
        await asyncio.sleep(0)
        self.submits.append(arguments)
        if self.submit_fails:
            return SubmitFailed('submit refused')
        if self.combine_into is not None:
            return SubmittedTask(self.combine_into, self.tasks[self.combine_into]['status'], combined=True)
        if arguments.get('planning_mode'):
            metadata = {**arguments['metadata'], 'deferral': {'kind': 'planning'}}
            return SubmittedTask(self.add(status='deferred', metadata=metadata), 'deferred')
        return SubmittedTask(self.add(status='pending', metadata=arguments['metadata']), 'pending')

    async def post_submit_tasks(self, arguments_list: list[dict]) -> None:
        for arguments in arguments_list:
            await self.submit_task(arguments)

    async def grant_main_health_fix_precedence(self, task_id: str) -> int | None:
        """Record ``(task_id, its status at the grant)``; the scheduler's override-store seam."""
        await asyncio.sleep(0)
        if self.grant_fails:
            raise RuntimeError('override store unavailable')
        self.precedence_grants.append((task_id, self.tasks[task_id]['status']))
        return len(self.precedence_grants)
