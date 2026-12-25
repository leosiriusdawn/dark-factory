"""A stateful in-process fused-memory double: it applies writes and can refuse a done write.

``TaskStoreMcpSession`` answers reads from a full task table but leaves writes
unapplied. ``AppliedWritesTaskStoreSession`` applies ``set_task_status`` and a
merge or replace ``update_task`` to that table, so a real ``Scheduler`` sees on
its next tick what the previous one wrote. A ``done`` write for a task named in
``refuse_done_for`` is answered with fused-memory's phantom-done refusal, the
payload ``tool_rejection.parse_rejection`` parses into a
``DoneGateRejection``; the row is left unchanged. An ``update_task`` for a task
named in ``refuse_metadata_for`` is answered with a structured validation
refusal and also leaves the row unchanged. ``update_task`` also enforces
fused-memory's passthrough-only write-authority floor via
``_write_authority_floor.py``. ``find_tasks_by_metadata`` answers a
presence lookup (no ``value``) from the same table, one page, with each row's
``matched_value`` when ``include_value`` is set.

``set_task_claimant`` is applied too: each of ``claimant_run_id`` and
``heartbeat_at`` present in the arguments is written to the row, a null one
clears it, and an omitted one is left untouched. ``get_task`` and ``get_tasks``
then answer with the lease, so a real ``Scheduler``'s dispatch gate and its
ground-truth read see it.

``before_reply`` maps a tool name to an async hook that runs with the call's
arguments before that tool is answered. It is the seam for something happening
during a read, such as a status change during ``Scheduler._confirm_claim``'s
``get_task`` re-read, or for holding a lease stamp back until a later moment.
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Iterable

from _scheduler_pass_scenario import TaskStoreMcpSession
from _write_authority_floor import write_authority_rejection

#: The lease fields ``set_task_claimant`` writes; each is applied only when sent.
_CLAIMANT_FIELDS = ('claimant_run_id', 'heartbeat_at')

ReplyHook = Callable[[dict], Awaitable[None]]


class AppliedWritesTaskStoreSession(TaskStoreMcpSession):
    def __init__(
        self,
        tasks: list[dict],
        *,
        refuse_done_for: Iterable[str] = (),
        refuse_metadata_for: Iterable[str] = (),
        external_statuses: dict[str, str] | None = None,
        before_reply: dict[str, ReplyHook] | None = None,
    ) -> None:
        super().__init__(tasks, external_statuses or {})
        self._refuse_done_for = frozenset(refuse_done_for)
        self._refuse_metadata_for = frozenset(refuse_metadata_for)
        self.before_reply: dict[str, ReplyHook] = dict(before_reply or {})

    def row(self, task_id: str) -> dict:
        return self._table[task_id]

    async def call_tool(self, name: str, arguments: dict, timeout: float = 30) -> dict:
        hook = self.before_reply.get(name)
        if hook is not None:
            await hook(arguments)
        if name == 'find_tasks_by_metadata' and name not in self.failing:
            self.calls.append((name, json.loads(json.dumps(arguments))))
            return self._metadata_matches(arguments)
        reply = await super().call_tool(name, arguments, timeout)
        if name in self.failing:
            return reply
        if name == 'set_task_status':
            return self._apply_status(arguments, reply)
        if name == 'update_task':
            return self._apply_metadata(arguments, reply)
        if name == 'set_task_claimant':
            return self._apply_claimant(arguments, reply)
        return reply

    def _apply_claimant(self, arguments: dict, reply: dict) -> dict:
        task_id = str(arguments['id'])
        sent = {field: arguments[field] for field in _CLAIMANT_FIELDS if field in arguments}
        self._table[task_id] = {**self._table[task_id], **sent}
        return reply

    def _metadata_matches(self, arguments: dict) -> dict:
        if 'value' in arguments:
            raise NotImplementedError('AppliedWritesTaskStoreSession: find_tasks_by_metadata by value')
        key, statuses = arguments['key'], arguments.get('statuses')
        rows = [
            {'task_id': task['id'], 'status': task['status'],
             **({'matched_value': task['metadata'][key]} if arguments.get('include_value') else {})}
            for task in self._table.values()
            if key in (task.get('metadata') or {}) and (statuses is None or task['status'] in statuses)
        ]
        return self._envelope(json.dumps({
            'results': rows, 'pagination': {'offset': 0, 'limit': len(rows), 'has_more': False},
        }))

    def _apply_status(self, arguments: dict, reply: dict) -> dict:
        task_id = str(arguments['id'])
        status = arguments['status']
        if status == 'done' and task_id in self._refuse_done_for:
            return self._envelope(json.dumps(self._phantom_done_refusal(task_id)))
        self.set_status(task_id, status)
        return reply

    def _phantom_done_refusal(self, task_id: str) -> dict:
        declared = list(self._table[task_id].get('metadata', {}).get('files', []))
        return {
            'success': False,
            'error': 'done_gate_missing_files',
            'task_id': task_id,
            'missing_files': declared,
            'files_checked': declared,
            'hint': 'Cannot mark task done: files listed in metadata.files do not exist.',
        }

    def _apply_metadata(self, arguments: dict, reply: dict) -> dict:
        task_id = str(arguments['id'])
        if task_id in self._refuse_metadata_for:
            return self._envelope(json.dumps({
                'success': False, 'error': 'ValidationError', 'error_type': 'ValidationError',
                'task_id': task_id, 'hint': 'metadata refused',
            }))
        incoming = arguments['metadata']
        patch = json.loads(incoming) if isinstance(incoming, str) else dict(incoming)
        mode = arguments.get('metadata_mode', 'merge')
        current = self._table[task_id].get('metadata') or {}
        rejection = write_authority_rejection(task_id, current, patch, mode)
        if rejection is not None:
            return self._envelope(json.dumps(rejection))
        if mode == 'merge':
            merged = {**current, **patch}
        elif mode == 'replace':
            merged = patch
        else:
            raise NotImplementedError(f'AppliedWritesTaskStoreSession: metadata_mode {mode!r}')
        self._table[task_id] = {**self._table[task_id], 'metadata': merged}
        return reply
