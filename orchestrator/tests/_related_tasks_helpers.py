"""Reply builders for the three task-store reads a briefing makes (plans/fused-recall-relations-and-routes-prd.md C6).

Each builder returns the payload dict in the wire shape documented by
``fused-memory/src/fused_memory/server/tools.py::get_task_facts``,
``::search_tasks`` and ``::find_tasks_by_landed_files``, so a change on the
server side has one place to be copied into. :func:`as_text` is the reply
text an injected ``call_tool`` returns; ``_briefing_helpers.answering_by_tool``
puts a payload on the transport instead.
"""

from __future__ import annotations

import json
from typing import Any


def fact_entry(
    ref: str,
    *,
    lookup: str = 'found',
    status: str | None = 'done',
    title: str | None = 'Short title',
    reason: str | None = None,
) -> dict[str, Any]:
    """One ``get_task_facts`` entry; a found entry carries status, title, waits_on and finished."""
    entry: dict[str, Any] = {'ref': ref, 'lookup': lookup}
    if lookup == 'found':
        entry.update({'status': status, 'title': title, 'waits_on': [], 'finished': None})
    elif lookup == 'could_not_check':
        entry['reason'] = 'project not registered' if reason is None else reason
    return entry


def task_facts_reply(*entries: dict[str, Any], read_at: str = '2026-11-13T15:04:05+00:00') -> dict[str, Any]:
    return {'read_at': read_at, 'tasks': list(entries)}


def similar_hit(task_id: str | int, title: str, status: str | None, score: float = 0.8) -> dict[str, Any]:
    return {
        'task_id': str(task_id),
        'title': title,
        'description': f'Description of {title}.',
        'files_to_modify': [],
        'priority': 'medium',
        'updated_at': '2026-12-01T10:00:00.000Z',
        'score': score,
        'status': status,
    }


def similar_tasks_reply(*hits: dict[str, Any]) -> dict[str, Any]:
    return {'results': list(hits)}


def no_stored_vector_reply(task_id: str | int) -> dict[str, Any]:
    return {
        'error': f'task {task_id} has no stored vector',
        'error_type': 'NoStoredVector',
        'task_id': str(task_id),
    }


def degraded_search_reply(error: str) -> dict[str, Any]:
    return {
        'results': [],
        'degraded': True,
        'error': error,
        'error_type': 'EmbedderUnavailable',
        'billing_exhausted': None,
    }


def landed_task(
    task_id: str | int,
    title: str,
    commit: str,
    landed_at: str,
    matched_paths: list[str],
    score: float = 1.0,
) -> dict[str, Any]:
    return {
        'task_id': str(task_id),
        'title': title,
        'status': 'done',
        'commit': commit,
        'landed_at': landed_at,
        'matched_paths': list(matched_paths),
        'score': score,
    }


def landed_files_reply(
    *tasks: dict[str, Any],
    indexed_through: str | None = '2026-12-02T08:44:00+00:00',
    unindexed_merged_tasks: int = 0,
    omitted: int = 0,
) -> dict[str, Any]:
    return {
        'indexed_through': indexed_through,
        'unindexed_merged_tasks': unindexed_merged_tasks,
        'tasks': list(tasks),
        'omitted': omitted,
    }


def tool_error_reply(error: str, error_type: str) -> dict[str, Any]:
    """The ``{'error', 'error_type'}`` JSON a fused-memory tool answers with."""
    return {'error': error, 'error_type': error_type}


def as_text(payload: dict[str, Any]) -> str:
    """*payload* as the reply text an injected ``call_tool`` returns."""
    return json.dumps(payload)
