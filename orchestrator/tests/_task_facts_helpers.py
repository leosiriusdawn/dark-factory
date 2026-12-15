"""Builders of fused-memory's C3 ``task_facts`` reply field, and the live
task status block's fixed wording, stated once for the orchestrator's tests.

A built field has the shape
``fused-memory/src/fused_memory/server/task_facts_reply.py::task_facts_field``
serialises (plans/live-task-facts-at-recall-prd.md C3). The wording is what
``orchestrator.agents.live_task_status.render_live_task_status`` prints for a
field read at :data:`TASK_FACTS_READ_AT`.
"""

from __future__ import annotations

from typing import Any

TASK_FACTS_READ_AT = '2026-11-13T15:04:05+00:00'

LIVE_LABEL = '**Live task status**'
"""The bold label both forms of the block open with."""

LIVE_HEADER = (
    f'{LIVE_LABEL} (read from the task store at 15:04Z; '
    'status words inside the memory text below are history)'
)
"""The block's first line for a field read at :data:`TASK_FACTS_READ_AT`."""

LIVE_UNAVAILABLE = f'{LIVE_LABEL} could not be read from the task store: '
"""The one-line form, up to the reason it ends with."""


def result_link(
    result_id: str = '1',
    *,
    binding: str = 'structural',
    relation: str | None = None,
    reading: str | None = None,
) -> dict[str, Any]:
    """One entry of a task's ``links``: how one result ties to it."""
    return {'result_id': result_id, 'binding': binding, 'relation': relation, 'reading': reading}


def _bound(ref: str, binding: str, links: list[dict[str, Any]] | None) -> dict[str, Any]:
    """An entry's binding part; with *links* None the 'links' key is absent, as an older server sends it."""
    if links is None:
        return {'ref': ref, 'binding': binding, 'result_ids': ['1']}
    return {
        'ref': ref, 'binding': binding,
        'result_ids': [link['result_id'] for link in links], 'links': links,
    }


def found_task(
    ref: str = 'dark_factory:3651',
    *,
    binding: str = 'structural',
    status: str = 'done',
    title: str | None = 'Short title',
    waits_on: tuple[tuple[str, str], ...] = (),
    finished: dict[str, str | None] | None = None,
    links: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """A task the store found; *ref* and each waited-on ref are ``'project:id'``."""
    return {
        **_bound(ref, binding, links),
        'lookup': 'found',
        'status': status,
        'title': title,
        'waits_on': [{'ref': waiting, 'status': state} for waiting, state in waits_on],
        'finished': finished,
    }


def no_such_task(
    ref: str, *, binding: str = 'structural', links: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {**_bound(ref, binding, links), 'lookup': 'no_such_task'}


def unchecked_task(
    ref: str, reason: str, *, binding: str = 'structural', links: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {**_bound(ref, binding, links), 'lookup': 'could_not_check', 'reason': reason}


def task_facts_field(
    *tasks: dict[str, Any],
    read_at: str = TASK_FACTS_READ_AT,
    ambiguous: tuple[str, ...] = (),
    omitted_tasks: int = 0,
    results_not_scanned: int = 0,
) -> dict[str, Any]:
    """One reply's ``task_facts`` field carrying *tasks* in order."""
    return {
        'read_at': read_at,
        'tasks': list(tasks),
        'ambiguous': list(ambiguous),
        'omitted_tasks': omitted_tasks,
        'results_not_scanned': results_not_scanned,
    }
