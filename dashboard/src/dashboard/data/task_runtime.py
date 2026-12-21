"""Per-task runtime state of every orchestrator, projected from the escalation probe.

Each orchestrator's escalation MCP owns the live runtime snapshot of its own
worktrees (loops/attempts/started/lane/phase/lane_state — see
``shared.task_runtime_state``). :func:`fetch_task_runtime` asks every escalation
URL for ``get_task_runtime_state`` and returns ``{project_label:
TaskRuntimeSnapshot}``, decoded through the SAME shared model the server
projects into.

A project that could not be read is ``TaskRuntimeSnapshot(offline=True,
offline_reason=...)``, and the reason names the fault domain (task 3517):

- ``'deadline_exceeded'`` — a client-side budget expired (a probe deadline,
  an httpx timeout, ``httpx.PoolTimeout`` included). It says nothing about the
  orchestrator: a starved dashboard event loop produces it too.
- ``'unreachable'`` — a transport failure, an HTTP error status or a malformed
  payload. The orchestrator is the fault domain.

Isolation, budgets, logging and the all-projects-hit-the-deadline starvation
WARNING belong to
``dashboard/src/dashboard/data/escalation_probe.py::probe_escalation_urls``.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Literal

import httpx
from shared.task_runtime_state import TaskRuntimeSnapshot

from dashboard.data.escalation_probe import probe_escalation_urls
from dashboard.data.mcp_fanout import FanoutFailureKind

# A healthy call measures 0.2-0.4s; widening this would hide the next
# event-loop starvation instead of reporting it.
DEFAULT_PER_CALL_TIMEOUT = 2.0

_OFFLINE_REASON: Mapping[FanoutFailureKind, Literal['unreachable', 'deadline_exceeded']] = {
    FanoutFailureKind.DEADLINE: 'deadline_exceeded',
    FanoutFailureKind.UNREACHABLE: 'unreachable',
    FanoutFailureKind.BAD_REPLY: 'unreachable',
}


def _offline_snapshot(kind: FanoutFailureKind, _detail: str) -> TaskRuntimeSnapshot:
    return TaskRuntimeSnapshot(offline=True, offline_reason=_OFFLINE_REASON[kind])


async def fetch_task_runtime(
    client: httpx.AsyncClient,
    escalation_urls: dict[str, str],
    *,
    per_call_timeout: float = DEFAULT_PER_CALL_TIMEOUT,
) -> dict[str, TaskRuntimeSnapshot]:
    """Probe every escalation URL concurrently; return ``{label: TaskRuntimeSnapshot}``.

    Labels match the keys used elsewhere in the dashboard
    (``dashboard/project_labels.py::ProjectLabels``). A failed project is
    ``offline`` with the reason the module docstring defines, so the caller
    renders an honest ``—`` rather than a fabricated zero.
    """
    readings = await probe_escalation_urls(
        client, escalation_urls, 'get_task_runtime_state', {},
        TaskRuntimeSnapshot.model_validate, per_call_timeout=per_call_timeout,
    )
    return {label: reading.value_or(_offline_snapshot) for label, reading in readings.items()}
