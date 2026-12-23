"""Per-orchestrator merge-queue halt status, projected from the escalation probe.

Each orchestrator's escalation MCP owns its merge-queue halt state.
:func:`get_merge_halt_status` asks every escalation URL for
``get_merge_halt_status`` and returns ``{project_label: {wired, halted,
owner_esc_id, admission_halt, offline}}``, keyed by project label
(``dashboard/project_labels.py::ProjectLabels``). ``halted`` is true while
either halt holds new merges, the lane halt or the restart drain's admission
halt; ``admission_halt`` is that drain halt's ``{reason, holder, since_ts}``,
or None, including from an orchestrator on code that predates it (task 6451).

Isolation, budgets and logging belong to
``dashboard/src/dashboard/data/escalation_probe.py::probe_escalation_urls``.
"""

from __future__ import annotations

from typing import Any

import httpx

from dashboard.data.escalation_probe import probe_escalation_urls
from dashboard.data.mcp_fanout import FanoutFailureKind

DEFAULT_PER_CALL_TIMEOUT = 2.0


def project_halt_status(reply: object) -> dict[str, Any]:
    """The halt status a ``get_merge_halt_status`` reply carries; ValueError for a non-dict."""
    if not isinstance(reply, dict):
        raise ValueError(
            f'get_merge_halt_status replied with a {type(reply).__name__}, not an object',
        )
    return {
        'wired': bool(reply.get('wired', True)),
        'halted': bool(reply.get('halted', False)),
        'owner_esc_id': reply.get('owner_esc_id'),
        'admission_halt': reply.get('admission_halt'),
        'offline': False,
    }


def _offline_halt(kind: FanoutFailureKind, detail: str) -> dict[str, Any]:
    return {
        'wired': False, 'halted': False, 'offline': True,
        'failure': kind.value, 'error': detail,
    }


async def get_merge_halt_status(
    client: httpx.AsyncClient,
    escalation_urls: dict[str, str],
    *,
    per_call_timeout: float = DEFAULT_PER_CALL_TIMEOUT,
) -> dict[str, dict[str, Any]]:
    """Probe every escalation URL concurrently; return ``{label: status}``.

    A label that could not be read is ``{wired: False, halted: False, offline:
    True, failure, error}``, so the UI renders an Offline pill rather than a
    blank panel.
    """
    readings = await probe_escalation_urls(
        client, escalation_urls, 'get_merge_halt_status', {}, project_halt_status,
        per_call_timeout=per_call_timeout,
    )
    return {label: reading.value_or(_offline_halt) for label, reading in readings.items()}
