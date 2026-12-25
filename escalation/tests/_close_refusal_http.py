"""Live-HTTP drivers for the ``resolve_issue`` automated-seat close-refusal suites.

Each suite drives the same shape against conftest's ``serve_escalation_mcp``. It
seeds a record, has the auto-watcher mint an L2 over it, resolves one of the
two as some seat, then reads both back. Only the seeded record, the L2's wording and
the quoted resolution differ between suites, so those are parameters here.

``served_queue`` is a plain function rather than a fixture: a suite binds it with
``served = pytest.fixture(served_queue)``, which keeps the import used.
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any, Unpack

from _escalation_http import WATCHER_CAPABILITY, CapabilityKwargs, escalation_http_call

from escalation.models import Escalation
from escalation.queue import EscalationQueue

STALE = 'stale_task_scoped'


async def _every_task_done(_task_id: str) -> str | None:
    return 'done'


def served_queue(tmp_path: Path, serve_escalation_mcp: Any) -> tuple[str, EscalationQueue]:
    """The base URL of a served escalation MCP and the queue it serves.

    The server's task-status lookup reads every task done. Since task 9765 a
    ``stale_task_scoped`` close is authorised only by the task store's read
    (``escalation/src/escalation/authority.py::corroboration_refusal``), so without it
    every stale close here would be refused ``level_forbidden`` before the seat-close
    policy these suites pin is ever asked.
    """
    base_url, _port, queue = serve_escalation_mcp(
        tmp_path / 'escalations', task_status_lookup=_every_task_done,
    )
    return base_url, queue


async def promote_l2(
    base_url: str,
    members: Sequence[Escalation],
    *,
    category: str,
    root_cause: str,
    evidence: str,
    options: list[str],
    summary: str,
) -> str:
    """The id of the watcher's L2 of *category* holding *members*, filed under the first one's task."""
    result = await escalation_http_call(
        base_url, 'promote_to_l2', **WATCHER_CAPABILITY,
        task_id=members[0].task_id, agent_role='escalation-watcher-auto',
        member_ids=[member.id for member in members],
        root_cause=root_cause, evidence=evidence, options=options, summary=summary,
        category=category, severity='blocking',
    )
    assert result.get('status') == 'created', result
    return result['id']


async def resolve(
    base_url: str,
    escalation_id: str,
    *,
    resolution: str,
    action: str = 'close_only',
    **capability: Unpack[CapabilityKwargs],
) -> dict[str, Any]:
    """``resolve_issue`` on *escalation_id* as the seat *capability* names, classed ``benign``."""
    return await escalation_http_call(
        base_url, 'resolve_issue', **capability,
        escalation_id=escalation_id, action=action, resolution=resolution,
        resolution_class='benign',
    )


def level_and_status(queue: EscalationQueue, escalation_id: str) -> tuple[int, str]:
    """*escalation_id*'s level and status as the queue holds them now."""
    record = queue.get(escalation_id)
    assert record is not None, escalation_id
    return record.level, record.status
