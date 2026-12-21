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

from _escalation_http import CapabilityKwargs, escalation_http_call

from escalation.models import Escalation
from escalation.queue import EscalationQueue

WATCHER_HEADERS: CapabilityKwargs = {'levels': '0,1', 'identity': 'orchestrator-escalation-watcher-auto'}
STALE = 'stale_task_scoped'


def served_queue(tmp_path: Path, serve_escalation_mcp: Any) -> tuple[str, EscalationQueue]:
    """The base URL of a served escalation MCP and the queue it serves."""
    base_url, _port, queue = serve_escalation_mcp(tmp_path / 'escalations')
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
        base_url, 'promote_to_l2', **WATCHER_HEADERS,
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
    **headers: Unpack[CapabilityKwargs],
) -> dict[str, Any]:
    """``resolve_issue`` on *escalation_id* as the seat *headers* name, classed ``benign``."""
    return await escalation_http_call(
        base_url, 'resolve_issue', **headers,
        escalation_id=escalation_id, action=action, resolution=resolution,
        resolution_class='benign',
    )


def level_and_status(queue: EscalationQueue, escalation_id: str) -> tuple[int, str]:
    """*escalation_id*'s level and status as the queue holds them now."""
    record = queue.get(escalation_id)
    assert record is not None, escalation_id
    return record.level, record.status
