"""Which resolve_issue replies carry ``late_resolution_captured`` (task 14140).

The agent-facing call contract,
``escalation/src/escalation/agent_tool_descriptions.py::RESOLVE_ISSUE_DESCRIPTION``,
tells an agent the key is on every resolve or dismiss reply and absent on park,
because park never closes the record. These tests hold the server to that line,
so an agent that indexes the key on a close reply cannot hit a KeyError, and an
agent reading a park reply is not told to expect it.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _resolve_issue_call import call_resolve_issue

from escalation.models import Escalation
from escalation.queue import EscalationQueue
from escalation.server import create_server

ESC_ID = 'esc-14140-1'


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    queue = EscalationQueue(tmp_path / 'esc')
    queue.submit(Escalation(
        id=ESC_ID,
        task_id='14140',
        agent_role='implementer',
        severity='blocking',
        category='design_concern',
        summary='a pending L0 blocker',
    ))
    return queue


@pytest.mark.asyncio
async def test_a_park_reply_does_not_carry_the_key(queue):
    server = create_server(queue, startup_sweep=False)

    result = await call_resolve_issue(
        server, escalation_id=ESC_ID, action='park', resolution='hold for a human',
        resolved_by='steward',
    )

    assert 'error' not in result, result
    assert 'late_resolution_captured' not in result, result
    assert 'granted_files_delivery' in result, result


@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['resume', 'close_only'])
async def test_a_resolve_or_dismiss_reply_carries_the_key(queue, action):
    server = create_server(queue, startup_sweep=False)

    result = await call_resolve_issue(
        server, escalation_id=ESC_ID, action=action, resolution='answered',
        resolved_by='steward',
    )

    assert 'error' not in result, result
    assert result['late_resolution_captured'] is False, result
