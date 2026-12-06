"""The ``ensure_main_fix_task`` MCP tool: a steward's heal of a confirmed main break.

Task 8795.  The tool is a thin wrapper over ``Harness.ensure_main_fix_task``,
which routes through the orchestrator's MainFixTaskFiler (its behaviour is
pinned in orchestrator/tests/test_main_health_fix_owner.py).  Exercised
through the FastMCP tool registry, as test_clear_verify_host_quarantine.py does.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from _tool_calls import call_tool

from escalation.models import Escalation, MainFixTaskRefusal, VerifyFailure
from escalation.queue import EscalationQueue
from escalation.server import create_server

_FAILURE: VerifyFailure = {'category': 'test_failure', 'cause_hint': 'tests/x.py::test_y'}


class _FakeHarness:
    def __init__(self, answer: dict[str, Any]) -> None:
        self.answer = answer
        self.received: list[Escalation] = []

    async def ensure_main_fix_task(self, escalation: Escalation) -> dict[str, Any]:
        self.received.append(escalation)
        return self.answer


async def _call(server: Any, **kwargs: Any) -> dict[str, Any]:
    return await call_tool(server, 'ensure_main_fix_task', **kwargs)


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


def _seed(queue: EscalationQueue) -> str:
    return queue.submit(Escalation(
        id=queue.make_id('42'),
        task_id='42',
        agent_role='orchestrator',
        severity='blocking',
        category='post_merge_verify',
        summary='post-merge verify failed',
        detail='Post-merge verification failed: pytest failed',
        verify_failure=_FAILURE,
    ))


@pytest.mark.asyncio
async def test_the_tool_hands_the_record_to_the_orchestrator_and_returns_its_answer(queue):
    esc_id = _seed(queue)
    answer = {'ensured': True, 'task_id': '9000', 'filed': True, 'signature': 'sig'}
    harness = _FakeHarness(answer)

    result = await _call(create_server(queue, harness=harness), escalation_id=esc_id)

    assert result == answer
    [received] = harness.received
    assert received.id == esc_id
    assert received.verify_failure == _FAILURE


@pytest.mark.asyncio
async def test_an_unknown_escalation_is_refused_before_the_orchestrator(queue):
    harness = _FakeHarness({'ensured': True})

    result = await _call(create_server(queue, harness=harness), escalation_id='esc-404-1')

    assert result['ensured'] is False
    assert result['reason'] == MainFixTaskRefusal.UNKNOWN_ESCALATION.value
    assert 'esc-404-1' in result['detail']
    assert harness.received == []


@pytest.mark.asyncio
async def test_without_an_orchestrator_the_tool_files_nothing_and_says_why(queue):
    esc_id = _seed(queue)

    result = await _call(create_server(queue, harness=None), escalation_id=esc_id)

    assert result['ensured'] is False
    assert result['reason'] == MainFixTaskRefusal.NO_ORCHESTRATOR.value
    assert 'standalone' in result['detail']
