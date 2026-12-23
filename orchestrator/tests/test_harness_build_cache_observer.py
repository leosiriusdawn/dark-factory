"""The harness binds its build-cache observer, with its queue, as the process observer.

``Harness._start_escalation_server`` late-binds the observer's escalation
queue, as it does the cold-fallback reporter's, and makes it the process-wide
observer both verify call sites reach through
``orchestrator/src/orchestrator/build_cache_observer.py::observe_verify``
(plans/canonical-build-path-shared-cache-prd.md C10, open question 9).
"""

from __future__ import annotations

import collections.abc
from pathlib import Path
from unittest.mock import patch

import pytest
from _build_cache_fakes import FALLBACK, observation_rows
from _escalation_server_capture import create_server_kwargs
from escalation.queue import EscalationQueue

from orchestrator.build_cache_observer import (
    DEGRADED_SENTINEL_PREFIX,
    BuildCacheObserver,
    VerifyOrigin,
    bind_process_observer,
    observe_verify,
    unbind_process_observer,
)
from orchestrator.fm_retry import FM_NULL_SENTINEL_URL
from orchestrator.harness import Harness

pytestmark = pytest.mark.medium

LAPTOP_TASK = VerifyOrigin(host='laptop', role='task', task_id='7', merge_commit=None)


@pytest.fixture(autouse=True)
def _no_process_observer() -> collections.abc.Iterator[None]:
    unbind_process_observer()
    yield
    unbind_process_observer()


def _build_harness(mock_orch_config) -> Harness:
    mock_orch_config.fused_memory.url = FM_NULL_SENTINEL_URL
    mock_orch_config.escalation.host = '127.0.0.1'
    mock_orch_config.escalation.port = 0
    with (
        patch('orchestrator.harness.McpLifecycle'),
        patch('orchestrator.harness.OverrideStore'),
        patch('orchestrator.harness.Scheduler'),
        patch('orchestrator.harness.BriefingAssembler'),
    ):
        harness = Harness(mock_orch_config)
    harness.review_checkpoint = None
    return harness


@pytest.mark.asyncio
async def test_a_verify_observed_after_startup_reaches_the_harness_queue_and_log(
    mock_orch_config, tmp_path: Path,
) -> None:
    harness = _build_harness(mock_orch_config)
    kwargs = await create_server_kwargs(harness)
    queue_dir = kwargs['store_identity'].queue_dir

    await observe_verify(FALLBACK, LAPTOP_TASK)
    await observe_verify(FALLBACK, LAPTOP_TASK)

    pending = EscalationQueue(queue_dir).get_by_task(f'{DEGRADED_SENTINEL_PREFIX}laptop', status='pending')
    assert [(e.level, e.category) for e in pending] == [(1, 'infra_issue')]
    assert [(row['host'], row['task_id']) for row in observation_rows(tmp_path)] == [('laptop', '7')] * 2


@pytest.mark.asyncio
async def test_stopping_the_escalation_server_unbinds_the_harness_observer(
    mock_orch_config, tmp_path: Path,
) -> None:
    harness = _build_harness(mock_orch_config)
    await create_server_kwargs(harness)

    await harness._stop_escalation_server()
    await observe_verify(FALLBACK, LAPTOP_TASK)

    assert observation_rows(tmp_path) == []


@pytest.mark.asyncio
async def test_stopping_the_escalation_server_leaves_a_later_binding_alone(
    mock_orch_config, tmp_path: Path,
) -> None:
    harness = _build_harness(mock_orch_config)
    await create_server_kwargs(harness)
    later = BuildCacheObserver(project_root=tmp_path / 'later', local_host='ws')
    bind_process_observer(later)

    await harness._stop_escalation_server()
    await observe_verify(FALLBACK, LAPTOP_TASK)

    assert [row['host'] for row in observation_rows(tmp_path / 'later')] == ['laptop']
