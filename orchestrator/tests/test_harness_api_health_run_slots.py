"""The harness run loop gives the provider-health policy the size of the run-slot pool it builds (task 3327).

A 5xx-blocked workflow that defers its steward keeps its run slot, so
``orchestrator/src/orchestrator/api_health_policy.py::ApiHealthPolicy`` admits
at most one fewer deferral than the general pool has slots.  The pool's size
has one home, the run loop that builds ``RunSlots``.  This drives the real
``Harness.run`` over ``_run_loop_board.py`` and reads the bound through the
policy's own behaviour.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from _orch_helpers import wait_responsive
from _poll_responsive import poll_responsive
from _run_loop_board import build_board_harness, fleet_dir_env, plain, run_driven
from shared.api_health import Open
from shared.invocation_outcome import ServerError

from orchestrator.api_health_config import ApiHealthConfig
from orchestrator.api_health_policy import ApiHealthPolicy

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

_UNIT = 'orchestrator-api-health-run-slots-test.service'


@pytest.fixture(autouse=True)
def _fleet_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fleet_dir_env(monkeypatch, tmp_path, _UNIT)


async def _trip(policy: ApiHealthPolicy, thresholds: ApiHealthConfig) -> None:
    for i in range(thresholds.min_failures):
        await policy.report(
            ServerError(status=529),
            task_id=f't{i % thresholds.min_distinct_tasks}',
            account='max-a',
            role='implementer',
        )
    assert isinstance(policy.gate.state(), Open), f'premise: the storm trips; state={policy.gate.state()!r}'


async def test_the_run_loop_bounds_steward_deferrals_by_the_general_pool_it_builds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    h, board = build_board_harness(tmp_path, monkeypatch, general_slots=2, reserve=1, tasks=[plain('1')])
    policy = h.api_health
    await _trip(policy, h.config.api_health)
    assert await policy.wait_until_steward_allowed(529, task_id='early') is False, (
        'before the run loop builds its pool, no deferral is admitted'
    )

    async def drive() -> None:
        await board.until(lambda: board.started('1'), 'the run loop dispatches into its pool')
        first = asyncio.create_task(policy.wait_until_steward_allowed(529, task_id='a'))
        try:
            await poll_responsive(
                lambda: first.done() or 'a' in policy.deferring_task_ids(),
                label='one deferral fits a two-slot general pool',
            )
            assert not first.done()
            second = await wait_responsive(
                policy.wait_until_steward_allowed(529, task_id='b'),
                label='a second deferral would hold the last general slot',
            )
            assert second is False
        finally:
            first.cancel()
            await asyncio.gather(first, return_exceptions=True)

    await run_driven(h, board, drive)
