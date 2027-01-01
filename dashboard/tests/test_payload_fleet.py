"""The payload fleet harness itself: it sets up what it needs, and fails on what it cannot answer."""

from __future__ import annotations

import os
import sys
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from _dashboard_helpers import HERMETIC_FUSED_MEMORY_URLS, enable_samplers
from _payload_fleet import (
    CENSUS,
    SMALL_CENSUS,
    TERMINAL_WINDOW_ROOT,
    FleetMcp,
    open_fleet_client,
)
from df_pytest_child_env import workspace_child_env
from shared.testing_own_time import run_on_own_time

import dashboard.app
from dashboard.config import DashboardConfig
from dashboard.payload_budgets import load_budget_table

_STANDALONE_OWN_TIME_BUDGET_SECS = 120.0

_STANDALONE_SCRIPT = """
from _payload_fleet import SMALL_CENSUS, open_fleet_client
from dashboard.payload_budgets import load_budget_table

(recon,) = [
    entry for entry in load_budget_table().endpoints if entry.path == '/api/v2/dashboard/recon'
]
with open_fleet_client(SMALL_CENSUS) as served:
    answer = served.get(recon)
    assert answer.status_code == 200, answer.text
"""
"""/recon reads ``config.reconciliation_db`` per request, so serving it also needs the isolation."""


@pytest.mark.medium
def test_a_standalone_script_is_served_and_leaves_the_ambient_stores_alone(tmp_path: Path) -> None:
    operator = tmp_path / 'operator'
    operator.mkdir()
    env = workspace_child_env({
        **os.environ,
        'PYTHONPATH': str(Path(__file__).parent),
        'DASHBOARD_PROJECT_ROOT': str(operator / 'root'),
        'RECONCILIATION_DATA_DIR': str(operator / 'reconciliation'),
        'QUEUE_DATA_DIR': str(operator / 'queue'),
        'DASHBOARD_SAMPLERS': 'on',
        'DASHBOARD_FUSED_MEMORY_URLS': ','.join(HERMETIC_FUSED_MEMORY_URLS),
    })

    ran = run_on_own_time(
        [sys.executable, '-c', _STANDALONE_SCRIPT],
        budget=_STANDALONE_OWN_TIME_BUDGET_SECS, env=env, cwd=operator,
    )

    assert ran.returncode == 0, ran.stderr
    assert sorted(operator.rglob('*')) == []


@pytest.mark.medium
def test_the_served_app_starts_no_sampler_whatever_the_environment_says(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    enable_samplers(monkeypatch)
    with open_fleet_client(SMALL_CENSUS):
        assert DashboardConfig.from_env().samplers_enabled is False


_FUSED_MEMORY_URL = 'http://fused-memory.invalid'
_STRANGER_URL = 'http://stranger.invalid'
_STRANGER_ROOT = {'project_root': '/roots/stranger'}
_HELD_ROOT = {'project_root': f'/roots/{TERMINAL_WINDOW_ROOT}'}


@pytest.mark.parametrize(
    ('url', 'tool', 'args', 'not_held'),
    [
        pytest.param(_FUSED_MEMORY_URL, 'get_tasks', _STRANGER_ROOT, 'stranger', id='root-of-a-task-read'),
        pytest.param(_FUSED_MEMORY_URL, 'list_tickets', _STRANGER_ROOT, 'stranger', id='root-of-any-other-read'),
        pytest.param(_STRANGER_URL, 'get_merge_queue', {}, 'stranger', id='orchestrator'),
        pytest.param(_STRANGER_URL, 'get_status', {}, 'stranger', id='fused-memory-server'),
        pytest.param(
            _STRANGER_URL, 'get_pending_escalations', {}, 'stranger',
            id='orchestrator-of-an-empty-answer',
        ),
        pytest.param(
            _STRANGER_URL, 'get_tasks', _HELD_ROOT, 'stranger', id='fused-memory-server-of-a-task-read',
        ),
        pytest.param(
            _STRANGER_URL, 'get_scheduler_state', _HELD_ROOT, 'stranger',
            id='fused-memory-server-of-a-root-read',
        ),
        pytest.param(_FUSED_MEMORY_URL, 'unanswered_tool', {}, 'unanswered_tool', id='tool'),
    ],
)
async def test_every_call_the_fleet_cannot_answer_raises_and_is_recorded(
    url: str, tool: str, args: dict[str, Any], not_held: str,
) -> None:
    mcp = FleetMcp(SMALL_CENSUS, {}, [_FUSED_MEMORY_URL], now=datetime.now(UTC))

    with pytest.raises((LookupError, AssertionError), match=not_held):
        await mcp(None, url, tool, args)

    (refusal,) = mcp.refused()
    assert tool in refusal


_ORCHESTRATOR_URL = 'http://orchestrator.invalid'


def _one_orchestrator_fleet() -> FleetMcp:
    return FleetMcp(
        SMALL_CENSUS, {TERMINAL_WINDOW_ROOT: f'{_ORCHESTRATOR_URL}/mcp'}, [_FUSED_MEMORY_URL],
        now=datetime.now(UTC),
    )


async def test_every_orchestrator_probe_times_out_while_the_switch_is_on_and_none_is_a_refusal() -> None:
    mcp = _one_orchestrator_fleet()

    with mcp.orchestrators_timing_out():
        for tool in (
            'get_task_runtime_state', 'get_pending_escalations', 'get_merge_queue', 'get_merge_halt_status',
        ):
            with pytest.raises(httpx.ReadTimeout):
                await mcp(None, _ORCHESTRATOR_URL, tool, {})
        assert await mcp(None, _FUSED_MEMORY_URL, 'get_scheduler_state', _HELD_ROOT)

    assert mcp.refused() == ()
    assert await mcp(None, _ORCHESTRATOR_URL, 'get_task_runtime_state', {})


async def test_an_address_the_fleet_does_not_run_is_still_refused_while_orchestrators_time_out() -> None:
    mcp = _one_orchestrator_fleet()

    with mcp.orchestrators_timing_out(), pytest.raises(LookupError, match='stranger'):
        await mcp(None, _STRANGER_URL, 'get_task_runtime_state', {})

    (refusal,) = mcp.refused()
    assert 'get_task_runtime_state' in refusal


@pytest.mark.medium
def test_an_unknown_root_a_route_swallows_still_fails_the_client(tmp_path: Path) -> None:
    (curator,) = [
        entry for entry in load_budget_table().endpoints
        if entry.path == '/api/v2/dashboard/curator'
    ]
    app = dashboard.app.app
    statuses: list[int] = []

    with (
        pytest.raises(AssertionError, match='list_tickets.*stranger'),
        open_fleet_client(SMALL_CENSUS) as served,
    ):
        app.state.config = replace(app.state.config, known_project_roots=[tmp_path / 'stranger'])
        statuses.append(served.get(curator).status_code)

    assert statuses == [200]


@pytest.mark.medium
def test_every_memory_eval_is_seeded_to_the_full_trend_window() -> None:
    (memory_evals,) = [
        entry for entry in load_budget_table().endpoints
        if entry.path == '/api/v2/dashboard/memory-evals'
    ]
    one_run_deeper = tuple(replace(shape, runs=shape.runs + 1) for shape in CENSUS.memory_evals)

    with open_fleet_client(replace(SMALL_CENSUS, memory_evals=one_run_deeper)) as served:
        evals = served.get(memory_evals).json()['MEMORY_EVALS']['evals']

    charted = {
        row['eval_id']: (row['run_count'], row['runs_on_disk'], row['truncated']) for row in evals
    }
    seeded = {shape.eval_id: (shape.runs, shape.runs + 1, True) for shape in CENSUS.memory_evals}
    assert {eval_id: charted.get(eval_id) for eval_id in seeded} == seeded, (
        "the census's memory-eval run depth no longer equals the reader's trend cap: "
        're-project the /memory-evals plateau and its budget'
    )
