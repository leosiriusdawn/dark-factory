"""The payload fleet harness itself: it sets up what it needs, and fails on what it cannot answer."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest
from _dashboard_helpers import HERMETIC_FUSED_MEMORY_URLS, enable_samplers
from _payload_fleet import SMALL_CENSUS, open_fleet_client
from df_pytest_child_env import workspace_child_env
from shared.testing_own_time import run_on_own_time

from dashboard.config import DashboardConfig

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
