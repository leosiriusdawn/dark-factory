"""The plan-quality report excludes an architect cell whose child died before any model turn.

One cell is produced by the real architect producer through the hermetic harness, then read
back by ``build_plan_quality_report``: a launch failure is counted under its cause, never as
a candidate no-plan.
"""

from __future__ import annotations

import pytest
from _architect_eval_harness import run_architect_eval_hermetic
from _eval_refusal import codex_launch_failure

from orchestrator.evals.configs import EvalConfig
from orchestrator.evals.metrics import RoleUnderTest
from orchestrator.evals.plan_quality_report import build_plan_quality_report
from orchestrator.evals.results import ResultStore


@pytest.mark.asyncio
async def test_the_plan_quality_report_excludes_a_launch_failure(tmp_path):
    store = ResultStore(tmp_path)
    cfg = EvalConfig('architect-codex-high', 'codex', 'gpt-5', 'high', role=RoleUnderTest.ARCHITECT)
    await run_architect_eval_hermetic(
        cfg, produced_plan={}, arch_result=codex_launch_failure(), store=store,
    )

    report = build_plan_quality_report(store.load_all())

    assert report['cap_excluded'] == 1
    assert report['cap_excluded_by_cause'] == {'launch_failed': 1}
    (row,) = report['configs']
    assert row['no_plan'] == 0
    assert row['n'] == 0
