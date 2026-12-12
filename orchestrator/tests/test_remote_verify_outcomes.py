"""Per-test outcomes of remote verify legs: produced on the runner host, recorded by the dispatcher.

Rows are read back only through orchestrator/src/orchestrator/verify_outcome_store.py's public queries.
"""

from __future__ import annotations

import dataclasses
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from orchestrator.config import OrchestratorConfig
from orchestrator.leg_outcomes import LegOutcomes
from orchestrator.leg_timings import JunitReportRef
from orchestrator.verify import VerifyResult
from orchestrator.verify_outcome_store import Outcome
from orchestrator.verify_runner import (
    MergeVerifySpec,
    UnscopedTypecheckSpec,
    run_merge_verify_on_worktree,
)

pytestmark = pytest.mark.medium

_MERGE_MODULE = 'orchestrator'
_MERGE_TEST_FILE = f'{_MERGE_MODULE}/tests/test_a.py'


def _merge_spec() -> MergeVerifySpec:
    return MergeVerifySpec(
        verify_commands=(), unscoped_typecheck=UnscopedTypecheckSpec(commands=()),
        task_files=None, verify_env={}, cold_timeout_secs=60.0,
    )


def _green(**fields: object) -> VerifyResult:
    return dataclasses.replace(
        VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='ok'), **fields,
    )


def _merge_worktree(tmp_path: Path) -> tuple[Path, Path]:
    worktree = tmp_path / 'merge-wt'
    (worktree / _MERGE_TEST_FILE).parent.mkdir(parents=True)
    (worktree / _MERGE_TEST_FILE).write_text('def test_passes():\n    pass\n', encoding='utf-8')
    report = tmp_path / 'report.orchestrator.xml'
    report.write_text(
        '<?xml version="1.0" encoding="utf-8"?><testsuites><testsuite name="pytest" tests="2">'
        '<testcase classname="tests.test_a" name="test_passes" time="0.01" />'
        '<testcase classname="tests.test_a" name="test_fails" time="0.2">'
        '<failure message="AssertionError: one is not two">trace</failure></testcase>'
        '</testsuite></testsuites>',
        encoding='utf-8',
    )
    return worktree, report


@pytest.mark.asyncio
async def test_a_runners_merge_verify_ships_its_legs_outcomes(tmp_path: Path) -> None:
    worktree, report = _merge_worktree(tmp_path)
    scoped = _green(junit_reports=(JunitReportRef(report, _MERGE_MODULE, None),))
    gate = MagicMock(broken=False, timed_out=False, failing_subprojects=[], timed_out_subprojects=[])

    result = await run_merge_verify_on_worktree(
        worktree, OrchestratorConfig(merge_verify_workspace=False, merge_verify_breadth='scoped'), _merge_spec(),
        run_scoped=AsyncMock(return_value=scoped), run_unscoped=AsyncMock(return_value=gate),
    )

    assert result.leg_outcomes is not None
    (leg,) = result.leg_outcomes
    assert isinstance(leg, LegOutcomes)
    assert (leg.leg, leg.segment) == (_MERGE_MODULE, None)
    assert leg.passed == ((f'{_MERGE_TEST_FILE}::test_passes', 0.01),)
    assert [(e.node_id, e.outcome, e.exc_type, e.message) for e in leg.non_passing] == [
        (f'{_MERGE_TEST_FILE}::test_fails', Outcome.FAIL, 'AssertionError', 'AssertionError: one is not two'),
    ]
