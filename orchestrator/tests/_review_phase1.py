"""The one Phase 1 double for tests that drive a ``ReviewCheckpoint``: ``ReviewCheckpoint(..., phase1=phase1_runner())``."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock

from orchestrator.review_phase1 import Phase1Result
from orchestrator.review_pre_test import PreTestCommandResult
from orchestrator.verify import VerifyResult

PASSING_VERIFY = VerifyResult(
    passed=True, summary='OK', test_output='', lint_output='', type_output='',
)

RED_TEST = 'tests/a.py::test_b'
RED_VERIFY = VerifyResult(
    passed=False, summary='1 failed', test_output=f'FAILED {RED_TEST} - boom\n', lint_output='', type_output='',
    test_leg_failed=True,
)


def phase1_result(
    verify: VerifyResult = PASSING_VERIFY,
    *,
    commit: str = 'c' * 40,
    provisioned: bool = True,
    pre_test: tuple[PreTestCommandResult, ...] = (),
    log_dir: Path | None = None,
) -> Phase1Result:
    return Phase1Result(
        commit=commit, verify=verify, provisioned=provisioned, pre_test=pre_test, log_dir=log_dir,
    )


def phase1_runner(result: Phase1Result | None = None) -> AsyncMock:
    """A ``Phase1Runner`` returning *result*, by default a passing one."""
    return AsyncMock(return_value=phase1_result() if result is None else result)
