"""A task verify re-run after an infra-transient red is a retry verify (task 15449, A8.8 row 10).

``TaskWorkflow._run_scoped_verification_with_infra_retry`` re-runs the same tree with the same
attempt id after a returned infra-transient red or a raised ``VerifyInfraError``. That re-run
reaches its verify port with ``retry=True``, so a unit that failed and then passed on it is never
recorded or replayed. The first verify call passes no ``retry`` keyword at all, so a port that
does not take one still works. The verify double is handed through the ``task_verify`` port.
"""

from __future__ import annotations

import errno
from unittest.mock import AsyncMock, patch

import pytest
from _verify_infra_retry_helpers import infra_category_verify_result, make_infra_retry_workflow

from orchestrator.verify import VerifyInfraError, VerifyResult
from orchestrator.verify_categories import FailureCategory

pytestmark = pytest.mark.medium


def _passed() -> VerifyResult:
    return VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='ok')


async def _retry_keywords(*outcomes: VerifyResult | Exception) -> list[object]:
    """The ``retry`` keyword of each verify call a wrapper run made over *outcomes*, '-' for none."""
    verify = AsyncMock(side_effect=list(outcomes))
    wf = make_infra_retry_workflow(verify_infra_retry_max_attempts=3, task_verify=verify)
    with patch('asyncio.sleep', new_callable=AsyncMock):
        result = await wf._run_scoped_verification_with_infra_retry(verify_attempt=0)
    assert result is not None and result.passed, result
    return [awaited.kwargs.get('retry', '-') for awaited in verify.await_args_list]


@pytest.mark.asyncio
async def test_a_first_verify_that_passes_passes_no_retry_keyword() -> None:
    assert await _retry_keywords(_passed()) == ['-']


@pytest.mark.asyncio
async def test_the_rerun_after_a_returned_infra_transient_red_is_a_retry() -> None:
    red = infra_category_verify_result(category=FailureCategory.ENV_TRANSIENT, summary='verify env flaked')

    assert await _retry_keywords(red, _passed()) == ['-', True]


@pytest.mark.asyncio
async def test_the_rerun_after_a_raised_infra_error_is_a_retry() -> None:
    raised = VerifyInfraError(phase='test', errno=errno.ENOSPC)

    assert await _retry_keywords(raised, _passed()) == ['-', True]
