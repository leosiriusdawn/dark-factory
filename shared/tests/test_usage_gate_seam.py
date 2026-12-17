"""The canned probe stdouts in ``_usage_gate_seam`` yield the verdicts their docstrings claim.

The UsageGate suites choose a fake CLI's answer by the verdict it should
produce, so each claim is pinned here against
``shared.account_probe.probe_verdict``: a canned stdout that drifts fails
here, not inside a suite that relies on it. The fake CLI exits 0 after every
answer, so 0 is the exit code judged.
"""

from __future__ import annotations

import pytest
from _usage_gate_seam import BUDGET_ABORT, NOT_SERVED, SERVED, auth_rejected, cap_result

from shared.account_probe import ProbeFinding, probe_verdict
from shared.cli_invoke import parse_claude_cli_output

#: The exit code of ``shared.testing_fake_claude``'s fake after each answer.
_FAKE_CLI_EXIT = 0


@pytest.mark.parametrize(
    ('stdout', 'finding'),
    [
        pytest.param(SERVED, ProbeFinding.SERVED, id='SERVED'),
        pytest.param(BUDGET_ABORT, ProbeFinding.SERVED, id='BUDGET_ABORT'),
        pytest.param(NOT_SERVED, ProbeFinding.NOT_SERVED, id='NOT_SERVED'),
        pytest.param(
            cap_result("You've hit your usage limit · resets in 2h"), ProbeFinding.CAPPED,
            id='cap_result-cap',
        ),
        pytest.param(
            cap_result("You're close to your usage limit"), ProbeFinding.CAPPED,
            id='cap_result-near-cap',
        ),
        pytest.param(auth_rejected(), ProbeFinding.AUTH_REJECTED, id='auth_rejected-401'),
        pytest.param(auth_rejected(403), ProbeFinding.AUTH_REJECTED, id='auth_rejected-403'),
    ],
)
def test_each_canned_stdout_yields_the_verdict_it_claims(
    stdout: str, finding: ProbeFinding,
) -> None:
    result = parse_claude_cli_output(stdout=stdout, stderr='', returncode=_FAKE_CLI_EXIT)

    assert probe_verdict(_FAKE_CLI_EXIT, result).finding is finding
