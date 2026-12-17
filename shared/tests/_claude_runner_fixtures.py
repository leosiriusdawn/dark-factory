"""Runner-output builders and the hook-error guard shared by the runner, result and loop suites.

Consumers import by bare module name (``conftest.py`` prepends ``shared/tests``
to ``sys.path``); the leading underscore keeps pytest from collecting this
module.  A suite that writes transcripts through an ``ObservedConfigDir``
re-exports ``no_swallowed_hook_errors`` so the autouse guard applies to it.
"""

from __future__ import annotations

import json

import pytest
from _transcript_fixtures import assert_no_hook_errors, take_hook_errors

from shared.cli_result import SubprocessResult

#: A successful ``claude --output-format json`` stdout.
CLAUDE_VALID_JSON_STDOUT = json.dumps({
    'result': 'ok',
    'subtype': 'success',
    'cost_usd': 0.01,
    'duration_ms': 100,
    'num_turns': 1,
    'session_id': 'sess-test',
})


def make_subprocess_result(stdout='', stderr='', returncode=0, duration_ms=100):
    return SubprocessResult(
        stdout=stdout, stderr=stderr,
        returncode=returncode, duration_ms=duration_ms,
    )


@pytest.fixture(autouse=True)
def no_swallowed_hook_errors():
    """Fail a test whose ObservedConfigDir hook raised (the locator swallows it)."""
    take_hook_errors()
    yield
    assert_no_hook_errors()
