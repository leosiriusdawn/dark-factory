"""Runner-output builders shared by the runner, result and loop suites.

Consumers import by bare module name (``conftest.py`` prepends ``shared/tests``
to ``sys.path``); the leading underscore keeps pytest from collecting this
module.
"""

from __future__ import annotations

import json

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
