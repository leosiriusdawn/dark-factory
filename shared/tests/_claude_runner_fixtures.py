"""The canned ``claude --output-format json`` stdout the runner and result suites share.

Its consumers are ``test_claude_runner_watchdog.py`` and ``test_cli_result.py``.

Consumers import by bare module name (``conftest.py`` prepends ``shared/tests``
to ``sys.path``); the leading underscore keeps pytest from collecting this
module.
"""

from __future__ import annotations

import json

#: A successful ``claude --output-format json`` stdout.
CLAUDE_VALID_JSON_STDOUT = json.dumps({
    'result': 'ok',
    'subtype': 'success',
    'cost_usd': 0.01,
    'duration_ms': 100,
    'num_turns': 1,
    'session_id': 'sess-test',
})
