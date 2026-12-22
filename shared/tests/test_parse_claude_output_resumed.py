"""``parse_claude_output`` stamps whether the parsed process was a resume (task 3986).

A direct backend caller reads ``AgentResult.resumed`` off this result, so it
must say what the spawned argv did on every return path.
"""

from __future__ import annotations

import json

import pytest

from shared.cli_result import SubprocessResult, parse_claude_output

_STDOUTS = {
    'empty': '',
    'text': 'not json',
    'json': json.dumps({'subtype': 'success', 'result': 'ok', 'session_id': 's'}),
}


@pytest.mark.parametrize('stdout', _STDOUTS.values(), ids=_STDOUTS.keys())
@pytest.mark.parametrize('resumed', [True, False])
def test_result_says_whether_the_process_resumed(stdout: str, resumed: bool) -> None:
    raw = SubprocessResult(stdout=stdout, stderr='', returncode=0, duration_ms=1)

    assert parse_claude_output(raw, resumed=resumed).resumed is resumed
