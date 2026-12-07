"""The CLI spawn path stamps ``agentic_turns`` beside the CLI's own ``turns``.

``agentic_turns`` is the model round-trips THIS process made, counted from the
records it appended to the session transcript; ``turns`` is the CLI's
``num_turns``, verbatim. A real child stands in for the CLI: it appends its
records stamped with its own clock and prints a result envelope, so the
spawn-time boundary that separates an earlier process's records is exercised
for real.
"""

from __future__ import annotations

import json
import sys
import textwrap
import uuid
from pathlib import Path

import pytest

from shared.cli_invoke import (
    SubprocessResult,
    TranscriptWatch,
    parse_claude_output,
    run_cli_subprocess,
)

pytestmark = pytest.mark.medium

_CHILD = textwrap.dedent(
    """
    import json, sys
    from datetime import UTC, datetime
    from pathlib import Path

    transcript, session_id = Path(sys.argv[1]), sys.argv[2]

    def stamp():
        return datetime.now(UTC).isoformat(timespec='milliseconds').replace('+00:00', 'Z')

    def assistant(message_id, block):
        return {'type': 'assistant', 'timestamp': stamp(), 'message': {
            'id': message_id, 'model': 'claude-opus-5', 'role': 'assistant', 'content': [block]}}

    def tool_use(tool_id):
        return {'type': 'tool_use', 'id': tool_id, 'name': 'Bash', 'input': {'command': 'true'}}

    def tool_result(tool_id):
        return {'type': 'user', 'timestamp': stamp(), 'message': {'role': 'user', 'content': [
            {'type': 'tool_result', 'tool_use_id': tool_id, 'content': ''}]}}

    records = [
        assistant('msg_new_1', {'type': 'text', 'text': 'two in parallel'}),
        assistant('msg_new_1', tool_use('t1')),
        assistant('msg_new_1', tool_use('t2')),
        tool_result('t1'),
        tool_result('t2'),
        assistant('msg_new_2', tool_use('t3')),
        tool_result('t3'),
    ]
    with transcript.open('a', encoding='utf-8') as fh:
        for record in records:
            fh.write(json.dumps(record) + '\\n')
    print(json.dumps({
        'type': 'result', 'subtype': 'success', 'is_error': False, 'result': 'ok',
        'num_turns': 4, 'duration_ms': 10, 'session_id': session_id,
    }))
    """
)

_EARLIER_PROCESS_RECORDS = [
    {
        'type': 'assistant',
        'timestamp': '2026-01-05T09:00:00.000Z',
        'message': {'id': 'msg_old_1', 'model': 'claude-opus-5', 'content': []},
    },
    {
        'type': 'assistant',
        'timestamp': '2026-01-05T09:00:05.000Z',
        'message': {'id': 'msg_old_2', 'model': 'claude-opus-5', 'content': []},
    },
]

_VALID_ENVELOPE = json.dumps({'result': 'ok', 'subtype': 'success', 'num_turns': 1})


def _transcript_path(config_dir: Path, session_id: str) -> Path:
    project_dir = config_dir / 'projects' / 'p'
    project_dir.mkdir(parents=True, exist_ok=True)
    return project_dir / f'{session_id}.jsonl'


async def _run_child(tmp_path: Path, *, watch_session: bool) -> SubprocessResult:
    config_dir = tmp_path / 'cfg'
    sid = str(uuid.uuid4())
    transcript = _transcript_path(config_dir, sid)
    transcript.write_text(''.join(json.dumps(r) + '\n' for r in _EARLIER_PROCESS_RECORDS))
    script = tmp_path / 'fake_claude.py'
    script.write_text(_CHILD)
    return await run_cli_subprocess(
        [sys.executable, '-I', str(script), str(transcript), sid],
        cwd=tmp_path,
        env={},
        backend='claude',
        model='opus',
        timeout_seconds=60.0,
        transcript=TranscriptWatch(
            session_id=sid if watch_session else None, config_dir=config_dir
        ),
    )


class TestSpawnPathStampsAgenticTurns:
    async def test_counts_only_this_processs_round_trips(self, tmp_path):
        sub = await _run_child(tmp_path, watch_session=True)

        assert sub.returncode == 0, sub.stderr
        assert sub.agentic_turns == 2
        agent = parse_claude_output(sub)
        assert agent.agentic_turns == 2
        assert agent.turns == 4

    async def test_no_session_id_leaves_it_unknown(self, tmp_path):
        sub = await _run_child(tmp_path, watch_session=False)

        assert sub.returncode == 0, sub.stderr
        assert sub.agentic_turns is None


class TestParseClaudeOutputCarriesAgenticTurns:
    @pytest.mark.parametrize(
        'stdout,returncode,timed_out',
        [('', -15, True), ('not valid json', 1, False), (_VALID_ENVELOPE, 0, False)],
        ids=['empty_stdout', 'json_decode_error', 'normal_parse'],
    )
    def test_every_return_path_carries_it(self, stdout, returncode, timed_out):
        sub = SubprocessResult(
            stdout=stdout, stderr='', returncode=returncode, duration_ms=100,
            timed_out=timed_out, agentic_turns=7,
        )
        assert parse_claude_output(sub).agentic_turns == 7
