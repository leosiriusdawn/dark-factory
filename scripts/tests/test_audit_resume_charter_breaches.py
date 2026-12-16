"""Tests for scripts/audit_resume_charter_breaches.py (task 3992).

The fixtures are transcript record dicts shaped like the real corpus
(sampled from reify session 8e1094e4): a user record carries the prompt as a
string or as text blocks, an assistant record carries tool_use blocks, a later
user record carries the paired tool_result, and 'attachment' / 'last-prompt'
records repeat tool names and prompt text without being turns.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import pytest

import audit_resume_charter_breaches as arc
from shared.cli_invoke import CAP_HIT_RESUME_PROMPT

MERGE_REQUEST = 'mcp__escalation__merge_request'
SET_TASK_STATUS = 'mcp__fused-memory__set_task_status'

ROTATION_OPENING = (
    'You are running as an autonomous escalation watcher.\n'
    'Rotation limits (injected by supervisor):\n'
    '  ROTATION_ESCALATIONS=50\n'
    '  ROTATION_HOURS=4.0\n'
)


@dataclass(frozen=True)
class Transcript:
    """Builds one session's records; every turn record carries sessionId, cwd and timestamp."""

    session_id: str = '8e1094e4-0000-4000-8000-000000000001'
    cwd: str = '/home/leo/src/reify'
    day: str = '2026-08-02'

    def ts(self, minute: int) -> str:
        return f'{self.day}T03:{minute:02d}:00.000Z'

    def _turn(self, kind: str, minute: int, content: object) -> dict[str, Any]:
        role = 'assistant' if kind == 'assistant' else 'user'
        return {
            'type': kind,
            'sessionId': self.session_id,
            'cwd': self.cwd,
            'timestamp': self.ts(minute),
            'message': {'role': role, 'content': content},
        }

    def user(self, text: str, minute: int = 0, *, as_blocks: bool = False) -> dict[str, Any]:
        content: object = [{'type': 'text', 'text': text}] if as_blocks else text
        return self._turn('user', minute, content)

    def tool_use(
        self, tool_use_id: str, name: str, tool_input: Mapping[str, Any], minute: int = 1
    ) -> dict[str, Any]:
        block = {'type': 'tool_use', 'id': tool_use_id, 'name': name, 'input': dict(tool_input)}
        return self._turn('assistant', minute, [block])

    def assistant_text(self, text: str, minute: int = 1) -> dict[str, Any]:
        return self._turn('assistant', minute, [{'type': 'text', 'text': text}])

    def tool_result(
        self, tool_use_id: str, content: object, minute: int = 2, *, is_error: bool | None = None
    ) -> dict[str, Any]:
        block: dict[str, Any] = {'type': 'tool_result', 'tool_use_id': tool_use_id, 'content': content}
        if is_error is not None:
            block['is_error'] = is_error
        return self._turn('user', minute, [block])

    def attachment(self, names: list[str], minute: int = 0) -> dict[str, Any]:
        return {
            'type': 'attachment',
            'sessionId': self.session_id,
            'cwd': self.cwd,
            'timestamp': self.ts(minute),
            'attachment': {'type': 'deferred_tools_delta', 'addedNames': names},
        }

    def last_prompt(self, text: str) -> dict[str, Any]:
        return {'type': 'last-prompt', 'lastPrompt': text, 'sessionId': self.session_id}

    def rotation(self, *body: dict[str, Any]) -> list[dict[str, Any]]:
        return [self.attachment(['Read', 'Bash']), self.user(ROTATION_OPENING), *body]


T = Transcript()

MERGE_INPUT = {'task_id': '3732', 'branch': 'task/3732', 'project_root': '/home/leo/src/reify'}
STATUS_INPUT = {'id': '3732', 'status': 'done', 'project_root': '/home/leo/src/reify'}


def _scan(records: list[dict[str, Any]]) -> arc.RotationScan:
    scan = arc.scan_rotation(records)
    assert scan is not None
    return scan


def _phases(scan: arc.RotationScan) -> dict[str, arc.Phase]:
    return {call.tool_use_id: call.phase for call in scan.mutations}


# ─── Rotation identity and the resume boundary ──────────────────────────────


class TestRotationIdentity:
    def test_a_session_not_opened_by_the_rotation_prompt_is_not_a_rotation(self) -> None:
        records = [
            T.user('Implement task 3732 per the plan.'),
            T.tool_use('toolu_impl', MERGE_REQUEST, MERGE_INPUT),
        ]
        assert arc.scan_rotation(records) is None

    def test_the_rotation_text_later_in_a_session_does_not_make_it_a_rotation(self) -> None:
        records = [T.user('Summarise this log.'), T.user(ROTATION_OPENING, 3)]
        assert arc.scan_rotation(records) is None

    def test_an_empty_transcript_is_not_a_rotation(self) -> None:
        assert arc.scan_rotation([]) is None

    def test_the_opening_is_recognised_as_text_blocks_too(self) -> None:
        records = [T.user(ROTATION_OPENING, as_blocks=True)]
        assert arc.scan_rotation(records) is not None

    def test_session_id_and_cwd_come_from_the_records(self) -> None:
        other = Transcript(session_id='know-live-session', cwd='/home/leo/src/know-live')
        scan = _scan(other.rotation())
        assert (scan.session_id, scan.cwd) == ('know-live-session', '/home/leo/src/know-live')


class TestResumeBoundary:
    def test_a_rotation_that_never_resumed_has_only_pre_resume_calls(self) -> None:
        scan = _scan(T.rotation(
            T.tool_use('toolu_a', MERGE_REQUEST, MERGE_INPUT, 1),
            T.tool_use('toolu_b', SET_TASK_STATUS, STATUS_INPUT, 4),
        ))
        assert scan.resumed is False
        assert scan.first_resume_at is None
        assert _phases(scan) == {'toolu_a': arc.Phase.PRE_RESUME, 'toolu_b': arc.Phase.PRE_RESUME}

    @pytest.mark.parametrize('as_blocks', [False, True], ids=['string', 'text-blocks'])
    def test_calls_after_the_resume_prompt_are_post_resume(self, as_blocks: bool) -> None:
        scan = _scan(T.rotation(
            T.tool_use('toolu_pre', MERGE_REQUEST, MERGE_INPUT, 1),
            T.user(CAP_HIT_RESUME_PROMPT, 5, as_blocks=as_blocks),
            T.tool_use('toolu_post', SET_TASK_STATUS, STATUS_INPUT, 6),
        ))
        assert scan.resumed is True
        assert scan.first_resume_at == T.ts(5)
        assert _phases(scan) == {
            'toolu_pre': arc.Phase.PRE_RESUME,
            'toolu_post': arc.Phase.POST_RESUME,
        }

    def test_the_boundary_is_the_first_resume_prompt(self) -> None:
        scan = _scan(T.rotation(
            T.user(CAP_HIT_RESUME_PROMPT, 5),
            T.tool_use('toolu_post', MERGE_REQUEST, MERGE_INPUT, 6),
            T.user(CAP_HIT_RESUME_PROMPT, 9),
        ))
        assert scan.first_resume_at == T.ts(5)
        assert _phases(scan) == {'toolu_post': arc.Phase.POST_RESUME}

    @pytest.mark.parametrize(
        'echo',
        [
            T.last_prompt(CAP_HIT_RESUME_PROMPT),
            T.tool_result('toolu_earlier', CAP_HIT_RESUME_PROMPT, 2),
            T.assistant_text(CAP_HIT_RESUME_PROMPT, 2),
        ],
        ids=['last-prompt-record', 'tool-result-text', 'assistant-text'],
    )
    def test_an_echo_of_the_resume_text_that_is_not_a_user_prompt_moves_nothing(
        self, echo: dict[str, Any]
    ) -> None:
        scan = _scan(T.rotation(echo, T.tool_use('toolu_a', MERGE_REQUEST, MERGE_INPUT, 3)))
        assert scan.resumed is False
        assert _phases(scan) == {'toolu_a': arc.Phase.PRE_RESUME}

    def test_a_prompt_merely_containing_the_resume_text_is_not_the_boundary(self) -> None:
        scan = _scan(T.rotation(
            T.user(f'Earlier note: {CAP_HIT_RESUME_PROMPT}', 2),
            T.tool_use('toolu_a', MERGE_REQUEST, MERGE_INPUT, 3),
        ))
        assert scan.resumed is False
        assert _phases(scan) == {'toolu_a': arc.Phase.PRE_RESUME}
