"""The transcript leaf's contract (S20 γ): its locator, its content accessor, and its surface.

``shared.transcript`` holds the on-disk transcript readers and detectors that
``shared.cli_invoke`` used to carry.  The nesting rule they read records by has
one home, ``shared.transcript_fields.record_field``; ``content_blocks`` is the
public content accessor built on it, and this file pins its table (PRD B5).
``transcript_path`` is the public locator every reader goes through, and it
never raises.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

import pytest
from _transcript_fixtures import (
    assistant_record,
    bash_launch,
    bg_launch_result,
    observed_config_dir,
    take_hook_errors,
    write_transcript,
)

from shared.transcript import (
    content_blocks,
    count_transcript_turns,
    detect_ended_awaiting_background,
    detect_resumable_progress,
    detect_transcript_model_id,
    read_transcript_records,
    transcript_exists,
    transcript_model_id_for_session,
    transcript_path,
)

# ── B5: content_blocks ─────────────────────────────────────────────────────


class TestContentBlocks:
    """``content_blocks(record)``: the record's content-block list, or None."""

    def test_nested_list_is_returned_as_is(self) -> None:
        blocks = [{'type': 'tool_use', 'name': 'Bash'}]
        assert content_blocks({'message': {'content': blocks}}) is blocks

    def test_flat_list_is_returned_as_is(self) -> None:
        blocks = [{'type': 'tool_use', 'name': 'Bash'}]
        assert content_blocks({'content': blocks}) is blocks

    def test_nested_non_list_falls_back_to_a_flat_list(self) -> None:
        flat = [{'type': 'text', 'text': 'hi'}]
        assert content_blocks({'message': {'content': 'not-a-list'}, 'content': flat}) is flat

    def test_neither_is_none(self) -> None:
        assert content_blocks({'message': {'content': 'a'}, 'content': 'b'}) is None

    def test_nested_list_wins_over_a_flat_list(self) -> None:
        """Precedence matches the real CLI shape (message first)."""
        nested = [{'type': 'tool_use', 'name': 'A'}]
        flat = [{'type': 'tool_use', 'name': 'B'}]
        assert content_blocks({'message': {'content': nested}, 'content': flat}) is nested

    @pytest.mark.parametrize('record', [
        None,
        'not-a-dict',
        {},
        {'message': 'not-a-dict'},
        {'content': None},
        {'message': {'content': 'not-a-list'}},
        {'content': 'not-a-list'},
        {'message': {}, 'content': None},
    ])
    def test_malformed_records_are_none(self, record: object) -> None:
        assert content_blocks(record) is None

    def test_an_unrecognised_assistant_shape_is_resumable(self) -> None:
        """B5's last clause: content the accessor cannot read is ambiguous, so resume."""
        records = [{'type': 'assistant', 'message': {'content': 'not-a-list'}}]
        assert detect_resumable_progress(records) is True


class TestBackgroundDetectorReadsBothNestings:
    """The background detector reads result text through ``content_blocks`` too."""

    LOG = '/tmp/claude-1000/-w/sess/tasks/separate-output-file.output'

    @staticmethod
    def _flat(record: dict) -> dict:
        """*record* with its content moved from ``message.content`` to the top level."""
        flat = {k: v for k, v in record.items() if k != 'message'}
        flat['content'] = record['message']['content']
        return flat

    @pytest.mark.parametrize('nested', [True, False], ids=['nested', 'flat'])
    def test_the_log_path_in_a_launch_result_reaps(self, nested: bool) -> None:
        """Only the result TEXT names the log path (the structured id names
        another task), so the later ``tail`` reaps only if that text was read."""
        result = bg_launch_result(task_id='qq77other', log_path=self.LOG)
        records = [
            assistant_record([bash_launch(command='cargo test --all')]),
            result if nested else self._flat(result),
            assistant_record([
                {'type': 'tool_use', 'name': 'Bash', 'input': {'command': f'tail -50 {self.LOG}'}},
            ]),
        ]
        assert detect_ended_awaiting_background(records) is False


# ── transcript_path: the locator ───────────────────────────────────────────


def _raise_permission_error() -> None:
    """A lookup hook that fails as globbing a directory without read permission does."""
    raise PermissionError('denied')


def _locator_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage() for r in caplog.records
        if r.name == 'shared.transcript' and r.levelno >= logging.WARNING
    ]


class TestTranscriptPath:
    def test_finds_the_written_transcript(self, tmp_path: Path) -> None:
        written = write_transcript(tmp_path, 'sid-1', [{'type': 'user'}])
        assert transcript_path(tmp_path, 'sid-1') == written

    def test_none_when_no_file_exists(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        write_transcript(tmp_path, 'other', [{'type': 'user'}])
        with caplog.at_level(logging.WARNING, logger='shared.transcript'):
            assert transcript_path(tmp_path, 'sid-1') is None
        assert _locator_warnings(caplog) == []

    def test_none_when_the_glob_raises(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        write_transcript(tmp_path, 'sid-1', [{'type': 'user'}])
        take_hook_errors()
        unreadable = observed_config_dir(tmp_path, _raise_permission_error)
        with caplog.at_level(logging.WARNING, logger='shared.transcript'):
            assert transcript_path(unreadable, 'sid-1') is None
        (warning,) = _locator_warnings(caplog)
        for needle in ('sid-1', str(tmp_path), 'PermissionError', 'denied'):
            assert needle in warning
        errors = take_hook_errors()
        assert [type(e) for e in errors] == [PermissionError], (
            f'the locator must have reached the raising glob exactly once; got {errors!r}'
        )

    def test_readers_agree_with_the_locator(self, tmp_path: Path) -> None:
        write_transcript(tmp_path, 'sid-1', [assistant_record([]), {'type': 'user'}])
        assert transcript_exists(tmp_path, 'sid-1') is True
        assert read_transcript_records(tmp_path, 'sid-1') == [
            assistant_record([]), {'type': 'user'},
        ]
        assert count_transcript_turns(tmp_path, 'sid-1') == 1

    def test_readers_agree_when_there_is_no_transcript(self, tmp_path: Path) -> None:
        assert transcript_path(tmp_path, 'sid-1') is None
        assert transcript_exists(tmp_path, 'sid-1') is False
        assert read_transcript_records(tmp_path, 'sid-1') is None
        assert count_transcript_turns(tmp_path, 'sid-1') is None


# ── Transcript readers ────────────────────────────────────────────────────────


class TestCountTranscriptTurns:
    """Unit tests for count_transcript_turns(config_dir, session_id).

    The function reads a JSONL transcript file named <session_id>.jsonl under
    <config_dir>/projects/*/ and counts records with type=='assistant'.
    It is tolerant: truncated/unparseable lines are skipped (not None).
    None is returned only when the file cannot be located or the whole read
    raises catastrophically.
    """

    def _write_transcript(self, base: Path, session_id: str, lines: list[str]) -> Path:
        """Write a JSONL transcript under base/projects/<slug>/<session_id>.jsonl."""
        slug_dir = base / 'projects' / 'myproject'
        slug_dir.mkdir(parents=True, exist_ok=True)
        transcript = slug_dir / f'{session_id}.jsonl'
        transcript.write_text('\n'.join(lines) + '\n')
        return transcript

    def test_counts_assistant_records(self, tmp_path):
        """3 assistant records interleaved with user/system → returns 3."""
        sid = 'session-abc-001'
        lines = [
            json.dumps({'type': 'system', 'content': 'hello'}),
            json.dumps({'type': 'assistant', 'content': 'turn 1'}),
            json.dumps({'type': 'user', 'content': 'prompt 2'}),
            json.dumps({'type': 'assistant', 'content': 'turn 2'}),
            json.dumps({'type': 'user', 'content': 'prompt 3'}),
            json.dumps({'type': 'assistant', 'content': 'turn 3'}),
        ]
        self._write_transcript(tmp_path, sid, lines)
        result = count_transcript_turns(
            config_dir=tmp_path, session_id=sid
        )
        assert result == 3

    def test_truncated_final_line_skipped_tolerantly(self, tmp_path):
        """2 complete assistant records + truncated final line → returns 2 (not None)."""
        sid = 'session-abc-002'
        lines = [
            json.dumps({'type': 'assistant', 'content': 'turn 1'}),
            json.dumps({'type': 'user', 'content': 'prompt'}),
            json.dumps({'type': 'assistant', 'content': 'turn 2'}),
            '{"type": "assistant", "content": "trunc',  # truncated / unparseable
        ]
        self._write_transcript(tmp_path, sid, lines)
        result = count_transcript_turns(
            config_dir=tmp_path, session_id=sid
        )
        assert result == 2

    def test_absent_session_returns_none(self, tmp_path):
        """No matching transcript file for the session id → None."""
        sid = 'session-does-not-exist'
        # Create projects dir but no matching file
        (tmp_path / 'projects' / 'myproject').mkdir(parents=True, exist_ok=True)
        result = count_transcript_turns(
            config_dir=tmp_path, session_id=sid
        )
        assert result is None


class TestReadTranscriptRecords:
    """Unit tests for read_transcript_records(config_dir, session_id).

    The function reads a JSONL transcript file and returns ALL parsed records as
    a list of dicts, preserving order.  Tolerant: unparseable lines are skipped,
    not None.  None is returned only when the file cannot be located or the
    whole read raises.
    """

    def _write_transcript(self, base: Path, session_id: str, lines: list[str]) -> Path:
        slug_dir = base / 'projects' / 'myproject'
        slug_dir.mkdir(parents=True, exist_ok=True)
        transcript = slug_dir / f'{session_id}.jsonl'
        transcript.write_text('\n'.join(lines) + '\n')
        return transcript

    def test_returns_all_records_in_order(self, tmp_path):
        """4 well-formed records (mixed types) → list of 4 dicts in order."""
        sid = 'sess-read-001'
        records_in = [
            {'type': 'system', 'content': 'init'},
            {'type': 'user', 'content': 'prompt'},
            {'type': 'assistant', 'content': [{'type': 'tool_use', 'name': 'Bash', 'input': {}}]},
            {'type': 'tool', 'content': 'result'},
        ]
        lines = [json.dumps(r) for r in records_in]
        self._write_transcript(tmp_path, sid, lines)
        result = read_transcript_records(
            config_dir=tmp_path, session_id=sid
        )
        assert isinstance(result, list)
        assert len(result) == 4
        # Verify order and content
        for i, rec in enumerate(records_in):
            assert result[i] == rec

    def test_truncated_final_line_skipped(self, tmp_path):
        """Truncated final line skipped; complete records returned."""
        sid = 'sess-read-002'
        complete = [
            {'type': 'user', 'content': 'hi'},
            {'type': 'assistant', 'content': 'hello'},
        ]
        lines = [json.dumps(r) for r in complete]
        lines.append('{"type": "assistant", "content": "trunc')  # truncated
        self._write_transcript(tmp_path, sid, lines)
        result = read_transcript_records(
            config_dir=tmp_path, session_id=sid
        )
        assert result == complete

    def test_absent_file_returns_none(self, tmp_path):
        """No matching transcript file → None."""
        sid = 'sess-absent-xyz'
        (tmp_path / 'projects' / 'proj').mkdir(parents=True, exist_ok=True)
        result = read_transcript_records(
            config_dir=tmp_path, session_id=sid
        )
        assert result is None


# ── Exact model id from the transcript (task 4826) ──────────────────────────

class TestDetectTranscriptModelId:
    """``detect_transcript_model_id(records)`` — the pure model-id detector.

    Answers "which model actually served this run?" from already-parsed
    transcript records, so it is unit-testable with no filesystem and can be
    called from the normal-exit seam that has already read them.
    """

    def test_reads_the_nested_message_model(self):
        """The real CLI shape nests it under ``record['message']['model']``."""
        records = [
            {'type': 'user', 'message': {'role': 'user'}},
            {'type': 'assistant', 'message': {'model': 'claude-opus-5'}},
        ]
        assert detect_transcript_model_id(records) == 'claude-opus-5'

    def test_reads_the_flat_model(self):
        """A flat ``record['model']`` is accepted too, as for content blocks: both read through ``transcript_fields.record_field``."""
        records = [{'type': 'assistant', 'model': 'claude-sonnet-5'}]
        assert detect_transcript_model_id(records) == 'claude-sonnet-5'

    def test_nested_wins_over_flat(self):
        records = [
            {
                'type': 'assistant',
                'model': 'claude-sonnet-5',
                'message': {'model': 'claude-opus-5'},
            },
        ]
        assert detect_transcript_model_id(records) == 'claude-opus-5'

    def test_returns_the_last_of_several_differing_ids(self):
        """A run that fails over or is downgraded mid-flight ends on the model
        that actually produced the final output — that is the one to attribute."""
        records = [
            {'type': 'assistant', 'message': {'model': 'claude-opus-5'}},
            {'type': 'user', 'message': {'role': 'user'}},
            {'type': 'assistant', 'message': {'model': 'claude-sonnet-5'}},
        ]
        assert detect_transcript_model_id(records) == 'claude-sonnet-5'

    def test_skips_the_synthetic_sentinel(self):
        """``<synthetic>`` is not a model — the nearest real id is returned."""
        records = [
            {'type': 'assistant', 'message': {'model': 'claude-opus-5'}},
            {'type': 'assistant', 'message': {'model': '<synthetic>'}},
        ]
        assert detect_transcript_model_id(records) == 'claude-opus-5'

    def test_synthetic_only_returns_none(self):
        """The observed stub-transcript shape: no real id was ever served."""
        records = [
            {'type': 'assistant', 'message': {'model': '<synthetic>'}},
            {'type': 'assistant', 'message': {'model': '<synthetic>'}},
        ]
        assert detect_transcript_model_id(records) is None

    def test_empty_records_return_none(self):
        assert detect_transcript_model_id([]) is None

    def test_no_assistant_records_return_none(self):
        records = [
            {'type': 'user', 'message': {'model': 'claude-opus-5'}},
            {'type': 'system', 'model': 'claude-opus-5'},
        ]
        assert detect_transcript_model_id(records) is None

    def test_non_dict_record_is_skipped_not_raised(self):
        records = [
            'not a dict',
            None,
            42,
            {'type': 'assistant', 'message': {'model': 'claude-opus-5'}},
        ]
        assert detect_transcript_model_id(records) == 'claude-opus-5'

    def test_non_string_and_empty_values_are_skipped(self):
        records = [
            {'type': 'assistant', 'message': {'model': 'claude-opus-5'}},
            {'type': 'assistant', 'message': {'model': ''}},
            {'type': 'assistant', 'message': {'model': 123}},
            {'type': 'assistant', 'message': {'model': None}},
        ]
        assert detect_transcript_model_id(records) == 'claude-opus-5'

    def test_assistant_record_without_a_model_is_skipped(self):
        records = [
            {'type': 'assistant', 'message': {'model': 'claude-opus-5'}},
            {'type': 'assistant', 'message': {'role': 'assistant'}},
            {'type': 'assistant'},
        ]
        assert detect_transcript_model_id(records) == 'claude-opus-5'


class TestTranscriptModelIdForSession:
    """``transcript_model_id_for_session(config_dir, session_id)`` — the wrapper.

    Mirrors ``ended_awaiting_background_for_session``: delegate to
    ``read_transcript_records``, fail safe to None, never raise.
    """

    def _write_transcript(self, base: Path, session_id: str, lines: list[str]) -> Path:
        slug_dir = base / 'projects' / 'myproject'
        slug_dir.mkdir(parents=True, exist_ok=True)
        transcript = slug_dir / f'{session_id}.jsonl'
        transcript.write_text('\n'.join(lines) + '\n')
        return transcript

    def test_finds_the_id_on_disk(self, tmp_path):
        sid = 'sess-model-001'
        self._write_transcript(
            tmp_path,
            sid,
            [
                json.dumps({'type': 'system', 'content': 'init'}),
                json.dumps({'type': 'assistant', 'message': {'model': 'claude-opus-5'}}),
            ],
        )
        assert transcript_model_id_for_session(tmp_path, sid) == 'claude-opus-5'

    def test_absent_transcript_returns_none(self, tmp_path):
        (tmp_path / 'projects' / 'myproject').mkdir(parents=True, exist_ok=True)
        assert transcript_model_id_for_session(tmp_path, 'sess-absent') is None

    def test_truncated_trailing_line_is_tolerated(self, tmp_path):
        """A SIGKILL-truncated final line must not lose the id already recorded."""
        sid = 'sess-model-002'
        self._write_transcript(
            tmp_path,
            sid,
            [
                json.dumps({'type': 'assistant', 'message': {'model': 'claude-sonnet-5'}}),
                '{"type": "assistant", "message": {"model": "claude-op',  # truncated
            ],
        )
        assert transcript_model_id_for_session(tmp_path, sid) == 'claude-sonnet-5'

    def test_transcript_with_no_model_returns_none(self, tmp_path):
        sid = 'sess-model-003'
        self._write_transcript(
            tmp_path,
            sid,
            [json.dumps({'type': 'user', 'content': 'hi'})],
        )
        assert transcript_model_id_for_session(tmp_path, sid) is None
