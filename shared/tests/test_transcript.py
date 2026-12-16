"""The transcript leaf's contract (S20 γ): its locator, its content accessor, and its surface.

``shared.transcript`` holds the on-disk transcript readers and detectors that
``shared.cli_invoke`` used to carry.  The nesting rule they read records by has
one home, ``shared.transcript_fields.record_field``; ``content_blocks`` is the
public content accessor built on it, and this file pins its table (PRD B5).
``transcript_path`` is the public locator every reader goes through, and it
never raises.
"""

from __future__ import annotations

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
    read_transcript_records,
    transcript_exists,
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


class TestTranscriptPath:
    def test_finds_the_written_transcript(self, tmp_path: Path) -> None:
        written = write_transcript(tmp_path, 'sid-1', [{'type': 'user'}])
        assert transcript_path(tmp_path, 'sid-1') == written

    def test_none_when_no_file_exists(self, tmp_path: Path) -> None:
        write_transcript(tmp_path, 'other', [{'type': 'user'}])
        assert transcript_path(tmp_path, 'sid-1') is None

    def test_none_when_the_glob_raises(self, tmp_path: Path) -> None:
        write_transcript(tmp_path, 'sid-1', [{'type': 'user'}])
        take_hook_errors()
        unreadable = observed_config_dir(tmp_path, _raise_permission_error)
        assert transcript_path(unreadable, 'sid-1') is None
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
