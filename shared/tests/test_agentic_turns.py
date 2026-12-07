"""``count_agentic_turns`` — the model round-trips one Claude CLI process made.

That is the quantity ``--max-turns`` bounds, distinct from the CLI's own
``num_turns`` (1 + the tool results on a success) and from the number of
assistant records in the transcript (several per round-trip). Records here
mirror the on-disk transcript shape: one assistant record per content block,
the blocks of one API message sharing its ``message.id``.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from shared.agentic_turns import count_agentic_turns, describe_uncountable_record
from shared.transcript_fields import SYNTHETIC_MODEL_SENTINEL

SPAWNED_AT = datetime(2026, 12, 7, 12, 0, 0, tzinfo=UTC)


def _stamp(offset_secs: float) -> str:
    """An ISO timestamp *offset_secs* from SPAWNED_AT, in the CLI's Z-suffix form."""
    moment = SPAWNED_AT + timedelta(seconds=offset_secs)
    return moment.isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def _assistant(message_id: str | None, offset_secs: float | None, block: dict) -> dict:
    message: dict = {'model': 'claude-opus-5', 'role': 'assistant', 'content': [block]}
    if message_id is not None:
        message['id'] = message_id
    record: dict = {'type': 'assistant', 'message': message}
    if offset_secs is not None:
        record['timestamp'] = _stamp(offset_secs)
    return record


def _tool_use(tool_id: str) -> dict:
    return {'type': 'tool_use', 'id': tool_id, 'name': 'Bash', 'input': {'command': 'true'}}


def _tool_result(tool_id: str, offset_secs: float) -> dict:
    return {
        'type': 'user',
        'timestamp': _stamp(offset_secs),
        'message': {
            'role': 'user',
            'content': [{'type': 'tool_result', 'tool_use_id': tool_id, 'content': ''}],
        },
    }


def _synthetic(text: str) -> dict:
    return {
        'type': 'assistant',
        'message': {
            'model': SYNTHETIC_MODEL_SENTINEL,
            'role': 'assistant',
            'content': [{'type': 'text', 'text': text}],
        },
    }


class TestCountsDistinctApiMessages:
    def test_one_message_split_over_several_records_counts_once(self):
        records = [
            _assistant('msg_a', 1, {'type': 'thinking', 'thinking': 'plan'}),
            _assistant('msg_a', 1.1, {'type': 'text', 'text': 'running it'}),
            _assistant('msg_a', 1.2, _tool_use('toolu_1')),
        ]
        assert count_agentic_turns(records, since=SPAWNED_AT) == 1

    def test_parallel_tool_calls_do_not_inflate_the_count(self):
        """The measured shape: num_turns would be 6 (1 + five tool results);
        the round-trips --max-turns bounds are 3."""
        records = [
            _assistant('msg_1', 1, _tool_use('t1')),
            _tool_result('t1', 2),
            _assistant('msg_2', 3, _tool_use('t2')),
            _assistant('msg_2', 3.1, _tool_use('t3')),
            _assistant('msg_2', 3.2, _tool_use('t4')),
            _tool_result('t2', 4),
            _tool_result('t3', 4.1),
            _tool_result('t4', 4.2),
            _assistant('msg_3', 5, _tool_use('t5')),
            _tool_result('t5', 6),
        ]
        assert sum(1 for r in records if r['type'] == 'user') + 1 == 6
        assert count_agentic_turns(records, since=SPAWNED_AT) == 3

    def test_user_records_never_count(self):
        records = [_tool_result('t1', 1), _tool_result('t2', 2)]
        assert count_agentic_turns(records, since=SPAWNED_AT) == 0

    def test_synthetic_records_never_count(self):
        """CLI notices such as "No response requested." are not API calls, and
        carry neither an id nor a timestamp to judge them by."""
        records = [
            _assistant('msg_1', 1, {'type': 'text', 'text': 'hi'}),
            _synthetic('No response requested.'),
            _synthetic("You've hit your limit"),
        ]
        assert count_agentic_turns(records, since=SPAWNED_AT) == 1

    def test_empty_records_count_zero(self):
        assert count_agentic_turns([], since=SPAWNED_AT) == 0


class TestReadsBothTranscriptNestings:
    """The ``record_field`` rule every transcript reader shares: a flat
    ``record[key]`` stands in for ``record['message'][key]``."""

    def test_a_flat_record_counts_like_a_nested_one(self):
        records = [
            {'type': 'assistant', 'timestamp': _stamp(1), 'id': 'msg_1', 'model': 'claude-opus-5'},
            _assistant('msg_2', 2, {'type': 'text', 'text': 'nested'}),
        ]
        assert count_agentic_turns(records, since=SPAWNED_AT) == 2

    def test_a_flat_synthetic_record_never_counts(self):
        records = [{'type': 'assistant', 'model': SYNTHETIC_MODEL_SENTINEL, 'content': []}]
        assert count_agentic_turns(records, since=SPAWNED_AT) == 0


class TestOnlyThisProcessCounts:
    def test_records_before_since_belong_to_an_earlier_process(self):
        """A resumed session appends to its transcript; the cap is per process."""
        records = [
            _assistant('msg_old_1', -3600, _tool_use('t1')),
            _tool_result('t1', -3599),
            _assistant('msg_old_2', -3598, {'type': 'text', 'text': 'done'}),
            _assistant('msg_new', 1, {'type': 'text', 'text': 'resumed'}),
        ]
        assert count_agentic_turns(records, since=SPAWNED_AT) == 1

    def test_an_id_first_seen_before_since_never_counts(self):
        records = [
            _assistant('msg_old', -10, {'type': 'text', 'text': 'before'}),
            _assistant('msg_old', 1, {'type': 'text', 'text': 're-appended'}),
            _assistant('msg_new', 2, {'type': 'text', 'text': 'after'}),
        ]
        assert count_agentic_turns(records, since=SPAWNED_AT) == 1

    def test_a_record_stamped_exactly_at_since_counts(self):
        records = [_assistant('msg_1', 0, {'type': 'text', 'text': 'first'})]
        assert count_agentic_turns(records, since=SPAWNED_AT) == 1


class TestUnknownIsNoneNeverAGuess:
    def test_assistant_record_without_an_id(self):
        records = [
            _assistant('msg_1', 1, {'type': 'text', 'text': 'ok'}),
            _assistant(None, 2, {'type': 'text', 'text': 'no id'}),
        ]
        assert count_agentic_turns(records, since=SPAWNED_AT) is None

    def test_assistant_record_with_an_empty_id(self):
        records = [_assistant('', 1, {'type': 'text', 'text': 'empty id'})]
        assert count_agentic_turns(records, since=SPAWNED_AT) is None

    def test_assistant_record_without_a_timestamp(self):
        records = [_assistant('msg_1', None, {'type': 'text', 'text': 'no ts'})]
        assert count_agentic_turns(records, since=SPAWNED_AT) is None

    def test_assistant_record_with_an_unparseable_timestamp(self):
        record = _assistant('msg_1', 1, {'type': 'text', 'text': 'bad ts'})
        record['timestamp'] = 'yesterday-ish'
        assert count_agentic_turns([record], since=SPAWNED_AT) is None

    def test_assistant_record_with_a_naive_timestamp(self):
        record = _assistant('msg_1', 1, {'type': 'text', 'text': 'naive ts'})
        record['timestamp'] = '2026-12-07T12:00:01'
        assert count_agentic_turns([record], since=SPAWNED_AT) is None

    def test_assistant_record_whose_message_is_not_a_mapping(self):
        records = [{'type': 'assistant', 'timestamp': _stamp(1), 'message': 'oops'}]
        assert count_agentic_turns(records, since=SPAWNED_AT) is None

    def test_assistant_record_without_a_message(self):
        records = [{'type': 'assistant', 'timestamp': _stamp(1)}]
        assert count_agentic_turns(records, since=SPAWNED_AT) is None

    def test_an_id_less_record_before_since_still_leaves_it_unknown(self):
        """Its message could continue past *since*, so leaving it out could
        count that message as this process's: deliberately unknown."""
        records = [
            _assistant(None, -10, {'type': 'text', 'text': 'earlier process, no id'}),
            _assistant('msg_new', 1, {'type': 'text', 'text': 'this process'}),
        ]
        assert count_agentic_turns(records, since=SPAWNED_AT) is None


class TestDescribeUncountableRecord:
    def test_none_when_every_record_is_countable(self):
        records = [
            _assistant('msg_1', 1, _tool_use('t1')),
            _tool_result('t1', 2),
            _synthetic('No response requested.'),
        ]
        assert describe_uncountable_record(records) is None

    def test_names_the_records_position_and_keys_never_its_values(self):
        records = [
            _assistant('msg_1', 1, {'type': 'text', 'text': 'fine'}),
            _assistant(None, 2, {'type': 'text', 'text': 'SECRET-CONTENT'}),
        ]
        description = describe_uncountable_record(records)
        assert description is not None
        assert 'assistant record 1' in description
        assert "'content'" in description
        assert 'SECRET-CONTENT' not in description

    def test_names_a_message_that_is_not_a_mapping_by_its_type(self):
        records = [{'type': 'assistant', 'timestamp': _stamp(1), 'message': 'oops'}]
        description = describe_uncountable_record(records)
        assert description is not None
        assert 'message str' in description
        assert 'oops' not in description


class TestSinceMustBeTimezoneAware:
    def test_naive_since_is_rejected_naming_the_value(self):
        naive = datetime(2026, 12, 7, 12, 0, 0)
        with pytest.raises(ValueError, match=r'2026-12-07 12:00:00'):
            count_agentic_turns([], since=naive)
