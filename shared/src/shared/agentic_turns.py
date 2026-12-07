"""The model round-trips one Claude CLI process made: the quantity ``--max-turns`` bounds.

Measured against Claude CLI 2.1.333. ``--max-turns`` bounds the query loop's
round-trip counter, one increment per model API call. The result's
``num_turns`` is a different counter: on a success it is 1 + the user messages
the loop yielded, and each tool result is one, so parallel tool calls push it
past the round-trips; on ``error_max_turns`` it is the round-trip counter at
the kill, max_turns + 1. In the transcript one API message spans several
assistant records sharing its ``message.id``. A resumed session appends to its
existing transcript, so records stamped before this process started (``since``)
belong to an earlier process and its cap.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from datetime import datetime

from shared.transcript_fields import SYNTHETIC_MODEL_SENTINEL, is_non_empty_str, record_field

__all__ = ['count_agentic_turns', 'describe_uncountable_record']


def count_agentic_turns(
    records: Iterable[Mapping[str, object]],
    *,
    since: datetime,
) -> int | None:
    """Distinct API message ids among the non-synthetic assistant records from *since* on.

    An id already seen before *since* never counts. Returns None when any
    non-synthetic assistant record lacks a non-empty message ``id`` or a
    tz-aware ISO ``timestamp``, even one stamped before *since*, whose message
    could continue past it: an unknown count, never a guess.
    :func:`describe_uncountable_record` names that record.
    """
    if since.tzinfo is None:
        raise ValueError(f'count_agentic_turns: since must be timezone-aware, got {since}')
    before: set[str] = set()
    after: set[str] = set()
    for record in records:
        if not _is_model_reply(record):
            continue
        stamp = _message_stamp(record)
        if stamp is None:
            return None
        message_id, stamped_at = stamp
        (after if stamped_at >= since else before).add(message_id)
    return len(after - before)


def describe_uncountable_record(records: Iterable[Mapping[str, object]]) -> str | None:
    """Say which record leaves :func:`count_agentic_turns` unknown, by position and key shape.

    None when every record is countable. Names keys, never values, so the
    description carries no transcript content.
    """
    for position, record in enumerate(records):
        if _is_model_reply(record) and _message_stamp(record) is None:
            message = record.get('message')
            message_shape = (
                sorted(map(str, message)) if isinstance(message, Mapping) else type(message).__name__
            )
            return (
                f'assistant record {position} has no message id or tz-aware timestamp '
                f'(keys {sorted(map(str, record))}, message {message_shape})'
            )
    return None


def _is_model_reply(record: Mapping[str, object]) -> bool:
    return (
        record.get('type') == 'assistant'
        and record_field(record, 'model', is_non_empty_str) != SYNTHETIC_MODEL_SENTINEL
    )


def _message_stamp(record: Mapping[str, object]) -> tuple[str, datetime] | None:
    message_id = record_field(record, 'id', is_non_empty_str)
    stamped_at = _aware_timestamp(record.get('timestamp'))
    if message_id is None or stamped_at is None:
        return None
    return message_id, stamped_at


def _aware_timestamp(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None
