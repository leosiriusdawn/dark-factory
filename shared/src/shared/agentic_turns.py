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

__all__ = ['SYNTHETIC_MODEL_SENTINEL', 'count_agentic_turns']

#: The CLI's ``message.model`` on records it synthesised itself (usage-limit
#: notices, "No response requested.") rather than received from a model.
SYNTHETIC_MODEL_SENTINEL = '<synthetic>'


def count_agentic_turns(
    records: Iterable[Mapping[str, object]],
    *,
    since: datetime,
) -> int | None:
    """Distinct API message ids among the non-synthetic assistant records from *since* on.

    An id already seen before *since* never counts. Returns None when any
    non-synthetic assistant record lacks a non-empty ``message.id`` or a
    tz-aware ISO ``timestamp``: an unknown count, never a guess.
    """
    if since.tzinfo is None:
        raise ValueError(f'count_agentic_turns: since must be timezone-aware, got {since}')
    before: set[str] = set()
    after: set[str] = set()
    for record in records:
        if record.get('type') != 'assistant':
            continue
        message = record.get('message')
        if not isinstance(message, Mapping):
            return None
        if message.get('model') == SYNTHETIC_MODEL_SENTINEL:
            continue
        message_id = message.get('id')
        stamped_at = _aware_timestamp(record.get('timestamp'))
        if not isinstance(message_id, str) or not message_id or stamped_at is None:
            return None
        (after if stamped_at >= since else before).add(message_id)
    return len(after - before)


def _aware_timestamp(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None
