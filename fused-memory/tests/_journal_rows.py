"""Read back the write_ops rows, and the backend_ops rows under them, that a real WriteJournal recorded, by operation name."""

from __future__ import annotations

import json

from fused_memory.services.write_journal import WriteJournal


async def journal_rows(journal: WriteJournal, operation: str) -> list[dict]:
    """Every write_ops row named *operation*, oldest first, with params decoded."""
    rows = await journal.get_stored_ops_since('2000-01-01T00:00:00')
    return [
        {**row, 'params': json.loads(row['params'])}
        for row in rows
        if row['operation'] == operation
    ]


_UNCOMPARABLE_WRITE_COLUMNS = frozenset({'id', 'created_at'})
_UNCOMPARABLE_BACKEND_COLUMNS = frozenset({'id', 'write_op_id', 'created_at', 'duration_ms'})


async def comparable_journal_rows(journal: WriteJournal, operation: str) -> tuple[list[dict], list[dict]]:
    """The *operation* write_ops rows and the backend_ops rows under them, minus per-run columns."""
    write_rows = await journal_rows(journal, operation)
    backend_rows = [
        row
        for write_row in write_rows
        for row in await journal.get_backend_ops_for_write_op(write_row['id'])
    ]
    return (
        [{k: v for k, v in row.items() if k not in _UNCOMPARABLE_WRITE_COLUMNS} for row in write_rows],
        [{k: v for k, v in row.items() if k not in _UNCOMPARABLE_BACKEND_COLUMNS} for row in backend_rows],
    )
