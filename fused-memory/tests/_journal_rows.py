"""Read back the write_ops rows a real WriteJournal recorded, by operation name."""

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
