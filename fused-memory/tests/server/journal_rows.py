"""The journalled ``search`` rows, read through WriteJournal's public query, with their JSON columns decoded."""

from __future__ import annotations

import json
from typing import Any

from fused_memory.services.write_journal import WriteJournal

_EVERY_ROW = 10_000


async def search_rows(journal: WriteJournal) -> list[dict[str, Any]]:
    """Every stored ``search`` row in write order, ``params`` and ``result_summary`` as dicts."""
    rows = await journal.get_stored_ops_since('', limit=_EVERY_ROW)
    return [
        {
            **row,
            'params': json.loads(row['params'] or '{}'),
            'result_summary': json.loads(row['result_summary'] or '{}'),
        }
        for row in rows
        if row['operation'] == 'search'
    ]
