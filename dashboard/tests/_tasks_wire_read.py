"""Read a compact TASKS_SNAPSHOT entry the way data.js holds it once decoded.

``static/redux/tasks_wire.js::expandTasksSnapshot`` is the one production
decoder, but calling it spawns node, which makes a test ``large`` and takes it
off the merge gate (``docs/test-cost-classes.md``). The gate tests that read
served rows therefore use the Python reader here; ``test_tasks_wire.py`` holds
both readers to the same source rows.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def held_rows(entry: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The full rows DF_DATA holds for *entry*, an entry whose rows Datum holds a list."""
    return [{**entry['row_defaults'], **row} for row in entry['rows']['value']]
