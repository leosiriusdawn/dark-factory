"""Read-only access to the ``verify_admission_plan`` events in an orchestrator runs.db."""
from __future__ import annotations

from pathlib import Path
from typing import Any

import _checkout as _checkout
from shared.run_events import EventType
from shared.runs_read.events import events_of_types
from shared.runs_read.query import open_runs_db, run_query


def plan_rows(db_path: Path) -> list[tuple[str, dict[str, Any]]]:
    """Every ``verify_admission_plan`` event in *db_path* as ``(timestamp, payload)``, in write order.

    Read through shared.runs_read: the store is opened read-only and never created. A missing or
    unreadable store raises TaskDbUnreadable, a failed query sqlite3.Error, and a row no producer
    could have written MalformedEventRow."""
    conn = open_runs_db(db_path)
    try:
        rows = run_query(conn, events_of_types([EventType.verify_admission_plan]))
    finally:
        conn.close()
    return [(row.timestamp.isoformat(), dict(row.data)) for row in rows]
