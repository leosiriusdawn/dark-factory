"""Seed a ``runs.stage_reports`` column in a stored shape the typed writers
cannot express.

``ReconciliationJournal``'s writers take a typed ``ReconciliationRun`` and
encode it, so a legacy shape (a raw ``_error`` dict, ``_resume``, a stage dict
without ``stage``, an unknown key) can only reach the column the way it did in
production: as text already in the row. A test that needs one writes the
column itself, here, and then reads it back through the journal's decoder.
"""

from __future__ import annotations

import json
import sqlite3
from typing import Any


def write_stored_stage_reports(journal: Any, run_id: str, blob: dict[str, Any]) -> None:
    """Overwrite run *run_id*'s ``stage_reports`` column with ``json.dumps(blob)``.

    *journal* is an initialized ``ReconciliationJournal``; the write goes
    straight to its ``reconciliation.db`` file, bypassing every encoder.
    """
    conn = sqlite3.connect(journal.data_dir / 'reconciliation.db', timeout=5)
    try:
        conn.execute(
            'UPDATE runs SET stage_reports = ? WHERE id = ?', (json.dumps(blob), run_id),
        )
        conn.commit()
    finally:
        conn.close()
