"""The registry rows of what economics.py judges: what each class cost and saved on each UTC day, and which
of its units had a recording that missed for a toolchain or host change.

A unit that missed on one host for one cause on two days counts on neither: what differs again after the
unit was recorded anew varies, as a listing others write to does, and did not change. Were it counted, a
class whose recordings never hold for such a reason would have every day left out, and never be judged.

Each function works on the connection of a transaction its caller opened (store.py).
"""
from __future__ import annotations

import sqlite3
from collections.abc import Iterable, Mapping
from datetime import date
from types import MappingProxyType
from typing import Final

from orchestrator.verify_cache.units.documents import TestUnitClass
from orchestrator.verify_cache.units.economics import ChangedMiss, ClassDay, Spent, first_day

SCHEMA: Final = """
CREATE TABLE IF NOT EXISTS test_unit_days (
    unit_class TEXT NOT NULL,
    day TEXT NOT NULL,
    cost_cpu_seconds REAL NOT NULL,
    saved_cpu_seconds REAL NOT NULL,
    recorded_units INTEGER NOT NULL,
    PRIMARY KEY (unit_class, day)
);
CREATE TABLE IF NOT EXISTS test_unit_changed_misses (
    unit_class TEXT NOT NULL,
    test_unit TEXT NOT NULL,
    host TEXT NOT NULL,
    cause TEXT NOT NULL,
    day TEXT NOT NULL,
    PRIMARY KEY (unit_class, test_unit, host, cause, day)
) WITHOUT ROWID;
"""


def add_to_day(
    conn: sqlite3.Connection, unit_class: TestUnitClass, today: date, spent: Spent, *, recorded_units: int,
    misses: Iterable[ChangedMiss],
) -> None:
    """Add what one verify *spent* on *unit_class*, and its *misses* for a change, to *today*, of a class
    with *recorded_units* now; a day keeps the most it had. Days before the window that ends *today* go."""
    conn.execute(
        'INSERT INTO test_unit_days (unit_class, day, cost_cpu_seconds, saved_cpu_seconds, recorded_units) '
        'VALUES (?, ?, ?, ?, ?) ON CONFLICT (unit_class, day) DO UPDATE SET '
        'cost_cpu_seconds = cost_cpu_seconds + excluded.cost_cpu_seconds, '
        'saved_cpu_seconds = saved_cpu_seconds + excluded.saved_cpu_seconds, '
        'recorded_units = MAX(recorded_units, excluded.recorded_units)',
        (unit_class.value, today.isoformat(), spent.cost_cpu_seconds, spent.saved_cpu_seconds, recorded_units),
    )
    conn.executemany(
        'INSERT OR IGNORE INTO test_unit_changed_misses (unit_class, test_unit, host, cause, day) VALUES (?, ?, ?, ?, ?)',
        [(unit_class.value, miss.test_unit, miss.host, miss.cause, today.isoformat()) for miss in misses],
    )
    for table in ('test_unit_days', 'test_unit_changed_misses'):
        conn.execute(f'DELETE FROM {table} WHERE day < ?', (first_day(today).isoformat(),))


def class_days(conn: sqlite3.Connection) -> Mapping[TestUnitClass, tuple[ClassDay, ...]]:
    """The days kept of each class that has any, in order."""
    # Counted here, since grouping by day in SQL sorts, and a class's misses are enough to sort on disk.
    changed: dict[tuple[str, str], set[str]] = {}
    for unit_class, test_unit, day in conn.execute(
        'SELECT unit_class, test_unit, MIN(day) FROM test_unit_changed_misses '
        'GROUP BY unit_class, test_unit, host, cause HAVING COUNT(*) = 1',
    ):
        changed.setdefault((unit_class, day), set()).add(test_unit)
    days: dict[TestUnitClass, list[ClassDay]] = {}
    for unit_class, day, cost, saved, recorded_units in conn.execute(
        'SELECT unit_class, day, cost_cpu_seconds, saved_cpu_seconds, recorded_units FROM test_unit_days '
        'ORDER BY unit_class, day',
    ):
        days.setdefault(TestUnitClass(unit_class), []).append(ClassDay(
            date.fromisoformat(day), cost, saved, len(changed.get((unit_class, day), ())), recorded_units))
    return MappingProxyType({unit_class: tuple(kept) for unit_class, kept in days.items()})
