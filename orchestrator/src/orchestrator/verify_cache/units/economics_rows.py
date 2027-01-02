"""The registry rows of what economics.py judges: what each class cost and saved on each UTC day, and which
of its units had a recording that missed for a toolchain or host change.

A unit that missed on one host for one cause on two days of the week, the second time in a verify that began
after the first miss was admitted, counts on neither: what differs again after the unit was recorded anew
varies, as a listing others write to does, and did not change. Were it counted, a class whose recordings
never hold for such a reason would have every day left out, and never be judged. Verifies that were in
flight together and met one change on either side of midnight all lack the new recordings, and it counts
on both days.

Each function works on the connection of a transaction its caller opened (store.py).
"""
from __future__ import annotations

import sqlite3
from collections import Counter
from collections.abc import Iterable, Mapping
from datetime import date, datetime
from itertools import groupby
from types import MappingProxyType
from typing import Final

from orchestrator.verify_cache.units.documents import TestUnitClass
from orchestrator.verify_cache.units.economics import ChangedMiss, ClassDay, Spent, first_day
from orchestrator.verify_cache.units.state import day_of

SCHEMA: Final = """
CREATE TABLE IF NOT EXISTS test_unit_days (
    unit_class TEXT NOT NULL,
    day TEXT NOT NULL,
    cost_cpu_seconds REAL NOT NULL,
    saved_cpu_seconds REAL NOT NULL,
    tracer_cpu_unknown INTEGER NOT NULL,
    recorded_units INTEGER NOT NULL,
    PRIMARY KEY (unit_class, day)
);
CREATE TABLE IF NOT EXISTS test_unit_changed_misses (
    unit_class TEXT NOT NULL,
    test_unit TEXT NOT NULL,
    host TEXT NOT NULL,
    cause TEXT NOT NULL,
    day TEXT NOT NULL,
    first_admitted REAL NOT NULL,
    last_began REAL NOT NULL,
    PRIMARY KEY (unit_class, test_unit, host, cause, day)
) WITHOUT ROWID;
"""


def add_to_day(
    conn: sqlite3.Connection, unit_class: TestUnitClass, spent: Spent, *, recorded_units: int,
    misses: Iterable[ChangedMiss], began: datetime, admitted_at: datetime,
) -> None:
    """Add what one verify, which *began* then and was admitted at *admitted_at*, *spent* on *unit_class*,
    and its *misses* for a change, to the day of its admission, of a class with *recorded_units* now; a day
    keeps the most it had. Days before the window that ends with that day go."""
    today = day_of(admitted_at)
    conn.execute(
        'INSERT INTO test_unit_days '
        '(unit_class, day, cost_cpu_seconds, saved_cpu_seconds, tracer_cpu_unknown, recorded_units) '
        'VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (unit_class, day) DO UPDATE SET '
        'cost_cpu_seconds = cost_cpu_seconds + excluded.cost_cpu_seconds, '
        'saved_cpu_seconds = saved_cpu_seconds + excluded.saved_cpu_seconds, '
        'tracer_cpu_unknown = tracer_cpu_unknown + excluded.tracer_cpu_unknown, '
        'recorded_units = MAX(recorded_units, excluded.recorded_units)',
        (
            unit_class.value, today.isoformat(), spent.cost_cpu_seconds, spent.saved_cpu_seconds,
            spent.tracer_cpu_unknown, recorded_units,
        ),
    )
    conn.executemany(
        'INSERT INTO test_unit_changed_misses '
        '(unit_class, test_unit, host, cause, day, first_admitted, last_began) VALUES (?, ?, ?, ?, ?, ?, ?) '
        'ON CONFLICT (unit_class, test_unit, host, cause, day) DO UPDATE SET '
        'last_began = MAX(last_began, excluded.last_began)',
        [
            (unit_class.value, miss.test_unit, miss.host, miss.cause, today.isoformat(),
             admitted_at.timestamp(), began.timestamp())
            for miss in misses
        ],
    )
    for table in ('test_unit_days', 'test_unit_changed_misses'):
        conn.execute(f'DELETE FROM {table} WHERE day < ?', (first_day(today).isoformat(),))


def class_days(conn: sqlite3.Connection, today: date) -> Mapping[TestUnitClass, tuple[ClassDay, ...]]:
    """The days of each class that has any in the window that ends *today*, in order."""
    since = first_day(today).isoformat()
    changed = _changed_units(conn, since)
    days: dict[TestUnitClass, list[ClassDay]] = {}
    for unit_class, day, cost, saved, unknown, recorded_units in conn.execute(
        'SELECT unit_class, day, cost_cpu_seconds, saved_cpu_seconds, tracer_cpu_unknown, recorded_units '
        'FROM test_unit_days WHERE day >= ? ORDER BY unit_class, day', (since,),
    ):
        days.setdefault(TestUnitClass(unit_class), []).append(ClassDay(
            date.fromisoformat(day), cost, saved, unknown, changed[unit_class, day], recorded_units))
    return MappingProxyType({unit_class: tuple(kept) for unit_class, kept in days.items()})


def _changed_units(conn: sqlite3.Connection, since: str) -> Counter[tuple[str, str]]:
    """How many units of each class missed for a change on each day from *since* on."""
    # Read in the order of the primary key and grouped here: a class's misses are enough to sort on disk.
    rows = conn.execute(
        'SELECT unit_class, test_unit, host, cause, day, first_admitted, last_began FROM test_unit_changed_misses '
        'WHERE day >= ? ORDER BY unit_class, test_unit, host, cause, day', (since,),
    )
    changed: set[tuple[str, str, str]] = set()
    for (unit_class, test_unit, _, _), misses in groupby(rows, key=lambda row: row[:4]):
        (day, admitted, _), *later = [row[4:] for row in misses]
        if not any(began > admitted for _, _, began in later):
            changed.update((unit_class, on, test_unit) for on in (day, *(on for on, _, _ in later)))
    return Counter((unit_class, day) for unit_class, day, _ in changed)
