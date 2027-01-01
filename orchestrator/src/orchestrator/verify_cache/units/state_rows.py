"""The registry rows of what state.py defines: the loop's record of each class and of each host.

Each function works on the connection of a transaction its caller opened (store.py).
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Mapping
from datetime import date, datetime
from types import MappingProxyType
from typing import Any, Final

from orchestrator.verify_cache.instants import datetime_or_none, iso_or_none
from orchestrator.verify_cache.units.documents import ClassState, TestUnitClass
from orchestrator.verify_cache.units.state import (
    ClassRecord,
    FilingDay,
    HostRecord,
    Inhibition,
    InhibitionReason,
)

SCHEMA: Final = """
CREATE TABLE IF NOT EXISTS test_unit_classes (
    unit_class TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    state_since TEXT NOT NULL,
    period_start TEXT NOT NULL,
    merge_verifies INTEGER NOT NULL,
    checks INTEGER NOT NULL,
    missed_inputs TEXT NOT NULL,
    returns_to_log TEXT NOT NULL,
    filings TEXT NOT NULL,
    inhibition TEXT,
    inhibited_since TEXT,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS test_unit_hosts (
    host TEXT PRIMARY KEY,
    canary_passed_at TEXT,
    canary_failing_since TEXT,
    unusable_streak INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);
"""


def write_class_record(conn: sqlite3.Connection, record: ClassRecord, now: datetime) -> None:
    inhibition = record.inhibition
    conn.execute(
        'INSERT OR REPLACE INTO test_unit_classes (unit_class, state, state_since, period_start, merge_verifies, '
        'checks, missed_inputs, returns_to_log, filings, inhibition, inhibited_since, updated_at) '
        'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
        (
            record.unit_class.value, record.state.value, record.state_since.isoformat(),
            record.period_start.isoformat(), record.merge_verifies, record.checks,
            json.dumps([instant.isoformat() for instant in record.missed_inputs]),
            json.dumps([instant.isoformat() for instant in record.returns_to_log]),
            json.dumps([[filing.day.isoformat(), filing.filed] for filing in record.filings]),
            None if inhibition is None else inhibition.reason.value,
            None if inhibition is None else inhibition.since.isoformat(),
            now.isoformat(),
        ),
    )


def class_records(conn: sqlite3.Connection) -> Mapping[TestUnitClass, ClassRecord]:
    rows = conn.execute(
        'SELECT unit_class, state, state_since, period_start, merge_verifies, checks, missed_inputs, '
        'returns_to_log, filings, inhibition, inhibited_since FROM test_unit_classes ORDER BY unit_class',
    )
    records = (_class_record(row) for row in rows)
    return MappingProxyType({record.unit_class: record for record in records})


def _class_record(row: tuple[Any, ...]) -> ClassRecord:
    (
        unit_class, state, state_since, period_start, merge_verifies, checks, missed_inputs, returns_to_log,
        filings, inhibition, inhibited_since,
    ) = row
    return ClassRecord(
        unit_class=TestUnitClass(unit_class),
        state=ClassState(state),
        state_since=datetime.fromisoformat(state_since),
        period_start=datetime.fromisoformat(period_start),
        merge_verifies=merge_verifies,
        checks=checks,
        missed_inputs=tuple(datetime.fromisoformat(instant) for instant in json.loads(missed_inputs)),
        returns_to_log=tuple(datetime.fromisoformat(instant) for instant in json.loads(returns_to_log)),
        filings=tuple(FilingDay(date.fromisoformat(day), int(filed)) for day, filed in json.loads(filings)),
        inhibition=None if inhibition is None else Inhibition(
            InhibitionReason(inhibition), datetime.fromisoformat(inhibited_since),
        ),
    )


def write_host_record(conn: sqlite3.Connection, record: HostRecord, now: datetime) -> None:
    conn.execute(
        'INSERT OR REPLACE INTO test_unit_hosts (host, canary_passed_at, canary_failing_since, unusable_streak, '
        'updated_at) VALUES (?, ?, ?, ?, ?)',
        (
            record.host, iso_or_none(record.canary_passed_at), iso_or_none(record.canary_failing_since),
            record.unusable_streak, now.isoformat(),
        ),
    )


def host_records(conn: sqlite3.Connection) -> tuple[HostRecord, ...]:
    rows = conn.execute(
        'SELECT host, canary_passed_at, canary_failing_since, unusable_streak FROM test_unit_hosts ORDER BY host',
    )
    return tuple(
        HostRecord(host, datetime_or_none(passed), datetime_or_none(failing), streak)
        for host, passed, failing, streak in rows
    )
