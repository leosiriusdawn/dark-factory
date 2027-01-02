"""The registry rows of what state.py defines: the loop's record of each class and of each host, what
was last seen of a class on a host, and the notices still to be told (an outbox: written with the change, gone once filed).

Each function works on the connection of a transaction its caller opened (store.py).
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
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
    Notice,
    NoticeKind,
    Sighting,
    SightingKind,
)

SCHEMA: Final = """
CREATE TABLE IF NOT EXISTS test_unit_classes (
    unit_class TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    state_since TEXT NOT NULL,
    period_start TEXT NOT NULL,
    merge_verifies INTEGER NOT NULL,
    checks INTEGER NOT NULL,
    unit_checks TEXT NOT NULL,
    missed_inputs TEXT NOT NULL,
    returns_to_log TEXT NOT NULL,
    filings TEXT NOT NULL,
    inhibitions TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS test_unit_hosts (
    host TEXT PRIMARY KEY,
    canary_passed_at TEXT,
    canary_failing_since TEXT,
    unusable_streak INTEGER NOT NULL,
    canary_failed_at TEXT,
    canary_recovered_at TEXT,
    verified_at TEXT,
    merge_verified_at TEXT,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS test_unit_sightings (
    unit_class TEXT NOT NULL,
    host TEXT NOT NULL,
    kind TEXT NOT NULL,
    evidence_event_id INTEGER NOT NULL,
    at TEXT NOT NULL,
    PRIMARY KEY (unit_class, host, kind)
);
CREATE TABLE IF NOT EXISTS test_unit_notices (
    notice_id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    subject TEXT NOT NULL,
    at TEXT NOT NULL,
    headline TEXT NOT NULL,
    text TEXT NOT NULL
);
"""


@dataclass(frozen=True)
class PendingNotice:
    """A notice still to be filed, and its row."""

    notice_id: int
    notice: Notice


def write_class_record(conn: sqlite3.Connection, record: ClassRecord, now: datetime) -> None:
    conn.execute(
        'INSERT OR REPLACE INTO test_unit_classes (unit_class, state, state_since, period_start, merge_verifies, '
        'checks, unit_checks, missed_inputs, returns_to_log, filings, inhibitions, updated_at) '
        'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
        (
            record.unit_class.value, record.state.value, record.state_since.isoformat(),
            record.period_start.isoformat(), record.merge_verifies, record.checks, json.dumps(dict(record.unit_checks)),
            json.dumps([instant.isoformat() for instant in record.missed_inputs]),
            json.dumps([instant.isoformat() for instant in record.returns_to_log]),
            json.dumps([[filing.day.isoformat(), filing.filed] for filing in record.filings]),
            json.dumps([[inhibition.reason.value, inhibition.since.isoformat()] for inhibition in record.inhibitions]),
            now.isoformat(),
        ),
    )


def class_records(conn: sqlite3.Connection) -> Mapping[TestUnitClass, ClassRecord]:
    rows = conn.execute(
        'SELECT unit_class, state, state_since, period_start, merge_verifies, checks, unit_checks, missed_inputs, '
        'returns_to_log, filings, inhibitions FROM test_unit_classes ORDER BY unit_class',
    )
    records = (_class_record(row) for row in rows)
    return MappingProxyType({record.unit_class: record for record in records})


def _class_record(row: tuple[Any, ...]) -> ClassRecord:
    (
        unit_class, state, state_since, period_start, merge_verifies, checks, unit_checks, missed_inputs,
        returns_to_log, filings, inhibitions,
    ) = row
    return ClassRecord(
        unit_class=TestUnitClass(unit_class),
        state=ClassState(state),
        state_since=datetime.fromisoformat(state_since),
        period_start=datetime.fromisoformat(period_start),
        merge_verifies=merge_verifies,
        checks=checks,
        unit_checks=MappingProxyType(dict(json.loads(unit_checks))),
        missed_inputs=tuple(datetime.fromisoformat(instant) for instant in json.loads(missed_inputs)),
        returns_to_log=tuple(datetime.fromisoformat(instant) for instant in json.loads(returns_to_log)),
        filings=tuple(FilingDay(date.fromisoformat(day), int(filed)) for day, filed in json.loads(filings)),
        inhibitions=tuple(
            Inhibition(InhibitionReason(reason), datetime.fromisoformat(since)) for reason, since in json.loads(inhibitions)
        ),
    )


def write_host_record(conn: sqlite3.Connection, record: HostRecord, now: datetime) -> None:
    conn.execute(
        'INSERT OR REPLACE INTO test_unit_hosts (host, canary_passed_at, canary_failing_since, unusable_streak, '
        'canary_failed_at, canary_recovered_at, verified_at, merge_verified_at, updated_at) '
        'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
        (
            record.host, iso_or_none(record.canary_passed_at), iso_or_none(record.canary_failing_since),
            record.unusable_streak, iso_or_none(record.canary_failed_at), iso_or_none(record.canary_recovered_at),
            iso_or_none(record.verified_at), iso_or_none(record.merge_verified_at), now.isoformat(),
        ),
    )


def host_records(conn: sqlite3.Connection) -> tuple[HostRecord, ...]:
    rows = conn.execute(
        'SELECT host, canary_passed_at, canary_failing_since, unusable_streak, canary_failed_at, '
        'canary_recovered_at, verified_at, merge_verified_at FROM test_unit_hosts ORDER BY host',
    )
    return tuple(
        HostRecord(
            host, datetime_or_none(passed), datetime_or_none(failing), streak, datetime_or_none(failed),
            datetime_or_none(recovered), datetime_or_none(verified), datetime_or_none(merge_verified),
        )
        for host, passed, failing, streak, failed, recovered, verified, merge_verified in rows
    )


def host_record(conn: sqlite3.Connection, host: str) -> HostRecord:
    """The record of *host*, or the empty one it starts with."""
    return next((record for record in host_records(conn) if record.host == host), HostRecord(host))


def write_sightings(conn: sqlite3.Connection, sightings: Iterable[Sighting]) -> None:
    """Write *sightings*, each replacing the last of its class, host and kind."""
    conn.executemany(
        'INSERT OR REPLACE INTO test_unit_sightings (unit_class, host, kind, evidence_event_id, at) VALUES (?, ?, ?, ?, ?)',
        [
            (seen.unit_class.value, seen.host, seen.kind.value, seen.evidence_event_id, seen.at.isoformat())
            for seen in sightings
        ],
    )


def sightings(conn: sqlite3.Connection) -> tuple[Sighting, ...]:
    rows = conn.execute(
        'SELECT unit_class, host, kind, evidence_event_id, at FROM test_unit_sightings ORDER BY unit_class, host, kind')
    return tuple(
        Sighting(TestUnitClass(unit_class), host, SightingKind(kind), event, datetime.fromisoformat(at))
        for unit_class, host, kind, event, at in rows
    )


def add_notices(conn: sqlite3.Connection, notices: Iterable[Notice]) -> None:
    conn.executemany(
        'INSERT INTO test_unit_notices (kind, subject, at, headline, text) VALUES (?, ?, ?, ?, ?)',
        [(notice.kind.value, notice.subject, notice.at.isoformat(), notice.headline, notice.text) for notice in notices],
    )


def pending_notices(conn: sqlite3.Connection) -> tuple[PendingNotice, ...]:
    """Every notice still to be filed, in the order they were written."""
    rows = conn.execute('SELECT notice_id, kind, subject, at, headline, text FROM test_unit_notices ORDER BY notice_id')
    return tuple(
        PendingNotice(notice_id, Notice(NoticeKind(kind), subject, datetime.fromisoformat(at), headline, text))
        for notice_id, kind, subject, at, headline, text in rows
    )


def remove_notice(conn: sqlite3.Connection, notice_id: int) -> None:
    conn.execute('DELETE FROM test_unit_notices WHERE notice_id = ?', (notice_id,))
