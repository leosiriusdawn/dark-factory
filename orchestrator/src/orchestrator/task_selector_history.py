"""The task-role selector's history dimension: which test files are hot, and which modules ran green on main.

Both readers take the project's ``runs.db``. Neither raises nor creates it: a
missing or unreadable store is no history (``None``), and the selector then
runs the whole leg rather than narrow it on evidence it lacks.
"""
from __future__ import annotations

import json
import logging
import sqlite3
from collections.abc import Callable, Iterable, Mapping
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from shared.tasks_db_readonly import connect_readonly

from orchestrator.event_store import EventType
from orchestrator.flake_ledger import FlakeVerdict, read_call_sites_written, read_occurrences
from orchestrator.verify_evidence import (
    Leg,
    UnitOutcome,
    VerifyUnit,
    module_leg_of,
    units_from_wire,
)

logger = logging.getLogger(__name__)

#: How far before the window the SQL scan starts; exact filtering is on the parsed stamp.
_LOOSE_BOUND = timedelta(seconds=1)


def hot_test_files(
    runs_db_path: Path, *, since: datetime, resolve: Callable[[str], str | None],
) -> frozenset[str] | None:
    """The repo test files with a test that failed in isolation at or after *since*.

    *resolve* maps a recorded test id to its repo file, or None to drop it.
    Isolation passes and unconfirmable observations make no file hot.
    """
    if not runs_db_path.is_file():
        return None
    if read_call_sites_written(runs_db_path) is None:
        return None
    failed = (
        row.test_id for row in read_occurrences(runs_db_path, since=since.isoformat())
        if row.verdict == FlakeVerdict.fails_in_isolation
    )
    return frozenset(path for path in map(resolve, failed) if path is not None)


def fresh_modules(runs_db_path: Path, *, since: datetime) -> frozenset[str] | None:
    """The modules whose test leg ran green in a passed merge verify at or after *since*."""
    if not runs_db_path.is_file():
        return None
    try:
        payloads = _merge_verify_payloads(runs_db_path, since)
    except (sqlite3.Error, OSError):
        logger.warning('task_selector_history: could not read merge verifies from %s', runs_db_path, exc_info=True)
        return None
    return frozenset(
        module for payload in payloads if payload.get('passed') is True
        for module in _green_test_modules(_units(payload))
    )


def _merge_verify_payloads(runs_db_path: Path, since: datetime) -> list[Mapping[str, Any]]:
    bound = since.astimezone(UTC)
    with closing(connect_readonly(runs_db_path)) as connection:
        rows = connection.execute(
            'SELECT timestamp, data FROM events WHERE event_type = ? AND timestamp >= ?',
            (EventType.merge_verify.value, (bound - _LOOSE_BOUND).isoformat()),
        ).fetchall()
    return [_payload(data) for stamp, data in rows if _at_or_after(stamp, bound)]


def _at_or_after(stamp: str, bound: datetime) -> bool:
    try:
        moment = datetime.fromisoformat(stamp)
    except (TypeError, ValueError):
        return False
    return (moment if moment.tzinfo is not None else moment.replace(tzinfo=UTC)) >= bound


def _payload(data: str | None) -> Mapping[str, Any]:
    try:
        payload = json.loads(data or '{}')
    except ValueError:
        return {}
    return payload if isinstance(payload, dict) else {}


def _units(payload: Mapping[str, Any]) -> tuple[VerifyUnit, ...]:
    try:
        return units_from_wire(payload.get('units') or ())
    except (KeyError, TypeError, ValueError):
        return ()


def _green_test_modules(units: Iterable[VerifyUnit]) -> Iterable[str]:
    for unit in units:
        named = module_leg_of(unit.unit)
        if named is not None and named[1] is Leg.TEST and unit.outcome is UnitOutcome.RAN_GREEN:
            yield named[0]
