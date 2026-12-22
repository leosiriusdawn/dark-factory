"""Builders of the daily fit's input rows (merge test schedule, leaf A3), shaped as the landed stores answer.

Test files import this module and never each other.
"""
from __future__ import annotations

import sqlite3
import threading
from collections.abc import Sequence
from datetime import date, datetime

from shared.run_events import EventType

from orchestrator.flake_ledger import FlakeCallSite, FlakeOccurrenceRow, FlakeVerdict
from orchestrator.merge_test_schedule.fit_inputs import FitSources
from orchestrator.verify_outcome_store import LOCAL_RUNNER, FileRunTotals, Stage


class FakeOutcomeTotals:
    """Answers ``file_run_totals`` as task 12332's store does, or None for a failed read.

    It records each window it was asked for and the thread that asked.
    """

    def __init__(self, rows: Sequence[FileRunTotals] | None) -> None:
        self.rows = None if rows is None else list(rows)
        self.asked: list[tuple[date, date]] = []
        self.threads: list[int] = []

    def file_run_totals(self, *, since: date, until: date) -> list[FileRunTotals] | None:
        self.asked.append((since, until))
        self.threads.append(threading.get_ident())
        return None if self.rows is None else list(self.rows)


class RaisingEventRows:
    """An event source whose every read raises, as ``EventStore.fetch_events_since(fire_safe=False)`` does."""

    def __init__(self) -> None:
        self.calls = 0

    def fetch_events_since(self, event_type: EventType, since: datetime, *, fire_safe: bool = True) -> list[dict]:
        self.calls += 1
        raise sqlite3.OperationalError('database is locked')


def run_totals(
    file: str,
    *,
    runs: int,
    seconds: float,
    stage: Stage = Stage.MERGE,
    runner: str = LOCAL_RUNNER,
    executions: int | None = None,
) -> FileRunTotals:
    """One (file, stage, runner) row of ``verify_outcome_store.file_run_totals``."""
    return FileRunTotals(
        file=file, stage=stage, runner=runner, runs=runs, executions=runs if executions is None else executions,
        seconds=seconds,
    )


def flake_row(
    test_id: str,
    observed_at: datetime,
    *,
    verdict: FlakeVerdict = FlakeVerdict.passes_in_isolation,
    call_site: FlakeCallSite = FlakeCallSite.merge_gate,
    runner: str | None = LOCAL_RUNNER,
) -> FlakeOccurrenceRow:
    """One flake-ledger occurrence row as ``flake_ledger.read_occurrences`` returns it."""
    return FlakeOccurrenceRow(
        id=0, observed_at=observed_at.isoformat(), test_id=test_id, project_id='dark_factory',
        verdict=verdict.value, call_site=call_site.value, runner=runner, merge_sha=None, task_id=None,
        psi_cpu_some10=None, detail='',
    )


def fit_sources(
    outcomes: object,
    *,
    events: object | None = None,
    flake_rows: Sequence[FlakeOccurrenceRow] = (),
) -> FitSources:
    """Sources over fakes: the flake reader answers every row whatever window it is asked for."""
    rows = list(flake_rows)
    return FitSources(outcomes=outcomes, events=events, flake_rows=lambda since: list(rows))
