"""Builders of the daily fit's input rows (merge test schedule, leaf A3), shaped as the landed stores answer.

Test files import this module and never each other.
"""
from __future__ import annotations

import sqlite3
import threading
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime
from typing import Any

from shared.run_events import EventType

from orchestrator.flake_ledger import FlakeCallSite, FlakeOccurrenceRow, FlakeVerdict
from orchestrator.merge_test_schedule.fit_inputs import EventRows, FitSources, OutcomeTotals
from orchestrator.verify_evidence import Leg, UnitOutcome, UnitTier, VerifyUnit, module_leg_name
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
    merge_sha: str | None = None,
    task_id: str | None = None,
) -> FlakeOccurrenceRow:
    """One flake-ledger occurrence row as ``flake_ledger.read_occurrences`` returns it."""
    return FlakeOccurrenceRow(
        id=0, observed_at=observed_at.isoformat(), test_id=test_id, project_id='dark_factory',
        verdict=verdict.value, call_site=call_site.value, runner=runner, merge_sha=merge_sha, task_id=task_id,
        psi_cpu_some10=None, detail='',
    )


def fit_sources(
    outcomes: OutcomeTotals,
    *,
    events: EventRows | None = None,
    flake_rows: Sequence[FlakeOccurrenceRow] = (),
) -> FitSources:
    """Sources over fakes: the flake reader answers every row whatever window it is asked for."""
    rows = list(flake_rows)
    return FitSources(outcomes=outcomes, events=events, flake_rows=lambda since: list(rows))


def leg_unit(
    outcome: UnitOutcome = UnitOutcome.RAN_GREEN, *, prefix: str = 'orchestrator', leg: Leg = Leg.TEST,
) -> VerifyUnit:
    """One module leg's unit as a merge verify's evidence lists it."""
    return VerifyUnit(unit=module_leg_name(prefix, leg), tier=UnitTier.MODULE, key=None, outcome=outcome)


def class_entry(files: int | None, files_run: int, new_members: int = 1) -> dict[str, int]:
    """One ``by_class`` entry of a planned block; *files* None is a row written before leaf A3 added it."""
    entry = {'files_run': files_run, 'file_members': files_run * new_members}
    return entry if files is None else {'files': files, **entry}


def failing_entry(path: str, cls: str, *, would_exclude: bool = False) -> dict[str, Any]:
    """One ``failing`` entry of a planned block."""
    return {'path': path, 'cls': cls, 'uncovered_members': 1, 'value': 1.0, 'would_exclude': would_exclude}


def schedule_block(
    *,
    mode: str = 'log',
    new_members: int = 1,
    by_class: Mapping[str, Mapping[str, int]] | None = None,
    failing: Sequence[Mapping[str, Any]] = (),
    failing_overflow: int = 0,
) -> dict[str, Any]:
    """The planned block keys the fit reads, shaped as merge_test_schedule/record.py::schedule_block writes them."""
    return {
        'mode': mode,
        'status': 'planned',
        'run_key': 'rk',
        'fit_id': 1,
        'new_members': new_members,
        'by_class': {} if by_class is None else {cls: dict(entry) for cls, entry in by_class.items()},
        'failing': [dict(entry) for entry in failing],
        'failing_overflow': failing_overflow,
    }


def unavailable_block(mode: str = 'log') -> dict[str, Any]:
    """A block whose plan was unavailable."""
    return {'mode': mode, 'status': 'unavailable', 'run_key': 'rk', 'reason': 'no_model_fit', 'detail': 'none'}


def merge_verify_data(
    *,
    passed: bool = True,
    schedule: Mapping[str, Any] | None = None,
    scheduled: bool = True,
    units: Sequence[VerifyUnit] | None = None,
    units_recorded: bool = True,
    retry_scope: str | None = None,
    chain_request_ids: Sequence[str] | None = None,
    chain_task_ids: Sequence[str] | None = None,
) -> dict[str, Any]:
    """The merge_verify ``data`` keys the fit reads, shaped as verify_runner.py's ``_emit`` writes them.

    *schedule* None is an empty planned block, and *scheduled* False leaves the block out. *units* None is one
    module test leg that ran (red when not passed), and *units_recorded* False writes ``units: None``.
    """
    if units is None:
        units = [leg_unit(UnitOutcome.RAN_GREEN if passed else UnitOutcome.RAN_RED)]
    data: dict[str, Any] = {
        'runner': LOCAL_RUNNER,
        'passed': passed,
        'retry_scope': retry_scope,
        'retry_subset_sizes': None,
        'units': [unit.to_dict() for unit in units] if units_recorded else None,
    }
    if chain_request_ids is not None:
        data['chain_request_ids'] = list(chain_request_ids)
    if chain_task_ids is not None:
        data['chain_task_ids'] = list(chain_task_ids)
    if scheduled:
        data['schedule'] = schedule_block() if schedule is None else dict(schedule)
    return data


def main_probe_data(verdict: str) -> dict[str, Any]:
    """The main_probe ``data`` key the fit reads (orchestrator/main_probe_record.py::MainProbeEvent.event_data)."""
    return {'verdict': verdict}


class FakeEventRows:
    """Answers ``fetch_events_since`` from rows added per type, oldest first, as EventStore does."""

    def __init__(self) -> None:
        self.rows: defaultdict[EventType, list[dict[str, Any]]] = defaultdict(list)
        self.asked: list[tuple[EventType, datetime, bool]] = []

    def add(
        self,
        event_type: EventType,
        at: datetime,
        data: Mapping[str, Any],
        *,
        task_id: str | None = '1',
        role: str | None = None,
    ) -> None:
        self.rows[event_type].append({
            'id': sum(len(rows) for rows in self.rows.values()) + 1,
            'timestamp': at.astimezone(UTC).isoformat(),
            'task_id': task_id,
            'event_type': event_type.value,
            'role': role,
            'data': dict(data),
        })

    def merge_verify(self, at: datetime, *, task_id: str | None = '1', **data: Any) -> None:
        self.add(EventType.merge_verify, at, merge_verify_data(**data), task_id=task_id)

    def main_probe(self, at: datetime, verdict: str, *, task_id: str | None = '1', role: str = 'merge') -> None:
        self.add(EventType.main_probe, at, main_probe_data(verdict), task_id=task_id, role=role)

    def fetch_events_since(self, event_type: EventType, since: datetime, *, fire_safe: bool = True) -> list[dict]:
        self.asked.append((event_type, since, fire_safe))
        return [
            dict(row) for row in self.rows[event_type] if datetime.fromisoformat(row['timestamp']) >= since
        ]
