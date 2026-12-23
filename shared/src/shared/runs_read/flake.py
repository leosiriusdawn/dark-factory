"""Queries over runs.db's flake_occurrence table (contract C5, S22 rho1).

The flake ledger as shared/src/shared/quality_series/rows.py reads it: each
named task's verdicts, and the ledger's first observation. As
scripts/suite_census_evidence.py reads it: every row's test, and the ledger's
row count and span. The table is written by
orchestrator/src/orchestrator/flake_ledger.py.

Stdlib-only, plus shared.runs_read.query.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import datetime

from shared.runs_read.query import (
    TASK_ID_IN_JSON_ARRAY,
    RunsQuery,
    decode_first_timestamp,
    parse_producer_timestamp,
    task_ids_param,
)

__all__ = [
    'FlakeLedgerSpan',
    'FlakeObservation',
    'FlakeTestOccurrence',
    'first_flake_observed_at',
    'flake_ledger_span',
    'flake_test_occurrences',
    'flake_verdicts',
]


@dataclass(frozen=True)
class FlakeObservation:
    """One flake_occurrence row: the *verdict* recorded for *task_id* at *observed_at*."""

    task_id: str
    observed_at: datetime
    verdict: str


def _decode_observations(rows: Sequence[sqlite3.Row]) -> list[FlakeObservation]:
    return [
        FlakeObservation(
            str(row['task_id']), parse_producer_timestamp(row['observed_at']), row['verdict'],
        )
        for row in rows
    ]


def flake_verdicts(task_ids: Collection[str]) -> RunsQuery[list[FlakeObservation]]:
    """The named tasks' flake_occurrence rows, by id."""
    return RunsQuery(
        sql='SELECT task_id, observed_at, verdict FROM flake_occurrence'
            f' WHERE {TASK_ID_IN_JSON_ARRAY} ORDER BY id',
        params=(task_ids_param(task_ids),),
        decode=_decode_observations,
    )


def first_flake_observed_at() -> RunsQuery[datetime | None]:
    """The ledger's earliest observed_at; None when it is empty."""
    return RunsQuery(
        sql='SELECT MIN(observed_at) AS first_at FROM flake_occurrence',
        params=(),
        decode=decode_first_timestamp,
    )


@dataclass(frozen=True)
class FlakeTestOccurrence:
    """One flake_occurrence row as a failure of *test_id*, observed at *observed_at*."""

    id: int
    observed_at: datetime
    test_id: str


def _decode_test_occurrences(rows: Sequence[sqlite3.Row]) -> list[FlakeTestOccurrence]:
    return [
        FlakeTestOccurrence(
            int(row['id']), parse_producer_timestamp(row['observed_at']), str(row['test_id']),
        )
        for row in rows
    ]


def flake_test_occurrences() -> RunsQuery[list[FlakeTestOccurrence]]:
    """Every flake_occurrence row's id, observed_at and test_id, by id.

    Every row is a failure of the test it names, whatever its call site or
    verdict (task 6871): each follows a run in which that test went red,
    offline-lane runs included, so a failure count built on it errs high. So
    this query filters on neither, and the ledger's test-less sentinel row
    comes back like any other: it names no test a consumer can resolve.
    """
    return RunsQuery(
        sql='SELECT id, observed_at, test_id FROM flake_occurrence ORDER BY id',
        params=(),
        decode=_decode_test_occurrences,
    )


@dataclass(frozen=True)
class FlakeLedgerSpan:
    """The ledger's row *count* and its earliest and latest observed_at; None when empty."""

    count: int
    first_at: datetime | None
    last_at: datetime | None


def _optional_timestamp(raw: str | None) -> datetime | None:
    return None if raw is None else parse_producer_timestamp(raw)


def _decode_span(rows: Sequence[sqlite3.Row]) -> FlakeLedgerSpan:
    (row,) = rows
    return FlakeLedgerSpan(
        int(row['n']), _optional_timestamp(row['first_at']), _optional_timestamp(row['last_at']),
    )


def flake_ledger_span() -> RunsQuery[FlakeLedgerSpan]:
    """How many flake_occurrence rows there are, and the first and last observed_at."""
    return RunsQuery(
        sql='SELECT COUNT(*) AS n, MIN(observed_at) AS first_at, MAX(observed_at) AS last_at'
            ' FROM flake_occurrence',
        params=(),
        decode=_decode_span,
    )
