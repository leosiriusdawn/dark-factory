"""Queries over runs.db's flake_occurrence table (contract C5, S22 rho1).

The flake ledger as shared/src/shared/quality_series/rows.py reads it: each
named task's verdicts, and the ledger's first observation. The table is
written by orchestrator/src/orchestrator/flake_ledger.py.

Stdlib-only, plus shared.runs_read.query.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import datetime

from shared.runs_read.query import RunsQuery, parse_producer_timestamp, task_ids_param

__all__ = ['FlakeObservation', 'first_flake_observed_at', 'flake_verdicts']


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


def _decode_first(rows: Sequence[sqlite3.Row]) -> datetime | None:
    first = rows[0]['first_at'] if rows else None
    return None if first is None else parse_producer_timestamp(first)


def flake_verdicts(task_ids: Collection[str]) -> RunsQuery[list[FlakeObservation]]:
    """The named tasks' flake_occurrence rows, by id."""
    return RunsQuery(
        sql='SELECT task_id, observed_at, verdict FROM flake_occurrence'
            ' WHERE task_id IN (SELECT value FROM json_each(?)) ORDER BY id',
        params=(task_ids_param(task_ids),),
        decode=_decode_observations,
    )


def first_flake_observed_at() -> RunsQuery[datetime | None]:
    """The ledger's earliest observed_at; None when it is empty."""
    return RunsQuery(
        sql='SELECT MIN(observed_at) AS first_at FROM flake_occurrence',
        params=(),
        decode=_decode_first,
    )
