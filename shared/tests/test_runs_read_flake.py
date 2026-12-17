"""Tests for shared/src/shared/runs_read/flake.py (S22 rho1, contract C5).

The flake ledger's rows as quality_series reads them, built with
quality_series_fixtures.RunsDbBuilder and run through run_query.
"""
from __future__ import annotations

from pathlib import Path

import pytest
from quality_series_fixtures import RunsDbBuilder, at_hour

from shared.runs_read.flake import FlakeObservation, first_flake_observed_at, flake_verdicts
from shared.runs_read.query import run_query

pytestmark = pytest.mark.medium


@pytest.fixture
def db(tmp_path: Path):
    builder = RunsDbBuilder(tmp_path / 'runs.db')
    yield builder
    builder.close()


def test_flake_verdicts_answer_the_named_tasks_only(db):
    db.flake(at_hour(1), '301', 'passes_in_isolation')
    db.flake(at_hour(2), '302', 'fails_in_isolation')
    db.flake(at_hour(3), '301', 'fails_in_isolation')

    rows = run_query(db.conn, flake_verdicts(['301']))

    assert rows == [
        FlakeObservation('301', at_hour(1), 'passes_in_isolation'),
        FlakeObservation('301', at_hour(3), 'fails_in_isolation'),
    ]
    assert all(r.observed_at.utcoffset() is not None for r in rows)


def test_a_bare_str_of_task_ids_is_refused_naming_it():
    with pytest.raises(TypeError, match="'301'"):
        flake_verdicts('301')


def test_more_ids_than_the_old_variable_limit_still_answer(db):
    db.flake(at_hour(1), '301', 'passes_in_isolation')

    rows = run_query(db.conn, flake_verdicts({str(n) for n in range(1000, 2500)} | {'301'}))

    assert [r.task_id for r in rows] == ['301']


def test_an_empty_ledger_has_no_flake_epoch(db):
    assert run_query(db.conn, first_flake_observed_at()) is None


def test_the_flake_epoch_is_the_earliest_observation(db):
    db.flake(at_hour(5), '301', 'passes_in_isolation')
    db.flake(at_hour(2), '302', 'fails_in_isolation')

    assert run_query(db.conn, first_flake_observed_at()) == at_hour(2)
