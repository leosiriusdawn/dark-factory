"""Tests for shared/src/shared/runs_read/flake.py (S22 rho1, contract C5).

The flake ledger's rows as quality_series and the suite census read them,
built with quality_series_fixtures.RunsDbBuilder and run through run_query.
"""
from __future__ import annotations

from pathlib import Path

import pytest
from quality_series_fixtures import RunsDbBuilder, at_hour

from shared.runs_read.flake import (
    FlakeLedgerSpan,
    FlakeObservation,
    FlakeTestOccurrence,
    first_flake_observed_at,
    flake_ledger_span,
    flake_test_occurrences,
    flake_verdicts,
)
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


def test_flake_test_occurrences_answer_every_row_whatever_its_call_site_or_verdict(db):
    db.flake(at_hour(1), '301', 'passes_in_isolation', test_id='tests/test_a.py::test_one')
    db.flake(
        at_hour(1), '301', 'fails_in_isolation', test_id='tests/test_a.py::test_one',
        call_site='main_probe',
    )
    db.flake(at_hour(3), '303', 'unconfirmable', test_id='tests/test_b.py::test_two')

    rows = run_query(db.conn, flake_test_occurrences())

    assert rows == [
        FlakeTestOccurrence(1, at_hour(1), 'tests/test_a.py::test_one'),
        FlakeTestOccurrence(2, at_hour(1), 'tests/test_a.py::test_one'),
        FlakeTestOccurrence(3, at_hour(3), 'tests/test_b.py::test_two'),
    ]
    assert all(r.observed_at.utcoffset() is not None for r in rows)


def test_flake_test_occurrences_come_back_in_id_order_not_time_order(db):
    db.flake(at_hour(5), '301', 'passes_in_isolation', test_id='t::late')
    db.flake(at_hour(1), '302', 'passes_in_isolation', test_id='t::early')

    rows = run_query(db.conn, flake_test_occurrences())

    assert [(r.id, r.test_id) for r in rows] == [(1, 't::late'), (2, 't::early')]


def test_an_empty_ledger_has_no_test_occurrences(db):
    assert run_query(db.conn, flake_test_occurrences()) == []


def test_the_ledger_span_counts_rows_and_names_the_first_and_last_observation(db):
    db.flake(at_hour(5), '301', 'passes_in_isolation')
    db.flake(at_hour(2), '302', 'fails_in_isolation', call_site='main_probe')
    db.flake(at_hour(9), '303', 'unconfirmable')

    span = run_query(db.conn, flake_ledger_span())

    assert span == FlakeLedgerSpan(3, at_hour(2), at_hour(9))
    assert span.first_at is not None and span.first_at.utcoffset() is not None
    assert span.last_at is not None and span.last_at.utcoffset() is not None


def test_an_empty_ledger_has_an_empty_span(db):
    assert run_query(db.conn, flake_ledger_span()) == FlakeLedgerSpan(0, None, None)
