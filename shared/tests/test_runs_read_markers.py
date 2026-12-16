"""Tests for shared/src/shared/runs_read/markers.py (S22 rho3, contract C5).

The marker queries are the runs.db reads behind the dashboard's quality
markers (dashboard/src/dashboard/data/quality_markers.py). They hand values
back as stored: every readability judgement is the dashboard's, so a row the
dashboard will skip still comes back here rather than failing the read.

Stores are built with shared.runs_read.fixture.write_runs_db_fixture, with raw
DDL for tables older than a column, or through the real CostStore for
per-attempt invocations. Queries run with run_query on an open_runs_db
connection, or with read_runs_db where the three-state answer matters.
"""
from __future__ import annotations

import asyncio
import contextlib
import sqlite3
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import TypeVar

import pytest

from shared.cost_store import CostStore
from shared.run_events import EventType
from shared.runs_read.fixture import write_runs_db_fixture
from shared.runs_read.markers import (
    ConfigReloadRow,
    ModelIdFirstUse,
    RoutingDecisionRow,
    RunCodeSha,
    config_reloads,
    model_id_first_uses,
    routing_decisions,
    run_code_shas,
)
from shared.runs_read.query import Read, RunsQuery, open_runs_db, read_runs_db, run_query

pytestmark = pytest.mark.medium

T = TypeVar('T')

_SHA_A = 'a' * 40
_SHA_B = 'b' * 40


@contextlib.contextmanager
def _opened(db: Path) -> Iterator[sqlite3.Connection]:
    conn = open_runs_db(db)
    try:
        yield conn
    finally:
        conn.close()


def _run(db: Path, query: RunsQuery[T]) -> T:
    with _opened(db) as conn:
        return run_query(conn, query)


def _raw_store(db: Path, *statements: str) -> Path:
    with contextlib.closing(sqlite3.connect(db)) as conn:
        for statement in statements:
            conn.execute(statement)
        conn.commit()
    return db


def _routing(column_role: str | None = 'implementer', **data: object) -> dict[str, object]:
    payload: dict[str, object] = {
        'source_layer': 'config', 'model': 'opus', 'effort': 'high', 'budget_usd': 5.0,
        'max_turns': 40, 'rule_id': None, 'prompt_digest': 'p' * 64,
    }
    payload.update(data)
    return {'event_type': EventType.routing_decision, 'role': column_role, 'data': payload}


class TestRoutingDecisions:
    def test_only_routing_decisions_come_back_in_id_order(self, tmp_path):
        db = write_runs_db_fixture(tmp_path / 'runs.db', events=[
            _routing(model='opus'),
            {'event_type': EventType.config_reload, 'data': {'applied': {}}},
            {'event_type': EventType.merge_finalized, 'data': {'state': 'done'}},
            _routing(model='sonnet'),
        ])

        rows = _run(db, routing_decisions(after=0, limit=None))

        assert [(row.event_id, row.model) for row in rows] == [(1, 'opus'), (4, 'sonnet')]
        assert all(isinstance(row, RoutingDecisionRow) for row in rows)

    def test_after_and_limit_bound_the_rows(self, tmp_path):
        db = write_runs_db_fixture(
            tmp_path / 'runs.db', events=[_routing() for _ in range(5)],
        )

        assert [row.event_id for row in _run(db, routing_decisions(after=2, limit=None))] == [3, 4, 5]
        assert [row.event_id for row in _run(db, routing_decisions(after=1, limit=2))] == [2, 3]
        assert [row.event_id for row in _run(db, routing_decisions(after=0, limit=None))] == [
            1, 2, 3, 4, 5,
        ]
        assert _run(db, routing_decisions(after=5, limit=3)) == []

    @pytest.mark.parametrize('limit', [0, -1])
    def test_a_limit_below_one_is_refused_naming_it(self, limit):
        with pytest.raises(ValueError, match=str(limit)):
            routing_decisions(after=0, limit=limit)

    def test_the_role_column_wins_over_the_payload_role(self, tmp_path):
        db = write_runs_db_fixture(tmp_path / 'runs.db', events=[
            _routing(column_role='reviewer', role='implementer'),
            _routing(column_role=None, role='architect'),
        ])

        rows = _run(db, routing_decisions(after=0, limit=None))

        assert [row.role for row in rows] == ['reviewer', 'architect']

    def test_the_payload_fields_are_projected(self, tmp_path):
        db = write_runs_db_fixture(tmp_path / 'runs.db', events=[
            _routing(source_layer='policy_rule', model='sonnet', effort='xhigh', budget_usd=2.5,
                     max_turns=12, rule_id='rule-7', prompt_digest='d' * 64),
        ])

        (row,) = _run(db, routing_decisions(after=0, limit=None))

        assert (row.source_layer, row.model, row.effort, row.budget_usd, row.max_turns,
                row.rule_id, row.prompt_digest) == (
            'policy_rule', 'sonnet', 'xhigh', 2.5, 12, 'rule-7', 'd' * 64)

    @pytest.mark.parametrize('data', ['{not json', '[1, 2]'])
    def test_a_row_whose_data_is_not_a_json_object_still_comes_back(self, tmp_path, data):
        db = write_runs_db_fixture(tmp_path / 'runs.db', events=[
            {'event_type': EventType.routing_decision, 'role': None, 'data': data},
        ])

        (row,) = _run(db, routing_decisions(after=0, limit=None))

        assert row.event_id == 1
        assert isinstance(row.timestamp, str)
        assert (row.role, row.source_layer, row.model, row.effort, row.budget_usd,
                row.max_turns, row.rule_id, row.prompt_digest) == (None,) * 8

    def test_a_naive_timestamp_comes_back_unchanged(self, tmp_path):
        db = write_runs_db_fixture(tmp_path / 'runs.db', events=[
            _routing() | {'timestamp': '2026-01-01T00:00:00'},
        ])

        (row,) = _run(db, routing_decisions(after=0, limit=None))

        assert row.timestamp == '2026-01-01T00:00:00'


class TestConfigReloads:
    def test_only_config_reloads_come_back_with_a_read_only_parsed_report(self, tmp_path):
        applied = {'effort.reviewer': {'old': 'high', 'new': 'xhigh'}}
        db = write_runs_db_fixture(tmp_path / 'runs.db', events=[
            _routing(),
            {'event_type': EventType.config_reload, 'data': {'applied': applied}},
            {'event_type': EventType.config_reload, 'data': {'restart_required': {}}},
        ])

        rows = _run(db, config_reloads())

        assert [row.event_id for row in rows] == [2, 3]
        assert all(isinstance(row, ConfigReloadRow) for row in rows)
        report = rows[0].report
        assert isinstance(report, Mapping)
        assert report['applied'] == applied
        with pytest.raises(TypeError):
            report['applied'] = {}  # type: ignore[index]

    @pytest.mark.parametrize('data', ['{not json', '[1, 2]', '"text"'])
    def test_a_row_whose_data_is_not_a_json_object_has_no_report(self, tmp_path, data):
        db = write_runs_db_fixture(tmp_path / 'runs.db', events=[
            {'event_type': EventType.config_reload, 'data': data},
        ])

        (row,) = _run(db, config_reloads())

        assert (row.event_id, row.report) == (1, None)


class TestRunCodeShas:
    def test_runs_without_a_code_sha_are_excluded(self, tmp_path):
        db = write_runs_db_fixture(tmp_path / 'runs.db', runs=[
            {'run_id': 'r1', 'code_sha': _SHA_A},
            {'run_id': 'r2', 'code_sha': None},
            {'run_id': 'r3', 'code_sha': _SHA_B},
        ])

        rows = _run(db, run_code_shas())

        assert sorted((row.run_id, row.code_sha) for row in rows) == [('r1', _SHA_A), ('r3', _SHA_B)]
        assert all(isinstance(row, RunCodeSha) and isinstance(row.started_at, str) for row in rows)

    def test_a_runs_table_without_code_sha_reads_no_rows(self, tmp_path):
        db = _raw_store(
            tmp_path / 'runs.db',
            'CREATE TABLE runs (run_id TEXT PRIMARY KEY, started_at TEXT NOT NULL)',
            "INSERT INTO runs VALUES ('r1', '2026-01-01T00:00:00+00:00')",
        )

        assert read_runs_db(db, run_code_shas()) == Read([])

    def test_a_store_with_no_runs_table_reads_no_rows(self, tmp_path):
        db = _raw_store(tmp_path / 'runs.db', 'CREATE TABLE other (x INTEGER)')

        assert read_runs_db(db, run_code_shas()) == Read([])


def _save_attempts(db: Path, attempts: list[tuple[str, str, bool]]) -> None:
    """One 'opus' invocation per (started_at, model_id, returned) entry, through the real CostStore.

    Consecutive entries share an invocation id until a returned attempt closes it.
    """

    async def save() -> None:
        async with CostStore(db) as store:
            invocation, attempt = 0, 0
            for started_at, model_id, returned in attempts:
                attempt += 1
                await store.save_invocation(
                    run_id='run-markers', task_id='7', project_id='project-markers',
                    account_name='account-markers', model='opus', role='implementer',
                    cost_usd=0.1, input_tokens=None, output_tokens=None,
                    cache_read_tokens=None, cache_create_tokens=None, duration_ms=1,
                    capped=False, started_at=started_at, completed_at=started_at,
                    model_id=model_id, invocation_id=f'inv-{invocation}', attempt=attempt,
                    returned=returned,
                )
                if returned:
                    invocation, attempt = invocation + 1, 0

    asyncio.run(save())


def _at(hour: int) -> str:
    return f'2026-01-01T{hour:02d}:00:00+00:00'


class TestModelIdFirstUses:
    def test_one_row_per_alias_and_model_id_at_its_earliest_use(self, tmp_path):
        db = write_runs_db_fixture(tmp_path / 'runs.db', invocations=[
            {'model': 'opus', 'model_id': 'opus-1', 'started_at': _at(3)},
            {'model': 'opus', 'model_id': 'opus-1', 'started_at': _at(1)},
            {'model': 'opus', 'model_id': 'opus-2', 'started_at': _at(5)},
            {'model': 'sonnet', 'model_id': 'opus-1', 'started_at': _at(2)},
            {'model': 'opus', 'model_id': None, 'started_at': _at(0)},
        ])

        rows = _run(db, model_id_first_uses())

        assert sorted((row.alias, row.model_id, row.first_started_at) for row in rows) == [
            ('opus', 'opus-1', _at(1)), ('opus', 'opus-2', _at(5)), ('sonnet', 'opus-1', _at(2)),
        ]
        assert all(isinstance(row, ModelIdFirstUse) for row in rows)

    def test_only_returned_attempts_date_a_model_id(self, tmp_path):
        db = tmp_path / 'runs.db'
        _save_attempts(db, [
            (_at(1), 'opus-1', True),
            (_at(2), 'opus-discarded-only', False),
            (_at(3), 'opus-2', False),
            (_at(4), 'opus-1', True),
            (_at(5), 'opus-2', True),
        ])

        rows = _run(db, model_id_first_uses())

        assert sorted((row.model_id, row.first_started_at) for row in rows) == [
            ('opus-1', _at(1)), ('opus-2', _at(5)),
        ]

    def test_a_table_older_than_returned_counts_every_row(self, tmp_path):
        db = write_runs_db_fixture(tmp_path / 'runs.db', invocations=[
            {'model': 'opus', 'model_id': 'opus-1', 'started_at': _at(2)},
            {'model': 'opus', 'model_id': 'opus-2', 'started_at': _at(3)},
        ])

        rows = _run(db, model_id_first_uses())

        assert sorted((row.model_id, row.first_started_at) for row in rows) == [
            ('opus-1', _at(2)), ('opus-2', _at(3)),
        ]

    def test_an_invocations_table_without_model_id_reads_no_rows(self, tmp_path):
        db = _raw_store(
            tmp_path / 'runs.db',
            'CREATE TABLE invocations (id INTEGER PRIMARY KEY, model TEXT, started_at TEXT)',
            f"INSERT INTO invocations (model, started_at) VALUES ('opus', '{_at(1)}')",
        )

        assert read_runs_db(db, model_id_first_uses()) == Read([])

    def test_a_store_with_no_invocations_table_reads_no_rows(self, tmp_path):
        db = _raw_store(tmp_path / 'runs.db', 'CREATE TABLE other (x INTEGER)')

        assert read_runs_db(db, model_id_first_uses()) == Read([])
