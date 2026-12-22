"""Write a runs.db for tests: the read model's fixture writer (contract C5).

:func:`write_runs_db_fixture` creates the seven tables the read model queries
(events, task_results, runs, invocations, account_events, scheduler_state,
flake_occurrence) and inserts the given rows, defaulting the NOT NULL columns a row omits, except
events.event_type, which every events row must give. It also creates the
events table's indexes, so a test can check that a query is planned on one.

The DDL here is a CHECKED COPY of the producers' current schemas:

- events: orchestrator/src/orchestrator/event_store.py::_SCHEMA
- task_results, runs, scheduler_state:
  orchestrator/src/orchestrator/run_store.py::_SCHEMA
- invocations, account_events: shared/src/shared/cost_store.py::_SCHEMA
- flake_occurrence: orchestrator/src/orchestrator/flake_ledger.py::_SCHEMA

shared cannot import orchestrator's DDL, so the copy is held to the real
schema by orchestrator/tests/test_runs_read_contract.py, which requires every
(column, declared type) pair here, and every index with its columns, to
appear in a store the real producers wrote (INV-13).

Stdlib-only.
"""
from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import Enum
from pathlib import Path

_BASE_TIME = datetime(2026, 1, 1, tzinfo=UTC)


def _stamp(index: int) -> str:
    """The *index*-th default timestamp: distinct, ascending, aware UTC."""
    return (_BASE_TIME + timedelta(seconds=index)).isoformat()


def _task_id(index: int) -> str:
    return str(index + 1)


@dataclass(frozen=True)
class _Column:
    name: str
    declared_type: str
    constraints: str = ""
    default: object | Callable[[int], object] | None = None
    """A value, a function of the row index, or None for no default."""


@dataclass(frozen=True)
class _Index:
    name: str
    columns: tuple[str, ...]


@dataclass(frozen=True)
class _Table:
    columns: tuple[_Column, ...]
    primary_key: tuple[str, ...] = ()
    """A composite key; a single-column key is in that column's constraints."""
    indexes: tuple[_Index, ...] = ()
    """The producer's indexes on the table, created after its rows are inserted."""


_DEFAULT_RUN_ID = "run-fixture"
_DEFAULT_PROJECT_ID = "project-fixture"

_TABLES: Mapping[str, _Table] = {
    "events": _Table((
        _Column("id", "INTEGER", "PRIMARY KEY AUTOINCREMENT"),
        _Column("timestamp", "TEXT", "NOT NULL", _stamp),
        _Column("run_id", "TEXT", "NOT NULL", _DEFAULT_RUN_ID),
        _Column("task_id", "TEXT"),
        _Column("event_type", "TEXT", "NOT NULL"),
        _Column("phase", "TEXT"),
        _Column("role", "TEXT"),
        _Column("data", "TEXT", "DEFAULT '{}'"),
        _Column("cost_usd", "REAL"),
        _Column("duration_ms", "INTEGER"),
    ), indexes=(
        _Index("idx_events_run", ("run_id",)),
        _Index("idx_events_task", ("run_id", "task_id")),
        _Index("idx_events_type", ("event_type",)),
        _Index("idx_events_ts", ("timestamp",)),
    )),
    "runs": _Table((
        _Column("run_id", "TEXT", "PRIMARY KEY"),
        _Column("project_id", "TEXT", "NOT NULL", _DEFAULT_PROJECT_ID),
        _Column("prd_path", "TEXT"),
        _Column("started_at", "TEXT", "NOT NULL", _stamp),
        _Column("completed_at", "TEXT"),
        _Column("total_tasks", "INTEGER", "DEFAULT 0"),
        _Column("completed", "INTEGER", "DEFAULT 0"),
        _Column("blocked", "INTEGER", "DEFAULT 0"),
        _Column("escalated", "INTEGER", "DEFAULT 0"),
        _Column("total_cost_usd", "REAL", "DEFAULT 0.0"),
        _Column("paused_for_cap", "INTEGER", "DEFAULT 0"),
        _Column("cap_pause_secs", "REAL", "DEFAULT 0.0"),
        _Column("code_sha", "TEXT"),
        _Column("startup_completed_at", "TEXT"),
        _Column("exit_reason", "TEXT"),
    )),
    "task_results": _Table((
        _Column("run_id", "TEXT", "NOT NULL", _DEFAULT_RUN_ID),
        _Column("task_id", "TEXT", "NOT NULL", _task_id),
        _Column("project_id", "TEXT", "NOT NULL", _DEFAULT_PROJECT_ID),
        _Column("title", "TEXT"),
        _Column("outcome", "TEXT", "NOT NULL", "done"),
        _Column("cost_usd", "REAL", "DEFAULT 0.0"),
        _Column("duration_ms", "INTEGER", "DEFAULT 0"),
        _Column("agent_invocations", "INTEGER", "DEFAULT 0"),
        _Column("execute_iterations", "INTEGER", "DEFAULT 0"),
        _Column("verify_attempts", "INTEGER", "DEFAULT 0"),
        _Column("review_cycles", "INTEGER", "DEFAULT 0"),
        _Column("steward_cost_usd", "REAL", "DEFAULT 0.0"),
        _Column("steward_invocations", "INTEGER", "DEFAULT 0"),
        _Column("completed_at", "TEXT"),
        _Column("block_reason", "TEXT"),
        _Column("block_phase", "TEXT"),
        _Column("charter_class", "TEXT"),
    ), primary_key=("run_id", "task_id")),
    "invocations": _Table((
        _Column("id", "INTEGER", "PRIMARY KEY AUTOINCREMENT"),
        _Column("run_id", "TEXT", "NOT NULL", _DEFAULT_RUN_ID),
        _Column("task_id", "TEXT"),
        _Column("project_id", "TEXT", "NOT NULL", _DEFAULT_PROJECT_ID),
        _Column("account_name", "TEXT", "NOT NULL", "account-fixture"),
        _Column("model", "TEXT", "NOT NULL", "model-fixture"),
        _Column("role", "TEXT", "NOT NULL", "role-fixture"),
        _Column("cost_usd", "REAL", "NOT NULL DEFAULT 0.0"),
        _Column("input_tokens", "INTEGER"),
        _Column("output_tokens", "INTEGER"),
        _Column("cache_read_tokens", "INTEGER"),
        _Column("cache_create_tokens", "INTEGER"),
        _Column("duration_ms", "INTEGER", "NOT NULL DEFAULT 0"),
        _Column("capped", "INTEGER", "NOT NULL DEFAULT 0"),
        _Column("started_at", "TEXT", "NOT NULL", _stamp),
        _Column("completed_at", "TEXT", "NOT NULL", _stamp),
        _Column("model_id", "TEXT"),
        _Column("capped_reason", "TEXT"),
        _Column("billing_mode", "TEXT"),
    )),
    "account_events": _Table((
        _Column("id", "INTEGER", "PRIMARY KEY AUTOINCREMENT"),
        _Column("account_name", "TEXT", "NOT NULL", "account-fixture"),
        _Column("event_type", "TEXT", "NOT NULL", "event-fixture"),
        _Column("project_id", "TEXT"),
        _Column("run_id", "TEXT"),
        _Column("details", "TEXT"),
        _Column("created_at", "TEXT", "NOT NULL", _stamp),
    )),
    "scheduler_state": _Table((
        _Column("project_id", "TEXT", "PRIMARY KEY"),
        _Column("pause_reason", "TEXT", "NOT NULL", "paused-fixture"),
        _Column("pause_at", "TEXT", "NOT NULL", _stamp),
        _Column("set_by_run_id", "TEXT", "NOT NULL", _DEFAULT_RUN_ID),
        _Column("ewa_value", "REAL"),
        _Column("pause_class", "TEXT"),
        _Column("hold_owner", "TEXT"),
        _Column("expires_at", "TEXT"),
    )),
    "flake_occurrence": _Table((
        _Column("id", "INTEGER", "PRIMARY KEY AUTOINCREMENT"),
        _Column("observed_at", "TEXT", "NOT NULL", _stamp),
        _Column("test_id", "TEXT", "NOT NULL", "tests/test_fixture.py::test_fixture"),
        _Column("project_id", "TEXT", "NOT NULL", _DEFAULT_PROJECT_ID),
        _Column("verdict", "TEXT", "NOT NULL", "passes_in_isolation"),
        _Column("call_site", "TEXT", "NOT NULL", "merge_gate"),
        _Column("runner", "TEXT"),
        _Column("merge_sha", "TEXT"),
        _Column("task_id", "TEXT"),
        _Column("psi_cpu_some10", "REAL"),
        _Column("detail", "TEXT", "DEFAULT '{}'"),
        _Column("failing_host", "TEXT"),
        _Column("rerun_host", "TEXT"),
    )),
}


def _ddl(table: str) -> str:
    spec = _TABLES[table]
    columns = [
        " ".join(part for part in (c.name, c.declared_type, c.constraints) if part)
        for c in spec.columns
    ]
    if spec.primary_key:
        columns.append(f"PRIMARY KEY ({', '.join(spec.primary_key)})")
    return f"CREATE TABLE {table} ({', '.join(columns)})"


def _stored(value: object) -> object:
    """An enum member as its value, a Mapping or list as JSON, the rest as given."""
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, Mapping | list):
        return json.dumps(value)
    return value


def _complete(table: str, index: int, row: Mapping[str, object]) -> dict[str, object]:
    unknown = sorted(set(row) - {c.name for c in _TABLES[table].columns})
    if unknown:
        raise ValueError(f"runs.db table {table!r} has no column(s) {unknown}")
    completed: dict[str, object] = {}
    for column in _TABLES[table].columns:
        if column.name in row:
            completed[column.name] = _stored(row[column.name])
        elif callable(column.default):
            completed[column.name] = column.default(index)
        elif column.default is not None:
            completed[column.name] = column.default
    return completed


def write_runs_db_fixture(
    path: str | Path,
    *,
    events: Iterable[Mapping[str, object]] = (),
    task_results: Iterable[Mapping[str, object]] = (),
    runs: Iterable[Mapping[str, object]] = (),
    invocations: Iterable[Mapping[str, object]] = (),
    account_events: Iterable[Mapping[str, object]] = (),
    scheduler_state: Iterable[Mapping[str, object]] = (),
    flake_occurrence: Iterable[Mapping[str, object]] = (),
) -> Path:
    """Create a runs.db at *path* holding the given rows; return its path.

    Each row maps column names to values. An omitted NOT NULL column gets a
    default (event timestamps are distinct, ascending, aware UTC), except
    events.event_type, which has none: an events row without it fails the
    insert with sqlite3.IntegrityError. An ``event_type`` may be an
    ``EventType`` member or a plain str; a Mapping ``data`` is stored as
    JSON, a str verbatim. A column the table lacks raises ValueError before
    anything is written; an existing *path* raises FileExistsError. A write
    that fails part-way removes *path* before re-raising, so a retry on the
    same path sees the real error again rather than FileExistsError.
    """
    target = Path(path)
    if target.exists():
        raise FileExistsError(f"refusing to overwrite an existing file: {target}")
    given = {
        "events": events,
        "runs": runs,
        "task_results": task_results,
        "invocations": invocations,
        "account_events": account_events,
        "scheduler_state": scheduler_state,
        "flake_occurrence": flake_occurrence,
    }
    completed = {
        table: [_complete(table, index, row) for index, row in enumerate(rows)]
        for table, rows in given.items()
    }
    target.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(target, isolation_level=None)
    try:
        conn.execute("BEGIN")
        for table, rows in completed.items():
            conn.execute(_ddl(table))
            for row in rows:
                if not row:
                    conn.execute(f"INSERT INTO {table} DEFAULT VALUES")
                    continue
                names = ", ".join(row)
                marks = ", ".join("?" for _ in row)
                conn.execute(
                    f"INSERT INTO {table} ({names}) VALUES ({marks})", tuple(row.values())
                )
            for index in _TABLES[table].indexes:
                conn.execute(
                    f"CREATE INDEX {index.name} ON {table} ({', '.join(index.columns)})"
                )
        conn.execute("COMMIT")
    except BaseException:
        conn.close()
        target.unlink(missing_ok=True)
        raise
    conn.close()
    return target
