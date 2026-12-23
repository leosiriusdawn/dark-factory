"""Open a SQLite store strictly read-only, or refuse naming the mistake (task 5330).

This module owns both halves of a read-only open:

- The generic open. :func:`read_only_uri` is the ONE builder of a ``mode=ro``
  URI, and :func:`connect_readonly` opens any SQLite file on it with SQLite's
  temporary storage held in memory (task 7251).
- The store refusals. :func:`connect_ro` opens a tasks.db or a runs.db
  (:class:`SqliteStore`) or raises a :class:`TaskDbUnreadable` whose
  :class:`TaskDbProblem` says which mistake the reader made, in prose written
  for that store.

What to do with a refusal (surface it, skip that store, degrade and log) is
each caller's policy, not this module's. It imports only the standard library.
"""
from __future__ import annotations

import sqlite3
from collections.abc import Mapping
from enum import Enum
from pathlib import Path


def read_only_uri(path: str | Path) -> str:
    """The percent-encoded ``file:`` URI of *path*, resolved now, with ``?mode=ro``.

    The path is RESOLVED at call time, so a relative one cannot be
    re-resolved against a different cwd by a subprocess or a later chdir,
    which would surface as ``unable to open database file``. It is
    percent-encoded, so a ``#``, ``?`` or ``%`` in the path cannot end the
    path early and drop ``mode=ro``. Open it with ``uri=True``.
    """
    return f"{Path(path).resolve().as_uri()}?mode=ro"


def connect_readonly(path: str | Path) -> sqlite3.Connection:
    """Open *path* on :func:`read_only_uri` with ``PRAGMA temp_store=MEMORY``.

    A read-only reader may have no writable temp directory (an agent sandbox),
    and a sort that outgrows memory would then fail mid-query with ``unable to
    open database file``, which sweep scripts misreport as an unreadable store
    (task 7251). Applies none of :func:`connect_ro`'s refusals.
    """
    conn = sqlite3.connect(read_only_uri(path), uri=True)
    conn.execute("PRAGMA temp_store=MEMORY")
    return conn


class SqliteStore(Enum):
    """Which store :func:`connect_ro` was asked to open; selects the remedy prose."""

    TASKS = "tasks"
    RUNS = "runs"


class TaskDbProblem(Enum):
    """Why :func:`connect_ro` refused a path — the discriminator to branch on.

    An enum member rather than a substring of the message, so callers and
    tests never grow an ad-hoc parser of prose that is free to improve.
    """

    ABSENT = "absent"
    IS_A_DIRECTORY = "is_a_directory"
    EMPTY_STUB = "empty_stub"
    NO_TABLES = "no_tables"
    NOT_A_DATABASE = "not_a_database"


_TASKS_REMEDY = {
    TaskDbProblem.ABSENT: (
        "no such file. The live task store is the MAIN checkout's "
        ".taskmaster/tasks/tasks.db; .taskmaster/ is not tracked in git, so it "
        "never exists inside a worktree. `git worktree list --porcelain` names "
        "the main checkout on its first line."
    ),
    TaskDbProblem.IS_A_DIRECTORY: (
        "a directory, not a file. Two spellings land here: naming the "
        "CONTAINING directory (.taskmaster/tasks) instead of the store inside "
        "it (.taskmaster/tasks/tasks.db), and an EMPTY path string, which "
        "resolves to the current working directory. sqlite opens neither — it "
        "reports `disk I/O error`, which names no path and suggests a failing "
        "disk rather than a mistyped argument."
    ),
    TaskDbProblem.EMPTY_STUB: (
        "0 bytes — an empty stub, not a task store. Opening it read-only would "
        "succeed and then answer `no such table: tasks`. Two things produce "
        "one: the decoy .taskmaster/tasks.db that sits one directory ABOVE the "
        "live .taskmaster/tasks/tasks.db, and a read-write sqlite3.connect of a "
        "path that did not exist."
    ),
    TaskDbProblem.NO_TABLES: (
        "a readable sqlite database with NO tables in it, so every query "
        "against it answers `no such table: tasks`. This is what pointing at "
        "the wrong .db file looks like from the inside — and it is also what "
        "the 0-byte decoy above the live store becomes the moment any process "
        "opens it read-write, which is why size alone cannot catch it."
    ),
    TaskDbProblem.NOT_A_DATABASE: (
        "not a sqlite database at all — its bytes carry no database header, "
        "so no query of any shape will run against it. A reader who lands "
        "here is pointing at something other than a task store; the live one "
        "is the MAIN checkout's .taskmaster/tasks/tasks.db."
    ),
}

_RUNS_WHERE = (
    "The live run store is a project's <project_root>/data/orchestrator/runs.db "
    "(shared/src/shared/project_layout.py::runs_db); data/ is not tracked in "
    "git, so no worktree has one."
)

_RUNS_REMEDY = {
    TaskDbProblem.ABSENT: f"no such file. {_RUNS_WHERE}",
    TaskDbProblem.IS_A_DIRECTORY: (
        "a directory, not a file — probably the CONTAINING data/orchestrator "
        "directory instead of the runs.db inside it, or an EMPTY path string, "
        "which resolves to the current working directory. sqlite would report "
        f"`disk I/O error`, which names no path. {_RUNS_WHERE}"
    ),
    TaskDbProblem.EMPTY_STUB: (
        "0 bytes — an empty stub, not a run store; a read-write "
        "sqlite3.connect of a path that did not exist leaves one behind. "
        f"{_RUNS_WHERE}"
    ),
    TaskDbProblem.NO_TABLES: (
        "a readable sqlite database with NO tables in it, so every query "
        "against it answers `no such table`. This is what pointing at the "
        f"wrong .db file looks like from the inside. {_RUNS_WHERE}"
    ),
    TaskDbProblem.NOT_A_DATABASE: (
        "not a sqlite database at all — its bytes carry no database header, "
        f"so no query of any shape will run against it. {_RUNS_WHERE}"
    ),
}


def _check_remedies_are_total(
    table: Mapping[SqliteStore, Mapping[TaskDbProblem, str]],
) -> Mapping[SqliteStore, Mapping[TaskDbProblem, str]]:
    missing = [
        (store.name, problem.name)
        for store in SqliteStore
        for problem in TaskDbProblem
        if problem not in table.get(store, {})
    ]
    if missing:
        raise RuntimeError(f"_REFUSAL_REMEDY has no prose for (store, problem) {missing}")
    return table


_REFUSAL_REMEDY: Mapping[SqliteStore, Mapping[TaskDbProblem, str]] = (
    _check_remedies_are_total({
        SqliteStore.TASKS: _TASKS_REMEDY,
        SqliteStore.RUNS: _RUNS_REMEDY,
    })
)



TABLE_NAMES_SQL = (
    "SELECT name FROM sqlite_master "
    "WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
)


class TaskDbUnreadable(Exception):
    """*path* is not a readable store, for the structured *reason*.

    Carries the resolved :attr:`path`, a :class:`TaskDbProblem`
    :attr:`reason` and the :class:`SqliteStore` :attr:`store` it was opened
    as; the formatted message is for the human only. The name predates
    runs.db refusals and is kept (task 9800).

    Deliberately NOT a ``sqlite3.Error`` subclass, so a broad
    ``except sqlite3.Error`` cannot swallow the refusal: a caller that means to
    tolerate it must name it.
    """

    def __init__(
        self,
        path: Path,
        reason: TaskDbProblem,
        store: SqliteStore = SqliteStore.TASKS,
    ) -> None:
        self.path = path
        self.reason = reason
        self.store = store
        super().__init__(f"{path}: {_REFUSAL_REMEDY[store][reason]}")


def connect_ro(
    path: str | Path, *, store: SqliteStore = SqliteStore.TASKS
) -> sqlite3.Connection:
    """Open *path* strictly read-only, or refuse with :class:`TaskDbUnreadable`.

    Raises rather than returning a connection whose first query answers
    ``no such table: tasks`` — an error that reads as "this store is empty"
    when it in fact means "you are looking at the wrong file".

    A store that cannot be OPENED for some other reason — permissions, a lock,
    a file that vanished mid-call — propagates as the original
    :class:`sqlite3.Error`. Only sqlite's own ``SQLITE_NOTADB`` becomes a
    refusal, because only that code means the bytes are not a database;
    ``SQLITE_IOERR`` for a directory is caught EARLIER, by ``is_dir()``, since
    that code is indistinguishable from a genuinely failing disk;
    :class:`sqlite3.OperationalError` is a SUBCLASS of
    :class:`sqlite3.DatabaseError`, so branching on the exception class would
    report every unreadable store as "not a database".

    *store* selects the refusal prose only; the checks are the same for
    every store. It opens through :func:`connect_readonly`.
    """
    resolved = Path(path).resolve()
    if not resolved.exists():
        raise TaskDbUnreadable(resolved, TaskDbProblem.ABSENT, store)
    if resolved.is_dir():
        raise TaskDbUnreadable(resolved, TaskDbProblem.IS_A_DIRECTORY, store)
    if resolved.stat().st_size == 0:
        raise TaskDbUnreadable(resolved, TaskDbProblem.EMPTY_STUB, store)

    conn = connect_readonly(resolved)
    try:
        first_table = conn.execute(f"{TABLE_NAMES_SQL} LIMIT 1").fetchone()
    except sqlite3.DatabaseError as exc:
        conn.close()
        if exc.sqlite_errorcode != sqlite3.SQLITE_NOTADB:
            raise
        raise TaskDbUnreadable(
            resolved, TaskDbProblem.NOT_A_DATABASE, store
        ) from exc
    if first_table is None:
        conn.close()
        raise TaskDbUnreadable(resolved, TaskDbProblem.NO_TABLES, store)
    return conn
