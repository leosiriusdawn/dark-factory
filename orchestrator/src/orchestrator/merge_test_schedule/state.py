"""The schedule's store, data/orchestrator/merge_test_schedule.db, and the snapshot read from it.

Contract: plans/rotating-merge-test-schedule-prd.md §6.3. Deleting the file is a cold start and a read never
creates it. Moves of main are ``main_move`` rows: rows sharing a run key are one move, a row with no run key is
an advance the lane did not make, and the commits above the newest row are one more advance of one request.
Every coroutine here runs its sqlite and git work off the loop thread; a degraded read returns a
``ScheduleUnavailable`` with a WARNING and never raises. A naive time is refused where it enters.
"""
from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
import sqlite3
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from shared.project_layout import orchestrator_data_dir
from shared.whole_tree_guard_family import is_whole_tree_guard_module

from orchestrator.flake_ledger import (
    FlakeOccurrenceRow,
    FlakeVerdict,
    ledger_db_path,
    read_occurrences,
)
from orchestrator.merge_test_schedule.git_reads import ScheduleGit
from orchestrator.merge_test_schedule.leaks import DetectedBy, LeakClass, LeakRow
from orchestrator.merge_test_schedule.ledger_ids import LedgerIdIndex
from orchestrator.merge_test_schedule.model import (
    FileClass,
    Mode,
    ModelFit,
    RedSighting,
    joins,
    require_aware,
)
from orchestrator.merge_test_schedule.plan import (
    FileState,
    MergeTestSelection,
    ScheduleSnapshot,
    ScheduleUnavailable,
    ScheduleUnavailableReason,
    enumerate_test_files,
    excluded_bits,
    is_bound_due,
    is_under_module,
    owning_module,
    uncovered_moves,
)
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.verify_plan import FileKind, classify_file

if TYPE_CHECKING:
    from orchestrator.config import ModuleConfig
    from orchestrator.merge_lane.tested_tree import TestedTree

logger = logging.getLogger(__name__)

_HELPER_KINDS = frozenset({FileKind.CONFTEST, FileKind.TEST_DATA})

_LEAK_TABLE = """(
    episode_id TEXT NOT NULL,
    file TEXT NOT NULL,
    leak_class TEXT NOT NULL,
    cause_sha TEXT,
    cause_task_id TEXT,
    detected_by TEXT,
    move_seq INTEGER,
    members_exposed INTEGER,
    first_red_sha TEXT,
    last_green_sha TEXT,
    opened_at TEXT,
    classified_at TEXT,
    closed_at TEXT,
    PRIMARY KEY (episode_id, file)
)"""

_SCHEMA = f"""
CREATE TABLE IF NOT EXISTS file_coverage (
    path TEXT PRIMARY KEY,
    covered_commit TEXT NOT NULL,
    covered_at TEXT NOT NULL,
    run_key TEXT
);
CREATE TABLE IF NOT EXISTS main_move (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    tip_commit TEXT NOT NULL UNIQUE,
    moved_at TEXT NOT NULL,
    members INTEGER NOT NULL,
    run_key TEXT,
    mode TEXT NOT NULL,
    enumeration_digest TEXT,
    excluded_bits TEXT
);
CREATE TABLE IF NOT EXISTS rotation_cursor (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    value INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS model_fit (
    fit_id INTEGER PRIMARY KEY AUTOINCREMENT,
    fitted_at TEXT NOT NULL,
    payload TEXT NOT NULL,
    source_counts TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS would_leak (
    run_key TEXT NOT NULL,
    file TEXT NOT NULL,
    cls TEXT,
    cursor INTEGER,
    heat_from_cursor INTEGER,
    settled INTEGER,
    joined_to TEXT,
    observed_at TEXT,
    request_ids TEXT,
    task_ids TEXT,
    PRIMARY KEY (run_key, file)
);
CREATE TABLE IF NOT EXISTS leak {_LEAK_TABLE};
CREATE TABLE IF NOT EXISTS mode_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    tripped_at TEXT,
    trip_reason TEXT,
    rearmed_at TEXT
);
CREATE TABLE IF NOT EXISTS guard_flag (
    blob_id TEXT PRIMARY KEY,
    guard INTEGER NOT NULL
);
"""

_WOULD_LEAK_ADDED_COLUMNS = (('observed_at', 'TEXT'), ('request_ids', 'TEXT'), ('task_ids', 'TEXT'))

_LEAK_COLUMNS = (
    'episode_id', 'file', 'leak_class', 'cause_sha', 'cause_task_id', 'detected_by', 'move_seq', 'members_exposed',
    'first_red_sha', 'last_green_sha', 'opened_at', 'classified_at', 'closed_at',
)
_LEAK_KEY = ('episode_id', 'file')
_LEAK_COLUMNS_BEFORE_THE_KEY_CHANGE = _LEAK_COLUMNS[:8]

_INSERT_MOVE = (
    'INSERT OR IGNORE INTO main_move '
    '(tip_commit, moved_at, members, run_key, mode, enumeration_digest, excluded_bits) '
    'VALUES (?, ?, ?, ?, ?, ?, ?)'
)


@dataclass(frozen=True)
class _StateParams:
    """The config leaves this module reads, copied at a call's entry so a live reload cannot split one call."""

    history_cap_commits: int
    bound_main_moves: int
    gate_only_modules: tuple[str, ...]
    root_inputs: frozenset[str]


def _state_params(config: MergeTestScheduleConfig) -> _StateParams:
    return _StateParams(
        history_cap_commits=config.history_cap_commits,
        bound_main_moves=config.bound_main_moves,
        gate_only_modules=tuple(config.gate_only_modules),
        root_inputs=frozenset(config.root_inputs),
    )


@dataclass(frozen=True)
class ScheduleStore:
    path: Path
    busy_timeout_ms: int = 5000


@dataclass(frozen=True)
class BoundBreach:
    path: str
    uncovered: int | None
    bound: int


@dataclass(frozen=True)
class BoundCheck:
    breaches: tuple[BoundBreach, ...]


def schedule_db_path(project_root: Path) -> Path:
    return orchestrator_data_dir(project_root) / 'merge_test_schedule.db'


@contextmanager
def _reading(store: ScheduleStore) -> Iterator[sqlite3.Connection | None]:
    """A read-only connection in one read transaction; None when the store does not exist yet."""
    if not store.path.exists():
        yield None
        return
    conn = sqlite3.connect(
        f'{store.path.resolve().as_uri()}?mode=ro',
        uri=True,
        timeout=store.busy_timeout_ms / 1000,
        isolation_level=None,
    )
    try:
        conn.execute('BEGIN')
        yield conn
    finally:
        conn.close()


@contextmanager
def _writing(store: ScheduleStore) -> Iterator[sqlite3.Connection]:
    """A connection on a provisioned store, committed when the block completes."""
    store.path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(store.path, timeout=store.busy_timeout_ms / 1000)
    try:
        conn.executescript(_SCHEMA)
        _migrate(conn)
        with conn:
            yield conn
    finally:
        conn.close()


def _columns(conn: sqlite3.Connection, table: str) -> frozenset[str]:
    return frozenset(row[1] for row in conn.execute(f'PRAGMA table_info({table})'))


def _migrate(conn: sqlite3.Connection) -> None:
    """Give a store made by an earlier schema what it lacks, keeping its rows."""
    present = _columns(conn, 'would_leak')
    for name, kind in _WOULD_LEAK_ADDED_COLUMNS:
        if name not in present:
            conn.execute(f'ALTER TABLE would_leak ADD COLUMN {name} {kind}')
    _migrate_leak(conn)


def _leak_key(conn: sqlite3.Connection) -> tuple[str, ...]:
    """The leak table's primary-key columns in key order."""
    keyed = sorted((row[5], row[1]) for row in conn.execute('PRAGMA table_info(leak)') if row[5])
    return tuple(name for _, name in keyed)


def _migrate_leak(conn: sqlite3.Connection) -> None:
    """Rebuild a leak table keyed by episode_id alone to the (episode_id, file) key, in one write transaction.

    A row the new key or its NOT NULL columns cannot hold is dropped with a WARNING.
    """
    if _leak_key(conn) == _LEAK_KEY:
        return
    carried = ', '.join(_LEAK_COLUMNS_BEFORE_THE_KEY_CHANGE)
    conn.execute('BEGIN IMMEDIATE')
    try:
        if _leak_key(conn) != _LEAK_KEY:
            conn.execute(f'CREATE TABLE leak_rebuilt {_LEAK_TABLE}')
            kept = conn.execute(f'INSERT OR IGNORE INTO leak_rebuilt ({carried}) SELECT {carried} FROM leak').rowcount
            held = conn.execute('SELECT COUNT(*) FROM leak').fetchone()[0]
            conn.execute('DROP TABLE leak')
            conn.execute('ALTER TABLE leak_rebuilt RENAME TO leak')
            if kept != held:
                logger.warning('merge test schedule: the leak key change dropped %d of %d rows', held - kept, held)
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


def _unavailable(reason: ScheduleUnavailableReason, detail: str) -> ScheduleUnavailable:
    logger.warning('merge test schedule unavailable (%s): %s', reason.value, detail)
    return ScheduleUnavailable(reason, detail)


@dataclass(frozen=True)
class _MoveRow:
    tip_commit: str
    members: int
    run_key: str | None


@dataclass(frozen=True)
class _StoreView:
    coverage: Mapping[str, str]
    moves: tuple[_MoveRow, ...]
    cursor: int
    guard_flags: Mapping[str, bool]
    unheated_since: Mapping[str, datetime]


_COLD_STORE = _StoreView(coverage={}, moves=(), cursor=0, guard_flags={}, unheated_since={})


_AMONG = 'IN (SELECT value FROM json_each(?))'


def _among(keys: Iterable[str]) -> tuple[str]:
    """The one parameter of an ``_AMONG`` clause: *keys* as a JSON array."""
    return (json.dumps(list(keys)),)


def _coverage(conn: sqlite3.Connection, paths: Iterable[str]) -> dict[str, str]:
    """The covered commit of each of *paths* that has one."""
    return dict(conn.execute(f'SELECT path, covered_commit FROM file_coverage WHERE path {_AMONG}', _among(paths)))


def _moves(conn: sqlite3.Connection, listing: Iterable[str]) -> tuple[_MoveRow, ...]:
    """The recorded moves to a commit on *listing*, oldest first; no other row can be placed on it."""
    rows = conn.execute(
        f'SELECT tip_commit, members, run_key FROM main_move WHERE tip_commit {_AMONG} ORDER BY seq', _among(listing),
    )
    return tuple(_MoveRow(*row) for row in rows)


def _guard_flags(conn: sqlite3.Connection, blob_ids: Iterable[str]) -> dict[str, bool]:
    """The cached guard flag of each of *blob_ids* that has one."""
    rows = conn.execute(f'SELECT blob_id, guard FROM guard_flag WHERE blob_id {_AMONG}', _among(blob_ids))
    return {blob: bool(flag) for blob, flag in rows}


def _read_row(store: ScheduleStore, sql: str, args: tuple[str, ...] = ()) -> tuple[Any, ...] | None:
    """One row from the store, or None when the store or the row does not exist; sqlite errors propagate."""
    with _reading(store) as conn:
        return None if conn is None else conn.execute(sql, args).fetchone()


@dataclass(frozen=True)
class _History:
    """The tree's tip, the first-parent listing moves are placed on (index 0 is main_base) and what the tree changes.

    ``tree_diff`` runs from the root, a superset of what the tree changes above main_base.
    """

    tip: str
    main_base: str
    """The tree's newest commit main already holds: its last landed built-on member, else its root (PRD §6.3)."""
    landed_members: int
    """How many of the tree's members main already holds: those up to and including main_base's."""
    listing: tuple[str, ...]
    entries: Mapping[str, str]
    tree_diff: frozenset[str]


@dataclass(frozen=True)
class _MainBase:
    commit: str
    landed_members: int


def _main_base(git: ScheduleGit, tree: TestedTree, root: str, history_cap: int) -> _MainBase | ScheduleUnavailable:
    """The tree's newest built-on member whose merge commit is on main's first-parent line, else *root*.

    A stacked tree keeps the root of the bottom of its stack, so the entries it was built on that have landed
    since sit above that root. A tree with no built-on member reads no git; one whose main git cannot list is
    unavailable rather than counted on the root, which would leave those landed entries' moves out.
    """
    if all(member.own for member in tree.members):
        return _MainBase(commit=root, landed_members=0)
    head = git.main_head()
    main_line = None if head is None else git.first_parent(head, history_cap)
    if main_line is None:
        return _unavailable(
            ScheduleUnavailableReason.TIP_UNRESOLVED,
            f'git could not list main to find which built-on members of {tree.verified_commit} have landed',
        )
    on_main = frozenset(main_line)
    landed = max(
        (position + 1 for position, member in enumerate(tree.members) if not member.own and member.merge_commit in on_main),
        default=0,
    )
    return _MainBase(commit=tree.members[landed - 1].merge_commit if landed else root, landed_members=landed)


def _read_history(git: ScheduleGit, tree: TestedTree, history_cap: int) -> _History | ScheduleUnavailable:
    if tree.root_commit is None:
        return _unavailable(ScheduleUnavailableReason.TIP_UNRESOLVED, 'the tested tree has no root commit')
    tip = git.resolve_commit(tree.verified_commit)
    root = git.resolve_commit(tree.root_commit)
    if tip is None or root is None:
        return _unavailable(
            ScheduleUnavailableReason.TIP_UNRESOLVED,
            f'verified commit {tree.verified_commit} or root {tree.root_commit} does not resolve',
        )
    base = _main_base(git, tree, root, history_cap)
    if isinstance(base, ScheduleUnavailable):
        return base
    listing = git.first_parent(base.commit, history_cap)
    entries = git.tree_entries(tip)
    tree_diff = git.changed_paths(root, tip)
    if listing is None or entries is None or tree_diff is None:
        return _unavailable(
            ScheduleUnavailableReason.TIP_UNRESOLVED,
            f'git could not list the history of {base.commit} or the tree of {tip}',
        )
    return _History(
        tip=tip, main_base=base.commit, landed_members=base.landed_members, listing=listing, entries=entries,
        tree_diff=tree_diff,
    )


def _read_store(
    store: ScheduleStore, history: _History, enumeration: Sequence[str], plan_cursor: int | None,
) -> _StoreView | ScheduleUnavailable:
    """The rows bearing on *history*'s tree: its test files' coverage and guard flags, and the moves on its listing.

    Would-leaks are heated at *plan_cursor*, the cursor the plan is made at, or at the stored cursor when None.
    """
    try:
        with _reading(store) as conn:
            if conn is None:
                return _COLD_STORE
            coverage = _coverage(conn, enumeration)
            moves = _moves(conn, history.listing)
            cursor_rows = conn.execute('SELECT value FROM rotation_cursor WHERE id = 1').fetchall()
            guards = _guard_flags(conn, (history.entries[path] for path in enumeration))
            cursor = cursor_rows[0][0] if cursor_rows else 0
            if type(cursor) is not int:
                return _unavailable(
                    ScheduleUnavailableReason.CURSOR_UNAVAILABLE, f'{store.path}: rotation_cursor holds {cursor!r}',
                )
            if plan_cursor is not None:
                cursor = plan_cursor
            unheated = _unheated_since(conn, cursor)
    except sqlite3.Error as exc:
        return _unavailable(ScheduleUnavailableReason.STATE_UNREADABLE, f'{store.path}: {exc}')
    return _StoreView(coverage=coverage, moves=moves, cursor=cursor, guard_flags=guards, unheated_since=unheated)


def _unheated_since(conn: sqlite3.Connection, cursor: int) -> dict[str, datetime]:
    """For each file with a would-leak not yet heated at *cursor*, its earliest such would-leak's time.

    A store without the time column holds no such would-leak.
    """
    if 'observed_at' not in _columns(conn, 'would_leak'):
        return {}
    rows = conn.execute(
        'SELECT file, MIN(observed_at) FROM would_leak '
        'WHERE heat_from_cursor > ? AND observed_at IS NOT NULL GROUP BY file',
        (cursor,),
    )
    since: dict[str, datetime] = {}
    for file, observed_at in rows:
        moment = _parse_time(observed_at)
        if moment is not None:
            since[file] = moment
    return since


def _parse_time(text: str) -> datetime | None:
    try:
        moment = datetime.fromisoformat(text)
    except (TypeError, ValueError):
        logger.warning('merge test schedule: would-leak time %r is unreadable', text)
        return None
    return moment if moment.tzinfo is not None else moment.replace(tzinfo=UTC)


@dataclass(frozen=True)
class _MainLine:
    """The recorded moves placed on a first-parent listing of main, index 0 newest; a larger index is older."""

    listing: tuple[str, ...]
    index_of: Mapping[str, int]
    placed: tuple[tuple[int, _MoveRow], ...]
    newest_recorded: int

    def position(self, git: ScheduleGit, commit: str) -> int | None:
        """The index of the newest listed commit that is *commit* or its ancestor; None when none is or git fails.

        Ancestry is monotone along a first-parent listing, so a binary search over it is exact.
        """
        if commit in self.index_of:
            return self.index_of[commit]
        newer, older = 0, len(self.listing)
        while newer < older:
            middle = (newer + older) // 2
            answer = git.is_ancestor(self.listing[middle], commit)
            if answer is None:
                return None
            if answer:
                older = middle
            else:
                newer = middle + 1
        return None if newer == len(self.listing) else newer

    def rows_above(self, position: int) -> tuple[_MoveRow, ...]:
        return tuple(row for index, row in self.placed if index < position)

    def unrecorded_above(self, position: int) -> int:
        """One advance of one request when commits newer than both the position and every row exist."""
        return 1 if min(position, self.newest_recorded) > 0 else 0


def _main_line(moves: Sequence[_MoveRow], listing: Sequence[str]) -> _MainLine:
    index_of = {commit: index for index, commit in enumerate(listing)}
    placed = tuple((index_of[row.tip_commit], row) for row in moves if row.tip_commit in index_of)
    newest = min((index for index, _row in placed), default=len(listing))
    return _MainLine(listing=tuple(listing), index_of=index_of, placed=placed, newest_recorded=newest)


def _top_segment_diff(git: ScheduleGit, line: _MainLine, history: _History) -> frozenset[str] | None:
    """What the advances above the newest recorded move changed; empty when no recorded move is listed."""
    if line.newest_recorded in (0, len(history.listing)):
        return frozenset()
    return git.changed_paths(history.listing[line.newest_recorded], history.main_base)


@dataclass(frozen=True)
class _CoveredAt:
    """What one covered commit means for the files covered there."""

    uncovered_members: int | None
    uncovered_moves: int | None
    changed_since: frozenset[str] | None


_NOT_COVERED = _CoveredAt(uncovered_members=None, uncovered_moves=None, changed_since=frozenset())


def _covered_at(
    git: ScheduleGit, commit: str, history: _History, line: _MainLine, new_members: int, in_flight_below: int,
) -> _CoveredAt:
    changed_since = git.changed_paths(commit, history.tip)
    if changed_since is None:
        logger.warning('merge test schedule: files covered at %s count as changed; git could not diff it', commit)
    position = line.position(git, commit)
    if position is None:
        return _CoveredAt(uncovered_members=None, uncovered_moves=None, changed_since=changed_since)
    rows = line.rows_above(position)
    unrecorded = line.unrecorded_above(position)
    return _CoveredAt(
        uncovered_members=new_members + sum(row.members for row in rows) + unrecorded,
        uncovered_moves=uncovered_moves(position, (row.run_key for row in rows), unrecorded, in_flight_below),
        changed_since=changed_since,
    )


def _helper_changed_modules(changed: frozenset[str], module_configs: Sequence[ModuleConfig]) -> frozenset[str]:
    prefixes = frozenset(module.prefix.strip('/') for module in module_configs)
    helpers = (path for path in changed if classify_file(path, None) in _HELPER_KINDS)
    return frozenset(module for module in (owning_module(path, prefixes) for path in helpers) if module is not None)


def flake_observed_at(row: FlakeOccurrenceRow) -> datetime | None:
    """When a flake-ledger row was observed, aware; a naive stamp reads as UTC, and an unreadable one is logged."""
    try:
        observed = datetime.fromisoformat(row.observed_at)
    except ValueError:
        logger.warning('merge test schedule: flake row %s has an unreadable observed_at %r', row.id, row.observed_at)
        return None
    return observed if observed.tzinfo is not None else observed.replace(tzinfo=UTC)


def _last_red_at(
    flake_rows: Sequence[FlakeOccurrenceRow],
    enumeration: Sequence[str],
    unheated_since: Mapping[str, datetime],
) -> dict[str, datetime]:
    """The newest isolation red of each file; a file's reds at or after its unheated would-leak do not count."""
    index = LedgerIdIndex(enumeration)
    newest: dict[str, datetime] = {}
    for row in flake_rows:
        observed = flake_observed_at(row) if row.verdict == FlakeVerdict.fails_in_isolation else None
        if observed is None:
            continue
        for path in index.files_of(row.test_id):
            if path in unheated_since and observed >= unheated_since[path]:
                continue
            if path not in newest or observed > newest[path]:
                newest[path] = observed
    return newest


def _file_state(
    path: str,
    history: _History,
    covered: _CoveredAt,
    last_red_at: datetime | None,
    guard_flags: Mapping[str, bool],
    gate_only_modules: Sequence[str],
) -> FileState:
    changed_since = covered.changed_since
    return FileState(
        path=path,
        uncovered_members=covered.uncovered_members,
        uncovered_moves=covered.uncovered_moves,
        last_red_at=last_red_at,
        guard=guard_flags.get(history.entries[path], True),
        gate_only=any(is_under_module(path, module) for module in gate_only_modules),
        changed=path in history.tree_diff or changed_since is None or path in changed_since,
    )


def _read_snapshot_sync(
    store: ScheduleStore,
    git: ScheduleGit,
    flake_rows: Sequence[FlakeOccurrenceRow],
    tree: TestedTree,
    in_flight_below: int,
    module_configs: Sequence[ModuleConfig],
    must_run: frozenset[str],
    full_breadth: bool,
    now: datetime,
    params: _StateParams,
    plan_cursor: int | None,
) -> ScheduleSnapshot | ScheduleUnavailable:
    if not any(module.test_command for module in module_configs):
        return _unavailable(
            ScheduleUnavailableReason.NO_MODULE_PLAN,
            f'none of the {len(module_configs)} merge modules has a test_command',
        )
    history = _read_history(git, tree, params.history_cap_commits)
    if isinstance(history, ScheduleUnavailable):
        return history
    enumeration = enumerate_test_files(history.entries)
    view = _read_store(store, history, enumeration, plan_cursor)
    if isinstance(view, ScheduleUnavailable):
        return view
    line = _main_line(view.moves, history.listing)
    top_diff = _top_segment_diff(git, line, history)
    if top_diff is None:
        return _unavailable(
            ScheduleUnavailableReason.TIP_UNRESOLVED,
            f'git could not diff the advances above the newest move to {history.main_base}',
        )
    new_members = len(tree.members) - history.landed_members
    covered = {
        commit: _covered_at(git, commit, history, line, new_members, in_flight_below)
        for commit in sorted({view.coverage[path] for path in enumeration if path in view.coverage})
    }
    reds = _last_red_at(flake_rows, enumeration, view.unheated_since)
    files = tuple(
        _file_state(
            path,
            history,
            covered[view.coverage[path]] if path in view.coverage else _NOT_COVERED,
            reds.get(path),
            view.guard_flags,
            params.gate_only_modules,
        )
        for path in enumeration
    )
    return ScheduleSnapshot(
        tip_commit=history.tip,
        new_members=new_members,
        cursor=view.cursor,
        files=files,
        helper_changed_modules=_helper_changed_modules(top_diff, module_configs),
        tree_helper_changed_modules=_helper_changed_modules(history.tree_diff, module_configs),
        root_input_changed=bool(params.root_inputs & (history.tree_diff | top_diff)),
        must_run=must_run,
        full_breadth=full_breadth,
        taken_at=now,
    )


async def read_snapshot(
    store: ScheduleStore,
    git: ScheduleGit,
    flake_rows: Sequence[FlakeOccurrenceRow],
    tree: TestedTree,
    in_flight_below: int,
    module_configs: Sequence[ModuleConfig],
    must_run: frozenset[str],
    full_breadth: bool,
    now: datetime,
    *,
    config: MergeTestScheduleConfig,
    cursor: int | None = None,
) -> ScheduleSnapshot | ScheduleUnavailable:
    """Everything plan_selection needs about *tree*, from the store, git and the flake ledger's rows.

    The snapshot is taken at *cursor*, the dispatch cursor the plan is made at, or at the stored cursor when
    None; a would-leak heats by it, so a re-plan at a dispatch's cursor sees what the dispatch saw (S6).
    A naive *now* is a caller's bug, not a degraded read, so it raises ValueError before any read.
    """
    require_aware('read_snapshot now', now)
    return await asyncio.to_thread(
        _read_snapshot_sync,
        store, git, tuple(flake_rows), tree, in_flight_below, tuple(module_configs), must_run, full_breadth, now,
        _state_params(config), cursor,
    )


def _line_of_main(git: ScheduleGit, history_cap: int) -> _MainLine | None:
    """Main's first-parent line from its current head, with no recorded moves; None when git cannot list it."""
    head = git.main_head()
    if head is None:
        return None
    listing = git.first_parent(head, history_cap)
    return None if listing is None else _main_line((), listing)


def _held_newer(git: ScheduleGit, held: Mapping[str, str], tip_commit: str, history_cap: int) -> frozenset[str]:
    """The paths whose held covered commit is placed strictly newer on main than *tip_commit*; none if unplaced."""
    if not held:
        return frozenset()
    line = _line_of_main(git, history_cap)
    if line is None:
        return frozenset()
    tip = line.position(git, tip_commit)
    if tip is None or tip == 0:
        return frozenset()
    placed = {commit: line.position(git, commit) for commit in set(held.values())}
    return frozenset(path for path, commit in held.items() if _placed_above(placed[commit], tip))


def _placed_above(position: int | None, other: int) -> bool:
    return position is not None and position < other


def _record_verdict_sync(
    store: ScheduleStore,
    git: ScheduleGit,
    selection: MergeTestSelection | None,
    credited: Mapping[str, frozenset[str]],
    tip_commit: str,
    run_key: str,
    now: datetime,
    params: _StateParams,
) -> None:
    excluded = frozenset() if selection is None else selection.excluded
    paths = sorted(frozenset().union(*credited.values()) - excluded)
    with _writing(store) as conn:
        kept = _held_newer(git, _coverage(conn, paths), tip_commit, params.history_cap_commits)
        conn.executemany(
            'INSERT INTO file_coverage (path, covered_commit, covered_at, run_key) VALUES (?, ?, ?, ?) '
            'ON CONFLICT (path) DO UPDATE SET covered_commit = excluded.covered_commit, '
            'covered_at = excluded.covered_at, run_key = excluded.run_key',
            [(path, tip_commit, now.isoformat(), run_key) for path in paths if path not in kept],
        )


async def record_verdict(
    store: ScheduleStore,
    git: ScheduleGit,
    selection: MergeTestSelection | None,
    credited: Mapping[str, frozenset[str]],
    tip_commit: str,
    run_key: str,
    mode: Mode,
    *,
    now: datetime,
    config: MergeTestScheduleConfig,
) -> None:
    """Cover the credited files (module to the files that ran) at *tip_commit*.

    A verdict placed older on main than a file's held coverage leaves it; otherwise the last writer wins. A file
    the selection left out is never credited. Coverage means the same under every *mode*.
    """
    await asyncio.to_thread(
        _record_verdict_sync, store, git, selection, credited, tip_commit, run_key, now, _state_params(config),
    )


@dataclass(frozen=True)
class WouldLeakRow:
    """One file a record-only selection would have left out of a red verdict that failed on it (§6.5).

    A row written before its time and member columns existed reads them as None and empty.
    """

    run_key: str
    file: str
    cls: str | None
    cursor: int | None
    heat_from_cursor: int | None
    settled: bool
    joined_to: str | None
    observed_at: datetime | None
    request_ids: frozenset[str]
    task_ids: frozenset[str]

    def __post_init__(self) -> None:
        require_aware('WouldLeakRow.observed_at', self.observed_at)

    def sighting(self) -> RedSighting | None:
        if self.observed_at is None:
            return None
        return RedSighting(self.file, self.observed_at, self.request_ids, self.task_ids)


_WOULD_LEAK_COLUMNS = (
    'run_key', 'file', 'cls', 'cursor', 'heat_from_cursor', 'settled', 'joined_to', 'observed_at', 'request_ids',
    'task_ids',
)


def _would_leak_rows(conn: sqlite3.Connection, where: str = '', args: tuple[Any, ...] = ()) -> list[WouldLeakRow]:
    present = _columns(conn, 'would_leak')
    selected = ', '.join(name if name in present else 'NULL' for name in _WOULD_LEAK_COLUMNS)
    rows = conn.execute(f'SELECT {selected} FROM would_leak {where} ORDER BY rowid', args)
    return [_would_leak_from(row) for row in rows]


def _would_leak_from(row: Sequence[Any]) -> WouldLeakRow:
    run_key, file, cls, cursor, heat, settled, joined_to, observed_at, request_ids, task_ids = row
    return WouldLeakRow(
        run_key=run_key,
        file=file,
        cls=cls,
        cursor=cursor,
        heat_from_cursor=heat,
        settled=bool(settled),
        joined_to=joined_to,
        observed_at=None if observed_at is None else _parse_time(observed_at),
        request_ids=frozenset(json.loads(request_ids)) if request_ids else frozenset(),
        task_ids=frozenset(json.loads(task_ids)) if task_ids else frozenset(),
    )


def _joined_to(conn: sqlite3.Connection, row: WouldLeakRow) -> str | None:
    """The earliest unjoined earlier would-leak of the row's file that the catch rule joins it to."""
    later = row.sighting()
    if later is None:
        return None
    candidates = _would_leak_rows(conn, 'WHERE file = ? AND run_key != ? AND joined_to IS NULL', (row.file, row.run_key))
    earlier = sorted(
        (sighting.observed_at, candidate.run_key)
        for candidate in candidates
        if (sighting := candidate.sighting()) is not None and joins(sighting, later)
    )
    return earlier[0][1] if earlier else None


def _record_would_leaks_sync(store: ScheduleStore, rows: Sequence[WouldLeakRow]) -> None:
    with _writing(store) as conn:
        for row in rows:
            conn.execute(
                'INSERT OR IGNORE INTO would_leak '
                '(run_key, file, cls, cursor, heat_from_cursor, settled, joined_to, observed_at, request_ids, task_ids) '
                'VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, ?)',
                (
                    row.run_key, row.file, row.cls, row.cursor, row.heat_from_cursor, _joined_to(conn, row),
                    None if row.observed_at is None else row.observed_at.isoformat(),
                    json.dumps(sorted(row.request_ids)), json.dumps(sorted(row.task_ids)),
                ),
            )


async def record_would_leaks(store: ScheduleStore, rows: Sequence[WouldLeakRow]) -> None:
    """Write *rows* unsettled, in one transaction, each joined to an earlier red by ``model.joins``.

    A row's own ``settled`` and ``joined_to`` are not read: a new row is unsettled and its join is computed.
    A row already written for its run key and file is left as it was.
    """
    await asyncio.to_thread(_record_would_leaks_sync, store, tuple(rows))


def _settle_would_leaks_sync(store: ScheduleStore, run_key: str) -> int:
    with _writing(store) as conn:
        cursor = conn.execute(
            'UPDATE would_leak SET settled = 1 WHERE run_key = ? AND COALESCE(settled, 0) = 0', (run_key,),
        )
    return cursor.rowcount


async def settle_would_leaks(store: ScheduleStore, run_key: str) -> int:
    """Mark *run_key*'s would-leaks settled, once main's probe has answered; returns how many it settled."""
    return await asyncio.to_thread(_settle_would_leaks_sync, store, run_key)


def _read_would_leaks_sync(store: ScheduleStore) -> tuple[WouldLeakRow, ...]:
    with _reading(store) as conn:
        return () if conn is None else tuple(_would_leak_rows(conn))


async def read_would_leaks(store: ScheduleStore) -> tuple[WouldLeakRow, ...]:
    """Every would-leak row in write order; none when the store does not exist, which is never created."""
    return await asyncio.to_thread(_read_would_leaks_sync, store)


def recent_red_rows(project_root: Path, since: datetime) -> list[FlakeOccurrenceRow]:
    """The flake ledger's rows since *since*; none when the project has no runs.db, which is never created.

    Synchronous: call it off the loop thread. The plan CLI and the merge gate both read reds through it.
    """
    ledger = ledger_db_path(project_root)
    return read_occurrences(ledger, since=since.isoformat()) if ledger.exists() else []


def _write_move(
    store: ScheduleStore,
    tip_commit: str,
    members: int,
    run_key: str,
    mode: Mode,
    selection: MergeTestSelection | None,
    now: datetime,
    moved_from: str | None,
) -> None:
    digest, bits = (None, None) if selection is None else (selection.enumeration_digest, excluded_bits(selection))
    moved_at = now.isoformat()
    with _writing(store) as conn:
        newest = conn.execute('SELECT tip_commit FROM main_move ORDER BY seq DESC LIMIT 1').fetchone()
        if moved_from not in (None, tip_commit) and (newest is None or newest[0] != moved_from):
            conn.execute(_INSERT_MOVE, (moved_from, moved_at, 1, None, mode.value, None, None))
        conn.execute(_INSERT_MOVE, (tip_commit, moved_at, members, run_key, mode.value, digest, bits))


def _bound_check(
    store: ScheduleStore,
    git: ScheduleGit,
    tip_commit: str,
    run_key: str,
    left_out: Sequence[str],
    params: _StateParams,
) -> BoundCheck:
    """S2 at the move: every left-out file whose earlier moves, this run key's rows aside, made it bound due."""
    listing = git.first_parent(tip_commit, params.history_cap_commits)
    if listing is None:
        logger.warning('merge test schedule: bound unchecked at %s; every left-out file counts as a breach', tip_commit)
        listing = ()
    with _reading(store) as conn:
        coverage, moves = ({}, ()) if conn is None else (_coverage(conn, left_out), _moves(conn, listing))
    line = _main_line([row for row in moves if row.run_key != run_key], listing)
    covered = {path: coverage[path] for path in left_out if path in coverage}
    positions = {commit: line.position(git, commit) for commit in set(covered.values())}
    breaches = []
    for path in left_out:
        position = positions[covered[path]] if path in covered else None
        rows = () if position is None else line.rows_above(position)
        uncovered = uncovered_moves(position, (row.run_key for row in rows), 0, 0)
        if is_bound_due(uncovered, params.bound_main_moves):
            breaches.append(BoundBreach(path=path, uncovered=uncovered, bound=params.bound_main_moves))
    return BoundCheck(breaches=tuple(breaches))


def _record_move_sync(
    store: ScheduleStore,
    git: ScheduleGit,
    tip_commit: str,
    members: int,
    run_key: str,
    mode: Mode,
    selection: MergeTestSelection | None,
    now: datetime,
    params: _StateParams,
    moved_from: str | None,
) -> BoundCheck:
    _write_move(store, tip_commit, members, run_key, mode, selection, now, moved_from)
    if selection is None:
        return BoundCheck(breaches=())
    return _bound_check(store, git, tip_commit, run_key, sorted(selection.excluded), params)


async def record_move(
    store: ScheduleStore,
    git: ScheduleGit,
    tip_commit: str,
    members: int,
    run_key: str,
    mode: Mode,
    selection: MergeTestSelection | None,
    *,
    now: datetime,
    config: MergeTestScheduleConfig,
    moved_from: str | None = None,
) -> BoundCheck:
    """Record main's advance to *tip_commit*; *moved_from* is main's head before it, when the caller knows it.

    A *moved_from* that is not the newest recorded tip was an advance the lane did not make, so it is recorded
    first with no run key. A tip already recorded writes nothing.
    """
    return await asyncio.to_thread(
        _record_move_sync, store, git, tip_commit, members, run_key, mode, selection, now, _state_params(config),
        moved_from,
    )


@dataclass(frozen=True)
class MainMove:
    """One main_move row: no run key is an advance the lane did not make, no bits a landing with no selection."""

    seq: int
    tip_commit: str
    moved_at: datetime
    members: int
    run_key: str | None
    mode: Mode
    enumeration_digest: str | None
    excluded_bits: str | None

    def __post_init__(self) -> None:
        require_aware('MainMove.moved_at', self.moved_at)


_NEWEST_MOVES = (
    'SELECT seq, tip_commit, moved_at, members, run_key, mode, enumeration_digest, excluded_bits '
    'FROM main_move ORDER BY seq DESC LIMIT ?'
)


def _main_move_from_row(row: Sequence[Any]) -> MainMove:
    seq, tip_commit, moved_at, members, run_key, mode, digest, bits = row
    return MainMove(
        seq=seq, tip_commit=tip_commit, moved_at=datetime.fromisoformat(moved_at), members=members,
        run_key=run_key, mode=Mode(mode), enumeration_digest=digest, excluded_bits=bits,
    )


def _read_newest_moves_sync(store: ScheduleStore, limit: int) -> tuple[MainMove, ...] | ScheduleUnavailable:
    try:
        with _reading(store) as conn:
            rows = [] if conn is None else conn.execute(_NEWEST_MOVES, (limit,)).fetchall()
        return tuple(_main_move_from_row(row) for row in rows)
    except (sqlite3.Error, ValueError) as exc:
        return _unavailable(ScheduleUnavailableReason.STATE_UNREADABLE, f'{store.path}: main_move: {exc!r}')


async def read_newest_moves(store: ScheduleStore, limit: int) -> tuple[MainMove, ...] | ScheduleUnavailable:
    """The newest *limit* moves of main, newest first; none when the store does not exist yet."""
    return await asyncio.to_thread(_read_newest_moves_sync, store, limit)


def _advance_cursor_sync(store: ScheduleStore) -> int | ScheduleUnavailable:
    try:
        with _writing(store) as conn:
            rows = conn.execute(
                'INSERT INTO rotation_cursor (id, value) VALUES (1, 1) '
                'ON CONFLICT (id) DO UPDATE SET value = value + 1 RETURNING value'
            ).fetchall()
    except (sqlite3.Error, OSError) as exc:
        return _unavailable(ScheduleUnavailableReason.CURSOR_UNAVAILABLE, f'{store.path}: {exc}')
    return rows[0][0]


async def advance_cursor(store: ScheduleStore) -> int | ScheduleUnavailable:
    """Move the rotation cursor on by one and return the new value; the first dispatch's cursor is 1."""
    return await asyncio.to_thread(_advance_cursor_sync, store)


def _cache_guard_flags_sync(store: ScheduleStore, git: ScheduleGit, commit: str) -> int:
    entries = git.tree_entries(commit)
    if entries is None:
        logger.warning('merge test schedule: no guard flags cached; git could not list the tree of %s', commit)
        return 0
    wanted = {entries[path] for path in enumerate_test_files(entries)}
    with _writing(store) as conn:
        uncached = sorted(wanted - _guard_flags(conn, wanted).keys())
        contents = git.blobs(uncached)
        if contents is None:
            logger.warning('merge test schedule: no guard flags cached; git could not read the blobs of %s', commit)
            return 0
        conn.executemany(
            'INSERT OR IGNORE INTO guard_flag (blob_id, guard) VALUES (?, ?)',
            [(blob, int(is_whole_tree_guard_module(contents[blob].decode('utf-8', 'replace')))) for blob in uncached],
        )
    return len(uncached)


async def cache_guard_flags(store: ScheduleStore, git: ScheduleGit, commit: str) -> int:
    """Classify the not yet cached test-file blobs of *commit* as whole-tree guards or not; returns how many."""
    return await asyncio.to_thread(_cache_guard_flags_sync, store, git, commit)


def last_green_main_commit(
    store: ScheduleStore, git: ScheduleGit, path: str, *, config: MergeTestScheduleConfig,
) -> str | None:
    """The newest commit on main's first-parent line that *path*'s covered commit descends from; off the loop thread.

    None when the row, main's head or its listing is missing, or the covered commit is placed on no listed commit.
    """
    history_cap = _state_params(config).history_cap_commits
    try:
        row = _read_row(store, 'SELECT covered_commit FROM file_coverage WHERE path = ?', (path,))
    except sqlite3.Error as exc:
        logger.warning('merge test schedule: no last green commit for %s; %s: %s', path, store.path, exc)
        return None
    if row is None:
        return None
    line = _line_of_main(git, history_cap)
    if line is None:
        return None
    position = line.position(git, row[0])
    return None if position is None else line.listing[position]


def left_out_at(store: ScheduleStore, moved_tip: str, path: str) -> bool | None:
    """Whether the move to *moved_tip* left *path* out; None when unknown. Call off the loop thread.

    No mode before leaf C1 leaves a file out, so every recorded move answers False for every path.
    """
    try:
        row = _read_row(store, 'SELECT mode FROM main_move WHERE tip_commit = ?', (moved_tip,))
    except sqlite3.Error as exc:
        logger.warning('merge test schedule: left-out of %s at %s unknown; %s: %s', path, moved_tip, store.path, exc)
        return None
    return None if row is None else False


def _fit_payload(fit: ModelFit) -> str:
    return json.dumps(
        {
            'full_run_seconds': fit.full_run_seconds,
            'seconds': dict(fit.seconds),
            'flake_rate': None if fit.flake_rate is None else dict(fit.flake_rate),
            'hazard': {cls.value: hazard for cls, hazard in fit.hazard.items()},
            'catches': {cls.value: count for cls, count in fit.catches.items()},
        },
        sort_keys=True,
    )


def _fit_from_row(fit_id: int, fitted_at: str, payload: str) -> ModelFit:
    data = json.loads(payload)
    flake_rate = data['flake_rate']
    return ModelFit(
        fit_id=fit_id,
        fitted_at=datetime.fromisoformat(fitted_at),
        full_run_seconds=float(data['full_run_seconds']),
        seconds={str(path): float(seconds) for path, seconds in data['seconds'].items()},
        flake_rate=None if flake_rate is None else {str(path): float(rate) for path, rate in flake_rate.items()},
        hazard={FileClass(cls): float(hazard) for cls, hazard in data['hazard'].items()},
        catches={FileClass(cls): int(count) for cls, count in data['catches'].items()},
    )


def _write_model_fit_sync(store: ScheduleStore, fit: ModelFit, source_counts: Mapping[str, int]) -> ModelFit:
    with _writing(store) as conn:
        inserted = conn.execute(
            'INSERT INTO model_fit (fitted_at, payload, source_counts) VALUES (?, ?, ?)',
            (fit.fitted_at.isoformat(), _fit_payload(fit), json.dumps(dict(source_counts), sort_keys=True)),
        )
    if inserted.lastrowid is None:
        raise sqlite3.DatabaseError(f'{store.path}: model_fit insert returned no row id')
    return dataclasses.replace(fit, fit_id=inserted.lastrowid)


async def write_model_fit(store: ScheduleStore, fit: ModelFit, source_counts: Mapping[str, int]) -> ModelFit:
    """Store *fit* as the newest fit; returns it with its assigned fit_id."""
    return await asyncio.to_thread(_write_model_fit_sync, store, fit, source_counts)


def _read_model_fit_sync(store: ScheduleStore) -> ModelFit | ScheduleUnavailable:
    try:
        row = _read_row(store, 'SELECT fit_id, fitted_at, payload FROM model_fit ORDER BY fit_id DESC LIMIT 1')
    except sqlite3.Error as exc:
        return _unavailable(ScheduleUnavailableReason.STATE_UNREADABLE, f'{store.path}: {exc}')
    if row is None:
        return _unavailable(ScheduleUnavailableReason.NO_MODEL_FIT, f'no model fit is stored in {store.path} yet')
    try:
        return _fit_from_row(*row)
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        return _unavailable(
            ScheduleUnavailableReason.STATE_UNREADABLE, f'model fit {row[0]} in {store.path} does not decode: {exc!r}',
        )


async def read_model_fit(store: ScheduleStore) -> ModelFit | ScheduleUnavailable:
    """The newest stored fit."""
    return await asyncio.to_thread(_read_model_fit_sync, store)


def _read_model_fits_sync(store: ScheduleStore, fit_ids: frozenset[int]) -> Mapping[int, ModelFit] | ScheduleUnavailable:
    try:
        with _reading(store) as conn:
            rows = [] if conn is None or not fit_ids else conn.execute(
                f'SELECT fit_id, fitted_at, payload FROM model_fit WHERE fit_id {_AMONG} ORDER BY fit_id',
                (json.dumps(sorted(fit_ids)),),
            ).fetchall()
    except sqlite3.Error as exc:
        return _unavailable(ScheduleUnavailableReason.STATE_UNREADABLE, f'{store.path}: model_fit: {exc}')
    fits: dict[int, ModelFit] = {}
    for row in rows:
        try:
            fits[row[0]] = _fit_from_row(*row)
        except (ValueError, KeyError, TypeError, AttributeError) as exc:
            return _unavailable(
                ScheduleUnavailableReason.STATE_UNREADABLE, f'model fit {row[0]} in {store.path} does not decode: {exc!r}',
            )
    return fits


async def read_model_fits(store: ScheduleStore, fit_ids: Iterable[int]) -> Mapping[int, ModelFit] | ScheduleUnavailable:
    """The stored fits among *fit_ids*, by id; an id not stored is absent, and a missing store reads as none."""
    return await asyncio.to_thread(_read_model_fits_sync, store, frozenset(fit_ids))


def _leak_time(text: str | None) -> datetime | None:
    return None if text is None else datetime.fromisoformat(text)


def _leak_from(row: Sequence[Any]) -> LeakRow:
    (
        episode_id, file, leak_class, cause_sha, cause_task_id, detected_by, move_seq, members_exposed,
        first_red_sha, last_green_sha, opened_at, classified_at, closed_at,
    ) = row
    return LeakRow(
        episode_id=episode_id, file=file, leak_class=LeakClass(leak_class), cause_sha=cause_sha,
        cause_task_id=cause_task_id, detected_by=None if detected_by is None else DetectedBy(detected_by),
        move_seq=move_seq, members_exposed=members_exposed, first_red_sha=first_red_sha, last_green_sha=last_green_sha, opened_at=_leak_time(opened_at),
        classified_at=_leak_time(classified_at), closed_at=_leak_time(closed_at),
    )


def _leak_rows(conn: sqlite3.Connection, where: str = '', args: tuple[Any, ...] = ()) -> list[LeakRow]:
    """Leak rows in write order; a column a store made before the key change lacks reads as None."""
    present = _columns(conn, 'leak')
    selected = ', '.join(name if name in present else 'NULL' for name in _LEAK_COLUMNS)
    return [_leak_from(row) for row in conn.execute(f'SELECT {selected} FROM leak {where} ORDER BY rowid', args)]


def _iso(moment: datetime | None) -> str | None:
    return None if moment is None else moment.isoformat()


def _open_leak_sync(store: ScheduleStore, row: LeakRow) -> bool:
    with _writing(store) as conn:
        cursor = conn.execute(
            f'INSERT OR IGNORE INTO leak ({", ".join(_LEAK_COLUMNS)}) VALUES ({", ".join("?" * len(_LEAK_COLUMNS))})',
            (
                row.episode_id, row.file, row.leak_class.value, row.cause_sha, row.cause_task_id,
                None if row.detected_by is None else row.detected_by.value, row.move_seq, row.members_exposed,
                row.first_red_sha, row.last_green_sha, _iso(row.opened_at), _iso(row.classified_at),
                _iso(row.closed_at),
            ),
        )
    return cursor.rowcount == 1


async def open_leak(store: ScheduleStore, row: LeakRow) -> bool:
    """Write *row*; False, writing nothing, when its episode and file already have a row."""
    return await asyncio.to_thread(_open_leak_sync, store, row)


_OPEN_LEAK = 'WHERE episode_id = ? AND file = ? AND closed_at IS NULL'
_EPISODE_OPEN = 'WHERE episode_id = ? AND closed_at IS NULL'


def _classify_leak_sync(
    store: ScheduleStore,
    episode_id: str,
    file: str,
    leak_class: LeakClass,
    cause_sha: str | None,
    cause_task_id: str | None,
    move_seq: int | None,
    last_green_sha: str | None,
    classified_at: datetime,
) -> LeakRow | None:
    with _writing(store) as conn:
        conn.execute('BEGIN IMMEDIATE')
        cursor = conn.execute(
            'UPDATE leak SET leak_class = ?, cause_sha = ?, cause_task_id = ?, move_seq = ?, last_green_sha = ?, '
            f'classified_at = ? {_OPEN_LEAK} AND leak_class = ?',
            (
                leak_class.value, cause_sha, cause_task_id, move_seq, last_green_sha, classified_at.isoformat(),
                episode_id, file, LeakClass.PENDING.value,
            ),
        )
        if cursor.rowcount != 1:
            return None
        (classified,) = _leak_rows(conn, _OPEN_LEAK, (episode_id, file))
    return classified


async def classify_leak(
    store: ScheduleStore,
    episode_id: str,
    file: str,
    *,
    leak_class: LeakClass,
    cause_sha: str | None,
    cause_task_id: str | None,
    move_seq: int | None,
    last_green_sha: str | None,
    classified_at: datetime,
) -> LeakRow | None:
    """Class an open PENDING row with its search's findings, returning it classed; None, writing nothing, for any
    other row."""
    require_aware('classify_leak classified_at', classified_at)
    return await asyncio.to_thread(
        _classify_leak_sync, store, episode_id, file, leak_class, cause_sha, cause_task_id, move_seq,
        last_green_sha, classified_at,
    )


def _members_exposed(conn: sqlite3.Connection, move_seq: int | None, moved_sha: str | None) -> int | None:
    """The lane's members landed after the cause's move up to and including the clearing move's."""
    clear = None if moved_sha is None else conn.execute(
        'SELECT seq FROM main_move WHERE tip_commit = ?', (moved_sha,),
    ).fetchone()
    if move_seq is None or clear is None:
        return None
    return conn.execute(
        'SELECT COALESCE(SUM(members), 0) FROM main_move WHERE run_key IS NOT NULL AND seq > ? AND seq <= ?',
        (move_seq, clear[0]),
    ).fetchone()[0]


def _close_leak_sync(
    store: ScheduleStore, episode_id: str, file: str, moved_sha: str | None, closed_at: datetime,
) -> LeakRow | None:
    with _writing(store) as conn:
        conn.execute('BEGIN IMMEDIATE')
        found = _leak_rows(conn, _OPEN_LEAK, (episode_id, file))
        if not found:
            return None
        exposed = _members_exposed(conn, found[0].move_seq, moved_sha)
        conn.execute(
            f'UPDATE leak SET members_exposed = ?, closed_at = ? {_OPEN_LEAK}',
            (exposed, closed_at.isoformat(), episode_id, file),
        )
    return dataclasses.replace(found[0], members_exposed=exposed, closed_at=closed_at)


async def close_leak(
    store: ScheduleStore, episode_id: str, file: str, *, moved_sha: str | None, closed_at: datetime,
) -> LeakRow | None:
    """Close the open row at main's clearing move *moved_sha*, returning it closed; None when no row is open.

    members_exposed is None when the cause's move or the clearing move is not a recorded move.
    """
    require_aware('close_leak closed_at', closed_at)
    return await asyncio.to_thread(_close_leak_sync, store, episode_id, file, moved_sha, closed_at)


def _rekey_leak_episode_sync(store: ScheduleStore, absorbed: str, kept: str) -> tuple[LeakRow, ...]:
    with _writing(store) as conn:
        conn.execute('BEGIN IMMEDIATE')
        held = {row.file for row in _leak_rows(conn, _EPISODE_OPEN, (absorbed,))}
        conn.execute(f'UPDATE OR IGNORE leak SET episode_id = ? {_EPISODE_OPEN}', (kept, absorbed))
        moved = held - {row.file for row in _leak_rows(conn, _EPISODE_OPEN, (absorbed,))}
        return tuple(row for row in _leak_rows(conn, _EPISODE_OPEN, (kept,)) if row.file in moved)


async def rekey_leak_episode(store: ScheduleStore, absorbed: str, kept: str) -> tuple[LeakRow, ...]:
    """Move *absorbed*'s open rows into *kept*, as the book joined the episodes; returns the rows moved.

    A row whose file *kept* already holds stays where it is.
    """
    return await asyncio.to_thread(_rekey_leak_episode_sync, store, absorbed, kept)


def _move_seqs_sync(store: ScheduleStore, commits: tuple[str, ...]) -> dict[str, int]:
    with _reading(store) as conn:
        if conn is None:
            return {}
        return dict(conn.execute(f'SELECT tip_commit, seq FROM main_move WHERE tip_commit {_AMONG}', _among(commits)))


async def move_seqs(store: ScheduleStore, commits: Iterable[str]) -> dict[str, int]:
    """The seq of each of *commits* that is a recorded move's tip; a missing store reads as none."""
    return await asyncio.to_thread(_move_seqs_sync, store, tuple(commits))


def _read_leaks_sync(store: ScheduleStore) -> tuple[LeakRow, ...] | ScheduleUnavailable:
    try:
        with _reading(store) as conn:
            return () if conn is None else tuple(_leak_rows(conn))
    except (sqlite3.Error, ValueError) as exc:
        return _unavailable(ScheduleUnavailableReason.STATE_UNREADABLE, f'{store.path}: leak: {exc!r}')


async def read_leaks(store: ScheduleStore) -> tuple[LeakRow, ...] | ScheduleUnavailable:
    """Every leak row in write order; none when the store does not exist, which is never created."""
    return await asyncio.to_thread(_read_leaks_sync, store)


@dataclass(frozen=True)
class ModeState:
    tripped_at: datetime | None
    trip_reason: str | None
    rearmed_at: datetime | None

    @property
    def tripped(self) -> bool:
        """Tripped by the stop rule and not re-armed since."""
        return self.tripped_at is not None and (self.rearmed_at is None or self.rearmed_at < self.tripped_at)


_UNTRIPPED = ModeState(tripped_at=None, trip_reason=None, rearmed_at=None)


def _read_mode_state_sync(store: ScheduleStore) -> ModeState | ScheduleUnavailable:
    try:
        row = _read_row(store, 'SELECT tripped_at, trip_reason, rearmed_at FROM mode_state WHERE id = 1')
    except sqlite3.Error as exc:
        return _unavailable(ScheduleUnavailableReason.STATE_UNREADABLE, f'{store.path}: {exc}')
    if row is None:
        return _UNTRIPPED
    try:
        return _mode_state_from_row(row)
    except (ValueError, TypeError) as exc:
        return _unavailable(ScheduleUnavailableReason.STATE_UNREADABLE, f'{store.path}: mode_state: {exc!r}')


def _mode_state_from_row(row: Sequence[Any]) -> ModeState:
    tripped_at, trip_reason, rearmed_at = row
    return ModeState(
        tripped_at=None if tripped_at is None else datetime.fromisoformat(tripped_at),
        trip_reason=trip_reason,
        rearmed_at=None if rearmed_at is None else datetime.fromisoformat(rearmed_at),
    )


async def read_mode_state(store: ScheduleStore) -> ModeState | ScheduleUnavailable:
    """The stop rule's trip state; untripped when the store or the row does not exist."""
    return await asyncio.to_thread(_read_mode_state_sync, store)


def effective_mode(configured: Mode, state: ModeState) -> Mode:
    """The mode a dispatch runs under: a tripped stop rule caps the configured mode at log."""
    if not state.tripped:
        return configured
    return min(configured, Mode.LOG, key=list(Mode).index)


@dataclass(frozen=True)
class StoreStatus:
    cursor: int
    latest_fit_id: int | None
    mode_state: ModeState


def read_store_status(store: ScheduleStore) -> StoreStatus | ScheduleUnavailable:
    """The cursor, the newest fit's id and the trip state, in one read; a cold store reads as untouched.

    Synchronous, for a status call on the loop thread: give *store* a short busy timeout.
    """
    try:
        with _reading(store) as conn:
            if conn is None:
                return StoreStatus(cursor=0, latest_fit_id=None, mode_state=_UNTRIPPED)
            cursor_row = conn.execute('SELECT value FROM rotation_cursor WHERE id = 1').fetchone()
            fit_row = conn.execute('SELECT MAX(fit_id) FROM model_fit').fetchone()
            mode_row = conn.execute('SELECT tripped_at, trip_reason, rearmed_at FROM mode_state WHERE id = 1').fetchone()
        mode_state = _UNTRIPPED if mode_row is None else _mode_state_from_row(mode_row)
    except (sqlite3.Error, ValueError, TypeError) as exc:
        return _unavailable(ScheduleUnavailableReason.STATE_UNREADABLE, f'{store.path}: {exc!r}')
    return StoreStatus(
        cursor=0 if cursor_row is None else cursor_row[0],
        latest_fit_id=None if fit_row is None else fit_row[0],
        mode_state=mode_state,
    )
