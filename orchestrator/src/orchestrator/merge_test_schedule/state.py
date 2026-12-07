"""The schedule's store, data/orchestrator/merge_test_schedule.db, and the snapshot read from it.

Contract: plans/rotating-merge-test-schedule-prd.md §6.3. Deleting the file is a cold start and a read never
creates it. Moves of main are ``main_move`` rows: rows sharing a run key are one move, a row with no run key is
an advance the lane did not make, and the commits above the newest row are one more advance of one request.
Every coroutine here runs its sqlite and git work off the loop thread; a degraded read returns a
``ScheduleUnavailable`` with a WARNING and never raises.
"""
from __future__ import annotations

import asyncio
import logging
import sqlite3
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from shared.project_layout import orchestrator_data_dir
from shared.whole_tree_guard_family import is_whole_tree_guard_module

from orchestrator.flake_ledger import FlakeOccurrenceRow, FlakeVerdict
from orchestrator.merge_test_schedule.git_reads import ScheduleGit
from orchestrator.merge_test_schedule.model import Mode
from orchestrator.merge_test_schedule.plan import (
    FileState,
    MergeTestSelection,
    ScheduleSnapshot,
    ScheduleUnavailable,
    ScheduleUnavailableReason,
    enumerate_test_files,
    excluded_bits,
    is_under_module,
    uncovered_moves,
)
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.verify_plan import FileKind, classify_file

if TYPE_CHECKING:
    from orchestrator.config import ModuleConfig
    from orchestrator.merge_lane.tested_tree import TestedTree

logger = logging.getLogger(__name__)

_HELPER_KINDS = frozenset({FileKind.CONFTEST, FileKind.TEST_DATA})

_SCHEMA = """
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
    PRIMARY KEY (run_key, file)
);
CREATE TABLE IF NOT EXISTS leak (
    episode_id TEXT PRIMARY KEY,
    file TEXT,
    leak_class TEXT,
    cause_sha TEXT,
    cause_task_id TEXT,
    detected_by TEXT,
    move_seq INTEGER,
    members_exposed INTEGER
);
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

_INSERT_MOVE = (
    'INSERT OR IGNORE INTO main_move '
    '(tip_commit, moved_at, members, run_key, mode, enumeration_digest, excluded_bits) '
    'VALUES (?, ?, ?, ?, ?, ?, ?)'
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
        with conn:
            yield conn
    finally:
        conn.close()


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


_COLD_STORE = _StoreView(coverage={}, moves=(), cursor=0, guard_flags={})


def _read_store(store: ScheduleStore) -> _StoreView | ScheduleUnavailable:
    try:
        with _reading(store) as conn:
            if conn is None:
                return _COLD_STORE
            coverage = dict(conn.execute('SELECT path, covered_commit FROM file_coverage'))
            moves = tuple(
                _MoveRow(*row) for row in conn.execute('SELECT tip_commit, members, run_key FROM main_move ORDER BY seq')
            )
            cursor_rows = conn.execute('SELECT value FROM rotation_cursor WHERE id = 1').fetchall()
            guards = {blob: bool(flag) for blob, flag in conn.execute('SELECT blob_id, guard FROM guard_flag')}
    except sqlite3.Error as exc:
        return _unavailable(ScheduleUnavailableReason.STATE_UNREADABLE, f'{store.path}: {exc}')
    cursor = cursor_rows[0][0] if cursor_rows else 0
    if type(cursor) is not int:
        return _unavailable(
            ScheduleUnavailableReason.CURSOR_UNAVAILABLE, f'{store.path}: rotation_cursor holds {cursor!r}',
        )
    return _StoreView(coverage=coverage, moves=moves, cursor=cursor, guard_flags=guards)


@dataclass(frozen=True)
class _History:
    """The tree's tip, its root's first-parent listing (index 0 is the root) and what the tree changes."""

    tip: str
    root: str
    listing: tuple[str, ...]
    entries: Mapping[str, str]
    tree_diff: frozenset[str]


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
    listing = git.first_parent(root, history_cap)
    entries = git.tree_entries(tip)
    tree_diff = git.changed_paths(root, tip)
    if listing is None or entries is None or tree_diff is None:
        return _unavailable(
            ScheduleUnavailableReason.TIP_UNRESOLVED, f'git could not list the history of {root} or the tree of {tip}',
        )
    return _History(tip=tip, root=root, listing=listing, entries=entries, tree_diff=tree_diff)


@dataclass(frozen=True)
class _MainLine:
    """The recorded moves placed on a first-parent listing; a larger index is older."""

    index_of: Mapping[str, int]
    placed: tuple[tuple[int, _MoveRow], ...]
    newest_recorded: int

    def position(self, git: ScheduleGit, root: str, commit: str) -> int | None:
        """Where a commit's coverage sits: its merge-base with the root, on the listing."""
        if commit in self.index_of:
            return self.index_of[commit]
        base = git.merge_base(commit, root)
        return None if base is None else self.index_of.get(base)

    def rows_above(self, position: int) -> tuple[_MoveRow, ...]:
        return tuple(row for index, row in self.placed if index < position)

    def unrecorded_above(self, position: int) -> int:
        """One advance of one request when commits newer than both the position and every row exist."""
        return 1 if min(position, self.newest_recorded) > 0 else 0


def _main_line(moves: Sequence[_MoveRow], listing: Sequence[str]) -> _MainLine:
    index_of = {commit: index for index, commit in enumerate(listing)}
    placed = tuple((index_of[row.tip_commit], row) for row in moves if row.tip_commit in index_of)
    newest = min((index for index, _row in placed), default=len(listing))
    return _MainLine(index_of=index_of, placed=placed, newest_recorded=newest)


def _top_segment_diff(git: ScheduleGit, line: _MainLine, history: _History) -> frozenset[str] | None:
    """What the advances above the newest recorded move changed; empty when no recorded move is listed."""
    if line.newest_recorded in (0, len(history.listing)):
        return frozenset()
    return git.changed_paths(history.listing[line.newest_recorded], history.root)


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
    position = line.position(git, history.root, commit)
    if position is None:
        return _CoveredAt(uncovered_members=None, uncovered_moves=None, changed_since=changed_since)
    rows = line.rows_above(position)
    unrecorded = line.unrecorded_above(position)
    return _CoveredAt(
        uncovered_members=new_members + sum(row.members for row in rows) + unrecorded,
        uncovered_moves=uncovered_moves(position, (row.run_key for row in rows), unrecorded, in_flight_below),
        changed_since=changed_since,
    )


def _owning_module(path: str, prefixes: frozenset[str]) -> str | None:
    """The deepest module prefix holding *path*; the root module when no deeper one does."""
    parts = path.split('/')
    for depth in range(len(parts) - 1, 0, -1):
        candidate = '/'.join(parts[:depth])
        if candidate in prefixes:
            return candidate
    return next((root for root in ('.', '') if root in prefixes), None)


def _helper_changed_modules(changed: frozenset[str], module_configs: Sequence[ModuleConfig]) -> frozenset[str]:
    prefixes = frozenset(module.prefix.strip('/') for module in module_configs)
    helpers = (path for path in changed if classify_file(path, None) in _HELPER_KINDS)
    return frozenset(module for module in (_owning_module(path, prefixes) for path in helpers) if module is not None)


def _red_candidates(test_id: str, enumerated: frozenset[str], by_suffix: Mapping[str, frozenset[str]]) -> frozenset[str]:
    """Every enumerated file a flake-ledger test id can name; an ambiguous id names them all."""
    parts = test_id.split('::')
    if len(parts) >= 2 and not parts[0].endswith('.py') and parts[1].endswith('.py'):
        module = parts[0].strip('/')
        qualified = parts[1] if module in ('', '.') else f'{module}/{parts[1]}'
        return frozenset({qualified}) & enumerated
    return by_suffix.get(parts[0], frozenset())


def _suffix_index(enumeration: Sequence[str]) -> dict[str, frozenset[str]]:
    index: defaultdict[str, set[str]] = defaultdict(set)
    for path in enumeration:
        segments = path.split('/')
        for start in range(len(segments)):
            index['/'.join(segments[start:])].add(path)
    return {suffix: frozenset(paths) for suffix, paths in index.items()}


def _observed_at(row: FlakeOccurrenceRow) -> datetime | None:
    try:
        observed = datetime.fromisoformat(row.observed_at)
    except ValueError:
        logger.warning('merge test schedule: flake row %s has an unreadable observed_at %r', row.id, row.observed_at)
        return None
    return observed if observed.tzinfo is not None else observed.replace(tzinfo=UTC)


def _last_red_at(flake_rows: Sequence[FlakeOccurrenceRow], enumeration: Sequence[str]) -> dict[str, datetime]:
    enumerated = frozenset(enumeration)
    by_suffix = _suffix_index(enumeration)
    newest: dict[str, datetime] = {}
    for row in flake_rows:
        observed = _observed_at(row) if row.verdict == FlakeVerdict.fails_in_isolation else None
        if observed is None:
            continue
        for path in _red_candidates(row.test_id, enumerated, by_suffix):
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
    config: MergeTestScheduleConfig,
) -> ScheduleSnapshot | ScheduleUnavailable:
    if not any(module.test_command for module in module_configs):
        return _unavailable(
            ScheduleUnavailableReason.NO_MODULE_PLAN,
            f'none of the {len(module_configs)} merge modules has a test_command',
        )
    history = _read_history(git, tree, config.history_cap_commits)
    if isinstance(history, ScheduleUnavailable):
        return history
    view = _read_store(store)
    if isinstance(view, ScheduleUnavailable):
        return view
    line = _main_line(view.moves, history.listing)
    top_diff = _top_segment_diff(git, line, history)
    if top_diff is None:
        return _unavailable(
            ScheduleUnavailableReason.TIP_UNRESOLVED, f'git could not diff the advances above the newest move to {history.root}',
        )
    enumeration = enumerate_test_files(history.entries)
    new_members = len(tree.members)
    covered = {
        commit: _covered_at(git, commit, history, line, new_members, in_flight_below)
        for commit in sorted({view.coverage[path] for path in enumeration if path in view.coverage})
    }
    reds = _last_red_at(flake_rows, enumeration)
    files = tuple(
        _file_state(
            path,
            history,
            covered[view.coverage[path]] if path in view.coverage else _NOT_COVERED,
            reds.get(path),
            view.guard_flags,
            config.gate_only_modules,
        )
        for path in enumeration
    )
    return ScheduleSnapshot(
        tip_commit=history.tip,
        new_members=new_members,
        cursor=view.cursor,
        files=files,
        helper_changed_modules=_helper_changed_modules(top_diff, module_configs),
        root_input_changed=bool(set(config.root_inputs) & (history.tree_diff | top_diff)),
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
) -> ScheduleSnapshot | ScheduleUnavailable:
    """Everything plan_selection needs about *tree*, from the store, git and the flake ledger's rows."""
    return await asyncio.to_thread(
        _read_snapshot_sync,
        store, git, tuple(flake_rows), tree, in_flight_below, tuple(module_configs), must_run, full_breadth, now, config,
    )


def _record_verdict_sync(
    store: ScheduleStore,
    selection: MergeTestSelection | None,
    credited: Mapping[str, frozenset[str]],
    tip_commit: str,
    run_key: str,
    now: datetime,
) -> None:
    excluded = frozenset() if selection is None else selection.excluded
    paths = sorted(frozenset().union(*credited.values()) - excluded)
    with _writing(store) as conn:
        conn.executemany(
            'INSERT INTO file_coverage (path, covered_commit, covered_at, run_key) VALUES (?, ?, ?, ?) '
            'ON CONFLICT (path) DO UPDATE SET covered_commit = excluded.covered_commit, '
            'covered_at = excluded.covered_at, run_key = excluded.run_key',
            [(path, tip_commit, now.isoformat(), run_key) for path in paths],
        )


async def record_verdict(
    store: ScheduleStore,
    selection: MergeTestSelection | None,
    credited: Mapping[str, frozenset[str]],
    tip_commit: str,
    run_key: str,
    mode: Mode,
    *,
    now: datetime,
) -> None:
    """Cover the credited files (module to the files that ran) at *tip_commit*; last writer wins.

    A file the selection left out is never credited. Coverage means the same under every *mode*.
    """
    await asyncio.to_thread(_record_verdict_sync, store, selection, credited, tip_commit, run_key, now)


def _record_move_sync(
    store: ScheduleStore,
    tip_commit: str,
    members: int,
    run_key: str,
    mode: Mode,
    selection: MergeTestSelection | None,
    now: datetime,
    moved_from: str | None,
) -> BoundCheck:
    digest, bits = (None, None) if selection is None else (selection.enumeration_digest, excluded_bits(selection))
    moved_at = now.isoformat()
    with _writing(store) as conn:
        newest = conn.execute('SELECT tip_commit FROM main_move ORDER BY seq DESC LIMIT 1').fetchone()
        if moved_from not in (None, tip_commit) and (newest is None or newest[0] != moved_from):
            conn.execute(_INSERT_MOVE, (moved_from, moved_at, 1, None, mode.value, None, None))
        conn.execute(_INSERT_MOVE, (tip_commit, moved_at, members, run_key, mode.value, digest, bits))
    return BoundCheck(breaches=())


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
        _record_move_sync, store, tip_commit, members, run_key, mode, selection, now, moved_from,
    )


def _advance_cursor_sync(store: ScheduleStore) -> int:
    with _writing(store) as conn:
        rows = conn.execute(
            'INSERT INTO rotation_cursor (id, value) VALUES (1, 1) '
            'ON CONFLICT (id) DO UPDATE SET value = value + 1 RETURNING value'
        ).fetchall()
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
        uncached = sorted(wanted - {blob for (blob,) in conn.execute('SELECT blob_id FROM guard_flag')})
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
