"""The schedule store and the snapshot read from it, over real sqlite and real git.

Store contents are seeded only through state.py's public writers; the raw sqlite3 and byte
writes below build the corrupt-store fixtures the unavailable reasons need.
"""
from __future__ import annotations

import dataclasses
import os
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pytest
from _merge_test_schedule_fit import model_fit
from _merge_test_schedule_fixtures import SchedRepo, module_configs, stacked_tree, tree_for
from shared.whole_tree_guard_family import WHOLE_TREE_GUARD_MARKER

from orchestrator.config import ModuleConfig
from orchestrator.flake_ledger import FlakeOccurrenceRow, FlakeVerdict, ledger_db_path
from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.merge_test_schedule.leaks import DetectedBy, LeakClass, LeakRow
from orchestrator.merge_test_schedule.model import (
    PRICED_CLASSES,
    FileClass,
    Mode,
    ModelFit,
    RunReason,
)
from orchestrator.merge_test_schedule.plan import (
    FileDecision,
    FileState,
    MergeTestSelection,
    ScheduleSnapshot,
    ScheduleUnavailable,
    ScheduleUnavailableReason,
    excluded_bits,
    is_bound_due,
    plan_selection,
    uncovered_moves,
)
from orchestrator.merge_test_schedule.state import (
    BoundBreach,
    MainMove,
    ModeState,
    ScheduleStore,
    WouldLeakRow,
    advance_cursor,
    cache_guard_flags,
    classify_leak,
    close_leak,
    effective_mode,
    last_green_main_commit,
    left_out_at,
    move_seqs,
    open_leak,
    read_leaks,
    read_mode_state,
    read_model_fit,
    read_model_fits,
    read_newest_moves,
    read_snapshot,
    read_would_leaks,
    recent_red_rows,
    record_move,
    record_verdict,
    record_would_leaks,
    rekey_leak_episode,
    settle_would_leaks,
    write_model_fit,
)
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig

pytestmark = pytest.mark.medium

NOW = datetime(2026, 12, 7, 12, 0, tzinfo=UTC)
CONFIG = MergeTestScheduleConfig()



def _test(name: str) -> str:
    return f'def test_{name}():\n    pass\n'


_TEST = _test('it')
_GUARD = f'import pytest\npytestmark = pytest.mark.{WHOLE_TREE_GUARD_MARKER}\n\n\n{_TEST}'
F = 'A/tests/test_a.py'
G = 'A/tests/test_b.py'
RG = 'tests/repo_guards/test_rg.py'
_MODULES = ('A', 'tests/repo_guards')
_FILES = {
    F: _test('a'),
    G: _test('b'),
    'A/tests/conftest.py': '# conftest\n',
    'A/src/a.py': 'X = 1\n',
    RG: _test('rg'),
    'uv.lock': 'lock\n',
    'README.md': 'readme\n',
}


@pytest.fixture
def repo(tmp_path) -> SchedRepo:
    return SchedRepo.init(tmp_path / 'repo', _FILES)


@pytest.fixture
def git(repo) -> GitCli:
    return GitCli(repo.root, 'main')


@pytest.fixture
def store(tmp_path) -> ScheduleStore:
    return ScheduleStore(tmp_path / 's.db')


async def _snapshot(
    store, git, tree, *, flake_rows=(), in_flight_below=0, modules=_MODULES,
    must_run=frozenset(), full_breadth=False, config=CONFIG,
):
    configs = module_configs(modules) if isinstance(modules, tuple) else modules
    return await read_snapshot(
        store, git, list(flake_rows), tree, in_flight_below, configs, must_run, full_breadth, NOW, config=config,
    )


async def _ready(store, git, tree, **kwargs) -> ScheduleSnapshot:
    snapshot = await _snapshot(store, git, tree, **kwargs)
    assert isinstance(snapshot, ScheduleSnapshot), snapshot
    return snapshot


async def _states(store, git, tree, **kwargs) -> dict[str, FileState]:
    snapshot = await _ready(store, git, tree, **kwargs)
    return {state.path: state for state in snapshot.files}


async def _credit(store, git, tip, *paths, selection=None, run_key='r0'):
    await record_verdict(
        store, git, selection, {'A': frozenset(paths)}, tip_commit=tip, run_key=run_key, mode=Mode.LOG, now=NOW,
        config=CONFIG,
    )


async def _move(store, git, tip, run_key, *, members=1, moved_from=None, config=CONFIG):
    return await record_move(
        store, git, tip, members=members, run_key=run_key, mode=Mode.LOG, selection=None,
        now=NOW, config=config, moved_from=moved_from,
    )


def _tip_above(repo: SchedRepo, files=None) -> str:
    return repo.branch_commit(files or {'README.md': 'tip\n'})


@dataclass(frozen=True)
class _SeamGit:
    """A real GitCli behind the ScheduleGit seam: each *failing* query answers None, as GitCli does when git
    fails, and *on_query* runs before every query."""

    real: GitCli
    failing: frozenset[str] = frozenset()
    on_query: Callable[[], object] = lambda: None

    def _ask(self, query: str, *args):
        self.on_query()
        return None if query in self.failing else getattr(self.real, query)(*args)

    def resolve_commit(self, rev):
        return self._ask('resolve_commit', rev)

    def main_head(self):
        return self._ask('main_head')

    def first_parent(self, commit, limit):
        return self._ask('first_parent', commit, limit)

    def tree_entries(self, commit):
        return self._ask('tree_entries', commit)

    def changed_paths(self, a, b):
        return self._ask('changed_paths', a, b)

    def is_ancestor(self, a, b):
        return self._ask('is_ancestor', a, b)

    def blobs(self, ids):
        return self._ask('blobs', ids)


def _red(test_id: str, observed_at: datetime, verdict: FlakeVerdict = FlakeVerdict.fails_in_isolation):
    return FlakeOccurrenceRow(
        id=0, observed_at=observed_at.isoformat(), test_id=test_id, project_id='p', verdict=verdict.value,
        call_site='merge', runner=None, merge_sha=None, task_id=None, psi_cpu_some10=None, detail='',
    )


def _selection(tip: str, run: dict[str, RunReason | None]) -> MergeTestSelection:
    return MergeTestSelection(
        tip_commit=tip, cursor=0, fit_id=1, enumeration_digest='d',
        decisions=tuple(
            FileDecision(path=path, cls=FileClass.REST, run=reason, value=-1.0, seconds=1.0)
            for path, reason in sorted(run.items())
        ),
        trimmed=0,
    )


@pytest.mark.asyncio
class TestColdStart:
    async def test_no_store_file_is_every_file_uncovered_and_creates_nothing(self, repo, git, store):
        root = repo.head()
        tip = _tip_above(repo, {'B/tests/test_new.py': _TEST})

        snapshot = await _snapshot(
            store, git, tree_for(tip, root, members=2), must_run=frozenset({F}), full_breadth=True,
        )

        assert isinstance(snapshot, ScheduleSnapshot), snapshot
        assert [state.path for state in snapshot.files] == [F, G, 'B/tests/test_new.py', RG]
        assert all(state.uncovered_members is None and state.uncovered_moves is None for state in snapshot.files)
        assert snapshot.cursor == 0
        assert snapshot.new_members == 2
        assert snapshot.tip_commit == tip
        assert snapshot.must_run == frozenset({F})
        assert snapshot.full_breadth is True
        assert snapshot.taken_at == NOW
        assert not store.path.exists()

    async def test_a_naive_now_is_refused_by_name_whatever_the_store_holds(self, repo, git, store):
        naive = NOW.replace(tzinfo=None)
        with pytest.raises(ValueError, match='now'):
            await read_snapshot(
                store, git, [], tree_for(repo.head(), None), 0, module_configs(_MODULES), frozenset(), False, naive,
                config=CONFIG,
            )


@pytest.mark.asyncio
class TestCoverageAndMoves:
    async def test_covered_at_the_root_is_this_tree_and_what_is_in_flight_below(self, repo, git, store):
        root = repo.head()
        await _credit(store, git, root, F)

        states = await _states(store, git, tree_for(_tip_above(repo), root, members=2), in_flight_below=1)

        assert states[F].uncovered_members == 2
        assert states[F].uncovered_moves == 1
        assert states[G].uncovered_members is None

    async def test_rows_sharing_a_run_key_are_one_move_and_members_add_up(self, repo, git, store):
        root0 = repo.head()
        await _credit(store, git, root0, F)
        for key in ('k1', 'k1', 'k2'):
            await _move(store, git, repo.commit({'README.md': f'{key}{repo.head()}\n'}), key)
        root = repo.head()

        states = await _states(store, git, tree_for(_tip_above(repo), root))

        assert states[F].uncovered_moves == 2
        assert states[F].uncovered_members == 1 + 3

    async def test_moved_from_an_unrecorded_head_is_one_move_with_no_run_key(self, repo, git, store):
        root0 = repo.head()
        await _credit(store, git, root0, F)
        await _move(store, git, repo.commit({'README.md': '1\n'}), 'k1')
        direct = repo.commit({'README.md': '2\n'})
        await _move(store, git, repo.commit({'README.md': '3\n'}), 'k2', moved_from=direct)

        states = await _states(store, git, tree_for(_tip_above(repo), repo.head()))

        assert states[F].uncovered_moves == 3
        assert states[F].uncovered_members == 1 + 3

    async def test_moved_from_the_newest_recorded_tip_writes_no_extra_row(self, repo, git, store):
        await _credit(store, git, repo.head(), F)
        first = repo.commit({'README.md': '1\n'})
        await _move(store, git, first, 'k1')
        await _move(store, git, repo.commit({'README.md': '2\n'}), 'k2', moved_from=first)

        states = await _states(store, git, tree_for(_tip_above(repo), repo.head()))

        assert states[F].uncovered_moves == 2
        assert states[F].uncovered_members == 1 + 2

    async def test_moved_from_with_no_move_recorded_yet_is_one_move_with_no_run_key(self, repo, git, store):
        await _credit(store, git, repo.head(), F)
        direct = repo.commit({'README.md': '1\n'})
        await _move(store, git, repo.commit({'README.md': '2\n'}), 'k1', moved_from=direct)

        states = await _states(store, git, tree_for(_tip_above(repo), repo.head()))

        assert states[F].uncovered_moves == 2
        assert states[F].uncovered_members == 1 + 2

    async def test_direct_commits_above_the_newest_row_are_one_advance_and_one_request(self, repo, git, store):
        await _credit(store, git, repo.head(), F)
        await _move(store, git, repo.commit({'README.md': '1\n'}), 'k1')
        repo.commit({'README.md': '2\n'})
        repo.commit({'README.md': '3\n'})

        states = await _states(store, git, tree_for(_tip_above(repo), repo.head()))

        assert states[F].uncovered_moves == 2
        assert states[F].uncovered_members == 1 + 1 + 1

    async def test_coverage_deeper_than_the_history_cap_is_none(self, repo, git, store):
        await _credit(store, git, repo.head(), F)
        for n in range(3):
            repo.commit({'README.md': f'{n}\n'})
        tree = tree_for(_tip_above(repo), repo.head())

        capped = await _states(store, git, tree, config=MergeTestScheduleConfig(history_cap_commits=3))
        within = await _states(store, git, tree, config=MergeTestScheduleConfig(history_cap_commits=4))

        assert capped[F].uncovered_members is None
        assert capped[F].uncovered_moves is None
        assert within[F].uncovered_members == 1 + 1

    async def test_an_unlanded_tree_commit_covers_from_its_merge_base_with_the_root(self, repo, git, store):
        await _credit(store, git, repo.head(), G)
        await _move(store, git, repo.commit({'README.md': '1\n'}), 'k1')
        side = repo.branch_commit({'README.md': 'side\n'})
        await _credit(store, git, side, F, run_key='rs')
        await _move(store, git, repo.commit({'README.md': '2\n'}), 'k2')

        states = await _states(store, git, tree_for(_tip_above(repo), repo.head()))

        assert states[F].uncovered_moves == 1
        assert states[F].uncovered_members == 1 + 1
        assert states[G].uncovered_moves == 2

    async def test_a_tip_already_recorded_writes_no_second_row(self, repo, git, store):
        await _credit(store, git, repo.head(), F)
        moved = repo.commit({'README.md': '1\n'})
        await _move(store, git, moved, 'k1')
        await _move(store, git, moved, 'k9', members=5)

        states = await _states(store, git, tree_for(_tip_above(repo), moved))

        assert states[F].uncovered_moves == 1
        assert states[F].uncovered_members == 1 + 1

    async def test_a_verdict_credits_nothing_the_selection_left_out(self, repo, git, store):
        root = repo.head()
        selection = _selection(root, {F: RunReason.VALUE, G: None})
        await _credit(store, git, root, F, G, selection=selection)

        states = await _states(store, git, tree_for(_tip_above(repo), root))

        assert states[F].uncovered_members == 1
        assert states[G].uncovered_members is None


@pytest.mark.asyncio
class TestChanged:
    async def test_a_file_the_tree_changes(self, repo, git, store):
        root = repo.head()
        await _credit(store, git, root, F, G)

        states = await _states(store, git, tree_for(_tip_above(repo, {F: _test('a') + '# edit\n'}), root))

        assert states[F].changed is True
        assert states[G].changed is False

    async def test_a_file_changed_on_main_since_its_covered_commit(self, repo, git, store):
        await _credit(store, git, repo.head(), F, G)
        root = repo.commit({F: _test('a') + '# on main\n'})

        states = await _states(store, git, tree_for(_tip_above(repo), root))

        assert states[F].changed is True
        assert states[G].changed is False


@pytest.mark.asyncio
class TestHelpersAndRootInputs:
    async def _after_direct(self, repo, git, store, files, **snapshot_kwargs):
        await _move(store, git, repo.commit({'README.md': '1\n'}), 'k1')
        repo.commit(files)
        return await _ready(store, git, tree_for(_tip_above(repo), repo.head()), **snapshot_kwargs)

    async def test_a_conftest_edit_in_an_unrecorded_advance_names_its_module(self, repo, git, store):
        snapshot = await self._after_direct(repo, git, store, {'A/tests/conftest.py': '# edited\n'})
        assert snapshot.helper_changed_modules == frozenset({'A'})

    async def test_a_helper_module_under_tests_names_its_module(self, repo, git, store):
        snapshot = await self._after_direct(repo, git, store, {'A/tests/helpers.py': 'H = 1\n'})
        assert snapshot.helper_changed_modules == frozenset({'A'})

    async def test_a_helper_in_nested_modules_names_the_deepest(self, repo, git, store):
        snapshot = await self._after_direct(
            repo, git, store, {'A/sub/tests/conftest.py': '# nested\n'}, modules=('A', 'A/sub', 'tests/repo_guards'),
        )
        assert snapshot.helper_changed_modules == frozenset({'A/sub'})

    async def test_a_helper_under_no_declared_prefix_names_the_root_module(self, repo, git, store):
        snapshot = await self._after_direct(repo, git, store, {'tests/conftest.py': '# root\n'}, modules=('.', 'A'))
        assert snapshot.helper_changed_modules == frozenset({'.'})

    async def test_a_non_python_file_under_tests_forces_nothing(self, repo, git, store):
        snapshot = await self._after_direct(repo, git, store, {'A/tests/data.json': '{}\n'})
        assert snapshot.helper_changed_modules == frozenset()
        assert snapshot.root_input_changed is False

    async def test_a_helper_edit_the_lane_recorded_forces_nothing(self, repo, git, store):
        await _move(store, git, repo.commit({'A/tests/conftest.py': '# by the lane\n'}), 'k1')

        snapshot = await _ready(store, git, tree_for(_tip_above(repo), repo.head()))

        assert snapshot.helper_changed_modules == frozenset()

    async def test_a_root_input_changed_by_an_unrecorded_advance(self, repo, git, store):
        snapshot = await self._after_direct(repo, git, store, {'uv.lock': 'relocked\n'})
        assert snapshot.root_input_changed is True

    async def test_a_root_input_changed_by_the_tree(self, repo, git, store):
        root = repo.head()
        snapshot = await _ready(store, git, tree_for(_tip_above(repo, {'uv.lock': 'tree\n'}), root))
        assert snapshot.root_input_changed is True


@pytest.mark.asyncio
class TestGateOnlyAndGuard:
    async def test_gate_only_is_a_file_under_a_gate_only_module(self, repo, git, store):
        states = await _states(store, git, tree_for(_tip_above(repo), repo.head()))
        assert states[RG].gate_only is True
        assert states[F].gate_only is False

    async def test_an_uncached_blob_is_a_guard_until_classified(self, repo, git, store):
        root = repo.commit({G: _GUARD})
        tip = _tip_above(repo)
        tree = tree_for(tip, root)

        before = await _states(store, git, tree)
        classified = await cache_guard_flags(store, git, tip)
        after = await _states(store, git, tree)

        assert all(state.guard for state in before.values())
        assert classified == 3
        assert after[G].guard is True
        assert after[F].guard is False
        assert after[RG].guard is False

    async def test_a_second_cache_pass_classifies_nothing_new(self, repo, git, store):
        tip = repo.head()
        assert await cache_guard_flags(store, git, tip) == 3
        assert await cache_guard_flags(store, git, tip) == 0

    async def test_a_pass_git_cannot_serve_caches_nothing(self, repo, git, store, caplog):
        tip = repo.head()

        assert await cache_guard_flags(store, _SeamGit(git, failing=frozenset({'tree_entries'})), tip) == 0
        assert await cache_guard_flags(store, _SeamGit(git, failing=frozenset({'blobs'})), tip) == 0

        assert 'could not list the tree' in caplog.text
        assert 'could not read the blobs' in caplog.text
        assert await cache_guard_flags(store, git, tip) == 3


@pytest.mark.asyncio
class TestLastRedAt:
    @pytest.fixture
    def tree(self, repo):
        root = repo.commit({'B/tests/test_a.py': _TEST})
        return tree_for(_tip_above(repo), root)

    async def test_a_module_qualified_id_marks_that_module_only(self, git, store, tree):
        red_at = NOW - timedelta(days=2)
        states = await _states(store, git, tree, flake_rows=[_red('A::tests/test_a.py::t', red_at)])
        assert states[F].last_red_at == red_at
        assert states['B/tests/test_a.py'].last_red_at is None

    async def test_a_module_relative_id_marks_every_candidate(self, git, store, tree):
        red_at = NOW - timedelta(days=2)
        states = await _states(store, git, tree, flake_rows=[_red('tests/test_a.py::t', red_at)])
        assert states[F].last_red_at == red_at
        assert states['B/tests/test_a.py'].last_red_at == red_at
        assert states[G].last_red_at is None

    async def test_a_repo_relative_id_and_the_newest_red_wins(self, git, store, tree):
        older, newer = NOW - timedelta(days=9), NOW - timedelta(days=1)
        rows = [_red(f'{G}::t', newer), _red(f'{G}::u', older)]
        states = await _states(store, git, tree, flake_rows=rows)
        assert states[G].last_red_at == newer

    async def test_only_fails_in_isolation_rows_are_reds(self, git, store, tree):
        rows = [
            _red(f'{F}::t', NOW, FlakeVerdict.passes_in_isolation),
            _red(f'{F}::t', NOW, FlakeVerdict.unconfirmable),
        ]
        states = await _states(store, git, tree, flake_rows=rows)
        assert states[F].last_red_at is None


@pytest.mark.asyncio
class TestUnavailable:
    async def _reason(self, store, git, tree, **kwargs) -> ScheduleUnavailableReason:
        result = await _snapshot(store, git, tree, **kwargs)
        assert isinstance(result, ScheduleUnavailable), result
        assert result.detail
        return result.reason

    async def test_garbage_bytes_are_state_unreadable(self, repo, git, store):
        store.path.write_bytes(b'this is not a database ' * 64)
        reason = await self._reason(store, git, tree_for(_tip_above(repo), repo.head()))
        assert reason is ScheduleUnavailableReason.STATE_UNREADABLE

    async def test_a_directory_is_state_unreadable(self, repo, git, store):
        store.path.mkdir()
        reason = await self._reason(store, git, tree_for(_tip_above(repo), repo.head()))
        assert reason is ScheduleUnavailableReason.STATE_UNREADABLE

    async def test_a_cursor_that_is_not_a_number_is_cursor_unavailable(self, repo, git, store):
        await advance_cursor(store)
        with sqlite3.connect(store.path) as conn:
            conn.execute("UPDATE rotation_cursor SET value = 'x' WHERE id = 1")
        reason = await self._reason(store, git, tree_for(_tip_above(repo), repo.head()))
        assert reason is ScheduleUnavailableReason.CURSOR_UNAVAILABLE

    async def test_an_unknown_verified_commit_is_tip_unresolved(self, repo, git, store):
        reason = await self._reason(store, git, tree_for('f' * 40, repo.head()))
        assert reason is ScheduleUnavailableReason.TIP_UNRESOLVED

    async def test_no_root_is_tip_unresolved(self, repo, git, store):
        reason = await self._reason(store, git, tree_for(_tip_above(repo), None))
        assert reason is ScheduleUnavailableReason.TIP_UNRESOLVED

    async def test_no_module_is_no_module_plan(self, repo, git, store):
        reason = await self._reason(store, git, tree_for(_tip_above(repo), repo.head()), modules=[])
        assert reason is ScheduleUnavailableReason.NO_MODULE_PLAN

    async def test_no_module_with_a_test_command_is_no_module_plan(self, repo, git, store):
        tree = tree_for(_tip_above(repo), repo.head())
        reason = await self._reason(store, git, tree, modules=[ModuleConfig(prefix='A')])
        assert reason is ScheduleUnavailableReason.NO_MODULE_PLAN


@pytest.mark.asyncio
class TestConfigIsReadOncePerCall:
    async def test_a_reload_during_a_snapshot_changes_nothing_in_it(self, repo, git, store):
        live = MergeTestScheduleConfig()
        reloading = _SeamGit(git, on_query=lambda: setattr(live, 'gate_only_modules', []))

        states = await _states(store, reloading, tree_for(_tip_above(repo), repo.head()), config=live)

        assert live.gate_only_modules == []
        assert states[RG].gate_only is True

    async def test_a_reload_during_a_move_changes_nothing_in_its_bound_check(self, repo, git, store):
        live = MergeTestScheduleConfig(bound_main_moves=3)
        reloading = _SeamGit(git, on_query=lambda: setattr(live, 'bound_main_moves', 100))
        tip = repo.commit({'README.md': '1\n'})

        check = await record_move(
            store, reloading, tip, members=1, run_key='k1', mode=Mode.LOG,
            selection=_selection(tip, {G: None}), now=NOW, config=live,
        )

        assert live.bound_main_moves == 100
        assert check.breaches == (BoundBreach(G, None, 3),)


@pytest.mark.asyncio
class TestCursor:
    async def test_advance_counts_up_from_one_and_the_snapshot_reads_it(self, repo, git, store):
        assert await advance_cursor(store) == 1
        assert await advance_cursor(store) == 2
        assert store.path.exists()

        snapshot = await _ready(store, git, tree_for(_tip_above(repo), repo.head()))

        assert snapshot.cursor == 2


@pytest.mark.asyncio
class TestRestart:
    async def test_fresh_store_objects_over_one_file_give_equal_snapshots_and_selections(self, repo, git, tmp_path):
        path = tmp_path / 's.db'
        writer = ScheduleStore(path)
        await _credit(writer, git, repo.head(), F)
        await _move(writer, git, repo.commit({'README.md': '1\n'}), 'k1')
        await advance_cursor(writer)
        tip = _tip_above(repo, {G: _test('b') + '# edit\n'})
        await cache_guard_flags(writer, git, tip)
        tree = tree_for(tip, repo.head())

        first = await _ready(ScheduleStore(path), git, tree)
        second = await _ready(ScheduleStore(path), git, tree)

        assert first == second
        assert plan_selection(first, _fit(), CONFIG.schedule_params()) == plan_selection(
            second, _fit(), CONFIG.schedule_params(),
        )


def _fit(**fields) -> ModelFit:
    return model_fit(seconds={F: 2.0, G: 3.0}, **fields)


BOUND3 = MergeTestScheduleConfig(bound_main_moves=3)


async def _move_leaving_out(store, git, tip, run_key, *left_out, mode=Mode.LOG):
    run = {path: (None if path in left_out else RunReason.VALUE) for path in (F, G, *left_out)}
    return await record_move(
        store, git, tip, members=1, run_key=run_key, mode=mode, selection=_selection(tip, run),
        now=NOW, config=BOUND3,
    )


@pytest.mark.asyncio
class TestBoundCheck:
    async def test_a_file_left_out_after_n_minus_one_earlier_moves_is_a_breach(self, repo, git, store):
        await _credit(store, git, repo.head(), F)
        await _move(store, git, repo.commit({'README.md': '1\n'}), 'k1', config=BOUND3)
        await _move(store, git, repo.commit({'README.md': '2\n'}), 'k2', config=BOUND3)

        check = await _move_leaving_out(store, git, repo.commit({'README.md': '3\n'}), 'k3', F)

        expected = uncovered_moves(3, ['k1', 'k2'], 0, 0)
        assert is_bound_due(expected, 3)
        assert check.breaches == (BoundBreach(F, expected, 3),)

    async def test_a_file_left_out_after_n_minus_two_earlier_moves_is_no_breach(self, repo, git, store):
        await _credit(store, git, repo.head(), F)
        await _move(store, git, repo.commit({'README.md': '1\n'}), 'k1', config=BOUND3)

        check = await _move_leaving_out(store, git, repo.commit({'README.md': '2\n'}), 'k2', F)

        assert not is_bound_due(uncovered_moves(2, ['k1'], 0, 0), 3)
        assert check.breaches == ()

    async def test_a_file_left_out_with_no_coverage_is_a_breach_with_none(self, repo, git, store):
        check = await _move_leaving_out(store, git, repo.commit({'README.md': '1\n'}), 'k1', G)
        assert check.breaches == (BoundBreach(G, None, 3),)

    async def test_rows_of_this_run_key_are_this_move_not_earlier_ones(self, repo, git, store):
        await _credit(store, git, repo.head(), F)
        await _move(store, git, repo.commit({'README.md': '1\n'}), 'k1', config=BOUND3)

        first = await _move_leaving_out(store, git, repo.commit({'README.md': '2\n'}), 'k2', F)
        second = await _move_leaving_out(store, git, repo.commit({'README.md': '3\n'}), 'k2', F)

        assert first.breaches == ()
        assert second.breaches == ()

    async def test_a_stacked_tree_planned_with_its_in_flight_base_is_no_breach(self, repo, git, store):
        root = repo.head()
        await _credit(store, git, root, F)
        planned = await _states(
            store, git, tree_for(_tip_above(repo), root, members=2), in_flight_below=1, config=BOUND3,
        )
        assert planned[F].uncovered_moves == 3 - 2

        await _move(store, git, repo.commit({'README.md': 't1\n'}), 'k1', config=BOUND3)
        check = await _move_leaving_out(store, git, repo.commit({'README.md': 't2\n'}), 'k2', F)

        assert check.breaches == ()

    async def test_a_listing_git_cannot_give_makes_every_left_out_file_a_breach(self, repo, git, store, caplog):
        await _credit(store, git, repo.head(), F)
        tip = repo.commit({'README.md': '1\n'})
        blind = _SeamGit(git, failing=frozenset({'first_parent'}))

        check = await record_move(
            store, blind, tip, members=1, run_key='k1', mode=Mode.LOG,
            selection=_selection(tip, {F: None, G: RunReason.VALUE}), now=NOW, config=BOUND3,
        )

        assert check.breaches == (BoundBreach(F, None, 3),)
        assert 'bound unchecked' in caplog.text

    async def test_no_selection_is_no_breach(self, repo, git, store):
        await _credit(store, git, repo.head(), F)
        for key in ('k1', 'k2', 'k3', 'k4'):
            check = await _move(store, git, repo.commit({'README.md': f'{key}\n'}), key, config=BOUND3)
            assert check.breaches == ()


BOUND8 = MergeTestScheduleConfig(bound_main_moves=8)


@dataclass(frozen=True)
class _Stack:
    """A tree stacked on entries of which the lower three have landed since its root was fixed."""

    root: str
    landed: tuple[str, ...]
    batch: tuple[str, ...]
    tip: str

    @property
    def tree(self):
        """Root R kept from the bottom of the stack, as a stacked tree keeps it; 3 + 4 built-on members, 1 own."""
        return stacked_tree(self.root, [
            *((f'req-landed-{n}', commit, False) for n, commit in enumerate(self.landed)),
            *((f'req-batch-{n}', commit, False) for n, commit in enumerate(self.batch)),
            ('req-own', self.tip, True),
        ])


async def _stacked_on_landed_entries(repo: SchedRepo, git, store) -> _Stack:
    """F covered three recorded moves below the root R and G covered at R; three built-on entries landed above R,
    each a recorded move; a live batch entry of four built-on members, then the own tip, unlanded above them."""
    await _credit(store, git, repo.head(), F)
    for n in range(1, 4):
        await _move(store, git, repo.commit({'README.md': f'{n}\n'}), f'k{n}', config=BOUND8)
    root = repo.head()
    await _credit(store, git, root, G, run_key='rg')
    landed: list[str] = []
    for n in range(4, 7):
        landed.append(repo.commit({'README.md': f'{n}\n'}))
        await _move(store, git, landed[-1], f'k{n}', config=BOUND8)
    batch: list[str] = []
    for n in range(1, 5):
        batch.append(repo.branch_commit({'README.md': f'b{n}\n'}, parent=batch[-1] if batch else 'HEAD'))
    tip = repo.branch_commit({'README.md': 'own\n'}, parent=batch[-1])
    return _Stack(root=root, landed=tuple(landed), batch=tuple(batch), tip=tip)


def _tiny_hazard_fit() -> ModelFit:
    """A fit under which every covered, unchanged file is worth less than its own seconds."""
    return model_fit(seconds={F: 2.0, G: 3.0}, hazard={cls: 1e-12 for cls in PRICED_CLASSES})


# The first live S2 breach (run key 9bdfe7c7, tip 864eb7af, task 15124): a stacked tree's root predated three
# built-on entries that had landed, so the plan counted their moves nowhere and left bound-due files out.
@pytest.mark.asyncio
class TestStackedOnLandedEntries:
    async def test_built_on_entries_that_landed_after_the_root_count_as_moves(self, repo, git, store):
        stack = await _stacked_on_landed_entries(repo, git, store)

        snapshot = await _ready(store, git, stack.tree, in_flight_below=1, config=BOUND8)
        states = {state.path: state for state in snapshot.files}
        decisions = {
            decision.path: decision
            for decision in plan_selection(snapshot, _tiny_hazard_fit(), BOUND8.schedule_params()).decisions
        }

        assert states[F].uncovered_moves == 3 + 3 + 1
        assert decisions[F].value < 0
        assert decisions[F].run is RunReason.BOUND

    async def test_a_batch_landing_member_by_member_then_the_stacked_tree_is_no_breach(self, repo, git, store):
        stack = await _stacked_on_landed_entries(repo, git, store)
        snapshot = await _ready(store, git, stack.tree, in_flight_below=1, config=BOUND8)
        selection = plan_selection(snapshot, _tiny_hazard_fit(), BOUND8.schedule_params())

        for member in stack.batch:
            repo.fast_forward(member)
        await record_move(
            store, git, stack.batch[-1], members=4, run_key='kb', mode=Mode.LOG, selection=None,
            now=NOW, config=BOUND8, moved_from=stack.landed[-1],
        )
        repo.fast_forward(stack.tip)
        check = await record_move(
            store, git, stack.tip, members=1, run_key='kt', mode=Mode.LOG, selection=selection,
            now=NOW, config=BOUND8, moved_from=stack.batch[-1],
        )

        assert check.breaches == ()
        assert selection.excluded == frozenset({G})

    async def test_members_already_on_main_are_not_new_members(self, repo, git, store):
        stack = await _stacked_on_landed_entries(repo, git, store)

        snapshot = await _ready(store, git, stack.tree, in_flight_below=1, config=BOUND8)
        states = {state.path: state for state in snapshot.files}

        assert snapshot.new_members == 4 + 1
        assert states[F].uncovered_members == 5 + 6

    async def test_a_plan_taken_mid_walk_counts_the_walk_unrecorded_and_in_flight(self, repo, git, store):
        """Two batch members on main before the walk's one row is written: main_base is the second of them.

        The walk counts twice, once as the unrecorded advance and once as the live entry below; the bound
        stays conservative only while both terms are added. Its two landed members leave new_members, and
        the unrecorded advance adds back only one, as one more advance of one request.
        """
        stack = await _stacked_on_landed_entries(repo, git, store)
        repo.fast_forward(stack.batch[1])

        snapshot = await _ready(store, git, stack.tree, in_flight_below=1, config=BOUND8)
        states = {state.path: state for state in snapshot.files}

        assert snapshot.new_members == 2 + 1
        assert states[F].uncovered_moves == 3 + 3 + 1 + 1
        assert states[F].uncovered_members == 3 + 6 + 1

    async def test_a_stacked_tree_whose_main_cannot_be_read_is_tip_unresolved(self, repo, git, store):
        stack = await _stacked_on_landed_entries(repo, git, store)
        blind = _SeamGit(git, failing=frozenset({'main_head'}))

        result = await _snapshot(store, blind, stack.tree, in_flight_below=1, config=BOUND8)

        assert isinstance(result, ScheduleUnavailable), result
        assert result.reason is ScheduleUnavailableReason.TIP_UNRESOLVED


@dataclass(frozen=True)
class _LandedByNewMerges:
    """A red stacked tree's green leg S over root M, whose two members then landed through new merge commits."""

    root: str
    stacked: str
    tip: str


async def _red_stacked_tree_landed_by_new_merges(repo: SchedRepo, git, store) -> _LandedByNewMerges:
    """F covered at S, which merges members B1 and B2 onto M off main; main then lands B1 and B2 by --no-ff
    merges, so merge-base(S, tip) is a member's branch tip and M is the newest main commit below S."""
    root = repo.head()
    b1 = repo.branch_commit({'A/src/b1.py': 'B1 = 1\n'}, parent=root)
    b2 = repo.branch_commit({'A/src/b2.py': 'B2 = 1\n'}, parent=root)
    s1 = repo.branch_commit({'A/src/b1.py': 'B1 = 1\n'}, parent=root, merged=(b1,))
    stacked = repo.branch_commit({'A/src/b2.py': 'B2 = 1\n'}, parent=s1, merged=(b2,))
    await _credit(store, git, stacked, F)
    repo.merge(b1)
    return _LandedByNewMerges(root=root, stacked=stacked, tip=repo.merge(b2))


async def _record_the_landing(store, git, scene: _LandedByNewMerges):
    return await record_move(
        store, git, scene.tip, members=2, run_key='kl', mode=Mode.LOG,
        selection=_selection(scene.tip, {F: None, G: RunReason.VALUE}), now=NOW, config=BOUND8,
        moved_from=scene.root,
    )


# esc-5317-4, breach event 1172293: after a red stacked tree's members landed through new merge commits, files
# covered at its green leg were placed at merge-base(leg, tip), a member's tip off main, and read as no coverage.
@pytest.mark.asyncio
class TestARedStackedTreeWhoseMembersLandThroughNewMerges:
    async def test_the_bound_check_at_the_landing_is_no_breach(self, repo, git, store):
        scene = await _red_stacked_tree_landed_by_new_merges(repo, git, store)

        check = await _record_the_landing(store, git, scene)

        assert check.breaches == ()

    async def test_a_plan_over_the_new_tip_counts_the_landing_as_one_move(self, repo, git, store):
        scene = await _red_stacked_tree_landed_by_new_merges(repo, git, store)
        await _record_the_landing(store, git, scene)

        states = await _states(store, git, tree_for(_tip_above(repo), scene.tip), config=BOUND8)

        assert states[F].uncovered_moves == 1

    async def test_the_last_green_main_commit_is_the_root(self, repo, git, store):
        scene = await _red_stacked_tree_landed_by_new_merges(repo, git, store)

        assert last_green_main_commit(store, git, F, config=CONFIG) == scene.root

    async def test_an_ancestry_git_cannot_answer_is_no_coverage(self, repo, git, store):
        scene = await _red_stacked_tree_landed_by_new_merges(repo, git, store)
        blind = _SeamGit(git, failing=frozenset({'is_ancestor'}))

        check = await _record_the_landing(store, blind, scene)
        states = await _states(store, blind, tree_for(_tip_above(repo), scene.tip), config=BOUND8)

        assert check.breaches == (BoundBreach(F, None, 8),)
        assert states[F].uncovered_moves is None


@pytest.mark.asyncio
class TestLastGreenMainCommit:
    async def test_no_store_and_no_row_are_none(self, repo, git, store):
        assert last_green_main_commit(store, git, F, config=CONFIG) is None
        assert not store.path.exists()
        await _credit(store, git, repo.head(), G)
        assert last_green_main_commit(store, git, F, config=CONFIG) is None

    async def test_coverage_at_a_landed_commit_is_that_commit(self, repo, git, store):
        covered = repo.head()
        await _credit(store, git, covered, F)
        repo.commit({'README.md': '1\n'})

        assert last_green_main_commit(store, git, F, config=CONFIG) == covered

    async def test_a_verdict_placed_older_than_the_held_coverage_leaves_it(self, repo, git, store):
        older = repo.head()
        newer = repo.commit({'README.md': '1\n'})
        await _credit(store, git, newer, F)
        await _credit(store, git, older, F, run_key='r1')

        assert last_green_main_commit(store, git, F, config=CONFIG) == newer

    @pytest.mark.parametrize('failing', ['main_head', 'first_parent', 'is_ancestor'])
    async def test_a_verdict_git_cannot_place_replaces_the_held_coverage(self, repo, git, store, failing):
        older = repo.head()
        newer = repo.commit({'README.md': '1\n'})
        side = repo.branch_commit({'README.md': 'side\n'}, parent=older)
        await _credit(store, git, newer, F)

        await _credit(store, _SeamGit(git, failing=frozenset({failing})), side, F, run_key='r1')

        assert last_green_main_commit(store, git, F, config=CONFIG) == older

    async def test_a_verdict_placed_newer_replaces_the_held_coverage(self, repo, git, store):
        older = repo.head()
        newer = repo.commit({'README.md': '1\n'})
        await _credit(store, git, older, F)
        await _credit(store, git, newer, F, run_key='r1')

        assert last_green_main_commit(store, git, F, config=CONFIG) == newer

    async def test_a_red_stacked_tree_finishing_after_its_members_landed_leaves_the_landed_coverage(
        self, repo, git, store,
    ):
        scene = await _red_stacked_tree_landed_by_new_merges(repo, git, store)
        await _credit(store, git, scene.tip, F, run_key='landing')
        await _credit(store, git, scene.stacked, F, run_key='late-red')

        states = await _states(store, git, tree_for(_tip_above(repo), scene.tip))

        assert last_green_main_commit(store, git, F, config=CONFIG) == scene.tip
        assert states[F].uncovered_moves == 0

    async def test_coverage_at_an_unlanded_tree_is_its_fork_point_on_main(self, repo, git, store):
        landed = repo.commit({'README.md': '1\n'})
        side = repo.branch_commit({'README.md': 'side\n'})
        await _credit(store, git, side, F)
        repo.commit({'README.md': '2\n'})

        assert last_green_main_commit(store, git, F, config=CONFIG) == landed


@pytest.mark.asyncio
class TestLeftOutAt:
    async def test_no_row_for_the_tip_is_unknown(self, repo, git, store):
        assert left_out_at(store, repo.head(), F) is None
        await _move(store, git, repo.commit({'README.md': '1\n'}), 'k1')
        assert left_out_at(store, repo.rev('HEAD~1'), F) is None

    async def test_a_move_in_log_or_off_left_nothing_out(self, repo, git, store):
        logged = repo.commit({'README.md': '1\n'})
        await _move_leaving_out(store, git, logged, 'k1', F)
        off = repo.commit({'README.md': '2\n'})
        await _move_leaving_out(store, git, off, 'k2', F, mode=Mode.OFF)

        assert left_out_at(store, logged, F) is False
        assert left_out_at(store, off, F) is False


@pytest.mark.asyncio
class TestModelFitStorage:
    async def test_write_assigns_an_id_and_read_returns_an_equal_fit(self, store):
        stored = await write_model_fit(store, _fit(fit_id=0), source_counts={'file_runs': 0})

        assert stored.fit_id >= 1
        assert stored == dataclasses.replace(_fit(fit_id=0), fit_id=stored.fit_id)
        assert await read_model_fit(store) == stored

    async def test_flake_rates_round_trip(self, store):
        stored = await write_model_fit(store, _fit(fit_id=0, flake_rate={F: 0.25}), source_counts={'file_runs': 4})
        read = await read_model_fit(store)
        assert read == stored
        assert isinstance(read, ModelFit)
        assert read.flake_rate == {F: 0.25}

    async def test_the_newest_fit_is_read(self, store):
        await write_model_fit(store, _fit(fit_id=0), source_counts={})
        newer = await write_model_fit(
            store, _fit(fit_id=0, fitted_at=NOW + timedelta(days=1)), source_counts={},
        )
        assert await read_model_fit(store) == newer

    async def test_no_store_is_no_model_fit_and_creates_nothing(self, store):
        result = await read_model_fit(store)
        assert isinstance(result, ScheduleUnavailable)
        assert result.reason is ScheduleUnavailableReason.NO_MODEL_FIT
        assert result.detail
        assert not store.path.exists()

    async def test_no_row_is_no_model_fit(self, store):
        await advance_cursor(store)
        result = await read_model_fit(store)
        assert isinstance(result, ScheduleUnavailable)
        assert result.reason is ScheduleUnavailableReason.NO_MODEL_FIT

    async def test_a_payload_that_is_not_json_is_state_unreadable(self, store):
        await write_model_fit(store, _fit(fit_id=0), source_counts={})
        with sqlite3.connect(store.path) as conn:
            conn.execute(
                "INSERT INTO model_fit (fitted_at, payload, source_counts) VALUES (?, 'not json', '{}')",
                (NOW.isoformat(),),
            )
        result = await read_model_fit(store)
        assert isinstance(result, ScheduleUnavailable)
        assert result.reason is ScheduleUnavailableReason.STATE_UNREADABLE
        assert result.detail


@pytest.mark.asyncio
class TestStoreReadsAndFailures:
    async def test_no_store_is_an_untripped_mode_state_and_creates_nothing(self, store):
        state = await read_mode_state(store)
        assert state == ModeState(tripped_at=None, trip_reason=None, rearmed_at=None)
        assert isinstance(state, ModeState)
        assert state.tripped is False
        assert not store.path.exists()

    async def test_a_store_in_a_read_only_directory_cannot_advance_the_cursor(self, tmp_path):
        if os.geteuid() == 0:
            pytest.skip('root writes through a read-only directory')
        locked = tmp_path / 'locked'
        locked.mkdir()
        locked.chmod(0o500)
        try:
            result = await advance_cursor(ScheduleStore(locked / 's.db'))
        finally:
            locked.chmod(0o700)
        assert isinstance(result, ScheduleUnavailable)
        assert result.reason is ScheduleUnavailableReason.CURSOR_UNAVAILABLE
        assert result.detail


class TestModeState:
    def test_tripped_needs_a_trip_not_rearmed_since(self):
        assert ModeState(tripped_at=NOW, trip_reason='leaks', rearmed_at=None).tripped is True
        assert ModeState(tripped_at=NOW, trip_reason='leaks', rearmed_at=NOW - timedelta(hours=1)).tripped is True
        assert ModeState(tripped_at=NOW, trip_reason='leaks', rearmed_at=NOW + timedelta(hours=1)).tripped is False
        assert ModeState(tripped_at=None, trip_reason=None, rearmed_at=None).tripped is False

    def test_effective_mode_is_at_most_log_when_tripped(self):
        tripped = ModeState(tripped_at=NOW, trip_reason='leaks', rearmed_at=None)
        untripped = ModeState(tripped_at=None, trip_reason=None, rearmed_at=None)
        assert effective_mode(Mode.LOG, tripped) is Mode.LOG
        assert effective_mode(Mode.OFF, tripped) is Mode.OFF
        order = list(Mode)
        for configured in Mode:
            assert effective_mode(configured, untripped) is configured
            assert order.index(effective_mode(configured, tripped)) <= order.index(Mode.LOG)


_A1_DDL = """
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


def _leak(run_key, file=F, *, at=NOW, cursor=1, heat=2, requests=('req-1',), tasks=('1',)) -> WouldLeakRow:
    return WouldLeakRow(
        run_key=run_key, file=file, cls=FileClass.REST.value, cursor=cursor, heat_from_cursor=heat,
        settled=False, joined_to=None, observed_at=at, request_ids=frozenset(requests), task_ids=frozenset(tasks),
    )


@pytest.mark.asyncio
class TestWouldLeaks:
    async def test_writes_one_unsettled_row_per_file(self, store):
        await record_would_leaks(store, [_leak('k1', F, cursor=3, heat=5), _leak('k1', G, cursor=3, heat=4)])
        rows = {row.file: row for row in await read_would_leaks(store)}
        assert set(rows) == {F, G}
        assert rows[F] == _leak('k1', F, cursor=3, heat=5)
        assert (rows[G].cursor, rows[G].heat_from_cursor, rows[G].settled) == (3, 4, False)

    async def test_a_later_red_sharing_a_request_joins_the_earlier(self, store):
        await record_would_leaks(store, [_leak('k1', at=NOW)])
        await record_would_leaks(store, [_leak('k2', at=NOW + timedelta(days=3), tasks=('9',))])
        await record_would_leaks(store, [_leak('k3', at=NOW + timedelta(days=7, seconds=1))])
        joined = {row.run_key: row.joined_to for row in await read_would_leaks(store)}
        assert joined == {'k1': None, 'k2': 'k1', 'k3': None}

    async def test_another_file_or_disjoint_members_do_not_join(self, store):
        await record_would_leaks(store, [_leak('k1', at=NOW)])
        later = NOW + timedelta(days=1)
        await record_would_leaks(
            store, [_leak('k2', G, at=later), _leak('k3', at=later, requests=('req-9',), tasks=('9',))],
        )
        assert all(row.joined_to is None for row in await read_would_leaks(store))

    async def test_settle_flips_only_that_run_keys_rows(self, store):
        await record_would_leaks(store, [_leak('k1', F), _leak('k1', G), _leak('k2', F, requests=('x',), tasks=('x',))])
        assert await settle_would_leaks(store, 'k1') == 2
        settled = {(row.run_key, row.file): row.settled for row in await read_would_leaks(store)}
        assert settled == {('k1', F): True, ('k1', G): True, ('k2', F): False}

    async def test_an_a1_store_gains_the_columns_and_keeps_its_rows(self, store):
        store.path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(store.path) as conn:
            conn.executescript(_A1_DDL)
            conn.execute(
                "INSERT INTO would_leak VALUES ('old', ?, 'rest', 1, 2, 0, NULL)", (F,),
            )
        conn.close()
        await record_would_leaks(store, [_leak('new', G)])
        rows = {row.run_key: row for row in await read_would_leaks(store)}
        assert set(rows) == {'old', 'new'}
        assert (rows['old'].file, rows['old'].observed_at, rows['old'].request_ids) == (F, None, frozenset())
        assert rows['new'] == _leak('new', G)

    async def test_an_absent_store_reads_no_rows_and_is_not_created(self, store):
        assert await read_would_leaks(store) == ()
        assert not store.path.exists()


@pytest.mark.asyncio
class TestHeat:
    @pytest.fixture
    def tree(self, repo):
        return tree_for(_tip_above(repo), repo.head())

    async def test_an_unheated_would_leak_hides_later_reds_of_its_file(self, git, store, tree):
        await record_would_leaks(store, [_leak('k1', F, at=NOW - timedelta(days=3), cursor=0, heat=2)])
        red_at = NOW - timedelta(days=1)
        rows = [_red(f'{F}::t', red_at), _red(f'{G}::t', red_at)]
        states = await _states(store, git, tree, flake_rows=rows)
        assert states[F].last_red_at is None
        assert states[G].last_red_at == red_at

    async def test_a_red_before_the_would_leak_still_counts(self, git, store, tree):
        await record_would_leaks(store, [_leak('k1', F, at=NOW - timedelta(days=1), cursor=0, heat=2)])
        red_at = NOW - timedelta(days=2)
        states = await _states(store, git, tree, flake_rows=[_red(f'{F}::t', red_at)])
        assert states[F].last_red_at == red_at

    async def test_at_the_heat_cursor_the_reds_count_again(self, git, store, tree):
        await record_would_leaks(store, [_leak('k1', F, at=NOW - timedelta(days=3), cursor=0, heat=2)])
        assert await advance_cursor(store) == 1
        assert await advance_cursor(store) == 2
        red_at = NOW - timedelta(days=1)
        snapshot = await _ready(store, git, tree, flake_rows=[_red(f'{F}::t', red_at)])
        assert snapshot.cursor == 2
        states = {state.path: state for state in snapshot.files}
        assert states[F].last_red_at == red_at

    async def test_a_store_without_the_columns_heats_nothing(self, git, store, tree):
        store.path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(store.path) as conn:
            conn.executescript(_A1_DDL)
            conn.execute("INSERT INTO would_leak VALUES ('old', ?, 'rest', 0, 9, 0, NULL)", (F,))
        conn.close()
        red_at = NOW - timedelta(days=1)
        states = await _states(store, git, tree, flake_rows=[_red(f'{F}::t', red_at)])
        assert states[F].last_red_at == red_at


class TestRecentRedRows:
    def test_no_runs_db_is_no_rows_and_is_never_created(self, tmp_path):
        assert recent_red_rows(tmp_path, NOW - timedelta(days=28)) == []
        assert not ledger_db_path(tmp_path).exists()


@pytest.mark.asyncio
class TestReadNewestMoves:
    """The public reader of main_move rows (task 12428), seeded only through record_move."""

    async def test_rows_come_newest_first_with_every_field(self, repo, git, store):
        seed = repo.head()
        tip1 = repo.commit({'README.md': '1\n'})
        await _move(store, git, tip1, 'k1', moved_from=seed)
        tip2 = repo.commit({'README.md': '2\n'})
        selection = _selection(tip2, {F: None, G: RunReason.VALUE})
        later = NOW + timedelta(hours=1)
        await record_move(
            store, git, tip2, members=3, run_key='k2', mode=Mode.OFF, selection=selection, now=later, config=CONFIG,
        )

        moves = await read_newest_moves(store, 10)

        assert isinstance(moves, tuple)
        assert [move.tip_commit for move in moves] == [tip2, tip1, seed]
        assert moves[0] == MainMove(
            seq=3, tip_commit=tip2, moved_at=later, members=3, run_key='k2', mode=Mode.OFF,
            enumeration_digest='d', excluded_bits=excluded_bits(selection),
        )
        assert moves[1] == MainMove(
            seq=2, tip_commit=tip1, moved_at=NOW, members=1, run_key='k1', mode=Mode.LOG,
            enumeration_digest=None, excluded_bits=None,
        )
        assert moves[2].run_key is None
        assert moves[2].members == 1
        assert all(move.moved_at.tzinfo is not None for move in moves)

    async def test_limit_bounds_the_count(self, repo, git, store):
        tips = [repo.commit({'README.md': f'{n}\n'}) for n in range(3)]
        for n, tip in enumerate(tips):
            await _move(store, git, tip, f'k{n}')

        moves = await read_newest_moves(store, 2)

        assert isinstance(moves, tuple)
        assert [move.tip_commit for move in moves] == [tips[2], tips[1]]

    async def test_a_store_that_does_not_exist_reads_as_no_moves(self, store):
        assert await read_newest_moves(store, 5) == ()
        assert not store.path.exists()

    async def test_an_unreadable_store_is_state_unreadable(self, store):
        store.path.write_bytes(b'this is not a database ' * 64)

        result = await read_newest_moves(store, 5)

        assert isinstance(result, ScheduleUnavailable)
        assert result.reason is ScheduleUnavailableReason.STATE_UNREADABLE
        assert result.detail

    async def test_a_naive_stored_move_time_is_state_unreadable(self, repo, git, store):
        await _move(store, git, repo.head(), 'k1')
        with sqlite3.connect(store.path) as conn:
            conn.execute('UPDATE main_move SET moved_at = ?', (NOW.replace(tzinfo=None).isoformat(),))

        result = await read_newest_moves(store, 5)

        assert isinstance(result, ScheduleUnavailable)
        assert result.reason is ScheduleUnavailableReason.STATE_UNREADABLE
        assert 'moved_at' in result.detail

    async def test_a_naive_move_time_is_refused_at_construction(self):
        with pytest.raises(ValueError, match='MainMove.moved_at'):
            MainMove(
                seq=1, tip_commit='c' * 40, moved_at=NOW.replace(tzinfo=None), members=1, run_key=None,
                mode=Mode.LOG, enumeration_digest=None, excluded_bits=None,
            )


@pytest.mark.asyncio
class TestReadModelFits:
    """The fits named by id (task 12430), seeded only through write_model_fit."""

    async def test_the_asked_ids_come_back_decoded_as_read_model_fit_decodes(self, store):
        first = await write_model_fit(store, _fit(fit_id=0), source_counts={})
        second = await write_model_fit(
            store, _fit(fit_id=0, fitted_at=NOW + timedelta(days=1), flake_rate={F: 0.5}), source_counts={},
        )
        third = await write_model_fit(store, _fit(fit_id=0, fitted_at=NOW + timedelta(days=2)), source_counts={})

        fits = await read_model_fits(store, {first.fit_id, second.fit_id})

        assert fits == {first.fit_id: first, second.fit_id: second}
        assert await read_model_fit(store) == third

    async def test_an_id_not_stored_is_absent(self, store):
        stored = await write_model_fit(store, _fit(fit_id=0), source_counts={})

        fits = await read_model_fits(store, {stored.fit_id, stored.fit_id + 100})

        assert fits == {stored.fit_id: stored}

    async def test_no_ids_is_an_empty_mapping(self, store):
        await write_model_fit(store, _fit(fit_id=0), source_counts={})
        assert await read_model_fits(store, set()) == {}

    async def test_a_store_that_does_not_exist_is_empty_and_never_created(self, store):
        assert await read_model_fits(store, {1, 2}) == {}
        assert await read_model_fits(store, set()) == {}
        assert not store.path.exists()

    async def test_a_payload_that_does_not_decode_is_state_unreadable_naming_the_fit(self, store):
        await write_model_fit(store, _fit(fit_id=0), source_counts={})
        with sqlite3.connect(store.path) as conn:
            bad = conn.execute(
                "INSERT INTO model_fit (fitted_at, payload, source_counts) VALUES (?, 'not json', '{}')",
                (NOW.isoformat(),),
            ).lastrowid
        assert bad is not None

        result = await read_model_fits(store, {bad})

        assert isinstance(result, ScheduleUnavailable)
        assert result.reason is ScheduleUnavailableReason.STATE_UNREADABLE
        assert f'model fit {bad}' in result.detail


_OLD_LEAK_SCHEMA = (
    'CREATE TABLE leak (episode_id TEXT PRIMARY KEY, file TEXT, leak_class TEXT, cause_sha TEXT, '
    'cause_task_id TEXT, detected_by TEXT, move_seq INTEGER, members_exposed INTEGER)'
)


def _pending(episode_id='e1', file=F, *, first_red_sha: str | None = 'b' * 40, opened_at=NOW) -> LeakRow:
    return LeakRow(
        episode_id=episode_id, file=file, leak_class=LeakClass.PENDING, cause_sha=None, cause_task_id=None,
        detected_by=DetectedBy.ROOT_CONTROL, move_seq=None, members_exposed=None, first_red_sha=first_red_sha,
        opened_at=opened_at,
    )


async def _classify(
    store, episode_id='e1', file=F, *, leak_class=LeakClass.SCHEDULE, move_seq: int | None = 3, **fields,
):
    facts = dict(cause_sha='c' * 40, cause_task_id='101', last_green_sha='a' * 40, classified_at=NOW)
    return await classify_leak(
        store, episode_id, file, leak_class=leak_class, move_seq=move_seq, **{**facts, **fields},
    )


async def _seqs(store) -> dict[str, int]:
    moves = await read_newest_moves(store, 100)
    assert isinstance(moves, tuple), moves
    return {move.tip_commit: move.seq for move in moves}


@pytest.mark.asyncio
class TestLeakRows:
    """The leak table's writers (task 12440), keyed (episode_id, file); moves are seeded through record_move."""

    async def test_open_writes_a_row_once(self, store):
        row = _pending()

        assert await open_leak(store, row) is True
        assert await open_leak(store, dataclasses.replace(row, detected_by=DetectedBy.SCAN)) is False

        assert await read_leaks(store) == (row,)

    async def test_two_files_of_one_episode_are_two_rows(self, store):
        await open_leak(store, _pending('e1', F))
        await open_leak(store, _pending('e1', G))

        leaks = await read_leaks(store)

        assert isinstance(leaks, tuple)
        assert [(leak.episode_id, leak.file) for leak in leaks] == [('e1', F), ('e1', G)]

    async def test_classify_sets_the_class_and_its_facts_once(self, store):
        await open_leak(store, _pending())
        later = NOW + timedelta(minutes=5)

        classified = await _classify(store, classified_at=later)
        assert await _classify(store, leak_class=LeakClass.UNSETTLED, cause_sha=None, move_seq=None) is None

        leaks = await read_leaks(store)
        assert isinstance(leaks, tuple)
        (leak,) = leaks
        assert leak.leak_class is LeakClass.SCHEDULE
        assert leak == dataclasses.replace(
            _pending(), leak_class=LeakClass.SCHEDULE, cause_sha='c' * 40, cause_task_id='101', move_seq=3,
            last_green_sha='a' * 40, classified_at=later,
        )
        assert classified == leak

    async def test_classify_of_no_row_is_false(self, store):
        assert await _classify(store) is None

    async def test_close_counts_the_lane_members_landed_after_the_cause_up_to_the_clearing_move(
        self, repo, git, store,
    ):
        seed = repo.head()
        cause = repo.commit({'README.md': '1\n'})
        await _move(store, git, cause, 'k1', members=2, moved_from=seed)
        after = repo.commit({'README.md': '2\n'})
        await _move(store, git, after, 'k2', members=3)
        direct = repo.commit({'README.md': '3\n'})
        clearing = repo.commit({'README.md': '4\n'})
        await _move(store, git, clearing, 'k3', members=4, moved_from=direct)
        beyond = repo.commit({'README.md': '5\n'})
        await _move(store, git, beyond, 'k4', members=5)
        seqs = await _seqs(store)
        await open_leak(store, _pending())
        await _classify(store, move_seq=seqs[cause])
        closed_at = NOW + timedelta(hours=1)

        closed = await close_leak(store, 'e1', F, moved_sha=clearing, closed_at=closed_at)

        assert closed is not None
        assert closed.members_exposed == 3 + 4
        assert closed.closed_at == closed_at
        assert not closed.is_open
        assert await read_leaks(store) == (closed,)
        assert await close_leak(store, 'e1', F, moved_sha=beyond, closed_at=closed_at) is None

    @pytest.mark.parametrize('clearing', ['none', 'unrecorded'])
    async def test_close_at_an_unknown_clearing_move_counts_nothing(self, repo, git, store, clearing):
        cause = repo.commit({'README.md': '1\n'})
        await _move(store, git, cause, 'k1')
        await open_leak(store, _pending())
        await _classify(store, move_seq=(await _seqs(store))[cause])
        moved_sha = None if clearing == 'none' else 'f' * 40

        closed = await close_leak(store, 'e1', F, moved_sha=moved_sha, closed_at=NOW)

        assert closed is not None
        assert closed.members_exposed is None
        assert closed.closed_at == NOW

    async def test_close_of_a_row_with_no_cause_move_counts_nothing(self, repo, git, store):
        clearing = repo.commit({'README.md': '1\n'})
        await _move(store, git, clearing, 'k1', members=4)
        await open_leak(store, _pending())

        closed = await close_leak(store, 'e1', F, moved_sha=clearing, closed_at=NOW)

        assert closed is not None
        assert closed.members_exposed is None
        assert closed.leak_class is LeakClass.PENDING

    async def test_close_of_no_row_is_none(self, store):
        assert await close_leak(store, 'e1', F, moved_sha=None, closed_at=NOW) is None

    async def test_move_seqs_maps_each_recorded_tip_and_omits_the_rest(self, repo, git, store):
        first = repo.commit({'README.md': '1\n'})
        await _move(store, git, first, 'k1')
        second = repo.commit({'README.md': '2\n'})
        await _move(store, git, second, 'k2')
        seqs = await _seqs(store)

        assert await move_seqs(store, [second, 'f' * 40, first]) == {first: seqs[first], second: seqs[second]}
        assert await move_seqs(store, []) == {}

    async def test_move_seqs_of_a_store_that_does_not_exist_is_empty_and_never_created(self, store):
        assert await move_seqs(store, ['f' * 40]) == {}
        assert not store.path.exists()

    async def test_rekey_moves_an_episode_s_open_rows_to_the_kept_episode(self, store):
        await open_leak(store, _pending('e2', F))
        await open_leak(store, _pending('e2', G))
        await close_leak(store, 'e2', G, moved_sha=None, closed_at=NOW)
        await open_leak(store, _pending('e1', G))

        moved = await rekey_leak_episode(store, 'e2', 'e1')

        leaks = await read_leaks(store)
        assert isinstance(leaks, tuple)
        assert sorted((leak.episode_id, leak.file, leak.is_open) for leak in leaks) == [
            ('e1', F, True), ('e1', G, True), ('e2', G, False),
        ]
        assert moved == (_pending('e1', F),)

    async def test_rekey_leaves_a_file_the_kept_episode_holds_with_the_absorbed_episode(self, store):
        await open_leak(store, _pending('e2', G))
        await open_leak(store, _pending('e1', G))

        assert await rekey_leak_episode(store, 'e2', 'e1') == ()

        leaks = await read_leaks(store)
        assert isinstance(leaks, tuple)
        assert sorted((leak.episode_id, leak.file, leak.is_open) for leak in leaks) == [
            ('e1', G, True), ('e2', G, True),
        ]

    async def test_an_old_schema_store_keeps_its_row_and_takes_a_second_file_of_the_episode(self, store):
        with sqlite3.connect(store.path) as conn:
            conn.execute(_OLD_LEAK_SCHEMA)
            conn.execute(
                'INSERT INTO leak VALUES (?, ?, ?, ?, ?, ?, ?, ?)', ('e1', F, 'SCHEDULE', 'c' * 40, '101', 'PROBE', 4, 2),
            )
        conn.close()
        old = LeakRow(
            episode_id='e1', file=F, leak_class=LeakClass.SCHEDULE, cause_sha='c' * 40, cause_task_id='101',
            detected_by=DetectedBy.PROBE, move_seq=4, members_exposed=2,
        )

        assert await read_leaks(store) == (old,)
        assert await open_leak(store, _pending('e1', G)) is True

        assert await read_leaks(store) == (old, _pending('e1', G))

    async def test_a_stored_class_that_is_no_leak_class_is_state_unreadable(self, store):
        await open_leak(store, _pending())
        with sqlite3.connect(store.path) as conn:
            conn.execute("UPDATE leak SET leak_class = 'MAIN'")
        conn.close()

        result = await read_leaks(store)

        assert isinstance(result, ScheduleUnavailable)
        assert result.reason is ScheduleUnavailableReason.STATE_UNREADABLE

    async def test_a_stored_detector_that_is_no_arm_source_is_state_unreadable(self, store):
        await open_leak(store, _pending())
        with sqlite3.connect(store.path) as conn:
            conn.execute("UPDATE leak SET detected_by = 'scene'")
        conn.close()

        result = await read_leaks(store)

        assert isinstance(result, ScheduleUnavailable)
        assert result.reason is ScheduleUnavailableReason.STATE_UNREADABLE

    async def test_a_naive_stored_time_is_state_unreadable(self, store):
        await open_leak(store, _pending())
        with sqlite3.connect(store.path) as conn:
            conn.execute('UPDATE leak SET opened_at = ?', (NOW.replace(tzinfo=None).isoformat(),))
        conn.close()

        result = await read_leaks(store)

        assert isinstance(result, ScheduleUnavailable)
        assert result.reason is ScheduleUnavailableReason.STATE_UNREADABLE


@pytest.mark.asyncio
class TestReadLeaks:
    """The leak table's rows in write order (task 12430), written through the leak writers."""

    async def test_rows_come_back_in_write_order_with_every_column(self, store):
        await open_leak(store, _pending('ep-z', F))
        await open_leak(store, _pending('ep-a', G, first_red_sha=None))
        await _classify(store, 'ep-z', F, cause_task_id='777', move_seq=4)

        leaks = await read_leaks(store)

        assert leaks == (
            dataclasses.replace(
                _pending('ep-z', F), leak_class=LeakClass.SCHEDULE, cause_sha='c' * 40, cause_task_id='777',
                move_seq=4, last_green_sha='a' * 40, classified_at=NOW,
            ),
            _pending('ep-a', G, first_red_sha=None),
        )

    async def test_an_empty_table_is_no_rows(self, repo, git, store):
        await _move(store, git, repo.head(), 'k1')
        assert await read_leaks(store) == ()

    async def test_a_store_that_does_not_exist_is_no_rows_and_never_created(self, store):
        assert await read_leaks(store) == ()
        assert not store.path.exists()
