"""What a merge gate does, and leaves on record, when git cannot answer it (PRD S7, task 9139).

Real git, a real event store and faults injected only at the process boundary
or as real repository states.  Each unmeasured probe writes one
``merge_gate_unmeasured`` row, and the ``merge_attempt`` row that closes the
merge names the gates that could not measure.
"""

from __future__ import annotations

import asyncio
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, NamedTuple

import pytest
from _git_faults import fail_git_argv
from _git_fixtures import seed_repo
from _merge_gate_drives import dropped_files, gate_reporter, unmeasured_rows
from _merge_lane_fakes import lane_scene_config, make_lane, merge_through_lane
from _merge_worker_drive import make_merge_request
from _orch_helpers import git_env_with_ceiling
from df_pytest_isolation import git_redirect_env
from shared.branch_names import QueuedBranch

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.gate_measurement import GateId
from orchestrator.merge_lane.gates import (
    DROPPED_PLAN_TARGETS_REASON_PREFIX,
    POST_MERGE_EQUIVALENCE_FAILED_REASON_PREFIX,
    _finalize_advanced_merge,
)
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest, OutcomeKind

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

TASK_ID = '9139'
TASK_BRANCH = f'task/{TASK_ID}'


class Landing(NamedTuple):
    """A landing on main, whose main had moved since the branch forked."""

    worktree: Path
    fork: str
    main_tip: str
    branch_tip: str
    landed: str


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


@pytest.fixture
def git_config() -> GitConfig:
    return GitConfig(
        main_branch='main', branch_prefix='task/', remote='origin',
        worktree_dir='.worktrees', push_after_advance=False,
    )


@pytest.fixture
def git_ops(git_config: GitConfig, repo: Path) -> GitOps:
    return GitOps(git_config, repo)


@pytest.fixture
def lane_config(repo: Path, git_config: GitConfig) -> OrchestratorConfig:
    return lane_scene_config(repo, git_config)


@pytest.fixture
def store(tmp_path: Path) -> EventStore:
    return EventStore(tmp_path / 'runs.db', run_id=f'run-{TASK_ID}')


def _git(cwd: Path, *args: str) -> str:
    env = git_env_with_ceiling(cwd)
    for key in git_redirect_env(env):
        del env[key]
    completed = subprocess.run(
        ['git', *args], cwd=cwd, env=env, check=True, capture_output=True, text=True,
    )
    return completed.stdout.strip()


def _commit(cwd: Path, files: Mapping[str, str], message: str) -> str:
    for relpath, text in files.items():
        target = cwd / relpath
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text)
    _git(cwd, 'add', '-A')
    _git(cwd, 'commit', '-q', '-m', message)
    return _git(cwd, 'rev-parse', 'HEAD')


def _landing(repo: Path, tmp_path: Path, *, merge_args: Sequence[str] = ('--no-ff',)) -> Landing:
    """The branch adds ``feature.txt``, main adds ``main.txt``, and main then merges the branch."""
    fork = _git(repo, 'rev-parse', 'HEAD')
    worktree = tmp_path / 'wt'
    _git(repo, 'worktree', 'add', '-q', '-b', TASK_BRANCH, str(worktree), 'main')
    branch_tip = _commit(worktree, {'feature.txt': 'branch work\n'}, f'impl({TASK_ID}): work')
    main_tip = _commit(repo, {'main.txt': 'main work\n'}, 'main moves on')
    _git(repo, 'merge', '-q', *merge_args, '-m', f'Merge {TASK_BRANCH} into main', TASK_BRANCH)
    return Landing(worktree, fork, main_tip, branch_tip, _git(repo, 'rev-parse', 'HEAD'))


def _landing_that_drops_the_branch(repo: Path, tmp_path: Path) -> Landing:
    return _landing(repo, tmp_path, merge_args=('--no-ff', '-s', 'ours'))


def _linear_landing(repo: Path, tmp_path: Path) -> Landing:
    """The branch's work on main as a one-parent commit, as a rebase or squash leaves it."""
    fork = _git(repo, 'rev-parse', 'HEAD')
    worktree = tmp_path / 'wt'
    _git(repo, 'worktree', 'add', '-q', '-b', TASK_BRANCH, str(worktree), 'main')
    branch_tip = _commit(worktree, {'feature.txt': 'branch work\n'}, f'impl({TASK_ID}): work')
    main_tip = _commit(repo, {'main.txt': 'main work\n'}, 'main moves on')
    _git(repo, 'merge', '-q', '--squash', TASK_BRANCH)
    landed = _commit(repo, {}, f'Squash-land {TASK_BRANCH}')
    return Landing(worktree, fork, main_tip, branch_tip, landed)


def _request(
    config: OrchestratorConfig, worktree: Path, *, snapshot_tip: str | None = None,
) -> MergeRequest:
    return MergeRequest(
        task_id=TASK_ID,
        branch=QueuedBranch.parse(TASK_BRANCH, config.git.branch_prefix),
        worktree=worktree,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=config,
        result=asyncio.get_running_loop().create_future(),
        snapshot_tip=snapshot_tip,
    )


async def _finalize(
    git_ops: GitOps,
    req: MergeRequest,
    store: EventStore,
    landing: Landing,
    *,
    gates_unmeasured: Sequence[GateId] = (),
) -> MergeOutcome:
    return await _finalize_advanced_merge(
        git_ops, req, store,
        reporter=gate_reporter(store),
        gates_unmeasured=gates_unmeasured,
        merge_commit_fallback=landing.landed,
        advanced_sha=landing.landed,
        base_sha=landing.main_tip,
        started_monotonic=None,
        cas_retries={},
        timeouts={},
        enospc_retries={},
    )


def _closing_row(store: EventStore) -> dict[str, Any]:
    [row] = store.fetch_events_by_type(EventType.merge_attempt)
    return row['data']


def _measured_facts(row: Mapping[str, Any]) -> tuple[str, str, int | None, str]:
    return row['gate'], row['probe'], row['rc'], row['disposition']


async def test_a_linear_landing_measures_as_having_no_second_parent(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    store: EventStore,
) -> None:
    landing = _linear_landing(repo, tmp_path)

    outcome = await _finalize(git_ops, _request(lane_config, landing.worktree), store, landing)

    assert outcome.status == 'done', outcome
    assert unmeasured_rows(store) == []
    assert 'gates_unmeasured' not in _closing_row(store)


async def test_an_unreadable_second_parent_falls_back_to_the_recorded_tip(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    store: EventStore, monkeypatch: pytest.MonkeyPatch,
) -> None:
    landing = _landing(repo, tmp_path)
    req = _request(lane_config, landing.worktree, snapshot_tip=landing.branch_tip)
    fail_git_argv(monkeypatch, tmp_path / 'bin', 'rev-list --parents*')

    outcome = await _finalize(git_ops, req, store, landing)

    assert outcome.status == 'done', outcome
    [row] = unmeasured_rows(store)
    assert _measured_facts(row) == ('finalize', 'finalize.second_parent', 128, 'pass')
    closing = _closing_row(store)
    assert closing['outcome'] == OutcomeKind.done
    assert closing['gates_unmeasured'] == ['finalize']


async def test_an_unreadable_landing_with_no_recorded_tip_still_compares_the_worktree_head(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    store: EventStore, monkeypatch: pytest.MonkeyPatch,
) -> None:
    landing = _landing_that_drops_the_branch(repo, tmp_path)
    fail_git_argv(monkeypatch, tmp_path / 'bin', 'rev-list --parents*')

    outcome = await _finalize(git_ops, _request(lane_config, landing.worktree), store, landing)

    assert outcome.status == 'blocked', outcome
    assert outcome.reason.startswith(POST_MERGE_EQUIVALENCE_FAILED_REASON_PREFIX)
    assert 'feature.txt' in outcome.reason
    assert [_measured_facts(row) for row in unmeasured_rows(store)] == [
        ('finalize', 'finalize.second_parent', 128, 'pass'),
        ('finalize', 'finalize.linearity', 128, 'flag'),
    ]
    closing = _closing_row(store)
    assert closing['outcome'] == OutcomeKind.post_merge_equivalence_failed
    assert closing['gates_unmeasured'] == ['finalize']


async def test_gates_the_lane_could_not_measure_come_first_on_the_closing_row(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    store: EventStore, monkeypatch: pytest.MonkeyPatch,
) -> None:
    landing = _landing(repo, tmp_path)
    req = _request(lane_config, landing.worktree, snapshot_tip=landing.branch_tip)
    fail_git_argv(monkeypatch, tmp_path / 'bin', 'rev-list --parents*')

    await _finalize(git_ops, req, store, landing, gates_unmeasured=(GateId.drop_guard,))

    assert _closing_row(store)['gates_unmeasured'] == ['drop_guard', 'finalize']


async def test_the_drop_guard_passes_a_merge_whose_history_is_cut_off(
    repo: Path, tmp_path: Path, git_config: GitConfig, store: EventStore,
) -> None:
    """A clone that holds the merge and its two parents but not what they forked from."""
    landing = _landing_that_drops_the_branch(repo, tmp_path)
    shallow = tmp_path / 'shallow'
    _git(tmp_path, 'clone', '-q', '--depth', '2', f'file://{repo}', str(shallow))

    dropped = await dropped_files(
        landing.landed, GitOps(git_config, shallow), landing.main_tip, event_store=store,
    )

    assert dropped == []
    [row] = unmeasured_rows(store)
    assert _measured_facts(row) == ('drop_guard', 'drop_guard.merge_base', 1, 'pass')
    assert landing.branch_tip in row['reason']
    assert landing.main_tip in row['reason']


async def test_the_drop_guard_passes_a_commit_that_merged_nothing(
    repo: Path, tmp_path: Path, git_ops: GitOps, store: EventStore,
) -> None:
    landing = _linear_landing(repo, tmp_path)

    assert await dropped_files(landing.landed, git_ops, landing.main_tip, event_store=store) == []

    [row] = unmeasured_rows(store)
    assert _measured_facts(row) == ('drop_guard', 'drop_guard.second_parent', None, 'pass')
    assert row['reason'] == 'merge commit has one parent'


@pytest.mark.parametrize(('argv_glob', 'probe'), [
    ('rev-list --parents*', 'drop_guard.second_parent'),
    ('diff --name-only --no-renames --diff-filter=AM *', 'drop_guard.branch_diff'),
    ('diff --name-only --no-renames --diff-filter=D *', 'drop_guard.deletion_diff'),
    ('diff -M --name-status *', 'drop_guard.rename_pairs'),
])
async def test_each_drop_guard_read_that_fails_passes_and_names_its_probe(
    repo: Path, tmp_path: Path, git_ops: GitOps, store: EventStore,
    monkeypatch: pytest.MonkeyPatch, argv_glob: str, probe: str,
) -> None:
    landing = _landing_that_drops_the_branch(repo, tmp_path)
    assert await dropped_files(landing.landed, git_ops, landing.main_tip) == ['feature.txt']
    fail_git_argv(monkeypatch, tmp_path / 'bin', argv_glob)

    assert await dropped_files(landing.landed, git_ops, landing.main_tip, event_store=store) == []

    [row] = unmeasured_rows(store)
    assert _measured_facts(row) == ('drop_guard', probe, 128, 'pass')


BASE_MODULE = ''.join(f'line{number}\n' for number in range(1, 41))
BRANCH_MODULE = BASE_MODULE.replace('line2\n', 'line2\nBRANCH_EDIT\n')
MAIN_MODULE = BASE_MODULE.replace('line37\n', 'line37\nMAIN_EDIT\n')


def _main_moves_the_module(repo: Path) -> str:
    """Main moves ``pkg/a.py`` to ``pkg/b.py`` and edits it, far from where the branch does."""
    _git(repo, 'mv', 'pkg/a.py', 'pkg/b.py')
    return _commit(repo, {'pkg/b.py': MAIN_MODULE}, 'main moves pkg/a.py')


@pytest.mark.parametrize('argv_glob', [
    'diff *:pkg/a.py *:pkg/a.py',
    'ls-tree --full-tree *',
    'show *:pkg/b.py',
    'apply *',
])
async def test_an_edit_that_cannot_be_traced_to_its_new_path_stays_flagged(
    repo: Path, tmp_path: Path, git_ops: GitOps, store: EventStore,
    monkeypatch: pytest.MonkeyPatch, argv_glob: str,
) -> None:
    _commit(repo, {'pkg/a.py': BASE_MODULE}, 'add pkg/a.py')
    worktree = tmp_path / 'wt'
    _git(repo, 'worktree', 'add', '-q', '-b', TASK_BRANCH, str(worktree), 'main')
    _commit(worktree, {'pkg/a.py': BRANCH_MODULE}, f'impl({TASK_ID}): edit pkg/a.py')
    main_tip = _main_moves_the_module(repo)
    _git(repo, 'merge', '-q', '--no-ff', '-m', f'Merge {TASK_BRANCH}', TASK_BRANCH)
    landed = _git(repo, 'rev-parse', 'HEAD')
    assert await dropped_files(landed, git_ops, main_tip) == []
    fail_git_argv(monkeypatch, tmp_path / 'bin', argv_glob)

    assert await dropped_files(landed, git_ops, main_tip, event_store=store) == ['pkg/a.py']

    [row] = unmeasured_rows(store)
    assert _measured_facts(row) == ('drop_guard', 'drop_guard.delta_survival', 128, 'flag')


async def test_the_lane_blocks_an_edit_it_cannot_trace_and_names_the_guard(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    store: EventStore, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _commit(repo, {'pkg/a.py': BASE_MODULE}, 'add pkg/a.py')
    worktree = (await git_ops.create_worktree(TASK_ID)).path
    _commit(worktree, {'pkg/a.py': BRANCH_MODULE}, f'impl({TASK_ID}): edit pkg/a.py')
    main_tip = _main_moves_the_module(repo)
    fail_git_argv(monkeypatch, tmp_path / 'bin', 'diff *:pkg/a.py *:pkg/a.py')
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(git_ops, queue, event_store=store)

    outcome = await merge_through_lane(
        lane, queue, make_merge_request(TASK_ID, TASK_BRANCH, worktree, lane_config),
    )

    assert outcome.status == 'blocked', outcome
    assert outcome.reason.startswith(DROPPED_PLAN_TARGETS_REASON_PREFIX)
    assert _git(repo, 'rev-parse', 'main') == main_tip
    [row] = unmeasured_rows(store)
    assert _measured_facts(row) == ('drop_guard', 'drop_guard.delta_survival', 128, 'flag')
    closing = _closing_row(store)
    assert closing['outcome'] == OutcomeKind.dropped_plan_targets
    assert closing['gates_unmeasured'] == ['drop_guard']
