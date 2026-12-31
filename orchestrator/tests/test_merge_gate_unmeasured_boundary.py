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
from _merge_gate_drives import gate_reporter, unmeasured_rows
from _merge_lane_fakes import lane_scene_config
from _orch_helpers import git_env_with_ceiling
from df_pytest_isolation import git_redirect_env
from shared.branch_names import QueuedBranch

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.gate_measurement import GateId
from orchestrator.merge_lane.gates import (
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
