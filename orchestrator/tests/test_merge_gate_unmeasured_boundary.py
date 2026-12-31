"""What a merge gate does, and leaves on record, when git cannot answer it (PRD S7, task 9139).

Real git, a real event store and faults injected only at the process boundary
or as real repository states.  Each unmeasured probe writes one
``merge_gate_unmeasured`` row, and the ``merge_attempt`` row that closes the
merge names the gates that could not measure.
"""

from __future__ import annotations

import asyncio
import logging
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from types import MappingProxyType
from typing import Any, NamedTuple

import pytest
from _git_faults import fail_git_argv
from _git_fixtures import RepoSeed, seed_repo
from _merge_gate_drives import dropped_files, gate_reporter, unmeasured_rows
from _merge_lane_fakes import (
    FakeVerifier,
    branch_merge_request,
    delegates_to,
    lane_scene_config,
    make_lane,
    merge_through_lane,
    remerge_on_main,
    running_lane,
)
from _merge_worker_drive import make_merge_request
from _narrow_gate_fixtures import REGISTERED_MODULE, scene_config_with_registry
from _orch_helpers import git_env_with_ceiling
from df_pytest_isolation import git_redirect_env
from shared.branch_names import QueuedBranch

from orchestrator.config import GitConfig, ModuleConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import AdvanceOutcome, GitOps, MergeResult
from orchestrator.merge_lane.gate_measurement import GateId
from orchestrator.merge_lane.gates import (
    DROPPED_PLAN_TARGETS_REASON_PREFIX,
    POST_MERGE_EQUIVALENCE_FAILED_REASON_PREFIX,
    POST_MERGE_PYRIGHT_BROKEN_REASON_PREFIX,
    _finalize_advanced_merge,
)
from orchestrator.merge_lane.intake import enqueue_merge_request
from orchestrator.merge_lane.screen import Bounce
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest, OutcomeKind, RealMergeItem
from orchestrator.narrow_gate_config import NarrowMergeGateConfig
from orchestrator.verify import VerifyResult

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
    _git(cwd, 'commit', '-q', '--allow-empty', '-m', message)
    return _git(cwd, 'rev-parse', 'HEAD')


def _landing(
    repo: Path,
    tmp_path: Path,
    *,
    branch_files: Mapping[str, str] = MappingProxyType({'feature.txt': 'branch work\n'}),
    main_files: Mapping[str, str] = MappingProxyType({'main.txt': 'main work\n'}),
    merge_args: Sequence[str] = ('--no-ff',),
) -> Landing:
    """The branch commits *branch_files*, main *main_files*, and main then merges the branch."""
    fork = _git(repo, 'rev-parse', 'HEAD')
    worktree = tmp_path / 'wt'
    _git(repo, 'worktree', 'add', '-q', '-b', TASK_BRANCH, str(worktree), 'main')
    branch_tip = _commit(worktree, branch_files, f'impl({TASK_ID}): work')
    main_tip = _commit(repo, main_files, 'main moves on')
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
    config: OrchestratorConfig,
    worktree: Path,
    *,
    snapshot_tip: str | None = None,
    module_configs: Sequence[ModuleConfig] = (),
) -> MergeRequest:
    return MergeRequest(
        task_id=TASK_ID,
        branch=QueuedBranch.parse(TASK_BRANCH, config.git.branch_prefix),
        worktree=worktree,
        pre_rebased=False,
        task_files=None,
        module_configs=list(module_configs),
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


@pytest.mark.parametrize(('argv_glob', 'probe'), [
    ('merge-base {0.branch_tip} {0.main_tip}', 'equivalence.merge_base'),
    ('diff --name-only --no-renames {0.fork} {0.branch_tip}', 'equivalence.branch_diff'),
    ('diff --name-only --no-renames {0.fork} {0.main_tip}', 'equivalence.main_diff'),
    ('diff -M --name-status {0.fork} {0.branch_tip}', 'equivalence.rename_pairs'),
    ('diff --name-only --no-renames {0.branch_tip} {0.landed} -- *', 'equivalence.scoped_diff'),
])
async def test_each_equivalence_read_that_fails_lands_and_names_its_probe(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    store: EventStore, monkeypatch: pytest.MonkeyPatch, argv_glob: str, probe: str,
) -> None:
    """The landing dropped the branch's file, so only a gate that could not measure lets it land."""
    landing = _landing_that_drops_the_branch(repo, tmp_path)
    fail_git_argv(monkeypatch, tmp_path / 'bin', argv_glob.format(landing))

    outcome = await _finalize(git_ops, _request(lane_config, landing.worktree), store, landing)

    assert outcome.status == 'done', outcome
    [row] = unmeasured_rows(store)
    assert _measured_facts(row) == ('post_merge_equivalence', probe, 128, 'pass')
    assert _closing_row(store)['gates_unmeasured'] == ['post_merge_equivalence']


async def test_a_landing_with_no_readable_branch_tip_at_all_lands(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    store: EventStore, monkeypatch: pytest.MonkeyPatch,
) -> None:
    landing = _landing_that_drops_the_branch(repo, tmp_path)
    _git(landing.worktree, 'symbolic-ref', 'HEAD', 'refs/heads/unborn')
    fail_git_argv(monkeypatch, tmp_path / 'bin', 'rev-list --parents*')

    outcome = await _finalize(git_ops, _request(lane_config, landing.worktree), store, landing)

    assert outcome.status == 'done', outcome
    assert _measured_facts(unmeasured_rows(store)[-1]) == (
        'post_merge_equivalence', 'equivalence.rev_parse_head', 128, 'pass',
    )
    assert _closing_row(store)['gates_unmeasured'] == ['finalize', 'post_merge_equivalence']


async def test_a_measured_divergence_blocks_and_records_no_failed_probe(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    store: EventStore,
) -> None:
    landing = _landing_that_drops_the_branch(repo, tmp_path)

    outcome = await _finalize(git_ops, _request(lane_config, landing.worktree), store, landing)

    assert outcome.reason.startswith(POST_MERGE_EQUIVALENCE_FAILED_REASON_PREFIX), outcome
    assert unmeasured_rows(store) == []
    assert 'gates_unmeasured' not in _closing_row(store)


@pytest.mark.parametrize(('branch_files', 'main_files'), [
    pytest.param({}, {'main.txt': 'main work\n'}, id='branch-changed-nothing'),
    pytest.param({'same.txt': 'x\n'}, {'same.txt': 'x\n'}, id='main-changed-every-branch-path'),
])
async def test_nothing_to_compare_is_an_answer(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    store: EventStore, branch_files: dict[str, str], main_files: dict[str, str],
) -> None:
    landing = _landing(repo, tmp_path, branch_files=branch_files, main_files=main_files)

    outcome = await _finalize(git_ops, _request(lane_config, landing.worktree), store, landing)

    assert outcome.status == 'done', outcome
    assert unmeasured_rows(store) == []


def _landed_relocation(repo: Path, tmp_path: Path, *, branch_text: str, drop: bool) -> Landing:
    """The branch moves ``a.py`` to ``b.py`` as *branch_text* while main edits ``a.py``.

    With *drop* the merge's resolution deletes ``b.py``.
    """
    fork = _commit(repo, {'a.py': BASE_MODULE}, 'add a.py')
    worktree = tmp_path / 'wt'
    _git(repo, 'worktree', 'add', '-q', '-b', TASK_BRANCH, str(worktree), 'main')
    _git(worktree, 'mv', 'a.py', 'b.py')
    branch_tip = _commit(worktree, {'b.py': branch_text}, f'impl({TASK_ID}): move a.py')
    main_tip = _commit(repo, {'a.py': MAIN_MODULE}, 'main edits a.py')
    _git(repo, 'merge', '-q', '--no-ff', '--no-commit', TASK_BRANCH)
    if drop:
        _git(repo, 'rm', '-q', '-f', 'b.py')
    landed = _commit(repo, {}, f'Merge {TASK_BRANCH} into main')
    return Landing(worktree, fork, main_tip, branch_tip, landed)


async def test_a_relocation_that_cannot_be_traced_stays_compared_and_blocks(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    store: EventStore, monkeypatch: pytest.MonkeyPatch,
) -> None:
    landing = _landed_relocation(repo, tmp_path, branch_text=BRANCH_MODULE, drop=False)
    fail_git_argv(
        monkeypatch, tmp_path / 'bin', f'diff {landing.fork}:a.py {landing.branch_tip}:b.py',
    )

    outcome = await _finalize(git_ops, _request(lane_config, landing.worktree), store, landing)

    assert outcome.reason.startswith(POST_MERGE_EQUIVALENCE_FAILED_REASON_PREFIX), outcome
    assert 'b.py' in outcome.reason
    [row] = unmeasured_rows(store)
    assert _measured_facts(row) == (
        'post_merge_equivalence', 'equivalence.delta_survival', 128, 'flag',
    )
    assert _closing_row(store)['gates_unmeasured'] == ['post_merge_equivalence']


async def test_a_relocated_path_the_merge_deleted_is_a_measured_absence(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    store: EventStore,
) -> None:
    landing = _landed_relocation(repo, tmp_path, branch_text=BASE_MODULE, drop=True)

    outcome = await _finalize(git_ops, _request(lane_config, landing.worktree), store, landing)

    assert outcome.reason.startswith(POST_MERGE_EQUIVALENCE_FAILED_REASON_PREFIX), outcome
    assert 'b.py' in outcome.reason
    assert unmeasured_rows(store) == []


def _type_checked(prefix: str, command: str) -> ModuleConfig:
    return ModuleConfig(
        prefix=prefix, test_command=None, lint_command=None, type_check_command=command,
    )


def _hanging_type_check(prefix: str) -> ModuleConfig:
    return replace(_type_checked(prefix, 'sleep 60'), verify_cold_command_timeout_secs=1.0)


@pytest.fixture
def module_budget_config(lane_config: OrchestratorConfig) -> OrchestratorConfig:
    """A config that gives each module's type-check its own budget, not one for the whole merge."""
    return lane_config.model_copy(update={'merge_verify_cold_command_timeout_secs': None})


async def test_a_landing_that_cannot_be_checked_out_for_type_checks_lands(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    store: EventStore, monkeypatch: pytest.MonkeyPatch,
) -> None:
    landing = _landing(repo, tmp_path)
    req = _request(lane_config, landing.worktree, module_configs=[_type_checked('pkg', 'false')])
    fail_git_argv(monkeypatch, tmp_path / 'bin', '*worktree add *')

    outcome = await _finalize(git_ops, req, store, landing)

    assert outcome.status == 'done', outcome
    [row] = unmeasured_rows(store)
    assert _measured_facts(row) == ('post_merge_pyright', 'pyright.infra', None, 'pass')
    assert landing.landed in row['reason']
    assert _closing_row(store)['gates_unmeasured'] == ['post_merge_pyright']


@pytest.mark.timing(reason='the type-check budget expiring is the behaviour under test')
async def test_a_type_check_that_outruns_its_budget_lands_and_names_the_module(
    repo: Path, tmp_path: Path, git_ops: GitOps, module_budget_config: OrchestratorConfig,
    store: EventStore,
) -> None:
    landing = _landing(repo, tmp_path)
    req = _request(
        module_budget_config, landing.worktree, module_configs=[_hanging_type_check('slowpkg')],
    )

    outcome = await _finalize(git_ops, req, store, landing)

    assert outcome.status == 'done', outcome
    [row] = unmeasured_rows(store)
    assert _measured_facts(row) == ('post_merge_pyright', 'pyright.timeout', None, 'pass')
    assert 'slowpkg' in row['reason']
    assert _closing_row(store)['gates_unmeasured'] == ['post_merge_pyright']


async def test_a_failing_type_check_blocks_and_records_no_failed_probe(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    store: EventStore,
) -> None:
    landing = _landing(repo, tmp_path)
    req = _request(lane_config, landing.worktree, module_configs=[_type_checked('pkg', 'false')])

    outcome = await _finalize(git_ops, req, store, landing)

    assert outcome.reason.startswith(POST_MERGE_PYRIGHT_BROKEN_REASON_PREFIX), outcome
    assert unmeasured_rows(store) == []
    closing = _closing_row(store)
    assert closing['outcome'] == OutcomeKind.post_merge_pyright_broken
    assert 'gates_unmeasured' not in closing


@pytest.mark.timing(reason='the type-check budget expiring is the behaviour under test')
async def test_a_timeout_beside_a_real_failure_decides_nothing_but_is_named(
    repo: Path, tmp_path: Path, git_ops: GitOps, module_budget_config: OrchestratorConfig,
    store: EventStore, caplog: pytest.LogCaptureFixture,
) -> None:
    landing = _landing(repo, tmp_path)
    req = _request(
        module_budget_config, landing.worktree,
        module_configs=[_type_checked('badpkg', 'false'), _hanging_type_check('slowpkg')],
    )

    with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
        outcome = await _finalize(git_ops, req, store, landing)

    assert outcome.reason.startswith(POST_MERGE_PYRIGHT_BROKEN_REASON_PREFIX), outcome
    assert unmeasured_rows(store) == []
    [warning] = [
        record.getMessage() for record in caplog.records
        if 'post-merge unscoped type-check failed for badpkg' in record.getMessage()
    ]
    assert 'slowpkg' in warning


class _HistoryCutOffAtTheMerge(GitOps):
    """The real GitOps over a repo that is shallow at each merge's parents until main advances."""

    def _shallow_file(self) -> Path:
        return self.project_root / '.git' / 'shallow'

    async def merge_to_main(self, *args: Any, **options: Any) -> MergeResult:
        merged = await super().merge_to_main(*args, **options)
        assert merged.merge_commit is not None, merged
        parents = _git(self.project_root, 'show', '-s', '--format=%P', merged.merge_commit).split()
        self._shallow_file().write_text(''.join(f'{parent}\n' for parent in parents))
        return merged

    async def advance_main(self, *args: Any, **options: Any) -> AdvanceOutcome:
        self._shallow_file().unlink()
        return await super().advance_main(*args, **options)


class _NeverAdvances(GitOps):
    """The real GitOps whose every advance of main loses its CAS."""

    async def advance_main(self, *_args: Any, **_options: Any) -> AdvanceOutcome:
        return AdvanceOutcome('cas_failed')


class _BouncingScreen:
    async def screen_item(self, **_options: Any) -> Bounce:
        return Bounce(MergeOutcome('blocked', reason='own defect'), ('inline_suppressions',))


DROP_GUARD_READ = 'diff --name-only --no-renames --diff-filter=AM *'
"""A read only the drop guard makes, so failing it leaves the rest of the lane measured."""


async def _merge_one(
    git_ops: GitOps, config: OrchestratorConfig, store: EventStore, **lane_options: Any,
) -> MergeOutcome:
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(git_ops, queue, event_store=store, **lane_options)
    req = await branch_merge_request(git_ops, config, TASK_ID, filename='feature.py')
    return await merge_through_lane(lane, queue, req)


async def test_a_merge_the_drop_guard_could_not_measure_lands_and_names_it(
    repo: Path, git_config: GitConfig, lane_config: OrchestratorConfig, store: EventStore,
) -> None:
    outcome = await _merge_one(_HistoryCutOffAtTheMerge(git_config, repo), lane_config, store)

    assert outcome.status == 'done', outcome
    [row] = unmeasured_rows(store)
    assert _measured_facts(row) == ('drop_guard', 'drop_guard.merge_base', 1, 'pass')
    closing = _closing_row(store)
    assert closing['outcome'] == OutcomeKind.done
    assert closing['gates_unmeasured'] == ['drop_guard']


async def test_a_merge_a_later_landing_carried_onto_main_names_the_drop_guard(
    repo: Path, tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    store: EventStore, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Main moves to a child of the item's merge commit while that commit is being verified."""
    verified: list[str] = []

    async def passes_as_a_successor_lands(
        worktree: Path, *_args: Any, **_options: Any,
    ) -> VerifyResult:
        verified.append(_git(worktree, 'rev-parse', 'HEAD'))
        _git(repo, 'merge', '-q', '--ff-only', verified[0])
        _commit(repo, {'successor.txt': 'later landing\n'}, 'a later landing')
        return VerifyResult(
            passed=True, test_output='ok', lint_output='', type_output='', summary='ok',
        )

    fail_git_argv(monkeypatch, tmp_path / 'bin', DROP_GUARD_READ)

    outcome = await _merge_one(
        git_ops, lane_config, store,
        verifier=FakeVerifier(delegates_to(passes_as_a_successor_lands)),
    )

    assert outcome.status == 'done', outcome
    assert [outcome.merge_sha] == verified
    assert _git(repo, 'rev-parse', 'main') != outcome.merge_sha
    closing = _closing_row(store)
    assert closing['outcome'] == OutcomeKind.done
    assert closing['gates_unmeasured'] == ['drop_guard']


async def test_only_the_cas_row_that_closes_the_merge_names_the_drop_guard(
    repo: Path, tmp_path: Path, git_config: GitConfig, lane_config: OrchestratorConfig,
    store: EventStore, monkeypatch: pytest.MonkeyPatch,
) -> None:
    fail_git_argv(monkeypatch, tmp_path / 'bin', DROP_GUARD_READ)

    await _merge_one(_NeverAdvances(git_config, repo), lane_config, store)

    *retries, closing = [
        row['data'] for row in store.fetch_events_by_type(EventType.merge_attempt)
    ]
    assert retries
    assert {row['outcome'] for row in retries} == {OutcomeKind.cas_retry}
    assert not any('gates_unmeasured' in row for row in retries)
    assert closing['outcome'] == OutcomeKind.cas_exhausted
    assert closing['gates_unmeasured'] == ['drop_guard']


async def test_a_screened_out_merge_names_the_drop_guard(
    tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    store: EventStore, monkeypatch: pytest.MonkeyPatch,
) -> None:
    fail_git_argv(monkeypatch, tmp_path / 'bin', DROP_GUARD_READ)

    await _merge_one(git_ops, lane_config, store, screen=_BouncingScreen())

    closing = _closing_row(store)
    assert closing['outcome'] == OutcomeKind.screen_failed
    assert closing['gates_unmeasured'] == ['drop_guard']


async def test_a_docs_lane_landing_names_the_drop_guard(
    tmp_path: Path, git_config: GitConfig, store: EventStore, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = seed_repo(tmp_path / 'docs-repo', RepoSeed(
        files=(('docs/a.md', 'a\n'), *REGISTERED_MODULE.items()), message='Initial commit',
    ))
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(repo))
    config = scene_config_with_registry(
        tmp_path / 'config.yaml', repo, git_config,
        narrow_merge_gate=NarrowMergeGateConfig(enabled=True, docs_paths=['docs/**']),
    )
    git_ops = GitOps(git_config, repo)
    worktree = (await git_ops.create_worktree(TASK_ID)).path
    _commit(worktree, {'docs/a.md': 'reworded\n'}, 'reword a.md')
    req = make_merge_request(TASK_ID, TASK_BRANCH, worktree, config)
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(git_ops, queue, event_store=store)
    fail_git_argv(monkeypatch, tmp_path / 'bin', DROP_GUARD_READ)

    async with running_lane(lane) as run:
        await enqueue_merge_request(queue, req, store)
        outcome = await run.outcome(req, timeout=None)

    assert outcome.status == 'done', outcome
    [dequeued] = store.fetch_events_by_type(EventType.merge_dequeued)
    assert dequeued['data']['docs_route'] == 'inline'
    assert _closing_row(store)['gates_unmeasured'] == ['drop_guard']


async def test_a_re_merged_item_carries_the_drop_guard(
    tmp_path: Path, git_ops: GitOps, lane_config: OrchestratorConfig,
    store: EventStore, monkeypatch: pytest.MonkeyPatch,
) -> None:
    req = await branch_merge_request(git_ops, lane_config, TASK_ID, filename='feature.py')
    fail_git_argv(monkeypatch, tmp_path / 'bin', DROP_GUARD_READ)

    item = await remerge_on_main(make_lane(git_ops, event_store=store), req)

    assert isinstance(item, RealMergeItem)
    assert item.gates_unmeasured == (GateId.drop_guard,)
