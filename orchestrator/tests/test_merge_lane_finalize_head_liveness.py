"""Tests for orchestrator.merge_lane.finalize_head_liveness (task 3235).

The module detects a finalize head that the merge lane still reports as live
although nothing behind it is: its pending verify/gate task is dead, every
worktree it advertises is gone from disk and from git's registry, and its
verify is older than the no-progress budget.  Every case here goes through
the module's public functions; the registry arm runs against real git.
"""

from __future__ import annotations

import asyncio
import contextlib
import shutil
import subprocess
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import MergeResult
from orchestrator.merge_lane.finalize_head_liveness import (
    PhantomHeadEvidence,
    PhantomHeadMonitor,
    PhantomSweep,
    assess_finalize_head,
    worktree_gone,
)
from orchestrator.merge_lane.types import (
    DecidedItem,
    InflightEntry,
    LandingCandidate,
    MergeOutcome,
    MergeRequest,
    PendingGate,
    QueuedBranch,
    RealMergeItem,
    VerifyWorktreeHandle,
)
from orchestrator.verify_runner import HostLease

# ---------------------------------------------------------------------------
# Fixtures + helpers (per-file duplication convention — see
# test_merge_queue_request_liveness.py)
# ---------------------------------------------------------------------------


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ['git', *args], cwd=repo, check=True, capture_output=True, text=True,
    ).stdout


def _setup_repo(repo: Path) -> None:
    """Initialise a git repository with a single commit on main."""
    _git(repo, 'init', '-b', 'main')
    _git(repo, 'config', 'user.email', 'test@test.com')
    _git(repo, 'config', 'user.name', 'Test')
    (repo / 'README.md').write_text('# Test\n')
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-m', 'Initial commit')


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    repo = tmp_path / 'repo'
    repo.mkdir()
    _setup_repo(repo)
    return repo


def _listed_worktrees(repo: Path) -> set[Path]:
    """Every worktree path ``git worktree list --porcelain`` names."""
    return {
        Path(line.removeprefix('worktree ')).resolve()
        for line in _git(repo, 'worktree', 'list', '--porcelain').splitlines()
        if line.startswith('worktree ')
    }


def _add_worktree(repo: Path, name: str, branch: str) -> Path:
    path = repo / '.worktrees' / name
    _git(repo, 'worktree', 'add', str(path), '-b', branch)
    return path


# ---------------------------------------------------------------------------
# Signal (a): worktree_gone
# ---------------------------------------------------------------------------


class TestWorktreeGone:
    def test_registered_worktree_on_disk_is_not_gone(self, git_repo: Path) -> None:
        path = _add_worktree(git_repo, '_merge-aaaa1111', 'x')

        assert worktree_gone(path, git_dir=git_repo / '.git') is False

    def test_removed_from_disk_but_still_registered_is_not_gone(
        self, git_repo: Path,
    ) -> None:
        path = _add_worktree(git_repo, '_merge-aaaa1111', 'x')
        shutil.rmtree(path)

        assert path.resolve() in _listed_worktrees(git_repo)
        assert worktree_gone(path, git_dir=git_repo / '.git') is False

    def test_removed_and_pruned_is_gone(self, git_repo: Path) -> None:
        path = _add_worktree(git_repo, '_merge-aaaa1111', 'x')
        shutil.rmtree(path)
        _git(git_repo, 'worktree', 'prune')

        assert path.resolve() not in _listed_worktrees(git_repo)
        assert worktree_gone(path, git_dir=git_repo / '.git') is True

    def test_never_created_without_any_registry_is_gone(self, git_repo: Path) -> None:
        path = git_repo / '.worktrees' / '_merge-never000'

        assert not (git_repo / '.git' / 'worktrees').exists()
        assert worktree_gone(path, git_dir=git_repo / '.git') is True

    def test_unrelated_registration_does_not_count(self, git_repo: Path) -> None:
        _add_worktree(git_repo, '_merge-other222', 'y')
        path = git_repo / '.worktrees' / '_merge-never000'

        assert worktree_gone(path, git_dir=git_repo / '.git') is True



# ---------------------------------------------------------------------------
# assess_finalize_head: the three ANDed signals
# ---------------------------------------------------------------------------

STARTED_AT = 1000.0
BUDGET = 100.0
PHASE = 'finalizing'


@pytest.fixture
def config(git_repo: Path) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=git_repo,
        git=GitConfig(
            main_branch='main',
            branch_prefix='task/',
            remote='origin',
            worktree_dir='.worktrees',
            push_after_advance=False,
        ),
    )


@pytest.fixture
def dead_wt(git_repo: Path) -> Path:
    """A merge worktree path that was never created."""
    return git_repo / '.worktrees' / '_merge-dead0001'


@pytest.fixture
def live_wt(git_repo: Path) -> Path:
    path = git_repo / '.worktrees' / '_merge-verify'
    path.mkdir(parents=True)
    return path


async def _finishes() -> MergeOutcome:
    return MergeOutcome('done')


async def _never_finishes() -> MergeOutcome:
    await asyncio.Event().wait()
    return MergeOutcome('done')


@pytest_asyncio.fixture
async def dead_task() -> asyncio.Task[MergeOutcome]:
    task = asyncio.create_task(_finishes())
    await task
    return task


@pytest_asyncio.fixture
async def live_task() -> AsyncIterator[asyncio.Task[MergeOutcome]]:
    task = asyncio.create_task(_never_finishes())
    yield task
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


def _request(config: OrchestratorConfig, git_repo: Path) -> MergeRequest:
    return MergeRequest(
        task_id='4242',
        branch=QueuedBranch.parse('4242', config.git.branch_prefix),
        worktree=git_repo,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=config,
        result=asyncio.get_running_loop().create_future(),
        request_id='mr-phantom1',
    )


def _gate(
    req: MergeRequest, task: asyncio.Task[MergeOutcome], merge_wt: Path,
) -> PendingGate:
    item = RealMergeItem(
        request=req,
        merge_result=MergeResult(success=True),
        merge_wt=merge_wt,
        base_sha='abc123',
        speculative=False,
    )
    candidate = LandingCandidate(
        item=item, sha='def456', merge_wt=merge_wt, spec_warm=False,
        warm_results={}, verified_commit='def456',
    )
    return PendingGate(
        task=task, candidate=candidate, rebased_sha='fed654', rebased_onto='cba321',
    )


def _entry(
    req: MergeRequest,
    *,
    verify_task: asyncio.Task[MergeOutcome] | None,
    merge_wt: Path | None,
    verify_wt: VerifyWorktreeHandle | None = None,
    gate: PendingGate | None = None,
    started_at: float | None = STARTED_AT,
) -> InflightEntry:
    return InflightEntry(
        item=DecidedItem(
            request=req,
            immediate_outcome=MergeOutcome('blocked', reason='test-filler'),
            base_sha='abc123',
            speculative=False,
        ),
        lease=HostLease(name='local', runner=None, is_local=True),
        verify_task=verify_task,
        merge_wt=merge_wt,
        was_speculative=False,
        started_at=started_at,
        verify_wt=verify_wt,
        gate=gate,
    )


def _assess(
    entry: InflightEntry, git_repo: Path, now: float = STARTED_AT + BUDGET,
) -> PhantomHeadEvidence | None:
    return assess_finalize_head(
        entry, now=now, budget_secs=BUDGET, git_dir=git_repo / '.git', phase=PHASE,
    )


@pytest.mark.asyncio
class TestAssessFinalizeHead:
    async def test_all_three_signals_yield_evidence_at_the_budget_boundary(
        self, config: OrchestratorConfig, git_repo: Path,
        dead_task: asyncio.Task[MergeOutcome], dead_wt: Path,
    ) -> None:
        req = _request(config, git_repo)
        entry = _entry(req, verify_task=dead_task, merge_wt=dead_wt)

        assert _assess(entry, git_repo) == PhantomHeadEvidence(
            request_id='mr-phantom1',
            task_id='4242',
            branch='4242',
            host='local',
            phase=PHASE,
            worktrees=(str(dead_wt),),
            verify_started_at=STARTED_AT,
            verify_age_secs=BUDGET,
            budget_secs=BUDGET,
            result_resolved=False,
            measured_at=STARTED_AT + BUDGET,
        )

    async def test_running_verify_task_is_not_a_phantom(
        self, config: OrchestratorConfig, git_repo: Path,
        live_task: asyncio.Task[MergeOutcome], dead_wt: Path,
    ) -> None:
        entry = _entry(_request(config, git_repo), verify_task=live_task, merge_wt=dead_wt)

        assert _assess(entry, git_repo) is None

    async def test_head_with_no_task_at_all_is_a_phantom(
        self, config: OrchestratorConfig, git_repo: Path, dead_wt: Path,
    ) -> None:
        entry = _entry(_request(config, git_repo), verify_task=None, merge_wt=dead_wt)

        assert _assess(entry, git_repo) is not None

    async def test_under_budget_is_not_a_phantom(
        self, config: OrchestratorConfig, git_repo: Path,
        dead_task: asyncio.Task[MergeOutcome], dead_wt: Path,
    ) -> None:
        entry = _entry(_request(config, git_repo), verify_task=dead_task, merge_wt=dead_wt)

        assert _assess(entry, git_repo, now=STARTED_AT + BUDGET - 1.0) is None

    async def test_unstamped_start_is_not_a_phantom(
        self, config: OrchestratorConfig, git_repo: Path,
        dead_task: asyncio.Task[MergeOutcome], dead_wt: Path,
    ) -> None:
        entry = _entry(
            _request(config, git_repo), verify_task=dead_task, merge_wt=dead_wt,
            started_at=None,
        )

        assert _assess(entry, git_repo) is None

    async def test_live_verify_lane_keeps_the_head_alive(
        self, config: OrchestratorConfig, git_repo: Path,
        dead_task: asyncio.Task[MergeOutcome], dead_wt: Path, live_wt: Path,
    ) -> None:
        entry = _entry(
            _request(config, git_repo), verify_task=dead_task, merge_wt=dead_wt,
            verify_wt=VerifyWorktreeHandle(merge_wt=live_wt),
        )

        assert _assess(entry, git_repo) is None

    async def test_every_gone_worktree_is_carried_once(
        self, config: OrchestratorConfig, git_repo: Path,
        dead_task: asyncio.Task[MergeOutcome], dead_wt: Path,
    ) -> None:
        req = _request(config, git_repo)
        dead_lane = git_repo / '.worktrees' / '_merge-verify'
        both = _entry(
            req, verify_task=dead_task, merge_wt=dead_wt,
            verify_wt=VerifyWorktreeHandle(merge_wt=dead_lane),
        )
        same = _entry(
            req, verify_task=dead_task, merge_wt=dead_wt,
            verify_wt=VerifyWorktreeHandle(merge_wt=dead_wt),
        )

        both_evidence = _assess(both, git_repo)
        same_evidence = _assess(same, git_repo)

        assert both_evidence is not None
        assert both_evidence.worktrees == (str(dead_wt), str(dead_lane))
        assert same_evidence is not None
        assert same_evidence.worktrees == (str(dead_wt),)

    async def test_merge_worktree_on_disk_is_not_a_phantom(
        self, config: OrchestratorConfig, git_repo: Path,
        dead_task: asyncio.Task[MergeOutcome], live_wt: Path,
    ) -> None:
        entry = _entry(_request(config, git_repo), verify_task=dead_task, merge_wt=live_wt)

        assert _assess(entry, git_repo) is None

    async def test_resolved_result_is_reported(
        self, config: OrchestratorConfig, git_repo: Path,
        dead_task: asyncio.Task[MergeOutcome], dead_wt: Path,
    ) -> None:
        req = _request(config, git_repo)
        req.result.set_result(MergeOutcome('done'))
        entry = _entry(req, verify_task=dead_task, merge_wt=dead_wt)

        evidence = _assess(entry, git_repo)

        assert evidence is not None
        assert evidence.result_resolved is True

    async def test_nothing_advertised_yields_empty_worktrees(
        self, config: OrchestratorConfig, git_repo: Path,
        dead_task: asyncio.Task[MergeOutcome],
    ) -> None:
        entry = _entry(_request(config, git_repo), verify_task=dead_task, merge_wt=None)

        evidence = _assess(entry, git_repo)

        assert evidence is not None
        assert evidence.worktrees == ()

    async def test_running_parked_gate_keeps_the_head_alive(
        self, config: OrchestratorConfig, git_repo: Path,
        dead_task: asyncio.Task[MergeOutcome], live_task: asyncio.Task[MergeOutcome], dead_wt: Path,
    ) -> None:
        req = _request(config, git_repo)
        entry = _entry(
            req, verify_task=dead_task, merge_wt=dead_wt,
            gate=_gate(req, live_task, dead_wt),
        )

        assert _assess(entry, git_repo) is None

    async def test_finished_gate_on_an_adopted_head_is_a_phantom(
        self, config: OrchestratorConfig, git_repo: Path,
        dead_task: asyncio.Task[MergeOutcome], dead_wt: Path,
    ) -> None:
        req = _request(config, git_repo)
        entry = _entry(
            req, verify_task=None, merge_wt=dead_wt,
            gate=_gate(req, dead_task, dead_wt),
        )

        assert _assess(entry, git_repo) is not None


# ---------------------------------------------------------------------------
# PhantomHeadMonitor: confirmation window + per-episode dedup
# ---------------------------------------------------------------------------

CONFIRM = 600.0
NOTHING = PhantomSweep(confirmed=(), cleared=())


def _evidence(request_id: str, measured_at: float) -> PhantomHeadEvidence:
    return PhantomHeadEvidence(
        request_id=request_id,
        task_id=f'task-{request_id}',
        branch=f'task-{request_id}',
        host='local',
        phase=PHASE,
        worktrees=(f'/wt/_merge-{request_id}',),
        verify_started_at=0.0,
        verify_age_secs=measured_at,
        budget_secs=BUDGET,
        result_resolved=False,
        measured_at=measured_at,
    )


def _observe(
    monitor: PhantomHeadMonitor, now: float, *rids: str, confirm_secs: float = CONFIRM,
) -> PhantomSweep:
    return monitor.observe(
        {rid: _evidence(rid, now) for rid in rids}, now, confirm_secs=confirm_secs,
    )


class TestPhantomHeadMonitor:
    def test_first_observation_confirms_nothing(self) -> None:
        assert _observe(PhantomHeadMonitor(), 0.0, 'A') == NOTHING

    def test_confirms_once_at_the_inclusive_window_boundary(self) -> None:
        monitor = PhantomHeadMonitor()
        _observe(monitor, 0.0, 'A')

        assert _observe(monitor, 599.0, 'A') == NOTHING
        assert _observe(monitor, 600.0, 'A') == PhantomSweep(
            confirmed=(_evidence('A', 600.0),), cleared=(),
        )
        assert _observe(monitor, 630.0, 'A') == NOTHING

    def test_omission_ends_an_alarmed_episode_and_restarts_the_clock(self) -> None:
        monitor = PhantomHeadMonitor()
        _observe(monitor, 0.0, 'A')
        _observe(monitor, 600.0, 'A')

        assert _observe(monitor, 700.0) == PhantomSweep(confirmed=(), cleared=('A',))
        assert _observe(monitor, 800.0, 'A') == NOTHING
        assert _observe(monitor, 1399.0, 'A') == NOTHING
        assert _observe(monitor, 1400.0, 'A').confirmed == (_evidence('A', 1400.0),)

    def test_omission_of_an_unalarmed_episode_clears_nothing(self) -> None:
        monitor = PhantomHeadMonitor()
        _observe(monitor, 0.0, 'A')

        assert _observe(monitor, 100.0) == NOTHING

    def test_rids_are_tracked_independently(self) -> None:
        monitor = PhantomHeadMonitor()
        _observe(monitor, 0.0, 'A')
        _observe(monitor, 300.0, 'A', 'B')

        assert _observe(monitor, 600.0, 'A', 'B').confirmed == (_evidence('A', 600.0),)
        assert _observe(monitor, 899.0, 'A', 'B') == NOTHING
        assert _observe(monitor, 900.0, 'A', 'B').confirmed == (_evidence('B', 900.0),)

    def test_confirm_secs_is_read_per_call(self) -> None:
        assert _observe(PhantomHeadMonitor(), 5.0, 'A', confirm_secs=0.0).confirmed == (
            _evidence('A', 5.0),
        )
