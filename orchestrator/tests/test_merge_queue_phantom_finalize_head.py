"""The merge lane's heartbeat sweep for a phantom finalize head (task 3235).

Two private seams are used, both established elsewhere in the suite:

* ``_register_item(entry, initial=ItemLifecycleState.VERIFYING)`` strands an
  ``InflightEntry`` in ``_live_items`` with nothing behind it.  That state is
  unreachable through public paths by construction, which is why it needed a
  backstop; test_merge_queue_finalize_head_visibility.py strands heads the
  same way.
* ``_maybe_log_queue_heartbeat(now)`` is the clock-injectable heartbeat poll,
  driven exactly as TestHeartbeatWiringRunsLivenessCheckFirst in
  test_merge_queue_request_liveness.py drives it.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio
from _merge_lane_fakes import (
    FakeClock,
    FakeVerifier,
    RecordingEscalations,
    lane_scene_config,
    make_lane,
)

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps, _run
from orchestrator.merge_lane import MergeLane
from orchestrator.merge_lane.types import (
    DecidedItem,
    InflightEntry,
    ItemLifecycleState,
    MergeOutcome,
    MergeRequest,
    QueuedBranch,
    VerifyWorktreeHandle,
)
from orchestrator.verify_runner import HostLease

PHANTOM_PREFIX = '__merge_phantom_finalize_head__'

# ---------------------------------------------------------------------------
# Fixtures + helpers (per-file duplication convention — see
# test_merge_queue_request_liveness.py)
# ---------------------------------------------------------------------------


async def _setup_repo(repo: Path) -> None:
    """Initialise a git repository with a single commit on main."""
    await _run(['git', 'init', '-b', 'main'], cwd=repo)
    await _run(['git', 'config', 'user.email', 'test@test.com'], cwd=repo)
    await _run(['git', 'config', 'user.name', 'Test'], cwd=repo)
    (repo / 'README.md').write_text('# Test\n')
    await _run(['git', 'add', '-A'], cwd=repo)
    await _run(['git', 'commit', '-m', 'Initial commit'], cwd=repo)


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    repo = tmp_path / 'repo'
    repo.mkdir()
    asyncio.run(_setup_repo(repo))
    return repo


@pytest.fixture
def git_config() -> GitConfig:
    return GitConfig(
        main_branch='main',
        branch_prefix='task/',
        remote='origin',
        worktree_dir='.worktrees',
        push_after_advance=False,
    )


@pytest.fixture
def git_ops(git_config: GitConfig, git_repo: Path) -> GitOps:
    return GitOps(git_config, git_repo)


@pytest.fixture
def config(git_repo: Path, git_config: GitConfig) -> OrchestratorConfig:
    return lane_scene_config(git_repo, git_config)


@pytest.fixture
def escalations() -> RecordingEscalations:
    return RecordingEscalations()


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest_asyncio.fixture
async def lane(
    git_ops: GitOps, clock: FakeClock, escalations: RecordingEscalations,
) -> MergeLane:
    return make_lane(
        git_ops, verifier=FakeVerifier(), clock=clock, escalation_queue=escalations,
    )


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


class _ExplodingHandle(VerifyWorktreeHandle):
    """A verify-worktree handle whose ``merge_wt`` read raises."""

    def __getattribute__(self, name: str) -> object:
        if name == 'merge_wt':
            raise RuntimeError('exploding verify handle')
        return super().__getattribute__(name)


def _strand(
    lane: MergeLane,
    config: OrchestratorConfig,
    *,
    request_id: str,
    task_id: str,
    verify_task: asyncio.Task[MergeOutcome] | None,
    merge_wt: Path,
    started_at: float,
    verify_wt: VerifyWorktreeHandle | None = None,
) -> InflightEntry:
    req = MergeRequest(
        task_id=task_id,
        branch=QueuedBranch.parse(task_id, config.git.branch_prefix),
        worktree=config.project_root,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=config,
        result=asyncio.get_running_loop().create_future(),
        request_id=request_id,
    )
    entry = InflightEntry(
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
    )
    lane._register_item(entry, initial=ItemLifecycleState.VERIFYING)
    return entry


def _phantom_escalations(escalations: RecordingEscalations) -> list[str]:
    """The request ids of every phantom escalation filed, in order."""
    return [
        esc.task_id.removeprefix(PHANTOM_PREFIX)
        for esc in escalations.filed
        if esc.task_id.startswith(PHANTOM_PREFIX)
    ]


def _phantom_warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        r for r in caplog.records
        if r.levelno == logging.WARNING and r.module == 'finalize_head_liveness'
    ]


# ---------------------------------------------------------------------------
# The heartbeat sweep
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestHeartbeatSweepsPhantomFinalizeHeads:
    async def test_alarms_once_after_the_confirmation_window(
        self, lane: MergeLane, config: OrchestratorConfig, git_ops: GitOps,
        clock: FakeClock, escalations: RecordingEscalations,
        dead_task: asyncio.Task[MergeOutcome], caplog: pytest.LogCaptureFixture,
    ) -> None:
        t0 = clock.now()
        budget = lane.INFLIGHT_VERIFY_PROGRESS_BUDGET_SECS
        confirm = lane.PHANTOM_FINALIZE_HEAD_CONFIRM_SECS
        _strand(
            lane, config, request_id='mr-dead0001', task_id='5687',
            verify_task=dead_task, merge_wt=git_ops.worktree_base / '_merge-dead0001',
            started_at=t0,
        )

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            lane._maybe_log_queue_heartbeat(t0 + budget)
            lane._maybe_log_queue_heartbeat(t0 + budget + confirm - 1)
            assert _phantom_escalations(escalations) == []

            lane._maybe_log_queue_heartbeat(t0 + budget + confirm)
            assert _phantom_escalations(escalations) == ['mr-dead0001']

            lane._maybe_log_queue_heartbeat(t0 + budget + confirm + 30)
            assert _phantom_escalations(escalations) == ['mr-dead0001']

        assert len(_phantom_warnings(caplog)) == 1

    async def test_running_verify_never_alarms(
        self, lane: MergeLane, config: OrchestratorConfig, git_ops: GitOps,
        clock: FakeClock, escalations: RecordingEscalations,
        live_task: asyncio.Task[MergeOutcome],
    ) -> None:
        t0 = clock.now()
        budget = lane.INFLIGHT_VERIFY_PROGRESS_BUDGET_SECS
        confirm = lane.PHANTOM_FINALIZE_HEAD_CONFIRM_SECS
        _strand(
            lane, config, request_id='mr-live0001', task_id='5688',
            verify_task=live_task, merge_wt=git_ops.worktree_base / '_merge-dead0001',
            started_at=t0,
        )

        for now in (t0 + budget, t0 + budget + confirm, t0 + budget + confirm + 3600):
            lane._maybe_log_queue_heartbeat(now)

        assert _phantom_escalations(escalations) == []

    async def test_merge_worktree_on_disk_never_alarms(
        self, lane: MergeLane, config: OrchestratorConfig, git_ops: GitOps,
        clock: FakeClock, escalations: RecordingEscalations,
        dead_task: asyncio.Task[MergeOutcome],
    ) -> None:
        t0 = clock.now()
        budget = lane.INFLIGHT_VERIFY_PROGRESS_BUDGET_SECS
        confirm = lane.PHANTOM_FINALIZE_HEAD_CONFIRM_SECS
        merge_wt = git_ops.worktree_base / '_merge-live0001'
        merge_wt.mkdir(parents=True)
        _strand(
            lane, config, request_id='mr-disk0001', task_id='5689',
            verify_task=dead_task, merge_wt=merge_wt, started_at=t0,
        )

        for now in (t0 + budget, t0 + budget + confirm, t0 + budget + confirm + 3600):
            lane._maybe_log_queue_heartbeat(now)

        assert _phantom_escalations(escalations) == []

    async def test_a_failing_sweep_never_suppresses_the_depth_heartbeat(
        self, lane: MergeLane, config: OrchestratorConfig, git_ops: GitOps,
        clock: FakeClock, dead_task: asyncio.Task[MergeOutcome],
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        t0 = clock.now()
        budget = lane.INFLIGHT_VERIFY_PROGRESS_BUDGET_SECS
        confirm = lane.PHANTOM_FINALIZE_HEAD_CONFIRM_SECS
        _strand(
            lane, config, request_id='mr-boom0001', task_id='5690',
            verify_task=dead_task, merge_wt=git_ops.worktree_base / '_merge-dead0001',
            started_at=t0, verify_wt=_ExplodingHandle(),
        )

        with caplog.at_level(logging.INFO, logger='orchestrator.merge_lane'):
            emitted = lane._maybe_log_queue_heartbeat(t0 + budget + confirm)

        assert emitted is True
        failures = [
            r for r in caplog.records
            if r.levelno == logging.ERROR
            and 'phantom-finalize-head check failed' in r.getMessage()
        ]
        assert len(failures) == 1
        assert failures[0].exc_info is not None

    async def test_every_accreted_phantom_alarms_not_only_the_chosen_head(
        self, lane: MergeLane, config: OrchestratorConfig, git_ops: GitOps,
        clock: FakeClock, escalations: RecordingEscalations,
        dead_task: asyncio.Task[MergeOutcome], caplog: pytest.LogCaptureFixture,
    ) -> None:
        t0 = clock.now()
        budget = lane.INFLIGHT_VERIFY_PROGRESS_BUDGET_SECS
        confirm = lane.PHANTOM_FINALIZE_HEAD_CONFIRM_SECS
        _strand(
            lane, config, request_id='mr-dead0001', task_id='5687',
            verify_task=dead_task, merge_wt=git_ops.worktree_base / '_merge-dead0001',
            started_at=t0,
        )
        _strand(
            lane, config, request_id='mr-dead0002', task_id='5830',
            verify_task=dead_task, merge_wt=git_ops.worktree_base / '_merge-dead0002',
            started_at=t0,
        )

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            lane._maybe_log_queue_heartbeat(t0 + budget)
            lane._maybe_log_queue_heartbeat(t0 + budget + confirm)
            head_of_line = lane.snapshot()['head_of_line']

        assert sorted(_phantom_escalations(escalations)) == ['mr-dead0001', 'mr-dead0002']
        assert head_of_line == '5687'
        assert any(
            'extra InflightEntry object(s)' in r.getMessage() for r in caplog.records
        )
