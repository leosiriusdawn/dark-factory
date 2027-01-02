"""The merge lane's heartbeat sweep for a phantom finalize head (task 3235).

Three private seams are used, the first two established elsewhere in the suite:

* ``_register_item(entry, initial=ItemLifecycleState.VERIFYING)`` strands an
  ``InflightEntry`` in ``_live_items`` with nothing behind it.  That state is
  unreachable through public paths by construction, which is why it needed a
  backstop; test_merge_queue_finalize_head_visibility.py strands heads the
  same way.
* ``_maybe_log_queue_heartbeat(now)`` is the clock-injectable heartbeat poll,
  driven exactly as TestHeartbeatWiringRunsLivenessCheckFirst in
  test_merge_queue_request_liveness.py drives it.
* ``_finalize_inflight(entry)`` resumes a head parked on a gate re-verify
  whose task never finishes, so a real finalize stays open across heartbeats
  with nothing but a dead verify behind the entry, as a long post-advance
  gate does after the merge worktree is removed.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _git_fixtures import seed_repo
from _merge_lane_fakes import (
    FakeClock,
    FakeVerifier,
    RecordingEscalations,
    lane_scene_config,
    make_lane,
)
from shared.branch_names import QueuedBranch

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps, MergeResult
from orchestrator.merge_lane import MergeLane
from orchestrator.merge_lane.cas_cursor import CasCursor
from orchestrator.merge_lane.pipeline_items import (
    DecidedItem,
    InflightEntry,
    LandingCandidate,
    PendingGate,
    RealMergeItem,
    VerifyWorktreeHandle,
)
from orchestrator.merge_lane.types import ItemLifecycleState, MergeOutcome, MergeRequest
from orchestrator.verify_runner import HostLease

pytestmark = pytest.mark.medium

PHANTOM_PREFIX = '__merge_phantom_finalize_head__'

# ---------------------------------------------------------------------------
# Fixtures + helpers (per-file duplication convention — see
# test_merge_queue_request_liveness.py)
# ---------------------------------------------------------------------------


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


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


class _FirstSubmitFails(RecordingEscalations):
    """An escalation queue whose first ``submit`` raises, as an unreachable
    queue would, and which records every later one."""

    def __init__(self) -> None:
        super().__init__()
        self._failed_once = False

    def submit(self, escalation: Any) -> None:
        if not self._failed_once:
            self._failed_once = True
            raise OSError('escalation queue unavailable')
        super().submit(escalation)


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
        budget = lane.timing_budgets.no_progress_budget_secs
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
        budget = lane.timing_budgets.no_progress_budget_secs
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
        budget = lane.timing_budgets.no_progress_budget_secs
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

    async def test_finalize_in_progress_never_alarms(
        self, lane: MergeLane, config: OrchestratorConfig, git_ops: GitOps,
        clock: FakeClock, escalations: RecordingEscalations,
        dead_task: asyncio.Task[MergeOutcome], live_task: asyncio.Task[MergeOutcome],
    ) -> None:
        t0 = clock.now()
        budget = lane.timing_budgets.no_progress_budget_secs
        confirm = lane.PHANTOM_FINALIZE_HEAD_CONFIRM_SECS
        merge_wt = git_ops.worktree_base / '_merge-gone0001'
        entry = _strand(
            lane, config, request_id='mr-land0001', task_id='5691',
            verify_task=dead_task, merge_wt=merge_wt, started_at=t0,
        )
        item = RealMergeItem(
            request=entry.item.request, merge_result=MergeResult(success=True),
            merge_wt=merge_wt, base_sha='abc123', speculative=False,
        )
        entry.gate = PendingGate(
            task=live_task,
            candidate=LandingCandidate(
                item=item, cursor=CasCursor.start('def456', verified_on=item.base_sha),
                merge_wt=merge_wt, spec_warm=False,
                warm_results={}, verified_commit='def456',
            ),
            rebased_sha='fed654', rebased_onto='cba321',
        )
        finalize = asyncio.create_task(lane._finalize_inflight(entry))
        await asyncio.sleep(0)
        assert entry.gate is None, 'finalize did not reach its gate await'

        for now in (t0 + budget, t0 + budget + confirm, t0 + budget + confirm + 7200):
            lane._maybe_log_queue_heartbeat(now)
        assert _phantom_escalations(escalations) == []

        finalize.cancel()
        with pytest.raises(asyncio.CancelledError):
            await finalize
        for now in (t0 + budget + confirm + 7300, t0 + budget + 2 * confirm + 7300):
            lane._maybe_log_queue_heartbeat(now)
        assert _phantom_escalations(escalations) == ['mr-land0001']

    async def test_a_failing_assessment_blinds_only_its_own_candidate(
        self, lane: MergeLane, config: OrchestratorConfig, git_ops: GitOps,
        clock: FakeClock, escalations: RecordingEscalations,
        dead_task: asyncio.Task[MergeOutcome], caplog: pytest.LogCaptureFixture,
    ) -> None:
        t0 = clock.now()
        budget = lane.timing_budgets.no_progress_budget_secs
        confirm = lane.PHANTOM_FINALIZE_HEAD_CONFIRM_SECS
        _strand(
            lane, config, request_id='mr-boom0001', task_id='5690',
            verify_task=dead_task, merge_wt=git_ops.worktree_base / '_merge-dead0001',
            started_at=t0, verify_wt=_ExplodingHandle(),
        )
        _strand(
            lane, config, request_id='mr-dead0002', task_id='5830',
            verify_task=dead_task, merge_wt=git_ops.worktree_base / '_merge-dead0002',
            started_at=t0,
        )

        with caplog.at_level(logging.INFO, logger='orchestrator.merge_lane'):
            lane._maybe_log_queue_heartbeat(t0 + budget)
            emitted = lane._maybe_log_queue_heartbeat(t0 + budget + confirm)

        assert emitted is True
        assert _phantom_escalations(escalations) == ['mr-dead0002']
        failures = [
            r for r in caplog.records
            if r.levelno == logging.ERROR and 'mr-boom0001' in r.getMessage()
        ]
        assert len(failures) == 2
        assert all(r.exc_info is not None for r in failures)

    async def test_a_transient_assessment_failure_neither_ends_nor_refiles_the_episode(
        self, lane: MergeLane, config: OrchestratorConfig, git_ops: GitOps,
        clock: FakeClock, escalations: RecordingEscalations,
        dead_task: asyncio.Task[MergeOutcome], caplog: pytest.LogCaptureFixture,
    ) -> None:
        t0 = clock.now()
        budget = lane.timing_budgets.no_progress_budget_secs
        confirm = lane.PHANTOM_FINALIZE_HEAD_CONFIRM_SECS
        entry = _strand(
            lane, config, request_id='mr-flap0001', task_id='5692',
            verify_task=dead_task, merge_wt=git_ops.worktree_base / '_merge-flap0001',
            started_at=t0,
        )

        sweeps: list[tuple[float, VerifyWorktreeHandle | None]] = [
            (t0 + budget, None),
            (t0 + budget + confirm, None),
            (t0 + budget + confirm + 30, _ExplodingHandle()),
            (t0 + budget + confirm + 60, None),
            (t0 + budget + 2 * confirm + 60, None),
        ]

        with caplog.at_level(logging.INFO, logger='orchestrator.merge_lane'):
            for now, verify_wt in sweeps:
                entry.verify_wt = verify_wt
                lane._maybe_log_queue_heartbeat(now)

        assert _phantom_escalations(escalations) == ['mr-flap0001']
        assert not any('episode ended' in r.getMessage() for r in caplog.records)

    async def test_a_failed_filing_costs_no_other_phantom_its_alarm(
        self, git_ops: GitOps, config: OrchestratorConfig, clock: FakeClock,
        dead_task: asyncio.Task[MergeOutcome], caplog: pytest.LogCaptureFixture,
    ) -> None:
        escalations = _FirstSubmitFails()
        lane = make_lane(
            git_ops, verifier=FakeVerifier(), clock=clock, escalation_queue=escalations,
        )
        t0 = clock.now()
        budget = lane.timing_budgets.no_progress_budget_secs
        confirm = lane.PHANTOM_FINALIZE_HEAD_CONFIRM_SECS
        stranded = {'mr-dead0001', 'mr-dead0002'}
        for n, request_id in enumerate(sorted(stranded)):
            _strand(
                lane, config, request_id=request_id, task_id=f'58{n}0',
                verify_task=dead_task,
                merge_wt=git_ops.worktree_base / f'_merge-{request_id}',
                started_at=t0,
            )

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            for now in (t0 + budget, t0 + budget + confirm):
                lane._maybe_log_queue_heartbeat(now)

        filed = _phantom_escalations(escalations)
        assert len(filed) == 1
        (unfiled,) = stranded - set(filed)
        failures = [
            r for r in caplog.records
            if r.levelno == logging.ERROR and unfiled in r.getMessage()
        ]
        assert len(failures) == 1
        assert failures[0].exc_info is not None
        assert len(_phantom_warnings(caplog)) == 2

    async def test_every_accreted_phantom_alarms_not_only_the_chosen_head(
        self, lane: MergeLane, config: OrchestratorConfig, git_ops: GitOps,
        clock: FakeClock, escalations: RecordingEscalations,
        dead_task: asyncio.Task[MergeOutcome], caplog: pytest.LogCaptureFixture,
    ) -> None:
        t0 = clock.now()
        budget = lane.timing_budgets.no_progress_budget_secs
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
