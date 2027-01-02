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
import dataclasses
import logging
import shutil
import subprocess
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from shared.branch_names import QueuedBranch
from shared.project_layout import CheckoutRootError

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventType
from orchestrator.git_ops import MergeResult
from orchestrator.merge_lane import DiscardingEscalations
from orchestrator.merge_lane.cas_cursor import CasCursor
from orchestrator.merge_lane.finalize_head_liveness import (
    PhantomHeadEvidence,
    PhantomHeadMonitor,
    PhantomSweep,
    alarm_phantom_finalize_head,
    assess_finalize_head,
    worktree_gone,
)
from orchestrator.merge_lane.pipeline_items import (
    DecidedItem,
    InflightEntry,
    LandingCandidate,
    PendingGate,
    RealMergeItem,
    VerifyWorktreeHandle,
)
from orchestrator.merge_lane.types import EscalationRecord, MergeOutcome, MergeRequest
from orchestrator.verify_runner import HostLease

pytestmark = pytest.mark.medium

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

    def test_relative_gitdir_registration_resolves_against_its_admin_entry(
        self, git_repo: Path,
    ) -> None:
        path = _add_worktree(git_repo, '_merge-aaaa1111', 'x')
        shutil.rmtree(path)
        (admin_entry,) = (git_repo / '.git' / 'worktrees').iterdir()
        gitdir_file = admin_entry / 'gitdir'
        relative = Path('..', '..', '..', '.worktrees', '_merge-aaaa1111', '.git')
        assert (admin_entry / relative).resolve() == (path / '.git').resolve()
        gitdir_file.write_text(f'{relative}\n')

        assert worktree_gone(path, git_dir=git_repo / '.git') is False

    def test_linked_worktree_git_file_is_followed_to_the_main_registry(
        self, git_repo: Path,
    ) -> None:
        project_root = _add_worktree(git_repo, 'project-root', 'root')
        path = _add_worktree(git_repo, '_merge-aaaa1111', 'x')
        shutil.rmtree(path)

        assert (project_root / '.git').is_file()
        assert worktree_gone(path, git_dir=project_root / '.git') is False

    def test_git_file_leading_nowhere_raises(self, tmp_path: Path) -> None:
        git_file = tmp_path / '.git'
        git_file.write_text('gitdir: elsewhere\n')

        with pytest.raises(CheckoutRootError):
            worktree_gone(tmp_path / '_merge-never000', git_dir=git_file)

    def test_git_file_with_no_main_checkout_behind_it_raises(self, tmp_path: Path) -> None:
        module_git_dir = tmp_path / 'modules' / 'sub'
        _git(tmp_path, 'init', '--bare', str(module_git_dir))
        checkout = tmp_path / 'sub'
        checkout.mkdir()
        (checkout / '.git').write_text(f'gitdir: {module_git_dir}\n')

        with pytest.raises(CheckoutRootError) as raised:
            worktree_gone(checkout / '_merge-never000', git_dir=checkout / '.git')

        assert raised.value.checkout is not None
        assert raised.value.checkout.resolve() == checkout.resolve()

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
        item=item, cursor=CasCursor.start('def456', verified_on=item.base_sha),
        merge_wt=merge_wt, spec_warm=False,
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
    *, finalize_running: bool = False,
) -> PhantomHeadEvidence | None:
    return assess_finalize_head(
        entry, now=now, budget_secs=BUDGET, git_dir=git_repo / '.git', phase=PHASE,
        finalize_running=finalize_running,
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

    async def test_running_finalize_is_not_a_phantom(
        self, config: OrchestratorConfig, git_repo: Path,
        dead_task: asyncio.Task[MergeOutcome], dead_wt: Path,
    ) -> None:
        entry = _entry(_request(config, git_repo), verify_task=dead_task, merge_wt=dead_wt)

        assert _assess(entry, git_repo, now=STARTED_AT + 10 * BUDGET, finalize_running=True) is None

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
    monitor: PhantomHeadMonitor,
    now: float,
    *rids: str,
    confirm_secs: float = CONFIRM,
    unknown: frozenset[str] = frozenset(),
) -> PhantomSweep:
    return monitor.observe(
        {rid: _evidence(rid, now) for rid in rids}, now,
        confirm_secs=confirm_secs, unknown=unknown,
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

    def test_an_unknown_alarmed_rid_is_neither_cleared_nor_reconfirmed(self) -> None:
        monitor = PhantomHeadMonitor()
        _observe(monitor, 0.0, 'A')
        _observe(monitor, 600.0, 'A')

        assert _observe(monitor, 700.0, unknown=frozenset({'A'})) == NOTHING
        assert _observe(monitor, 800.0, 'A') == NOTHING
        assert _observe(monitor, 1400.0, 'A') == NOTHING

    def test_an_unknown_unalarmed_episode_keeps_its_clock_but_never_confirms(
        self,
    ) -> None:
        monitor = PhantomHeadMonitor()
        _observe(monitor, 0.0, 'A')

        assert _observe(monitor, 650.0, unknown=frozenset({'A'})) == NOTHING
        assert _observe(monitor, 660.0, 'A').confirmed == (_evidence('A', 660.0),)

    def test_an_unknown_rid_starts_no_episode(self) -> None:
        monitor = PhantomHeadMonitor()
        _observe(monitor, 0.0, unknown=frozenset({'A'}))

        assert _observe(monitor, 600.0, 'A') == NOTHING
        assert _observe(monitor, 1200.0, 'A').confirmed == (_evidence('A', 1200.0),)


# ---------------------------------------------------------------------------
# alarm_phantom_finalize_head
# ---------------------------------------------------------------------------

ALARM_EVIDENCE = PhantomHeadEvidence(
    request_id='mr-alarm001',
    task_id='5687',
    branch='5687',
    host='local',
    phase='finalizing',
    worktrees=('/wt/_merge-dead0001', '/wt/_merge-verify'),
    verify_started_at=1000.0,
    verify_age_secs=6012.5,
    budget_secs=5400.0,
    result_resolved=True,
    measured_at=7012.5,
)


class _RecordingPort:
    def __init__(self) -> None:
        self.filed: list[EscalationRecord] = []

    def file(self, record: EscalationRecord) -> str:
        self.filed.append(record)
        return f'esc-{len(self.filed)}'

    def has_open_l1(self, task_id: str, *, category: str) -> bool:
        return False


class _UnreachablePort:
    def file(self, record: EscalationRecord) -> str:
        raise OSError('escalation queue unavailable')

    def has_open_l1(self, task_id: str, *, category: str) -> bool:
        return False


class _RecordingEventStore:
    def __init__(self) -> None:
        self.emitted: list[tuple[EventType, dict[str, Any]]] = []

    def emit(self, event_type: EventType, **kw: Any) -> None:
        self.emitted.append((event_type, kw))


def _phantom_warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        r for r in caplog.records
        if r.name == 'orchestrator.merge_lane'
        and r.levelno == logging.WARNING
        and ALARM_EVIDENCE.request_id in r.getMessage()
    ]


class TestAlarmPhantomFinalizeHead:
    def test_files_one_l1_escalation_keyed_on_the_request(self) -> None:
        port = _RecordingPort()

        alarm_phantom_finalize_head(ALARM_EVIDENCE, escalation=port, event_store=None)

        assert len(port.filed) == 1
        record = port.filed[0]
        assert record.task_id == '__merge_phantom_finalize_head__mr-alarm001'
        assert record.level == 1
        assert record.severity == 'blocking'
        assert record.agent_role == 'orchestrator-merge-liveness-monitor'
        assert record.category == 'merge_request_stuck'
        assert ALARM_EVIDENCE.request_id in record.summary
        assert ALARM_EVIDENCE.task_id in record.summary

    def test_detail_carries_every_evidence_value(self) -> None:
        port = _RecordingPort()

        alarm_phantom_finalize_head(ALARM_EVIDENCE, escalation=port, event_store=None)

        detail = port.filed[0].detail
        for name, value in dataclasses.asdict(ALARM_EVIDENCE).items():
            if name == 'worktrees':
                continue
            assert str(value) in detail, name
        for worktree in ALARM_EVIDENCE.worktrees:
            assert worktree in detail

    def test_emits_escalation_created_with_the_evidence(self) -> None:
        store = _RecordingEventStore()

        alarm_phantom_finalize_head(
            ALARM_EVIDENCE, escalation=_RecordingPort(), event_store=store,
        )

        assert store.emitted == [(
            EventType.escalation_created,
            {
                'task_id': ALARM_EVIDENCE.task_id,
                'phase': 'merge',
                'data': {
                    **dataclasses.asdict(ALARM_EVIDENCE),
                    'worktrees': list(ALARM_EVIDENCE.worktrees),
                },
            },
        )]

    def test_logs_one_warning_naming_the_request(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            alarm_phantom_finalize_head(
                ALARM_EVIDENCE, escalation=_RecordingPort(), event_store=None,
            )

        assert len(_phantom_warnings(caplog)) == 1

    def test_failed_filing_warns_and_logs_but_never_raises(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        store = _RecordingEventStore()

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            alarm_phantom_finalize_head(
                ALARM_EVIDENCE, escalation=_UnreachablePort(), event_store=store,
            )

        assert len(_phantom_warnings(caplog)) == 1
        failures = [
            r for r in caplog.records
            if r.levelno == logging.ERROR and ALARM_EVIDENCE.request_id in r.getMessage()
        ]
        assert len(failures) == 1
        assert failures[0].exc_info is not None
        assert store.emitted == []

    def test_unfiled_escalation_still_warns_but_emits_nothing(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        store = _RecordingEventStore()

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            alarm_phantom_finalize_head(
                ALARM_EVIDENCE, escalation=DiscardingEscalations(), event_store=store,
            )

        assert len(_phantom_warnings(caplog)) == 1
        assert store.emitted == []
