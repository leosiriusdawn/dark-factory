"""Tests for orchestrator.queued_work_main_conflicts (task 14698): which pending
tasks are offered only ordinary starts because their own commits conflict
with main alone.

Every test runs on a REAL temp git repository built by the replay scenes of
``orchestrator/tests/_stacked_repo.py``.  The clocks are passed per call: the
wall clock anchors the persisted window, the monotonic clock the re-check
poll.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path

import pytest
from _stacked_repo import (
    F_FILE,
    ReplayScene,
    build_clean_replay,
    build_conflicting_replay,
    commit_files,
    fail_git_calls_starting,
    git,
    make_repo,
)

from orchestrator.event_store import EventType
from orchestrator.git_ops import GitOps, _run
from orchestrator.main_replay_conflict import (
    MAIN_REPLAY_CONFLICT_REF_NAMESPACE,
    MainReplayConflict,
    MainReplayConflictLedger,
)
from orchestrator.queued_work_main_conflicts import LedgerLoad, LedgerLoadState, MainConflicts

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

WALL = 1_766_570_000.0
RETRY = 3_600.0
POLL = 300.0


class _Runner:
    """The real runner, recording every git call.  A call whose arguments
    start with ``failing`` answers rc 128 while it is set; the first call of
    the ``pause_at`` subcommand waits for ``release`` once ``entered`` is set."""

    def __init__(self) -> None:
        self.calls: list[list[str]] = []
        self.failing: tuple[str, ...] | None = None
        self.pause_at: str | None = None
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def __call__(self, cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
        self.calls.append(list(cmd))
        if self.failing and tuple(cmd[1:1 + len(self.failing)]) == self.failing:
            return 128, '', 'fatal: injected failure'
        if self.pause_at is not None and cmd[1] == self.pause_at:
            self.pause_at = None
            self.entered.set()
            await self.release.wait()
        return await _run(cmd, cwd=cwd)

    def count(self, subcommand: str) -> int:
        return sum(1 for cmd in self.calls if cmd[1] == subcommand)


@dataclass
class _Recorder:
    events: list[tuple[EventType, str, dict[str, object]]] = field(default_factory=list)
    lifted: list[str] = field(default_factory=list)

    def emit(self, event_type: EventType, task_id: str, data: dict[str, object]) -> None:
        self.events.append((event_type, task_id, data))

    def on_lift(self, task_id: str) -> None:
        self.lifted.append(task_id)

    def of(self, event_type: EventType) -> list[tuple[str, dict[str, object]]]:
        return [(task_id, data) for kind, task_id, data in self.events if kind is event_type]


@dataclass
class _Rig:
    scene: ReplayScene
    runner: _Runner
    recorder: _Recorder
    conflicts: MainConflicts

    @property
    def task_id(self) -> str:
        return self.scene.name

    def fresh(self) -> _Rig:
        """A new MainConflicts over the same repository: a restart."""
        return _rig_over(self.scene)

    async def note(self, *, wall_now: float = WALL) -> None:
        await self.conflicts.note_replay_conflict(self.task_id, wall_now=wall_now, retry_secs=RETRY)

    def suppressing(self, *, wall_now: float = WALL) -> MainReplayConflict | None:
        return self.conflicts.suppressing(self.task_id, wall_now=wall_now, retry_secs=RETRY)

    async def refresh(
        self, *, now: float, wall_now: float = WALL, pending: tuple[str, ...] | None = None,
    ) -> None:
        await self.conflicts.refresh(
            (self.task_id,) if pending is None else pending,
            now=now, wall_now=wall_now, poll_secs=POLL, retry_secs=RETRY,
        )

    async def ledger_verdicts(self) -> dict[str, MainReplayConflict]:
        return dict((await MainReplayConflictLedger(self.scene.root, _run).read_all()).verdicts)


def _rig_over(scene: ReplayScene) -> _Rig:
    runner, recorder = _Runner(), _Recorder()
    conflicts = MainConflicts(
        repo_root=scene.root, branch_prefix='task/', main_ref='main', run=runner,
        emit=recorder.emit, on_lift=recorder.on_lift,
    )
    return _Rig(scene, runner, recorder, conflicts)


async def _rig(
    tmp_path: Path, build: Callable[[GitOps], Awaitable[ReplayScene]] = build_conflicting_replay,
) -> _Rig:
    return _rig_over(await build(await make_repo(tmp_path / 'repo')))


async def _noted(tmp_path: Path) -> _Rig:
    rig = await _rig(tmp_path)
    await rig.note()
    assert rig.suppressing() is not None
    return rig


async def _main_writes(rig: _Rig, content: str) -> str:
    return await commit_files(rig.scene.root, {F_FILE: content}, 'main rewrites f.py')


async def _delete_branch(rig: _Rig) -> None:
    await git(rig.scene.root, 'worktree', 'remove', '--force', str(rig.scene.worktree))
    await git(rig.scene.root, 'branch', '-D', rig.scene.branch)


class TestNoteReplayConflict:
    async def test_a_conflict_with_main_is_suppressed_recorded_and_announced(
        self, tmp_path: Path,
    ) -> None:
        rig = await _rig(tmp_path)

        await rig.note()

        verdict = rig.suppressing()
        assert verdict is not None
        assert (verdict.commit, verdict.paths, verdict.confirmed_at) == (rig.scene.tip, (F_FILE,), WALL)
        assert await rig.ledger_verdicts() == {rig.scene.branch: verdict}
        assert rig.recorder.of(EventType.early_start_main_conflict) == [(rig.task_id, {
            'tip': verdict.tip, 'record_base': None, 'upstream': verdict.upstream,
            'main': verdict.main, 'commit': verdict.commit, 'paths': [F_FILE],
            'retry_at': WALL + RETRY, 'recorded': True,
        })]
        assert rig.conflicts.verdict(rig.task_id) == verdict

    async def test_a_verdict_whose_record_is_not_written_is_announced_as_not_recorded(
        self, tmp_path: Path,
    ) -> None:
        rig = await _rig(tmp_path)
        rig.runner.failing = ('update-ref',)

        await rig.note()

        assert rig.suppressing() is not None
        assert [data['recorded'] for _, data in rig.recorder.of(EventType.early_start_main_conflict)] == [
            False,
        ]
        assert await rig.ledger_verdicts() == {}

    async def test_a_clean_replay_on_main_is_a_stack_only_conflict_and_changes_nothing(
        self, tmp_path: Path,
    ) -> None:
        rig = await _rig(tmp_path, build_clean_replay)

        await rig.note()

        assert rig.suppressing() is None
        assert await rig.ledger_verdicts() == {}
        assert rig.recorder.events == []

    async def test_an_unknown_probe_changes_nothing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await _rig(tmp_path)
        matched = fail_git_calls_starting(monkeypatch, tmp_path / 'shim', 'merge-tree')

        await rig.note()

        assert matched.exists()
        assert rig.suppressing() is None
        assert rig.recorder.events == []
        assert await rig.ledger_verdicts() == {}

    async def test_a_runner_that_raises_never_escapes(self, tmp_path: Path) -> None:
        rig = await _rig(tmp_path)

        async def raising(cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
            raise OSError('injected spawn failure')

        conflicts = MainConflicts(
            repo_root=rig.scene.root, branch_prefix='task/', main_ref='main', run=raising,
            emit=rig.recorder.emit, on_lift=rig.recorder.on_lift,
        )

        await conflicts.note_replay_conflict(rig.task_id, wall_now=WALL, retry_secs=RETRY)

        assert conflicts.suppressing(rig.task_id, wall_now=WALL, retry_secs=RETRY) is None


class TestTheWindow:
    async def test_the_suppression_lapses_at_the_window_and_the_refresh_lifts_it(
        self, tmp_path: Path,
    ) -> None:
        rig = await _noted(tmp_path)

        assert rig.suppressing(wall_now=WALL + RETRY - 1) is not None
        assert rig.suppressing(wall_now=WALL + RETRY) is None
        await rig.refresh(now=0.0, wall_now=WALL + RETRY)

        lifted = rig.recorder.of(EventType.early_start_main_conflict_lifted)
        assert [(task_id, data['reason']) for task_id, data in lifted] == [
            (rig.task_id, 'window_elapsed'),
        ]
        assert rig.recorder.lifted == [rig.task_id]
        assert await rig.ledger_verdicts() == {}
        assert rig.conflicts.verdict(rig.task_id) is None


class TestTheBoundedSchedule:
    async def test_inside_the_poll_a_refresh_runs_no_git(self, tmp_path: Path) -> None:
        rig = await _noted(tmp_path)
        await rig.refresh(now=1000.0)
        before = len(rig.runner.calls)

        await rig.refresh(now=1000.0 + POLL - 1)

        assert len(rig.runner.calls) == before

    async def test_after_the_poll_with_nothing_moved_only_the_inputs_are_read(
        self, tmp_path: Path,
    ) -> None:
        rig = await _noted(tmp_path)
        verdict = rig.suppressing()
        await rig.refresh(now=1000.0)
        rig.runner.calls.clear()

        await rig.refresh(now=1000.0 + POLL)

        assert rig.runner.count('ls-tree') == 1
        assert rig.runner.count('merge-tree') == 0
        assert rig.suppressing() == verdict

    async def test_main_reverting_the_conflict_lifts_it_as_resolved(self, tmp_path: Path) -> None:
        rig = await _noted(tmp_path)
        await _main_writes(rig, 'a\n')

        await rig.refresh(now=1000.0)

        lifted = rig.recorder.of(EventType.early_start_main_conflict_lifted)
        assert [data['reason'] for _, data in lifted] == ['resolved']
        assert rig.recorder.lifted == [rig.task_id]
        assert rig.suppressing() is None
        assert await rig.ledger_verdicts() == {}

    async def test_main_changing_the_path_while_it_still_conflicts_keeps_the_window(
        self, tmp_path: Path,
    ) -> None:
        rig = await _noted(tmp_path)
        first = rig.suppressing()
        assert first is not None
        moved_main = await _main_writes(rig, 'main again\n')

        await rig.refresh(now=1000.0, wall_now=WALL + 60)

        kept = rig.suppressing(wall_now=WALL + 60)
        assert kept is not None
        assert kept.confirmed_at == first.confirmed_at
        assert kept.main == moved_main
        assert kept.main_blobs != first.main_blobs
        assert await rig.ledger_verdicts() == {rig.scene.branch: kept}
        assert rig.recorder.of(EventType.early_start_main_conflict_lifted) == []

    async def test_a_branch_commit_that_resolves_the_conflict_lifts_it_as_resolved(
        self, tmp_path: Path,
    ) -> None:
        rig = await _noted(tmp_path)
        await git(rig.scene.worktree, 'reset', '-q', '--hard', 'main')
        await commit_files(rig.scene.worktree, {'own2.txt': 'own\n'}, 'a2: redo the work on main')

        await rig.refresh(now=1000.0)

        lifted = rig.recorder.of(EventType.early_start_main_conflict_lifted)
        assert [data['reason'] for _, data in lifted] == ['resolved']

    async def test_a_deleted_branch_lifts_it_as_gone(self, tmp_path: Path) -> None:
        rig = await _noted(tmp_path)
        await _delete_branch(rig)

        await rig.refresh(now=1000.0)

        lifted = rig.recorder.of(EventType.early_start_main_conflict_lifted)
        assert [data['reason'] for _, data in lifted] == ['branch_gone']
        assert rig.recorder.lifted == [rig.task_id]

    async def test_a_failed_input_check_keeps_the_suppression_and_the_next_due_refresh_retries(
        self, tmp_path: Path,
    ) -> None:
        rig = await _noted(tmp_path)
        await _main_writes(rig, 'a\n')
        rig.runner.failing = ('ls-tree',)
        rig.runner.calls.clear()

        await rig.refresh(now=1000.0)
        await rig.refresh(now=1000.0 + POLL - 1)

        assert rig.suppressing() is not None
        assert rig.runner.count('ls-tree') == 1
        rig.runner.failing = None
        await rig.refresh(now=1000.0 + POLL)
        assert rig.suppressing() is None

    async def test_a_failed_re_probe_keeps_the_suppression_and_the_next_due_refresh_retries(
        self, tmp_path: Path,
    ) -> None:
        rig = await _noted(tmp_path)
        await _main_writes(rig, 'a\n')
        rig.runner.failing = ('merge-tree',)

        await rig.refresh(now=1000.0)

        assert rig.suppressing() is not None
        assert rig.recorder.of(EventType.early_start_main_conflict_lifted) == []
        rig.runner.failing = None
        await rig.refresh(now=1000.0 + POLL)
        assert rig.suppressing() is None

    async def test_only_the_pending_ids_given_are_re_checked(self, tmp_path: Path) -> None:
        rig = await _noted(tmp_path)
        await _delete_branch(rig)

        await rig.refresh(now=1000.0, pending=('other',))

        assert rig.suppressing() is not None
        await rig.refresh(now=1000.0)
        assert rig.suppressing() is None


class TestRestart:
    async def test_a_fresh_store_suppresses_after_its_first_refresh(self, tmp_path: Path) -> None:
        rig = await _noted(tmp_path)
        verdict = rig.suppressing()

        restarted = rig.fresh()

        assert restarted.suppressing() is None
        assert restarted.conflicts.ledger_load == LedgerLoad(LedgerLoadState.NOT_YET)
        await restarted.refresh(now=0.0)
        assert restarted.suppressing() == verdict
        assert restarted.conflicts.ledger_load == LedgerLoad(LedgerLoadState.LOADED)

    async def test_the_first_refresh_prunes_the_record_of_a_branch_deleted_meanwhile(
        self, tmp_path: Path,
    ) -> None:
        rig = await _noted(tmp_path)
        await _delete_branch(rig)

        restarted = rig.fresh()
        await restarted.refresh(now=0.0, pending=())

        assert await restarted.ledger_verdicts() == {}
        assert restarted.suppressing() is None
        assert restarted.recorder.lifted == []

    async def test_a_failed_load_suppresses_nothing_and_is_retried(self, tmp_path: Path) -> None:
        rig = await _noted(tmp_path)
        restarted = rig.fresh()
        restarted.runner.failing = ('for-each-ref',)

        await restarted.refresh(now=0.0)

        assert restarted.suppressing() is None
        load = restarted.conflicts.ledger_load
        assert load.state is LedgerLoadState.FAILED
        assert 'for-each-ref' in load.detail
        restarted.runner.failing = None
        await restarted.refresh(now=1.0)
        assert restarted.suppressing() is not None
        assert restarted.conflicts.ledger_load == LedgerLoad(LedgerLoadState.LOADED)

    async def test_an_unreadable_record_restores_nothing_and_is_named_by_the_load(
        self, tmp_path: Path,
    ) -> None:
        rig = await _noted(tmp_path)
        garbled = (await git(
            rig.scene.root, 'commit-tree', f'{rig.scene.tip}^{{tree}}', '-m', 'not a verdict',
        )).strip()
        await git(
            rig.scene.root, 'update-ref', f'{MAIN_REPLAY_CONFLICT_REF_NAMESPACE}{rig.scene.branch}',
            garbled,
        )

        restarted = rig.fresh()
        await restarted.refresh(now=0.0)

        assert restarted.suppressing() is None
        assert restarted.conflicts.ledger_load == LedgerLoad(
            LedgerLoadState.LOADED, unreadable=(rig.scene.branch,),
        )

    async def test_a_root_that_is_no_checkout_loads_nothing_runs_no_git_and_says_so_once(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        root = tmp_path / 'plain'
        root.mkdir()
        runner, recorder = _Runner(), _Recorder()
        conflicts = MainConflicts(
            repo_root=root, branch_prefix='task/', main_ref='main', run=runner,
            emit=recorder.emit, on_lift=recorder.on_lift,
        )

        with caplog.at_level(logging.INFO, logger='orchestrator.queued_work_main_conflicts'):
            await conflicts.refresh(('N',), now=0.0, wall_now=WALL, poll_secs=POLL, retry_secs=RETRY)
            await conflicts.refresh(('N',), now=1.0, wall_now=WALL, poll_secs=POLL, retry_secs=RETRY)

        assert conflicts.ledger_load == LedgerLoad(LedgerLoadState.NO_CHECKOUT)
        assert runner.calls == []
        assert [
            record.getMessage() for record in caplog.records
            if record.name == 'orchestrator.queued_work_main_conflicts'
        ] == [
            f'{root} is not a git checkout, so no conflict with main alone is restored',
        ]


class TestConcurrentNote:
    async def test_a_verdict_replaced_while_a_refresh_awaits_git_is_kept(
        self, tmp_path: Path,
    ) -> None:
        rig = await _noted(tmp_path)
        await rig.refresh(now=0.0)
        await _main_writes(rig, 'main again\n')
        rig.runner.pause_at = 'ls-tree'

        refreshing = asyncio.create_task(rig.refresh(now=POLL, wall_now=WALL + 60))
        await rig.runner.entered.wait()
        await rig.note(wall_now=WALL + 120)
        rig.runner.release.set()
        await refreshing

        kept = rig.suppressing(wall_now=WALL + 120)
        assert kept is not None and kept.confirmed_at == WALL + 120
        assert await rig.ledger_verdicts() == {rig.scene.branch: kept}
        assert rig.recorder.of(EventType.early_start_main_conflict_lifted) == []

    async def test_a_verdict_confirmed_while_a_lift_deletes_its_record_keeps_its_own(
        self, tmp_path: Path,
    ) -> None:
        rig = await _noted(tmp_path)
        await rig.refresh(now=0.0)
        rig.runner.pause_at = 'update-ref'

        lifting = asyncio.create_task(rig.refresh(now=1.0, wall_now=WALL + RETRY))
        await rig.runner.entered.wait()
        await rig.note(wall_now=WALL + RETRY)
        rig.runner.release.set()
        await lifting

        kept = rig.suppressing(wall_now=WALL + RETRY)
        assert kept is not None and kept.confirmed_at == WALL + RETRY
        assert await rig.ledger_verdicts() == {rig.scene.branch: kept}
        assert rig.recorder.of(EventType.early_start_main_conflict_lifted) == []
        assert rig.recorder.lifted == []
