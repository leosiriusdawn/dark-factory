"""A parked carrier task is marked done when its unawaited merge request lands (task 13019).

``orchestrator/src/orchestrator/carrier_landing.py::CarrierLandingCloser`` is
the harness's ``UnawaitedLandingSink``. Part 1 drives ``settle`` directly over
real repositories (the landing-detection scenes of ``_landing_git_scenarios``),
a real escalation queue, a real journal of unsettled landings and the
parked-task scheduler fake; a second closer over the same journal file is a
restarted process (task 15904). Part 2 puts a real
closer behind a real merge lane, submits parked carriers through
``dedupe_merge_request``, and checks that the abandoned-member
sweep then leaves a closed carrier alone.
"""

from __future__ import annotations

import asyncio
import dataclasses
import gc
import logging
import warnings
from collections.abc import Callable, Coroutine
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import README_SEED, GitScene, seed_repo
from _landing_git_scenarios import (
    MERGED_LANDING_SCENE,
    REBASED_LANDING_SCENE,
    TASK_ID,
    UNLANDED_BRANCH_SCENE,
    LandingFacts,
    Scenario,
    landing_scene,
)
from _live_merge_worker import REAL_GIT_MERGE_RESULT_TIMEOUT, running_merge_worker
from _merge_intake_fixtures import INTAKE_GIT, settled
from _merge_lane_fakes import lane_scene_config, make_lane
from _orch_helpers import MERGE_RESULT_TIMEOUT, wait_responsive
from _parked_task_store import ParkedScheduler, abandoned_records, single_request, submit_single
from _scene_git import commit, git, gitops_task_branch
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.merge_carrier_hold import MERGE_CARRIER_HOLD_KEY

from orchestrator.carrier_landing import (
    ALARM_AFTER,
    RETRIED_REASONS,
    UNCLOSED_REASONS,
    CarrierLandingCloser,
    CarrierSettled,
)
from orchestrator.config import (
    DeliveredChecksConfig,
    OrchestratorConfig,
    RecoveryEmissionConfig,
    apply_reload,
)
from orchestrator.git_ops import GitOps
from orchestrator.merge_deferred_recovery import AbandonedMemberSweep
from orchestrator.merge_lane import (
    InFlightMergeRegistry,
    MergeLane,
    MergeOutcome,
    MergeRequest,
    UnawaitedLanding,
    UnawaitedLandingKind,
)
from orchestrator.merge_lane.landing_evidence import (
    LANDING_GIT_ERROR_STORM_CATEGORY,
    LANDING_GIT_ERROR_STORM_SENTINEL,
)
from orchestrator.scheduler import StaleEvidenceRejection
from orchestrator.unsettled_landings import UnsettledLandings

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

BRANCH = f'task/{TASK_ID}'
GATE_SOURCE = 'carrier-landing'

#: A delivered check that no scene's main satisfies, so an armed gate withholds.
NEVER_ON_MAIN_CHECK: dict[str, Any] = {
    'name': 'carrier_cap', 'kind': 'grep', 'pattern': 'NEVER_ON_MAIN_TOKEN',
    'expect': 'present', 'paths': ['README.md'],
}


class RefusingScheduler(ParkedScheduler):
    """ParkedScheduler whose ``mark_done`` raises ``refusal`` when one is set."""

    def __init__(self) -> None:
        super().__init__()
        self.refusal: Exception | None = None

    async def mark_done(self, task_id: str, *, kind: str, sha: str, note: str | None = None) -> None:
        if self.refusal is not None:
            raise self.refusal
        await super().mark_done(task_id, kind=kind, sha=sha, note=note)


class LostReplyScheduler(RefusingScheduler):
    """Its first ``mark_done`` writes the done, then raises as if no reply came.

    Like ``scheduler.py::Scheduler.mark_done``, it releases the carrier hold only
    after a write that was answered.
    """

    def __init__(self) -> None:
        super().__init__()
        self._reply_lost = False

    async def mark_done(self, task_id: str, *, kind: str, sha: str, note: str | None = None) -> None:
        await super().mark_done(task_id, kind=kind, sha=sha, note=note)
        if not self._reply_lost:
            self._reply_lost = True
            raise TimeoutError('the done-write was applied, but no reply came')
        self.task_data[task_id]['metadata'][MERGE_CARRIER_HOLD_KEY] = False


class BlockingScheduler(RefusingScheduler):
    """Its ``mark_done`` sets ``writing``, then never returns."""

    def __init__(self) -> None:
        super().__init__()
        self.writing = asyncio.Event()

    async def mark_done(self, task_id: str, *, kind: str, sha: str, note: str | None = None) -> None:
        self.writing.set()
        await asyncio.Event().wait()


class YieldingScheduler(RefusingScheduler):
    """Its ``mark_done`` lets every other ready task run before it writes."""

    async def mark_done(self, task_id: str, *, kind: str, sha: str, note: str | None = None) -> None:
        for _ in range(10):
            await asyncio.sleep(0)
        await super().mark_done(task_id, kind=kind, sha=sha, note=note)


@dataclass
class RecordingConflictSink:
    """Stands in for orchestrator/src/orchestrator/provenance_conflict.py::ProvenanceConflictSink."""

    rejections: list[tuple[StaleEvidenceRejection, str]] = field(default_factory=list)

    def record_from_rejection(self, exc: StaleEvidenceRejection, *, gate_source: str) -> None:
        self.rejections.append((exc, gate_source))


@dataclass
class DeferredSchedule:
    """A ``ScheduleCoro`` that keeps each coroutine until the test runs it."""

    scheduled: list[tuple[Coroutine[Any, Any, Any], str]] = field(default_factory=list)

    def __call__(self, coro: Coroutine[Any, Any, Any], *, label: str) -> None:
        self.scheduled.append((coro, label))

    async def run_all(self) -> list[tuple[str, Any]]:
        """Run each coroutine in turn; its label with what it returned."""
        ran: list[tuple[str, Any]] = []
        while self.scheduled:
            coro, label = self.scheduled.pop(0)
            ran.append((label, await coro))
        return ran

    def drop_all(self) -> None:
        """Forget every coroutine unrun, as a process that stops does."""
        while self.scheduled:
            self.scheduled.pop(0)[0].close()


@dataclass
class WallClock:
    """A UTC clock that moves only when a test moves it."""

    now: datetime = datetime(2027, 1, 2, 5, 24, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, delta: timedelta) -> None:
        self.now += delta


@dataclass
class _Closing:
    """Everything a closer writes to, and the closer over a given repository."""

    tmp_path: Path
    sched: RefusingScheduler = field(default_factory=RefusingScheduler)
    conflicts: RecordingConflictSink = field(default_factory=RecordingConflictSink)
    schedule: DeferredSchedule = field(default_factory=DeferredSchedule)
    consumed: list[str] = field(default_factory=list)
    clock: WallClock = field(default_factory=WallClock)
    queue: EscalationQueue = field(init=False)

    def __post_init__(self) -> None:
        self.queue = EscalationQueue(self.tmp_path / 'esc')

    def closer(
        self,
        git_ops: GitOps,
        *,
        project_root: Path | None = None,
        delivered_checks: DeliveredChecksConfig | None = None,
        recovery_emission: RecoveryEmissionConfig | None = None,
    ) -> CarrierLandingCloser:
        """The closer over *git_ops*, as a process starting now builds it.

        Each call loads the journal file afresh, so a second call is a
        restarted process. The delivered-checks gate is armed by the first two
        keywords.
        """
        return CarrierLandingCloser(
            tasks=self.sched,
            git_ops=git_ops,
            escalations=self.queue,
            provenance_conflict_sink=self.conflicts,
            schedule=self.schedule,
            unsettled=self.journal(),
            consume_landed_row=self.consumed.append,
            project_root=project_root,
            delivered_checks=delivered_checks,
            recovery_emission=recovery_emission,
        )

    def journal(self) -> UnsettledLandings:
        """The journal as it is on disk."""
        return UnsettledLandings(self.tmp_path / 'unsettled.json', now=self.clock)

    async def park(self, tid: str, metadata: dict[str, Any] | None = None) -> None:
        if metadata is not None:
            self.sched.task_data[tid] = {'id': tid, 'metadata': dict(metadata)}
        await self.sched.park(tid)

    def unattributed(self, tid: str) -> list[str]:
        return [esc.detail for esc in self._pending(tid, 'provenance_unattributed')]

    def unclosed(self, tid: str) -> list[tuple[int, str]]:
        """``(level, severity)`` of each pending record saying the closer left *tid* as it was."""
        return [(esc.level, esc.severity) for esc in self.unclosed_records(tid)]

    def unclosed_records(self, tid: str) -> list[Escalation]:
        return self._pending(tid, 'merge_deferred_abandoned')

    def _pending(self, tid: str, category: str) -> list[Escalation]:
        return [esc for esc in self.queue.get_by_task(tid, status='pending') if esc.category == category]


@pytest.fixture
def closing(tmp_path: Path) -> _Closing:
    return _Closing(tmp_path)


def _scene_git_ops(sc: Scenario) -> GitOps:
    return GitOps(INTAKE_GIT, sc.repo.root)


def landed(merge_sha: str, tid: str = TASK_ID, branch: str = BRANCH) -> UnawaitedLanding:
    return UnawaitedLanding(
        task_id=tid, request_id=f'mr-{tid}', branch=branch,
        kind=UnawaitedLandingKind.LANDED, merge_sha=merge_sha,
    )


def already_on_main(tid: str = TASK_ID, branch: str = BRANCH) -> UnawaitedLanding:
    return UnawaitedLanding(
        task_id=tid, request_id=f'mr-{tid}', branch=branch,
        kind=UnawaitedLandingKind.ALREADY_ON_MAIN, merge_sha=None,
    )


def _stale(tid: str) -> StaleEvidenceRejection:
    return StaleEvidenceRejection(
        task_id=tid, evidence_commit='e' * 40, evidence_committed_at='2026-12-01T00:00:00Z',
        reopen_at='2026-12-02T00:00:00Z', agent_id='harness', raw='done_evidence_stale',
    )


# ---------------------------------------------------------------------------
# Part 1: CarrierLandingCloser.settle
# ---------------------------------------------------------------------------


class TestLanded:
    async def test_a_parked_unheld_carrier_is_marked_merged_with_the_landed_commit(
        self, closing: _Closing,
    ) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', MERGED_LANDING_SCENE)
        assert sc.landed_sha is not None
        await closing.park(TASK_ID, sc.metadata)

        result = await closing.closer(_scene_git_ops(sc)).settle(landed(sc.landed_sha))

        assert result is CarrierSettled.MARKED_DONE
        assert closing.sched.statuses[TASK_ID] == ['merge-deferred', 'done']
        provenance = closing.sched.provenance[TASK_ID]
        assert (provenance['kind'], provenance['commit']) == ('merged', sc.landed_sha)
        assert closing.consumed == [TASK_ID]

    async def test_a_rebased_landing_is_marked_merged_without_consulting_branch_ancestry(
        self, closing: _Closing,
    ) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', REBASED_LANDING_SCENE)
        git_ops = _scene_git_ops(sc)
        assert not await git_ops.is_ancestor(sc.branch_tip_sha, 'main')
        await closing.park(TASK_ID, sc.metadata)

        result = await closing.closer(git_ops).settle(landed(sc.main_sha))

        assert result is CarrierSettled.MARKED_DONE
        provenance = closing.sched.provenance[TASK_ID]
        assert (provenance['kind'], provenance['commit']) == ('merged', sc.main_sha)


class TestGates:
    @pytest.mark.parametrize('status', ['pending', 'in-progress', 'done'])
    async def test_a_task_not_parked_is_left_alone(
        self, closing: _Closing, status: str,
    ) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', MERGED_LANDING_SCENE)
        assert sc.landed_sha is not None
        await closing.sched.set_task_status(TASK_ID, status)

        result = await closing.closer(_scene_git_ops(sc)).settle(landed(sc.landed_sha))

        assert result is CarrierSettled.NOT_PARKED
        assert closing.sched.statuses[TASK_ID] == [status]
        assert closing.consumed == []

    async def test_a_carrier_a_workflow_holds_is_left_to_it(self, closing: _Closing) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', MERGED_LANDING_SCENE)
        assert sc.landed_sha is not None
        await closing.park(TASK_ID, sc.metadata)
        closing.sched.held.add(TASK_ID)

        result = await closing.closer(_scene_git_ops(sc)).settle(landed(sc.landed_sha))

        assert result is CarrierSettled.WORKFLOW_HELD
        assert closing.sched.statuses[TASK_ID] == ['merge-deferred']
        assert TASK_ID not in closing.sched.provenance

    async def test_a_carrier_holding_only_its_merges_hold_is_marked_merged(
        self, closing: _Closing,
    ) -> None:
        # Task 10214: a merge submitted for a parked carrier holds its files
        # until it resolves. That hold is no workflow, so it does not stop the close.
        sc = landing_scene(closing.tmp_path / 'repo', MERGED_LANDING_SCENE)
        assert sc.landed_sha is not None
        await closing.park(TASK_ID, sc.metadata)
        closing.sched.merge_held.add(TASK_ID)

        result = await closing.closer(_scene_git_ops(sc)).settle(landed(sc.landed_sha))

        assert result is CarrierSettled.MARKED_DONE
        assert closing.sched.statuses[TASK_ID] == ['merge-deferred', 'done']
        assert closing.sched.provenance[TASK_ID]['kind'] == 'merged'

    async def test_an_unreadable_status_writes_nothing(self, closing: _Closing) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', MERGED_LANDING_SCENE)
        assert sc.landed_sha is not None
        await closing.park(TASK_ID, sc.metadata)
        closing.sched.unreadable_status.add(TASK_ID)

        result = await closing.closer(_scene_git_ops(sc)).settle(landed(sc.landed_sha))

        assert result is CarrierSettled.STATUS_UNREADABLE
        assert closing.sched.statuses[TASK_ID] == ['merge-deferred']
        assert closing.consumed == []
        assert closing.unclosed(TASK_ID) == []


class TestNoSuchTask:
    """A landing whose ``task_id`` names no task has no row to settle (task 14267)."""

    @pytest.mark.defect('followup:8260:fe1c71f62d420c2f')
    async def test_a_deploy_branch_name_settles_quietly(self, closing: _Closing) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', MERGED_LANDING_SCENE)
        assert sc.landed_sha is not None
        branch = 'deploy-legibility-dark_factory-20261230T044620Z'

        closing.closer(_scene_git_ops(sc)).note_unawaited_landing(
            landed(sc.landed_sha, tid=branch, branch=branch),
        )

        [(_, result)] = await closing.schedule.run_all()
        assert result is CarrierSettled.NOT_PARKED
        assert closing.queue.get_by_task(branch, status='pending') == []

    async def test_a_numeric_id_with_no_row_settles_quietly(self, closing: _Closing) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', MERGED_LANDING_SCENE)
        assert sc.landed_sha is not None

        closing.closer(_scene_git_ops(sc)).note_unawaited_landing(
            landed(sc.landed_sha, tid='999999'),
        )

        [(_, result)] = await closing.schedule.run_all()
        assert result is CarrierSettled.NOT_PARKED
        assert closing.queue.get_by_task('999999', status='pending') == []


class TestAlreadyOnMain:
    async def test_a_patch_equivalent_landing_is_found_on_main_at_the_equivalent_commit(
        self, closing: _Closing,
    ) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', REBASED_LANDING_SCENE)
        git_ops = _scene_git_ops(sc)
        await closing.park(TASK_ID, sc.metadata)

        result = await closing.closer(git_ops).settle(already_on_main())

        assert result is CarrierSettled.MARKED_DONE
        provenance = closing.sched.provenance[TASK_ID]
        # The branch's replay was fast-forwarded onto main, so main's tip is the
        # patch-id twin of the branch tip, and the branch tip is not on main.
        assert (provenance['kind'], provenance['commit']) == ('found_on_main', sc.main_sha)
        assert not await git_ops.is_ancestor(sc.branch_tip_sha, 'main')
        assert provenance.get('note')
        assert closing.consumed == [TASK_ID]
        assert closing.unclosed(TASK_ID) == []

    async def test_a_landing_the_detector_refutes_stays_parked_with_an_info_record(
        self, closing: _Closing,
    ) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', UNLANDED_BRANCH_SCENE)
        await closing.park(TASK_ID, sc.metadata)

        result = await closing.closer(_scene_git_ops(sc)).settle(already_on_main())

        assert result is CarrierSettled.LANDING_REFUTED
        assert closing.sched.statuses[TASK_ID] == ['merge-deferred']
        assert closing.unattributed(TASK_ID) == []
        assert closing.unclosed(TASK_ID) == [(1, 'info')]
        assert closing.consumed == []

    async def test_a_second_unclosed_outcome_files_no_second_record(self, closing: _Closing) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', UNLANDED_BRANCH_SCENE)
        await closing.park(TASK_ID, sc.metadata)
        closer = closing.closer(_scene_git_ops(sc))

        for _ in range(2):
            await closer.settle(already_on_main())

        assert closing.unclosed(TASK_ID) == [(1, 'info')]

    async def test_unreadable_landing_evidence_is_a_detector_fault_not_an_unattributed_landing(
        self, closing: _Closing,
    ) -> None:
        # A ref deleted after the lane answered already_merged: the detector
        # cannot look, so its verdict is git_error and it claims nothing.
        sc = landing_scene(closing.tmp_path / 'repo', REBASED_LANDING_SCENE)
        await closing.park(TASK_ID, sc.metadata)
        closer = closing.closer(
            _scene_git_ops(sc),
            recovery_emission=RecoveryEmissionConfig(landing_git_error_rate_per_hour=1),
        )

        results = [await closer.settle(already_on_main(branch='task/deleted')) for _ in range(2)]

        assert results == [CarrierSettled.EVIDENCE_UNREADABLE] * 2
        assert closing.sched.statuses[TASK_ID] == ['merge-deferred']
        assert closing.unattributed(TASK_ID) == []
        assert closing.unclosed(TASK_ID) == []
        # Two git_errors against a rate of one trip the detector's storm escape
        # in the closer's own queue, whatever the process-wide tally held before.
        storms = closing.queue.get_by_task(LANDING_GIT_ERROR_STORM_SENTINEL, status='pending')
        assert [esc.category for esc in storms] == [LANDING_GIT_ERROR_STORM_CATEGORY]

    async def test_armed_delivered_checks_absent_from_main_withhold_the_done_write(
        self, closing: _Closing,
    ) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', REBASED_LANDING_SCENE)
        await closing.park(TASK_ID, {**sc.metadata, 'delivered_checks': [NEVER_ON_MAIN_CHECK]})
        closer = closing.closer(
            _scene_git_ops(sc), project_root=sc.repo.root,
            delivered_checks=DeliveredChecksConfig(check_timeout_secs=30.0),
        )

        result = await closer.settle(already_on_main())

        assert result is CarrierSettled.CHECKS_WITHHELD
        assert closing.sched.statuses[TASK_ID] == ['merge-deferred']
        assert closing.unclosed(TASK_ID) == [(1, 'info')]

    @pytest.mark.defect('review:13019:f237ce4da030')
    async def test_a_reload_that_disarms_delivered_checks_reaches_a_running_closer(
        self, closing: _Closing,
    ) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', REBASED_LANDING_SCENE)
        await closing.park(TASK_ID, {**sc.metadata, 'delivered_checks': [NEVER_ON_MAIN_CHECK]})
        live = OrchestratorConfig(delivered_checks=DeliveredChecksConfig(enabled=True))
        closer = closing.closer(
            _scene_git_ops(sc), project_root=sc.repo.root,
            delivered_checks=live.delivered_checks,
        )

        report = apply_reload(
            live, OrchestratorConfig(delivered_checks=DeliveredChecksConfig(enabled=False)),
        )
        result = await closer.settle(already_on_main())

        assert 'delivered_checks.enabled' in report['applied'], report
        assert result is CarrierSettled.MARKED_DONE
        assert closing.sched.provenance[TASK_ID]['kind'] == 'found_on_main'

    @pytest.mark.defect('review:13019:f237ce4da030')
    async def test_a_reload_that_arms_delivered_checks_reaches_a_running_closer(
        self, closing: _Closing,
    ) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', REBASED_LANDING_SCENE)
        await closing.park(TASK_ID, {**sc.metadata, 'delivered_checks': [NEVER_ON_MAIN_CHECK]})
        live = OrchestratorConfig(delivered_checks=DeliveredChecksConfig(enabled=False))
        closer = closing.closer(
            _scene_git_ops(sc), project_root=sc.repo.root,
            delivered_checks=live.delivered_checks,
        )

        report = apply_reload(
            live, OrchestratorConfig(delivered_checks=DeliveredChecksConfig(enabled=True)),
        )
        result = await closer.settle(already_on_main())

        assert 'delivered_checks.enabled' in report['applied'], report
        assert result is CarrierSettled.CHECKS_WITHHELD
        assert closing.sched.statuses[TASK_ID] == ['merge-deferred']


class TestRefusedWrites:
    async def test_stale_evidence_is_recorded_with_the_carrier_gate_source(
        self, closing: _Closing,
    ) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', MERGED_LANDING_SCENE)
        assert sc.landed_sha is not None
        await closing.park(TASK_ID, sc.metadata)
        refusal = _stale(TASK_ID)
        closing.sched.refusal = refusal

        result = await closing.closer(_scene_git_ops(sc)).settle(landed(sc.landed_sha))

        assert result is CarrierSettled.STALE_EVIDENCE
        assert closing.conflicts.rejections == [(refusal, GATE_SOURCE)]
        assert closing.sched.statuses[TASK_ID] == ['merge-deferred']
        assert closing.consumed == []
        assert closing.unclosed(TASK_ID) == []

    async def test_any_other_refusal_leaves_the_row_as_it_was(self, closing: _Closing) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', MERGED_LANDING_SCENE)
        assert sc.landed_sha is not None
        await closing.park(TASK_ID, sc.metadata)
        closing.sched.refusal = RuntimeError('store refused the done write')

        result = await closing.closer(_scene_git_ops(sc)).settle(landed(sc.landed_sha))

        assert result is CarrierSettled.WRITE_REFUSED
        assert closing.sched.statuses[TASK_ID] == ['merge-deferred']
        assert closing.conflicts.rejections == []
        assert closing.consumed == []
        assert closing.unclosed(TASK_ID) == []


@dataclass(frozen=True)
class Outage:
    """A cause that stops a landing from settling for a while, and the landing it stops."""

    outcome: CarrierSettled
    scene: GitScene[LandingFacts]
    landing: Callable[[Scenario], UnawaitedLanding]
    begin: Callable[[_Closing, Scenario], object]
    end: Callable[[_Closing, Scenario], object]
    done: Callable[[Scenario], tuple[str, str | None]]
    """The provenance kind and commit of the done written once the outage is over."""


def _landed_in(sc: Scenario) -> UnawaitedLanding:
    assert sc.landed_sha is not None
    return landed(sc.landed_sha)


STORE_UNREADABLE = Outage(
    outcome=CarrierSettled.STATUS_UNREADABLE,
    scene=MERGED_LANDING_SCENE,
    landing=_landed_in,
    begin=lambda closing, sc: closing.sched.unreadable_status.add(TASK_ID),
    end=lambda closing, sc: closing.sched.unreadable_status.clear(),
    done=lambda sc: ('merged', sc.landed_sha),
)
STORE_REFUSES = Outage(
    outcome=CarrierSettled.WRITE_REFUSED,
    scene=MERGED_LANDING_SCENE,
    landing=_landed_in,
    begin=lambda closing, sc: setattr(closing.sched, 'refusal', RuntimeError('store refused the write')),
    end=lambda closing, sc: setattr(closing.sched, 'refusal', None),
    done=lambda sc: ('merged', sc.landed_sha),
)
BRANCH_REF_MISSING = Outage(
    outcome=CarrierSettled.EVIDENCE_UNREADABLE,
    scene=REBASED_LANDING_SCENE,
    landing=lambda sc: already_on_main(),
    begin=lambda closing, sc: sc.repo.git('branch', '-D', BRANCH),
    end=lambda closing, sc: sc.repo.git('branch', BRANCH, sc.branch_tip_sha),
    done=lambda sc: ('found_on_main', sc.main_sha),
)
EVERY_OUTAGE = pytest.mark.parametrize(
    'outage', [STORE_UNREADABLE, STORE_REFUSES, BRANCH_REF_MISSING],
    ids=lambda outage: outage.outcome.value,
)


async def _parked_scene(closing: _Closing, scene: GitScene[LandingFacts]) -> Scenario:
    sc = landing_scene(closing.tmp_path / 'repo', scene)
    await closing.park(TASK_ID, sc.metadata)
    return sc


def _assert_closed(closing: _Closing, done: tuple[str, str | None]) -> None:
    """The carrier is done at *done*'s kind and commit, and the closer has nothing left to do for it."""
    assert closing.sched.statuses[TASK_ID] == ['merge-deferred', 'done']
    provenance = closing.sched.provenance[TASK_ID]
    assert (provenance['kind'], provenance['commit']) == done
    assert closing.queue.get_by_task(TASK_ID, status='pending') == []
    assert closing.consumed == [TASK_ID]
    assert closing.journal().all() == ()


class TestRetries:
    @EVERY_OUTAGE
    @pytest.mark.defect('explore:20270102T052435:1')
    async def test_a_landing_an_outage_stopped_settles_once_it_is_over(
        self, closing: _Closing, outage: Outage,
    ) -> None:
        sc = await _parked_scene(closing, outage.scene)
        closer = closing.closer(_scene_git_ops(sc))
        outage.begin(closing, sc)
        closer.note_unawaited_landing(outage.landing(sc))
        assert [result for _, result in await closing.schedule.run_all()] == [outage.outcome]
        await closer.retry_unsettled()
        assert closing.sched.statuses[TASK_ID] == ['merge-deferred']

        outage.end(closing, sc)
        await closer.retry_unsettled()

        _assert_closed(closing, outage.done(sc))

    @EVERY_OUTAGE
    @pytest.mark.defect('explore:20270102T052435:1')
    async def test_a_restarted_process_settles_what_the_last_one_could_not(
        self, closing: _Closing, outage: Outage,
    ) -> None:
        sc = await _parked_scene(closing, outage.scene)
        outage.begin(closing, sc)
        closing.closer(_scene_git_ops(sc)).note_unawaited_landing(outage.landing(sc))
        assert [result for _, result in await closing.schedule.run_all()] == [outage.outcome]

        outage.end(closing, sc)
        closing.closer(_scene_git_ops(sc)).resume_unsettled()
        await closing.schedule.run_all()

        _assert_closed(closing, outage.done(sc))

    @pytest.mark.defect('explore:20270102T052435:1')
    async def test_a_process_that_stops_before_its_first_settle_leaves_it_to_the_next(
        self, closing: _Closing,
    ) -> None:
        sc = await _parked_scene(closing, MERGED_LANDING_SCENE)
        closing.closer(_scene_git_ops(sc)).note_unawaited_landing(_landed_in(sc))
        closing.schedule.drop_all()

        closing.closer(_scene_git_ops(sc)).resume_unsettled()
        await closing.schedule.run_all()

        _assert_closed(closing, ('merged', sc.landed_sha))

    async def test_a_settle_cancelled_midway_leaves_its_landing_to_the_next_process(
        self, closing: _Closing,
    ) -> None:
        sc = await _parked_scene(closing, MERGED_LANDING_SCENE)
        closing.sched = sched = BlockingScheduler()
        await closing.park(TASK_ID, sc.metadata)
        settling = asyncio.create_task(closing.closer(_scene_git_ops(sc)).settle(_landed_in(sc)))
        await wait_responsive(
            sched.writing.wait(), timeout=MERGE_RESULT_TIMEOUT, label='the done-write to begin',
        )

        settling.cancel()
        await asyncio.gather(settling, return_exceptions=True)

        assert settling.cancelled()
        assert [entry.landing for entry in closing.journal().all()] == [_landed_in(sc)]

    async def test_a_note_and_a_retry_pass_together_write_done_once(self, closing: _Closing) -> None:
        sc = await _parked_scene(closing, MERGED_LANDING_SCENE)
        closing.sched = YieldingScheduler()
        await closing.park(TASK_ID, sc.metadata)
        closer = closing.closer(_scene_git_ops(sc))
        closer.note_unawaited_landing(_landed_in(sc))

        await asyncio.gather(closing.schedule.run_all(), closer.retry_unsettled())

        _assert_closed(closing, ('merged', sc.landed_sha))

    async def test_a_process_with_nothing_unsettled_schedules_nothing(self, closing: _Closing) -> None:
        sc = await _parked_scene(closing, MERGED_LANDING_SCENE)

        closing.closer(_scene_git_ops(sc)).resume_unsettled()

        assert closing.schedule.scheduled == []


class TestDoneWriteWhoseReplyWasLost:
    """A done-write the store applied but never answered leaves the landed row and the hold to the next pass."""

    @pytest.mark.parametrize(
        ('scene', 'landing_of'),
        [
            (MERGED_LANDING_SCENE, _landed_in),
            (REBASED_LANDING_SCENE, lambda sc: already_on_main()),
        ],
        ids=['landed', 'already_on_main'],
    )
    async def test_the_next_pass_finishes_the_close(
        self, closing: _Closing, scene: GitScene[LandingFacts],
        landing_of: Callable[[Scenario], UnawaitedLanding],
    ) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', scene)
        closing.sched = LostReplyScheduler()
        await closing.park(TASK_ID, {**sc.metadata, MERGE_CARRIER_HOLD_KEY: True})
        closer = closing.closer(_scene_git_ops(sc))
        assert await closer.settle(landing_of(sc)) is CarrierSettled.WRITE_REFUSED
        written = dict(closing.sched.provenance[TASK_ID])
        assert closing.consumed == []

        await closer.retry_unsettled()

        assert await closing.sched.get_status(TASK_ID) == 'done'
        assert closing.sched.provenance[TASK_ID] == written
        assert closing.sched.task_data[TASK_ID]['metadata'][MERGE_CARRIER_HOLD_KEY] is False
        assert closing.consumed == [TASK_ID]
        assert closing.queue.get_by_task(TASK_ID, status='pending') == []
        assert closing.journal().all() == ()

    async def test_a_done_at_another_commit_is_left_alone(self, closing: _Closing) -> None:
        sc = await _parked_scene(closing, MERGED_LANDING_SCENE)
        closer = closing.closer(_scene_git_ops(sc))
        closer.note_unawaited_landing(_landed_in(sc))
        await closing.sched.mark_done(TASK_ID, kind='merged', sha='a' * 40)

        [(_, result)] = await closing.schedule.run_all()

        assert result is CarrierSettled.NOT_PARKED
        assert closing.sched.statuses[TASK_ID] == ['merge-deferred', 'done']
        assert closing.consumed == []

    async def test_a_done_row_a_workflow_holds_is_left_to_it(self, closing: _Closing) -> None:
        sc = await _parked_scene(closing, MERGED_LANDING_SCENE)
        assert sc.landed_sha is not None
        closer = closing.closer(_scene_git_ops(sc))
        closer.note_unawaited_landing(_landed_in(sc))
        await closing.sched.mark_done(TASK_ID, kind='merged', sha=sc.landed_sha)
        closing.sched.held.add(TASK_ID)

        [(_, result)] = await closing.schedule.run_all()

        assert result is CarrierSettled.WORKFLOW_HELD
        assert closing.sched.statuses[TASK_ID] == ['merge-deferred', 'done']
        assert closing.consumed == []


class TestSettledLandingsAreNotRetried:
    """Every outcome but the three an outage causes takes the landing out of the journal."""

    async def _settle(
        self, closing: _Closing, sc: Scenario, landing: UnawaitedLanding,
    ) -> CarrierSettled:
        closing.closer(_scene_git_ops(sc)).note_unawaited_landing(landing)
        [(_, result)] = await closing.schedule.run_all()
        return result

    async def test_a_landing_that_names_no_task(self, closing: _Closing) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', MERGED_LANDING_SCENE)
        assert sc.landed_sha is not None

        result = await self._settle(closing, sc, landed(sc.landed_sha, tid='deploy-x', branch='deploy-x'))

        assert result is CarrierSettled.NOT_PARKED
        assert closing.journal().all() == ()

    async def test_a_task_no_longer_parked(self, closing: _Closing) -> None:
        sc = await _parked_scene(closing, MERGED_LANDING_SCENE)
        await closing.sched.set_task_status(TASK_ID, 'pending')

        result = await self._settle(closing, sc, _landed_in(sc))

        assert result is CarrierSettled.NOT_PARKED
        assert closing.journal().all() == ()

    async def test_a_task_a_workflow_holds(self, closing: _Closing) -> None:
        sc = await _parked_scene(closing, MERGED_LANDING_SCENE)
        closing.sched.held.add(TASK_ID)

        result = await self._settle(closing, sc, _landed_in(sc))

        assert result is CarrierSettled.WORKFLOW_HELD
        assert closing.journal().all() == ()

    async def test_a_refuted_landing(self, closing: _Closing) -> None:
        sc = await _parked_scene(closing, UNLANDED_BRANCH_SCENE)

        result = await self._settle(closing, sc, already_on_main())

        assert result is CarrierSettled.LANDING_REFUTED
        assert closing.journal().all() == ()

    async def test_a_landing_nothing_attributes(self, closing: _Closing) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', UNLANDED_BRANCH_SCENE)
        await closing.park(TASK_ID)
        sc.repo.git('checkout', '-b', 'task/uncited')
        sc.repo.commit('Add a file, citing no task', {'uncited.txt': 'uncited\n'})
        sc.repo.git('checkout', 'main')
        sc.repo.git('merge', '--ff-only', 'task/uncited')

        result = await self._settle(closing, sc, already_on_main(branch='task/uncited'))

        assert result is CarrierSettled.UNATTRIBUTED
        assert closing.journal().all() == ()

    async def test_a_done_write_refused_as_stale(self, closing: _Closing) -> None:
        sc = await _parked_scene(closing, MERGED_LANDING_SCENE)
        closing.sched.refusal = _stale(TASK_ID)

        result = await self._settle(closing, sc, _landed_in(sc))

        assert result is CarrierSettled.STALE_EVIDENCE
        assert closing.journal().all() == ()


class TestOverdueRecord:
    """An outage that outlasts ALARM_AFTER files one info L1, which the closer closes itself."""

    async def _noted_in_an_outage(
        self, closing: _Closing, outage: Outage = STORE_UNREADABLE,
    ) -> tuple[Scenario, CarrierLandingCloser]:
        """A parked carrier whose landing *outage* stopped from settling just now."""
        sc = await _parked_scene(closing, outage.scene)
        outage.begin(closing, sc)
        closer = closing.closer(_scene_git_ops(sc))
        closer.note_unawaited_landing(outage.landing(sc))
        assert [result for _, result in await closing.schedule.run_all()] == [outage.outcome]
        return sc, closer

    async def _overdue(
        self, closing: _Closing, closer: CarrierLandingCloser,
    ) -> Escalation:
        """The record of the first failing pass once ALARM_AFTER has gone by."""
        closing.clock.advance(ALARM_AFTER)
        await closer.retry_unsettled()
        [record] = closing.unclosed_records(TASK_ID)
        return record

    def _assert_closed_by_the_closer(self, closing: _Closing, record: Escalation) -> None:
        # An action left unnamed reads as 'resume', and the harness would re-pend the task.
        closed = closing.queue.get(record.id)
        assert closed is not None
        assert (closed.status, closed.resolution_action) == ('resolved', 'close_only')

    @EVERY_OUTAGE
    async def test_only_a_landing_unsettled_for_the_stated_time_files_a_record(
        self, closing: _Closing, outage: Outage,
    ) -> None:
        _, closer = await self._noted_in_an_outage(closing, outage)
        closing.clock.advance(ALARM_AFTER - timedelta(seconds=1))
        await closer.retry_unsettled()
        assert closing.queue.get_by_task(TASK_ID, status='pending') == []

        closing.clock.advance(timedelta(seconds=1))
        await closer.retry_unsettled()

        [record] = closing.queue.get_by_task(TASK_ID, status='pending')
        assert (record.level, record.severity, record.category) == (1, 'info', 'merge_deferred_abandoned')
        assert RETRIED_REASONS[outage.outcome] in record.detail

    async def test_further_failing_passes_file_no_second_record(self, closing: _Closing) -> None:
        _, closer = await self._noted_in_an_outage(closing)
        record = await self._overdue(closing, closer)

        await closer.retry_unsettled()
        assert [esc.id for esc in closing.unclosed_records(TASK_ID)] == [record.id]

        closing.queue.resolve(
            record.id, 'known outage', dismiss=True, resolved_by='operator',
            resolution_action='close_only',
        )
        await closer.retry_unsettled()
        assert closing.unclosed_records(TASK_ID) == []

    async def test_the_wait_counts_across_a_restart(self, closing: _Closing) -> None:
        sc, _ = await self._noted_in_an_outage(closing)
        closing.clock.advance(ALARM_AFTER)

        for _ in range(2):
            closing.closer(_scene_git_ops(sc)).resume_unsettled()
            await closing.schedule.run_all()

        assert closing.unclosed(TASK_ID) == [(1, 'info')]

    async def test_the_record_closes_once_the_carrier_is_marked_done(self, closing: _Closing) -> None:
        sc, closer = await self._noted_in_an_outage(closing)
        record = await self._overdue(closing, closer)

        STORE_UNREADABLE.end(closing, sc)
        await closer.retry_unsettled()

        _assert_closed(closing, ('merged', sc.landed_sha))
        self._assert_closed_by_the_closer(closing, record)

    async def test_the_record_closes_once_an_operator_stamped_the_task_done(
        self, closing: _Closing,
    ) -> None:
        sc, closer = await self._noted_in_an_outage(closing, STORE_REFUSES)
        record = await self._overdue(closing, closer)

        await closing.sched.set_task_status(TASK_ID, 'done')
        STORE_REFUSES.end(closing, sc)
        await closer.retry_unsettled()

        assert closing.sched.statuses[TASK_ID] == ['merge-deferred', 'done']
        assert TASK_ID not in closing.sched.provenance
        assert closing.queue.get_by_task(TASK_ID, status='pending') == []
        self._assert_closed_by_the_closer(closing, record)
        assert closing.journal().all() == ()

    @pytest.mark.parametrize(
        ('scene', 'final'),
        [
            (UNLANDED_BRANCH_SCENE, CarrierSettled.LANDING_REFUTED),
            (REBASED_LANDING_SCENE, CarrierSettled.CHECKS_WITHHELD),
        ],
        ids=lambda value: value.value if isinstance(value, CarrierSettled) else '',
    )
    async def test_a_final_outcome_replaces_the_record_with_its_own(
        self, closing: _Closing, scene: GitScene[LandingFacts], final: CarrierSettled,
    ) -> None:
        sc = landing_scene(closing.tmp_path / 'repo', scene)
        await closing.park(TASK_ID, {**sc.metadata, 'delivered_checks': [NEVER_ON_MAIN_CHECK]})
        closing.sched.unreadable_status.add(TASK_ID)
        closer = closing.closer(
            _scene_git_ops(sc), project_root=sc.repo.root,
            delivered_checks=DeliveredChecksConfig(check_timeout_secs=30.0),
        )
        await closer.settle(already_on_main())
        overdue = await self._overdue(closing, closer)

        closing.sched.unreadable_status.clear()
        await closer.retry_unsettled()

        self._assert_closed_by_the_closer(closing, overdue)
        [record] = closing.queue.get_by_task(TASK_ID, status='pending')
        assert record.category == 'merge_deferred_abandoned'
        assert UNCLOSED_REASONS[final] in record.detail
        assert closing.journal().all() == ()

    async def test_another_roles_record_of_the_category_stays_open(self, closing: _Closing) -> None:
        sc, closer = await self._noted_in_an_outage(closing)
        record = await self._overdue(closing, closer)
        sweeps = Escalation(
            id=closing.queue.make_id(TASK_ID), task_id=TASK_ID, agent_role='harness-sweep',
            severity='info', category='merge_deferred_abandoned', summary='the sweep found it', level=1,
        )
        closing.queue.submit(sweeps)

        STORE_UNREADABLE.end(closing, sc)
        await closer.retry_unsettled()

        self._assert_closed_by_the_closer(closing, record)
        assert [esc.id for esc in closing.unclosed_records(TASK_ID)] == [sweeps.id]


async def test_a_noted_landing_schedules_one_settle_labelled_with_the_task(
    closing: _Closing,
) -> None:
    sc = landing_scene(closing.tmp_path / 'repo', MERGED_LANDING_SCENE)
    assert sc.landed_sha is not None
    await closing.park(TASK_ID, sc.metadata)

    closing.closer(_scene_git_ops(sc)).note_unawaited_landing(landed(sc.landed_sha))

    [(_, label)] = closing.schedule.scheduled
    assert TASK_ID in label
    assert await closing.schedule.run_all() == [(label, CarrierSettled.MARKED_DONE)]
    assert closing.sched.provenance[TASK_ID]['kind'] == 'merged'


async def test_a_landing_that_cannot_be_scheduled_is_logged_and_left_to_a_later_pass(
    closing: _Closing, caplog: pytest.LogCaptureFixture,
) -> None:
    sc = landing_scene(closing.tmp_path / 'repo', MERGED_LANDING_SCENE)
    assert sc.landed_sha is not None
    await closing.park(TASK_ID, sc.metadata)

    def refuse(coro: Coroutine[Any, Any, Any], *, label: str) -> None:
        raise RuntimeError(f'the loop is closing; {label} not scheduled')

    closer = dataclasses.replace(closing.closer(_scene_git_ops(sc)), schedule=refuse)
    with warnings.catch_warnings(record=True) as caught, caplog.at_level(logging.WARNING):
        warnings.simplefilter('always')
        closer.note_unawaited_landing(landed(sc.landed_sha))
        gc.collect()

    assert 'could not schedule settling' in caplog.text
    # The unscheduled settle is closed, not left to be collected unawaited.
    assert [w for w in caught if 'never awaited' in str(w.message)] == []
    assert closing.sched.statuses[TASK_ID] == ['merge-deferred']

    await closer.retry_unsettled()

    _assert_closed(closing, ('merged', sc.landed_sha))


# ---------------------------------------------------------------------------
# Part 2: a real closer behind a real merge lane
# ---------------------------------------------------------------------------


@dataclass
class _Lane:
    closing: _Closing
    repo: Path
    git_ops: GitOps
    queue: asyncio.Queue[Any] = field(default_factory=asyncio.Queue)
    registry: InFlightMergeRegistry = field(default_factory=InFlightMergeRegistry)
    config: OrchestratorConfig = field(init=False)
    lane: MergeLane = field(init=False)

    def __post_init__(self) -> None:
        self.config = lane_scene_config(self.repo, INTAKE_GIT, merge_verify_min_free_disk_bytes=0)
        self.lane = make_lane(
            self.git_ops, self.queue, unawaited_landing_sink=self.closing.closer(self.git_ops),
        )

    async def parked_carrier(
        self, tid: str, *, awaited_by_workflow: bool = False, subject: str | None = None,
    ) -> MergeRequest:
        """Cut *tid*'s branch with one commit, park the task and submit its single request.

        The commit's *subject* defaults to one that cites no task.
        """
        await gitops_task_branch(
            self.git_ops, tid, {f'{tid}.txt': f'# {tid}\n'}, subject or 'Add the carrier file',
        )
        await self.closing.park(tid)
        req = single_request(self.config, tid, awaited_by_workflow=awaited_by_workflow)
        await submit_single(self.registry, req, self.queue)
        return req

    def advance_main(self) -> None:
        commit(self.repo, 'main: unrelated', {'unrelated.txt': 'unrelated\n'})

    async def settle(self, req: MergeRequest) -> MergeOutcome:
        """Run the lane until *req* settles, then run every settle the closer scheduled."""
        async with running_merge_worker(self.lane):
            outcome = await wait_responsive(
                req.result, timeout=REAL_GIT_MERGE_RESULT_TIMEOUT,
                label=f'{req.task_id} merge outcome',
            )
        await settled()
        await self.closing.schedule.run_all()
        return outcome


@pytest.fixture
def lane(closing: _Closing) -> _Lane:
    repo = seed_repo(closing.tmp_path / 'repo', README_SEED)
    return _Lane(closing=closing, repo=repo, git_ops=GitOps(INTAKE_GIT, repo))


class TestThroughTheLane:
    async def test_a_merge_commit_landing_marks_the_carrier_merged(self, lane: _Lane) -> None:
        req = await lane.parked_carrier('7101')
        lane.advance_main()

        outcome = await lane.settle(req)

        assert outcome.status == 'done', outcome
        assert lane.closing.sched.statuses['7101'] == ['merge-deferred', 'done']
        provenance = lane.closing.sched.provenance['7101']
        assert (provenance['kind'], provenance['commit']) == ('merged', outcome.merge_sha)

    async def test_a_citing_tip_already_on_main_marks_the_carrier_found_on_main(
        self, lane: _Lane,
    ) -> None:
        req = await lane.parked_carrier('7102', subject='feat(7102): add 7102')
        tip = git(lane.repo, 'rev-parse', 'task/7102')
        git(lane.repo, 'merge', '--ff-only', 'task/7102')

        outcome = await lane.settle(req)

        assert outcome.status == 'already_merged', outcome
        assert lane.closing.sched.statuses['7102'] == ['merge-deferred', 'done']
        provenance = lane.closing.sched.provenance['7102']
        assert (provenance['kind'], provenance['commit']) == ('found_on_main', tip)

    async def test_an_uncited_tip_already_on_main_escalates_and_stays_parked(
        self, lane: _Lane,
    ) -> None:
        # A fast-forwarded tip has no patch-id twin on main, only itself, and
        # landing evidence never anchors on the tip (landing_evidence.py::
        # _resolve_main_reachable_evidence). With no citation it is unattributable.
        req = await lane.parked_carrier('7106')
        git(lane.repo, 'merge', '--ff-only', 'task/7106')

        outcome = await lane.settle(req)

        assert outcome.status == 'already_merged', outcome
        assert lane.closing.sched.statuses['7106'] == ['merge-deferred']
        [detail] = lane.closing.unattributed('7106')
        # The record states what became of the carrier: held, not re-dispatched.
        assert 'It stays merge-deferred' in detail
        assert 'no agent is dispatched for it' in detail
        assert 'DISPATCHED TO AN AGENT' not in detail

    async def test_a_cherry_picked_landing_marks_the_carrier_found_on_main(
        self, lane: _Lane,
    ) -> None:
        req = await lane.parked_carrier('7103')
        tip = git(lane.repo, 'rev-parse', 'task/7103')
        lane.advance_main()
        git(lane.repo, 'cherry-pick', tip)
        picked = git(lane.repo, 'rev-parse', 'main')

        outcome = await lane.settle(req)

        assert outcome.status == 'already_merged', outcome
        assert lane.closing.sched.statuses['7103'] == ['merge-deferred', 'done']
        provenance = lane.closing.sched.provenance['7103']
        assert (provenance['kind'], provenance['commit']) == ('found_on_main', picked)

    async def test_a_member_a_workflow_awaits_and_holds_stays_parked(self, lane: _Lane) -> None:
        req = await lane.parked_carrier('7104', awaited_by_workflow=True)
        lane.closing.sched.held.add('7104')
        lane.advance_main()

        outcome = await lane.settle(req)

        assert outcome.status == 'done', outcome
        assert lane.closing.sched.statuses['7104'] == ['merge-deferred']
        assert '7104' not in lane.closing.sched.provenance

    async def test_the_abandoned_member_sweep_leaves_a_closed_carrier_alone(
        self, lane: _Lane,
    ) -> None:
        req = await lane.parked_carrier('7105')
        lane.advance_main()
        await lane.settle(req)
        closed = list(lane.closing.sched.statuses['7105'])
        assert closed == ['merge-deferred', 'done']
        sweep = AbandonedMemberSweep()

        reports = [
            await sweep.run_pass(
                lane=lane.lane, requests=lane.registry, tasks=lane.closing.sched,
                escalations=lane.closing.queue, claimant_ttl=timedelta(seconds=300),
            )
            for _ in range(2)
        ]

        for report in reports:
            assert report.outcomes == {}
            assert '7105' not in report.suspects
        assert lane.closing.sched.statuses['7105'] == closed
        assert abandoned_records(lane.closing.queue, '7105') == []
