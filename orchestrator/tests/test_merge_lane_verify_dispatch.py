"""The contract of ``merge_lane/verify_dispatch.py::VerifyDispatcher`` (PRD κ, task 5040).

The dispatcher dispatches one item onto a free verify host, runs its verify
on the lease it holds, and hands the item back through its ports when the
verify ends without a verdict. It is built here through its public constructor, over recording
port doubles, a ``FakeVerifier``, a ``FakeClock`` and a real merge on a real
repo, and observed only through what it returns and what the ports
recorded. Every expected value is today's ``SpeculativeMergeWorker``
behaviour; none is new.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import importlib
import logging
from collections.abc import Awaitable, Callable, Coroutine, Iterator
from pathlib import Path
from typing import Any, cast
from unittest import mock

import pytest
import pytest_asyncio
from _git_fixtures import seed_repo
from _merge_deep_scene import _external_main_bump
from _merge_lane_fakes import (
    FakeClock,
    FakeRemoteRunner,
    FakeVerifier,
    RecordingEscalations,
    TreeReportingVerifier,
    fails,
    hangs_until,
    lane_timing,
    passes,
    raises,
)
from _narrow_remote_host import DOCS_CHANGE, seeded_decision
from _orch_helpers import wait_responsive
from _unlanded_commit import unlanded_commit
from shared.branch_names import QueuedBranch
from shared.merge_evidence import Evidence, MergeEvidenceViolation

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps, MergeVerifyLeaseContended
from orchestrator.merge_lane import remerge_base, tested_tree
from orchestrator.merge_lane.batch_state import EntryVerdict
from orchestrator.merge_lane.chain_rounds import ChainRounds
from orchestrator.merge_lane.dead_base_ledger import DeadBaseSite, VoidPoint
from orchestrator.merge_lane.dispatch_ports import (
    ChainPlanning,
    DeadBases,
    DispatchCustody,
    DispatchRemerge,
    DispatchWorktrees,
    LaneVerifyContext,
    LeaseContention,
    MainTip,
    MergerAnchor,
    SpeculationPermits,
    VerifyFrontier,
    VerifyRetryBudgets,
)
from orchestrator.merge_lane.git_read import GitReadFailed
from orchestrator.merge_lane.halt import HaltState
from orchestrator.merge_lane.inflight_verify import InflightVerifyCall, PlannedChainBuild
from orchestrator.merge_lane.intake import MERGE_LANES
from orchestrator.merge_lane.known_red import MainRedRelease
from orchestrator.merge_lane.known_red_arm import KnownRedHandles
from orchestrator.merge_lane.main_health_probe import MainHealthProbeHandles
from orchestrator.merge_lane.observation import skipped_facts
from orchestrator.merge_lane.pipeline_items import (
    NO_DEEP_PLACEMENT,
    AnchorPending,
    CapPermit,
    ChainPlan,
    ChainResult,
    DecidedItem,
    DeepPlacement,
    InflightEntry,
    InflightEntrySlot,
    InflightStatus,
    InflightVerifyResult,
    NoHost,
    ParkedDispatch,
    RealMergeItem,
    RemergeBase,
    SpecPermit,
    SpeculativeItem,
)
from orchestrator.merge_lane.remerge_base import DispatchAnchor, RemergeClaim
from orchestrator.merge_lane.reverify_gate_decision import DecidedGate
from orchestrator.merge_lane.speculation_controller import PermitLedger
from orchestrator.merge_lane.typecheck_coverage import TypecheckCoverage
from orchestrator.merge_lane.types import (
    GroupMergeRequest,
    ItemLifecycleState,
    MergeOutcome,
    MergeRequest,
)
from orchestrator.merge_lane.verify_dispatch import VerifyDispatcher
from orchestrator.merge_lane.verify_failure_outcome import DryRunInvestigationHandles
from orchestrator.merge_lane.vouching_verdict import VouchingVerdict
from orchestrator.merge_verify_facts import (
    BaseRelation,
    MergeVerifyDispatchFacts,
    RemergeReason,
    RunnerReason,
)
from orchestrator.verify_cache import tree_objects
from orchestrator.verify_runner import HostLease, RunnerUnavailable

pytestmark = pytest.mark.medium

_LANE_SECS_PER_READING = 3600.0


def _git_config() -> GitConfig:
    return GitConfig(
        main_branch='main', branch_prefix='task/', remote='origin',
        worktree_dir='.worktrees', push_after_advance=False,
    )


def _slot_task_id(slot: InflightEntrySlot | None) -> str | None:
    """The task whose verify handed *slot* to the adoption port."""
    return slot.entry.item.request.task_id if slot is not None and slot.entry is not None else None


class _LivePolicy:
    """The real base policy over a frontier the test holds, for a test that
    lets the dispatcher's own base decisions run (task 12567)."""

    def __init__(self) -> None:
        self.frontier: list[InflightEntry] = []
        self.ledger: PermitLedger[SpecPermit] = PermitLedger(asyncio.Semaphore(2), 2)
        self.dead: set[str] = set()

    def inputs(self, item: SpeculativeItem) -> tuple[list[InflightEntry], set[str]]:
        """The frontier without *item*'s own request, and the dead bases with
        *item*'s own commit added, as the worker hands them to the policy."""
        own = (item.merge_result.merge_commit or '').strip() if isinstance(item, RealMergeItem) else ''
        frontier = [
            e for e in self.frontier if e.item.request.request_id != item.request.request_id
        ]
        return frontier, {*self.dead, own} - {''}


class _Ports:
    """Recording doubles of every port the dispatcher is built over."""

    def __init__(self) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.abandoned = False
        self.contended_elapsed = 0.0
        self.admission_halted = False
        self.in_verify = False
        self.previous_failed = False
        self.dead_link: str | None = None
        self.replacement_dead_link: str | None = None
        self.main = 'f' * 40
        self.remerged: Any = None
        self.remerge_with: Callable[[RemergeClaim], Awaitable[SpeculativeItem]] | None = None
        self.replacements: list[SpeculativeItem] = []
        self.reanchored: list[tuple[RealMergeItem, SpeculativeItem]] = []
        self.policy: _LivePolicy | None = None
        self.anchors: list[DispatchAnchor] = []
        self.placement_error: BaseException | None = None
        self.placement: DeepPlacement = NO_DEEP_PLACEMENT
        self.built: ChainResult | None = None
        self.build_gate: asyncio.Event | None = None
        self.live_trees: tuple[tested_tree.TestedTree, ...] = ()
        self.live_trees_error: BaseException | None = None
        self.detector_calls: list[tuple[str, str, bool | None]] = []
        self._streak = 0
        self._cap_outs = 0

    def names(self) -> list[str]:
        return [call[0] for call in self.calls]

    def record(self, *call: Any) -> None:
        self.calls.append(call)

    def _note_verdict(self, verdict: EntryVerdict) -> bool:
        """Record the verdict; no scan is ever begun here."""
        self.record('note_verdict', tuple(m.request_id for m in verdict.members), verdict.passed)
        return False

    async def _teardown(self, lease: Any, verify_task: Any, task_id: str, **kwargs: Any) -> None:
        self.record('teardown_verify_task', task_id, kwargs.get('cancel'))
        if verify_task is not None and not verify_task.done():
            verify_task.cancel()
            with contextlib.suppress(BaseException):
                await verify_task

    async def _async_record(self, *call: Any) -> None:
        self.record(*call)

    def _advance(self, task_id: str, exc: BaseException) -> tuple[int, float]:
        self._streak += 1
        self.record('advance_streak', task_id)
        return self._streak, self.contended_elapsed

    def _next_cap_out(self) -> int:
        self._cap_outs += 1
        return self._cap_outs

    async def _release_at_verdict(self, verify: Any, slot: Any) -> InflightVerifyResult:
        return await verify()

    async def _main_sha(self, reader: str) -> str:
        self.record('main_sha_or_empty', reader)
        return self.main

    async def _remerge(self, item: SpeculativeItem, claim: RemergeClaim) -> Any:
        self.record('remerge', item.request.task_id)
        replacement = self.remerged if self.remerge_with is None else await self.remerge_with(claim)
        self.replacements.append(replacement)
        return replacement

    def _dispatch_anchor(self, item: SpeculativeItem, main: str) -> DispatchAnchor:
        """The live policy's answer when there is one, else the next queued
        answer, else the empty frontier's: no tip, no restack."""
        self.record('dispatch_anchor', item.request.task_id)
        if self.policy is not None:
            frontier, dead = self.policy.inputs(item)
            return remerge_base.dispatch_anchor(
                item, main_sha=main, dead_bases=dead, frontier=frontier, ledger=self.policy.ledger,
            )
        if self.anchors:
            return self.anchors.pop(0)
        return DispatchAnchor(RemergeBase(None, RemergeReason.NO_TIP), restack=False)

    def _claim_remerge_base(
        self, item: SpeculativeItem, main: str, permit: SpecPermit | None,
    ) -> RemergeClaim:
        if self.policy is None:
            return RemergeClaim(anchor=RemergeBase(tip=None, reason=RemergeReason.NO_TIP), permit=None)
        frontier, dead = self.policy.inputs(item)
        return remerge_base.claim_remerge_base(
            main_sha=main, dead_bases=dead, frontier=frontier, held_permit=permit,
            ledger=self.policy.ledger,
        )

    def _chain_dead_link(self, item: object) -> str | None:
        """*replacement_dead_link* for a replacement this double re-merged, else *dead_link*."""
        if any(item is replacement for replacement in self.replacements):
            return self.replacement_dead_link
        return self.dead_link

    def _deep_chain_placement(self, item: Any, depth: int, is_local: bool) -> DeepPlacement:
        self.record('deep_chain_placement', depth)
        if self.placement_error is not None:
            raise self.placement_error
        return self.placement

    async def _build_planned_chain(self, item: Any, plan: ChainPlan) -> ChainResult | None:
        self.record('build_planned_chain')
        if self.build_gate is not None:
            await self.build_gate.wait()
        return self.built

    def _decide_successor_base(self, slot: InflightEntrySlot) -> None:
        assert slot.entry is not None
        self.record('decide_successor_base', slot.entry.chain, slot.entry.tree)

    def _verify_base_divergence(
        self, item: SpeculativeItem, main: str, landed: bool | None,
    ) -> None:
        """Record what the §5.3 detector was handed; never a hit."""
        self.detector_calls.append((item.request.task_id, main, landed))

    def _live_trees(self) -> tuple[tested_tree.TestedTree, ...]:
        if self.live_trees_error is not None:
            raise self.live_trees_error
        return self.live_trees

    def custody(self) -> DispatchCustody:
        return DispatchCustody(
            request_abandoned=lambda req: self.abandoned,
            note_verify_completed=lambda out, slot, lease: self.record('note_verify_completed', out),
            teardown_verify_task=self._teardown,
            drop_from_verify=lambda item, slot: self._async_record('drop_from_verify', item.request.task_id),
            requeue_from_verify=lambda item, slot: self._async_record(
                'requeue_from_verify', item.request.task_id,
            ),
            bench_from_verify=lambda slot, exc: self._async_record('bench_from_verify', str(exc)),
            bench_unavailable_runner=lambda name, exc: self.record('bench_unavailable_runner', name),
            adopt_contained_entries=lambda slot, vouch: self._async_record(
                'adopt', _slot_task_id(slot), vouch.verdict, vouch.coverage,
            ),
            admission_halted=lambda: self.admission_halted,
            requeue_built_item=lambda item: self.record('requeue_built_item', item.request.task_id),
            retire_item=lambda rid: self.record('retire_item', rid),
            record_abandoned_item=lambda item: self.record('record_abandoned_item'),
            note_transition=lambda rid, before, after, live: self.record(
                'note_transition', before, after,
            ),
            release_at_verdict=self._release_at_verdict,
        )

    def frontier(self) -> VerifyFrontier:
        return VerifyFrontier(
            has_inflight_verify=lambda: self.in_verify,
            frontier_depth=lambda: 0,
            frontier_base_commits=lambda: (set(), set()),
            verify_base_divergence=self._verify_base_divergence,
            live_trees=self._live_trees,
        )

    def chain_planning(self) -> ChainPlanning:
        return ChainPlanning(
            deep_chain_placement=self._deep_chain_placement,
            build_planned_chain=self._build_planned_chain,
            decide_successor_base=self._decide_successor_base,
            note_verdict=self._note_verdict,
            send_alone=lambda rid: self.record('send_alone', rid),
            end_chain_reservation=lambda rid, chain_id: self.record('end_chain_reservation', rid, chain_id),
        )

    def permits(self) -> SpeculationPermits:
        return SpeculationPermits(
            release_cap_permit=lambda permit: self.record('release_cap_permit'),
            release_permit=lambda permit: self.record('release_permit'),
        )

    def remerge(self) -> DispatchRemerge:
        return DispatchRemerge(
            previous_failed=lambda: self.previous_failed,
            claim_remerge_base=self._claim_remerge_base,
            emit_stale_discard=lambda task_id, reason, anchor: self.record(
                'emit_stale_discard', reason,
            ),
            remerge=self._remerge,
            dispatch_anchor=self._dispatch_anchor,
        )

    def main_tip(self) -> MainTip:
        return MainTip(
            main_sha_or_empty=self._main_sha,
            note_main_sha=lambda sha: self.record('note_main_sha'),
        )

    def dead_bases(self) -> DeadBases:
        return DeadBases(
            has_dead_bases=lambda: self.dead_link is not None,
            chain_dead_link=lambda item, main: self._chain_dead_link(item),
            emit_dead_base_discard=lambda req, item, dead, point, anchor: self.record(
                'emit_dead_base_discard', dead, point,
            ),
            record_item_commit_dead=self._record_item_commit_dead,
        )

    def _record_item_commit_dead(self, item: SpeculativeItem, site: DeadBaseSite, notify: bool) -> None:
        """Record the call; a live policy also counts the item's commit dead, as the ledger would."""
        self.record('record_item_commit_dead', site, notify)
        if self.policy is not None and isinstance(item, RealMergeItem):
            self.policy.dead.add(item.merge_result.merge_commit or '')

    def merger(self) -> MergerAnchor:
        return MergerAnchor(
            notify_merger_of_dead=lambda shas: self.record('notify_merger_of_dead', *shas),
            reanchor_merger_on=self._reanchor_merger_on,
        )

    def _reanchor_merger_on(self, dead: RealMergeItem, replacement: SpeculativeItem) -> None:
        self.record('reanchor_merger_on')
        self.reanchored.append((dead, replacement))

    def worktrees(self) -> DispatchWorktrees:
        return DispatchWorktrees(
            cleanup_owned=lambda wt: self._async_record('cleanup_owned', wt),
            release_or_cleanup=lambda wt, spec_warm: self._async_record('release_or_cleanup', wt),
            deregister_owned=lambda wt: self.record('deregister_owned', wt),
            owned=set,
        )

    def contention(self) -> LeaseContention:
        return LeaseContention(
            advance_streak=self._advance,
            clear_streak=lambda task_id: self.record('clear_streak', task_id),
            next_cap_out=self._next_cap_out,
        )


class _Hosts:
    """A one-slot host allocator double."""

    def __init__(self) -> None:
        self.free = 1
        self.misses = 0
        self.acquire_error: BaseException | None = None
        self.acquired: list[HostLease] = []
        self.released: list[HostLease] = []

    def free_host_count(self, *, policy: Any) -> int:
        return self.free

    async def acquire(self, local_factory: Any, *, policy: Any = None) -> HostLease | None:
        if self.acquire_error is not None:
            raise self.acquire_error
        if self.misses:
            self.misses -= 1
            return None
        if not self.free:
            return None
        lease = _local_lease()
        self.acquired.append(lease)
        return lease

    async def release(self, lease: HostLease) -> None:
        self.released.append(lease)


class _Scene:
    def __init__(self, git_ops: GitOps, config: OrchestratorConfig) -> None:
        self.git_ops = git_ops
        self.config = config
        self.ports = _Ports()
        self.hosts = _Hosts()
        self.halts: list[str] = []
        self.escalations = RecordingEscalations()
        self.halt = HaltState(MERGE_LANES, on_resume=lambda: None)
        self._n = 0

    def dispatcher(
        self, verifier: FakeVerifier, clock: FakeClock | None = None, *,
        event_store: EventStore | None = None, kind: type[VerifyDispatcher] = VerifyDispatcher,
    ) -> VerifyDispatcher:
        background: set[asyncio.Task[Any]] = set()
        ports = self.ports
        clock = FakeClock() if clock is None else clock
        dispatcher = kind(
            git_ops=lambda: self.git_ops,
            host_allocator=lambda config: cast(Any, self.hosts),
            clock=clock,
            verifier=verifier,
            halt=self.halt,
            lane_context=LaneVerifyContext(
                retry_budgets=lambda: VerifyRetryBudgets(
                    timeouts={}, enospc_retries={},
                    max_timeouts=3, max_enospc=1,
                ),
                event_store=lambda: event_store,
                escalation_queue=lambda: self.escalations,
                quarantine_divergent=lambda name, _reason: ports.record('quarantine_divergent', name),
                halt_hook=self.halts.append,
                dry_run_handles=lambda: DryRunInvestigationHandles(
                    scheduler=None, background_tasks=background,
                ),
                main_health_probe=lambda: MainHealthProbeHandles(
                    background_tasks=background, auto_heal=None,
                ),
            ),
            custody=ports.custody(),
            frontier=ports.frontier(),
            chain_planning=ports.chain_planning(),
            permits=ports.permits(),
            remerge=ports.remerge(),
            main_tip=ports.main_tip(),
            dead_bases=ports.dead_bases(),
            merger=ports.merger(),
            worktrees=ports.worktrees(),
            contention=ports.contention(),
            timing=lane_timing(),
            chain_rounds=ChainRounds(lambda *record: None, clock, retry_verifies=0),
        )
        dispatcher.VERIFY_ABANDON_POLL_SECS = 0.02
        return dispatcher

    def decided_item(self, item: RealMergeItem) -> DecidedItem:
        return DecidedItem(
            request=item.request,
            immediate_outcome=MergeOutcome(status='conflict', reason='decided'),
            base_sha=item.base_sha,
            speculative=False,
        )

    async def merged_item(self, task_id: str = 'vd-1') -> RealMergeItem:
        self._n += 1
        branch_id = f'{task_id}-{self._n}'
        worktree = (await self.git_ops.create_worktree(branch_id)).path
        (worktree / f'feature{self._n}.txt').write_text(f'feature {self._n}\n')
        await self.git_ops.commit(worktree, 'Add feature')
        merged = await self.git_ops.merge_to_main(worktree, f'task/{branch_id}')
        assert merged.success and merged.merge_worktree is not None, merged
        req = MergeRequest(
            task_id=task_id,
            branch=QueuedBranch.parse(f'task/{branch_id}', self.config.git.branch_prefix),
            worktree=worktree,
            pre_rebased=False,
            task_files=None,
            module_configs=[],
            config=self.config,
            result=asyncio.get_running_loop().create_future(),
        )
        return RealMergeItem(
            request=req,
            merge_result=merged,
            merge_wt=merged.merge_worktree,
            base_sha=await self.git_ops.get_main_sha(),
            speculative=False,
        )


@pytest_asyncio.fixture
async def scene(tmp_path: Path) -> _Scene:
    repo = seed_repo(tmp_path / 'repo')
    config = OrchestratorConfig(
        project_root=repo, git=_git_config(), escalate_preexisting_main_break=False,
    )
    return _Scene(GitOps(_git_config(), repo), config)


def _local_lease() -> HostLease:
    return HostLease(name='local', runner=cast(Any, None), is_local=True)


async def _verify(
    dispatcher: VerifyDispatcher, item: RealMergeItem, lease: HostLease,
) -> InflightVerifyResult:
    return await asyncio.wait_for(dispatcher.run_inflight_verify(item, lease), timeout=30.0)


@pytest.mark.asyncio
class TestRunInflightVerify:
    async def test_a_local_pass_returns_no_outcome_and_counts_the_attempt(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()

        result = await _verify(dispatcher, item, _local_lease())

        assert result.outcome is None and result.status is None
        assert result.merge_wt is not None and result.merge_wt.exists()
        assert dispatcher.verify_attempts() == 1

    async def test_a_categorised_failure_keeps_its_frozen_reason_prefix(self, scene: _Scene) -> None:
        verifier = FakeVerifier(fails(category='test_failure', summary='2 failed'))
        dispatcher = scene.dispatcher(verifier)
        item = await scene.merged_item()

        result = await _verify(dispatcher, item, _local_lease())

        assert result.outcome is not None and result.outcome.status == 'blocked'
        assert result.outcome.reason.startswith(
            'Post-merge verification failed: 2 failed [category: test_failure]',
        ), result.outcome.reason
        assert verifier.verified == ['vd-1']

    async def test_an_unavailable_remote_is_benched_for_the_caller_to_redispatch(
        self, scene: _Scene,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        remote = FakeRemoteRunner('laptop', unreachable=True)
        lease = HostLease(name='laptop', runner=cast(Any, remote), is_local=False)

        result = await _verify(dispatcher, item, lease)

        assert result.status == InflightStatus.RUNNER_UNAVAILABLE
        assert result.merge_wt == item.merge_wt
        assert 'bench_from_verify' in scene.ports.names()
        assert 'bench_unavailable_runner' not in scene.ports.names()
        assert dispatcher.verify_attempts() == 0
        assert not item.request.result.done()

    async def test_an_operator_halt_mid_verify_requeues_and_closes_the_streak(
        self, scene: _Scene,
    ) -> None:
        entered = asyncio.Event()
        dispatcher = scene.dispatcher(FakeVerifier(hangs_until(asyncio.Event(), entered=entered)))
        item = await scene.merged_item()

        running = asyncio.ensure_future(dispatcher.run_inflight_verify(item, _local_lease()))
        await wait_responsive(entered.wait(), label='the verify entered its run')
        scene.halt.operator_halt('test halt')
        result = await asyncio.wait_for(running, timeout=30.0)

        assert result.status == InflightStatus.REQUEUED
        assert scene.ports.names()[-2:] == ['requeue_from_verify', 'clear_streak']
        assert not item.request.result.done()

    async def test_a_sole_waiter_giving_up_drops_the_request(self, scene: _Scene) -> None:
        entered = asyncio.Event()
        dispatcher = scene.dispatcher(FakeVerifier(hangs_until(asyncio.Event(), entered=entered)))
        item = await scene.merged_item()

        running = asyncio.ensure_future(dispatcher.run_inflight_verify(item, _local_lease()))
        await wait_responsive(entered.wait(), label='the verify entered its run')
        scene.ports.abandoned = True
        result = await asyncio.wait_for(running, timeout=30.0)

        assert result.status == InflightStatus.DROPPED
        assert scene.ports.names()[-1] == 'drop_from_verify'

    async def test_dead_verifies_requeue_then_cap_out_blocked(self, scene: _Scene) -> None:
        verifier = FakeVerifier(hangs_until(asyncio.Event()))
        dispatcher = scene.dispatcher(verifier, FakeClock(tick=_LANE_SECS_PER_READING))
        dispatcher.MAX_INFLIGHT_DEAD_VERIFY_ABORTS = 2

        first = await _verify(dispatcher, await scene.merged_item(), _local_lease())
        assert first.status == InflightStatus.REQUEUED
        assert dispatcher.dead_verify_aborts('vd-1') == 1

        capped_item = await scene.merged_item()
        capped = await _verify(dispatcher, capped_item, _local_lease())

        assert capped.status is None
        assert capped.outcome is not None and capped.outcome.status == 'blocked'
        assert capped_item.request.result.result() is capped.outcome
        assert dispatcher.dead_verify_aborts('vd-1') == 0

    async def test_a_contended_lane_defers_then_caps_out(self, scene: _Scene) -> None:
        contended = MergeVerifyLeaseContended(Path('/x/_merge-verify.lock'), 300.0)
        dispatcher = scene.dispatcher(FakeVerifier(raises(contended)))

        deferred = await _verify(dispatcher, await scene.merged_item(), _local_lease())
        assert deferred.status == InflightStatus.REQUEUED
        assert scene.ports.names()[-1] == 'requeue_from_verify'

        scene.ports.contended_elapsed = dispatcher.MAX_CONTENDED_LEASE_DEFER_SECS
        capped = await _verify(dispatcher, await scene.merged_item(), _local_lease())

        assert capped.outcome is not None and capped.outcome.status == 'blocked'
        assert capped.outcome.reason.startswith(
            'merge-verify lane unavailable for 14400s across 2 consecutive deferred '
            'attempts (lane cap-out #1): ',
        ), capped.outcome.reason

    async def test_a_runner_unavailable_escaping_an_external_cancel_is_benched(
        self, scene: _Scene,
    ) -> None:
        release, entered = asyncio.Event(), asyncio.Event()
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        remote = _UnwindsUnavailable('laptop', release=release, entered=entered)
        lease = HostLease(name='laptop', runner=cast(Any, remote), is_local=False)

        running = asyncio.ensure_future(dispatcher.run_inflight_verify(item, lease))
        await wait_responsive(entered.wait(), label='the verify entered its run')
        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(running, timeout=30.0)

        assert ('bench_unavailable_runner', 'laptop') in scene.ports.calls


class _UnwindsUnavailable(FakeRemoteRunner):
    """A remote whose verify raises RunnerUnavailable when it is cancelled."""

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> Any:
        try:
            return await super().run_merge_verify(merge_sha, spec)
        except asyncio.CancelledError:
            raise RunnerUnavailable(f'{self.name} went away') from None


@pytest.mark.asyncio
class TestPostMergeVerify:
    async def test_it_runs_on_the_dispatchers_own_verifier(self, scene: _Scene) -> None:
        verifier = FakeVerifier(passes())
        dispatcher = scene.dispatcher(verifier)
        item = await scene.merged_item()

        outcome = await dispatcher.post_merge_verify(
            scene.git_ops, item.request, item.merge_wt,
            timeouts={}, enospc_retries={}, max_timeouts=3, max_enospc=1,
            merge_sha=item.merge_result.merge_commit,
        )

        assert outcome is None
        assert verifier.verified == ['vd-1']

    async def test_a_gate_inline_verify_runs_locally_without_a_slot(self, scene: _Scene) -> None:
        verifier = FakeVerifier(passes())
        dispatcher = scene.dispatcher(verifier)
        item = await scene.merged_item()

        outcome = await dispatcher.gate_inline_verify(
            scene.git_ops, item.request, item.merge_wt,
            timeouts={}, enospc_retries={}, max_timeouts=3, max_enospc=1,
            merge_sha=item.merge_result.merge_commit,
        )

        assert outcome is None
        assert verifier.verified == ['vd-1']


class _SpecRecordingRemote(FakeRemoteRunner):
    """A remote verify host recording each spec it is sent."""

    def __init__(self, name: str = 'laptop', *, unreachable: bool = False) -> None:
        super().__init__(name, unreachable=unreachable)
        self.specs: list[Any] = []

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> Any:
        self.specs.append(spec)
        return await super().run_merge_verify(merge_sha, spec)


async def _docs_gate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> DecidedGate:
    """A real docs-class decided gate, decided over a repo of its own beside the scene's."""
    root = tmp_path / 'decided'
    root.mkdir()
    seeded = await seeded_decision(root, monkeypatch, DOCS_CHANGE)
    return DecidedGate(seeded.decision, seeded.base_sha)


_GATE_KWARGS: dict[str, Any] = {'timeouts': {}, 'enospc_retries': {}, 'max_timeouts': 3, 'max_enospc': 1}


@pytest.mark.asyncio
class TestTheGateInlineVerifyHost:
    """Task 14033: a decided docs gate runs on the head's held remote; every other gate inline verify runs local."""

    async def test_a_decided_gate_on_a_remote_lease_runs_on_that_remote(
        self, scene: _Scene, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        verifier = FakeVerifier(passes())
        dispatcher = scene.dispatcher(verifier)
        calls = _recorded_per_call(dispatcher, monkeypatch)
        item = await scene.merged_item()
        gate = await _docs_gate(tmp_path, monkeypatch)
        remote = _SpecRecordingRemote()

        outcome = await dispatcher.gate_inline_verify(
            scene.git_ops, item.request, item.merge_wt, **_GATE_KWARGS,
            merge_sha=item.merge_result.merge_commit,
            lease=HostLease(name='laptop', runner=cast(Any, remote), is_local=False), decided_gate=gate,
        )

        assert outcome is None
        assert verifier.verified == []
        [spec] = remote.specs
        assert spec.narrow_gate is not None and spec.narrow_gate.decision() == gate.decision
        [call] = calls
        assert call['runner'] is remote
        assert call['dispatch_facts'].runner_reason is RunnerReason.GATE_ON_HEAD_HOST

    @pytest.mark.parametrize('lease', ['local', 'none'])
    async def test_a_decided_gate_on_a_local_or_absent_lease_runs_local(
        self, scene: _Scene, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, lease: str,
    ) -> None:
        verifier = FakeVerifier(passes())
        dispatcher = scene.dispatcher(verifier)
        calls = _recorded_per_call(dispatcher, monkeypatch)
        item = await scene.merged_item()
        gate = await _docs_gate(tmp_path, monkeypatch)

        outcome = await dispatcher.gate_inline_verify(
            scene.git_ops, item.request, item.merge_wt, **_GATE_KWARGS,
            merge_sha=item.merge_result.merge_commit,
            lease=_local_lease() if lease == 'local' else None, decided_gate=gate,
        )

        assert outcome is None
        assert verifier.verified == ['vd-1']
        [call] = calls
        assert call.get('runner') is None
        assert call['dispatch_facts'].runner_reason is RunnerReason.LOCAL_ONLY_RULE

    async def test_a_history_leg_on_a_remote_lease_runs_local(
        self, scene: _Scene, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        calls = _recorded_per_call(dispatcher, monkeypatch)
        item = await scene.merged_item()
        remote = _SpecRecordingRemote()

        await dispatcher.gate_inline_verify(
            scene.git_ops, item.request, item.merge_wt, **_GATE_KWARGS,
            merge_sha=item.merge_result.merge_commit,
            lease=HostLease(name='laptop', runner=cast(Any, remote), is_local=False),
            history_leg_command='true',
        )

        assert remote.specs == []
        [call] = calls
        assert call.get('runner') is None
        assert call['dispatch_facts'].runner_reason is RunnerReason.LOCAL_ONLY_RULE

    async def test_an_unavailable_remote_is_benched_and_the_docs_check_re_runs_local(
        self, scene: _Scene, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        verifier = FakeVerifier(passes())
        dispatcher = scene.dispatcher(verifier)
        calls = _recorded_per_call(dispatcher, monkeypatch)
        item = await scene.merged_item()
        gate = await _docs_gate(tmp_path, monkeypatch)
        remote = _SpecRecordingRemote(unreachable=True)

        outcome = await dispatcher.gate_inline_verify(
            scene.git_ops, item.request, item.merge_wt, **_GATE_KWARGS,
            merge_sha=item.merge_result.merge_commit,
            lease=HostLease(name='laptop', runner=cast(Any, remote), is_local=False), decided_gate=gate,
        )

        assert outcome is None
        assert ('bench_unavailable_runner', 'laptop') in scene.ports.calls
        assert verifier.verified == ['vd-1']
        assert [call.get('runner') for call in calls] == [remote, None]
        assert [call['dispatch_facts'].runner_reason for call in calls] == [
            RunnerReason.GATE_ON_HEAD_HOST, RunnerReason.LOCAL_ONLY_RULE,
        ]
        assert all(call['decided_gate'] == gate for call in calls)


def _recorded_per_call(dispatcher: VerifyDispatcher, monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """Each post_merge_verify call's per-call keywords, recorded on the way into the real one."""
    calls: list[dict[str, Any]] = []
    real = dispatcher.post_merge_verify

    def recording(git_ops: GitOps, req: MergeRequest, merge_wt: Path, **per_call: Any) -> Any:
        calls.append(per_call)
        return real(git_ops, req, merge_wt, **per_call)

    monkeypatch.setattr(dispatcher, 'post_merge_verify', recording)
    return calls


@pytest.mark.asyncio
class TestNarrowGateBase:
    """Task 5411: an in-flight verify offers the narrow gate its item's frozen merge-time base."""

    async def test_a_local_verify_offers_the_items_base(self, scene: _Scene, monkeypatch: pytest.MonkeyPatch) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        calls = _recorded_per_call(dispatcher, monkeypatch)
        item = await scene.merged_item()

        await _verify(dispatcher, item, _local_lease())

        assert [call['narrow_gate_base'] for call in calls] == [item.base_sha]

    async def test_a_remote_verify_offers_the_items_base(self, scene: _Scene, monkeypatch: pytest.MonkeyPatch) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        calls = _recorded_per_call(dispatcher, monkeypatch)
        item = await scene.merged_item()
        lease = HostLease(name='laptop', runner=cast(Any, FakeRemoteRunner('laptop')), is_local=False)

        await _verify(dispatcher, item, lease)

        assert [call['narrow_gate_base'] for call in calls] == [item.base_sha]

    async def test_the_items_base_is_also_the_attribution_base(self, scene: _Scene, monkeypatch: pytest.MonkeyPatch) -> None:
        """The verify's ``main_sha``, its merge-skew attribution base, is the base the gate narrows from."""
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        calls = _recorded_per_call(dispatcher, monkeypatch)
        item = await scene.merged_item()

        await _verify(dispatcher, item, _local_lease())

        [call] = calls
        assert (call['narrow_gate_base'], call['main_sha']) == (item.base_sha, item.base_sha)

    async def test_a_gate_inline_verify_offers_no_base(self, scene: _Scene, monkeypatch: pytest.MonkeyPatch) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        calls = _recorded_per_call(dispatcher, monkeypatch)
        item = await scene.merged_item()

        await dispatcher.gate_inline_verify(
            scene.git_ops, item.request, item.merge_wt,
            timeouts={}, enospc_retries={}, max_timeouts=3, max_enospc=1,
            merge_sha=item.merge_result.merge_commit,
        )

        [call] = calls
        assert 'narrow_gate_base' not in call


async def _launched(entry: InflightEntry | ParkedDispatch) -> InflightEntry:
    assert isinstance(entry, InflightEntry) and entry.verify_task is not None, entry
    await asyncio.wait_for(entry.verify_task, timeout=30.0)
    return entry


class _VerdictlessDispatcher(VerifyDispatcher):
    """A dispatcher whose verifies never hand the lane their verdict's facts."""

    def post_merge_verify(
        self, git_ops: GitOps, req: MergeRequest, merge_wt: Path, *,
        known_red: KnownRedHandles | None = None, **per_call: Any,
    ) -> Coroutine[Any, Any, MergeOutcome | MainRedRelease | None]:
        return super().post_merge_verify(
            git_ops, req, merge_wt, known_red=known_red, **{**per_call, 'verdict_sink': None},
        )


class _RowlessEventStore(EventStore):
    """An event store that cannot write a ``merge_observation`` row."""

    def emit(self, event_type: EventType, **fields: Any) -> int | None:
        if event_type is EventType.merge_observation:
            raise OSError('events.db is read-only')
        return super().emit(event_type, **fields)


def _observations(store: EventStore) -> list[dict[str, Any]]:
    return store.fetch_recent_events_by_type(EventType.merge_observation, limit=10)


def test_an_empty_slot_warns_and_publishes_no_verdict_facts(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
        InflightEntrySlot().publish_verdict_facts(skipped_facts(host='local'))

    [record] = [r for r in caplog.records if 'verdict facts' in r.getMessage()]
    assert record.levelno == logging.WARNING
    assert record.name == 'orchestrator.merge_lane'


_DEAD_LINK = 'd' * 40
_INTO_REMERGE = ('note_transition', ItemLifecycleState.DISPATCHING, ItemLifecycleState.MERGING)
_OUT_OF_REMERGE = ('note_transition', ItemLifecycleState.MERGING, ItemLifecycleState.DISPATCHING)


def _stale_discards(ports: _Ports) -> list[str]:
    return [call[1] for call in ports.calls if call[0] == 'emit_stale_discard']


@pytest.mark.asyncio
class TestDispatch:
    async def test_the_cap_permit_is_released_before_any_branching(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = dataclasses.replace(await scene.merged_item(), cap_permit=CapPermit())
        scene.ports.abandoned = True

        entry = await dispatcher.dispatch(item)

        assert scene.ports.names()[0] == 'release_cap_permit'
        assert isinstance(entry, InflightEntry)
        assert isinstance(entry.item, RealMergeItem) and entry.item.cap_permit is None

    async def test_a_predispatch_abandon_cleans_up_and_retires_the_request(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        scene.ports.abandoned = True

        entry = await dispatcher.dispatch(item)

        assert isinstance(entry, InflightEntry)
        assert entry.status == InflightStatus.ABANDONED_PREDISPATCH
        assert entry.lease is None and entry.verify_task is None
        assert scene.ports.names() == ['cleanup_owned', 'record_abandoned_item', 'retire_item']
        assert scene.hosts.acquired == []

    @pytest.mark.parametrize('halt', ['operator', 'admission'])
    async def test_a_halt_requeues_a_built_item(self, scene: _Scene, halt: str) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        if halt == 'operator':
            scene.halt.operator_halt('test halt')
        else:
            scene.ports.admission_halted = True

        entry = await dispatcher.dispatch(item)

        assert isinstance(entry, InflightEntry)
        assert entry.status == InflightStatus.REQUEUED_PREDISPATCH
        assert scene.ports.names() == ['cleanup_owned', 'requeue_built_item']
        assert not item.request.result.done()

    async def test_a_decided_item_passes_through_a_halt(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        decided = scene.decided_item(await scene.merged_item())
        scene.halt.operator_halt('test halt')

        entry = await dispatcher.dispatch(decided)

        assert isinstance(entry, InflightEntry)
        assert entry.passthrough_outcome is decided.immediate_outcome and entry.status is None
        assert scene.ports.calls == []

    async def test_no_free_host_parks_the_item_before_any_remerge_work(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        scene.hosts.free = 0
        scene.ports.dead_link = _DEAD_LINK

        parked = await dispatcher.dispatch(item)

        assert parked == NoHost(item)
        assert scene.ports.calls == []

    async def test_a_free_host_launches_the_verify_on_its_lease(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        scene.ports.main = item.base_sha

        entry = await _launched(await dispatcher.dispatch(item))

        assert entry.lease is scene.hosts.acquired[0] and entry.item is item
        assert entry.verify_wt is not None and entry.started_at is not None
        assert entry.verify_task is not None and entry.verify_task.result().outcome is None
        assert 'remerge' not in scene.ports.names()
        assert ('deep_chain_placement', 0) in scene.ports.calls

    async def test_a_local_pass_publishes_pass_facts_from_the_leases_host(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        scene.ports.main = item.base_sha

        entry = await _launched(await dispatcher.dispatch(item))

        assert entry.verdict_facts is not None
        assert entry.verdict_facts.evidence is Evidence.PASS
        assert entry.verdict_facts.host == scene.hosts.acquired[0].name

    async def test_a_red_publishes_red_facts(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(fails(category='test_failure', summary='2 failed')))
        item = await scene.merged_item()
        scene.ports.main = item.base_sha

        entry = await _launched(await dispatcher.dispatch(item))

        assert entry.verdict_facts is not None
        assert entry.verdict_facts.evidence is Evidence.RED

    async def test_a_verify_that_raises_publishes_no_facts(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(raises(RuntimeError('verifier broke'))))
        item = await scene.merged_item()
        scene.ports.main = item.base_sha

        entry = await _launched(await dispatcher.dispatch(item))

        assert entry.verdict_facts is None

    async def test_verdict_facts_are_published_once_naming_the_task(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        scene.ports.abandoned = True
        entry = await dispatcher.dispatch(await scene.merged_item())
        assert isinstance(entry, InflightEntry) and entry.verdict_facts is None
        slot = InflightEntrySlot(entry=entry)
        facts = skipped_facts(host='local')

        slot.publish_verdict_facts(facts)

        assert entry.verdict_facts == facts
        with pytest.raises(MergeEvidenceViolation, match='vd-1'):
            slot.publish_verdict_facts(skipped_facts(host='elsewhere'))
        assert entry.verdict_facts == facts

    async def test_a_verdict_whose_entry_already_holds_facts_still_writes_its_row(
        self, scene: _Scene, tmp_path: Path,
    ) -> None:
        store = EventStore(db_path=tmp_path / 'events.db', run_id='dispatch')
        release, entered = asyncio.Event(), asyncio.Event()
        dispatcher = scene.dispatcher(FakeVerifier(hangs_until(release, entered=entered)), event_store=store)
        item = await scene.merged_item()
        scene.ports.main = item.base_sha
        entry = await dispatcher.dispatch(item)
        assert isinstance(entry, InflightEntry)
        await wait_responsive(entered.wait(), label='the verify under way')
        earlier = skipped_facts(host='elsewhere')
        InflightEntrySlot(entry=entry).publish_verdict_facts(earlier)

        release.set()
        await _launched(entry)

        assert entry.verify_task is not None and entry.verify_task.result().outcome is None
        assert entry.verdict_facts == earlier
        [row] = _observations(store)
        assert row['data']['facts']['evidence'] == Evidence.PASS.value

    async def test_a_row_that_cannot_be_written_leaves_the_verdict_and_its_facts_standing(
        self, scene: _Scene, tmp_path: Path,
    ) -> None:
        store = _RowlessEventStore(db_path=tmp_path / 'events.db', run_id='dispatch')
        dispatcher = scene.dispatcher(FakeVerifier(passes()), event_store=store)
        item = await scene.merged_item()
        scene.ports.main = item.base_sha

        entry = await _launched(await dispatcher.dispatch(item))

        assert entry.verify_task is not None and entry.verify_task.result().outcome is None
        assert entry.verdict_facts is not None and entry.verdict_facts.evidence is Evidence.PASS
        assert _observations(store) == []

    async def test_a_verdict_whose_facts_never_arrived_warns_and_writes_no_row(
        self, scene: _Scene, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        store = EventStore(db_path=tmp_path / 'events.db', run_id='dispatch')
        dispatcher = scene.dispatcher(FakeVerifier(passes()), event_store=store, kind=_VerdictlessDispatcher)
        item = await scene.merged_item()
        scene.ports.main = item.base_sha

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            entry = await _launched(await dispatcher.dispatch(item))

        assert entry.verify_task is not None and entry.verify_task.result().outcome is None
        assert entry.verdict_facts is None
        assert _observations(store) == []
        assert any('no verdict facts' in r.getMessage() for r in caplog.records)

    async def test_a_dead_base_straggler_is_voided_and_remerged_instead_of_verified(
        self, scene: _Scene,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = dataclasses.replace(await scene.merged_item(), speculative=True)
        scene.ports.dead_link = _DEAD_LINK
        scene.ports.remerged = scene.decided_item(item)

        entry = await dispatcher.dispatch(item)

        assert scene.ports.calls == [
            ('main_sha_or_empty', 'dispatch chain check'),
            ('dispatch_anchor', 'vd-1'),
            _INTO_REMERGE,
            ('cleanup_owned', item.merge_wt),
            ('emit_dead_base_discard', _DEAD_LINK, VoidPoint.DISPATCH),
            ('record_item_commit_dead', DeadBaseSite.DISPATCH_VOID, False),
            ('remerge', 'vd-1'),
            ('reanchor_merger_on',),
            _OUT_OF_REMERGE,
        ]
        assert isinstance(entry, InflightEntry) and entry.passthrough_outcome is not None
        assert entry.was_speculative and entry.started_at is not None
        assert scene.hosts.acquired == []

    @pytest.mark.parametrize(
        ('speculative', 'previous_failed', 'chain_invalidated', 'reason'),
        [
            (True, True, False, 'previous_failed'),
            (True, True, True, 'previous_failed'),
            (True, False, True, 'chain_invalidated'),
            (False, False, False, 'main_advanced'),
        ],
    )
    async def test_a_stale_merge_is_remerged_with_its_reason(
        self, scene: _Scene, speculative: bool, previous_failed: bool,
        chain_invalidated: bool, reason: str,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = dataclasses.replace(await scene.merged_item(), speculative=speculative)
        scene.ports.previous_failed = previous_failed
        scene.ports.remerged = scene.decided_item(item)
        if chain_invalidated:
            dispatcher.note_chain_invalidated()

        entry = await dispatcher.dispatch(item)

        assert _stale_discards(scene.ports) == [reason]
        assert ('record_item_commit_dead', DeadBaseSite.STALE_DISCARD, False) in scene.ports.calls
        assert scene.ports.names().count('note_transition') == 2
        assert isinstance(entry, InflightEntry) and entry.passthrough_outcome is not None

    async def test_a_speculative_item_off_main_is_not_stale(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = dataclasses.replace(await scene.merged_item(), speculative=True)

        await _launched(await dispatcher.dispatch(item))

        assert 'remerge' not in scene.ports.names()
        assert 'main_sha_or_empty' not in scene.ports.names()

    async def test_no_staleness_remerge_while_a_verify_is_in_flight(self, scene: _Scene) -> None:
        """Mechanism 2 never fires beside an in-flight verify: an item whose
        tree already holds the live tip launches as built, reading no main."""
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        scene.ports.in_verify = True
        scene.ports.previous_failed = True
        scene.ports.anchors = [_contained(_T1)]
        dispatcher.note_chain_invalidated()

        await _launched(await dispatcher.dispatch(item))

        assert scene.ports.names().count('dispatch_anchor') == 1
        assert 'remerge' not in scene.ports.names()
        assert 'main_sha_or_empty' not in scene.ports.names()

    async def test_chain_invalidation_lasts_until_a_dispatch_that_does_not_remerge(
        self, scene: _Scene,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        first = dataclasses.replace(await scene.merged_item(), speculative=True)
        scene.ports.remerged = scene.decided_item(first)
        dispatcher.note_chain_invalidated()

        await dispatcher.dispatch(first)
        await dispatcher.dispatch(dataclasses.replace(first))
        assert _stale_discards(scene.ports) == ['chain_invalidated', 'chain_invalidated']

        assert dispatcher.chain_invalidated()

        await dispatcher.dispatch(scene.decided_item(first))
        assert not dispatcher.chain_invalidated()
        await _launched(await dispatcher.dispatch(
            dataclasses.replace(await scene.merged_item(), speculative=True),
        ))
        assert _stale_discards(scene.ports) == ['chain_invalidated', 'chain_invalidated']

    async def test_a_raise_in_deep_placement_releases_the_lease_permit_and_reservation(
        self, scene: _Scene,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = dataclasses.replace(await scene.merged_item(), permit=SpecPermit())
        scene.ports.main = item.base_sha
        scene.ports.placement_error = RuntimeError('placement exploded')

        with pytest.raises(RuntimeError, match='placement exploded'):
            await dispatcher.dispatch(item)

        assert scene.hosts.released == scene.hosts.acquired != []
        assert scene.ports.calls[-2:] == [
            ('end_chain_reservation', item.request.request_id, None), ('release_permit',),
        ]

    async def test_a_launch_raising_after_a_remerge_discards_the_unlaunched_replacement(
        self, scene: _Scene,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        replacement = dataclasses.replace(await scene.merged_item(), permit=SpecPermit())
        scene.ports.remerged = replacement
        scene.hosts.acquire_error = RuntimeError('acquire failed')

        with pytest.raises(RuntimeError, match='acquire failed'):
            await dispatcher.dispatch(item)

        assert _stale_discards(scene.ports) == ['main_advanced']
        assert scene.ports.calls[-4:] == [
            _OUT_OF_REMERGE,
            ('release_permit',),
            ('cleanup_owned', replacement.merge_wt),
            ('record_item_commit_dead', DeadBaseSite.DISPATCH_VOID, True),
        ]
        assert scene.hosts.acquired == []


_T1, _T2, _T3 = ('1' * 40, '2' * 40, '3' * 40)


def _restack(tip: str) -> DispatchAnchor:
    return DispatchAnchor(RemergeBase(tip, RemergeReason.LIVE_TIP), restack=True)


def _contained(tip: str) -> DispatchAnchor:
    return DispatchAnchor(RemergeBase(tip, RemergeReason.LIVE_TIP), restack=False)


def _in_order(calls: list[tuple[Any, ...]], expected: list[tuple[Any, ...]]) -> bool:
    """Whether *expected* occurs in *calls* as a contiguous run."""
    width = len(expected)
    return any(calls[at:at + width] == expected for at in range(len(calls) - width + 1))


async def _no_train_callback(*args: Any) -> Any:
    raise AssertionError('the dispatcher never calls back into a train')


def _decided_train(item: RealMergeItem) -> DecidedItem:
    """*item*'s request as a one-member train, carrying the outcome
    ``worker.py::_do_train_merge`` reached in the merger."""
    req = item.request
    train = GroupMergeRequest(
        task_id=req.task_id, branch=req.branch, worktree=req.worktree, pre_rebased=False,
        task_files=None, module_configs=[], config=req.config, result=req.result,
        train_id='train-vd', member_task_ids=[req.task_id], tip_branch=req.branch,
        tip_task_id=req.task_id, status_check=_no_train_callback,
        mark_member_done=_no_train_callback,
    )
    return DecidedItem(
        request=train, immediate_outcome=MergeOutcome(status='done'),
        base_sha=item.base_sha, speculative=False,
    )


@pytest.mark.asyncio
class TestDispatchTimeStacking:
    """Rule (a) of task 11002: an item dispatched beside an in-flight verify
    whose tree lacks the live tip is re-merged onto it before it verifies.

    The bound: at most two re-merges per dispatch attempt, made only after a
    free host was seen, so a tip that keeps moving cannot spin the dispatcher.
    The second is only for a replacement whose tree lost the live tip, or
    whose base died, while it was re-merged (task 12567).
    """

    async def test_a_restack_answer_remerges_before_the_verify(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        replacement = await scene.merged_item()
        scene.ports.in_verify = True
        scene.ports.anchors = [_restack(_T1)]
        scene.ports.remerged = replacement

        entry = await _launched(await dispatcher.dispatch(item))

        assert _in_order(scene.ports.calls, [
            _INTO_REMERGE,
            ('cleanup_owned', item.merge_wt),
            ('emit_stale_discard', 'not_on_live_tip'),
            ('record_item_commit_dead', DeadBaseSite.STALE_DISCARD, False),
            ('remerge', 'vd-1'),
            ('dispatch_anchor', 'vd-1'),
            ('reanchor_merger_on',),
        ]), scene.ports.calls
        assert entry.item is replacement

    async def test_no_permit_launches_as_built_without_waiting(self, scene: _Scene) -> None:
        """Task test 5: with no permit to stack with, the item verifies where
        it was built, and the dispatcher never waits for one."""
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        scene.ports.in_verify = True
        scene.ports.anchors = [DispatchAnchor(RemergeBase(None, RemergeReason.NO_PERMIT), restack=False)]

        entry = await _launched(await wait_responsive(
            dispatcher.dispatch(item), label='a no-permit dispatch launches without awaiting a permit',
        ))

        assert entry.item is item
        assert 'remerge' not in scene.ports.names()
        assert 'release_permit' not in scene.ports.names()

    async def test_at_most_two_remerges_per_attempt_and_only_on_a_free_host(
        self, scene: _Scene,
    ) -> None:
        """Task test 6, with task 12567's bound: the third answer is never read."""
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        replacement = await scene.merged_item()
        scene.ports.in_verify = True
        scene.ports.anchors = [_restack(_T1), _restack(_T2), _restack(_T3)]
        scene.ports.remerged = replacement
        scene.hosts.free = 0

        assert await dispatcher.dispatch(item) == NoHost(item)
        assert await dispatcher.dispatch(item) == NoHost(item)
        assert 'dispatch_anchor' not in scene.ports.names()
        assert 'remerge' not in scene.ports.names()

        scene.hosts.free = 1
        scene.hosts.misses = 1
        parked = await dispatcher.dispatch(item)

        assert parked == NoHost(replacement)
        assert scene.ports.names().count('dispatch_anchor') == 2
        assert scene.ports.names().count('remerge') == 2

        scene.ports.anchors = [_contained(_T1)]
        entry = await _launched(await dispatcher.dispatch(replacement))

        assert entry.item is replacement
        assert scene.ports.names().count('remerge') == 2

    async def test_a_replacement_is_rechecked_for_inv3_and_stacking_only(
        self, scene: _Scene,
    ) -> None:
        """Mechanism 2's inputs do not change during a re-merge, so a
        replacement is never re-merged again for them."""
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = dataclasses.replace(await scene.merged_item(), speculative=True)
        replacement = dataclasses.replace(await scene.merged_item(), speculative=True)
        scene.ports.previous_failed = True
        scene.ports.remerged = replacement

        entry = await _launched(await dispatcher.dispatch(item))

        assert _stale_discards(scene.ports) == ['previous_failed']
        assert scene.ports.names().count('remerge') == 1
        assert entry.item is replacement

    async def test_a_replacement_whose_base_died_during_the_remerge_is_remerged_as_a_straggler(
        self, scene: _Scene,
    ) -> None:
        """The merger is re-pointed once, from the original build to the
        second replacement, never at the first one the re-check discards."""
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        first, second = await scene.merged_item(), await scene.merged_item()
        scene.ports.in_verify = True
        scene.ports.anchors = [_restack(_T1)]
        scene.ports.replacement_dead_link = _DEAD_LINK
        replacements = iter([first, second])

        async def remerge_in_turn(claim: RemergeClaim) -> SpeculativeItem:
            return next(replacements)

        scene.ports.remerge_with = remerge_in_turn

        entry = await _launched(await dispatcher.dispatch(item))

        assert _in_order(scene.ports.calls, [
            ('remerge', 'vd-1'),
            ('dispatch_anchor', 'vd-1'),
            ('cleanup_owned', first.merge_wt),
            ('emit_dead_base_discard', _DEAD_LINK, VoidPoint.DISPATCH),
            ('record_item_commit_dead', DeadBaseSite.DISPATCH_VOID, False),
            ('remerge', 'vd-1'),
            ('reanchor_merger_on',),
            _OUT_OF_REMERGE,
        ]), scene.ports.calls
        assert scene.ports.names().count('remerge') == 2
        assert [(dead is item, new is second) for dead, new in scene.ports.reanchored] == [
            (True, True),
        ]
        assert entry.item is second

    async def test_a_second_remerge_raising_moves_the_merger_off_the_original_build(
        self, scene: _Scene,
    ) -> None:
        """The merger was never re-pointed at the first replacement, so the
        raise names the original build's commit to it."""
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        first = await scene.merged_item()
        scene.ports.in_verify = True
        scene.ports.anchors = [_restack(_T1)]
        scene.ports.replacement_dead_link = _DEAD_LINK

        async def remerge_then_raise(claim: RemergeClaim) -> SpeculativeItem:
            if scene.ports.replacements:
                raise RuntimeError('second re-merge failed')
            return first

        scene.ports.remerge_with = remerge_then_raise

        with pytest.raises(RuntimeError, match='second re-merge failed'):
            await dispatcher.dispatch(item)

        assert item.merge_result.merge_commit
        assert scene.ports.calls[-2:] == [
            ('remerge', 'vd-1'), ('notify_merger_of_dead', item.merge_result.merge_commit),
        ]
        assert 'reanchor_merger_on' not in scene.ports.names()

    async def test_a_train_reaches_dispatch_decided_and_is_never_restacked(
        self, scene: _Scene,
    ) -> None:
        """A train is merged, verified and landed inside the merger, so the
        dispatcher only passes its outcome through: beside a live verify with
        a restack answer waiting, it reads no anchor and re-merges nothing."""
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        train = _decided_train(await scene.merged_item())
        scene.ports.in_verify = True
        scene.ports.anchors = [_restack(_T1)]

        entry = await dispatcher.dispatch(train)

        assert isinstance(entry, InflightEntry)
        assert entry.passthrough_outcome is train.immediate_outcome
        assert scene.ports.calls == []

    async def test_a_dead_base_is_voided_even_when_main_could_not_be_read(
        self, scene: _Scene,
    ) -> None:
        """A cascade-parked follower's worktree may be gone, so a failed main
        read must not let a dead-based item launch."""
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = dataclasses.replace(await scene.merged_item(), speculative=True)
        scene.ports.dead_link = _DEAD_LINK
        scene.ports.main = ''
        scene.ports.remerged = scene.decided_item(item)

        entry = await dispatcher.dispatch(item)

        assert ('emit_dead_base_discard', _DEAD_LINK, VoidPoint.DISPATCH) in scene.ports.calls
        assert scene.ports.names().count('remerge') == 1
        assert isinstance(entry, InflightEntry) and entry.passthrough_outcome is not None
        assert scene.hosts.acquired == []

    async def test_a_dead_base_takes_precedence_over_restacking(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = dataclasses.replace(await scene.merged_item(), speculative=True)
        scene.ports.in_verify = True
        scene.ports.dead_link = _DEAD_LINK
        scene.ports.anchors = [_restack(_T1)]
        scene.ports.remerged = scene.decided_item(item)

        await dispatcher.dispatch(item)

        assert scene.ports.names().count('remerge') == 1
        assert ('record_item_commit_dead', DeadBaseSite.DISPATCH_VOID, False) in scene.ports.calls
        assert 'emit_stale_discard' not in scene.ports.names()


async def _speculative_conflict(scene: _Scene) -> DecidedItem:
    """A conflict the merger decided on a speculative base."""
    return dataclasses.replace(scene.decided_item(await scene.merged_item()), speculative=True)


def _in_turn(
    *results: SpeculativeItem | BaseException,
) -> Callable[[RemergeClaim], Awaitable[SpeculativeItem]]:
    """A re-merge that answers each call with the next of *results*, raising an exception."""
    remaining = iter(results)

    async def remerge(claim: RemergeClaim) -> SpeculativeItem:
        result = next(remaining)
        if isinstance(result, BaseException):
            raise result
        return result

    return remerge


_NOTHING_BUILT = {'record_item_commit_dead', 'reanchor_merger_on', 'notify_merger_of_dead'}
"""The calls a re-merge makes only for a build it discards, which a decided item never made."""


@pytest.mark.asyncio
class TestADecidedConflictOnADeadBase:
    """A conflict decided on a speculative base that died is re-merged at
    dispatch, not delivered (task 7250; mr-3b29506c, 7217 merged onto 7180's
    commit after 7180 failed; mr-3f2ae718, 7736 delivered 31 minutes after
    its base was recorded dead).

    INV-3 judges it by its base like a straggler, and its replacement is
    dispatched in its place. It built no commit, so nothing is recorded dead
    for it, no merger is re-pointed and the chain is not invalidated.
    """

    async def test_its_merged_replacement_is_rechecked_once_and_verifies_in_its_place(
        self, scene: _Scene,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await _speculative_conflict(scene)
        replacement = await scene.merged_item()
        scene.ports.dead_link = _DEAD_LINK
        scene.ports.remerged = replacement

        entry = await _launched(await dispatcher.dispatch(item))

        assert entry.item is replacement and entry.was_speculative
        assert _in_order(scene.ports.calls, [
            ('main_sha_or_empty', 'dispatch chain check'),
            ('dispatch_anchor', 'vd-1'),
            _INTO_REMERGE,
            ('cleanup_owned', None),
            ('emit_dead_base_discard', _DEAD_LINK, VoidPoint.DISPATCH),
            ('remerge', 'vd-1'),
            ('dispatch_anchor', 'vd-1'),
            _OUT_OF_REMERGE,
        ]), scene.ports.calls
        assert not _NOTHING_BUILT & set(scene.ports.names()), scene.ports.calls
        assert not dispatcher.chain_invalidated()

    async def test_a_decided_replacement_passes_through_with_its_own_outcome(
        self, scene: _Scene,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await _speculative_conflict(scene)
        replacement = dataclasses.replace(
            scene.decided_item(await scene.merged_item()),
            immediate_outcome=MergeOutcome(status='conflict', reason='decided on main'),
        )
        scene.ports.dead_link = scene.ports.replacement_dead_link = _DEAD_LINK
        scene.ports.remerged = replacement

        entry = await dispatcher.dispatch(item)

        assert isinstance(entry, InflightEntry) and entry.item is replacement
        assert entry.passthrough_outcome is replacement.immediate_outcome
        assert scene.hosts.acquired == []
        assert not _NOTHING_BUILT & set(scene.ports.names()), scene.ports.calls

    async def test_a_merged_replacement_with_no_free_host_parks_holding_the_replacement(
        self, scene: _Scene,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await _speculative_conflict(scene)
        replacement = await scene.merged_item()
        scene.ports.dead_link = _DEAD_LINK
        scene.ports.remerged = replacement
        scene.hosts.free = 0

        assert await dispatcher.dispatch(item) == NoHost(replacement)
        assert scene.hosts.acquired == []

    @pytest.mark.parametrize(
        ('speculative', 'outcome'),
        [
            (False, MergeOutcome(status='conflict', reason='decided on main')),
            (True, MergeOutcome(status='already_merged')),
        ],
        ids=['conflict-on-main', 'speculative-already-merged'],
    )
    async def test_an_item_that_does_not_rest_on_its_base_passes_through_unasked(
        self, scene: _Scene, speculative: bool, outcome: MergeOutcome,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = dataclasses.replace(
            scene.decided_item(await scene.merged_item()),
            speculative=speculative, immediate_outcome=outcome,
        )
        scene.ports.dead_link = _DEAD_LINK

        entry = await dispatcher.dispatch(item)

        assert isinstance(entry, InflightEntry) and entry.item is item
        assert entry.passthrough_outcome is outcome
        assert scene.ports.calls == []

    async def test_an_empty_ledger_passes_it_through_reading_no_main(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await _speculative_conflict(scene)

        entry = await dispatcher.dispatch(item)

        assert isinstance(entry, InflightEntry) and entry.item is item
        assert entry.passthrough_outcome is item.immediate_outcome
        assert scene.ports.calls == []

    @pytest.mark.parametrize('halt', ['operator', 'admission'])
    async def test_a_halt_requeues_it_instead_of_remerging(self, scene: _Scene, halt: str) -> None:
        """A halt holds new merges and verifies back, so the request is
        requeued, as a built item is, rather than re-merged or delivered."""
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await _speculative_conflict(scene)
        scene.ports.dead_link = _DEAD_LINK
        if halt == 'operator':
            scene.halt.operator_halt('test halt')
        else:
            scene.ports.admission_halted = True

        entry = await dispatcher.dispatch(item)

        assert isinstance(entry, InflightEntry)
        assert entry.status == InflightStatus.REQUEUED_PREDISPATCH
        assert scene.ports.calls == [
            ('main_sha_or_empty', 'dispatch chain check'),
            ('cleanup_owned', None),
            ('requeue_built_item', 'vd-1'),
        ]
        assert not item.request.result.done()

    async def test_a_conflict_replacement_whose_base_died_during_the_remerge_is_remerged(
        self, scene: _Scene,
    ) -> None:
        """A replacement's base can die while it is re-merged (task 12567), and
        INV-3 judges a conflict decided on it as it judges a built one."""
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await _speculative_conflict(scene)
        second = await scene.merged_item()
        scene.ports.dead_link = scene.ports.replacement_dead_link = _DEAD_LINK
        scene.ports.remerge_with = _in_turn(await _speculative_conflict(scene), second)

        entry = await _launched(await dispatcher.dispatch(item))

        assert entry.item is second and entry.was_speculative
        one_remerge = [
            ('cleanup_owned', None),
            ('emit_dead_base_discard', _DEAD_LINK, VoidPoint.DISPATCH),
            ('remerge', 'vd-1'),
        ]
        assert _in_order(
            scene.ports.calls, [_INTO_REMERGE, *one_remerge, *one_remerge, _OUT_OF_REMERGE],
        ), scene.ports.calls
        assert not _NOTHING_BUILT & set(scene.ports.names()), scene.ports.calls

    async def test_what_the_second_remerge_decides_is_final(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await _speculative_conflict(scene)
        second = await _speculative_conflict(scene)
        scene.ports.dead_link = scene.ports.replacement_dead_link = _DEAD_LINK
        scene.ports.remerge_with = _in_turn(await _speculative_conflict(scene), second)

        entry = await dispatcher.dispatch(item)

        assert isinstance(entry, InflightEntry) and entry.item is second
        assert entry.passthrough_outcome is second.immediate_outcome
        assert scene.ports.names().count('remerge') == 2

    async def test_a_built_items_conflict_replacement_on_a_dead_base_is_remerged(
        self, scene: _Scene,
    ) -> None:
        """Only the original build has a commit, so only it is recorded dead,
        and the merger moves from it straight to the second replacement."""
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = dataclasses.replace(await scene.merged_item(), speculative=True)
        second = await scene.merged_item()
        scene.ports.dead_link = scene.ports.replacement_dead_link = _DEAD_LINK
        scene.ports.remerge_with = _in_turn(await _speculative_conflict(scene), second)

        entry = await _launched(await dispatcher.dispatch(item))

        assert entry.item is second
        assert scene.ports.names().count('remerge') == 2
        assert scene.ports.names().count('record_item_commit_dead') == 1
        assert [(dead is item, new is second) for dead, new in scene.ports.reanchored] == [
            (True, True),
        ]

    async def test_a_conflict_replacements_remerge_raising_moves_the_merger_off_the_original_build(
        self, scene: _Scene,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = dataclasses.replace(await scene.merged_item(), speculative=True)
        scene.ports.dead_link = scene.ports.replacement_dead_link = _DEAD_LINK
        scene.ports.remerge_with = _in_turn(
            await _speculative_conflict(scene), RuntimeError('second re-merge failed'),
        )

        with pytest.raises(RuntimeError, match='second re-merge failed'):
            await dispatcher.dispatch(item)

        assert scene.ports.calls[-2:] == [
            ('remerge', 'vd-1'), ('notify_merger_of_dead', item.merge_result.merge_commit),
        ]

    async def test_a_remerge_that_raises_propagates(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await _speculative_conflict(scene)
        scene.ports.dead_link = _DEAD_LINK

        async def remerge_fails(claim: RemergeClaim) -> SpeculativeItem:
            raise RuntimeError('re-merge failed')

        scene.ports.remerge_with = remerge_fails

        with pytest.raises(RuntimeError, match='re-merge failed'):
            await dispatcher.dispatch(item)


@dataclasses.dataclass
class _Building:
    """A head dispatched through the dispatcher, its planned chain's build held
    at *build_gate*, and its tip verify held at *release_head*, so it stays
    the live tip."""

    dispatcher: VerifyDispatcher
    policy: _LivePolicy
    head: InflightEntry
    head_commit: str
    chain: ChainResult | None
    build_gate: asyncio.Event
    release_head: asyncio.Event

    @property
    def decided(self) -> asyncio.Future[None]:
        decided = self.head.successor_base_decided
        assert decided is not None, 'a planned dispatch carries a decision'
        return decided

    async def decide(self) -> None:
        self.build_gate.set()
        await wait_responsive(self.decided, label="the head's build decided")

    async def finish(self) -> None:
        self.build_gate.set()
        self.release_head.set()
        assert self.head.verify_task is not None
        await wait_responsive(self.head.verify_task, label="the head's verify finished")


async def _building(scene: _Scene, *, chained: bool) -> _Building:
    """Dispatch a head that plans a chain, and stop its build at the gate.

    The base decisions are the real policy's over a frontier holding the head.
    """
    release_head = asyncio.Event()
    dispatcher = scene.dispatcher(
        FakeVerifier(passes(), scripts={'head': hangs_until(release_head)}),
    )
    policy = scene.ports.policy = _LivePolicy()
    head_item = await scene.merged_item('head')
    head_commit = head_item.merge_result.merge_commit
    assert head_commit is not None
    scene.ports.main = head_item.base_sha
    chain = (await _one_link_chain(scene))[1] if chained else None
    scene.ports.placement = DeepPlacement(plan=_plan_for(head_item), depth_reason=None)
    build_gate = scene.ports.build_gate = asyncio.Event()
    head = await dispatcher.dispatch(head_item)
    assert isinstance(head, InflightEntry) and head.chain is None
    policy.frontier.append(head)
    scene.ports.placement = NO_DEEP_PLACEMENT
    scene.ports.in_verify = True
    return _Building(
        dispatcher, policy, head, head_commit, chain, build_gate, release_head,
    )


_SHAPES = ('dead_base', 'not_on_live_tip', 'contained', 'decided_conflict')
"""A successor beside the head: dead-based, main-based, built on the head's own
commit, or a conflict decided on a dead base (task 7250)."""

_REMERGE_WORK = (
    'remerge', 'emit_stale_discard', 'emit_dead_base_discard', 'record_item_commit_dead',
    'cleanup_owned', 'release_permit', 'reanchor_merger_on',
)


async def _successor(scene: _Scene, building: _Building, shape: str) -> SpeculativeItem:
    built = await scene.merged_item('succ')
    if shape in ('dead_base', 'decided_conflict'):
        scene.ports.dead_link = _DEAD_LINK
    if shape == 'decided_conflict':
        return dataclasses.replace(
            scene.decided_item(built), speculative=True, permit=building.policy.ledger.try_acquire(),
        )
    base = building.head_commit if shape == 'contained' else built.base_sha
    return dataclasses.replace(
        built, base_sha=base, speculative=True, permit=building.policy.ledger.try_acquire(),
    )


def _remerge_onto_the_claim(scene: _Scene, successor: SpeculativeItem) -> list[RemergeClaim]:
    """Re-merge *successor* onto whatever its claim anchors on; the claims made."""
    claims: list[RemergeClaim] = []

    async def remerge(claim: RemergeClaim) -> SpeculativeItem:
        claims.append(claim)
        assert claim.anchor.tip is not None
        built = await scene.merged_item('succ-remerged')
        return dataclasses.replace(
            built, request=successor.request, base_sha=claim.anchor.tip, speculative=True,
            permit=claim.permit, remerge_base=claim.anchor,
        )

    scene.ports.remerge_with = remerge
    return claims


@pytest.mark.asyncio
class TestADispatchBesideAnUndecidedChainIsParked:
    """Task 12569: while the live tip's owner is still building its planned
    chain, its successor base is provisional, so a dispatch anchored on it is
    parked with its permit, holding no lease and re-merging nothing, and is
    re-dispatched onto what the build decided.

    The head is dispatched through the same dispatcher, its chain arriving
    through the real planned build, and the base decisions are the real
    policy's over a frontier holding the head.
    """

    async def test_a_planned_dispatch_is_undecided_until_its_build_publishes(
        self, scene: _Scene,
    ) -> None:
        building = await _building(scene, chained=True)

        assert not building.decided.done()
        await building.decide()

        assert building.head.chain is building.chain
        assert building.head.tree is not None
        await building.finish()

    async def test_a_verify_cancelled_mid_build_decides_its_successor_base(
        self, scene: _Scene,
    ) -> None:
        building = await _building(scene, chained=True)
        assert building.head.verify_task is not None

        building.head.verify_task.cancel()

        await wait_responsive(building.decided, label='the cancelled verify decided')
        assert building.head.chain is None

    @pytest.mark.parametrize('shape', _SHAPES)
    async def test_a_dispatch_beside_an_undecided_build_parks_holding_its_permit(
        self, scene: _Scene, shape: str,
    ) -> None:
        building = await _building(scene, chained=True)
        successor = await _successor(scene, building, shape)
        leases = list(scene.hosts.acquired)
        seen = len(scene.ports.calls)

        parked = await building.dispatcher.dispatch(successor)

        assert isinstance(parked, AnchorPending) and parked.item is successor
        assert scene.hosts.acquired == leases
        made = scene.ports.names()[seen:]
        assert not set(_REMERGE_WORK) & set(made), made
        assert successor.permit in building.policy.ledger.live
        await building.finish()

    @pytest.mark.parametrize('shape', ['contained', 'decided_conflict'])
    async def test_only_the_first_park_behind_a_build_logs_at_info(
        self, scene: _Scene, caplog: pytest.LogCaptureFixture, shape: str,
    ) -> None:
        building = await _building(scene, chained=True)
        successor = await _successor(scene, building, shape)
        park_args = (successor.request.task_id, building.head_commit)

        with caplog.at_level(logging.DEBUG, logger='orchestrator.merge_lane'):
            for _ in range(3):
                assert isinstance(await building.dispatcher.dispatch(successor), AnchorPending)

        levels = [record.levelno for record in caplog.records if record.args == park_args]
        assert levels == [logging.INFO, logging.DEBUG, logging.DEBUG]
        await building.finish()

    @pytest.mark.parametrize('shape', _SHAPES)
    async def test_once_the_build_decides_the_parked_item_verifies_on_the_chain_tip(
        self, scene: _Scene, shape: str,
    ) -> None:
        building = await _building(scene, chained=True)
        assert building.chain is not None
        successor = await _successor(scene, building, shape)
        assert isinstance(await building.dispatcher.dispatch(successor), AnchorPending)
        await building.decide()
        claims = _remerge_onto_the_claim(scene, successor)

        entry = await _launched(await building.dispatcher.dispatch(successor))

        assert [claim.anchor.tip for claim in claims] == [building.chain.tip]
        assert scene.ports.names().count('remerge') == 1
        assert isinstance(entry.item, RealMergeItem)
        assert entry.item.base_sha == building.chain.tip
        assert entry.item.permit is successor.permit
        await building.finish()

    async def test_after_a_degraded_build_an_item_on_the_own_commit_launches_as_built(
        self, scene: _Scene,
    ) -> None:
        building = await _building(scene, chained=False)
        successor = await _successor(scene, building, 'contained')
        assert isinstance(await building.dispatcher.dispatch(successor), AnchorPending)
        await building.decide()

        entry = await _launched(await building.dispatcher.dispatch(successor))

        assert building.head.chain is None
        assert entry.item is successor
        assert 'remerge' not in scene.ports.names()
        await building.finish()


@contextlib.contextmanager
def _dispatch_facts(
    dispatcher: VerifyDispatcher,
) -> Iterator[list[MergeVerifyDispatchFacts | None]]:
    """The dispatch facts each launched verify carries, read at the in-flight
    verify call: what verify_runner writes onto the merge_verify row."""
    recorded: list[MergeVerifyDispatchFacts | None] = []
    real = dispatcher.run_inflight_verify

    async def recording(
        *args: Any, dispatch_facts: MergeVerifyDispatchFacts | None = None, **kwargs: Any,
    ) -> InflightVerifyResult:
        recorded.append(dispatch_facts)
        return await real(*args, dispatch_facts=dispatch_facts, **kwargs)

    with mock.patch.object(dispatcher, 'run_inflight_verify', recording):
        yield recorded


@contextlib.contextmanager
def _anchor_reasons(dispatcher: VerifyDispatcher) -> Iterator[list[object]]:
    """The anchor reason each launched verify's dispatch facts carry."""
    reasons: list[object] = []
    with _dispatch_facts(dispatcher) as recorded:
        yield reasons
    reasons.extend(getattr(facts, 'anchor_reason', None) for facts in recorded)


@pytest.mark.asyncio
class TestAnchorReasonOnTheVerify:
    """Every merge_verify row names the base decision its dispatch ran under:
    a re-merged item's replacement carries its claim's reason, and an item
    launched as built carries the policy's answer."""

    async def test_a_restacked_item_carries_its_replacements_reason(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        scene.ports.in_verify = True
        scene.ports.anchors = [_restack(_T1)]
        scene.ports.remerged = dataclasses.replace(
            await scene.merged_item(), remerge_base=RemergeBase(_T1, RemergeReason.LIVE_TIP),
        )

        with _anchor_reasons(dispatcher) as reasons:
            await _launched(await dispatcher.dispatch(item))

        assert reasons == [RemergeReason.LIVE_TIP]

    async def test_a_contained_item_carries_live_tip(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        scene.ports.in_verify = True
        scene.ports.anchors = [_contained(_T1)]

        with _anchor_reasons(dispatcher) as reasons:
            await _launched(await dispatcher.dispatch(await scene.merged_item()))

        assert reasons == [RemergeReason.LIVE_TIP]

    async def test_an_item_with_no_permit_carries_no_permit(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        scene.ports.in_verify = True
        scene.ports.anchors = [DispatchAnchor(RemergeBase(None, RemergeReason.NO_PERMIT), restack=False)]

        with _anchor_reasons(dispatcher) as reasons:
            await _launched(await dispatcher.dispatch(await scene.merged_item()))

        assert reasons == [RemergeReason.NO_PERMIT]

    async def test_a_dead_base_remerge_carries_its_claims_reason(self, scene: _Scene) -> None:
        """The replacement is stamped with the anchor its claim decided
        (worker.py::SpeculativeMergeWorker._remerge), which here differs from
        the policy's no_tip answer."""
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = dataclasses.replace(await scene.merged_item(), speculative=True)
        scene.ports.dead_link = _DEAD_LINK
        scene.ports.remerged = dataclasses.replace(
            await scene.merged_item(), remerge_base=RemergeBase(None, RemergeReason.TIP_VACATED),
        )

        with _anchor_reasons(dispatcher) as reasons:
            await _launched(await dispatcher.dispatch(item))

        assert reasons == [RemergeReason.TIP_VACATED]

    async def test_no_verify_in_flight_carries_no_tip(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        scene.ports.main = item.base_sha

        with _anchor_reasons(dispatcher) as reasons:
            await _launched(await dispatcher.dispatch(item))

        assert reasons == [RemergeReason.NO_TIP]


async def _git(repo: Path, *args: str) -> str:
    proc = await asyncio.create_subprocess_exec(
        'git', *args, cwd=repo,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    out, err = await proc.communicate()
    assert proc.returncode == 0, err.decode()
    return out.decode().strip()


def _owner_of(item: RealMergeItem, tip: str | None) -> tested_tree.TreeMember:
    merge_commit = item.merge_result.merge_commit
    assert merge_commit is not None
    return tested_tree.TreeMember(
        request_id=item.request.request_id,
        task_id=item.request.task_id,
        merge_commit=merge_commit,
        tip=tip,
        own=True,
    )


async def _tree_of(dispatcher: VerifyDispatcher, item: RealMergeItem) -> tested_tree.TestedTree:
    entry = await _launched(await dispatcher.dispatch(item))
    assert entry.tree is not None
    return entry.tree


@pytest.mark.asyncio
class TestTheTestedTree:
    """PRD plans/merge-pool-batches-prd.md §6.1 and §7 row 2, at dispatch."""

    async def _with_branch_tip(self, item: RealMergeItem) -> RealMergeItem:
        tip = await _git(item.request.worktree, 'rev-parse', 'HEAD')
        return dataclasses.replace(item, merged_branch_tip=tip)

    async def test_a_base_on_mains_tip_is_its_own_root(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await self._with_branch_tip(await scene.merged_item())
        scene.ports.main = item.base_sha

        tree = await _tree_of(dispatcher, item)

        assert tree.base_commit == tree.root_commit == item.base_sha
        assert tree.members == (_owner_of(item, item.merged_branch_tip),)

    async def test_a_landed_commit_behind_mains_tip_is_its_own_root(
        self, scene: _Scene,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await self._with_branch_tip(await scene.merged_item())
        old_main = item.base_sha
        advanced = await _external_main_bump(scene.config.project_root)
        assert await scene.git_ops.get_main_sha() == advanced
        scene.ports.in_verify = True

        tree = await _tree_of(dispatcher, item)

        assert tree.base_commit == tree.root_commit == old_main
        assert tree.members == (_owner_of(item, item.merged_branch_tip),)

    async def test_a_base_on_an_in_flight_owner_is_built_on_that_owner_alone(
        self, scene: _Scene,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        main = await scene.git_ops.get_main_sha()
        ahead = await scene.merged_item('ahead')
        ahead_owner = _owner_of(ahead, 't' * 40)
        link = tested_tree.TreeMember(
            request_id='r-link', task_id='link', merge_commit='l' * 40, tip='k' * 40, own=True,
        )
        scene.ports.live_trees = (
            tested_tree.TestedTree(base_commit=main, root_commit=main, members=(ahead_owner, link)),
        )
        item = dataclasses.replace(
            await scene.merged_item(), base_sha=ahead_owner.merge_commit, speculative=True,
        )

        tree = await _tree_of(dispatcher, item)

        assert tree.base_commit == ahead_owner.merge_commit
        assert tree.root_commit == main
        assert tree.members == (ahead_owner.as_built_on(), _owner_of(item, None))

    async def test_a_base_no_live_entry_owns_has_no_root(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        ahead = await scene.merged_item('ahead')
        ahead_commit = ahead.merge_result.merge_commit
        assert ahead_commit is not None
        item = dataclasses.replace(
            await scene.merged_item(), base_sha=ahead_commit, speculative=True,
        )

        tree = await _tree_of(dispatcher, item)

        assert tree.base_commit == ahead_commit
        assert tree.root_commit is None
        assert tree.members == (_owner_of(item, None),)

    async def test_a_rebased_head_owner_has_no_tip(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = dataclasses.replace(
            await self._with_branch_tip(await scene.merged_item()), gate_rebase_of='x' * 40,
        )
        scene.ports.main = item.base_sha

        tree = await _tree_of(dispatcher, item)

        assert tree.members == (_owner_of(item, None),)

    async def test_the_tree_is_published_once(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        scene.ports.main = item.base_sha
        entry = await _launched(await dispatcher.dispatch(item))
        assert entry.tree is not None

        with pytest.raises(tested_tree.TestedTreeViolation):
            InflightEntrySlot(entry=entry).publish_tree(entry.tree)

    async def test_a_tree_that_cannot_be_recorded_leaves_none_and_the_verify_still_runs(
        self, scene: _Scene, caplog: pytest.LogCaptureFixture,
    ) -> None:
        verifier = FakeVerifier(passes())
        dispatcher = scene.dispatcher(verifier)
        item = await scene.merged_item()
        scene.ports.main = item.base_sha
        scene.ports.live_trees_error = RuntimeError('frontier unreadable')

        with caplog.at_level(logging.ERROR, logger='orchestrator.merge_lane'):
            entry = await _launched(await dispatcher.dispatch(item))

        assert entry.tree is None
        assert entry.verify_task is not None
        assert entry.verify_task.result().outcome is None
        assert verifier.verified == ['vd-1']
        [record] = [r for r in caplog.records if 'tested tree not recorded' in r.getMessage()]
        assert record.exc_info is not None
        assert str(record.exc_info[1]) == 'frontier unreadable'

    async def test_a_failed_main_containment_read_is_logged_and_leaves_no_root(
        self, scene: _Scene, caplog: pytest.LogCaptureFixture,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        unknown = 'e' * 40
        item = dataclasses.replace(await scene.merged_item(), base_sha=unknown, speculative=True)

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            tree = await _tree_of(dispatcher, item)

        assert tree.base_commit == unknown
        assert tree.root_commit is None
        assert tree.members == (_owner_of(item, None),)
        [record] = [r for r in caplog.records if 'main containment' in r.getMessage()]
        assert record.levelno == logging.WARNING
        assert unknown in record.getMessage()
        assert record.exc_info is not None
        assert isinstance(record.exc_info[1], GitReadFailed)
        assert record.exc_info[1].stderr


@pytest.mark.asyncio
class TestTheBaseRelationOnTheVerify:
    """The merge_verify row's base_relation reads the dispatch's own
    landedness: a landed older main and an unlanded off-frontier commit are
    told apart (task 9482)."""

    async def _relation_of(self, dispatcher: VerifyDispatcher, item: RealMergeItem) -> object:
        with _dispatch_facts(dispatcher) as recorded:
            await _launched(await dispatcher.dispatch(item))
        [facts] = recorded
        assert facts is not None
        return facts.base_relation

    async def test_a_base_on_mains_tip_is_main(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        scene.ports.main = item.base_sha

        assert await self._relation_of(dispatcher, item) is BaseRelation.MAIN

    async def test_a_landed_base_behind_mains_tip_is_older_main(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        await _external_main_bump(scene.config.project_root)
        scene.ports.in_verify = True

        assert await self._relation_of(dispatcher, item) is BaseRelation.OLDER_MAIN

    async def test_an_unlanded_base_off_the_frontier_is_unlanded(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        merged = await scene.merged_item()
        unlanded = await unlanded_commit(scene.config.project_root, merged.base_sha)
        item = dataclasses.replace(merged, base_sha=unlanded, speculative=True)

        assert await self._relation_of(dispatcher, item) is BaseRelation.UNLANDED


@pytest.mark.asyncio
class TestTheDetectorReadsTheDispatchsLandedness:
    """The §5.3 detector is handed the dispatch's own landedness, read
    against the main it read (task 9482)."""

    async def test_an_older_main_base_is_handed_as_landed(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        advanced = await _external_main_bump(scene.config.project_root)
        scene.ports.in_verify = True

        await _launched(await dispatcher.dispatch(item))

        assert scene.ports.detector_calls == [('vd-1', advanced, True)]

    async def test_an_unlanded_commit_is_handed_as_not_landed(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        merged = await scene.merged_item()
        unlanded = await unlanded_commit(scene.config.project_root, merged.base_sha)
        item = dataclasses.replace(merged, base_sha=unlanded, speculative=True)

        await _launched(await dispatcher.dispatch(item))

        assert scene.ports.detector_calls == [('vd-1', merged.base_sha, False)]

    async def test_a_failed_main_read_skips_the_detector(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = dataclasses.replace(await scene.merged_item(), speculative=True)

        with mock.patch.object(
            scene.git_ops, 'get_main_sha', side_effect=RuntimeError('main unreadable'),
        ):
            entry = await _launched(await dispatcher.dispatch(item))

        assert scene.ports.detector_calls == []
        assert entry.verify_task is not None


def _plan_for(item: RealMergeItem) -> ChainPlan:
    """A one-link plan from *item*, its link a request queued behind it."""
    merge_commit = item.merge_result.merge_commit
    assert merge_commit is not None
    link = dataclasses.replace(
        item.request, task_id='link', request_id='mr-link',
        result=asyncio.get_running_loop().create_future(),
    )
    return ChainPlan(links=(link,), base=merge_commit, verify_is_local=True)


def _decisions(ports: _Ports) -> list[tuple[Any, ...]]:
    return [call[1:] for call in ports.calls if call[0] == 'decide_successor_base']


async def _one_link_chain(scene: _Scene) -> tuple[RealMergeItem, ChainResult]:
    """A merged link and the one-link chain onto it, which the fake build returns."""
    link = await scene.merged_item('link')
    link_commit = link.merge_result.merge_commit
    assert link_commit is not None
    chain = ChainResult(
        links=[('link', link_commit)], tip=link_commit, lane=link.merge_wt,
        link_request_ids=(link.request.request_id,), link_tips=('k' * 40,),
    )
    scene.ports.built = chain
    return link, chain


def _port_calls_at_verify(
    dispatcher: VerifyDispatcher, ports: _Ports, monkeypatch: pytest.MonkeyPatch,
) -> list[list[str]]:
    """The port calls already made as each post_merge_verify call is entered."""
    seen: list[list[str]] = []
    real = dispatcher.post_merge_verify

    def noting(*args: Any, **per_call: Any) -> Any:
        seen.append(ports.names())
        return real(*args, **per_call)

    monkeypatch.setattr(dispatcher, 'post_merge_verify', noting)
    return seen


@pytest.mark.asyncio
class TestAPlannedChainBuildsInTheVerifyTask:
    """Task 7824: a dispatch that plans a chain returns at once, and its verify task builds it."""

    async def test_dispatch_returns_before_a_planned_chain_is_built(
        self, scene: _Scene, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        calls = _recorded_per_call(dispatcher, monkeypatch)
        item = await scene.merged_item()
        scene.ports.main = item.base_sha
        plan = _plan_for(item)
        scene.ports.placement = DeepPlacement(plan=plan, depth_reason=None)
        gate = scene.ports.build_gate = asyncio.Event()

        entry = await wait_responsive(dispatcher.dispatch(item), label='the dispatch returned')

        assert isinstance(entry, InflightEntry)
        assert entry.chain_plan is plan
        assert entry.chain is None and entry.tree is None
        assert entry.verify_task is not None and not entry.verify_task.done()
        gate.set()
        await _launched(entry)
        assert entry.verify_task.result().outcome is None
        assert [call['merge_sha'] for call in calls] == [item.merge_result.merge_commit]
        names = scene.ports.names()
        assert names.index('build_planned_chain') < names.index('decide_successor_base')
        assert entry.tree is not None
        assert entry.tree.members == (_owner_of(item, item.merged_branch_tip),)

    async def test_a_built_chain_and_its_tree_are_published_before_the_tip_verify(
        self, scene: _Scene, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        calls = _recorded_per_call(dispatcher, monkeypatch)
        at_verify = _port_calls_at_verify(dispatcher, scene.ports, monkeypatch)
        item = await scene.merged_item()
        link, chain = await _one_link_chain(scene)
        link_commit = chain.tip
        scene.ports.main = item.base_sha
        scene.ports.placement = DeepPlacement(plan=_plan_for(item), depth_reason=None)
        assert link.merge_wt is not None and link.merge_wt.exists()

        entry = await _launched(
            await wait_responsive(dispatcher.dispatch(item), label='the dispatch returned'),
        )

        link_member = tested_tree.TreeMember(
            request_id=link.request.request_id, task_id='link',
            merge_commit=link_commit, tip='k' * 40, own=True,
        )
        [names_at_verify] = at_verify
        assert 'decide_successor_base' in names_at_verify, 'decided before the tip verify'
        [(decided_chain, decided_tree)] = _decisions(scene.ports)
        assert decided_chain is chain
        assert decided_tree is not None
        assert decided_tree.members == (_owner_of(item, item.merged_branch_tip), link_member)
        assert decided_tree.verified_commit == link_commit
        assert entry.chain is chain and entry.tree is decided_tree
        assert [(call['merge_sha'], call['chain_items']) for call in calls] == [(link_commit, 2)]
        assert not link.merge_wt.exists(), 'the verify gave the cold chain lane back'

    async def test_a_green_tip_hands_its_verdict_to_the_head_and_the_links(
        self, scene: _Scene,
    ) -> None:
        """Task 7810: the adopting exit derives the vouch once, from the run's own
        request, verified commit and host, and hands the same object to both."""
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        _, chain = await _one_link_chain(scene)
        scene.ports.main = item.base_sha
        scene.ports.placement = DeepPlacement(plan=_plan_for(item), depth_reason=None)

        entry = await _launched(await dispatcher.dispatch(item))

        expected = VouchingVerdict(
            request_id=item.request.request_id, merge_sha=chain.tip, host='local',
        )
        [adopt] = [call for call in scene.ports.calls if call[0] == 'adopt']
        assert adopt == ('adopt', item.request.task_id, expected, None)
        assert entry.verify_task is not None
        assert entry.verify_task.result().tip_vouch is adopt[2]

    async def test_a_green_tip_hands_its_type_gate_coverage_beside_its_verdict(
        self, scene: _Scene,
    ) -> None:
        """Task 10998: a tip whose type gate reported its tree hands that coverage,
        on the tip commit, to the adoption and returns the same object."""
        dispatcher = scene.dispatcher(TreeReportingVerifier(passes()))
        item = await scene.merged_item()
        _, chain = await _one_link_chain(scene)
        scene.ports.main = item.base_sha
        scene.ports.placement = DeepPlacement(plan=_plan_for(item), depth_reason=None)

        entry = await _launched(await dispatcher.dispatch(item))

        tip_tree = await tree_objects.tree_of(scene.git_ops.project_root, chain.tip)
        [adopt] = [call for call in scene.ports.calls if call[0] == 'adopt']
        assert adopt[3] == TypecheckCoverage(gate_commit=chain.tip, gate_tree=tip_tree)
        assert entry.verify_task is not None
        assert entry.verify_task.result().typecheck_coverage is adopt[3]

    async def test_a_red_tip_hands_no_verdict(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(fails(category='test_failure', summary='red tip')))
        item = await scene.merged_item()
        await _one_link_chain(scene)
        scene.ports.main = item.base_sha
        scene.ports.placement = DeepPlacement(plan=_plan_for(item), depth_reason=None)

        entry = await _launched(await dispatcher.dispatch(item))

        assert 'adopt' not in scene.ports.names()
        assert entry.verify_task is not None
        assert entry.verify_task.result().status == InflightStatus.REQUEUED
        assert entry.verify_task.result().tip_vouch is None
        assert entry.verify_task.result().typecheck_coverage is None

    async def test_the_chain_is_published_once(self, scene: _Scene) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        item = await scene.merged_item()
        _, chain = await _one_link_chain(scene)
        scene.ports.main = item.base_sha
        scene.ports.placement = DeepPlacement(plan=_plan_for(item), depth_reason=None)
        entry = await _launched(await dispatcher.dispatch(item))
        assert entry.chain is chain
        refused = ChainResult(links=[], tip='r' * 40)

        with pytest.raises(ValueError, match='published once') as raised:
            InflightEntrySlot(entry=entry).publish_chain(refused)

        for named in (item.request.task_id, chain.tip, refused.tip):
            assert repr(named) in str(raised.value)
        assert entry.chain is chain

    async def test_a_chain_plan_needs_a_link_and_a_base(self, scene: _Scene) -> None:
        link = (await scene.merged_item('link')).request

        with pytest.raises(ValueError, match='at least one link and a base'):
            ChainPlan(links=(), base='b' * 40, verify_is_local=True)
        with pytest.raises(ValueError, match='at least one link and a base'):
            ChainPlan(links=(link,), base='', verify_is_local=True)
        assert ChainPlan(links=(link,), base='b' * 40, verify_is_local=True).depth == 2

    async def test_a_planned_entrys_tree_base_is_resolved_at_dispatch(
        self, scene: _Scene,
    ) -> None:
        dispatcher = scene.dispatcher(FakeVerifier(passes()))
        main = await scene.git_ops.get_main_sha()
        ahead = await scene.merged_item('ahead')
        ahead_owner = _owner_of(ahead, 't' * 40)
        scene.ports.live_trees = (
            tested_tree.TestedTree(base_commit=main, root_commit=main, members=(ahead_owner,)),
        )
        item = dataclasses.replace(
            await scene.merged_item(), base_sha=ahead_owner.merge_commit, speculative=True,
        )
        scene.ports.placement = DeepPlacement(plan=_plan_for(item), depth_reason=None)
        gate = scene.ports.build_gate = asyncio.Event()

        entry = await wait_responsive(dispatcher.dispatch(item), label='the dispatch returned')
        assert isinstance(entry, InflightEntry)
        scene.ports.live_trees = ()
        gate.set()
        await _launched(entry)

        assert entry.tree is not None
        assert (entry.tree.base_commit, entry.tree.root_commit) == (ahead_owner.merge_commit, main)
        assert entry.tree.members == (ahead_owner.as_built_on(), _owner_of(item, None))

    async def test_an_inflight_verify_call_takes_a_chain_or_a_planned_build_not_both(
        self, scene: _Scene,
    ) -> None:
        item = await scene.merged_item()
        merge_commit = item.merge_result.merge_commit
        assert merge_commit is not None

        with pytest.raises(ValueError) as refused:
            InflightVerifyCall(
                item=item, lease=_local_lease(),
                chain=ChainResult(links=[], tip=merge_commit),
                planned_build=PlannedChainBuild(_plan_for(item), lambda chain: None),
            )

        assert 'chain' in str(refused.value) and 'planned_build' in str(refused.value)


_HOMES = {
    'orchestrator.merge_lane.verify_dispatch': ('VerifyDispatcher', 'GATE_INLINE_VERIFY_FACTS'),
    'orchestrator.merge_lane.inflight_verify': (
        'InflightVerifyRun', 'InflightVerifyCall', 'InflightVerifyCounters',
        'resolve_dispatch_time_merge_base',
    ),
    'orchestrator.merge_lane.dispatch_ports': (
        'DispatchCustody', 'VerifyFrontier', 'ChainPlanning', 'SpeculationPermits',
        'DispatchRemerge', 'MainTip', 'DeadBases', 'MergerAnchor', 'DispatchWorktrees',
        'LeaseContention', 'LaneVerifyContext', 'VerifyRetryBudgets',
    ),
}
_GONE_FROM_WORKER_MODULE = (
    'resolve_dispatch_time_merge_base', '_slot_cancel', '_GATE_HISTORY_LEG_FACTS',
)
_GONE_FROM_WORKER_CLASS = (
    '_run_inflight_verify', '_lane_post_merge_verify', '_run_gate_history_leg',
    '_dispatch_item', '_launch_verify', '_remerge_at_dispatch', '_discard_unlaunched_replacement',
    'VERIFY_ABANDON_POLL_SECS', 'INFLIGHT_VERIFY_PROGRESS_BUDGET_SECS',
    'INFLIGHT_VERIFY_PROGRESS_PROBE_SECS', 'ORPHAN_REAP_TIMEOUT_SECS',
    'MAX_INFLIGHT_DEAD_VERIFY_ABORTS', 'MAX_CONTENDED_LEASE_DEFER_SECS',
    'CONTENDED_LEASE_REQUEUE_WARN_STREAK', 'CONTENDED_LEASE_DEFER_MIN_PERIOD_SECS',
)


@pytest.mark.parametrize(
    ('module', 'name'), [(m, n) for m, names in _HOMES.items() for n in names],
)
def test_each_verify_dispatch_name_lives_in_its_concern_module(module: str, name: str) -> None:
    assert hasattr(importlib.import_module(module), name)


@pytest.mark.parametrize('name', _GONE_FROM_WORKER_MODULE)
def test_the_worker_module_no_longer_defines_the_moved_name(name: str) -> None:
    assert not hasattr(importlib.import_module('orchestrator.merge_lane.worker'), name)


@pytest.mark.parametrize('name', _GONE_FROM_WORKER_CLASS)
def test_the_worker_no_longer_defines_the_moved_member(name: str) -> None:
    worker = importlib.import_module('orchestrator.merge_lane.worker')
    assert not hasattr(worker.SpeculativeMergeWorker, name)
