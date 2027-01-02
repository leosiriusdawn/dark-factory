"""What a verify dispatched beside another in-flight verify is built on (task 11002).

Live merger and verifier loops over a real tmp git repo, two hosts: head A
verifies on the remote 'head-host', held there, while the request under test
verifies on 'local'. Containment is read by git ancestry in the worktree the
local verify was handed, independently of the lane's own containment
predicate. Every other observation is public: request futures,
``snapshot()``, the recorded events and escalations.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import dataclasses
from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import seed_repo
from _lane_scene_reads import landed_task_files, parked_behind_a_build
from _merge_deep_scene import _external_main_bump
from _merge_lane_fakes import (
    FakeRemoteRunner,
    FakeVerifier,
    LaneRun,
    RecordingEscalations,
    VerifyScript,
    branch_merge_request,
    delegates_to,
    fails,
    hangs_until,
    healthy_verify_clock,
    lane_scene_config,
    lane_state,
    make_lane,
    passes,
    raises,
    running_lane,
    slot_states,
)
from _merge_worker_drive import make_merge_request
from _orch_helpers import MERGE_GATE_BARRIER_TIMEOUT, wait_responsive
from _spec_lane_scene import until
from _stacked_repo import rev_parse

from orchestrator.config import GitConfig, MergeDeepConfig, OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps, MergeResult, MergeVerifyLeaseHeld
from orchestrator.merge_lane import MergeLane, MergeRequest
from orchestrator.merge_lane.verify_base_detector import VERIFY_BASE_DIVERGENCE_SENTINEL
from orchestrator.verify import VerifyResult

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', worktree_dir='.worktrees',
    push_after_advance=False,
)
_HEAD_HOST = 'head-host'
_GREEN = passes().result
_BUILT_AWAITING_A_HOST = frozenset({'awaiting_verify', 'awaiting_host'})


class _RecordingEvents(EventStore):
    """An event store that also keeps every row it writes, in order."""

    def __init__(self, db_path: Path, run_id: str) -> None:
        super().__init__(db_path, run_id)
        self.rows: list[tuple[EventType, dict[str, Any]]] = []
        self._awaited: dict[tuple[EventType, str | None], asyncio.Event] = {}

    @staticmethod
    def _row_task(fields: Mapping[str, Any]) -> str | None:
        return fields.get('task_id')

    def emit(self, event_type: EventType, **fields: Any) -> int | None:
        self.rows.append((event_type, fields))
        awaited = self._awaited.get((event_type, self._row_task(fields)))
        if awaited is not None:
            awaited.set()
        return super().emit(event_type, **fields)

    def recorded(self, event_type: EventType, task_id: str) -> asyncio.Event:
        """Set once a row of *event_type* for *task_id* is written; at once if one is."""
        event = self._awaited.setdefault((event_type, task_id), asyncio.Event())
        if self.of(event_type, task_id):
            event.set()
        return event

    def of(self, event_type: EventType, task_id: str) -> list[dict[str, Any]]:
        return [
            fields for kind, fields in self.rows
            if kind is event_type and self._row_task(fields) == task_id
        ]


class _ScriptsPerTask(FakeVerifier):
    """A local verifier that plays each task's scripts in order, then passes."""

    def __init__(self, per_task: Mapping[str, Iterable[VerifyScript]]) -> None:
        super().__init__()
        self.per_task = {task: collections.deque(scripts) for task, scripts in per_task.items()}

    def next_script(self, task_id: str | None) -> VerifyScript:
        queued = self.per_task.get(task_id or '')
        if queued:
            return queued.popleft()
        return super().next_script(task_id)


class _ScriptedHeadHost(FakeRemoteRunner):
    """The remote 'head-host': each verify plays the next of *scripts*, and
    once they run out a verify holds until *release* and passes, as
    FakeRemoteRunner's does."""

    def __init__(
        self, release: asyncio.Event, entered: asyncio.Event, scripts: Iterable[VerifyScript],
    ) -> None:
        super().__init__(_HEAD_HOST, release=release, entered=entered)
        self.scripts = collections.deque(scripts)

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> VerifyResult:
        if not self.scripts:
            return await super().run_merge_verify(merge_sha, spec)
        script = self.scripts.popleft()
        self.calls.append(merge_sha)
        self.live = True
        try:
            if script.entered is not None:
                script.entered.set()
            if script.release is not None:
                await script.release.wait()
            return script.result
        finally:
            self.live = False


class _MergeCountingGitOps(GitOps):
    """A real GitOps that counts the lane's merges per branch, and can hold the
    next chain-build merge."""

    def __init__(self, config: GitConfig, project_root: Path) -> None:
        super().__init__(config, project_root)
        self.merges: collections.Counter[str] = collections.Counter()
        self.chain_merge_gate: tuple[asyncio.Event, asyncio.Event] | None = None

    def hold_next_chain_merge(self, entered: asyncio.Event, release: asyncio.Event) -> None:
        """Hold the next ``merge_branch_into_worktree`` call, which only a chain
        build makes, setting *entered* and waiting for *release*."""
        self.chain_merge_gate = (entered, release)

    async def merge_branch_into_worktree(self, worktree: Path, branch: str) -> MergeResult:
        gate, self.chain_merge_gate = self.chain_merge_gate, None
        if gate is not None:
            entered, release = gate
            entered.set()
            await release.wait()
        return await super().merge_branch_into_worktree(worktree, branch)

    async def merge_to_main(
        self, worktree: Path, branch: str, base_sha: str | None = None,
    ) -> MergeResult:
        self.merges[branch] += 1
        return await super().merge_to_main(worktree, branch, base_sha)

    def merges_since(self, before: Mapping[str, int]) -> dict[str, int]:
        return {
            branch: count - before.get(branch, 0)
            for branch, count in self.merges.items() if count > before.get(branch, 0)
        }


@dataclasses.dataclass(frozen=True)
class _Scene:
    git_ops: _MergeCountingGitOps
    config: OrchestratorConfig
    events: _RecordingEvents
    escalations: RecordingEscalations

    @property
    def repo(self) -> Path:
        return self.git_ops.project_root

    async def request(self, task_id: str, *, filename: str | None = None) -> MergeRequest:
        return await branch_merge_request(
            self.git_ops, self.config, task_id, filename=filename or f'{task_id}.txt',
        )

    async def empty_request(self, task_id: str) -> MergeRequest:
        """A request whose branch carries no work, so it is found already merged."""
        worktree = (await self.git_ops.create_worktree(task_id)).path
        return make_merge_request(
            task_id, f'{self.config.git.branch_prefix}{task_id}', worktree, self.config,
        )


def _scene(tmp_path: Path, *, merge_deep: MergeDeepConfig | None = None) -> _Scene:
    deep = MergeDeepConfig(chain_cap=0) if merge_deep is None else merge_deep
    repo = seed_repo(tmp_path / 'repo')
    config = lane_scene_config(
        repo, _GIT, verify_host_policy='prefer_remote', verify_cross_check_remote_green=False,
        merge_deep=deep, verify_cold_preprovision_command='',
    )
    assert config.merge_deep.model_dump() == deep.model_dump(), (
        f'the operational yaml changed deep chains in the scene: {config.merge_deep!r}'
    )
    return _Scene(
        git_ops=_MergeCountingGitOps(_GIT, repo),
        config=config,
        events=_RecordingEvents(tmp_path / 'events.db', 'stacked-dispatch'),
        escalations=RecordingEscalations(),
    )


async def _contains(git_ops: GitOps, worktree: Path, commit: str) -> bool:
    """Whether *worktree*'s HEAD has *commit* in its ancestry."""
    answer = await git_ops.is_ancestor_checked(commit, await rev_parse(worktree, 'HEAD'))
    assert answer is not None, f'git could not relate {commit[:8]} to HEAD in {worktree}'
    return answer


def _records_head(heads: dict[str, str], task_id: str, verdict: VerifyScript) -> VerifyScript:
    """A local verify that records its worktree's HEAD, then ends as *verdict*."""
    async def verify(worktree: Path, *args: Any, **options: Any) -> VerifyResult:
        heads[task_id] = await rev_parse(worktree, 'HEAD')
        return verdict.result
    return delegates_to(verify)


@dataclasses.dataclass
class _Run:
    """A running two-host lane; the remote holds each verify until ``release_a``."""

    scene: _Scene
    lane: MergeLane
    queue: asyncio.Queue[Any]
    local: _ScriptsPerTask
    remote: _ScriptedHeadHost
    release_a: asyncio.Event
    a_entered: asyncio.Event
    lane_run: LaneRun

    def put(self, req: MergeRequest) -> None:
        self.queue.put_nowait(req)

    async def reaches(self, barrier: asyncio.Event, label: str, *unresolved: MergeRequest) -> None:
        await self.lane_run.reaches(barrier, label=label, unresolved=unresolved)

    async def head_verifying(self, head: MergeRequest) -> str:
        """Submit *head*, wait until the remote verifies it, and return its merge commit."""
        self.put(head)
        await self.reaches(self.a_entered, f'{head.task_id} verifying on the remote', head)
        return self.remote.calls[0]

    def divergence_alarms(self) -> list[Any]:
        return [
            esc for esc in self.scene.escalations.filed
            if esc.task_id == VERIFY_BASE_DIVERGENCE_SENTINEL
        ]

    def assert_accounting_clean(self) -> None:
        """Sampled while the lane runs: both audits answer [] once it has stopped."""
        assert self.lane.speculation_accounting_violations() == []
        assert self.lane.worktree_ledger_violations() == []

    async def anchor_reason(self, task_id: str, release: asyncio.Event) -> object:
        """Release *task_id*'s held verify; the base decision its merge_verify row names."""
        release.set()
        await self.reaches(
            self.scene.events.recorded(EventType.merge_verify, task_id),
            f"{task_id}'s merge_verify row",
        )
        return self.scene.events.of(EventType.merge_verify, task_id)[-1]['data'].get('anchor_reason')


@contextlib.asynccontextmanager
async def _running(
    scene: _Scene, local: _ScriptsPerTask, *gates: asyncio.Event,
    head_verdict: VerifyResult = _GREEN,
    remote_after_head: Sequence[VerifyScript] = (),
    speculation_depth: int = 3,
) -> AsyncIterator[_Run]:
    """A running lane at *speculation_depth*; every one of *gates* is
    released before the lane stops, whatever the body did.

    The remote's first verify, the head's, ends as *head_verdict* once
    ``release_a`` is set; its next ones play *remote_after_head*.
    """
    release_a, a_entered = asyncio.Event(), asyncio.Event()
    remote = _ScriptedHeadHost(release_a, a_entered, [
        VerifyScript(result=head_verdict, release=release_a, entered=a_entered),
        *remote_after_head,
    ])
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        scene.git_ops, queue, verifier=local, clock=healthy_verify_clock(),
        speculation_depth=speculation_depth, remote_runners=[remote],
        event_store=scene.events, escalation_queue=scene.escalations,
    )
    async with running_lane(lane) as lane_run:
        try:
            yield _Run(scene, lane, queue, local, remote, release_a, a_entered, lane_run)
        finally:
            for gate in (release_a, *gates):
                gate.set()


class TestAFollowerVoidedAtDispatchRestacksOnTheLiveHead:
    """Task test 1, producer 1: a follower built on a requeued neighbour's
    commit is voided at its dispatch and re-merged onto the head still
    verifying, not onto main."""

    async def test_the_replacement_holds_the_head_and_names_the_live_tip(
        self, tmp_path: Path,
    ) -> None:
        scene = _scene(tmp_path)
        a, b, c = [await scene.request(name) for name in 'ABC']
        b_entered, release_b = asyncio.Event(), asyncio.Event()
        c_entered, release_c = asyncio.Event(), asyncio.Event()
        lane_held = raises(MergeVerifyLeaseHeld(scene.repo / '_merge-verify', 4242))
        local = _ScriptsPerTask({
            'B': [dataclasses.replace(lane_held, release=release_b, entered=b_entered)],
            'C': [hangs_until(release_c, entered=c_entered)],
        })
        async with _running(scene, local, release_b, release_c) as run:
            a_commit = await run.head_verifying(a)
            run.put(b)
            await run.reaches(b_entered, 'B verifying on local behind A', a, b)
            run.put(c)
            await until(
                lambda: lane_state(run.lane, c.request_id) in _BUILT_AWAITING_A_HOST,
                label="C built on B's commit and waiting for a host",
            )

            release_b.set()
            await run.reaches(c_entered, "C's replacement verifying on local", a, c)

            assert await _contains(scene.git_ops, local.worktree_of('C'), a_commit), (
                "C's replacement was not built on A's live commit"
            )
            voids = [row['data'] for row in scene.events.of(EventType.verdict_voided, 'C')]
            assert [void['point'] for void in voids] == ['dispatch'], voids
            assert voids[0]['anchor_reason'] == 'live_tip', voids
            assert run.divergence_alarms() == []
            run.assert_accounting_clean()


class TestAHeadFailureCascadeRestacksItsFollowersInOrder:
    """Task test 2: when the head fails, the cascade parks its dead-chained
    followers with their permits, so each re-anchors at its own dispatch, in
    order. F1 lands on main, and F2 stacks on F1's replacement instead of
    being re-merged onto main in the cascade and again at its dispatch.

    Main moves by a pure ref bump while A verifies, so F1's green, on a tree
    whose root is no longer main, adopts nothing (task 10995) and A still
    fails on its own verdict."""

    async def test_the_second_follower_holds_the_first_followers_replacement(
        self, tmp_path: Path,
    ) -> None:
        scene = _scene(tmp_path)
        a, f1, f2 = [await scene.request(name) for name in ('A', 'F1', 'F2')]
        f2_entered, release_f2 = asyncio.Event(), asyncio.Event()
        f2_again, release_f2_again = asyncio.Event(), asyncio.Event()
        f1_again, release_f1_again = asyncio.Event(), asyncio.Event()
        local = _ScriptsPerTask({'F2': [
            hangs_until(release_f2, entered=f2_entered),
            hangs_until(release_f2_again, entered=f2_again),
        ]})
        async with _running(
            scene, local, release_f2, release_f2_again, release_f1_again,
            head_verdict=fails(category='test_failure', summary='A red').result,
            remote_after_head=[hangs_until(release_f1_again, entered=f1_again)],
        ) as run:
            await run.head_verifying(a)
            main_before = await _external_main_bump(scene.repo)
            f1_verdict = scene.events.recorded(EventType.merge_verify, 'F1')
            run.put(f1)
            await run.reaches(f1_verdict, "F1's green verdict recorded behind A", a, f1)
            run.put(f2)
            await run.reaches(f2_entered, 'F2 verifying on local, stacked on F1', a, f1, f2)
            merged_before = dict(scene.git_ops.merges)

            run.release_a.set()
            await run.reaches(f1_again, "F1's replacement verifying on the remote", f1, f2)
            await run.reaches(f2_again, "F2's replacement verifying on local", f1, f2)

            f1_replacement = run.remote.calls[1]
            assert await rev_parse(scene.repo, f'{f1_replacement}^1') == main_before, (
                "F1's replacement was not built on main"
            )
            assert await _contains(scene.git_ops, local.worktree_of('F2'), f1_replacement), (
                "F2's replacement was not built on F1's replacement"
            )
            assert scene.git_ops.merges_since(merged_before) == {'task/F1': 1, 'task/F2': 1}
            voids = {
                task: [
                    (row['data']['point'], row['data']['anchor_reason'])
                    for row in scene.events.of(EventType.verdict_voided, task)
                ]
                for task in ('F1', 'F2')
            }
            assert voids == {'F1': [('dispatch', 'no_tip')], 'F2': [('dispatch', 'live_tip')]}
            run.assert_accounting_clean()


class TestAFreshRequestAfterADivertedConflictStacksOnTheLiveHead:
    """Task test 4: a request that conflicts with the head is diverted, and
    the next fresh request still stacks on the head.

    A request conflicting with the frozen tip never reaches the merger: the
    η suffix bounce (orchestrator/suffix_graph.py::SuffixConflictTracker.
    bounce_conflicting_suffix_items) diverts it first. The fresh dequeue
    after it is offered the live tip by task 10851's fresh_dequeue_offer, so
    this scene is a lane pin and forces no dispatch-time re-merge.
    """

    async def test_the_fresh_request_holds_the_head(self, tmp_path: Path) -> None:
        scene = _scene(tmp_path)
        a = await scene.request('A', filename='shared.txt')
        c = await scene.request('C', filename='shared.txt')
        n = await scene.request('N')
        n_entered, release_n = asyncio.Event(), asyncio.Event()
        local = _ScriptsPerTask({'N': [hangs_until(release_n, entered=n_entered)]})
        async with _running(scene, local, release_n) as run:
            a_commit = await run.head_verifying(a)
            run.put(c)
            c_outcome = await wait_responsive(c.result, label='C diverted')
            assert c_outcome.status != 'done', c_outcome

            run.put(n)
            await run.reaches(n_entered, 'N verifying on local', a, n)

            assert await _contains(scene.git_ops, local.worktree_of('N'), a_commit), (
                "N was not built on A's live commit"
            )
            assert run.divergence_alarms() == []
            run.assert_accounting_clean()
            assert await run.anchor_reason('N', release_n) == 'live_tip'


class TestAFreshRequestWalksBackPastARedNeighbour:
    """Requirement (c): with the newest frontier entry red but not yet
    finalized, a fresh request stacks on the older live head, and the
    verify-base detector accepts that base.

    The merger still holds B's commit as its pending base after merging B,
    and the next dequeue attaches to it while B's request is unresolved
    (merge_lane/speculation_controller.py::SpeculationController.on_dequeue).
    Y, a branch with no work of its own, consumes that pending base and
    builds nothing, so N's base is the base policy's own choice.
    """

    async def test_the_fresh_request_holds_the_head_and_not_the_red_entry(
        self, tmp_path: Path,
    ) -> None:
        scene = _scene(tmp_path)
        a, b, n = [await scene.request(name) for name in 'ABN']
        y = await scene.empty_request('Y')
        heads: dict[str, str] = {}
        n_entered, release_n = asyncio.Event(), asyncio.Event()
        local = _ScriptsPerTask({
            'B': [_records_head(heads, 'B', fails(category='test_failure', summary='B red'))],
            'N': [hangs_until(release_n, entered=n_entered)],
        })
        async with _running(scene, local, release_n) as run:
            a_commit = await run.head_verifying(a)
            run.put(b)
            await until(
                lambda: 'B' in heads and slot_states(run.lane).get('local') == 'free',
                label="B's red verdict recorded and the local host freed",
            )
            y_dequeued = scene.events.recorded(EventType.merge_dequeued, 'Y')
            run.put(y)
            await run.reaches(y_dequeued, "Y dequeued onto the merger's pending base", a)

            run.put(n)
            await run.reaches(n_entered, 'N verifying on local', a, n)

            n_tree = local.worktree_of('N')
            assert await _contains(scene.git_ops, n_tree, a_commit), "N was not built on A's live commit"
            assert not await _contains(scene.git_ops, n_tree, heads['B']), "N was built on B's red commit"
            assert run.divergence_alarms() == []
            run.assert_accounting_clean()
            assert await run.anchor_reason('N', release_n) == 'live_tip'


class TestAMergeWithNothingInFlightIsBuiltOnMain:
    """Task test 7: with no verify in flight there is no tip to stack on."""

    async def test_it_is_built_on_main_and_never_discarded(self, tmp_path: Path) -> None:
        scene = _scene(tmp_path)
        x = await scene.request('X')
        main_before = await rev_parse(scene.repo, 'main')
        async with _running(scene, _ScriptsPerTask({})) as run:
            x_commit = await run.head_verifying(x)

            assert await rev_parse(scene.repo, f'{x_commit}^1') == main_before
            assert scene.events.of(EventType.speculative_discard, 'X') == []
            run.assert_accounting_clean()
            run.release_a.set()
            landed = await wait_responsive(x.result, timeout=MERGE_GATE_BARRIER_TIMEOUT, label='X landed')
            assert landed.status == 'done', landed
            assert await run.anchor_reason('X', run.release_a) == 'no_tip'


class TestADispatchBesideAnUnbuiltChainAnchorsOnItsTip:
    """Task 12569: H dispatches alone on head-host once chains are switched on,
    reserving F1 and F2, and its build stalls in its first merge. S, built on
    H's own commit while chains were off, gets a free local host meanwhile.
    It waits for H's build without a lease, is woken by the build's decision
    rather than by a poll, and verifies on H's chain tip.

    S's verify is held until H's chain has landed: a green S on the chain tip
    first would adopt H and its links (task 10995), a different landing path.
    """

    async def test_the_waiting_verify_runs_on_the_built_chain_tip(
        self, tmp_path: Path,
    ) -> None:
        scene = _scene(tmp_path, merge_deep=MergeDeepConfig(
            chain_cap=0, chain_build_timeout_secs=300,
            chain_reservation_timeout_secs=1e9,
        ))
        h, s, f1, f2 = [await scene.request(name) for name in ('H', 'S', 'F1', 'F2')]
        everyone = (h, s, f1, f2)
        build_entered, release_build = asyncio.Event(), asyncio.Event()
        s_entered, release_s = asyncio.Event(), asyncio.Event()
        local = _ScriptsPerTask({'S': [hangs_until(release_s, entered=s_entered)]})
        async with _running(scene, local, release_s, release_build, speculation_depth=1) as run:
            lane = run.lane
            lane.verify_dispatch.VERIFY_ABANDON_POLL_SECS = 0.02
            allocator = lane.ensure_host_allocator(scene.config)
            local_lease = allocator.acquire_local(lambda: None)
            remote_lease = allocator.acquire_remote()
            assert local_lease is not None and remote_lease is not None
            for req in everyone:
                run.put(req)
            await run.lane_run.until(
                lambda: (
                    lane_state(lane, s.request_id) in _BUILT_AWAITING_A_HOST
                    and lane.unfrozen_suffix() == (f1.request_id, f2.request_id)
                ),
                label='H and S merged and waiting for a host, F1 and F2 buffered',
                unresolved=everyone,
            )

            scene.config.merge_deep.chain_cap = 3
            scene.git_ops.hold_next_chain_merge(build_entered, release_build)
            await allocator.release(remote_lease)
            await run.reaches(build_entered, "H's chain build stalled in its first merge", *everyone)
            await allocator.release(local_lease)
            await run.lane_run.until(
                lambda: parked_behind_a_build(lane) > 0,
                label="S parked behind H's undecided build", unresolved=everyone,
            )
            lane.verify_dispatch.VERIFY_ABANDON_POLL_SECS = 3600

            assert slot_states(lane)['local'] == 'free'
            assert 'S' not in local.verified
            assert scene.events.of(EventType.speculative_discard, 'S') == []
            assert scene.events.of(EventType.verdict_voided, 'S') == []

            release_build.set()
            await run.reaches(run.a_entered, "H's chain tip verifying on head-host", *everyone)
            await run.reaches(s_entered, 'S verifying on local, woken by the build', *everyone)

            assert await _contains(scene.git_ops, local.worktree_of('S'), run.remote.calls[0]), (
                "S was not built on H's chain tip"
            )
            discards = [
                row['data']['reason'] for row in scene.events.of(EventType.speculative_discard, 'S')
            ]
            assert discards == ['not_on_live_tip']
            assert run.divergence_alarms() == []
            run.assert_accounting_clean()

            run.release_a.set()
            await run.lane_run.until(
                lambda: all(req.result.done() for req in (h, f1, f2)),
                label="H's chain landed on H's own verdict", unresolved=(s,),
            )
            assert [req.result.result().landed_via_chain for req in (h, f1, f2)] == [1, 1, 1]
            assert await run.anchor_reason('S', release_s) == 'live_tip'
            await run.lane_run.until(lambda: s.result.done(), label='S landed')

            assert {req.task_id: req.result.result().status for req in everyone} == dict.fromkeys(
                ('H', 'S', 'F1', 'F2'), 'done',
            )
            assert await landed_task_files(scene.repo) == ['H', 'F1', 'F2', 'S']
            assert local.verified.count('S') == 1
            assert scene.events.of(EventType.merge_verify_cancelled, 'H') == []


class TestAConflictOnADeadBaseWaitsForTheChainBesideIt:
    """Tasks 7250 and 12569: S conflicts with P alone, and its conflict was
    decided on Q's commit, which holds P's. P fails, so Q is re-merged onto
    main and dispatched alone on head-host, where its chain build stalls in
    its first merge. S's base is now dead and local is free, but Q's successor
    base is undecided, so S waits with no lease and no merge, is woken by the
    build's decision, and is merged once, onto Q's chain tip.

    Q's re-merge hands its permit to one of the followers, so three are
    submitted to leave at least one buffered for Q's chain. S's verify is held
    until Q has landed: a green S on the chain tip first would adopt Q (task
    10995), a different landing path.
    """

    @pytest.mark.defect('review:7250:07a5edde1c78')
    async def test_it_is_remerged_once_onto_the_built_chain_tip(self, tmp_path: Path) -> None:
        scene = _scene(tmp_path, merge_deep=MergeDeepConfig(
            chain_cap=0, chain_build_timeout_secs=300,
            chain_reservation_timeout_secs=1e9,
        ))
        p = await scene.request('P', filename='shared.txt')
        q = await scene.request('Q')
        s = await scene.request('S', filename='shared.txt')
        f1, f2, f3 = [await scene.request(name) for name in ('F1', 'F2', 'F3')]
        behind_p = (q, s, f1, f2, f3)
        build_entered, release_build = asyncio.Event(), asyncio.Event()
        q_entered, release_q = asyncio.Event(), asyncio.Event()
        s_entered, release_s = asyncio.Event(), asyncio.Event()
        local = _ScriptsPerTask({'S': [hangs_until(release_s, entered=s_entered)]})
        async with _running(
            scene, local, release_build, release_q, release_s,
            head_verdict=fails(category='test_failure', summary='P is red').result,
            remote_after_head=[hangs_until(release_q, entered=q_entered)],
        ) as run:
            lane = run.lane
            lane.verify_dispatch.VERIFY_ABANDON_POLL_SECS = 0.02
            allocator = lane.ensure_host_allocator(scene.config)
            local_lease = allocator.acquire_local(lambda: None)
            assert local_lease is not None
            await run.head_verifying(p)
            run.put(q)
            await run.reaches(
                scene.events.recorded(EventType.merge_dequeued, 'Q'), 'Q dequeued behind P',
                p, *behind_p,
            )
            run.put(s)
            await run.reaches(
                scene.events.recorded(EventType.merge_attempt, 'S'), "S decided on Q's commit",
                p, *behind_p,
            )
            for follower in (f1, f2, f3):
                run.put(follower)
            await run.lane_run.until(
                lambda: (
                    lane_state(lane, f1.request_id) in _BUILT_AWAITING_A_HOST
                    and lane.unfrozen_suffix() == (f2.request_id, f3.request_id)
                ),
                label='F1 built, F2 and F3 buffered', unresolved=(p, *behind_p),
            )

            scene.config.merge_deep.chain_cap = 3
            scene.git_ops.hold_next_chain_merge(build_entered, release_build)
            run.release_a.set()
            await run.reaches(build_entered, "Q's chain build stalled in its first merge", *behind_p)
            s_merges = scene.git_ops.merges['task/S']
            await allocator.release(local_lease)
            await run.lane_run.until(
                lambda: s_entered.is_set() or parked_behind_a_build(lane) > 0,
                label="S's dispatch on the freed host met Q's undecided build",
                unresolved=behind_p,
            )
            lane.verify_dispatch.VERIFY_ABANDON_POLL_SECS = 3600

            assert slot_states(lane)['local'] == 'free'
            assert scene.git_ops.merges['task/S'] == s_merges
            assert scene.events.of(EventType.verdict_voided, 'S') == []

            release_build.set()
            await run.reaches(q_entered, "Q's chain tip verifying on head-host", *behind_p)
            await run.reaches(s_entered, 'S verifying on local, woken by the build', *behind_p)

            assert await _contains(scene.git_ops, local.worktree_of('S'), run.remote.calls[1]), (
                "S was not built on Q's chain tip"
            )
            assert scene.git_ops.merges['task/S'] == s_merges + 1
            [voided] = scene.events.of(EventType.verdict_voided, 'S')
            assert voided['data']['anchor_reason'] == 'live_tip'
            assert scene.events.of(EventType.speculative_discard, 'S') == []
            assert run.divergence_alarms() == []
            run.assert_accounting_clean()

            release_q.set()
            await run.lane_run.until(
                q.result.done, label='Q landed on its own verdict', unresolved=(s,),
            )
            release_s.set()
            await run.lane_run.until(
                lambda: all(req.result.done() for req in behind_p), label='everything behind P landed',
            )

        assert p.result.result().status == 'blocked'
        assert {req.task_id: req.result.result().status for req in behind_p} == dict.fromkeys(
            ('Q', 'S', 'F1', 'F2', 'F3'), 'done',
        )
        landed = await landed_task_files(scene.repo)
        assert landed[0] == 'Q' and sorted(landed) == ['F1', 'F2', 'F3', 'Q', 'shared']
