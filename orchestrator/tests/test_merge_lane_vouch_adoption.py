"""A green stacked verify lands every in-flight entry its tree contains (task 10995).

Any passing verify, chained or not, adopts the undelivered entries ahead of it
whose successor bases its tested tree holds, while that run rests on main (no
stack member below it left the lane unlanded, task 12922): their verifies are
cancelled (cause ``tip_adopted``) and they land on its verdict, in deque
order.  An earlier build, a moved main, or a delivered outcome in the run
adopts nothing.

Each scene puts real merge commits on a lane's deque through
``_merge_deep_scene.StackedFrontier`` and runs the tip's real verify through
``verify_dispatch.run_inflight_verify``; it observes outcomes, durable event
rows, the ``advance_main`` spy and the verify tasks.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from _git import run as _run
from _merge_deep_scene import (
    StackedFrontier,
    _create_branch_editing,
    _ephemeral_merge_wt,
    _event_rows,
    _events_for_task,
    _external_main_bump,
    _land_outside_the_stack,
    _local_lease,
    _make_config,
    _make_git_ops,
    _make_item,
    _merge_commit_off_main,
    _merge_commit_onto,
    _rev_parse,
    _spy_advance_main,
    _vouching,
    picked_request,
    place_and_build,
)
from _merge_deep_scene import git_repo as git_repo
from _merge_lane_fakes import (
    FakeRemoteRunner,
    FakeVerifier,
    VerifyScript,
    VerifyTasks,
    fails,
    hangs_until,
    passes,
)
from _merge_lane_fakes import verifies as verifies
from _orch_helpers import DEEP_LANDING_SCENE_TEST_TIMEOUT, wait_responsive
from _poll_responsive import poll_responsive

from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import MergeLane
from orchestrator.merge_lane.pipeline_items import (
    ChainResult,
    InflightEntry,
    InflightEntrySlot,
    InflightStatus,
    InflightVerifyResult,
    RealMergeItem,
)
from orchestrator.merge_lane.types import MergeOutcome
from orchestrator.merge_lane.vouching_verdict import VouchingVerdict
from orchestrator.merge_lane.worker import SpeculativeMergeWorker
from orchestrator.narrow_gate_class import MergeGateResolution
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import HostLease

pytestmark = pytest.mark.medium


@dataclass
class _Scene:
    repo: Path
    git_ops: GitOps
    config: OrchestratorConfig
    worker: SpeculativeMergeWorker
    queue: asyncio.Queue[Any]
    store: EventStore
    db_path: Path
    main_sha: str
    frontier: StackedFrontier
    verifier: FakeVerifier
    adv: list[tuple]


async def _scene(
    git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *,
    chain_cap: int = 0, scripts: Mapping[str | None, VerifyScript] | None = None,
) -> _Scene:
    git_ops = _make_git_ops(git_repo, size=2)
    db_path = tmp_path / 'vouch-adoption.db'
    store = EventStore(db_path, 'run-vouch-adoption')
    queue: asyncio.Queue[Any] = asyncio.Queue()
    verifier = FakeVerifier(default=passes(), scripts=scripts or {})
    worker = MergeLane(git_ops, queue, event_store=store, verifier=verifier)
    main_sha = await _rev_parse(git_repo, 'main')
    return _Scene(
        repo=git_repo, git_ops=git_ops, config=_make_config(git_repo, chain_cap=chain_cap),
        worker=worker, queue=queue, store=store, db_path=db_path, main_sha=main_sha,
        frontier=StackedFrontier(worker, main_sha), verifier=verifier,
        adv=_spy_advance_main(git_ops, monkeypatch),
    )


async def _merged(s: _Scene, tid: str, *, onto: str | None = None) -> RealMergeItem:
    """*tid*'s real merge commit, off main or onto *onto*, as a picked item."""
    branch = f'task/{tid}'
    await _create_branch_editing(s.repo, branch, f'{tid}.txt', f'edit-{tid}\n')
    commit = await (
        _merge_commit_off_main(s.repo, branch, tid) if onto is None
        else _merge_commit_onto(s.repo, branch, onto, tid)
    )
    req = await picked_request(s.worker, s.queue, s.store, tid, s.config, s.repo)
    return _make_item(
        req, commit, _ephemeral_merge_wt(s.git_ops, tid),
        speculative=onto is not None, base_sha=onto or s.main_sha,
    )


def _commit(item: RealMergeItem) -> str:
    commit = item.merge_result.merge_commit
    assert commit is not None
    return commit


def _green(item: RealMergeItem) -> InflightVerifyResult:
    return InflightVerifyResult(outcome=None, merge_wt=item.merge_wt)


def _red() -> InflightVerifyResult:
    return InflightVerifyResult(
        outcome=MergeOutcome('blocked', reason='own verify red'), merge_wt=None,
    )


def _runner_unavailable(item: RealMergeItem) -> InflightVerifyResult:
    return InflightVerifyResult(
        outcome=None, merge_wt=item.merge_wt,
        status=InflightStatus.RUNNER_UNAVAILABLE, reason='ssh a-host exited 255',
    )


def _start_tip(s: _Scene, slot: InflightEntrySlot) -> asyncio.Task[InflightVerifyResult]:
    """Start the tip's real verify as its entry's verify task; the fake verifier passes it."""
    entry = slot.entry
    assert entry is not None and isinstance(entry.item, RealMergeItem)
    task = asyncio.ensure_future(s.worker.verify_dispatch.run_inflight_verify(
        entry.item, _local_lease(), entry_slot=slot, verify_wt=entry.verify_wt,
    ))
    entry.verify_task = task
    return task


async def _run_green_tip(s: _Scene, slot: InflightEntrySlot) -> InflightVerifyResult:
    result = await _start_tip(s, slot)
    assert result.outcome is None and result.status is None, result
    return result


def _remote_lease_aborting_with(name: str, cancel_verify: Callable[[], Awaitable[int]]) -> HostLease:
    """A REMOTE lease whose abort RPC, ``cancel_verify``, is *cancel_verify*."""
    runner = MagicMock()
    runner.name = name
    runner.is_local = False
    runner.cancel_verify = AsyncMock(side_effect=cancel_verify)
    return HostLease(name=name, runner=runner, is_local=False)


def _remote_lease(name: str, abort_open: asyncio.Event) -> HostLease:
    """A REMOTE lease whose abort RPC returns once *abort_open* is set."""
    async def _cancel_verify() -> int:
        await abort_open.wait()
        return 0

    return _remote_lease_aborting_with(name, _cancel_verify)


class _ErrsWhenAborted(FakeRemoteRunner):
    """A remote whose verify runs until its abort is sent and then raises; the
    abort replies once *replies_after* returns."""

    def __init__(self, replies_after: Callable[[], Awaitable[object]]) -> None:
        self.started = asyncio.Event()
        self._aborted = asyncio.Event()
        self._replies_after = replies_after
        super().__init__('a-host', entered=self.started, release=self._aborted)

    async def cancel_verify(self) -> int:
        self._aborted.set()
        await self._replies_after()
        return await super().cancel_verify()

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> VerifyResult:
        await super().run_merge_verify(merge_sha, spec)
        raise RuntimeError('the verify errored while its abort was in flight')


def _abort_sent(lease: HostLease) -> bool:
    return lease.runner.cancel_verify.call_count > 0


def _tip_verdict(slot: InflightEntrySlot) -> VouchingVerdict:
    entry = slot.entry
    assert entry is not None and isinstance(entry.item, RealMergeItem)
    return VouchingVerdict(
        request_id=entry.item.request.request_id, merge_sha=_commit(entry.item), host='local',
    )


def _cancel_causes(s: _Scene) -> list[tuple[str | None, str]]:
    return [(row.task_id, row.data['cause']) for row in _event_rows(s.db_path, 'merge_verify_cancelled')]


async def _finalized(s: _Scene, tid: str) -> dict:
    """*tid*'s one merge_finalized row, once its outcome's done-callback has written it."""
    def _row() -> list[dict]:
        return [
            row.data for row in _event_rows(s.db_path, 'merge_finalized')
            if row.data.get('branch') == tid
        ]

    rows = await poll_responsive(_row, label=f'merge_finalized for {tid}')
    assert len(rows) == 1, rows
    return rows[0]


def _names(verdict: VouchingVerdict) -> tuple[str, str, str | None]:
    return verdict.request_id, verdict.merge_sha, verdict.host


def _outcome(item: RealMergeItem) -> MergeOutcome:
    future = item.request.result
    assert future.done(), f'{item.request.task_id} has no outcome yet'
    return future.result()


def _verified_task_ids(s: _Scene) -> list[str | None]:
    return [call.task_id for call in s.verifier.verify_calls]


async def _add_worktree(s: _Scene, path: Path, commit: str) -> None:
    rc, _, err = await _run(['git', 'worktree', 'add', '--detach', str(path), commit], cwd=s.repo)
    assert rc == 0, err


async def _registered_worktrees(s: _Scene) -> set[str]:
    rc, out, err = await _run(['git', 'worktree', 'list', '--porcelain'], cwd=s.repo)
    assert rc == 0, err
    return {line.removeprefix('worktree ') for line in out.splitlines() if line.startswith('worktree ')}


async def _adopted_after_its_own_red(s: _Scene, tmp_path: Path) -> RealMergeItem:
    """H (401), whose own real verify came back red and disposed of its
    worktree, adopted by its stacked follower T's (402) green."""
    h_release = asyncio.Event()
    s.verifier.then(VerifyScript(
        result=fails(category='test_failure', summary='own verify red').result,
        release=h_release,
    ))
    h = await _merged(s, '401')
    h.merge_wt = tmp_path / '_merge-401-verify'
    await _add_worktree(s, h.merge_wt, _commit(h))
    t = await _merged(s, '402', onto=_commit(h))
    lease = _local_lease()
    h_slot = s.frontier.append(h, lease=lease)
    h_entry = h_slot.entry
    assert h_entry is not None
    h_verify = asyncio.ensure_future(s.worker.verify_dispatch.run_inflight_verify(
        h, lease, entry_slot=h_slot, verify_wt=h_entry.verify_wt,
    ))
    h_entry.verify_task = h_verify
    h_release.set()
    assert (await h_verify).outcome is not None
    assert not h.merge_wt.exists(), 'premise: the red verify disposed of its worktree'
    await _run_green_tip(s, s.frontier.append(t))
    assert h_entry.lands_on_vouch
    return h


async def _remerged_commit(s: _Scene, item: RealMergeItem, onto: str) -> str:
    """A new merge commit of *item*'s tree onto *onto*: a re-merge mints a new commit."""
    tree = await _rev_parse(s.repo, f'{_commit(item)}^{{tree}}')
    tip = await _rev_parse(s.repo, f'{_commit(item)}^2')
    rc, out, err = await _run(
        ['git', 'commit-tree', tree, '-p', onto, '-p', tip, '-m', 're-merge'], cwd=s.repo,
    )
    assert rc == 0, err
    return out.strip()


@pytest.mark.asyncio
@pytest.mark.timeout(DEEP_LANDING_SCENE_TEST_TIMEOUT)
class TestAStackedGreenAdoptsWhatItContains:
    async def test_the_head_is_cancelled_and_lands_first_on_the_followers_verdict(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verifies: VerifyTasks,
    ) -> None:
        s = await _scene(git_repo, tmp_path, monkeypatch)
        a = await _merged(s, '301')
        t = await _merged(s, '302', onto=_commit(a))
        a_verify = verifies.held(asyncio.Event(), _green(a))
        s.frontier.append(a, verify_task=a_verify, lease=_local_lease())
        t_slot = s.frontier.append(t)

        await _run_green_tip(s, t_slot)

        assert a_verify.cancelled(), "the follower's green must cancel the head's verify"
        assert _cancel_causes(s) == [('301', 'tip_adopted')]
        assert await s.frontier.finalize_in_order() == [True, True]
        assert [call[0] for call in s.adv] == [_commit(a), _commit(t)]
        verdict = _tip_verdict(t_slot)
        assert _outcome(a).status == 'done'
        assert _outcome(a).vouched_by == verdict
        assert _outcome(a).landed_via_chain is None
        assert _vouching(await _finalized(s, '301')) == _names(verdict)
        assert (await _finalized(s, '301'))['landed_via_chain'] is None
        assert _outcome(t).status == 'done'
        assert _outcome(t).vouched_by is None
        assert _verified_task_ids(s) == ['302']

    @pytest.mark.parametrize('b_state', ['verifying', 'red_undelivered'])
    async def test_every_contained_entry_ahead_is_adopted_and_lands_in_order(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, b_state: str, verifies: VerifyTasks,
    ) -> None:
        s = await _scene(git_repo, tmp_path, monkeypatch)
        a = await _merged(s, '311')
        b = await _merged(s, '312', onto=_commit(a))
        c = await _merged(s, '313', onto=_commit(b))
        a_verify = verifies.held(asyncio.Event(), _green(a))
        b_verify = (
            verifies.held(asyncio.Event(), _green(b)) if b_state == 'verifying'
            else await verifies.finished(_red())
        )
        s.frontier.append(a, verify_task=a_verify, lease=_local_lease())
        s.frontier.append(b, verify_task=b_verify, lease=_local_lease())
        c_slot = s.frontier.append(c)

        await _run_green_tip(s, c_slot)

        assert a_verify.cancelled()
        expected_cancels = [('311', 'tip_adopted')]
        if b_state == 'verifying':
            assert b_verify.cancelled()
            expected_cancels.append(('312', 'tip_adopted'))
        assert _cancel_causes(s) == expected_cancels
        assert await s.frontier.finalize_in_order() == [True, True, True]
        assert [call[0] for call in s.adv] == [_commit(a), _commit(b), _commit(c)]
        verdict = _tip_verdict(c_slot)
        assert [_outcome(item).status for item in (a, b, c)] == ['done', 'done', 'done']
        assert [_outcome(item).vouched_by for item in (a, b, c)] == [verdict, verdict, None]
        assert _verified_task_ids(s) == ['313']

    async def test_only_the_contained_run_is_adopted_and_an_older_entry_keeps_its_verify(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verifies: VerifyTasks,
    ) -> None:
        """Y's green adopts X, not A.  A then lands on its own verdict, which moves
        main outside Y's tree, so X's rebased tree is re-verified before it lands."""
        s = await _scene(git_repo, tmp_path, monkeypatch)
        a = await _merged(s, '321')
        x = await _merged(s, '322')
        y = await _merged(s, '323', onto=_commit(x))
        x.merge_wt = tmp_path / '_merge-322-verify'
        await _add_worktree(s, x.merge_wt, _commit(x))
        a_release = asyncio.Event()
        a_verify = verifies.held(a_release, _green(a))
        x_verify = verifies.held(asyncio.Event(), _green(x))
        s.frontier.append(a, verify_task=a_verify, lease=_local_lease())
        s.frontier.append(x, verify_task=x_verify, lease=_local_lease())
        y_slot = s.frontier.append(y)

        await _run_green_tip(s, y_slot)

        assert x_verify.cancelled()
        assert not a_verify.done(), 'A is not in the tree, so its verify runs on'
        assert _cancel_causes(s) == [('322', 'tip_adopted')]
        a_release.set()
        assert await s.frontier.finalize_in_order(heads=2) == [True, True]
        assert _outcome(a).vouched_by is None
        assert _vouching(await _finalized(s, '321')) == (None, None, None)
        assert _outcome(x).status == 'done'
        assert _outcome(x).vouched_by is None, (
            "A's landing moved main outside Y's tree, so X rebased and landed on "
            "its own re-verify of the rebased tree, not on Y's verdict"
        )
        assert _verified_task_ids(s) == ['323', '322']

    async def test_a_failed_older_head_cascades_and_releases_the_adopted_worktree(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verifies: VerifyTasks,
    ) -> None:
        s = await _scene(git_repo, tmp_path, monkeypatch)
        a = await _merged(s, '331')
        x = await _merged(s, '332')
        y = await _merged(s, '333', onto=_commit(x))
        x_worktree = tmp_path / '_merge-332-verify'
        await _add_worktree(s, x_worktree, _commit(x))
        x.merge_wt = x_worktree
        a_release = asyncio.Event()
        s.frontier.append(a, verify_task=verifies.held(a_release, _red()), lease=_local_lease())
        s.frontier.append(x, verify_task=verifies.held(asyncio.Event(), _green(x)))
        y_slot = s.frontier.append(y)

        await _run_green_tip(s, y_slot)
        assert _cancel_causes(s) == [('332', 'tip_adopted')]
        assert x_worktree.is_dir(), 'adoption keeps the worktree X lands from'
        a_release.set()

        assert await s.frontier.finalize_in_order() == [False]
        assert _outcome(a).status == 'blocked'
        assert not x_worktree.exists(), "the cascade releases the adopted entry's worktree"
        assert s.adv == []

    @pytest.mark.defect('followup:11000:deeptip-worktree-missing-1')
    async def test_a_head_whose_own_red_is_declined_lands_after_main_moves(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """An adopted head's own declined red verdict already disposed of the
        worktree it verified in; once main moves before the CAS, its rebase
        needs a worktree that exists (task 13017)."""
        s = await _scene(git_repo, tmp_path, monkeypatch)
        h = await _adopted_after_its_own_red(s, tmp_path)
        registered = await _registered_worktrees(s)
        await _land_outside_the_stack(s.repo)
        assert await s.frontier.finalize_in_order(heads=1) == [True]
        assert _outcome(h).status == 'done', _outcome(h)
        verified_sha, _, landing_wt = s.adv[0]
        assert verified_sha == _commit(h)
        assert landing_wt not in (None, h.merge_wt), 'H lands from a worktree its red did not dispose of'
        assert await _registered_worktrees(s) <= registered, 'the landing leaks no worktree it made'

    async def test_the_worktree_made_for_a_declined_red_is_released_when_its_landing_raises(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        s = await _scene(git_repo, tmp_path, monkeypatch)
        await _adopted_after_its_own_red(s, tmp_path)
        registered = await _registered_worktrees(s)

        async def _advance_faults(_ordinal: int) -> None:
            raise RuntimeError('advance_main faulted')

        _spy_advance_main(s.git_ops, monkeypatch, hook=_advance_faults)
        with pytest.raises(RuntimeError, match='advance_main faulted'):
            await s.frontier.finalize_in_order(heads=1)
        assert await _registered_worktrees(s) <= registered, 'the faulted landing leaks no worktree it made'


@dataclass(frozen=True)
class _AdoptedChainOwner:
    """H (341) owns a chain of 342 and 343 and is still verifying it; T (344),
    stacked on the chain tip, has passed and adopted H."""

    s: _Scene
    h: RealMergeItem
    chain: ChainResult
    h_entry: InflightEntry
    h_verify: asyncio.Task[InflightVerifyResult]
    h_release: asyncio.Event
    t: RealMergeItem
    t_slot: InflightEntrySlot


async def _adopted_chain_owner(
    git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> _AdoptedChainOwner:
    h_release, h_entered = asyncio.Event(), asyncio.Event()
    s = await _scene(
        git_repo, tmp_path, monkeypatch, chain_cap=6,
        scripts={'341': hangs_until(h_release, entered=h_entered)},
    )
    for tid in ('341', '342', '343'):
        await _create_branch_editing(s.repo, f'task/{tid}', f'{tid}.txt', f'edit-{tid}\n')
    h_commit = await _merge_commit_off_main(s.repo, 'task/341', '341')
    h_worktree = tmp_path / '_merge-341-verify'
    await _add_worktree(s, h_worktree, h_commit)
    h_req = await picked_request(
        s.worker, s.queue, s.store, '341', s.config, s.repo, behind=('342', '343'),
    )
    h = _make_item(h_req, h_commit, h_worktree, speculative=False, base_sha=s.main_sha)
    chain = (await place_and_build(s.worker, h, frontier_depth=0)).chain
    assert chain is not None and [tid for tid, _ in chain.links] == ['342', '343']
    h_lease = _local_lease()
    h_slot = s.frontier.append(h, lease=h_lease, chain=chain)
    h_entry = h_slot.entry
    assert h_entry is not None
    h_verify = asyncio.ensure_future(s.worker.verify_dispatch.run_inflight_verify(
        h, h_lease, chain=chain, entry_slot=h_slot, verify_wt=h_entry.verify_wt,
    ))
    h_entry.verify_task = h_verify
    await poll_responsive(h_entered.is_set, label="H's chain verify under way")
    t = await _merged(s, '344', onto=chain.tip)
    t_slot = s.frontier.append(t)

    await _run_green_tip(s, t_slot)
    return _AdoptedChainOwner(
        s=s, h=h, chain=chain, h_entry=h_entry, h_verify=h_verify,
        h_release=h_release, t=t, t_slot=t_slot,
    )


@pytest.mark.asyncio
@pytest.mark.timeout(DEEP_LANDING_SCENE_TEST_TIMEOUT)
class TestAnAdoptedChainOwnerKeepsWhatItLandsFrom:
    """Defect 2: the cancelled run of an adopted entry that owns a chain keeps
    the chain's reservation and the worktree its entry lands from."""

    async def test_the_cancelled_run_leaves_the_reservation_the_tip_and_the_worktree(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        scene = await _adopted_chain_owner(git_repo, tmp_path, monkeypatch)
        s, h, h_entry, h_verify, h_release = (
            scene.s, scene.h, scene.h_entry, scene.h_verify, scene.h_release,
        )

        assert h_verify.cancelled()
        assert _cancel_causes(s) == [('341', 'tip_adopted')]
        assert [r['owner_task_id'] for r in s.worker.snapshot()['chain_reservations']] == ['341']
        assert s.worker.check_frozen_prefix_invariant(s.main_sha) == [], (
            "H's chain tip must not be recorded dead: T is built on it"
        )
        assert s.worker.frozen_prefix() == (h.request.request_id, scene.t.request.request_id)
        assert h_entry.merge_wt is not None and h_entry.merge_wt.is_dir(), (
            'the worktree H lands from must survive its cancelled run'
        )

        h_release.set()
        await _land_outside_the_stack(s.repo)
        assert await s.frontier.finalize_in_order(heads=1) == [True]
        assert _outcome(h).status == 'done', _outcome(h)

    async def test_the_links_land_on_the_adopting_verdict(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        scene = await _adopted_chain_owner(git_repo, tmp_path, monkeypatch)
        s, h, t = scene.s, scene.h, scene.t
        verdict = _tip_verdict(scene.t_slot)
        scene.h_release.set()

        assert await s.frontier.finalize_in_order() == [True, True]
        assert [call[0] for call in s.adv] == [
            _commit(h), *(commit for _, commit in scene.chain.links), _commit(t),
        ]
        assert _outcome(h).vouched_by == verdict
        for tid in ('342', '343'):
            row = await _finalized(s, tid)
            assert _vouching(row) == _names(verdict), (tid, row)
            assert row['landed_via_chain'] == 1, (tid, row)
        assert _verified_task_ids(s) == ['341', '344']


@pytest.mark.asyncio
@pytest.mark.timeout(DEEP_LANDING_SCENE_TEST_TIMEOUT)
class TestAnAdoptedEntryStaysFrozenUntilItLands:
    @pytest.mark.defect('followup:13878:5d9d9f8569ce190e')
    async def test_an_adopted_entry_ahead_of_its_adopter_keeps_the_base_chain_intact(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verifies: VerifyTasks,
    ) -> None:
        s = await _scene(git_repo, tmp_path, monkeypatch)
        a = await _merged(s, '501')
        b = await _merged(s, '502', onto=_commit(a))
        c = await _merged(s, '503', onto=_commit(b))
        s.frontier.append(a, verify_task=verifies.held(asyncio.Event(), _green(a)), lease=_local_lease())
        s.frontier.append(b, verify_task=verifies.held(asyncio.Event(), _green(b)), lease=_local_lease())
        c_slot = s.frontier.append(c)

        await _run_green_tip(s, c_slot)
        assert _cancel_causes(s) == [('501', 'tip_adopted'), ('502', 'tip_adopted')]

        rids = tuple(item.request.request_id for item in (a, b, c))
        assert s.worker.frozen_prefix() == rids
        drained = s.worker.snapshot()['restart_drain']['verifies_in_flight']
        assert [(v['task_id'], v['kind'], v['host']) for v in drained[:2]] == [
            ('501', 'verify', None), ('502', 'verify', None),
        ], "an adopted entry's vouch lives only in memory, so a restart would kill it"
        assert s.worker.check_frozen_prefix_invariant(s.main_sha) == []

        at_landing: list[tuple[tuple[str, ...], list[str]]] = []

        async def _at_landing(ordinal: int) -> None:
            if ordinal == 1:
                at_landing.append((
                    s.worker.frozen_prefix(), s.worker.check_frozen_prefix_invariant(s.main_sha),
                ))

        _spy_advance_main(s.git_ops, monkeypatch, hook=_at_landing)
        assert await s.frontier.finalize_in_order() == [True, True, True]
        assert at_landing == [(rids, [])], (
            "while A lands, B (adopted, on the deque) stays in the frozen prefix under C"
        )


@pytest.mark.asyncio
@pytest.mark.timeout(DEEP_LANDING_SCENE_TEST_TIMEOUT)
class TestAGreenAdoptsNothingItCannotProve:
    async def test_an_earlier_build_of_the_entry_ahead_adopts_nothing(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verifies: VerifyTasks,
    ) -> None:
        s = await _scene(git_repo, tmp_path, monkeypatch)
        a = await _merged(s, '341')
        b = await _merged(s, '342', onto=_commit(a))
        c = await _merged(s, '343', onto=_commit(b))
        a_release = asyncio.Event()
        a_verify = verifies.held(a_release, _green(a))
        b_verify = verifies.held(asyncio.Event(), _green(b))
        s.frontier.append(a, verify_task=a_verify, lease=_local_lease())
        b_slot = s.frontier.append(b, verify_task=b_verify, lease=_local_lease())
        c_slot = s.frontier.append(c)
        assert b_slot.entry is not None
        b_slot.entry.item = _make_item(
            b.request, await _remerged_commit(s, b, _commit(a)), b.merge_wt,
            speculative=True, base_sha=_commit(a),
        )

        await _run_green_tip(s, c_slot)

        assert not a_verify.done() and not b_verify.done()
        assert _cancel_causes(s) == []
        a_release.set()
        assert await s.frontier.finalize_in_order(heads=1) == [True]
        assert _outcome(a).vouched_by is None
        assert _vouching(await _finalized(s, '341')) == (None, None, None)

    async def test_a_moved_main_adopts_nothing(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verifies: VerifyTasks,
    ) -> None:
        s = await _scene(git_repo, tmp_path, monkeypatch)
        a = await _merged(s, '351')
        b = await _merged(s, '352', onto=_commit(a))
        c = await _merged(s, '353', onto=_commit(b))
        a_verify = verifies.held(asyncio.Event(), _green(a))
        b_verify = verifies.held(asyncio.Event(), _green(b))
        s.frontier.append(a, verify_task=a_verify, lease=_local_lease())
        s.frontier.append(b, verify_task=b_verify, lease=_local_lease())
        c_slot = s.frontier.append(c)
        await _external_main_bump(s.repo)

        await _run_green_tip(s, c_slot)

        assert not a_verify.done() and not b_verify.done()
        assert _cancel_causes(s) == []

    @pytest.mark.parametrize('evidence', ['narrow_gate', 'scoped_breadth'])
    async def test_a_pass_short_of_the_full_whole_tree_gate_adopts_nothing(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, evidence: str, verifies: VerifyTasks,
    ) -> None:
        narrow = VerifyScript(result=VerifyResult(
            passed=True, test_output='', lint_output='', type_output='',
            summary='comments gate passed', narrow_gate=MergeGateResolution.COMMENTS,
        ))
        s = await _scene(
            git_repo, tmp_path, monkeypatch,
            scripts={'362': narrow} if evidence == 'narrow_gate' else None,
        )
        if evidence == 'scoped_breadth':
            s.config = s.config.model_copy(update={'merge_verify_breadth': 'scoped'})
        a = await _merged(s, '361')
        t = await _merged(s, '362', onto=_commit(a))
        a_verify = verifies.held(asyncio.Event(), _green(a))
        s.frontier.append(a, verify_task=a_verify, lease=_local_lease())
        t_slot = s.frontier.append(t)

        await _run_green_tip(s, t_slot)

        assert not a_verify.done(), "a verdict that does not cover the head's code must not cancel its verify"
        assert _cancel_causes(s) == []

    async def test_a_popped_head_that_passed_on_its_own_keeps_its_verdict(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verifies: VerifyTasks,
    ) -> None:
        s = await _scene(git_repo, tmp_path, monkeypatch)
        a = await _merged(s, '361')
        b = await _merged(s, '362', onto=_commit(a))
        c = await _merged(s, '363', onto=_commit(b))
        a_slot = s.frontier.append(a, verify_task=await verifies.finished(_green(a)))
        b_verify = verifies.held(asyncio.Event(), _green(b))
        s.frontier.append(b, verify_task=b_verify, lease=_local_lease())
        c_slot = s.frontier.append(c)
        popped = s.frontier.pop_head()
        assert popped is a_slot.entry

        await _run_green_tip(s, c_slot)

        assert b_verify.cancelled()
        assert _cancel_causes(s) == [('362', 'tip_adopted')]
        assert await s.frontier.finalize(popped) is True
        assert await s.frontier.finalize_in_order() == [True, True]
        assert _outcome(a).vouched_by is None
        assert _outcome(b).vouched_by == _tip_verdict(c_slot)
        assert [call[0] for call in s.adv] == [_commit(a), _commit(b), _commit(c)]

    async def test_a_delivered_outcome_in_the_run_adopts_nothing(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verifies: VerifyTasks,
    ) -> None:
        s = await _scene(git_repo, tmp_path, monkeypatch)
        a = await _merged(s, '371')
        b = await _merged(s, '372', onto=_commit(a))
        c = await _merged(s, '373', onto=_commit(b))
        delivered = MergeOutcome('blocked', reason='already handed to the workflow')
        a.request.result.set_result(delivered)
        s.frontier.append(a, verify_task=await verifies.finished(_red()), lease=_local_lease())
        b_verify = verifies.held(asyncio.Event(), _green(b))
        s.frontier.append(b, verify_task=b_verify, lease=_local_lease())
        c_slot = s.frontier.append(c)

        await _run_green_tip(s, c_slot)

        assert not b_verify.done()
        assert _cancel_causes(s) == []
        assert _outcome(a) is delivered

    async def test_a_green_arriving_while_a_red_head_finalizes_adopts_nothing(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verifies: VerifyTasks,
    ) -> None:
        """Task 12922: H's red is decided in finalize's FAIL arm, which then
        releases H's warm lane; that release is held.  T's green, arriving in
        the hold, adopts neither H, whose red is final, nor X, which sits on
        H's unlanded commit.  The head-failure cascade then tears X and T down."""
        s = await _scene(git_repo, tmp_path, monkeypatch)
        h = await _merged(s, '421')
        x = await _merged(s, '422', onto=_commit(h))
        t = await _merged(s, '423', onto=_commit(x))
        h_lane = tmp_path / '_spec-421'
        h_verify = await verifies.finished(InflightVerifyResult(
            outcome=MergeOutcome('blocked', reason='own verify red'),
            merge_wt=h_lane, spec_warm=True,
        ))
        entered, release_open = asyncio.Event(), asyncio.Event()
        release_spec_lane = s.git_ops.release_spec_lane

        async def _held_release(lane: Path, *, warm: bool) -> None:
            if lane != h_lane:
                await release_spec_lane(lane, warm=warm)
                return
            entered.set()
            await release_open.wait()

        monkeypatch.setattr(s.git_ops, 'release_spec_lane', _held_release)
        h_entry = s.frontier.append(h, verify_task=h_verify, lease=_local_lease()).entry
        assert h_entry is not None
        x_verify = verifies.held(asyncio.Event(), _green(x))
        s.frontier.append(x, verify_task=x_verify, lease=_local_lease())
        t_slot = s.frontier.append(t)
        in_order = asyncio.ensure_future(s.frontier.finalize_in_order())
        await wait_responsive(entered.wait(), label="H's red finalize releasing its lane")

        await _run_green_tip(s, t_slot)

        assert not x_verify.done(), "X sits on H's unlanded commit, so its verify runs on"
        assert _cancel_causes(s) == []
        assert not h_entry.lands_on_vouch, "H's red is final once finalize decides it"
        release_open.set()
        assert await in_order == [False]
        assert _outcome(h).status == 'blocked'
        assert s.adv == []
        assert 'tip_adopted' not in {cause for _, cause in _cancel_causes(s)}


@pytest.mark.asyncio
@pytest.mark.timeout(DEEP_LANDING_SCENE_TEST_TIMEOUT)
class TestAdoptionOwnsTheVerifiesItClaims:
    async def test_the_adoptees_lease_leaves_its_entry_before_the_abort_is_sent(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verifies: VerifyTasks,
    ) -> None:
        s = await _scene(git_repo, tmp_path, monkeypatch)
        a = await _merged(s, '381')
        t = await _merged(s, '382', onto=_commit(a))
        abort_open = asyncio.Event()
        lease = _remote_lease('a-host', abort_open)
        a_verify = verifies.held(asyncio.Event(), _green(a))
        a_entry = s.frontier.append(a, verify_task=a_verify, lease=lease).entry
        assert a_entry is not None
        tip = _start_tip(s, s.frontier.append(t))

        await poll_responsive(lambda: _abort_sent(lease), label="the head's remote abort")

        assert a_entry.lease is None, 'finalize, the cascade and stop() must not see a lease adoption releases'
        assert a_entry.verify_task is a_verify, 'finalize must still wait for the cancelled verify'
        abort_open.set()
        await tip
        assert a_verify.cancelled()
        assert a_entry.verify_task is None
        assert await s.frontier.finalize_in_order() == [True, True]

    async def test_an_adopter_cancelled_mid_adoption_still_tears_its_claims_down(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verifies: VerifyTasks,
    ) -> None:
        s = await _scene(git_repo, tmp_path, monkeypatch)
        a = await _merged(s, '391')
        t = await _merged(s, '392', onto=_commit(a))
        abort_open = asyncio.Event()
        lease = _remote_lease('a-host', abort_open)
        a_verify = verifies.held(asyncio.Event(), _green(a))
        a_entry = s.frontier.append(a, verify_task=a_verify, lease=lease).entry
        assert a_entry is not None
        tip = _start_tip(s, s.frontier.append(t))
        await poll_responsive(lambda: _abort_sent(lease), label="the head's remote abort")

        tip.cancel()
        abort_open.set()
        await asyncio.wait([tip])

        assert tip.cancelled()
        assert a_verify.cancelled(), 'a claimed verify must not outlive an adopter cancelled mid-teardown'
        assert a_entry.verify_task is None
        assert a_entry.lease is None

    async def test_an_adopted_head_whose_verify_returns_runner_unavailable_lands_on_the_followers_verdict(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verifies: VerifyTasks,
    ) -> None:
        """The head's finalize already waits on its own verify, which the
        adoption's abort ends as RUNNER_UNAVAILABLE, as a transport death
        racing the adoption does (task 13291).  The abort's reply is held until
        that finalize is over, as the cancel RPC outlives the killed ssh."""
        s = await _scene(git_repo, tmp_path, monkeypatch)
        a = await _merged(s, '395')
        t = await _merged(s, '396', onto=_commit(a))
        verify_ends = asyncio.Event()
        abort_reply: asyncio.Future[int] = asyncio.get_running_loop().create_future()

        async def _abort_ending_the_verify() -> int:
            verify_ends.set()
            return await abort_reply

        a_verify = verifies.held(verify_ends, _runner_unavailable(a))
        a_slot = s.frontier.append(
            a, verify_task=a_verify, lease=_remote_lease_aborting_with('a-host', _abort_ending_the_verify),
        )
        t_slot = s.frontier.append(t)
        popped = s.frontier.pop_head()
        assert popped is a_slot.entry
        a_finalize = asyncio.ensure_future(s.frontier.finalize(popped))
        a_finalize.add_done_callback(lambda _: abort_reply.set_result(0))

        await _run_green_tip(s, t_slot)

        assert a_verify.result().status is InflightStatus.RUNNER_UNAVAILABLE
        assert await a_finalize is True, "the head lands on the follower's verdict, not re-merged"
        assert await s.frontier.finalize_in_order() == [True]
        assert [call[0] for call in s.adv] == [_commit(a), _commit(t)]
        assert _outcome(a).status == 'done'
        assert _outcome(a).vouched_by == _tip_verdict(t_slot)
        assert _cancel_causes(s) == [('395', 'tip_adopted')]
        assert _verified_task_ids(s) == ['396']
        assert not {EventType.verdict_voided, EventType.speculative_discard} & set(
            _events_for_task(s.db_path, '395')
        )

    @pytest.mark.parametrize('finalize_waits', [False, True])
    @pytest.mark.parametrize('cancel_lands', ['after_the_verify_returned', 'while_the_verify_unwinds'])
    async def test_a_verify_that_answers_blocked_while_its_abort_is_in_flight_never_lands(
        self, git_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        cancel_lands: str, finalize_waits: bool,
    ) -> None:
        """A's own verify errors between the adopter's claim and its cancel, so
        A's request is answered 'blocked' while A is on T's vouch (task 12864)."""
        s = await _scene(git_repo, tmp_path, monkeypatch)
        a = await _merged(s, '401')
        a.merge_wt = tmp_path / '_merge-401-verify'
        await _add_worktree(s, a.merge_wt, _commit(a))
        t = await _merged(s, '402', onto=_commit(a))

        async def _until_the_cancel_may_land() -> None:
            await asyncio.wait(
                [a.request.result] if cancel_lands == 'while_the_verify_unwinds' else [a_verify],
            )

        remote = _ErrsWhenAborted(_until_the_cancel_may_land)
        lease = HostLease(name=remote.name, runner=cast(Any, remote), is_local=False)
        a_slot = s.frontier.append(a, lease=lease)
        a_entry = a_slot.entry
        assert a_entry is not None
        a_verify = asyncio.ensure_future(s.worker.verify_dispatch.run_inflight_verify(
            a, lease, entry_slot=a_slot, verify_wt=a_entry.verify_wt,
        ))
        a_entry.verify_task = a_verify
        await wait_responsive(remote.started.wait(), label="A's remote verify under way")
        t_slot = s.frontier.append(t)
        waiting_finalize = (
            asyncio.ensure_future(s.frontier.finalize(s.frontier.pop_head())) if finalize_waits else None
        )

        await _run_green_tip(s, t_slot)

        assert a_entry.lands_on_vouch, "premise: T's green claimed A before A's verify answered"
        assert a_verify.cancelled() is (cancel_lands == 'while_the_verify_unwinds')
        finalized = (
            await s.frontier.finalize_in_order() if waiting_finalize is None else [await waiting_finalize]
        )
        assert finalized == [False]
        assert s.adv == [], "a request answered 'blocked' must not reach main"
        assert _outcome(a).status == 'blocked'
        assert not t.request.result.done(), "A's failure settles nothing for T"
        assert not a.merge_wt.exists(), 'the worktree the claim moved onto A is released'
