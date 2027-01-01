"""Merge-chain rounds ended by a canceller or by shutdown (task 10759, plans/merge-chain-visibility-prd.md §8.1).

A round whose owner stands behind a failed or re-anchored head is cancelled
with it; a stopping lane ends every round it has not finished landing, and a
round whose walk is under way is settled by that walk, never by the stop.
Live lanes over a real tmp repo (``_batch_state_scene.py``), four requests
chained by a pinned batch size, read through request futures, ``snapshot()``
and the events db (``_chain_rounds_scene.py``). Every scene but the failed
record's (H20) ends with the operator audit over its events db (H21).

Advance number 1 of main is the first head's, and so is push number 1.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import logging
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
from _batch_state_scene import (
    HoldingTreeVerifier,
    Running,
    deep_scene,
    red_with,
    running,
    task_request,
)
from _chain_rounds_scene import (
    Advance,
    RealAdvance,
    audit_clean,
    owned_by,
    pushing,
    rejected,
    scripted,
    settle_of,
    settled,
    started,
)
from _merge_deep_scene import _worktree_names
from _merge_lane_fakes import (
    LaneRun,
    RestartScene,
    TreeKeyedRemote,
    TreeKeyedVerifier,
    TreeTest,
    TreeVerdict,
    commit_tree,
    make_lane,
    running_lane,
    slot_states,
)
from _scene_git import commit
from shared.merge_chain import ChainRoundSettled

from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import AdvanceOutcome, GitOps
from orchestrator.merge_lane.queue_store import MergeQueueStore

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_BATCH = ('S', 'B1', 'B2', 'B3')
_FOUR_FILES = frozenset(f'{name}.txt' for name in _BATCH)
_LINK_1 = 2


async def _requests(scene: RestartScene, *names: str) -> dict[str, Any]:
    return {name: await task_request(scene, name) for name in names}


async def _outcomes(run: Running, requests: dict[str, Any]) -> dict[str, str]:
    return {name: (await run.run.outcome(request)).status for name, request in requests.items()}


def _the_four(tree: frozenset[str]) -> bool:
    return tree == _FOUR_FILES


def _finals(settle: ChainRoundSettled) -> list[str]:
    return [final.final.value for final in settle.finals]


def _first_settle(scene: RestartScene, requests: dict[str, Any]) -> ChainRoundSettled:
    """The one settle of S's first round, checked to chain the four."""
    record = owned_by(scene, 'S')[0]
    assert [member.request_id for member in record.members] == [requests[name].request_id for name in _BATCH]
    return settle_of(scene, record.chain_id)


async def _landed_members(scene: RestartScene) -> int:
    """How many of the four main holds now."""
    return len(_FOUR_FILES & await commit_tree(scene.git_ops.project_root, 'main'))


class TestARoundBehindAHeadThatMoves:
    """H13 and the gate re-anchor: the round is stacked on H's unlanded merge."""

    @staticmethod
    @contextlib.asynccontextmanager
    async def _stacked_on_h(
        scene: RestartScene, *, h_verdict: TreeVerdict,
    ) -> AsyncIterator[tuple[Running, dict[str, Any]]]:
        """H verified on a remote with *h_verdict* while the four's tip verify, stacked on it, is held
        locally; yields once H's verdict has ended the four's round, with nothing held any more."""
        h_entered, h_release = asyncio.Event(), asyncio.Event()
        remote = TreeKeyedRemote(
            'ahead-host', scene.git_ops.project_root, verdict=h_verdict,
            hold=lambda files: files == {'H.txt'}, release=h_release, entered=h_entered,
        )
        verifier = HoldingTreeVerifier(red_with(), hold=lambda files: files == _FOUR_FILES | {'H.txt'})
        requests = await _requests(scene, 'H', *_BATCH)
        async with running(scene, verifier, speculation_depth=2, remote_runners=[remote]) as run:
            run.put(requests['H'])
            await run.run.reaches(h_entered, label="H's verify under way on the remote")
            run.put(*(requests[name] for name in _BATCH))
            await run.run.reaches(verifier.entered, label="the four's tip verify under way on H")
            h_release.set()
            await run.run.until(lambda: bool(settled(scene)), label="the four's round settled")
            verifier.release.set()
            yield run, requests

    async def test_h13_a_failed_head_cascades_onto_the_round(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        async with self._stacked_on_h(scene, h_verdict=red_with('H')) as (run, requests):
            outcomes = await _outcomes(run, requests)

        settle = _first_settle(scene, requests)
        assert outcomes == {'H': 'blocked', **dict.fromkeys(_BATCH, 'done')}
        assert (settle.outcome.value, settle.cancel_cause, settle.built) == ('cancelled', 'cascade', 4)
        assert _finals(settle) == ['restored'] * 4
        audit_clean(scene)

    async def test_a_head_landing_rebased_re_anchors_the_round(self, tmp_path: Path) -> None:
        holder: dict[str, RestartScene] = {}

        async def main_moves_first(real: RealAdvance) -> AdvanceOutcome:
            commit(holder['scene'].config.project_root, 'Foreign landing', {'foreign/module.py': 'X = 1\n'})
            return await real()

        scene = holder['scene'] = scripted(deep_scene(tmp_path), {1: main_moves_first})
        async with self._stacked_on_h(scene, h_verdict=red_with()) as (run, requests):
            outcomes = await _outcomes(run, requests)

        settle = _first_settle(scene, requests)
        assert outcomes == dict.fromkeys(requests, 'done')
        assert (settle.outcome.value, settle.cancel_cause, settle.built) == ('cancelled', 'gate_reanchor', 4)
        assert _finals(settle) == ['restored'] * 4
        audit_clean(scene)


class HeldChainBuildGitOps(GitOps):
    """The real GitOps, whose ``acquire_spec_lane`` sets ``building`` and then waits for ever."""

    def __init__(self, config: Any, project_root: Path) -> None:
        super().__init__(config, project_root)
        self.building = asyncio.Event()

    async def acquire_spec_lane(self, merge_commit: str) -> tuple[Path, bool]:
        self.building.set()
        await asyncio.Event().wait()
        return await super().acquire_spec_lane(merge_commit)


class TestAStopBeforeTheTipPassed:
    """H15: a stopping lane settles a round that has not reached its walk as shutdown."""

    async def test_a_stop_during_the_build_leaves_the_round_unbuilt(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        git_ops = HeldChainBuildGitOps(scene.git_ops.config, scene.git_ops.project_root)
        scene = dataclasses.replace(scene, git_ops=git_ops)
        requests = await _requests(scene, *_BATCH)
        async with running(scene, TreeKeyedVerifier(red_with())) as run:
            run.put(*requests.values())
            await run.run.reaches(git_ops.building, label='the chain build under way')
            await run.lane.stop()

        settle = _first_settle(scene, requests)
        assert len(started(scene)) == 1
        assert (settle.outcome.value, settle.built, settle.landed) == ('shutdown', None, 0)
        assert _finals(settle) == ['restored', 'not_built', 'not_built', 'not_built']
        audit_clean(scene)

    async def test_h15_a_stop_during_the_tip_verify_is_a_shutdown(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        requests = await _requests(scene, *_BATCH)
        verifier = HoldingTreeVerifier(red_with(), hold=_the_four)
        async with running(scene, verifier) as run:
            run.put(*requests.values())
            await run.run.reaches(verifier.entered, label='the tip verify under way')
            await run.lane.stop()

        settle = _first_settle(scene, requests)
        assert (settle.outcome.value, settle.built, settle.landed) == ('shutdown', 4, 0)
        assert _finals(settle) == ['restored'] * 4
        audit_clean(scene)

    async def test_a_cancelled_run_settles_the_round_once_and_the_later_stop_adds_nothing(
        self, tmp_path: Path,
    ) -> None:
        scene = deep_scene(tmp_path)
        requests = await _requests(scene, *_BATCH)
        verifier = HoldingTreeVerifier(red_with(), hold=_the_four)
        async with _killable(scene, verifier) as run:
            run.put(*requests.values())
            await run.run.reaches(verifier.entered, label='the tip verify under way')
            await _kill(run)
            settled_by_run_s_exit = _first_settle(scene, requests)
            await run.lane.stop()

        assert (settled_by_run_s_exit.outcome.value, settled_by_run_s_exit.built) == ('shutdown', 4)
        assert settled(scene) == [settled_by_run_s_exit]
        audit_clean(scene)


class SlowToCancel(TreeKeyedRemote):
    """A remote host, green on every tree, whose ``cancel_verify`` answers only once ``reply`` is set.

    A verify whose tree *hold* selects waits for ``finish``: one that finishes
    while its cancel is being answered still returns its verdict.
    """

    def __init__(self, repo: Path, *, hold: TreeTest) -> None:
        self.held, self.finish = asyncio.Event(), asyncio.Event()
        self.cancelled, self.reply = asyncio.Event(), asyncio.Event()
        super().__init__('slow-host', repo, verdict=red_with(), hold=hold, release=self.finish, entered=self.held)

    async def cancel_verify(self) -> int:
        self.cancelled.set()
        await self.reply.wait()
        return await super().cancel_verify()


class TestAnOwnerThatLandsWhileTheLaneStops:
    """A stop that is still cancelling a remote verify leaves the loop free to land an owner."""

    @staticmethod
    @contextlib.asynccontextmanager
    async def _stopping(run: Running, remote: SlowToCancel) -> AsyncIterator[None]:
        """The lane's ``stop()``, waiting on *remote*'s cancel for the block and finished after it."""
        stopping = asyncio.create_task(run.lane.stop())
        try:
            await run.run.reaches(remote.cancelled, label='the stop cancelling the remote verify')
            yield
        finally:
            remote.reply.set()
            await stopping

    @pytest.mark.defect('review:10759:0d488963cb9a')
    async def test_a_tip_that_passes_while_its_cancel_is_answered_lands_its_owner(self, tmp_path: Path) -> None:
        owner_advance = ToldAdvance()
        scene = scripted(deep_scene(tmp_path), {1: owner_advance})
        requests = await _requests(scene, *_BATCH)
        remote = SlowToCancel(scene.git_ops.project_root, hold=_the_four)
        async with running(scene, TreeKeyedVerifier(red_with()), remote_runners=[remote]) as run:
            run.put(*requests.values())
            await run.run.reaches(remote.held, label='the tip verify under way on the remote')
            async with self._stopping(run, remote):
                remote.finish.set()
                await run.run.reaches(owner_advance.done, label='S on main')

        settle = _first_settle(scene, requests)
        assert settle.landed == await _landed_members(scene) == 1
        assert settle.outcome.value == 'landed_prefix'
        audit_clean(scene)

    @pytest.mark.defect('review:10759:0d488963cb9a')
    async def test_a_passed_round_behind_a_head_mid_advance_lands_its_owner(self, tmp_path: Path) -> None:
        head_advance, owner_advance = HeldAdvance(), ToldAdvance()
        scene = scripted(deep_scene(tmp_path), {1: head_advance, 2: owner_advance})
        requests = await _requests(scene, 'H', *_BATCH, 'X')
        repo = scene.git_ops.project_root
        h_held, four_held, four_finish = asyncio.Event(), asyncio.Event(), asyncio.Event()
        remote = SlowToCancel(repo, hold=lambda files: 'X.txt' in files)
        hosts = [
            TreeKeyedRemote(
                'h-host', repo, verdict=red_with(), hold=lambda files: files == {'H.txt'},
                release=asyncio.Event(), entered=h_held,
            ),
            TreeKeyedRemote(
                'four-host', repo, verdict=red_with(), hold=lambda files: files == _FOUR_FILES | {'H.txt'},
                release=four_finish, entered=four_held,
            ),
            remote,
        ]
        async with running(scene, TreeKeyedVerifier(red_with()), speculation_depth=3, remote_runners=hosts) as run:
            run.put(requests['H'])
            await run.run.reaches(h_held, label="H's verify under way")
            run.put(*(requests[name] for name in _BATCH))
            await run.run.reaches(four_held, label="the four's tip verify under way on H")
            run.put(requests['X'])
            await run.run.reaches(remote.held, label="X's verify under way on the slow host")
            four_finish.set()
            await run.run.reaches(head_advance.entered, label="H, adopted by the four's green tip, at its advance")
            async with self._stopping(run, remote):
                head_advance.release.set()
                await run.run.reaches(owner_advance.done, label='S on main')

        settle = _first_settle(scene, requests)
        assert settle.landed == await _landed_members(scene) == 1
        assert settle.outcome.value == 'landed_prefix'
        audit_clean(scene)


class ToldAdvance:
    """The real advance, which sets ``done`` once main has moved."""

    def __init__(self) -> None:
        self.done = asyncio.Event()

    async def __call__(self, real: RealAdvance) -> AdvanceOutcome:
        outcome = await real()
        assert outcome.result == 'advanced'
        self.done.set()
        return outcome


class HeldAdvance:
    """A scripted advance that sets ``entered`` and waits for ``release`` before it really advances."""

    def __init__(self) -> None:
        self.entered, self.release = asyncio.Event(), asyncio.Event()

    async def __call__(self, real: RealAdvance) -> AdvanceOutcome:
        self.entered.set()
        await self.release.wait()
        return await real()


class TestAStopDuringTheWalk:
    """H15b: the record says what landed, never shutdown.

    The stop drains the lane's buffers and outwaits its own timeout while the
    walk's first link is held mid-advance.
    """

    @staticmethod
    @contextlib.asynccontextmanager
    async def _stopped_mid_walk(tmp_path: Path) -> AsyncIterator[tuple[RestartScene, dict[str, Any], Running, HeldAdvance]]:
        held = HeldAdvance()
        script: dict[int, Advance] = {_LINK_1: held}
        scene = scripted(deep_scene(tmp_path), script)
        requests = await _requests(scene, *_BATCH)
        async with _killable(scene, TreeKeyedVerifier(red_with())) as run:
            run.put(*requests.values())
            await run.run.reaches(held.entered, label="the walk's first link advance under way")
            await run.lane.stop()
            assert settled(scene) == [], 'the stop settled a round its walk had not finished'
            yield scene, requests, run, held

    @pytest.mark.timing(reason='stop() outlives its own _shutdown_timeout while a walk is held')
    async def test_h15b_a_link_released_after_the_stop_lands_and_ends_the_walk(self, tmp_path: Path) -> None:
        async with self._stopped_mid_walk(tmp_path) as (scene, requests, run, held):
            held.release.set()
            await run.run.task

        settle = _first_settle(scene, requests)
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 2, 'link_taken_elsewhere')
        assert await _landed_members(scene) == 2
        audit_clean(scene)

    @pytest.mark.timing(reason='stop() outlives its own _shutdown_timeout while a walk is held')
    async def test_h15b_a_walk_cut_off_by_cancellation_keeps_what_it_landed(self, tmp_path: Path) -> None:
        async with self._stopped_mid_walk(tmp_path) as (scene, requests, run, _held):
            await _kill(run)

        settle = _first_settle(scene, requests)
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 1, 'walk_interrupted')
        assert await _landed_members(scene) == 1
        audit_clean(scene)


class TestARunCancelledAfterALinkAdvanced:
    """H15b: a walk cut off in a link's post-advance gates counts that link, which main already holds."""

    @pytest.mark.defect('review:10759:a17ba58f9257')
    async def test_a_link_held_at_its_push_counts_as_landed(self, tmp_path: Path) -> None:
        pushing_link_1 = asyncio.Event()

        async def hold_the_push() -> None:
            pushing_link_1.set()
            await asyncio.Event().wait()

        scene = pushing(deep_scene(tmp_path), {_LINK_1: hold_the_push})
        requests = await _requests(scene, *_BATCH)
        async with _killable(scene, TreeKeyedVerifier(red_with())) as run:
            run.put(*requests.values())
            await run.run.reaches(pushing_link_1, label="the walk's first link at its push")
            await _kill(run)

        settle = _first_settle(scene, requests)
        assert await _landed_members(scene) == 2
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 2, 'walk_interrupted')
        assert _finals(settle) == ['landed', 'landed', 'restored', 'restored']
        audit_clean(scene)


class UnwritableSettles(EventStore):
    """The real EventStore, whose ``emit`` raises for a round settle alone."""

    def emit(self, event_type: EventType, **fields: Any) -> int | None:
        if event_type is EventType.merge_chain_round_settled:
            raise OSError('the settle could not be written')
        return super().emit(event_type, **fields)


class TestARecordThatCannotBeWritten:
    """H20, the lane half: a failed record never holds up a landing or a release."""

    async def test_h20_a_failed_settle_is_loud_and_the_lane_drains_as_usual(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        scene = deep_scene(tmp_path)
        requests = await _requests(scene, *_BATCH)
        worktrees_before = await _worktree_names(scene.git_ops)
        queue: asyncio.Queue[Any] = asyncio.Queue()
        lane = make_lane(
            scene.git_ops, queue, verifier=TreeKeyedVerifier(red_with()),
            event_store=UnwritableSettles(scene.events_db, 'first'), merge_store=MergeQueueStore(scene.journal),
            merge_evidence=scene.config.merge_evidence, speculation_depth=1, remote_runners=[],
        )
        with caplog.at_level(logging.WARNING):
            async with running_lane(lane) as lane_run:
                run = Running(lane, queue, lane_run)
                run.put(*requests.values())
                outcomes = await _outcomes(run, requests)
                await lane_run.until(lambda: not lane.snapshot()['entries'], label='the lane drained')
                hosts, snapshot = slot_states(lane), lane.snapshot()
                violations = lane.two_layer_invariants(await scene.git_ops.get_main_sha())
                worktrees_after = await _worktree_names(scene.git_ops)

        assert len(started(scene)) == 1
        assert settled(scene) == []
        (reject,) = rejected(scene)
        assert reject.record_type == 'merge_chain_round_settled'
        assert any(
            record.levelno == logging.WARNING and 'merge_chain_round_settled' in record.getMessage()
            for record in caplog.records
        )
        assert outcomes == dict.fromkeys(_BATCH, 'done')
        assert set(hosts.values()) == {'free'}
        assert snapshot['chain_reservations'] == []
        assert violations == []
        assert worktrees_after == worktrees_before


@contextlib.asynccontextmanager
async def _killable(scene: RestartScene, verifier: TreeKeyedVerifier) -> AsyncIterator[Running]:
    """``running``, except that the block may ``_kill`` the lane's ``run()``."""
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = scene.lane(queue, run_id='first', verifier=verifier, speculation_depth=1, remote_runners=[])
    task = asyncio.create_task(lane.run())
    try:
        yield Running(lane, queue, LaneRun(task))
    finally:
        await lane.stop()
        await asyncio.wait({task})
    if not task.cancelled():
        task.result()


async def _kill(run: Running) -> None:
    """Cancel the lane's ``run()`` and wait for it to end."""
    run.run.task.cancel()
    await asyncio.wait({run.run.task})
