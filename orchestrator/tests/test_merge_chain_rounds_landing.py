"""Merge-chain rounds whose tip passed, ended by finalize or by the walk (task 10759, plans/merge-chain-visibility-prd.md §8.1).

A green tip lands its owner, then walks its links onto main; the round
settles once at the exit that ends that landing. Live lanes over a real tmp
repo (``_batch_state_scene.py``), four requests chained by a pinned batch
size, whose ``advance_main`` answers are scripted per call
(``_chain_rounds_scene.ScriptedAdvanceGitOps``). Everything is read through
request futures, ``lane.cancel_request`` and the events db. Every scene ends
with the operator audit over its events db (H21).

Advance number 1 is the owner's; the walk's links follow it, so advance 3 is
link 2's. Pushes of main count the same way.
"""
from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import pytest
from _batch_state_scene import (
    HoldingTreeVerifier,
    Running,
    deep_scene,
    first_call,
    first_verdict,
    observation_ids,
    red_with,
    running,
    task_request,
)
from _chain_rounds_scene import (
    Advance,
    RealAdvance,
    answering,
    audit_clean,
    behind_held_head,
    dead_base_scene,
    expire_chain_holds,
    expiring_scene,
    gate_parking_scene,
    lands_code,
    merge_verify_chain_ids,
    moving_main,
    owned_by,
    pushing,
    raising,
    scripted,
    settle_of,
    settled,
    started,
)
from _known_red_fakes import evidence, make_book
from _known_red_lane_scene import T_CHECK, T_FILE, on_scene, red_on_t_result
from _merge_lane_fakes import (
    FakeRemoteRunner,
    RestartScene,
    TreeKeyedRemote,
    TreeKeyedVerifier,
    commit_tree,
    healthy_verify_clock,
    lane_state,
    passes,
    pinned_batch_size,
)
from _scan_scene import T, event_rows, red_of, stacked
from _scene_git import commit
from shared.merge_chain import ChainRoundSettled, ChainRoundStarted

from orchestrator.event_store import EventType
from orchestrator.git_ops import AdvanceOutcome, MergeVerifyLeaseContended
from orchestrator.merge_lane.known_red import ArmSource, ClearReason
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import RunnerUnavailable

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_BATCH = ('S', 'B1', 'B2', 'B3')
_FOUR_FILES = frozenset(f'{name}.txt' for name in _BATCH)
_LINK_1, _LINK_2 = 2, 3


async def _requests(scene: RestartScene, *names: str) -> dict[str, Any]:
    return {name: await task_request(scene, name) for name in names}


async def _outcomes(run: Running, requests: dict[str, Any]) -> dict[str, str]:
    return {name: (await run.run.outcome(request)).status for name, request in requests.items()}


def _the_four(tree: frozenset[str]) -> bool:
    return tree == _FOUR_FILES


def _the_owner_alone(tree: frozenset[str]) -> bool:
    return tree == {'S.txt'}


def _finals(settle: ChainRoundSettled) -> list[str]:
    return [final.final.value for final in settle.finals]


def _first_round(scene: RestartScene, requests: dict[str, Any], *names: str) -> tuple[str, ChainRoundSettled]:
    """The scene's first round, checked to chain *names* as new members, and its one settle."""
    record = started(scene)[0]
    _assert_new_members(record, requests, *names)
    return record.chain_id, settle_of(scene, record.chain_id)


def _assert_new_members(record: ChainRoundStarted, requests: dict[str, Any], *names: str) -> None:
    assert record.owner == record.members[0]
    assert [member.request_id for member in record.members] == [requests[name].request_id for name in names]
    assert [member.kind.value for member in record.members] == ['new'] * len(names)


def _first_round_settled(scene: RestartScene) -> bool:
    rounds = started(scene)
    return bool(rounds) and any(settle.chain_id == rounds[0].chain_id for settle in settled(scene))


async def _walk(tmp_path: Path, script: dict[int, Advance]) -> tuple[RestartScene, dict[str, Any], dict[str, str]]:
    """S, B1, B2 and B3 chained under a green tip, landed with *script*'s advances, every outcome awaited."""
    scene = scripted(deep_scene(tmp_path), script)
    requests = await _requests(scene, *_BATCH)
    async with running(scene, TreeKeyedVerifier(red_with())) as run:
        run.put(*requests.values())
        outcomes = await _outcomes(run, requests)
    return scene, requests, outcomes


class TestAWholeWalk:
    """H1: every member lands."""

    async def test_h1_a_green_tip_lands_the_whole_round(self, tmp_path: Path) -> None:
        scene, requests, outcomes = await _walk(tmp_path, {})

        chain_id, settle = _first_round(scene, requests, *_BATCH)
        assert outcomes == dict.fromkeys(_BATCH, 'done')
        assert (settle.outcome.value, settle.built, settle.landed) == ('landed_whole', 4, 4)
        assert settle.stop is None and settle.vouched_by is None
        assert _finals(settle) == ['landed'] * 4
        assert merge_verify_chain_ids(scene, 'S')[0] == chain_id
        assert settle.observation_id == observation_ids(scene, 'S')[0]
        audit_clean(scene)


class TestAWalkCutShort:
    """H5-H9: the walk stops at link 2, so the round landed the owner and link 1."""

    async def test_h5_a_lost_cas_at_link_2_stops_the_walk(self, tmp_path: Path) -> None:
        scene, requests, outcomes = await _walk(tmp_path, {_LINK_2: answering(AdvanceOutcome('cas_failed'))})

        _, settle = _first_round(scene, requests, *_BATCH)
        assert outcomes == dict.fromkeys(_BATCH, 'done')
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 2, 'cas_not_advanced')
        assert _finals(settle) == ['landed', 'landed', 'restored', 'restored']
        audit_clean(scene)

    async def test_h6_a_queue_wide_advance_fault_at_link_2_halts_the_lane(self, tmp_path: Path) -> None:
        scene = scripted(deep_scene(tmp_path), {_LINK_2: answering(AdvanceOutcome('stash_failed'))})
        requests = await _requests(scene, *_BATCH)
        async with running(scene, TreeKeyedVerifier(red_with())) as run:
            run.put(*requests.values())
            landed = await _outcomes(run, {name: requests[name] for name in ('S', 'B1')})
            await run.run.until(lambda: _first_round_settled(scene), label='the round settled')
            halted = run.lane.is_wip_halted

        _, settle = _first_round(scene, requests, *_BATCH)
        assert landed == {'S': 'done', 'B1': 'done'}
        assert halted
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 2, 'halt_fault')
        audit_clean(scene)

    async def test_h7_a_contended_merge_verify_lane_at_link_2_stops_the_walk(self, tmp_path: Path) -> None:
        contended = MergeVerifyLeaseContended(tmp_path / 'lane.lock', 1.0)
        scene, requests, outcomes = await _walk(tmp_path, {_LINK_2: raising(contended)})

        _, settle = _first_round(scene, requests, *_BATCH)
        assert outcomes == dict.fromkeys(_BATCH, 'done')
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 2, 'lease_contended')
        audit_clean(scene)

    async def test_h8_a_raising_advance_at_link_2_stops_the_walk(self, tmp_path: Path) -> None:
        scene, requests, outcomes = await _walk(tmp_path, {_LINK_2: raising(RuntimeError('advance broke'))})

        _, settle = _first_round(scene, requests, *_BATCH)
        assert outcomes == dict.fromkeys(_BATCH, 'done')
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 2, 'link_raised')
        audit_clean(scene)

    async def test_h9_link_2_cancelled_while_the_tip_verifies_stops_the_walk(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        requests = await _requests(scene, *_BATCH)
        verifier = HoldingTreeVerifier(red_with(), hold=first_call(_the_four))
        async with running(scene, verifier) as run:
            run.put(*requests.values())
            await run.run.reaches(verifier.entered, label='the tip verify under way')
            run.lane.cancel_request(requests['B2'].request_id)
            verifier.release.set()
            outcomes = await _outcomes(run, {name: requests[name] for name in ('S', 'B1', 'B3')})

        _, settle = _first_round(scene, requests, *_BATCH)
        assert outcomes == dict.fromkeys(('S', 'B1', 'B3'), 'done')
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 2, 'link_abandoned')
        assert _finals(settle) == ['landed', 'landed', 'cancelled', 'restored']
        audit_clean(scene)


async def _landed_then_pop_conflict(real: RealAdvance) -> AdvanceOutcome:
    """Main advances, then restoring project_root's parked WIP conflicts."""
    landed = await real()
    assert landed.result == 'advanced'
    return AdvanceOutcome('pop_conflict', advanced_sha=landed.advanced_sha)


async def _on_main(scene: RestartScene) -> frozenset[str]:
    """Which of the four's files main holds now."""
    return _FOUR_FILES & await commit_tree(scene.git_ops.project_root, 'main')


class TestAPopConflictAfterTheAdvance:
    """An advance that answers ``pop_conflict`` moved main, so the record counts its member landed."""

    @pytest.mark.defect('review:10759:d4ecf14f0e4b')
    async def test_an_owner_whose_advance_pop_conflicts_landed(self, tmp_path: Path) -> None:
        scene = scripted(deep_scene(tmp_path), {1: _landed_then_pop_conflict})
        requests = await _requests(scene, *_BATCH)
        async with running(scene, TreeKeyedVerifier(red_with())) as run:
            run.put(*requests.values())
            owner = (await run.run.outcome(requests['S'])).status
            halted = run.lane.is_wip_halted

        _, settle = _first_round(scene, requests, *_BATCH)
        assert (owner, halted) == ('done_wip_recovery', True)
        assert await _on_main(scene) == {'S.txt'}
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 1, 'halt_fault')
        assert _finals(settle) == ['landed', 'restored', 'restored', 'restored']
        audit_clean(scene)

    @pytest.mark.defect('review:10759:d4ecf14f0e4b')
    async def test_an_abandoned_owner_whose_advance_pop_conflicts_landed(self, tmp_path: Path) -> None:
        requests: dict[str, Any] = {}

        async def abandoned_then_pop_conflict(real: RealAdvance) -> AdvanceOutcome:
            requests['S'].result.cancel()
            return await _landed_then_pop_conflict(real)

        scene = scripted(deep_scene(tmp_path), {1: abandoned_then_pop_conflict})
        requests.update(await _requests(scene, *_BATCH))
        async with running(scene, TreeKeyedVerifier(red_with())) as run:
            run.put(*requests.values())
            await run.run.until(lambda: _first_round_settled(scene), label='the round settled')

        _, settle = _first_round(scene, requests, *_BATCH)
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 1, 'halt_fault')
        audit_clean(scene)

    async def test_a_link_whose_advance_pop_conflicts_counts_as_landed(self, tmp_path: Path) -> None:
        scene = scripted(deep_scene(tmp_path), {_LINK_2: _landed_then_pop_conflict})
        requests = await _requests(scene, *_BATCH)
        async with running(scene, TreeKeyedVerifier(red_with())) as run:
            run.put(*requests.values())
            await run.run.until(lambda: _first_round_settled(scene), label='the round settled')

        _, settle = _first_round(scene, requests, *_BATCH)
        assert await _on_main(scene) == {'S.txt', 'B1.txt', 'B2.txt'}
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 3, 'halt_fault')
        assert _finals(settle) == ['landed', 'landed', 'landed', 'restored']
        audit_clean(scene)


class TestALinkThatRaisesAfterItsAdvance:
    """Main holds a link from its CAS on, whatever its post-advance gates then do."""

    @pytest.mark.defect('review:10759:a17ba58f9257')
    async def test_a_link_whose_push_raises_counts_as_landed(self, tmp_path: Path) -> None:
        holder: dict[str, RestartScene] = {}
        on_main_at_the_raise: list[frozenset[str]] = []

        async def raise_from_the_push() -> None:
            on_main_at_the_raise.append(await _on_main(holder['scene']))
            raise RuntimeError('push broke')

        scene = holder['scene'] = pushing(deep_scene(tmp_path), {_LINK_1: raise_from_the_push})
        requests = await _requests(scene, *_BATCH)
        async with running(scene, TreeKeyedVerifier(red_with())) as run:
            run.put(*requests.values())
            await _outcomes(run, requests)

        _, settle = _first_round(scene, requests, *_BATCH)
        assert on_main_at_the_raise == [{'S.txt', 'B1.txt'}]
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 2, 'link_raised')
        assert _finals(settle) == ['landed', 'landed', 'restored', 'restored']
        audit_clean(scene)


class TestAnExpiredReservation:
    """H10: the hold expires mid-verify and its links go back to the merger."""

    async def test_h10_a_link_taken_elsewhere_stops_the_walk(self, tmp_path: Path) -> None:
        scene = expiring_scene(tmp_path)
        requests = await _requests(scene, *_BATCH)
        verifier = HoldingTreeVerifier(red_with(), hold=first_call(_the_four))
        clock = healthy_verify_clock()
        async with running(scene, verifier, speculation_depth=2, clock=clock) as run:
            run.put(*requests.values())
            await run.run.reaches(verifier.entered, label='the tip verify under way')
            await expire_chain_holds(run, clock)
            await run.run.until(
                lambda: _awaiting_verify(run, requests['B1']), label='the merger took link 1 back from the expired hold',
            )
            verifier.release.set()
            outcomes = await _outcomes(run, requests)

        _, settle = _first_round(scene, requests, *_BATCH)
        assert outcomes == dict.fromkeys(requests, 'done')
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 1, 'link_taken_elsewhere')
        audit_clean(scene)

    async def test_h10_a_verdict_on_the_expired_tip_is_voided_naming_the_round_that_held_it(
        self, tmp_path: Path,
    ) -> None:
        scene = expiring_scene(tmp_path)
        requests = await _requests(scene, *_BATCH, 'X')
        four = [requests[name] for name in _BATCH]
        clock = healthy_verify_clock()
        async with behind_held_head(
            scene, four, [requests['X']], head_verdict=red_with(), speculation_depth=3, clock=clock,
        ) as ahead:
            (hold,) = ahead.run.lane.snapshot()['chain_reservations']
            await expire_chain_holds(ahead.run, clock)
            await ahead.run.run.until(
                lambda: _awaiting_verify(ahead.run, requests['B1']),
                label='the merger took link 1 back from the expired hold',
            )
            ahead.release_head.set()
            await ahead.run.run.until(lambda: _first_round_settled(scene), label='the round settled')
            ahead.release_batch.set()
            outcomes = await _outcomes(ahead.run, requests)

        chain_id, settle = _first_round(scene, requests, *_BATCH)
        assert outcomes == dict.fromkeys(requests, 'done')
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 1, 'link_taken_elsewhere')
        (voided,) = event_rows(scene, EventType.verdict_voided, 'X')
        assert (voided['point'], voided['dead_link']) == ('adoption', hold['tip'])
        assert voided['killer'] == {'site': 'chain_released', 'task_id': 'S', 'chain_id': chain_id}
        audit_clean(scene)


def _awaiting_verify(run: Running, request: Any) -> bool:
    return lane_state(run.lane, request.request_id) == 'awaiting_verify'


class TestAVerdictVoidedAtAdoption:
    """H11 and K6: a green tip whose base died, or whose known-red cover cleared, before its advance lands nothing."""

    async def test_h11_a_base_that_died_under_the_tip_verify_voids_its_verdict(self, tmp_path: Path) -> None:
        scene = dead_base_scene(tmp_path)
        requests = await _requests(scene, 'H', *_BATCH)
        four = [requests[name] for name in _BATCH]
        async with behind_held_head(scene, [requests['H']], four, head_verdict=red_with()) as ahead:
            ahead.release_head.set()
            head = (await ahead.run.run.outcome(requests['H'])).status
            settled_under_the_verify = settled(scene)
            ahead.release_batch.set()
            outcomes = await _outcomes(ahead.run, requests)

        chain_id, settle = _first_round(scene, requests, *_BATCH)
        assert (head, settled_under_the_verify) == ('done', [])
        assert outcomes == dict.fromkeys(requests, 'done')
        assert (settle.outcome.value, settle.built, settle.landed) == ('voided_at_adoption', 4, 0)
        assert _finals(settle) == ['restored'] * 4
        (voided,) = event_rows(scene, EventType.verdict_voided, 'S')
        assert (voided['point'], voided['chain_id']) == ('adoption', chain_id)
        assert voided['killer'] == {'site': 'gate_rebased', 'task_id': 'H', 'chain_id': None}
        audit_clean(scene)

    async def test_k6_a_pass_over_a_cleared_known_red_is_voided_at_adoption(self, tmp_path: Path) -> None:
        names = ('A', 'B', 'C', 'D')
        scene = on_scene(tmp_path / 'lane', chain_cap=4, merge_evidence=pinned_batch_size(4, scan='off'))
        commit(scene.config.project_root, 'Add the known-red test file', {T_FILE: 'def test_t(): pass\n'})
        book = (await make_book(tmp_path / 'book', mode='on')).book
        root = await scene.git_ops.get_main_sha()
        await book.arm([T_CHECK], first_red_sha=root, source=ArmSource.ROOT_CONTROL, evidence=evidence([T_CHECK], root))
        requests = await _requests(scene, *names)
        four = frozenset(f'{name}.txt' for name in names)
        verifier = HoldingTreeVerifier(
            first_verdict(red_on_t_result(), lambda _files: passes().result), hold=first_call(lambda tree: tree == four),
        )
        async with running(scene, verifier, known_red_book=book) as run:
            run.put(*requests.values())
            await run.run.reaches(verifier.entered, label='the tip verify over T under way')
            await book.clear(T_CHECK, reason=ClearReason.OPERATOR, by='operator', note='fixed by a direct commit')
            verifier.release.set()
            outcomes = await _outcomes(run, requests)

        _, settle = _first_round(scene, requests, *names)
        assert outcomes == dict.fromkeys(names, 'done')
        assert (settle.outcome.value, settle.landed) == ('voided_at_adoption', 0)
        assert _finals(settle) == ['restored'] * 4
        audit_clean(scene)


class TestAnOwnerThatDoesNotLand:
    """H12 and the abandoned owner: the tip passed but its owner never reached main."""

    async def test_h12_a_permanent_advance_failure_blocks_the_owner(self, tmp_path: Path) -> None:
        scene = scripted(deep_scene(tmp_path), {1: answering(AdvanceOutcome('conflict_markers'))})
        requests = await _requests(scene, *_BATCH)
        async with running(scene, TreeKeyedVerifier(red_with())) as run:
            run.put(*requests.values())
            owner = (await run.run.outcome(requests['S'])).status

        _, settle = _first_round(scene, requests, *_BATCH)
        assert owner == 'blocked'
        assert (settle.outcome.value, settle.fault, settle.landed) == ('head_not_landed', 'cas_exhausted', 0)
        assert _finals(settle) == ['blocked', 'restored', 'restored', 'restored']
        audit_clean(scene)

    @pytest.mark.defect('review:10759:c055d2198c6a')
    async def test_an_owner_whose_advance_raises_is_blocked(self, tmp_path: Path) -> None:
        scene = scripted(deep_scene(tmp_path), {1: raising(RuntimeError('advance broke'))})
        requests = await _requests(scene, *_BATCH)
        async with running(scene, TreeKeyedVerifier(red_with())) as run:
            run.put(*requests.values())
            owner = (await run.run.outcome(requests['S'])).status

        _, settle = _first_round(scene, requests, *_BATCH)
        assert owner == 'blocked'
        assert (settle.outcome.value, settle.fault, settle.landed) == ('aborted', 'finalize_raised', 0)
        assert _finals(settle) == ['blocked', 'restored', 'restored', 'restored']
        audit_clean(scene)

    async def test_an_owner_abandoned_at_its_advance_cancels_the_round(self, tmp_path: Path) -> None:
        requests: dict[str, Any] = {}

        async def abandon_then_fault(_real: Any) -> AdvanceOutcome:
            requests['S'].result.cancel()
            return AdvanceOutcome('stash_failed')

        scene = scripted(deep_scene(tmp_path), {1: abandon_then_fault})
        requests.update(await _requests(scene, *_BATCH))
        async with running(scene, TreeKeyedVerifier(red_with())) as run:
            run.put(*requests.values())
            await _outcomes(run, {name: requests[name] for name in _BATCH[1:]})

        _, settle = _first_round(scene, requests, *_BATCH)
        assert (settle.outcome.value, settle.cancel_cause, settle.landed) == ('cancelled', 'abandoned', 0)
        assert _finals(settle)[0] == 'cancelled'
        audit_clean(scene)


class TestAnOwnerLandedBySuccessor:
    """H18: the owner's CAS reports a rebase, but main already holds it."""

    async def test_h18_an_owner_main_already_holds_ends_the_round_at_the_owner(self, tmp_path: Path) -> None:
        async def landed_then_rebased(real: Any) -> AdvanceOutcome:
            landed = await real()
            return AdvanceOutcome(
                'rebased_pending_reverify', advanced_sha=landed.advanced_sha,
                rebased_from=landed.advanced_sha, rebased_onto=landed.advanced_sha,
            )

        scene, requests, outcomes = await _walk(tmp_path, {1: landed_then_rebased})

        _, settle = _first_round(scene, requests, *_BATCH)
        assert outcomes['S'] == 'done'
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 1, 'head_landed_by_successor')
        assert _finals(settle) == ['landed', 'restored', 'restored', 'restored']
        audit_clean(scene)


class TestAGateParkedOwner:
    """H16: main moved under the owner's CAS, so its rebased tree is gated."""

    async def test_h16_a_gate_that_decides_a_full_re_verify_ends_the_round(self, tmp_path: Path) -> None:
        scene = moving_main(deep_scene(tmp_path), lands_code)
        requests = await _requests(scene, *_BATCH)
        async with running(scene, TreeKeyedVerifier(red_with())) as run:
            run.put(*requests.values())
            outcomes = await _outcomes(run, requests)

        _, settle = _first_round(scene, requests, *_BATCH)
        assert outcomes == dict.fromkeys(_BATCH, 'done')
        assert (settle.outcome.value, settle.fault, settle.landed) == ('head_not_landed', 'rebased_at_gate', 0)
        assert _finals(settle) == ['restored'] * 4
        audit_clean(scene)

    async def test_h16_an_owner_parked_past_its_tip_budget_settles_when_its_gate_goes_red(
        self, tmp_path: Path,
    ) -> None:
        scene = gate_parking_scene(tmp_path)
        requests = await _requests(scene, *_BATCH)
        verifier = HoldingTreeVerifier(red_of(T, where=_the_owner_alone), hold=_the_owner_alone)
        clock = healthy_verify_clock()
        async with running(scene, verifier, clock=clock) as run:
            run.put(*requests.values())
            await run.run.reaches(verifier.entered, label="S's gate under way")
            clock.time = max(clock.time, started(scene)[0].tip_budget_deadline_ts)
            slept = len(clock.sleeps)
            await run.run.until(
                lambda: len(clock.sleeps) > slept + 2, label="the lane's periodic loops ran past the tip budget",
            )
            parked, settled_while_parked = lane_state(run.lane, requests['S'].request_id), settled(scene)
            audit_clean(scene)
            verifier.release.set()
            outcomes = await _outcomes(run, requests)

        _, settle = _first_round(scene, requests, *_BATCH)
        assert (parked, settled_while_parked) == ('gate_reverify', [])
        assert outcomes == {'S': 'blocked', **dict.fromkeys(_BATCH[1:], 'done')}
        assert (settle.outcome.value, settle.fault, settle.landed) == ('head_not_landed', 'gate_red', 0)
        assert _finals(settle) == ['blocked', 'restored', 'restored', 'restored']
        audit_clean(scene)


class TestAnAdoptedRound:
    """H19b: a later green verify whose tree contains the round lands it on its verdict."""

    async def test_h19b_a_round_adopted_by_a_containing_green_lands_whole_vouched_by_its_adopter(
        self, tmp_path: Path,
    ) -> None:
        scene = deep_scene(tmp_path)
        head = await _requests(scene, *_BATCH)
        batch = await _requests(scene, 'C1', 'C2', 'C3', 'C4')
        green = red_with()
        async with stacked(
            scene, list(head.values()), list(batch.values()), TreeKeyedVerifier(green), None,
            head_verdict=green, merge_evidence=pinned_batch_size(4),
        ) as ahead:
            outcomes = await _outcomes(ahead.run, {**head, **batch})
            ahead.release_head.set()

        head_round = owned_by(scene, 'S')[0]
        _assert_new_members(head_round, head, *_BATCH)
        settle = settle_of(scene, head_round.chain_id)
        assert outcomes == dict.fromkeys(outcomes, 'done')
        assert (settle.outcome.value, settle.landed) == ('landed_whole', 4)
        assert settle.vouched_by == batch['C1'].request_id
        audit_clean(scene)

    async def test_an_adopted_round_cut_off_after_its_owner_landed_names_its_adopter(self, tmp_path: Path) -> None:
        async def raise_from_the_push() -> None:
            raise RuntimeError('push broke')

        scene = pushing(deep_scene(tmp_path), {1: raise_from_the_push})
        head = await _requests(scene, *_BATCH)
        batch = await _requests(scene, 'C1', 'C2', 'C3', 'C4')
        green = red_with()
        async with stacked(
            scene, list(head.values()), list(batch.values()), TreeKeyedVerifier(green), None,
            head_verdict=green, merge_evidence=pinned_batch_size(4),
        ) as ahead:
            await ahead.run.run.until(lambda: _first_round_settled(scene), label='the round settled')
            ahead.release_head.set()

        _, settle = _first_round(scene, head, *_BATCH)
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 1, 'walk_interrupted')
        assert (settle.vouched_by, settle.observation_id) == (batch['C1'].request_id, None)
        audit_clean(scene)


Ending = Callable[[VerifyResult], VerifyResult]
"""How a cancelled verify ends, given the result it would have returned."""


def _lost(_result: VerifyResult) -> VerifyResult:
    raise RunnerUnavailable('the connection to ahead-host was lost')


def _finished(result: VerifyResult) -> VerifyResult:
    return result


class RemoteEndingWhenCancelled(TreeKeyedRemote):
    """A remote host holding every verify, whose ``cancel_verify`` answers only once ``reply`` is set.

    The cancel first ends the held verify by *ending*; without one the verify stays held.
    """

    def __init__(self, repo: Path, *, ending: Ending | None) -> None:
        self.entered, self.gone = asyncio.Event(), asyncio.Event()
        self.cancelled, self.reply = asyncio.Event(), asyncio.Event()
        self.ending = ending
        super().__init__(
            'ahead-host', repo, verdict=red_with(), hold=lambda _files: True, release=self.gone, entered=self.entered,
        )

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> VerifyResult:
        result = await super().run_merge_verify(merge_sha, spec)
        return result if self.ending is None else self.ending(result)

    async def cancel_verify(self) -> int:
        self.cancelled.set()
        if self.ending is not None:
            self.gone.set()
        await self.reply.wait()
        return await super().cancel_verify()


class TestAnAdoptionWhoseCancelIsUnderWay:
    """The round is claimed by a containing green verify while its own verify is still being torn down."""

    @staticmethod
    @contextlib.asynccontextmanager
    async def _claimed(
        scene: RestartScene, *, ending: Ending | None,
    ) -> AsyncIterator[tuple[dict[str, Any], dict[str, Any], Running, RemoteEndingWhenCancelled]]:
        """The four held on a remote and C1's batch green on top of them, yielded once the adoption cancels the four."""
        head = await _requests(scene, *_BATCH)
        batch = await _requests(scene, 'C1', 'C2', 'C3', 'C4')
        remote = RemoteEndingWhenCancelled(scene.git_ops.project_root, ending=ending)
        async with running(
            scene, TreeKeyedVerifier(red_with()), speculation_depth=2, remote_runners=[remote],
        ) as run:
            try:
                run.put(*head.values(), *batch.values())
                await run.run.reaches(remote.cancelled, label="the adoption cancelling the four's verify")
                yield head, batch, run, remote
            finally:
                remote.reply.set()

    @pytest.mark.defect('review:10759:9f28215bd15a')
    async def test_a_host_lost_to_the_adoption_s_cancel_still_lands_the_round_whole(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        async with self._claimed(scene, ending=_lost) as (head, batch, run, remote):
            landed = await _outcomes(run, head)
            remote.reply.set()
            await _outcomes(run, batch)

        settle = settle_of(scene, owned_by(scene, 'S')[0].chain_id)
        assert landed == dict.fromkeys(_BATCH, 'done')
        assert (settle.outcome.value, settle.landed) == ('landed_whole', 4)
        assert settle.vouched_by == batch['C1'].request_id
        audit_clean(scene)

    async def test_a_round_whose_own_verify_still_passes_has_no_voucher(self, tmp_path: Path) -> None:
        scene = scripted(deep_scene(tmp_path), {1: _landed_then_pop_conflict})
        async with self._claimed(scene, ending=_finished) as (head, _batch, run, _remote):
            await run.run.until(lambda: _first_round_settled(scene), label='the round settled')

        _, settle = _first_round(scene, head, *_BATCH)
        assert (settle.outcome.value, settle.landed, settle.stop) == ('landed_prefix', 1, 'halt_fault')
        assert (settle.vouched_by, settle.observation_id) == (None, observation_ids(scene, 'S')[0])
        audit_clean(scene)

    async def test_a_stop_records_what_an_adopted_round_landed(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        async with self._claimed(scene, ending=None) as (_head, _batch, run, remote):
            stopping = asyncio.create_task(run.lane.stop())
            await run.run.until(lambda: _first_round_settled(scene), label='the round settled')
            remote.reply.set()
            await stopping

        settle = settle_of(scene, owned_by(scene, 'S')[0].chain_id)
        assert settle.landed == len(await _on_main(scene))
        audit_clean(scene)


class TestALostHost:
    """A chain tip whose remote host dies with no containing green: the round is aborted, and lands later as another."""

    async def test_an_unreachable_remote_aborts_the_round(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        requests = await _requests(scene, *_BATCH)
        remote = FakeRemoteRunner('ahead-host', unreachable=True)
        async with running(
            scene, TreeKeyedVerifier(red_with()), speculation_depth=2, remote_runners=[remote],
        ) as run:
            run.put(*requests.values())
            outcomes = await _outcomes(run, requests)

        _, settle = _first_round(scene, requests, *_BATCH)
        assert remote.calls
        assert outcomes == dict.fromkeys(_BATCH, 'done')
        assert (settle.outcome.value, settle.fault, settle.landed) == ('aborted', 'runner_unavailable', 0)
        assert _finals(settle) == ['restored'] * 4
        audit_clean(scene)
