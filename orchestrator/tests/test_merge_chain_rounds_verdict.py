"""Merge-chain rounds that end at the build or at the tip verdict (task 10759, plans/merge-chain-visibility-prd.md §8.1).

A dispatch that plans a deep chain mints a round; the round settles once, here
when the build declines, when the tip verdict is red or shows nothing, or when
the in-flight verify is abandoned, halted, dead or raises. Live lanes over a
real tmp repo (``_batch_state_scene.py``), four requests chained by a pinned
batch size, read through request futures, ``lane.cancel_request``,
``lane.operator_halt`` and the events db (``_chain_rounds_scene.py``). Every
scene ends with the operator audit over its events db (H21).

Only the chain-tip screen's scenes land a green chain by its walk; the
walk's own ends are test_merge_chain_rounds_landing.py's rows.
"""
from __future__ import annotations

import dataclasses
from pathlib import Path
from typing import Any

import pytest
from _batch_state_scene import (
    HoldingTreeVerifier,
    Running,
    batch_rows,
    deep_scene,
    first_call,
    first_verdict,
    observation_ids,
    red_with,
    running,
    task_request,
)
from _chain_rounds_scene import (
    audit_clean,
    merge_verify_chain_ids,
    owned_by,
    settle_of,
    settled,
    started,
)
from _known_red_fakes import ByCheckRunner, make_book
from _known_red_lane_scene import U, on_scene, red_on_t_result
from _merge_lane_fakes import (
    FakeClock,
    RestartScene,
    TreeKeyedVerifier,
    branch_merge_request,
    lane_timing,
    passes,
    pinned_batch_size,
    times_out,
)
from _scan_scene import T, red_on, scan_runner, scanning, stacked
from shared.merge_chain import ChainRoundSettled, ChainRoundStarted

from orchestrator.merge_lane.chain_screen import KEEP_CHAIN, ChainScreenDecision, TruncateChain
from orchestrator.merge_lane.screen import Proceed, ScreenDecision
from orchestrator.verify import VerifyResult

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_BATCH = ('S', 'B1', 'B2', 'B3')
_FOUR_FILES = frozenset(f'{name}.txt' for name in _BATCH)


async def _requests(scene: RestartScene, *names: str) -> dict[str, Any]:
    return {name: await task_request(scene, name) for name in names}


async def _outcomes(run: Running, requests: dict[str, Any]) -> dict[str, str]:
    return {name: (await run.run.outcome(request)).status for name, request in requests.items()}


def _the_four(tree: frozenset[str]) -> bool:
    return tree == _FOUR_FILES


def _finals(settle: ChainRoundSettled) -> list[str]:
    return [final.final.value for final in settle.finals]


def _assert_four_new_members(record: ChainRoundStarted, requests: dict[str, Any], *names: str) -> None:
    assert record.owner == record.members[0]
    assert [member.request_id for member in record.members] == [requests[name].request_id for name in names]
    assert [member.kind.value for member in record.members] == ['new'] * 4


def _first_round(scene: RestartScene, requests: dict[str, Any], *names: str) -> tuple[str, ChainRoundSettled]:
    """The scene's first round, checked to chain *names* as new members, and its one settle."""
    record = started(scene)[0]
    _assert_four_new_members(record, requests, *names)
    return record.chain_id, settle_of(scene, record.chain_id)


class TestTheBuildDeclines:
    """H2 and H4: a first link that conflicts builds nothing."""

    @staticmethod
    async def _conflicting(scene: RestartScene) -> dict[str, Any]:
        """S, B1 adding S's own file with other content, B2 and B3."""
        requests = {'S': await task_request(scene, 'S')}
        requests['B1'] = await branch_merge_request(scene.git_ops, scene.config, 'B1', filename='S.txt')
        requests.update(await _requests(scene, 'B2', 'B3'))
        return requests

    async def test_h2_no_link_builds_so_every_member_is_not_built(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        requests = await self._conflicting(scene)
        async with running(scene, TreeKeyedVerifier(red_with('B3'))) as run:
            run.put(*requests.values())
            await _outcomes(run, requests)

        _, settle = _first_round(scene, requests, *_BATCH)
        assert settle.outcome.value == 'build_declined'
        assert settle.built is None
        assert _finals(settle) == ['not_built'] * 4
        audit_clean(scene)

    async def test_h4_the_owner_s_solo_red_verify_leaves_the_round_build_declined(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        requests = await self._conflicting(scene)
        async with running(scene, TreeKeyedVerifier(red_with('S', 'B3'))) as run:
            run.put(*requests.values())
            outcomes = await _outcomes(run, requests)

        _, settle = _first_round(scene, requests, *_BATCH)
        assert outcomes['S'] == 'blocked'
        assert settle.outcome.value == 'build_declined'
        assert settle.observation_id is None
        assert merge_verify_chain_ids(scene, 'S') == [None]
        audit_clean(scene)


@dataclasses.dataclass
class CutsTheFirstChain:
    """A merge screen that passes every item and cuts the first built chain to *keep* links."""

    keep: int
    cut: bool = False

    async def screen_item(self, **_item: Any) -> ScreenDecision:
        return Proceed()

    async def screen_chain(self, **_chain: Any) -> ChainScreenDecision:
        if self.cut:
            return KEEP_CHAIN
        self.cut = True
        return TruncateChain(self.keep, ('inline_suppressions',))


class TestTheScreenCutsTheChain:
    """The chain-tip screen (merge_lane/chain_screen.py): a chain cut to nothing is a declined build, a partial cut a truncated round."""

    @staticmethod
    async def _cut_to(tmp_path: Path, keep: int) -> ChainRoundSettled:
        """The first round's settle once the screen cut its chain to *keep* links and every member landed."""
        scene = deep_scene(tmp_path)
        requests = await _requests(scene, *_BATCH)
        async with running(scene, TreeKeyedVerifier(red_with()), screen=CutsTheFirstChain(keep)) as run:
            run.put(*requests.values())
            outcomes = await _outcomes(run, requests)

        assert outcomes == dict.fromkeys(_BATCH, 'done')
        audit_clean(scene)
        _, settle = _first_round(scene, requests, *_BATCH)
        return settle

    async def test_a_chain_cut_to_nothing_is_build_declined(self, tmp_path: Path) -> None:
        settle = await self._cut_to(tmp_path, keep=0)
        assert (settle.outcome.value, settle.built) == ('build_declined', None)
        assert _finals(settle) == ['not_built'] * 4

    async def test_a_partial_cut_lands_what_it_kept(self, tmp_path: Path) -> None:
        settle = await self._cut_to(tmp_path, keep=1)
        assert (settle.outcome.value, settle.built, settle.landed) == ('landed_whole', 2, 2)
        assert settle.truncated_reason == 'screen_failed'
        assert _finals(settle) == ['landed', 'landed', 'not_built', 'not_built']


class TestARedTip:
    """H3, H3b, H3c and H14: the tip verdict ends the round."""

    async def test_h3_a_scanned_red_tip_carries_the_observation_the_scan_began_on(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        requests = await _requests(scene, *_BATCH)
        async with scanning(scene, TreeKeyedVerifier(red_on(T, 'B3')),
                            scan_runner(scene, *_BATCH)) as run:
            run.put(*requests.values())
            await _outcomes(run, requests)

        chain_id, settle = _first_round(scene, requests, *_BATCH)
        assert settle.outcome.value == 'tip_red'
        (scan_begun,) = batch_rows(scene, 'scan_begun')
        assert settle.observation_id == observation_ids(scene, 'S')[0] == scan_begun['scan']['observation_id']
        assert merge_verify_chain_ids(scene, 'S')[0] == chain_id
        audit_clean(scene)

    async def test_h3b_an_unscanned_red_tip_is_the_red_set_its_members_go_alone_in(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        requests = await _requests(scene, *_BATCH)
        async with running(scene, TreeKeyedVerifier(red_with('B3'))) as run:
            run.put(*requests.values())
            await _outcomes(run, requests)

        _, settle = _first_round(scene, requests, *_BATCH)
        assert settle.outcome.value == 'tip_red'
        (alone,) = batch_rows(scene, 'alone')
        assert settle.observation_id == alone['red_set'] == observation_ids(scene, 'S')[0]
        audit_clean(scene)

    async def test_h3c_a_timed_out_tip_shows_no_evidence(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        requests = await _requests(scene, *_BATCH)
        async with running(scene, TreeKeyedVerifier(first_verdict(times_out().result, red_with()))) as run:
            run.put(*requests.values())
            await _outcomes(run, requests)

        _, settle = _first_round(scene, requests, *_BATCH)
        assert settle.outcome.value == 'tip_no_evidence'
        assert settle.no_evidence is not None and settle.no_evidence.value == 'timed_out'
        audit_clean(scene)

    async def test_h14_a_raising_tip_verify_aborts_the_round(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        requests = await _requests(scene, *_BATCH)
        verifier = TreeKeyedVerifier(red_with('B3'), raising=first_call(_the_four))
        async with running(scene, verifier) as run:
            run.put(*requests.values())
            await _outcomes(run, requests)

        _, settle = _first_round(scene, requests, *_BATCH)
        assert (settle.outcome.value, settle.fault) == ('aborted', 'verify_raised')
        assert settle.observation_id is None
        audit_clean(scene)


class TestATipVerifyCutShort:
    """H17: the in-flight tip verify is abandoned, halted or dead."""

    async def test_an_operator_halt_cancels_the_round_and_restores_its_owner(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        requests = await _requests(scene, *_BATCH)
        verifier = HoldingTreeVerifier(red_with('B3'), hold=_the_four)
        async with running(scene, verifier) as run:
            run.put(*requests.values())
            await run.run.reaches(verifier.entered, label='the tip verify under way')
            run.lane.operator_halt('operator says stop')
            await run.run.until(lambda: _first_round_settled(scene), label='the round settled')

        _, settle = _first_round(scene, requests, *_BATCH)
        assert (settle.outcome.value, settle.cancel_cause) == ('cancelled', 'operator_halt')
        assert _finals(settle)[0] == 'restored'
        audit_clean(scene)

    async def test_an_abandoned_owner_cancels_the_round_with_its_owner_cancelled(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        requests = await _requests(scene, *_BATCH)
        verifier = HoldingTreeVerifier(red_with('B3'), hold=first_call(_the_four))
        async with running(scene, verifier) as run:
            run.put(*requests.values())
            await run.run.reaches(verifier.entered, label='the tip verify under way')
            run.lane.cancel_request(requests['S'].request_id)
            await _outcomes(run, {name: requests[name] for name in _BATCH[1:]})

        _, settle = _first_round(scene, requests, *_BATCH)
        assert (settle.outcome.value, settle.cancel_cause) == ('cancelled', 'abandoned')
        assert _finals(settle)[0] == 'cancelled'
        audit_clean(scene)

    async def test_no_progress_cancels_each_round_and_blocks_the_owner_on_the_last_strike(
        self, tmp_path: Path,
    ) -> None:
        scene = deep_scene(tmp_path)
        requests = await _requests(scene, *_BATCH)
        verifier = HoldingTreeVerifier(red_with('B3'), hold=lambda tree: 'S.txt' in tree)
        timing = lane_timing(no_progress_budget_secs=300.0, no_progress_probe_secs=30.0)
        async with running(scene, verifier, clock=FakeClock(), timing=timing) as run:
            strikes = run.lane.verify_dispatch.MAX_INFLIGHT_DEAD_VERIFY_ABORTS
            run.put(*requests.values())
            owner_status = (await run.run.outcome(requests['S'])).status
            await _outcomes(run, {name: requests[name] for name in _BATCH[1:]})

        assert owner_status == 'blocked'
        rounds = owned_by(scene, 'S')
        assert len(rounds) == strikes
        settles = [settle_of(scene, record.chain_id) for record in rounds]
        assert {(s.outcome.value, s.cancel_cause) for s in settles} == {('cancelled', 'no_progress')}
        assert [_finals(s)[0] for s in settles] == ['restored'] * (strikes - 1) + ['blocked']
        audit_clean(scene)


class TestOverlappingRounds:
    """H19: a round stacked on another's unlanded tip, both red, each settled once with its own verdict."""

    async def test_two_red_rounds_each_settle_once_with_their_own_observation(self, tmp_path: Path) -> None:
        """Every tree of more than one member is red, so any later round is red too and each member lands alone."""
        scene = deep_scene(tmp_path)
        head = await _requests(scene, *_BATCH)
        batch = await _requests(scene, 'C1', 'C2', 'C3', 'C4')
        red_everywhere = red_with(*head, *batch)

        def red(tree: frozenset[str]) -> VerifyResult:
            return red_everywhere(tree) if len(tree) > 1 else passes().result

        async with stacked(
            scene, list(head.values()), list(batch.values()), TreeKeyedVerifier(red), None,
            head_verdict=red, merge_evidence=pinned_batch_size(4),
        ) as ahead:
            await ahead.run.run.until(lambda: bool(settled(scene)), label="the batch's own red verdict settled its round")
            ahead.release_head.set()
            await _outcomes(ahead.run, {**head, **batch})

        head_round, batch_round = owned_by(scene, 'S')[0], owned_by(scene, 'C1')[0]
        _assert_four_new_members(head_round, head, *_BATCH)
        _assert_four_new_members(batch_round, batch, 'C1', 'C2', 'C3', 'C4')
        for record, owner in ((head_round, 'S'), (batch_round, 'C1')):
            settle = settle_of(scene, record.chain_id)
            assert settle.outcome.value == 'tip_red', owner
            assert settle.observation_id == observation_ids(scene, owner)[0], owner
        audit_clean(scene)


class TestAMainRedRelease:
    """A chain tip red only on main's own known-red check is released, and the round ends tip_red."""

    async def test_a_released_tip_settles_tip_red_with_its_observation(self, tmp_path: Path) -> None:
        names = ('A', 'B', 'C', 'D')
        scene = on_scene(tmp_path / 'lane', chain_cap=4, merge_evidence=pinned_batch_size(4, scan='off'))
        book = (await make_book(tmp_path / 'book', mode='on')).book
        requests = await _requests(scene, *names)
        red_t, red_t_u = red_on_t_result(), red_on_t_result(U)
        verdict = first_verdict(red_t, lambda tree: red_t_u if 'D.txt' in tree else red_t)
        async with running(
            scene, TreeKeyedVerifier(verdict), known_red_book=book, root_control_run=ByCheckRunner(failing={T}),
        ) as run:
            run.put(*requests.values())
            await _outcomes(run, requests)

        _, settle = _first_round(scene, requests, *names)
        assert settle.outcome.value == 'tip_red'
        assert settle.observation_id == observation_ids(scene, 'A')[0]
        audit_clean(scene)


def _first_round_settled(scene: RestartScene) -> bool:
    rounds = started(scene)
    if not rounds:
        return False
    record = rounds[0]
    return any(settle.chain_id == record.chain_id for settle in settled(scene))
