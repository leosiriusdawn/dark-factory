"""Which in-flight entries a passing verify's tested tree provably contains (task 10995).

``orchestrator.merge_lane.contained_entries`` reads containment off the
passing verify's ``InflightEntry.tree``: an entry ahead is contained when the
tree holds its successor base as a built-on member's merge commit, so an
earlier build of that entry never counts.  Trees here are built through
``resolve_tested_tree``, as production publishes them.
"""

from __future__ import annotations

import asyncio
import dataclasses
from collections.abc import Sequence
from pathlib import Path
from typing import Literal

import pytest
from _merge_lane_fakes import VerifyTask, VerifyTasks, lane_scene_config
from _merge_lane_fakes import verifies as verifies
from shared.branch_names import QueuedBranch

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import MergeResult
from orchestrator.merge_lane import tested_tree
from orchestrator.merge_lane.contained_entries import (
    contained_entries,
    entries_to_adopt,
    run_rests_on_main,
)
from orchestrator.merge_lane.pipeline_items import (
    ChainResult,
    DecidedItem,
    InflightEntry,
    InflightStatus,
    InflightVerifyResult,
    RealMergeItem,
)
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.merge_lane.vouching_verdict import Vouch, VouchingVerdict

_MAIN = 'c-main'


@pytest.fixture
def config(tmp_path: Path) -> OrchestratorConfig:
    return lane_scene_config(tmp_path, GitConfig())


def _request(config: OrchestratorConfig, task_id: str) -> MergeRequest:
    return MergeRequest(
        task_id=task_id,
        branch=QueuedBranch.parse(f'task/{task_id}', config.git.branch_prefix),
        worktree=config.project_root,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=config,
        result=asyncio.get_running_loop().create_future(),
    )


def _entry(
    config: OrchestratorConfig,
    task_id: str,
    *,
    base: str,
    verify: VerifyTask | None = None,
    status: InflightStatus | None = None,
    chain: ChainResult | None = None,
    commit: str | None = None,
) -> InflightEntry:
    item = RealMergeItem(
        request=_request(config, task_id),
        merge_result=MergeResult(success=True, merge_commit=commit or f'c-{task_id}'),
        merge_wt=Path(f'/fake/merge-{task_id}'),
        base_sha=base,
        speculative=base != _MAIN,
    )
    return InflightEntry(
        item=item, lease=None, verify_task=verify, merge_wt=item.merge_wt,
        was_speculative=item.speculative, status=status, chain=chain,
    )


def _passthrough(config: OrchestratorConfig, task_id: str) -> InflightEntry:
    outcome = MergeOutcome(status='conflict')
    item = DecidedItem(
        request=_request(config, task_id), immediate_outcome=outcome,
        base_sha=_MAIN, speculative=False,
    )
    return InflightEntry(
        item=item, lease=None, verify_task=None, merge_wt=None,
        was_speculative=False, passthrough_outcome=outcome,
    )


def _real(entry: InflightEntry) -> RealMergeItem:
    item = entry.item
    assert isinstance(item, RealMergeItem)
    return item


def _own_members(entry: InflightEntry) -> list[tested_tree.TreeMember]:
    item = _real(entry)
    owner = tested_tree.TreeMember(
        request_id=item.request.request_id,
        task_id=item.request.task_id,
        merge_commit=item.merge_result.merge_commit or '',
        tip=f'tip-{item.request.task_id}',
        own=True,
    )
    links = entry.chain.links if entry.chain is not None else []
    return [owner] + [
        tested_tree.TreeMember(
            request_id=f'r-{task_id}', task_id=task_id, merge_commit=commit,
            tip=f'tip-{task_id}', own=True,
        )
        for task_id, commit in links
    ]


def _tree(
    entry: InflightEntry, *, built_on: Sequence[tested_tree.TestedTree] = (),
) -> tested_tree.TestedTree:
    """The tree production publishes for *entry*: its base resolved by commit."""
    base = _real(entry).base_sha
    return tested_tree.resolve_tested_tree(
        base_commit=base,
        base_on_main=base == _MAIN,
        live_trees=built_on,
        own_members=_own_members(entry),
    )


def _red() -> InflightVerifyResult:
    return InflightVerifyResult(outcome=MergeOutcome(status='blocked'), merge_wt=None)


def _green() -> InflightVerifyResult:
    return InflightVerifyResult(outcome=None, merge_wt=Path('/fake/verified'))


def _ids(entries: Sequence[InflightEntry]) -> list[str]:
    return [entry.item.request.task_id for entry in entries]


@pytest.mark.asyncio
class TestTheRunRestsOnMain:
    """Adoption needs main at or above the base the run's oldest entry was
    merged onto: no built-on member below the run left the lane unlanded."""

    async def test_a_run_merged_onto_main_rests_on_it(
        self, config: OrchestratorConfig,
    ) -> None:
        a = _entry(config, 'a', base=_MAIN)
        b = _entry(config, 'b', base='c-a')
        c = _entry(config, 'c', base='c-b')
        tree_a = _tree(a)
        tree_c = _tree(c, built_on=[tree_a, _tree(b, built_on=[tree_a])])
        run = contained_entries(tree_c, [a, b])
        assert _ids(run) == ['a', 'b']

        assert run_rests_on_main(tree_c, run, _MAIN)

    async def test_main_moved_by_landing_members_at_or_below_the_base_still_rests(
        self, config: OrchestratorConfig,
    ) -> None:
        a = _entry(config, 'a', base=_MAIN)
        b = _entry(config, 'b', base='c-a')
        c = _entry(config, 'c', base='c-b')
        tree_a = _tree(a)
        tree_c = _tree(c, built_on=[tree_a, _tree(b, built_on=[tree_a])])
        run = contained_entries(tree_c, [b])
        assert _ids(run) == ['b']

        assert run_rests_on_main(tree_c, run, 'c-a')
        assert run_rests_on_main(tree_c, run, 'c-b')

    async def test_main_inside_the_oldest_entrys_own_chain_still_rests(
        self, config: OrchestratorConfig,
    ) -> None:
        chain = ChainResult(
            links=[('l1', 'c-l1'), ('l2', 'c-l2')], tip='c-l2',
            link_request_ids=('r-l1', 'r-l2'), link_tips=('tip-l1', 'tip-l2'),
        )
        h = _entry(config, 'h', base=_MAIN, chain=chain)
        tree_t = _tree(_entry(config, 't', base='c-l2'), built_on=[_tree(h)])
        run = contained_entries(tree_t, [h])
        assert _ids(run) == ['h']

        assert run_rests_on_main(tree_t, run, 'c-h')
        assert run_rests_on_main(tree_t, run, 'c-l1')

    async def test_a_run_stacked_on_a_chain_tip_needs_main_at_that_tip(
        self, config: OrchestratorConfig,
    ) -> None:
        """The run's oldest entry x was merged onto h's chain tip c-l2: main at
        the earlier link c-l1 leaves l2 below the run unlanded."""
        chain = ChainResult(
            links=[('l1', 'c-l1'), ('l2', 'c-l2')], tip='c-l2',
            link_request_ids=('r-l1', 'r-l2'), link_tips=('tip-l1', 'tip-l2'),
        )
        h = _entry(config, 'h', base=_MAIN, chain=chain)
        x = _entry(config, 'x', base='c-l2')
        tree_h = _tree(h)
        tree_t = _tree(
            _entry(config, 't', base='c-x'), built_on=[tree_h, _tree(x, built_on=[tree_h])],
        )
        run = contained_entries(tree_t, [x])
        assert _ids(run) == ['x']

        assert not run_rests_on_main(tree_t, run, 'c-l1')
        assert run_rests_on_main(tree_t, run, 'c-l2')

    async def test_a_member_below_the_run_that_left_unlanded_does_not_rest(
        self, config: OrchestratorConfig,
    ) -> None:
        """Task 12922: the blocked head h retired from the lane, so the run is
        x alone, yet the tree still holds h's commit and main never took it."""
        h = _entry(config, 'h', base=_MAIN)
        x = _entry(config, 'x', base='c-h')
        t = _entry(config, 't', base='c-x')
        tree_h = _tree(h)
        tree_t = _tree(t, built_on=[tree_h, _tree(x, built_on=[tree_h])])
        run = contained_entries(tree_t, [x])
        assert _ids(run) == ['x']

        assert not run_rests_on_main(tree_t, run, _MAIN)

    async def test_main_off_the_stack_or_a_tree_without_a_root_does_not_rest(
        self, config: OrchestratorConfig,
    ) -> None:
        a = _entry(config, 'a', base=_MAIN)
        b = _entry(config, 'b', base='c-a')
        c = _entry(config, 'c', base='c-b')
        tree_a = _tree(a)
        tree_c = _tree(c, built_on=[tree_a, _tree(b, built_on=[tree_a])])
        run = contained_entries(tree_c, [a, b])
        rootless = dataclasses.replace(tree_c, root_commit=None)
        rootless_run = contained_entries(rootless, [b])
        assert _ids(rootless_run) == ['b']

        assert not run_rests_on_main(tree_c, run, 'c-elsewhere')
        assert not run_rests_on_main(tree_c, run, '')
        assert not run_rests_on_main(tree_c, run, '   ')
        assert not run_rests_on_main(rootless, rootless_run, 'c-a')

    async def test_a_run_whose_oldest_base_the_tree_does_not_hold_does_not_rest(
        self, config: OrchestratorConfig,
    ) -> None:
        a = _entry(config, 'a', base=_MAIN)
        b = _entry(config, 'b', base='c-a')
        tree_a = _tree(a)
        tree_c = _tree(
            _entry(config, 'c', base='c-b'), built_on=[tree_a, _tree(b, built_on=[tree_a])],
        )
        elsewhere_b = _entry(config, 'b', base='c-other', commit='c-b')
        run = contained_entries(tree_c, [elsewhere_b])
        assert _ids(run) == ['b']

        assert not run_rests_on_main(tree_c, run, 'c-a')

    async def test_an_empty_run_does_not_rest(self, config: OrchestratorConfig) -> None:
        a = _entry(config, 'a', base=_MAIN)
        tree_b = _tree(_entry(config, 'b', base='c-a'), built_on=[_tree(a)])

        assert not run_rests_on_main(tree_b, (), _MAIN)


@pytest.mark.asyncio
class TestTheContainedRun:
    async def test_a_stack_contains_every_entry_it_was_built_on_oldest_first(
        self, config: OrchestratorConfig,
    ) -> None:
        a = _entry(config, 'a', base=_MAIN)
        b = _entry(config, 'b', base='c-a')
        c = _entry(config, 'c', base='c-b')
        tree_a = _tree(a)
        tree_c = _tree(c, built_on=[tree_a, _tree(b, built_on=[tree_a])])

        contained = contained_entries(tree_c, [a, b])

        assert len(contained) == 2
        assert contained[0] is a
        assert contained[1] is b

    async def test_the_walk_stops_at_the_first_entry_the_tree_does_not_hold(
        self, config: OrchestratorConfig,
    ) -> None:
        a = _entry(config, 'a', base=_MAIN)
        x = _entry(config, 'x', base=_MAIN)
        y = _entry(config, 'y', base='c-x')
        tree_y = _tree(y, built_on=[_tree(a), _tree(x)])

        contained = contained_entries(tree_y, [a, x])

        assert len(contained) == 1
        assert contained[0] is x

    async def test_an_earlier_build_of_the_entry_ahead_contains_nothing(
        self, config: OrchestratorConfig,
    ) -> None:
        a = _entry(config, 'a', base=_MAIN)
        first_b = _entry(config, 'b', base='c-a', commit='c-b1')
        tree_a = _tree(a)
        tree_c = _tree(
            _entry(config, 'c', base='c-b1'),
            built_on=[tree_a, _tree(first_b, built_on=[tree_a])],
        )
        remerged_b = _entry(config, 'b', base='c-a', commit='c-b2')

        assert contained_entries(tree_c, [a, remerged_b]) == ()

    async def test_a_chained_entry_is_contained_only_through_its_chain_tip(
        self, config: OrchestratorConfig,
    ) -> None:
        chain = ChainResult(
            links=[('l1', 'c-l1'), ('l2', 'c-l2')], tip='c-l2',
            link_request_ids=('r-l1', 'r-l2'), link_tips=('tip-l1', 'tip-l2'),
        )
        h = _entry(config, 'h', base=_MAIN, chain=chain)
        tree_h = _tree(h)
        on_the_tip = _tree(_entry(config, 't', base='c-l2'), built_on=[tree_h])
        on_the_own_commit = _tree(_entry(config, 'u', base='c-h'), built_on=[tree_h])

        on_tip = contained_entries(on_the_tip, [h])
        assert len(on_tip) == 1
        assert on_tip[0] is h
        assert contained_entries(on_the_own_commit, [h]) == ()

    async def test_a_passthrough_between_contained_entries_is_skipped_not_a_stop(
        self, config: OrchestratorConfig,
    ) -> None:
        a = _entry(config, 'a', base=_MAIN)
        passthrough = _passthrough(config, 'p')
        b = _entry(config, 'b', base='c-a')
        c = _entry(config, 'c', base='c-b')
        tree_a = _tree(a)
        tree_c = _tree(c, built_on=[tree_a, _tree(b, built_on=[tree_a])])

        contained = contained_entries(tree_c, [a, passthrough, b])

        assert len(contained) == 2
        assert contained[0] is a
        assert contained[1] is b


@pytest.mark.asyncio
class TestWhichContainedEntriesAreAdopted:
    async def test_an_undecided_or_undelivered_red_entry_is_adopted_in_order(
        self, config: OrchestratorConfig, verifies: VerifyTasks,
    ) -> None:
        still_verifying = _entry(config, 'a', base=_MAIN, verify=verifies.pending())
        red_undelivered = _entry(
            config, 'b', base='c-a', verify=await verifies.finished(_red()),
        )

        adopted = entries_to_adopt((still_verifying, red_undelivered))

        assert len(adopted) == 2
        assert adopted[0] is still_verifying
        assert adopted[1] is red_undelivered

    async def test_an_own_pass_or_an_existing_vouch_is_kept_out(
        self, config: OrchestratorConfig, verifies: VerifyTasks,
    ) -> None:
        own_pass = _entry(config, 'a', base=_MAIN, verify=await verifies.finished(_green()))
        vouched = _entry(config, 'b', base='c-a')
        vouched.vouch = Vouch(
            VouchingVerdict(request_id='r-z', merge_sha='c-z', host='local'), None, deep=False,
        )
        still_verifying = _entry(config, 'c', base='c-b', verify=verifies.pending())

        adopted = entries_to_adopt((own_pass, vouched, still_verifying))

        assert _ids(adopted) == ['c']
        assert adopted[0] is still_verifying

    @pytest.mark.parametrize('status', [InflightStatus.REQUEUED, InflightStatus.DROPPED])
    async def test_a_vacated_entry_adopts_nothing_for_the_whole_run(
        self, config: OrchestratorConfig, verifies: VerifyTasks, status: InflightStatus,
    ) -> None:
        head = _entry(config, 'a', base=_MAIN, verify=verifies.pending())
        vacated = _entry(config, 'b', base='c-a', verify=verifies.pending(), status=status)

        assert entries_to_adopt((head, vacated)) == ()

    @pytest.mark.parametrize('delivery', ['blocked', 'cancelled'])
    async def test_a_delivered_outcome_adopts_nothing_for_the_whole_run(
        self, config: OrchestratorConfig, verifies: VerifyTasks, delivery: str,
    ) -> None:
        delivered = _entry(config, 'a', base=_MAIN, verify=await verifies.finished(_red()))
        future = delivered.item.request.result
        if delivery == 'cancelled':
            future.cancel()
        else:
            future.set_result(MergeOutcome(status='blocked'))
        behind = _entry(config, 'b', base='c-a', verify=verifies.pending())

        assert entries_to_adopt((delivered, behind)) == ()

    @pytest.mark.parametrize('delivery', ['blocked', 'cancelled'])
    async def test_an_outcome_delivered_while_its_verify_still_unwinds_adopts_nothing(
        self, config: OrchestratorConfig, verifies: VerifyTasks, delivery: str,
    ) -> None:
        unwinding = _entry(config, 'a', base=_MAIN, verify=verifies.pending())
        future = unwinding.item.request.result
        if delivery == 'cancelled':
            future.cancel()
        else:
            future.set_result(MergeOutcome(status='blocked'))
        behind = _entry(config, 'b', base='c-a', verify=verifies.pending())

        assert entries_to_adopt((unwinding, behind)) == ()

    @pytest.mark.parametrize('status', ['done', 'already_merged'])
    async def test_a_head_that_already_landed_is_kept_out_without_refusing_the_run(
        self, config: OrchestratorConfig, verifies: VerifyTasks,
        status: Literal['done', 'already_merged'],
    ) -> None:
        landed = _entry(config, 'a', base=_MAIN, verify=await verifies.finished(_green()))
        landed.item.request.result.set_result(MergeOutcome(status=status))
        behind = _entry(config, 'b', base='c-a', verify=verifies.pending())

        adopted = entries_to_adopt((landed, behind))

        assert _ids(adopted) == ['b']
        assert adopted[0] is behind

    @pytest.mark.parametrize('ending', ['raised', 'cancelled'])
    async def test_a_verify_that_raised_or_was_cancelled_adopts_nothing(
        self, config: OrchestratorConfig, verifies: VerifyTasks, ending: str,
    ) -> None:
        task = await (verifies.raised() if ending == 'raised' else verifies.cancelled())
        broken = _entry(config, 'a', base=_MAIN, verify=task)
        behind = _entry(config, 'b', base='c-a', verify=verifies.pending())

        assert entries_to_adopt((broken, behind)) == ()
