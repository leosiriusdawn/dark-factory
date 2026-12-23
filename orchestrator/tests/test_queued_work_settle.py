"""The settle at merge entry, on the module scene (task 12590; plans/start-on-queued-work-prd.md section 5.6).

A real repository, the real scheduler's attempt register and lock table, a
real event store and escalation queue, and a virtual clock
(``_queued_work_settle_rig``).  A git failure is forced only through an
injected runner.
"""

from __future__ import annotations

import functools
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path

import pytest
from _orch_helpers import wait_responsive
from _queued_work_settle_rig import (
    N_BRANCH,
    N_FILE,
    N,
    ScriptedMerger,
    ScriptedVerify,
    SettleScene,
    Settling,
    VirtualWait,
    build_settle_scene,
    key_of,
    own_file,
    restart_settle_scene,
)
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from _stacked_repo import G_FILE, G_RESOLVED, commit_files, git
from escalation.models import Escalation
from escalation.pins import needs_human

from orchestrator import queued_work_settle
from orchestrator.attempt_register import AttemptState
from orchestrator.branch_stack import (
    STACK_BASE_REF_NAMESPACE,
    BaseEdge,
    BaseEdgesRead,
    StackBaseLedger,
    StackBaseRead,
    StackRecordState,
)
from orchestrator.branch_stack import EdgeKind as BaseEdgeKind
from orchestrator.event_store import EventType
from orchestrator.git_ops import _run
from orchestrator.landed_question import BuiltOnStart, LandedAnswer, LandedVerdict
from orchestrator.lock_table import EdgeKind
from orchestrator.own_work_replay import (
    CarryOutcome,
    carry_resolved_tree_onto_main,
    read_carry_evidence,
)
from orchestrator.queued_work_settle import (
    SETTLE_AGENT_ROLE,
    SETTLE_BLOCK_REASON_PREFIX,
    Blocked,
    EdgeAnswer,
    EdgeState,
    Requeued,
    Returned,
    Settled,
    SettleEntry,
    SettleEntryState,
    SettleVerdict,
    VerifyRed,
    answer_edges,
    built_on_start,
    classify_settle_entry,
    close_settle_alarms,
    halted_lane_port_for,
    read_settle_entry,
)
from orchestrator.requeue_cause import RequeueCause
from orchestrator.stack_base_builder import BaseOriginUnreadable

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.asyncio, pytest.mark.medium]

LOCK, DEPENDENCY = EdgeKind.LOCK, EdgeKind.DEPENDENCY


async def _failing_run(cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
    return 128, '', 'fatal: injected'


async def _entry(scene: SettleScene, *, marked: bool = False) -> SettleEntry:
    return await read_settle_entry(scene.ledger, N_BRANCH, marked=marked)


async def _answers(scene: SettleScene) -> dict[str, EdgeAnswer]:
    entry = await _entry(scene)
    assert entry.state is SettleEntryState.STACKED
    start = await built_on_start(_run, scene.root, entry)
    answers = await answer_edges(
        entry,
        git_ops=scene.git_ops,
        start=start,
        landings=scene.store,
        register=scene.register,
        built_on=scene.rig.scheduler.lock_table.built_on_of(N),
        built_at=scene.attempt(N).serial,
    )
    assert [answer.edge for answer in answers] == sorted(entry.edges, key=lambda edge: edge.task)
    return {answer.edge.task: answer for answer in answers}


async def _state(scene: SettleScene, task_id: str = 'S') -> EdgeState:
    return (await _answers(scene))[task_id].state


class TestReadSettleEntry:
    async def test_a_branch_with_no_record_is_not_stacked(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.ledger.forget(N_BRANCH)

        entry = await _entry(scene, marked=True)

        assert entry.state is SettleEntryState.NOT_STACKED
        assert not entry.applies
        assert not entry.withholds_whole_branch_rebase

    async def test_a_record_whose_base_has_edges_is_stacked_and_carries_them(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch, built_on=(('S1', LOCK), ('P', DEPENDENCY)))

        entry = await _entry(scene)

        assert entry.state is SettleEntryState.STACKED
        assert entry.applies
        assert entry.withholds_whole_branch_rebase
        assert entry.base == scene.base
        assert entry.edges == frozenset(scene.edges)

    async def test_a_record_whose_base_has_no_edges_is_todays_path_without_a_whole_branch_rebase(
        self, schedulers, tmp_path, monkeypatch,
    ):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        main = await scene.main()
        await scene.ledger.record(N_BRANCH, main)

        entry = await _entry(scene, marked=True)

        assert entry.state is SettleEntryState.RECORDED_WITHOUT_EDGES
        assert entry.base == main
        assert not entry.applies
        assert entry.withholds_whole_branch_rebase

    @pytest.mark.parametrize(
        ('marked', 'expected'),
        [(True, SettleEntryState.UNREADABLE), (False, SettleEntryState.NOT_STACKED)],
        ids=['marked', 'unmarked'],
    )
    async def test_an_unreadable_record_settles_only_with_the_mark(self, schedulers, tmp_path, monkeypatch, marked, expected):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        failing = StackBaseLedger(scene.root, _failing_run)

        entry = await read_settle_entry(failing, N_BRANCH, marked=marked)

        assert entry.state is expected
        assert entry.applies is marked
        assert entry.withholds_whole_branch_rebase is marked
        if expected is SettleEntryState.UNREADABLE:
            assert 'injected' in entry.detail


_SHA = 'a' * 40
_EDGE = BaseEdge('S', 'b' * 40, BaseEdgeKind.LOCK)


class TestClassifySettleEntry:
    """The one decision both the settle and the whole-branch rebase guard read."""

    @pytest.mark.parametrize(
        ('record', 'edges', 'marked', 'expected'),
        [
            (StackBaseRead(StackRecordState.ABSENT), None, True, SettleEntryState.NOT_STACKED),
            (StackBaseRead(StackRecordState.RECORDED, _SHA), BaseEdgesRead(StackRecordState.RECORDED, frozenset({_EDGE})),
             False, SettleEntryState.STACKED),
            (StackBaseRead(StackRecordState.RECORDED, _SHA), BaseEdgesRead(StackRecordState.ABSENT),
             True, SettleEntryState.RECORDED_WITHOUT_EDGES),
            (StackBaseRead(StackRecordState.RECORDED, _SHA), BaseEdgesRead(StackRecordState.UNREADABLE, detail='x'),
             True, SettleEntryState.UNREADABLE),
            (StackBaseRead(StackRecordState.RECORDED, _SHA), BaseEdgesRead(StackRecordState.UNREADABLE, detail='x'),
             False, SettleEntryState.RECORDED_WITHOUT_EDGES),
            (StackBaseRead(StackRecordState.UNREADABLE, detail='x'), None, True, SettleEntryState.UNREADABLE),
            (StackBaseRead(StackRecordState.UNREADABLE, detail='x'), None, False, SettleEntryState.NOT_STACKED),
        ],
        ids=[
            'absent', 'edges', 'no-edges', 'edges-unreadable-marked', 'edges-unreadable-unmarked',
            'record-unreadable-marked', 'record-unreadable-unmarked',
        ],
    )
    async def test_each_read_has_one_standing(self, record, edges, marked, expected):
        entry = classify_settle_entry(record, edges, marked=marked)

        assert entry.state is expected
        assert entry.applies is (expected in (SettleEntryState.STACKED, SettleEntryState.UNREADABLE))
        assert entry.withholds_whole_branch_rebase is (expected is not SettleEntryState.NOT_STACKED)

    async def test_a_recorded_base_whose_edges_were_not_read_is_refused(self):
        with pytest.raises(ValueError, match='not read'):
            classify_settle_entry(StackBaseRead(StackRecordState.RECORDED, _SHA), None, marked=True)


class TestLanded:
    async def test_a_tip_merged_into_main_landed_as_built_on_while_its_attempt_is_live(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.land_as_built_on('S')

        assert await _state(scene) is EdgeState.LANDED_AS_BUILT_ON

    @pytest.mark.parametrize('state', ['done', 'already_merged'])
    async def test_commits_reapplied_onto_a_moved_main_landed_changed(self, schedulers, tmp_path, monkeypatch, state):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.land_changed('S', state=state)

        answer = (await _answers(scene))['S']

        assert answer.state is EdgeState.LANDED_CHANGED
        assert answer.detail


class TestLive:
    async def test_a_reopened_attempt_is_live_working(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        scene.reopen('S')

        answer = (await _answers(scene))['S']

        assert answer.state is EdgeState.LIVE_WORKING
        assert answer.attempt == scene.attempt('S')

    async def test_a_sealed_attempt_not_resubmitted_is_live_in_order(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)

        assert await _state(scene) is EdgeState.LIVE_IN_ORDER

    async def test_a_reseal_on_a_new_tip_is_live_resubmitted_with_that_tip(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        scene.reopen('S')
        new_tip = await scene.reseal('S', new_tip=True)

        answer = (await _answers(scene))['S']

        assert answer.state is EdgeState.LIVE_RESUBMITTED
        assert answer.tip == new_tip
        assert answer.tip != answer.edge.tip

    async def test_a_reseal_on_the_same_tip_is_live_in_order(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        scene.reopen('S')
        await scene.reseal('S', new_tip=False)

        assert await _state(scene) is EdgeState.LIVE_IN_ORDER


class TestDroppedOut:
    async def test_an_ended_attempt_whose_work_is_not_on_main_dropped_out(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        scene.end('S')

        assert await _state(scene) is EdgeState.DROPPED_OUT

    async def test_an_edge_the_lock_table_does_not_name_dropped_out(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        entry = await _entry(scene)

        answers = await answer_edges(
            entry,
            git_ops=scene.git_ops,
            start=await built_on_start(_run, scene.root, entry),
            landings=scene.store,
            register=scene.register,
            built_on=(),
            built_at=scene.attempt(N).serial,
        )

        assert [answer.state for answer in answers] == [EdgeState.DROPPED_OUT]

    async def test_a_dependency_edge_ended_unlanded_dropped_out(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch, built_on=(('S', LOCK), ('P', DEPENDENCY)))
        scene.end('P')

        answers = await _answers(scene)

        assert answers['P'].state is EdgeState.DROPPED_OUT
        assert answers['S'].state is EdgeState.LIVE_IN_ORDER


class TestUnknown:
    async def test_main_that_does_not_resolve_is_unknown(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        entry = await _entry(scene)
        start = await built_on_start(_run, scene.root, entry)
        monkeypatch.setattr(scene.git_ops.config, 'main_branch', 'no-such-main')

        answers = await answer_edges(
            entry,
            git_ops=scene.git_ops,
            start=start,
            landings=scene.store,
            register=scene.register,
            built_on=scene.rig.scheduler.lock_table.built_on_of(N),
            built_at=scene.attempt(N).serial,
        )

        assert [answer.state for answer in answers] == [EdgeState.UNKNOWN]
        assert 'no-such-main' in answers[0].detail

    async def test_a_landing_read_that_raises_is_unknown(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)

        def raising(*_args, **kwargs):
            assert kwargs.get('fire_safe') is False
            raise RuntimeError('injected read failure')

        monkeypatch.setattr(scene.store, 'latest_merge_finalized', raising)

        answer = (await _answers(scene))['S']

        assert answer.state is EdgeState.UNKNOWN
        assert 'injected read failure' in answer.detail

    async def test_an_unreadable_start_answers_every_edge_unknown_naming_the_base(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        entry = await _entry(scene)
        start = await built_on_start(_failing_run, scene.root, entry)
        assert isinstance(start, BaseOriginUnreadable)

        answers = await answer_edges(
            entry,
            git_ops=scene.git_ops,
            start=start,
            landings=scene.store,
            register=scene.register,
            built_on=scene.rig.scheduler.lock_table.built_on_of(N),
            built_at=scene.attempt(N).serial,
        )

        assert [answer.state for answer in answers] == [EdgeState.UNKNOWN]
        assert entry.base is not None and entry.base in answers[0].detail

    async def test_the_base_commit_gives_main_and_its_build_time(self, schedulers, tmp_path, monkeypatch):
        monkeypatch.setenv('GIT_COMMITTER_DATE', '1700000000 +0000')
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)

        start = await built_on_start(_run, scene.root, await _entry(scene))

        assert start == BuiltOnStart(scene.main_at_start, 1700000000.0)

    @pytest.mark.parametrize('state', [SettleEntryState.UNREADABLE, SettleEntryState.NOT_STACKED])
    async def test_built_on_start_refuses_an_entry_that_is_not_stacked(self, tmp_path, state):
        # Refused before any git read, so no repository is needed.
        with pytest.raises(ValueError, match=state.value):
            await built_on_start(_run, tmp_path, SettleEntry(state, detail='injected'))


_POLL = 300.0


async def _settling(scene: SettleScene) -> Settling:
    settling = Settling(scene, VirtualWait(scene.clock))
    await settling.start()
    return settling


async def _wait_scene(schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, enabled: bool) -> SettleScene:
    """The module scene; with *enabled* False the switch is turned off once N has started (row 45)."""
    scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
    monkeypatch.setattr(scene.config.early_start, 'enabled', enabled)
    return scene


def _waiting_rows(scene: SettleScene) -> list[dict]:
    return [row['data'] for row in scene.store.fetch_events_by_type(EventType.early_start_waiting) if row['task_id'] == N]


def _n_state(scene: SettleScene) -> AttemptState:
    return scene.register.state(scene.attempt(N))


@pytest.mark.parametrize('enabled', [True, False], ids=['switch-on', 'switch-off'])
class TestTheWait:
    async def test_a_working_edge_keeps_the_task_working_and_moves_nothing(self, schedulers, tmp_path, monkeypatch, enabled):
        scene = await _wait_scene(schedulers, tmp_path, monkeypatch, enabled=enabled)
        scene.reopen('S')
        n_tip = await scene.tip(N)

        settling = await _settling(scene)
        await settling.waits(1)

        assert _n_state(scene) is AttemptState.WORKING
        assert settling.verify.calls == 0
        assert await scene.tip(N) == n_tip
        assert (await scene.ledger.read(N_BRANCH)).base == scene.base
        assert _waiting_rows(scene) == []
        assert settling.windows_left == [scene.clock.now]
        await settling.stop()

    async def test_a_reseal_on_the_recorded_tip_seals_the_task_and_says_so_once(self, schedulers, tmp_path, monkeypatch, enabled):
        scene = await _wait_scene(schedulers, tmp_path, monkeypatch, enabled=enabled)
        scene.reopen('S')
        settling = await _settling(scene)
        await settling.waits(1)

        await scene.reseal('S', new_tip=False)
        await settling.waits(2)

        assert _n_state(scene) is AttemptState.SEALED
        s_attempt = scene.attempt('S')
        assert _waiting_rows(scene) == [{
            'attempts': [{'task_id': 'S', 'serial': s_attempt.serial, 'kind': 'lock', 'tip': scene.edges[0].tip}],
        }]
        assert scene.clock.now == 1000.0

        scene.reopen('S')
        await settling.waits(3)
        assert _n_state(scene) is AttemptState.WORKING
        await scene.reseal('S', new_tip=False)
        await settling.waits(4)

        assert _n_state(scene) is AttemptState.SEALED
        assert len(_waiting_rows(scene)) == 1
        assert settling.verify.calls == 0
        await settling.stop()

    async def test_the_edge_ending_wakes_the_settle_before_the_poll(self, schedulers, tmp_path, monkeypatch, enabled):
        scene = await _wait_scene(schedulers, tmp_path, monkeypatch, enabled=enabled)
        settling = await _settling(scene)
        await settling.waits(1)
        assert _n_state(scene) is AttemptState.SEALED

        await scene.land_as_built_on('S')
        scene.end('S')
        assert settling.task is not None
        await wait_responsive(settling.task, label='the settle returns its verdict')

        assert scene.clock.now == 1000.0
        assert settling.wait.timeouts == [_POLL]

    async def test_with_no_change_the_settle_asks_again_each_poll_and_time_never_ends_the_wait(
        self, schedulers, tmp_path, monkeypatch, enabled,
    ):
        scene = await _wait_scene(schedulers, tmp_path, monkeypatch, enabled=enabled)
        settling = await _settling(scene)
        await settling.waits(1)

        for asked in range(2, 6):
            await settling.wait.elapse()
            await settling.waits(asked)

        assert scene.clock.now == 1000.0 + 4 * _POLL
        assert settling.wait.timeouts == [_POLL] * 5
        assert _n_state(scene) is AttemptState.SEALED
        assert len(_waiting_rows(scene)) == 1
        assert settling.verify.calls == 0
        assert len(settling.windows_left) == 1
        await settling.stop()

    async def test_the_poll_is_read_live(self, schedulers, tmp_path, monkeypatch, enabled):
        scene = await _wait_scene(schedulers, tmp_path, monkeypatch, enabled=enabled)
        settling = await _settling(scene)
        await settling.waits(1)

        monkeypatch.setattr(scene.config.early_start, 'settle_poll_secs', 60.0)
        await settling.wait.elapse()
        await settling.waits(2)

        assert settling.wait.timeouts == [_POLL, 60.0]
        await settling.stop()


async def _settle_to_the_end(scene: SettleScene, *, verify: list[bool] | None = None) -> tuple[SettleVerdict, Settling]:
    settling = Settling(scene, VirtualWait(scene.clock), verify=ScriptedVerify(list(verify or [])))
    await settling.start()
    assert settling.task is not None
    return await wait_responsive(settling.task, label='the settle returns its verdict'), settling


def _settled_rows(scene: SettleScene) -> list[dict]:
    return [row['data'] for row in scene.store.fetch_events_by_type(EventType.early_start_settled) if row['task_id'] == N]


async def _own_paths_above_main(scene: SettleScene) -> list[str]:
    out = await git(scene.n_worktree, 'diff', '--name-only', 'main', 'HEAD')
    return sorted(out.split())


async def _starts_at_main(scene: SettleScene) -> bool:
    return await scene.git_ops.is_ancestor_checked(await scene.main(), await scene.tip(N)) is True


class TestTheReplay:
    async def test_work_that_landed_as_built_on_settles_without_a_verify(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.land_as_built_on('S')

        verdict, settling = await _settle_to_the_end(scene)

        assert isinstance(verdict, Settled)
        assert await _starts_at_main(scene)
        assert await _own_paths_above_main(scene) == [N_FILE]
        assert (await scene.ledger.read(N_BRANCH)).state is StackRecordState.ABSENT
        assert settling.verify.calls == 0
        assert _settled_rows(scene) == [{
            'edges': [{'task_id': 'S', 'kind': 'lock', 'outcome': 'landed_as_built_on'}],
            'restacks': 0,
            'waited_secs': 0.0,
            'conflict_resolved': False,
            'verify_rerun': False,
            'own_work': 'replayed',
            'carried_from': None,
        }]
        assert scene.rig.scheduler.built_on_of(N) == ()
        assert _n_state(scene) is AttemptState.WORKING

    async def test_work_that_landed_changed_settles_with_one_verify(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.land_changed('S')

        verdict, settling = await _settle_to_the_end(scene)

        assert isinstance(verdict, Settled)
        assert verdict.verify_rerun
        assert settling.verify.calls == 1
        assert await _own_paths_above_main(scene) == [N_FILE]
        [row] = _settled_rows(scene)
        assert row['edges'] == [{'task_id': 'S', 'kind': 'lock', 'outcome': 'landed_changed'}]
        assert row['verify_rerun'] is True

    async def test_a_lock_edge_that_dropped_out_is_cut_and_the_replay_leaves_its_work_behind(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        s_tip = await scene.tip('S')
        scene.end('S')

        verdict, settling = await _settle_to_the_end(scene)

        assert isinstance(verdict, Settled)
        assert settling.verify.calls == 1
        assert await _starts_at_main(scene)
        assert await _own_paths_above_main(scene) == [N_FILE]
        assert not (scene.n_worktree / own_file('S')).exists()
        assert await scene.tip('S') == s_tip
        assert scene.rig.scheduler.built_on_of(N) == ()
        [row] = _settled_rows(scene)
        assert row['edges'] == [{'task_id': 'S', 'kind': 'lock', 'outcome': 'cut'}]

    async def test_uncommitted_work_is_committed_before_the_replay(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.land_as_built_on('S')
        (scene.n_worktree / 'wip.txt').write_text('wip\n')
        (scene.n_worktree / N_FILE).write_text('n, edited\n')

        verdict, _ = await _settle_to_the_end(scene)

        assert isinstance(verdict, Settled)
        assert await _own_paths_above_main(scene) == [N_FILE, 'wip.txt']
        assert (await git(scene.n_worktree, 'status', '--porcelain')).strip() == ''
        assert (await git(scene.n_worktree, 'show', 'HEAD:n.txt')).strip() == 'n, edited'

    async def test_a_red_verify_answers_verify_red_with_the_record_already_dropped(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.land_changed('S')

        verdict, settling = await _settle_to_the_end(scene, verify=[False])

        assert verdict == VerifyRed(restacked_onto=None)
        assert settling.verify.calls == 1
        assert (await scene.ledger.read(N_BRANCH)).state is StackRecordState.ABSENT
        assert await _own_paths_above_main(scene) == [N_FILE]
        assert len(_settled_rows(scene)) == 1


async def _tree(scene: SettleScene, commit: str) -> str:
    return (await git(scene.root, 'rev-parse', '--verify', f'{commit}^{{tree}}')).strip()


async def _parents(scene: SettleScene, commit: str) -> list[str]:
    return (await git(scene.root, 'rev-list', '--parents', '-n1', commit)).split()[1:]


class TestACarryOfResolvedMerges:
    """Task 14699: a branch that merged main above its base is carried onto that main with its resolved tree."""

    async def test_a_branch_that_merged_main_after_its_edge_landed_is_carried_without_a_verify(
        self, schedulers, tmp_path, monkeypatch,
    ):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.land_as_built_on('S')
        merged_main = await scene.n_merges_main_over_a_conflict()
        pre_carry = await scene.tip(N)

        verdict, settling = await _settle_to_the_end(scene)

        assert isinstance(verdict, Settled), verdict
        assert verdict.carried_from == pre_carry
        carried = await scene.tip(N)
        assert await _tree(scene, carried) == await _tree(scene, pre_carry)
        assert (await git(scene.root, 'show', f'{carried}:{G_FILE}')) == G_RESOLVED.rstrip('\n')
        assert await _parents(scene, carried) == [merged_main]
        assert await scene.git_ops.is_ancestor_checked(scene.base, carried) is False
        assert (await scene.ledger.read(N_BRANCH)).state is StackRecordState.ABSENT
        assert settling.verify.calls == 0
        assert settling.merger.calls == []
        [row] = _settled_rows(scene)
        assert row['own_work'] == 'carried'
        assert row['carried_from'] == pre_carry
        assert row['verify_rerun'] is False
        assert scene.rig.scheduler.built_on_of(N) == ()

    async def test_a_carry_interrupted_after_the_branch_moved_settles_naming_the_preserved_tip(
        self, schedulers, tmp_path, monkeypatch,
    ):
        """The CARRIED arm: the row names the original tip the trailer preserved, never the carried commit."""
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.land_as_built_on('S')
        await scene.n_merges_main_over_a_conflict()
        pre_carry = await scene.tip(N)
        evidence = await read_carry_evidence(
            _run, scene.n_worktree, ledger=scene.ledger, branch=N_BRANCH, main_ref='main',
            edge_landings={},
        )
        first = await carry_resolved_tree_onto_main(_run, evidence, ledger=scene.ledger, main_ref='main')
        assert first.outcome is CarryOutcome.COMPLETED, first.detail
        await scene.ledger.record(N_BRANCH, scene.base)
        carried = await scene.tip(N)

        verdict, settling = await _settle_to_the_end(scene)

        assert isinstance(verdict, Settled), verdict
        assert verdict.carried_from == pre_carry
        assert await scene.tip(N) == carried
        assert (await scene.ledger.read(N_BRANCH)).state is StackRecordState.ABSENT
        assert settling.verify.calls == 0
        [row] = _settled_rows(scene)
        assert row['own_work'] == 'carried'
        assert row['carried_from'] == pre_carry

    async def test_main_merged_before_the_edge_landed_blocks_naming_its_tip(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.n_merges_main_over_a_conflict()
        await scene.land_as_built_on('S')
        n_tip = await scene.tip(N)
        [s_edge] = scene.edges

        verdict, settling = await _settle_to_the_end(scene)

        assert isinstance(verdict, Blocked), verdict
        assert verdict.reason.startswith(SETTLE_BLOCK_REASON_PREFIX)
        assert 'merged main' in verdict.reason
        assert s_edge.tip in verdict.reason
        assert await scene.tip(N) == n_tip
        assert (await scene.ledger.read(N_BRANCH)).names(scene.base)
        assert settling.merger.calls == []
        assert _settled_rows(scene) == []

    async def test_an_edge_the_landing_rows_call_landed_changed_blocks_although_git_holds_its_tip(
        self, schedulers, tmp_path, monkeypatch,
    ):
        """Redundant on purpose (heuristic 10): the landed question and the git evidence are two sources.

        The dotted-path patch below is accepted, and is the only one of its kind
        here (task 14699, step 5 deviation): landed_question.py::answer_landed_question
        answers LANDED_AS_BUILT_ON whenever the tip is on main, before it reads
        any landing row, so with real git no public seam can make the two
        sources disagree.  Do not add more patches of this kind.
        """
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.land_as_built_on('S')
        await scene.n_merges_main_over_a_conflict()
        n_tip = await scene.tip(N)

        async def landed_changed(*_args, **_kwargs):
            return LandedVerdict(LandedAnswer.LANDED_CHANGED, 'injected: landed changed')

        monkeypatch.setattr(queued_work_settle, 'answer_landed_question', landed_changed)

        verdict, _ = await _settle_to_the_end(scene)

        assert isinstance(verdict, Blocked), verdict
        assert verdict.reason.startswith(SETTLE_BLOCK_REASON_PREFIX)
        assert 'task S' in verdict.reason
        assert 'landed_changed' in verdict.reason
        assert await scene.tip(N) == n_tip
        assert (await scene.ledger.read(N_BRANCH)).names(scene.base)
        assert _settled_rows(scene) == []

    async def test_a_merged_foreign_branch_blocks_naming_its_commit(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.land_as_built_on('S')
        await scene.n_merges_main_over_a_conflict()
        f_tip = await scene.n_merges_branch('F')
        n_tip = await scene.tip(N)

        verdict, _ = await _settle_to_the_end(scene)

        assert isinstance(verdict, Blocked), verdict
        assert f_tip in verdict.reason
        assert await scene.tip(N) == n_tip
        assert (await scene.ledger.read(N_BRANCH)).names(scene.base)

    async def test_uncommitted_tracked_work_is_committed_first_and_carried(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.land_as_built_on('S')
        merged_main = await scene.n_merges_main_over_a_conflict()
        (scene.n_worktree / N_FILE).write_text('n, edited\n')

        verdict, _ = await _settle_to_the_end(scene)

        assert isinstance(verdict, Settled), verdict
        carried = await scene.tip(N)
        assert (await git(scene.root, 'show', f'{carried}:{N_FILE}')).strip() == 'n, edited'
        assert await _parents(scene, carried) == [merged_main]
        assert (await git(scene.n_worktree, 'status', '--porcelain', '--untracked-files=no')).strip() == ''


class TestACarryOverAnEdgeThatLandedRebased:
    """Task 14988: an edge whose task landed rebased is on the merged main by its landing row plus its patch."""

    async def test_a_rebased_edge_with_its_landing_row_is_carried(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(
            schedulers, tmp_path, monkeypatch, built_on=(('S', LOCK), ('R', LOCK)),
        )
        await scene.land_as_built_on('S')
        await scene.land_rebased('R')
        merged_main = await scene.n_merges_main_over_a_conflict()
        pre_carry = await scene.tip(N)

        verdict, settling = await _settle_to_the_end(scene)

        assert isinstance(verdict, Settled), verdict
        assert verdict.carried_from == pre_carry
        carried = await scene.tip(N)
        assert await _tree(scene, carried) == await _tree(scene, pre_carry)
        assert await _parents(scene, carried) == [merged_main]
        assert await scene.git_ops.is_ancestor_checked(scene.base, carried) is False
        assert (await scene.ledger.read(N_BRANCH)).state is StackRecordState.ABSENT
        assert settling.verify.calls == 0
        [row] = _settled_rows(scene)
        assert row['own_work'] == 'carried'

    async def test_a_rebased_edge_without_its_landing_row_blocks_naming_it(self, schedulers, tmp_path, monkeypatch):
        """The rows are the second source: git alone, which the landed question reads, does not carry it."""
        scene = await build_settle_scene(
            schedulers, tmp_path, monkeypatch, built_on=(('S', LOCK), ('R', LOCK)),
        )
        await scene.land_as_built_on('S')
        await scene.land_rebased('R', with_row=False)
        await scene.n_merges_main_over_a_conflict()
        n_tip = await scene.tip(N)
        [r_edge] = [edge for edge in scene.edges if edge.task == 'R']

        verdict, _ = await _settle_to_the_end(scene)

        assert isinstance(verdict, Blocked), verdict
        assert verdict.reason.startswith(SETTLE_BLOCK_REASON_PREFIX)
        assert 'merged main' in verdict.reason
        assert 'task R' in verdict.reason
        assert r_edge.tip in verdict.reason
        assert 'no landing of task R is recorded' in verdict.reason
        assert await scene.tip(N) == n_tip
        assert (await scene.ledger.read(N_BRANCH)).names(scene.base)
        assert _settled_rows(scene) == []


class TestAReasonClaimsAMergeOfMainOnlyWhenOneWasFound:
    """A branch that never merged main is never blocked as one that did (review:14699:0017905ae583)."""

    @pytest.mark.defect('review:14699:0017905ae583')
    async def test_a_detached_head_keeps_the_replays_own_reason(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.land_as_built_on('S')
        await git(scene.n_worktree, 'checkout', '--detach')
        n_tip = await scene.tip(N)

        verdict, settling = await _settle_to_the_end(scene)

        assert isinstance(verdict, Blocked), verdict
        assert verdict.reason.startswith(SETTLE_BLOCK_REASON_PREFIX)
        assert f'the replay of {N_BRANCH} onto main ended refused' in verdict.reason
        assert 'merged main' not in verdict.reason
        assert await scene.tip(N) == n_tip
        assert (await scene.ledger.read(N_BRANCH)).names(scene.base)
        assert settling.merger.calls == []
        assert _settled_rows(scene) == []

    @pytest.mark.defect('review:14699:0017905ae583')
    async def test_a_branch_rebased_off_its_base_is_blocked_as_unreadable_not_as_merged_main(
        self, schedulers, tmp_path, monkeypatch,
    ):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.land_as_built_on('S')
        rc, _, err = await _run(['git', 'rebase', 'main'], cwd=scene.n_worktree)
        assert rc == 0, err
        n_tip = await scene.tip(N)

        verdict, _ = await _settle_to_the_end(scene)

        assert isinstance(verdict, Blocked), verdict
        assert verdict.reason.startswith(SETTLE_BLOCK_REASON_PREFIX)
        assert scene.base in verdict.reason
        assert 'merged main' not in verdict.reason
        assert await scene.tip(N) == n_tip
        assert (await scene.ledger.read(N_BRANCH)).names(scene.base)
        assert _settled_rows(scene) == []


class TestKeepEdges:
    async def test_keep_edges_drops_the_others_and_never_adds(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch, built_on=(('S1', LOCK), ('S2', LOCK)))
        scheduler = scene.rig.scheduler
        s2 = scene.attempt('S2')

        scheduler.keep_edges(N, [s2])

        assert [edge.built_on for edge in scheduler.built_on_of(N)] == [s2]
        with pytest.raises(ValueError, match='S1'):
            scheduler.keep_edges(N, [scene.attempt('S1')])
        assert [edge.built_on for edge in scheduler.built_on_of(N)] == [s2]
        scheduler.keep_edges(N, ())
        assert scheduler.built_on_of(N) == ()
        assert not scheduler.lock_table.leads_to_task(N, 'S2')


def _uncounted_requeues(scene: SettleScene, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    noted: list[str] = []
    scheduler = scene.rig.scheduler
    real = scheduler.note_uncounted_requeue

    def note(task_id: str) -> None:
        noted.append(task_id)
        real(task_id)

    monkeypatch.setattr(scheduler, 'note_uncounted_requeue', note)
    return noted


async def _base_edges(scene: SettleScene) -> tuple[str | None, frozenset[BaseEdge]]:
    record = await scene.ledger.read(N_BRANCH)
    if record.base is None:
        return None, frozenset()
    return record.base, (await scene.ledger.edges_of(record.base)).edges


async def _commit_on(scene: SettleScene, task_id: str, writes: dict[str, str]) -> str:
    return await commit_files(scene.worktree(task_id), writes, f'{task_id}: more work')


class TestTheRestack:
    async def test_a_resubmission_on_a_new_tip_restacks_and_the_task_waits_again(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        settling = await _settling(scene)
        await settling.waits(1)

        scene.reopen('S')
        await settling.waits(2)
        new_tip = await scene.reseal('S', new_tip=True)
        await settling.waits(3)

        base, edges = await _base_edges(scene)
        assert base is not None and base != scene.base
        assert edges == frozenset({BaseEdge('S', new_tip, BaseEdgeKind.LOCK)})
        assert await scene.git_ops.is_ancestor_checked(new_tip, await scene.tip(N)) is True
        assert await scene.git_ops.is_ancestor_checked(base, await scene.tip(N)) is True
        assert settling.verify.calls == 1
        assert _n_state(scene) is AttemptState.SEALED
        assert [edge.built_on for edge in scene.rig.scheduler.built_on_of(N)] == [scene.attempt('S')]

        await scene.land_as_built_on('S')
        scene.end('S')
        assert settling.task is not None
        verdict = await wait_responsive(settling.task, label='the settle returns its verdict')

        assert isinstance(verdict, Settled)
        assert verdict.restacks == 1
        assert settling.verify.calls == 1
        [row] = _settled_rows(scene)
        assert row['restacks'] == 1
        assert row['edges'] == [{'task_id': 'S', 'kind': 'lock', 'outcome': 'landed_as_built_on'}]
        assert await _own_paths_above_main(scene) == [N_FILE]

    async def test_a_cut_edge_restacks_onto_the_live_ones_and_frees_its_task_to_build_on_this_one(
        self, schedulers, tmp_path, monkeypatch,
    ):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch, built_on=(('S1', LOCK), ('S2', LOCK)))
        s1_tip, s2_tip = await scene.tip('S1'), await scene.tip('S2')
        scene.rig.scheduler.release('S1')
        settling = await _settling(scene)
        await settling.waits(1)

        base, edges = await _base_edges(scene)
        assert base is not None and base != scene.base
        assert edges == frozenset({BaseEdge('S2', s2_tip, BaseEdgeKind.LOCK)})
        n_tip = await scene.tip(N)
        assert await scene.git_ops.is_ancestor_checked(s1_tip, n_tip) is False
        assert not (scene.n_worktree / own_file('S1')).exists()
        assert (scene.n_worktree / own_file('S2')).exists()
        assert settling.verify.calls == 1
        assert _n_state(scene) is AttemptState.SEALED
        assert [edge.built_on for edge in scene.rig.scheduler.built_on_of(N)] == [scene.attempt('S2')]
        assert scene.rig.built_on('S1', key_of('S1'), on=(N,))
        await settling.stop()

    async def test_own_commits_that_conflict_with_the_new_tip_requeue_uncounted(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await commit_files(scene.n_worktree, {own_file('S'): 'N edits S\n'}, 'N: edit S')
        n_tip = await scene.tip(N)
        noted = _uncounted_requeues(scene, monkeypatch)
        scene.reopen('S')
        await scene.reseal('S', new_tip=True)

        verdict, settling = await _settle_to_the_end(scene)

        assert isinstance(verdict, Requeued)
        assert verdict.cause is RequeueCause.QUEUED_WORK_RESTACK_CONFLICT
        assert own_file('S') in verdict.detail
        assert await scene.tip(N) == n_tip
        assert (await scene.ledger.read(N_BRANCH)).base == scene.base
        assert noted == [N]
        assert settling.verify.calls == 0

    async def test_tips_that_no_longer_merge_together_requeue_uncounted(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch, built_on=(('S1', LOCK), ('S2', LOCK)))
        n_tip = await scene.tip(N)
        noted = _uncounted_requeues(scene, monkeypatch)
        scene.reopen('S2')
        await _commit_on(scene, 'S2', {own_file('S1'): 'S2 writes it too\n'})
        scene.register.seal(scene.attempt('S2'))

        verdict, _ = await _settle_to_the_end(scene)

        assert isinstance(verdict, Requeued)
        assert verdict.cause is RequeueCause.QUEUED_WORK_RESTACK_CONFLICT
        assert await scene.tip(N) == n_tip
        assert (await scene.ledger.read(N_BRANCH)).base == scene.base
        assert noted == [N]

    async def test_a_git_fault_while_building_the_base_is_an_unknown_round(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        n_tip = await scene.tip(N)
        faulty = {'on': True}

        async def run(cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
            if faulty['on'] and cmd[:2] == ['git', 'commit-tree']:
                return 128, '', 'fatal: injected commit-tree failure'
            return await _run(cmd, cwd=cwd)

        scene.reopen('S')
        await scene.reseal('S', new_tip=True)
        settling = Settling(scene, VirtualWait(scene.clock), run=run)
        await settling.start()
        await settling.waits(1)

        assert await scene.tip(N) == n_tip
        assert (await scene.ledger.read(N_BRANCH)).base == scene.base
        assert settling.verify.calls == 0
        assert _n_state(scene) is AttemptState.WORKING

        faulty['on'] = False
        await settling.wait.elapse()
        await settling.waits(2)

        assert (await scene.ledger.read(N_BRANCH)).base != scene.base
        assert settling.verify.calls == 1
        await settling.stop()

    async def test_a_red_verify_after_the_restack_is_verify_red_on_the_new_base(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        scene.reopen('S')
        new_tip = await scene.reseal('S', new_tip=True)

        verdict, settling = await _settle_to_the_end(scene, verify=[False])

        base, edges = await _base_edges(scene)
        assert verdict == VerifyRed(restacked_onto=base)
        assert isinstance(verdict, VerifyRed) and verdict.after_restack, verdict
        assert base is not None and base != scene.base
        assert edges == frozenset({BaseEdge('S', new_tip, BaseEdgeKind.LOCK)})
        assert settling.verify.calls == 1

    async def test_an_edge_that_landed_before_a_restack_is_reported_when_the_task_settles(
        self, schedulers, tmp_path, monkeypatch,
    ):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch, built_on=(('S1', LOCK), ('S2', LOCK)))
        await scene.land_changed('S1')
        scene.reopen('S2')
        s2_tip = await scene.reseal('S2', new_tip=True)

        settling = await _settling(scene)
        await settling.waits(1)

        assert settling.verify.calls == 1
        assert (await _base_edges(scene))[1] == frozenset({BaseEdge('S2', s2_tip, BaseEdgeKind.LOCK)})
        await scene.land_as_built_on('S2')
        scene.end('S2')
        assert settling.task is not None
        verdict = await wait_responsive(settling.task, label='the settle returns its verdict')

        assert isinstance(verdict, Settled)
        assert [(answer.edge.task, answer.state) for answer in verdict.edges] == [
            ('S1', EdgeState.LANDED_CHANGED), ('S2', EdgeState.LANDED_AS_BUILT_ON),
        ]
        [row] = _settled_rows(scene)
        assert row['edges'] == [
            {'task_id': 'S1', 'kind': 'lock', 'outcome': 'landed_changed'},
            {'task_id': 'S2', 'kind': 'lock', 'outcome': 'landed_as_built_on'},
        ]
        assert row['restacks'] == 1
        assert row['verify_rerun'] is True
        assert settling.verify.calls == 2, 'S1 landed changed, so the replay onto main is verified'
        assert await _own_paths_above_main(scene) == [N_FILE]



class TestTheSettleLeavesThePreEnqueueWindow:
    """A run leaves the window at its first wait OR verify (task 15057).

    The strand sweep times the window, and its threshold excludes a
    task-role verify, so no settle verify may run inside it.  A settle with
    neither a wait nor a verify stays inside the window, so the sweep still
    times it.
    """

    async def test_a_restack_before_any_wait_leaves_the_window_before_its_verify(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        scene.reopen('S')
        await scene.reseal('S', new_tip=True)

        settling = await _settling(scene)
        await settling.waits(1)

        assert settling.windows_left_at_verify == [1]
        assert len(settling.windows_left) == 1, 'the wait after the verify does not leave again'
        await settling.stop()

    async def test_a_replay_onto_main_with_a_verify_leaves_the_window_before_it(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.land_changed('S')

        verdict, settling = await _settle_to_the_end(scene)

        assert isinstance(verdict, Settled) and verdict.verify_rerun
        assert settling.windows_left_at_verify == [1]
        assert len(settling.windows_left) == 1

    async def test_two_verifies_in_one_run_leave_the_window_once(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch, built_on=(('S1', LOCK), ('S2', LOCK)))
        await scene.land_changed('S1')
        scene.reopen('S2')
        await scene.reseal('S2', new_tip=True)

        settling = await _settling(scene)
        await settling.waits(1)
        await scene.land_as_built_on('S2')
        scene.end('S2')
        assert settling.task is not None
        verdict = await wait_responsive(settling.task, label='the settle returns its verdict')

        assert isinstance(verdict, Settled) and verdict.verify_rerun
        assert settling.windows_left_at_verify == [1, 1]
        assert len(settling.windows_left) == 1

    async def test_a_settle_with_neither_a_wait_nor_a_verify_stays_inside_the_window(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        await scene.land_as_built_on('S')

        verdict, settling = await _settle_to_the_end(scene)

        assert isinstance(verdict, Settled)
        assert settling.verify.calls == 0
        assert settling.windows_left == []

class TestARestartAfterARestack:
    """A settle that re-stacked N recorded a base no launch announced; a fresh settle still reads its start."""

    @pytest.mark.defect('followup:12591:09a8f30c45fd2bce')
    async def test_a_fresh_settle_answers_the_restacked_base_and_settles(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        settling = await _settling(scene)
        await settling.waits(1)
        scene.reopen('S')
        await settling.waits(2)
        await scene.reseal('S', new_tip=True)
        await settling.waits(3)
        restacked, _ = await _base_edges(scene)
        assert restacked is not None and restacked != scene.base
        dispatched = scene.store.fetch_events_by_type_all_runs(EventType.early_start_dispatched, task_id=N)
        assert restacked not in [row['data']['base'] for row in dispatched], 'no launch announced the re-stacked base'
        announced = len(_waiting_rows(scene))
        await settling.stop()

        after = await restart_settle_scene(scene, schedulers, tmp_path, monkeypatch)
        assert after.base == restacked
        fresh = Settling(after, VirtualWait(after.clock))
        await fresh.start()
        await fresh.waits(1)

        assert _n_state(after) is AttemptState.SEALED, 'S answered live in order, not unknown'
        [row] = _waiting_rows(after)[announced:]
        assert [attempt['task_id'] for attempt in row['attempts']] == ['S']
        assert _alarms(after, category=queued_work_settle.UNKNOWN_CATEGORY) == []

        await after.land_as_built_on('S')
        after.end('S')
        assert fresh.task is not None
        verdict = await wait_responsive(fresh.task, label='the fresh settle returns its verdict')

        assert isinstance(verdict, Settled)
        assert [(answer.edge.task, answer.state) for answer in verdict.edges] == [('S', EdgeState.LANDED_AS_BUILT_ON)]
        assert await _own_paths_above_main(after) == [N_FILE]


def _returned_rows(scene: SettleScene) -> list[dict]:
    return [row['data'] for row in scene.store.fetch_events_by_type(EventType.early_start_returned) if row['task_id'] == N]


class TestADependencyThatDropsOut:
    @pytest.mark.parametrize(
        'built_on',
        [(('P', DEPENDENCY),), (('S', LOCK), ('P', DEPENDENCY))],
        ids=['alone', 'beside-a-live-lock-edge'],
    )
    async def test_the_task_returns_with_its_branch_and_record(self, schedulers, tmp_path, monkeypatch, built_on):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch, built_on=built_on)
        n_tip, p_tip = await scene.tip(N), await scene.tip('P')
        noted = _uncounted_requeues(scene, monkeypatch)
        settling = await _settling(scene)
        await settling.waits(1)

        scene.end('P')
        assert settling.task is not None
        verdict = await wait_responsive(settling.task, label='the settle returns its verdict')

        assert verdict == Returned(BaseEdge('P', p_tip, BaseEdgeKind.DEPENDENCY))
        assert _returned_rows(scene) == [{'dependency': 'P', 'tip': p_tip}]
        assert noted == [N]
        assert await scene.tip(N) == n_tip
        assert (await scene.ledger.read(N_BRANCH)).base == scene.base
        assert settling.verify.calls == 0
        assert _settled_rows(scene) == []

    async def test_a_dependency_that_landed_changed_is_not_a_return(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch, built_on=(('P', DEPENDENCY),))
        await scene.land_changed('P')
        scene.end('P')

        verdict, settling = await _settle_to_the_end(scene)

        assert isinstance(verdict, Settled)
        assert _returned_rows(scene) == []
        assert settling.verify.calls == 1


_S_FILE = own_file('S')


async def _conflict_scene(
    schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, commits: int = 1) -> SettleScene:
    """N's own commits rewrite S's file; S's work landed changed and its attempt ended, so the replay onto main conflicts."""
    scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
    for n in range(commits):
        await commit_files(scene.n_worktree, {_S_FILE: f'N edits S {n}\n'}, f'N: edit S {n}')
    await scene.land_changed('S')
    scene.end('S')
    return scene


async def _settle_with(
    scene: SettleScene, merger: ScriptedMerger, *, verify: list[bool] | None = None,
    run: Callable[..., Awaitable[tuple[int, str, str]]] = _run,
) -> tuple[SettleVerdict, Settling]:
    settling = Settling(scene, VirtualWait(scene.clock), verify=ScriptedVerify(list(verify or [])), merger=merger, run=run)
    await settling.start()
    assert settling.task is not None
    return await wait_responsive(settling.task, label='the settle returns its verdict'), settling


class TestThePausedReplay:
    async def test_the_merger_resolves_the_paused_replay_and_the_settle_completes_it(self, schedulers, tmp_path, monkeypatch):
        scene = await _conflict_scene(schedulers, tmp_path, monkeypatch)
        merger = ScriptedMerger(resolution='resolved\n')

        verdict, settling = await _settle_with(scene, merger)

        assert isinstance(verdict, Settled)
        assert verdict.conflict_resolved
        assert [paused.conflicted_paths for paused in merger.calls] == [(_S_FILE,)]
        assert merger.calls[0].worktree == scene.n_worktree
        assert settling.verify.calls == 1
        assert (scene.n_worktree / _S_FILE).read_text() == 'resolved\n'
        assert await _starts_at_main(scene)
        assert (await scene.ledger.read(N_BRANCH)).state is StackRecordState.ABSENT
        [row] = _settled_rows(scene)
        assert row['conflict_resolved'] is True

    async def test_a_second_paused_commit_goes_back_to_the_merger(self, schedulers, tmp_path, monkeypatch):
        scene = await _conflict_scene(schedulers, tmp_path, monkeypatch, commits=2)
        merger = ScriptedMerger(resolution='resolved\n')

        verdict, _ = await _settle_with(scene, merger)

        assert isinstance(verdict, Settled)
        assert len(merger.calls) == 2

    async def test_more_pauses_than_the_merge_retries_abort_and_block(self, schedulers, tmp_path, monkeypatch):
        scene = await _conflict_scene(schedulers, tmp_path, monkeypatch, commits=2)
        monkeypatch.setattr(scene.config, 'max_merge_retries', 1)
        n_tip = await scene.tip(N)
        merger = ScriptedMerger(resolution='resolved\n')

        verdict, _ = await _settle_with(scene, merger)

        assert isinstance(verdict, Blocked)
        assert _S_FILE in verdict.reason
        assert len(merger.calls) == 1
        assert await scene.tip(N) == n_tip
        assert (await scene.ledger.read(N_BRANCH)).base == scene.base

    async def test_a_declining_merger_aborts_the_replay_and_blocks_naming_the_conflict(self, schedulers, tmp_path, monkeypatch):
        scene = await _conflict_scene(schedulers, tmp_path, monkeypatch)
        n_tip = await scene.tip(N)

        verdict, settling = await _settle_with(scene, ScriptedMerger())

        assert isinstance(verdict, Blocked)
        assert verdict.reason.startswith(SETTLE_BLOCK_REASON_PREFIX)
        assert _S_FILE in verdict.reason
        assert 'the merger declined' in verdict.reason
        assert await scene.tip(N) == n_tip
        assert (await git(scene.n_worktree, 'rev-parse', 'HEAD')).strip() == n_tip
        assert (await scene.ledger.read(N_BRANCH)).base == scene.base
        assert settling.verify.calls == 0
        assert _settled_rows(scene) == []

    async def test_a_continue_that_fails_its_check_blocks_with_its_detail(self, schedulers, tmp_path, monkeypatch):
        scene = await _conflict_scene(schedulers, tmp_path, monkeypatch)
        run = _FailOnceAfter(after=('rebase', '--continue'), fails=('symbolic-ref',), stderr='injected check failure')

        verdict, _ = await _settle_with(scene, ScriptedMerger(resolution='resolved\n'), run=run)

        assert run.failed
        assert isinstance(verdict, Blocked)
        assert 'injected check failure' in verdict.reason

    async def test_an_abort_that_fails_blocks_with_its_detail(self, schedulers, tmp_path, monkeypatch):
        scene = await _conflict_scene(schedulers, tmp_path, monkeypatch)
        run = _FailOnceAfter(after=('rebase', '--abort'), fails=('rev-parse', 'HEAD'), stderr='injected abort failure')

        verdict, _ = await _settle_with(scene, ScriptedMerger(), run=run)

        assert run.failed
        assert isinstance(verdict, Blocked)
        assert 'injected abort failure' in verdict.reason
        assert _S_FILE in verdict.reason


@dataclass
class _FailOnceAfter:
    """The settle's git runner: once a command carrying every word of *after* has run, the next one carrying every word of *fails* fails with *stderr*."""

    after: tuple[str, ...]
    fails: tuple[str, ...]
    stderr: str
    armed: bool = False
    failed: bool = False

    async def __call__(self, cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
        if self.armed and not self.failed and all(word in cmd for word in self.fails):
            self.failed = True
            return 128, '', f'fatal: {self.stderr}'
        result = await _run(cmd, cwd=cwd)
        if all(word in cmd for word in self.after):
            self.armed = True
        return result


def _alarms(scene: SettleScene, *, status: str | None = 'pending', category: str | None = None) -> list[Escalation]:
    return [
        esc for esc in scene.escalations.get_by_task(N, status=status, agent_role=SETTLE_AGENT_ROLE)
        if category is None or esc.category == category
    ]


def _alerting(scene: SettleScene, monkeypatch: pytest.MonkeyPatch, *, alert_secs: float = 600.0) -> None:
    monkeypatch.setattr(scene.config.early_start, 'merge_entry_alert_secs', alert_secs)


class TestTheWaitAlarm:
    async def test_a_long_wait_files_one_non_gating_escalation_that_closes_when_the_wait_ends(
        self, schedulers, tmp_path, monkeypatch,
    ):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch, built_on=(('S1', LOCK), ('S2', LOCK)))
        _alerting(scene, monkeypatch)
        settling = await _settling(scene)
        await settling.waits(1)

        await settling.wait.elapse()
        await settling.waits(2)
        assert _alarms(scene) == []

        for asked in range(3, 6):
            await settling.wait.elapse()
            await settling.waits(asked)

        [alarm] = _alarms(scene)
        assert alarm.level == 1
        assert alarm.severity == 'blocking'
        assert alarm.category == 'merge_request_stuck'
        assert not needs_human(alarm), 'an L1 blocking alarm that needs no human does not gate the workflow'
        for task_id in ('S1', 'S2'):
            assert f'task {task_id} attempt {scene.attempt(task_id).serial}' in alarm.detail

        for task_id in ('S1', 'S2'):
            await scene.land_as_built_on(task_id)
            scene.end(task_id)
        assert settling.task is not None
        verdict = await wait_responsive(settling.task, label='the settle returns its verdict')

        assert isinstance(verdict, Settled)
        assert _alarms(scene) == []
        [closed] = _alarms(scene, status=None)
        assert closed.id == alarm.id and closed.status == 'resolved'

    async def test_a_cancelled_settle_closes_its_wait_alarm(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        _alerting(scene, monkeypatch, alert_secs=300.0)
        settling = await _settling(scene)
        await settling.waits(1)
        await settling.wait.elapse()
        await settling.waits(2)
        assert len(_alarms(scene)) == 1

        await settling.stop()

        assert _alarms(scene) == []
        assert [esc.status for esc in _alarms(scene, status=None)] == ['resolved']

    @pytest.mark.defect('followup:12590:9ed02edd1e879350')
    async def test_a_second_run_after_the_way_back_files_its_own_wait_alarm(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        _alerting(scene, monkeypatch)
        settling = Settling(scene, VirtualWait(scene.clock), verify=ScriptedVerify([False]))
        await settling.start()

        # The first run waits long enough to alarm, then re-stacks onto a red verify.
        await settling.waits(1)
        await settling.wait.elapse()
        await settling.waits(2)
        await settling.wait.elapse()
        await settling.waits(3)
        [first] = _alarms(scene, category=queued_work_settle.WAIT_CATEGORY)
        scene.reopen('S')
        await settling.waits(4)
        await scene.reseal('S', new_tip=True)
        assert settling.task is not None
        verdict = await wait_responsive(settling.task, label='the settle returns its verdict')
        assert isinstance(verdict, VerifyRed) and verdict.after_restack, verdict
        assert _alarms(scene) == []
        assert [esc.status for esc in _alarms(scene, status=None) if esc.id == first.id] == ['resolved']

        # The way back: the same settle runs again at the next merge entry.
        await settling.start()
        await settling.waits(5)
        assert _alarms(scene, category=queued_work_settle.WAIT_CATEGORY) == []
        await settling.wait.elapse()
        await settling.waits(6)
        assert _alarms(scene, category=queued_work_settle.WAIT_CATEGORY) == [], 'this run has waited only one poll'
        await settling.wait.elapse()
        await settling.waits(7)

        [second] = _alarms(scene, category=queued_work_settle.WAIT_CATEGORY)
        assert second.id != first.id
        assert len(_waiting_rows(scene)) == 2
        assert len(settling.windows_left) == 2

        # The second run settles: the settled row reports the wait over BOTH runs.
        await scene.land_as_built_on('S')
        scene.end('S')
        assert isinstance(await wait_responsive(settling.task, label='the second run settles'), Settled)
        assert _alarms(scene) == []
        [row] = _settled_rows(scene)
        assert row['waited_secs'] == 1200.0, 'two elapsed polls of 300s in each run, not only this run\'s 600s'


class TestTheUnknownStreakAlarm:
    async def test_unknown_rounds_in_a_row_file_one_escalation_and_nothing_moves(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        n_tip = await scene.tip(N)
        await scene.land_as_built_on('S')

        def raising(*_args, **_kwargs):
            raise RuntimeError('injected read failure')

        monkeypatch.setattr(scene.store, 'latest_merge_finalized', raising)
        settling = await _settling(scene)
        await settling.waits(1)
        for asked in range(2, 6):
            await settling.wait.elapse()
            await settling.waits(asked)

        [alarm] = _alarms(scene)
        assert alarm.category == 'landing_detector_git_error'
        assert alarm.level == 1 and alarm.severity == 'blocking'
        assert not needs_human(alarm), 'an L1 blocking alarm that needs no human does not gate the workflow'
        assert 'injected read failure' in alarm.detail
        assert settling.task is not None and not settling.task.done()
        assert await scene.tip(N) == n_tip
        assert settling.verify.calls == 0
        await settling.stop()
        assert _alarms(scene) == []

    async def test_a_known_round_resets_the_streak(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        real = scene.store.latest_merge_finalized
        faulty = {'on': True}

        def flaky(*args, **kwargs):
            if faulty['on']:
                raise RuntimeError('injected read failure')
            return real(*args, **kwargs)

        monkeypatch.setattr(scene.store, 'latest_merge_finalized', flaky)
        settling = await _settling(scene)
        await settling.waits(1)
        await settling.wait.elapse()
        await settling.waits(2)
        faulty['on'] = False
        await settling.wait.elapse()
        await settling.waits(3)
        faulty['on'] = True
        for asked in range(4, 6):
            await settling.wait.elapse()
            await settling.waits(asked)

        assert _alarms(scene) == []
        await settling.stop()

    async def test_a_second_run_after_the_way_back_files_its_own_unknown_alarm(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        streak = scene.config.early_start.unknown_streak_alert
        assert streak >= 2, 'the second run must have a round before its alarm'
        scene.reopen('S')
        await scene.reseal('S', new_tip=True)
        real = scene.store.latest_merge_finalized
        faulty = {'on': True}

        def flaky(*args, **kwargs):
            if faulty['on']:
                raise RuntimeError('injected read failure')
            return real(*args, **kwargs)

        monkeypatch.setattr(scene.store, 'latest_merge_finalized', flaky)
        settling = Settling(scene, VirtualWait(scene.clock), verify=ScriptedVerify([False]))
        await settling.start()

        # The first run alarms on its unknown streak, then re-stacks onto a red verify.
        await settling.waits(1)
        for asked in range(2, streak + 1):
            await settling.wait.elapse()
            await settling.waits(asked)
        [first] = _alarms(scene, category=queued_work_settle.UNKNOWN_CATEGORY)
        faulty['on'] = False
        await settling.wait.elapse()
        assert settling.task is not None
        verdict = await wait_responsive(settling.task, label='the settle returns its verdict')
        assert isinstance(verdict, VerifyRed) and verdict.after_restack, verdict
        assert _alarms(scene) == []
        assert [esc.status for esc in _alarms(scene, status=None) if esc.id == first.id] == ['resolved']

        # The way back: the same settle runs again, and its own streak alarms.
        faulty['on'] = True
        await settling.start()
        await settling.waits(streak + 1)
        for asked in range(2, streak):
            await settling.wait.elapse()
            await settling.waits(streak + asked)
        assert _alarms(scene, category=queued_work_settle.UNKNOWN_CATEGORY) == []
        await settling.wait.elapse()
        await settling.waits(2 * streak)

        [second] = _alarms(scene, category=queued_work_settle.UNKNOWN_CATEGORY)
        assert second.id != first.id
        await settling.stop()
        assert _alarms(scene) == []


@dataclass(frozen=True)
class _Request:
    """A merge request as the halted-lane read answers it: the two fields the alarm names."""

    request_id: str
    lane: str


@dataclass
class _HaltedLanes:
    """The merge lanes' halted-lane read: each task's undecided request waiting in a halted lane."""

    waiting: dict[str, _Request] = field(default_factory=dict)

    def halted_lane_waiter(self, task_id: str) -> _Request | None:
        return self.waiting.get(task_id)


_FIX = {'id': N, 'metadata': {'main_health_signature': 'sig-red-main'}}


class TestHaltedLanePortFor:
    async def test_a_main_health_fix_gets_the_lanes_read(self):
        lanes = _HaltedLanes({'S': _Request('mr-S', 'normal')})

        port = halted_lane_port_for(_FIX, lanes)

        assert port is not None
        assert port('S') == _Request('mr-S', 'normal')
        assert port('T') is None

    @pytest.mark.parametrize(
        'task',
        [{'id': N}, {'id': N, 'metadata': {}}, {'id': N, 'metadata': {'main_health_signature': '  '}}],
        ids=['no-metadata', 'no-signature', 'blank-signature'],
    )
    async def test_a_task_without_the_signature_gets_none(self, task):
        assert halted_lane_port_for(task, _HaltedLanes({'S': _Request('mr-S', 'normal')})) is None

    async def test_a_fix_gets_none_without_lanes(self):
        assert halted_lane_port_for(_FIX, None) is None


def _halted_lane_settling(scene: SettleScene, port: Callable[[str], _Request | None]) -> Settling:
    return Settling(scene, VirtualWait(scene.clock), halted_lane_waiter=port)


class TestTheHaltedLaneAlarm:
    """A main-health fix waiting on a merge request in a halted lane alarms at once (task 14732)."""

    async def test_a_fix_built_on_a_request_in_a_halted_lane_alarms_at_its_first_wait_naming_it(
        self, schedulers, tmp_path, monkeypatch,
    ):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        lanes = _HaltedLanes({'S': _Request('mr-S', 'normal')})
        settling = _halted_lane_settling(scene, lanes.halted_lane_waiter)
        await settling.start()
        await settling.waits(1)

        [alarm] = _alarms(scene)
        assert alarm.category == queued_work_settle.WAIT_CATEGORY
        assert alarm.level == 1
        assert alarm.severity == 'blocking'
        assert not needs_human(alarm), 'an L1 blocking alarm that needs no human does not gate the workflow'
        assert f'task S attempt {scene.attempt("S").serial}' in alarm.detail
        assert 'mr-S' in alarm.detail
        assert 'normal' in alarm.detail
        assert scene.clock.now == 1000.0, 'filed before any poll elapsed'

        for asked in (2, 3):
            await settling.wait.elapse()
            await settling.waits(asked)
        assert [esc.id for esc in _alarms(scene)] == [alarm.id], 'one wait alarm per run'

        # The waiter's request was cancelled: its attempt drops out, and the fix cuts the edge.
        scene.end('S')
        assert settling.task is not None
        verdict = await wait_responsive(settling.task, label='the settle returns its verdict')

        assert isinstance(verdict, Settled)
        assert [answer.state for answer in verdict.edges] == [EdgeState.DROPPED_OUT]
        assert _alarms(scene) == []
        [closed] = _alarms(scene, status=None)
        assert closed.id == alarm.id and closed.status == 'resolved'

    async def test_a_lane_that_halts_while_the_fix_waits_alarms_at_the_next_round(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        lanes = _HaltedLanes()
        settling = _halted_lane_settling(scene, lanes.halted_lane_waiter)
        await settling.start()
        await settling.waits(1)
        assert _alarms(scene) == []
        await settling.wait.elapse()
        await settling.waits(2)
        assert _alarms(scene) == []

        lanes.waiting['S'] = _Request('mr-S', 'normal')
        await settling.wait.elapse()
        await settling.waits(3)

        [alarm] = _alarms(scene)
        assert 'mr-S' in alarm.detail
        await settling.stop()
        assert _alarms(scene) == []

    async def test_a_read_that_raises_is_logged_once_and_leaves_the_wait_and_its_time_alarm(
        self, schedulers, tmp_path, monkeypatch, caplog,
    ):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        _alerting(scene, monkeypatch, alert_secs=600.0)

        def raising(task_id: str) -> _Request | None:
            raise RuntimeError('injected lane read failure')

        settling = _halted_lane_settling(scene, raising)
        with caplog.at_level(logging.WARNING, logger='orchestrator.queued_work_settle'):
            await settling.start()
            await settling.waits(1)
            assert _alarms(scene) == []
            assert settling.task is not None and not settling.task.done()

            for asked in (2, 3):
                await settling.wait.elapse()
                await settling.waits(asked)

        [alarm] = _alarms(scene)
        assert 'has waited' in alarm.detail, 'the time arm stays the backstop'
        failures = [record for record in caplog.records if 'waits in a halted merge lane' in record.getMessage()]
        assert len(failures) == 1, 'three rounds of a failing read log once per run'
        await settling.stop()

    async def test_a_lane_that_halts_after_the_time_arm_filed_files_no_second_alarm(
        self, schedulers, tmp_path, monkeypatch,
    ):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        _alerting(scene, monkeypatch, alert_secs=600.0)
        lanes = _HaltedLanes()
        settling = _halted_lane_settling(scene, lanes.halted_lane_waiter)
        await settling.start()
        await settling.waits(1)
        for asked in (2, 3):
            await settling.wait.elapse()
            await settling.waits(asked)
        [alarm] = _alarms(scene)
        assert 'has waited' in alarm.detail

        lanes.waiting['S'] = _Request('mr-S', 'normal')
        for asked in (4, 5):
            await settling.wait.elapse()
            await settling.waits(asked)

        [still] = _alarms(scene)
        assert still.id == alarm.id, 'one wait alarm per run, whichever arm files it'
        assert 'mr-S' not in still.detail
        await settling.stop()

    async def test_a_dependency_edge_in_a_halted_lane_is_named_as_one(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch, built_on=(('P', DEPENDENCY),))
        p_tip = await scene.tip('P')
        lanes = _HaltedLanes({'P': _Request('mr-P', 'normal')})
        settling = _halted_lane_settling(scene, lanes.halted_lane_waiter)
        await settling.start()
        await settling.waits(1)

        [alarm] = _alarms(scene)
        serial = scene.attempt('P').serial
        assert f'task P attempt {serial} (live_in_order), a dependency edge: merge request mr-P' in alarm.detail
        assert 'returns to pending on a dependency edge' in alarm.detail

        # The waiter's request was cancelled: the dependency dropped out, and the fix returns to pending.
        scene.end('P')
        assert settling.task is not None
        verdict = await wait_responsive(settling.task, label='the settle returns its verdict')

        assert verdict == Returned(BaseEdge('P', p_tip, BaseEdgeKind.DEPENDENCY))
        assert _alarms(scene) == []


class TestCloseSettleAlarms:
    async def test_it_resolves_every_pending_alarm_of_the_settle(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        queue = scene.escalations
        for task_id, category in (('N', 'merge_request_stuck'), ('M', 'landing_detector_git_error')):
            queue.submit(Escalation(
                id=queue.make_id(task_id), task_id=task_id, agent_role=SETTLE_AGENT_ROLE, severity='blocking',
                category=category, summary='left from before a restart', level=1,
            ))
        other = Escalation(
            id=queue.make_id('N'), task_id='N', agent_role='someone-else', severity='blocking',
            category='merge_request_stuck', summary='not the settle', level=1,
        )
        queue.submit(other)

        closed = close_settle_alarms(queue)

        assert len(closed) == 2
        assert [esc.id for esc in queue.get_pending()] == [other.id]
        assert close_settle_alarms(None) == []


@dataclass
class _ToggledLedgerRun:
    """A git runner that fails every command naming the stack-base namespace while ``down`` is set."""

    down: bool = True

    async def __call__(self, cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
        if self.down and any(STACK_BASE_REF_NAMESPACE in part for part in cmd):
            return 128, '', 'fatal: injected'
        return await _run(cmd, cwd=cwd)


def _unreadable_settling(scene: SettleScene, ledger_run: _ToggledLedgerRun) -> Settling:
    """N's settle starting on an UNREADABLE entry; only its entry reader reads through *ledger_run*."""
    return Settling(
        scene,
        VirtualWait(scene.clock),
        entry=SettleEntry(SettleEntryState.UNREADABLE, detail='injected'),
        read_entry=functools.partial(
            read_settle_entry, StackBaseLedger(scene.root, ledger_run), N_BRANCH, marked=True,
        ),
    )


class TestAnUnreadableEntry:
    """PRD 5.6 step 3, invariant 5: an entry that cannot be read is an unknown round, never a replay onto main."""

    @pytest.mark.defect('review:12590:6d8658acdc6d')
    async def test_unknown_rounds_move_nothing_alarm_once_then_the_settle_waits_and_lands(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        n_tip = await scene.tip(N)
        built_on = scene.rig.scheduler.built_on_of(N)
        streak = scene.config.early_start.unknown_streak_alert
        ledger_run = _ToggledLedgerRun()
        settling = _unreadable_settling(scene, ledger_run)
        await settling.start()

        for asked in range(1, streak + 1):
            if asked > 1:
                await settling.wait.elapse()
            await settling.waits(asked)
            assert settling.task is not None and not settling.task.done()
            assert await scene.tip(N) == n_tip
            assert (await scene.ledger.read(N_BRANCH)).base == scene.base
            assert settling.verify.calls == 0
            assert _settled_rows(scene) == []
            assert scene.rig.scheduler.built_on_of(N) == built_on
            assert _n_state(scene) is AttemptState.WORKING
            unknown = _alarms(scene, category=queued_work_settle.UNKNOWN_CATEGORY)
            assert len(unknown) == (1 if asked == streak else 0), (asked, unknown)
        assert _waiting_rows(scene) == []

        ledger_run.down = False
        await settling.wait.elapse()
        await settling.waits(streak + 1)

        assert _n_state(scene) is AttemptState.SEALED
        assert len(_waiting_rows(scene)) == 1
        assert settling.verify.calls == 0

        await scene.land_as_built_on('S')
        await settling.wait.elapse()
        assert settling.task is not None
        verdict = await wait_responsive(settling.task, label='the settle returns its verdict')

        assert isinstance(verdict, Settled)
        assert [(answer.edge.task, answer.state) for answer in verdict.edges] == [('S', EdgeState.LANDED_AS_BUILT_ON)]
        assert await _own_paths_above_main(scene) == [N_FILE]
        assert _alarms(scene) == []

    @pytest.mark.defect('review:12590:6d8658acdc6d')
    async def test_a_record_forgotten_while_unreadable_is_not_stacked_and_moves_nothing(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        n_tip = await scene.tip(N)
        built_on = scene.rig.scheduler.built_on_of(N)
        ledger_run = _ToggledLedgerRun()
        settling = _unreadable_settling(scene, ledger_run)
        await settling.start()
        await settling.waits(1)

        await scene.ledger.forget(N_BRANCH)
        ledger_run.down = False
        await settling.wait.elapse()
        assert settling.task is not None
        verdict = await wait_responsive(settling.task, label='the settle returns its verdict')

        assert isinstance(verdict, queued_work_settle.NotStacked), verdict
        assert await scene.tip(N) == n_tip
        assert settling.verify.calls == 0
        assert _settled_rows(scene) == []
        assert scene.rig.scheduler.built_on_of(N) == built_on

    @pytest.mark.parametrize('state', [SettleEntryState.UNREADABLE, SettleEntryState.NOT_STACKED])
    async def test_answer_edges_refuses_an_entry_that_is_not_stacked(self, schedulers, tmp_path, monkeypatch, state):
        scene = await build_settle_scene(schedulers, tmp_path, monkeypatch)
        entry = SettleEntry(state, detail='injected')

        with pytest.raises(ValueError, match=state.value):
            await answer_edges(
                entry,
                git_ops=scene.git_ops,
                start=await built_on_start(_run, scene.root, await _entry(scene)),
                landings=scene.store,
                register=scene.register,
                built_on=scene.rig.scheduler.built_on_of(N),
                built_at=scene.attempt(N).serial,
            )
