"""The settle at merge entry, on the module scene (task 12590; plans/start-on-queued-work-prd.md section 5.6).

A real repository, the real scheduler's attempt register and lock table, a
real event store and escalation queue, and a virtual clock
(``_queued_work_settle_rig``).  A git failure is forced only through an
injected runner.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _queued_work_settle_rig import N_BRANCH, N, SettleScene, build_settle_scene

from orchestrator.branch_stack import StackBaseLedger
from orchestrator.lock_table import EdgeKind
from orchestrator.queued_work_settle import (
    EdgeAnswer,
    EdgeState,
    SettleEntry,
    SettleEntryState,
    answer_edges,
    built_on_start,
    read_settle_entry,
)

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.asyncio, pytest.mark.medium]

LOCK, DEPENDENCY = EdgeKind.LOCK, EdgeKind.DEPENDENCY
_MARK = {'early_start': {'ledger_record': True}}


async def _failing_run(cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
    return 128, '', 'fatal: injected'


async def _entry(scene: SettleScene, *, metadata: dict | None = None) -> SettleEntry:
    return await read_settle_entry(scene.ledger, N_BRANCH, task_metadata=metadata)


async def _answers(scene: SettleScene) -> dict[str, EdgeAnswer]:
    entry = await _entry(scene)
    assert entry.state is SettleEntryState.STACKED
    start = built_on_start(scene.store, N, entry.base)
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
    async def test_a_branch_with_no_record_is_not_stacked(self, tmp_path, monkeypatch):
        scene = await build_settle_scene(tmp_path, monkeypatch)
        await scene.ledger.forget(N_BRANCH)

        entry = await _entry(scene, metadata=_MARK)

        assert entry.state is SettleEntryState.NOT_STACKED
        assert not entry.applies

    async def test_a_record_whose_base_has_edges_is_stacked_and_carries_them(self, tmp_path, monkeypatch):
        scene = await build_settle_scene(tmp_path, monkeypatch, built_on=(('S1', LOCK), ('P', DEPENDENCY)))

        entry = await _entry(scene)

        assert entry.state is SettleEntryState.STACKED
        assert entry.applies
        assert entry.base == scene.base
        assert entry.edges == frozenset(scene.edges)

    async def test_a_record_whose_base_has_no_edges_is_todays_path(self, tmp_path, monkeypatch):
        scene = await build_settle_scene(tmp_path, monkeypatch)
        main = await scene.main()
        await scene.ledger.record(N_BRANCH, main)

        entry = await _entry(scene, metadata=_MARK)

        assert entry.state is SettleEntryState.NOT_STACKED

    @pytest.mark.parametrize(
        ('metadata', 'expected'),
        [(_MARK, SettleEntryState.UNREADABLE), (None, SettleEntryState.NOT_STACKED), ({}, SettleEntryState.NOT_STACKED)],
        ids=['marked', 'no-metadata', 'unmarked'],
    )
    async def test_an_unreadable_record_settles_only_with_the_mark(self, tmp_path, monkeypatch, metadata, expected):
        scene = await build_settle_scene(tmp_path, monkeypatch)
        failing = StackBaseLedger(scene.root, _failing_run)

        entry = await read_settle_entry(failing, N_BRANCH, task_metadata=metadata)

        assert entry.state is expected
        assert entry.applies is (expected is SettleEntryState.UNREADABLE)
        if expected is SettleEntryState.UNREADABLE:
            assert 'injected' in entry.detail


class TestLanded:
    async def test_a_tip_merged_into_main_landed_as_built_on_while_its_attempt_is_live(self, tmp_path, monkeypatch):
        scene = await build_settle_scene(tmp_path, monkeypatch)
        await scene.land_as_built_on('S')

        assert await _state(scene) is EdgeState.LANDED_AS_BUILT_ON

    @pytest.mark.parametrize('state', ['done', 'already_merged'])
    async def test_commits_reapplied_onto_a_moved_main_landed_changed(self, tmp_path, monkeypatch, state):
        scene = await build_settle_scene(tmp_path, monkeypatch)
        await scene.land_changed('S', state=state)

        answer = (await _answers(scene))['S']

        assert answer.state is EdgeState.LANDED_CHANGED
        assert answer.detail


class TestLive:
    async def test_a_reopened_attempt_is_live_working(self, tmp_path, monkeypatch):
        scene = await build_settle_scene(tmp_path, monkeypatch)
        scene.reopen('S')

        answer = (await _answers(scene))['S']

        assert answer.state is EdgeState.LIVE_WORKING
        assert answer.attempt == scene.attempt('S')

    async def test_a_sealed_attempt_not_resubmitted_is_live_in_order(self, tmp_path, monkeypatch):
        scene = await build_settle_scene(tmp_path, monkeypatch)

        assert await _state(scene) is EdgeState.LIVE_IN_ORDER

    async def test_a_reseal_on_a_new_tip_is_live_resubmitted_with_that_tip(self, tmp_path, monkeypatch):
        scene = await build_settle_scene(tmp_path, monkeypatch)
        scene.reopen('S')
        new_tip = await scene.reseal('S', new_tip=True)

        answer = (await _answers(scene))['S']

        assert answer.state is EdgeState.LIVE_RESUBMITTED
        assert answer.tip == new_tip
        assert answer.tip != answer.edge.tip

    async def test_a_reseal_on_the_same_tip_is_live_in_order(self, tmp_path, monkeypatch):
        scene = await build_settle_scene(tmp_path, monkeypatch)
        scene.reopen('S')
        await scene.reseal('S', new_tip=False)

        assert await _state(scene) is EdgeState.LIVE_IN_ORDER


class TestDroppedOut:
    async def test_an_ended_attempt_whose_work_is_not_on_main_dropped_out(self, tmp_path, monkeypatch):
        scene = await build_settle_scene(tmp_path, monkeypatch)
        scene.end('S')

        assert await _state(scene) is EdgeState.DROPPED_OUT

    async def test_an_edge_the_lock_table_does_not_name_dropped_out(self, tmp_path, monkeypatch):
        scene = await build_settle_scene(tmp_path, monkeypatch)
        entry = await _entry(scene)

        answers = await answer_edges(
            entry,
            git_ops=scene.git_ops,
            start=built_on_start(scene.store, N, entry.base),
            landings=scene.store,
            register=scene.register,
            built_on=(),
            built_at=scene.attempt(N).serial,
        )

        assert [answer.state for answer in answers] == [EdgeState.DROPPED_OUT]

    async def test_a_dependency_edge_ended_unlanded_dropped_out(self, tmp_path, monkeypatch):
        scene = await build_settle_scene(tmp_path, monkeypatch, built_on=(('S', LOCK), ('P', DEPENDENCY)))
        scene.end('P')

        answers = await _answers(scene)

        assert answers['P'].state is EdgeState.DROPPED_OUT
        assert answers['S'].state is EdgeState.LIVE_IN_ORDER


class TestUnknown:
    async def test_main_that_does_not_resolve_is_unknown(self, tmp_path, monkeypatch):
        scene = await build_settle_scene(tmp_path, monkeypatch)
        entry = await _entry(scene)
        start = built_on_start(scene.store, N, entry.base)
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

    async def test_a_landing_read_that_raises_is_unknown(self, tmp_path, monkeypatch):
        scene = await build_settle_scene(tmp_path, monkeypatch)

        def raising(*_args, **kwargs):
            assert kwargs.get('fire_safe') is False
            raise RuntimeError('injected read failure')

        monkeypatch.setattr(scene.store, 'latest_merge_finalized', raising)

        answer = (await _answers(scene))['S']

        assert answer.state is EdgeState.UNKNOWN
        assert 'injected read failure' in answer.detail

    async def test_no_dispatched_row_naming_the_base_is_unknown(self, tmp_path, monkeypatch):
        scene = await build_settle_scene(tmp_path, monkeypatch)
        entry = await _entry(scene)

        assert built_on_start(scene.store, N, scene.main_at_start) is None
        answers = await answer_edges(
            entry,
            git_ops=scene.git_ops,
            start=None,
            landings=scene.store,
            register=scene.register,
            built_on=scene.rig.scheduler.lock_table.built_on_of(N),
            built_at=scene.attempt(N).serial,
        )

        assert [answer.state for answer in answers] == [EdgeState.UNKNOWN]

    async def test_the_dispatched_row_gives_main_and_its_time(self, tmp_path, monkeypatch):
        scene = await build_settle_scene(tmp_path, monkeypatch)

        start = built_on_start(scene.store, N, scene.base)

        assert start is not None
        assert start.main_tip == scene.main_at_start
        assert start.at > 0
