"""A start on queued work launched by the harness (plans/start-on-queued-work-prd.md T5, section 5.5).

Driven on the rig of ``_queued_work_launch_rig.py``: the real claim, then the
real ``Harness._run_slot`` over a real repository, until the first agent call,
which records what that agent would see.  Edges are compared as
``(task, kind, tip)``.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _dispatch_base_scene import is_ancestor
from _queued_work_launch_rig import AgentView, LaunchRig, build_launch_rig, pending
from _stacked_repo import ledger_of
from shared.early_start_mark import early_start_mark

from orchestrator.event_store import EventType

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.asyncio, pytest.mark.medium]

LOCK, DEPENDENCY = 'lock', 'dependency'


def _dependent(task_id: str, *files: str, on: tuple[str, ...]) -> dict:
    task = pending(task_id, *files)
    task['dependencies'] = list(on)
    return task


async def _base_and_edges(rig: LaunchRig, task_id: str) -> tuple[str, set[tuple[str, str, str]]]:
    ledger = ledger_of(rig.git_ops)
    base = (await ledger.read(f'task/{task_id}')).base
    assert base is not None, f'task/{task_id} has no stack-base record'
    edges = (await ledger.edges_of(base)).edges
    return base, {(edge.task, str(edge.kind), edge.tip) for edge in edges}


def _seen(view: AgentView | None) -> AgentView:
    assert view is not None, 'the dispatch never reached its first agent call'
    return view


class TestRow1AStartBuiltOnASealedHolder:
    async def test_the_branch_starts_on_a_base_that_carries_the_holders_tip(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(tmp_path, monkeypatch)
        await rig.queue('S', ('f.py',), {'f.py': 's\n'})
        main, s_tip = await rig.main(), await rig.tip('S')

        view = _seen((await rig.launch(pending('N', 'f.py'))).agent.view)

        base, edges = await _base_and_edges(rig, 'N')
        assert view.head == base != main
        assert is_ancestor(rig.repo, s_tip, view.head)
        assert edges == {('S', LOCK, s_tip)}
        assert view.holders['f.py'] == (('N',), ('S',))
        assert 'task_started' in view.event_types
        [dispatched] = [
            event for event in rig.store.fetch_events_by_type(EventType.early_start_dispatched)
            if event['task_id'] == 'N'
        ]
        assert dispatched['data'] == {
            'base': base, 'main': main, 'edges': [{'task_id': 'S', 'kind': LOCK, 'tip': s_tip}],
        }
        assert {'early_start': early_start_mark()} in rig.mcp.metadata_written('N')

    async def test_open_question_5_the_fork_point_from_main_is_main_and_the_scope_covers_the_built_on_work(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A remote task verify scopes from the fork point (task_verify_dispatch.py::TaskVerifyDispatcher._scope_of)."""
        rig = await build_launch_rig(tmp_path, monkeypatch)
        await rig.queue('S', ('f.py',), {'f.py': 's\n'})
        main = await rig.main()

        view = _seen((await rig.launch(pending('N', 'f.py'))).agent.view)

        fork_point = await rig.git_ops.merge_base_with_main(view.head)
        assert fork_point == main
        assert 'f.py' in await rig.git_ops.get_changed_files(fork_point, view.head)


class TestRow3TwoSealedHolders:
    async def test_the_base_carries_both_tips_built_on_earlier_attempts(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(tmp_path, monkeypatch)
        await rig.queue('S1', ('f.py',), {'f.py': 's1\n'})
        await rig.queue('S2', ('g.py',), {'g.py': 's2\n'})
        s1_tip, s2_tip = await rig.tip('S1'), await rig.tip('S2')

        assignment = await rig.claim(pending('N', 'f.py', 'g.py'))
        assert assignment is not None and assignment.task_id == 'N'
        view = _seen((await rig.run_slot(assignment)).agent.view)

        _, edges = await _base_and_edges(rig, 'N')
        assert edges == {('S1', LOCK, s1_tip), ('S2', LOCK, s2_tip)}
        assert is_ancestor(rig.repo, s1_tip, view.head) and is_ancestor(rig.repo, s2_tip, view.head)
        assert assignment.built_on
        assert all(edge.built_on.serial < edge.attempt.serial for edge in assignment.built_on)


class TestRow4ASealedHolderOfATwoHolderKey:
    async def test_the_base_carries_its_tip(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        rig = await build_launch_rig(tmp_path, monkeypatch)
        await rig.queue('S', ('two.py',), {'two.py': 's\n'})
        s_tip = await rig.tip('S')

        view = _seen((await rig.launch(pending('N', 'two.py'))).agent.view)

        _, edges = await _base_and_edges(rig, 'N')
        assert edges == {('S', LOCK, s_tip)}
        assert is_ancestor(rig.repo, s_tip, view.head)


class TestRows6And7ASealedDependency:
    async def test_row_6_the_base_carries_the_dependencys_tip(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(tmp_path, monkeypatch)
        await rig.queue('P', ('p.py',), {'p.py': 'p\n'})
        p_tip = await rig.tip('P')

        view = _seen((await rig.launch(_dependent('D', 'd.py', on=('P',)))).agent.view)

        _, edges = await _base_and_edges(rig, 'D')
        assert edges == {('P', DEPENDENCY, p_tip)}
        assert is_ancestor(rig.repo, p_tip, view.head)

    async def test_row_7_a_dependency_and_a_holder_give_one_edge_of_each_kind(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(tmp_path, monkeypatch)
        await rig.queue('P', ('p.py',), {'p.py': 'p\n'})
        await rig.queue('S', ('f.py',), {'f.py': 's\n'})
        p_tip, s_tip = await rig.tip('P'), await rig.tip('S')

        view = _seen((await rig.launch(_dependent('D', 'f.py', on=('P',)))).agent.view)

        _, edges = await _base_and_edges(rig, 'D')
        assert edges == {('P', DEPENDENCY, p_tip), ('S', LOCK, s_tip)}
        assert is_ancestor(rig.repo, p_tip, view.head) and is_ancestor(rig.repo, s_tip, view.head)


class TestRow16ARecoveredRequestsHold:
    async def test_a_start_is_built_on_it_and_the_answer_ends_its_attempt(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(tmp_path, monkeypatch)
        request = await rig.queue('S', ('f.py',), {'f.py': 's\n'}, workflow=False)
        s_tip = await rig.tip('S')

        view = _seen((await rig.launch(pending('N', 'f.py'))).agent.view)

        _, edges = await _base_and_edges(rig, 'N')
        assert edges == {('S', LOCK, s_tip)}
        assert is_ancestor(rig.repo, s_tip, view.head)

        await rig.answer(request, ok=True)

        assert rig.scheduler.attempts.current('S') is None


class TestTheBrief:
    async def test_the_first_prompt_names_the_work_under_the_branch(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(tmp_path, monkeypatch)
        await rig.queue('S', ('f.py',), {'f.py': 's\n'})
        main, s_tip = await rig.main(), await rig.tip('S')

        view = _seen((await rig.launch(pending('N', 'f.py'))).agent.view)

        base, _ = await _base_and_edges(rig, 'N')
        assert view.prompt.startswith('Do the task.')
        assert '## Unmerged work under this branch' in view.prompt
        assert f'task S ({LOCK}) at {s_tip[:12]}' in view.prompt
        assert f'git log --oneline {main}..{base}' in view.prompt
        assert 'did not change' in view.prompt
        assert 'escalate_blocker' in view.prompt
        assert 'do not repair' in view.prompt

    async def test_an_ordinary_start_has_no_such_section(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(tmp_path, monkeypatch)
        await rig.queue('S', ('f.py',), {'f.py': 's\n'})

        view = _seen((await rig.launch(pending('N', 'g.py'))).agent.view)

        assert view.prompt == 'Do the task.'
