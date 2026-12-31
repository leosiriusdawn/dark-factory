"""A start on queued work launched by the harness (plans/start-on-queued-work-prd.md T5, section 5.5).

Driven on the rig of ``_queued_work_launch_rig.py``: the real claim, then the
real ``Harness._run_slot`` over a real repository, until the first agent call,
which records what that agent would see.  Edges are compared as
``(task, kind, tip)``.
"""

from __future__ import annotations

import asyncio
import shutil
from pathlib import Path
from typing import Any

import pytest
from _dispatch_base_scene import is_ancestor
from _git_runner_fakes import ScriptedGitRunner
from _git_runner_fakes import git_runner as git_runner
from _queued_work_launch_rig import AgentView, LaunchRig, SlotRun, build_launch_rig, pending
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from _stacked_repo import (
    F_FILE,
    P_FILE,
    S_FILE,
    ReplayScene,
    add_worktree,
    build_base_on_main,
    build_conflicting_replay,
    commit_files,
    create_stacked_worktree,
    git,
    ledger_of,
    make_repo,
    rev_parse,
)
from shared.early_start_mark import early_start_mark
from shared.git_async import GitResult

from orchestrator.branch_stack import BaseEdge, EdgeKind, RestackTrialOutcome, StackTarget
from orchestrator.event_store import EventType
from orchestrator.queued_work_claim import QueuedWorkRefusal, pause_sentinel
from orchestrator.requeue_cause import RequeueCause
from orchestrator.requeue_ledger import RequeueLane
from orchestrator.workflow import WorkflowOutcome

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.asyncio, pytest.mark.medium]

LOCK, DEPENDENCY = 'lock', 'dependency'


async def _scripted_launch_rig(
    schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    git_runner: ScriptedGitRunner, **options: Any,
) -> LaunchRig:
    """A launch rig that runs all of its git on *git_runner*: its GitOps's, and
    that of the launch and the probe of main, which default to
    ``orchestrator/src/orchestrator/git_runner.py::spawn_git``."""
    monkeypatch.setattr('orchestrator.git_runner.run_git', git_runner)
    git_ops = await make_repo(tmp_path / 'repo', runner=git_runner)
    return await build_launch_rig(schedulers, tmp_path, monkeypatch, git_ops=git_ops, **options)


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
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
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
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A remote task verify scopes from the fork point (task_verify_dispatch.py::TaskVerifyDispatcher._scope_of)."""
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await rig.queue('S', ('f.py',), {'f.py': 's\n'})
        main = await rig.main()

        view = _seen((await rig.launch(pending('N', 'f.py'))).agent.view)

        fork_point = await rig.git_ops.merge_base_with_main(view.head)
        assert fork_point == main
        assert 'f.py' in await rig.git_ops.get_changed_files(main, view.head)


class TestRow3TwoSealedHolders:
    async def test_the_base_carries_both_tips_built_on_earlier_attempts(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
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


def _stamp_metadata(rig: LaunchRig, monkeypatch: pytest.MonkeyPatch, metadata: dict[str, dict]) -> None:
    """The task store answers *metadata* for each task it names."""
    read = rig.scheduler.get_task

    async def get_task(task_id: str) -> dict | None:
        if task_id not in metadata:
            return await read(task_id)
        return {**(await read(task_id) or {'id': task_id}), 'metadata': metadata[task_id]}

    monkeypatch.setattr(rig.scheduler, 'get_task', get_task)


async def _merged_in_order(rig: LaunchRig, base: str) -> tuple[str, str]:
    """The tips of a two-tip base, in the order they were merged onto main."""
    return await rev_parse(rig.repo, f'{base}^1^2'), await rev_parse(rig.repo, f'{base}^2')


class TestTheMergeOrderOfTips:
    async def test_unstamped_tips_are_enqueued_at_one_now_so_they_merge_in_id_order(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await rig.queue('10', ('f.py',), {'f.py': 'ten\n'})
        await rig.queue('9', ('g.py',), {'g.py': 'nine\n'})

        _seen((await rig.launch(pending('N', 'f.py', 'g.py'))).agent.view)

        base, _ = await _base_and_edges(rig, 'N')
        assert await _merged_in_order(rig, base) == (await rig.tip('9'), await rig.tip('10'))

    async def test_a_legacy_stamp_merges_first_and_a_stamp_that_is_not_finite_reads_as_unstamped(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await rig.queue('9', ('f.py',), {'f.py': 'nine\n'})
        await rig.queue('10', ('g.py',), {'g.py': 'ten\n'})
        _stamp_metadata(rig, monkeypatch, {
            '9': {'retry_ledger': {'merge_first_enqueued_at': 'nan'}},
            '10': {'merge_first_enqueued_at': 1000.0},
        })

        _seen((await rig.launch(pending('N', 'f.py', 'g.py'))).agent.view)

        base, _ = await _base_and_edges(rig, 'N')
        assert await _merged_in_order(rig, base) == (await rig.tip('10'), await rig.tip('9'))


class TestRow4ASealedHolderOfATwoHolderKey:
    async def test_the_base_carries_its_tip(self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await rig.queue('S', ('two.py',), {'two.py': 's\n'})
        s_tip = await rig.tip('S')

        view = _seen((await rig.launch(pending('N', 'two.py'))).agent.view)

        _, edges = await _base_and_edges(rig, 'N')
        assert edges == {('S', LOCK, s_tip)}
        assert is_ancestor(rig.repo, s_tip, view.head)


class TestRows6And7ASealedDependency:
    async def test_row_6_the_base_carries_the_dependencys_tip(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await rig.queue('P', ('p.py',), {'p.py': 'p\n'})
        p_tip = await rig.tip('P')

        view = _seen((await rig.launch(_dependent('D', 'd.py', on=('P',)))).agent.view)

        _, edges = await _base_and_edges(rig, 'D')
        assert edges == {('P', DEPENDENCY, p_tip)}
        assert is_ancestor(rig.repo, p_tip, view.head)

    async def test_row_7_a_dependency_and_a_holder_give_one_edge_of_each_kind(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await rig.queue('P', ('p.py',), {'p.py': 'p\n'})
        await rig.queue('S', ('f.py',), {'f.py': 's\n'})
        p_tip, s_tip = await rig.tip('P'), await rig.tip('S')

        view = _seen((await rig.launch(_dependent('D', 'f.py', on=('P',)))).agent.view)

        _, edges = await _base_and_edges(rig, 'D')
        assert edges == {('P', DEPENDENCY, p_tip), ('S', LOCK, s_tip)}
        assert is_ancestor(rig.repo, p_tip, view.head) and is_ancestor(rig.repo, s_tip, view.head)


class TestRow16ARecoveredRequestsHold:
    async def test_a_start_is_built_on_it_and_the_answer_ends_its_attempt(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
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
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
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
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await rig.queue('S', ('f.py',), {'f.py': 's\n'})

        view = _seen((await rig.launch(pending('N', 'g.py'))).agent.view)

        assert view.prompt == 'Do the task.'


# ---------------------------------------------------------------------------
# The abandon path: invariant 9 and rows 13, 14, 41 and 44.
# ---------------------------------------------------------------------------


def _tip_rows(data: dict) -> set[tuple[str, str, str]]:
    return {(tip['task_id'], tip['kind'], tip['tip']) for tip in data['tips']}


def _paused_events(rig: LaunchRig) -> list[dict]:
    return [event['data'] for event in rig.store.fetch_events_by_type(EventType.early_start_paused)]


def _pause_escalations(rig: LaunchRig) -> list:
    return [esc for esc in rig.escalations.get_pending() if esc.task_id == pause_sentinel()]


def _assert_abandoned(rig: LaunchRig, run: SlotRun, task_id: str, reason: str) -> dict:
    """Invariant 9: an abandoned start requeues uncounted, before any agent, and leaves nothing held."""
    report = run.report
    assert report is not None
    assert report.outcome == WorkflowOutcome.REQUEUED
    assert report.counts_against_requeue_cap is False
    assert report.requeue_cause is RequeueCause.QUEUED_WORK_START_ABANDONED
    assert run.agent.view is None
    pending_writes = [write for write in rig.status_writes if write.task_id == task_id and write.status == 'pending']
    assert pending_writes and all(write.held for write in pending_writes)
    assert not rig.scheduler.lock_table.is_held(task_id)
    assert rig.scheduler.attempts.current(task_id) is None
    assert rig.scheduler.requeue_history(task_id)[-1].lane is RequeueLane.NON_COUNTING
    assert rig.store.fetch_events_by_type(EventType.zero_progress_requeue) == []
    [refused] = [
        event['data'] for event in rig.store.fetch_events_by_type(EventType.early_start_base_refused)
        if event['task_id'] == task_id
    ]
    assert refused['reason'] == reason
    assert set(refused) == {'reason', 'tips', 'detail'}
    return refused


class TestRow13TipsThatDoNotMerge:
    async def test_the_start_is_abandoned_and_refused_until_a_tip_changes(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        s1_request = await rig.queue('S1', ('f.py',), {'f.py': 's1\n', 'c.txt': 'one\n'})
        await rig.queue('S2', ('g.py',), {'g.py': 's2\n', 'c.txt': 'two\n'})
        s1_tip, s2_tip = await rig.tip('S1'), await rig.tip('S2')
        n = pending('N', 'f.py', 'g.py')

        refused = _assert_abandoned(rig, await rig.launch(n), 'N', 'tips_do_not_merge')

        assert _tip_rows(refused) == {('S1', LOCK, s1_tip), ('S2', LOCK, s2_tip)}
        rig.past_the_requeue_cooldown()
        assert await rig.claim(n) is None
        assert rig.scheduler.queued_work_refusal('N') is QueuedWorkRefusal.REMEMBERED_REFUSAL

        await rig.answer(s1_request, ok=True)
        rig.open_request('S1')

        assignment = await rig.claim(n)
        assert assignment is not None and assignment.task_id == 'N'


class TestRow14AHolderThatIsNoLongerSealed:
    async def test_the_start_is_abandoned_with_nothing_remembered_and_no_fault(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch, refusal_streak_pause=1)
        request = await rig.queue('S', ('f.py',), {'f.py': 's\n'})
        n = pending('N', 'f.py')
        assignment = await rig.claim(n)
        assert assignment is not None and assignment.task_id == 'N'
        await rig.answer(request, ok=False)

        _assert_abandoned(rig, await rig.run_slot(assignment), 'N', 'not_sealed')

        assert _paused_events(rig) == []
        rig.past_the_requeue_cooldown()
        rig.open_request('S')
        again = await rig.claim(n)
        assert again is not None and again.task_id == 'N'


class TestRow41OwnCommitsThatDoNotReplay:
    async def _scene(self, rig: LaunchRig, *, conflicting: bool) -> tuple[str, str, Path]:
        """task/N sits on an old base that rewrites f.py, with a ledger record; sealed S also rewrites f.py."""
        old = await add_worktree(rig.git_ops, 'OLD', 'main')
        old_base = await commit_files(old, {'f.py': 'old\n'}, 'old base')
        n_worktree = await add_worktree(rig.git_ops, 'N', old_base)
        own = {'f.py': 'n\n'} if conflicting else {'n.txt': 'n\n'}
        n_tip = await commit_files(n_worktree, own, 'N: own work')
        await ledger_of(rig.git_ops).record('task/N', old_base)
        await rig.queue('S', ('f.py',), {'f.py': 's\n'})
        return old_base, n_tip, n_worktree

    async def test_a_conflicting_replay_abandons_the_start_and_moves_nothing(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        old_base, n_tip, n_worktree = await self._scene(rig, conflicting=True)
        worktrees = await git(rig.repo, 'worktree', 'list', '--porcelain')

        refused = _assert_abandoned(rig, await rig.launch(pending('N', 'f.py')), 'N', 'replay_conflicts')

        assert _tip_rows(refused) == {('S', LOCK, await rig.tip('S'))}
        assert await rig.tip('N') == n_tip
        assert await ledger_of(rig.git_ops).base_of('task/N') == old_base
        assert await rev_parse(n_worktree, 'HEAD') == n_tip
        assert await git(rig.repo, 'worktree', 'list', '--porcelain') == worktrees
        rig.past_the_requeue_cooldown()
        assert await rig.claim(pending('N', 'f.py')) is None
        assert rig.scheduler.queued_work_refusal('N') is QueuedWorkRefusal.MAIN_REPLAY_CONFLICT

    async def test_the_trial_cuts_at_the_recorded_base_so_own_commits_alone_replay(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await self._scene(rig, conflicting=False)

        view = _seen((await rig.launch(pending('N', 'f.py'))).agent.view)

        base, _ = await _base_and_edges(rig, 'N')
        assert await rev_parse(rig.repo, f'{view.head}^') == base
        assert (view.cwd / 'n.txt').read_text() == 'n\n'


class TestRow41OwnCommitsWithNoRecord:
    async def test_an_unrecorded_branch_whose_commits_conflict_with_the_base_abandons_at_the_create(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        n_worktree = await add_worktree(rig.git_ops, 'N', 'main')
        n_tip = await commit_files(n_worktree, {'f.py': 'n\n'}, 'N: own work')
        await rig.queue('S', ('f.py',), {'f.py': 's\n'})

        refused = _assert_abandoned(rig, await rig.launch(pending('N', 'f.py')), 'N', 'replay_conflicts')

        assert _tip_rows(refused) == {('S', LOCK, await rig.tip('S'))}
        assert await rig.tip('N') == n_tip
        assert await rev_parse(n_worktree, 'HEAD') == n_tip
        assert await git(n_worktree, 'status', '--porcelain', '--untracked-files=no') == ''


class TestATipThatDoesNotResolve:
    async def test_the_start_is_abandoned_as_a_fault(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        git_runner: ScriptedGitRunner,
    ) -> None:
        rig = await _scripted_launch_rig(
            schedulers, tmp_path, monkeypatch, git_runner, refusal_streak_pause=1,
        )
        await rig.queue('S', ('f.py',), {'f.py': 's\n'})
        assignment = await rig.claim(pending('N', 'f.py'))
        assert assignment is not None and assignment.task_id == 'N'
        git_runner.fail('git', 'rev-parse', '--verify', 'refs/heads/task/S')

        refused = _assert_abandoned(rig, await rig.run_slot(assignment), 'N', 'tip_unreadable')

        assert refused['tips'] == []
        assert len(_paused_events(rig)) == 1


UNCONFIRMED_RECORD_KEEPS_THE_BASE = 'review:12589:bf1610242136'


class TestAnAbandonAfterTheWorktreeIsMade:
    """Steps 5 and 6 fail once N's worktree exists; a later ordinary start of N still runs on main alone."""

    @staticmethod
    async def _lands(rig: LaunchRig, task_id: str) -> None:
        rig.scheduler.release(task_id)
        del rig.queued[task_id]
        rig.past_the_requeue_cooldown()

    async def _assert_a_later_ordinary_start_runs_on_main(self, rig: LaunchRig, s_tip: str) -> None:
        await self._lands(rig, 'S')
        view = _seen((await rig.launch(pending('N', 'f.py'))).agent.view)
        assert view.head == await rig.main()
        assert not is_ancestor(rig.repo, s_tip, view.head)

    @pytest.mark.defect(UNCONFIRMED_RECORD_KEEPS_THE_BASE)
    async def test_a_branch_record_that_does_not_confirm_puts_the_branch_back(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        git_runner: ScriptedGitRunner,
    ) -> None:
        rig = await _scripted_launch_rig(schedulers, tmp_path, monkeypatch, git_runner)
        await rig.queue('S', ('f.py',), {'f.py': 's\n'})
        s_tip = await rig.tip('S')
        git_runner.fail('git', 'update-ref', 'refs/dark-factory/stack-base/*')
        refused = _assert_abandoned(rig, await rig.launch(pending('N', 'f.py')), 'N', 'ledger_failed')
        git_runner.disarm()

        assert _tip_rows(refused) == {('S', LOCK, s_tip)}
        assert await rig.tip('N') == await rig.main()
        await self._assert_a_later_ordinary_start_runs_on_main(rig, s_tip)

    async def test_a_read_back_that_does_not_name_the_claims_edges_abandons(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        git_runner: ScriptedGitRunner,
    ) -> None:
        rig = await _scripted_launch_rig(schedulers, tmp_path, monkeypatch, git_runner)
        await rig.queue('S', ('f.py',), {'f.py': 's\n'})
        s_tip = await rig.tip('S')
        git_runner.fail(
            'git', 'for-each-ref', '*', 'refs/dark-factory/stack-base-edges/*', after=1, times=1,
        )
        refused = _assert_abandoned(rig, await rig.launch(pending('N', 'f.py')), 'N', 'ledger_failed')
        git_runner.disarm()

        assert _tip_rows(refused) == {('S', LOCK, s_tip)}
        assert 'read unreadable' in refused['detail']
        await self._assert_a_later_ordinary_start_runs_on_main(rig, s_tip)


class TestATransientRefusal:
    async def test_a_dirty_holder_worktree_refuses_until_the_settle_poll_passes(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch, settle_poll_secs=300.0)
        await rig.queue('S', ('f.py',), {'f.py': 's\n'})
        (rig.git_ops.worktree_base / 'S' / 'f.py').write_text('uncommitted\n')
        n = pending('N', 'f.py')

        refused = _assert_abandoned(rig, await rig.launch(n), 'N', 'worktree_dirty')

        assert _tip_rows(refused) == {('S', LOCK, await rig.tip('S'))}
        rig.past_the_requeue_cooldown()
        assert await rig.claim(n) is None
        assert rig.scheduler.queued_work_refusal('N') is QueuedWorkRefusal.REMEMBERED_REFUSAL
        rig.clock.now += 300.0
        assignment = await rig.claim(n)
        assert assignment is not None and assignment.task_id == 'N'


class TestRow44FaultsInARowPauseTheFeature:
    async def _ledger_fault(self, rig: LaunchRig, holder: str, key: str, task_id: str) -> None:
        await rig.queue(holder, (key,), {key: f'{holder}\n'})
        _assert_abandoned(rig, await rig.launch(pending(task_id, key)), task_id, 'ledger_failed')

    async def test_two_ledger_faults_pause_with_one_escalation_and_ordinary_starts_go_on(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        git_runner: ScriptedGitRunner,
    ) -> None:
        rig = await _scripted_launch_rig(
            schedulers, tmp_path, monkeypatch, git_runner, refusal_streak_pause=2,
        )
        git_runner.fail('git', 'update-ref', 'refs/dark-factory/stack-base-edges/*')

        await self._ledger_fault(rig, 'S1', 'f.py', 'N1')
        await self._ledger_fault(rig, 'S2', 'g.py', 'N2')

        assert len(_paused_events(rig)) == 1
        assert len(_pause_escalations(rig)) == 1
        ordinary = await rig.claim(pending('O', 'h.py'))
        assert ordinary is not None and ordinary.task_id == 'O'

    async def test_an_expected_refusal_between_two_faults_does_not_stop_the_pause(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        git_runner: ScriptedGitRunner,
    ) -> None:
        rig = await _scripted_launch_rig(
            schedulers, tmp_path, monkeypatch, git_runner, refusal_streak_pause=2,
        )
        await rig.queue('C1', ('c1.py',), {'c1.py': 'c1\n', 'c.txt': 'one\n'})
        await rig.queue('C2', ('c2.py',), {'c2.py': 'c2\n', 'c.txt': 'two\n'})
        git_runner.fail('git', 'update-ref', 'refs/dark-factory/stack-base-edges/*')

        await self._ledger_fault(rig, 'S1', 'f.py', 'N1')
        _assert_abandoned(rig, await rig.launch(pending('NC', 'c1.py', 'c2.py')), 'NC', 'tips_do_not_merge')
        assert _paused_events(rig) == []
        await self._ledger_fault(rig, 'S2', 'g.py', 'N2')

        assert len(_paused_events(rig)) == 1
        assert len(_pause_escalations(rig)) == 1


GONE_HOLDER_WORKTREE = 'review:12589:85156793da9f'


class TestAHolderWorktreeThatIsGone:
    """A built-on holder whose worktree directory is gone never blocks the dependent task.

    The directory is removed without ``git worktree prune``, so git still
    lists it, marked ``prunable``.
    """

    @staticmethod
    def _remove_unpruned(rig: LaunchRig, task_id: str) -> None:
        shutil.rmtree(rig.git_ops.worktree_base / task_id)

    @pytest.mark.defect(GONE_HOLDER_WORKTREE)
    async def test_a_holder_whose_merge_landed_and_was_cleaned_up_after_the_claim_abandons_as_not_sealed(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        request = await rig.queue('S', ('f.py',), {'f.py': 's\n'})
        assignment = await rig.claim(pending('N', 'f.py'))
        assert assignment is not None and assignment.task_id == 'N'
        self._remove_unpruned(rig, 'S')
        await rig.answer(request, ok=True)

        _assert_abandoned(rig, await rig.run_slot(assignment), 'N', 'not_sealed')

        assert _paused_events(rig) == []

    @pytest.mark.defect(GONE_HOLDER_WORKTREE)
    async def test_a_sealed_holder_whose_worktree_was_removed_unpruned_is_built_on(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await rig.queue('S', ('f.py',), {'f.py': 's\n'})
        s_tip = await rig.tip('S')
        self._remove_unpruned(rig, 'S')

        view = _seen((await rig.launch(pending('N', 'f.py'))).agent.view)

        _, edges = await _base_and_edges(rig, 'N')
        assert edges == {('S', LOCK, s_tip)}
        assert is_ancestor(rig.repo, s_tip, view.head)

    @pytest.mark.defect(GONE_HOLDER_WORKTREE)
    async def test_a_holder_worktree_that_vanishes_after_the_listing_abandons_as_git_failed(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        git_runner: ScriptedGitRunner,
    ) -> None:
        rig = await _scripted_launch_rig(schedulers, tmp_path, monkeypatch, git_runner)
        await rig.queue('S', ('f.py',), {'f.py': 's\n'})
        porcelain = await git(rig.repo, 'worktree', 'list', '--porcelain')
        self._remove_unpruned(rig, 'S')
        git_runner.answer(
            'git', 'worktree', 'list', '--porcelain', reply=GitResult(0, porcelain, ''),
        )

        _assert_abandoned(rig, await rig.launch(pending('N', 'f.py')), 'N', 'git_failed')


# ---------------------------------------------------------------------------
# Replay conflicts on main alone (task 14698, PRD 5.4 and 5.5).
# ---------------------------------------------------------------------------


def _main_conflicts(rig: LaunchRig, task_id: str) -> list[dict]:
    return [
        event['data'] for event in rig.store.fetch_events_by_type(EventType.early_start_main_conflict)
        if event['task_id'] == task_id
    ]


def _base_refusals(rig: LaunchRig, task_id: str) -> list[dict]:
    return [
        event['data'] for event in rig.store.fetch_events_by_type(EventType.early_start_base_refused)
        if event['task_id'] == task_id
    ]


def _dispatches(rig: LaunchRig, task_id: str) -> list[dict]:
    return [
        event['data'] for event in rig.store.fetch_events_by_type(EventType.early_start_dispatched)
        if event['task_id'] == task_id
    ]


def _lines(middle: str) -> str:
    return f'one\n{middle}\nthree\n'


async def _lands(rig: LaunchRig, task_id: str) -> None:
    rig.scheduler.release(task_id)
    del rig.queued[task_id]


class TestReplayConflictsOnMain:
    @staticmethod
    async def _conflicting_on_main(rig: LaunchRig) -> tuple[ReplayScene, asyncio.Future]:
        """task/N, unrecorded, rewrites f.py, which main rewrote after N's branch point; sealed S holds f.py."""
        scene = await build_conflicting_replay(rig.git_ops, name='N')
        request = await rig.queue('S', ('f.py',), {S_FILE: 's\n'})
        return scene, request

    async def test_a_refusal_that_conflicts_on_main_alone_offers_only_ordinary_starts_across_holder_churn(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        scene, s_request = await self._conflicting_on_main(rig)
        worktrees = await git(rig.repo, 'worktree', 'list', '--porcelain')
        n = pending('N', 'f.py')

        _assert_abandoned(rig, await rig.launch(n), 'N', 'replay_conflicts')

        [confirmed] = _main_conflicts(rig, 'N')
        assert (confirmed['commit'], confirmed['paths']) == (scene.tip, [F_FILE])
        assert await rig.tip('N') == scene.tip
        assert await rev_parse(scene.worktree, 'HEAD') == scene.tip
        assert await git(rig.repo, 'worktree', 'list', '--porcelain') == worktrees
        assert rig.scheduler.lock_table.snapshot_holder_roles()[F_FILE] == ((), ('S',))

        rig.past_the_requeue_cooldown()
        await rig.answer(s_request, ok=True)
        await _lands(rig, 'S')
        await rig.queue('S2', ('f.py',), {'s2.txt': 's2\n'})
        assert await rig.claim(n) is None
        assert rig.scheduler.queued_work_refusal('N') is QueuedWorkRefusal.MAIN_REPLAY_CONFLICT
        assert len(_base_refusals(rig, 'N')) == 1

        await _lands(rig, 'S2')
        assignment = await rig.claim(n)
        assert assignment is not None and assignment.task_id == 'N'
        assert assignment.built_on == ()
        _seen((await rig.run_slot(assignment)).agent.view)
        assert _dispatches(rig, 'N') == []

    async def test_the_12427_shape_a_clean_whole_tip_trial_and_a_per_commit_conflict_is_confirmed(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """task/N's first own commit rewrites a line main rewrote, and its second puts the line back: the tip, as a whole, does not touch it."""
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await commit_files(rig.repo, {F_FILE: _lines('X')}, 'main writes f.py')
        branch_point = await rig.main()
        n_worktree = await add_worktree(rig.git_ops, 'N', 'main')
        first = await commit_files(n_worktree, {F_FILE: _lines('own')}, 'n1: rewrite line X')
        await commit_files(n_worktree, {F_FILE: _lines('X')}, 'n2: put line X back')
        await ledger_of(rig.git_ops).record('task/N', branch_point)
        await commit_files(rig.repo, {F_FILE: _lines('main')}, 'main rewrites line X')
        await rig.queue('S', ('f.py',), {S_FILE: 's\n'})
        base = await build_base_on_main(rig.git_ops, BaseEdge('S', await rig.tip('S'), EdgeKind.LOCK))
        trial = await rig.git_ops.restack_trial('task/N', StackTarget('task/N+queued-work', base))
        assert trial.outcome is RestackTrialOutcome.CLEAN
        n = pending('N', 'f.py')

        _assert_abandoned(rig, await rig.launch(n), 'N', 'replay_conflicts')

        [confirmed] = _main_conflicts(rig, 'N')
        assert (confirmed['commit'], confirmed['paths'], confirmed['record_base']) == (
            first, [F_FILE], branch_point,
        )
        rig.past_the_requeue_cooldown()
        assert await rig.claim(n) is None
        assert rig.scheduler.queued_work_refusal('N') is QueuedWorkRefusal.MAIN_REPLAY_CONFLICT

    async def test_a_conflict_the_whole_tip_trial_finds_is_probed_on_main_alone_too(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await commit_files(rig.repo, {F_FILE: 'a\n'}, 'main writes f.py')
        branch_point = await rig.main()
        n_worktree = await add_worktree(rig.git_ops, 'N', 'main')
        n_tip = await commit_files(n_worktree, {F_FILE: 'n\n'}, 'n1: rewrite f.py')
        await ledger_of(rig.git_ops).record('task/N', branch_point)
        await commit_files(rig.repo, {F_FILE: 'main\n'}, 'main rewrites f.py')
        await rig.queue('S', ('f.py',), {S_FILE: 's\n'})

        refused = _assert_abandoned(rig, await rig.launch(pending('N', 'f.py')), 'N', 'replay_conflicts')

        assert 'conflicts with the base in f.py' in refused['detail']
        [confirmed] = _main_conflicts(rig, 'N')
        assert (confirmed['commit'], confirmed['paths']) == (n_tip, [F_FILE])

    async def test_own_commits_that_conflict_only_with_the_holders_tip_are_not_suppressed(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """task/N sits on an unlanded old base that main lacks, as in row 41, and conflicts with S's tip alone."""
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await commit_files(rig.repo, {F_FILE: 'a\n'}, 'main writes f.py')
        old = await add_worktree(rig.git_ops, 'OLD', 'main')
        old_base = await commit_files(old, {'o.txt': 'old\n'}, 'old base')
        n_worktree = await add_worktree(rig.git_ops, 'N', old_base)
        await commit_files(n_worktree, {F_FILE: 'n\n'}, 'N: own work')
        await ledger_of(rig.git_ops).record('task/N', old_base)
        s_request = await rig.queue('S', ('f.py',), {F_FILE: 's\n'})
        n = pending('N', 'f.py')

        _assert_abandoned(rig, await rig.launch(n), 'N', 'replay_conflicts')

        assert _main_conflicts(rig, 'N') == []
        assert rig.scheduler.queued_work_main_conflict('N') is None
        rig.past_the_requeue_cooldown()
        assert await rig.claim(n) is None
        assert rig.scheduler.queued_work_refusal('N') is QueuedWorkRefusal.REMEMBERED_REFUSAL

        await rig.answer(s_request, ok=True)
        rig.open_request('S')

        again = await rig.claim(n)
        assert again is not None and again.task_id == 'N' and again.built_on

    async def test_a_conflict_only_for_want_of_a_sealed_dependencys_work_is_not_confirmed_on_main(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """task/D sits on a base built on sealed dependency P and edits the file P added; sealed S also adds f.py (task 15310)."""
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await rig.queue('P', (P_FILE,), {P_FILE: 'p\n'})
        p_tip = await rig.tip('P')
        base = await build_base_on_main(rig.git_ops, BaseEdge('P', p_tip, EdgeKind.DEPENDENCY))
        d_worktree = await create_stacked_worktree(rig.git_ops, 'D', base)
        await commit_files(d_worktree, {P_FILE: 'd\n', F_FILE: 'd\n'}, 'd1: own work')
        s_request = await rig.queue('S', (F_FILE,), {F_FILE: 's\n'})
        d = _dependent('D', F_FILE, on=('P',))

        _assert_abandoned(rig, await rig.launch(d), 'D', 'replay_conflicts')

        assert _main_conflicts(rig, 'D') == []
        rig.past_the_requeue_cooldown()
        assert await rig.claim(d) is None
        assert rig.scheduler.queued_work_refusal('D') is QueuedWorkRefusal.REMEMBERED_REFUSAL

        await rig.answer(s_request, ok=True)
        await _lands(rig, 'S')

        assignment = await rig.claim(d)
        assert assignment is not None and assignment.task_id == 'D'
        assert {edge.built_on.task_id for edge in assignment.built_on} == {'P'}
        view = _seen((await rig.run_slot(assignment)).agent.view)
        assert (view.cwd / P_FILE).read_text() == 'd\n'
        assert (await _base_and_edges(rig, 'D'))[1] == {('P', DEPENDENCY, p_tip)}

    async def test_a_probe_that_git_fails_abandons_as_today_and_suppresses_nothing(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
        git_runner: ScriptedGitRunner,
    ) -> None:
        rig = await _scripted_launch_rig(schedulers, tmp_path, monkeypatch, git_runner)
        await self._conflicting_on_main(rig)
        n = pending('N', 'f.py')

        replay_listing = ('rev-list', '--reverse', '--topo-order', '--no-merges')
        git_runner.fail('git', *replay_listing)
        _assert_abandoned(rig, await rig.launch(n), 'N', 'replay_conflicts')
        git_runner.disarm()

        assert git_runner.matching('git', *replay_listing), 'the probe never ran its replay'
        assert _main_conflicts(rig, 'N') == []
        assert rig.scheduler.queued_work_main_conflict('N') is None
        rig.past_the_requeue_cooldown()
        assert await rig.claim(n) is None
        assert rig.scheduler.queued_work_refusal('N') is QueuedWorkRefusal.REMEMBERED_REFUSAL
