"""replay_own_work_onto_main: a stacked branch's own commits replayed onto main (task 10474).

The commits above the branch's recorded stack base move onto main; a conflict
pauses the replay rather than aborting it, and the record is dropped only once
the replay is complete.  Real temp git repositories (``_stacked_repo``'s PRD
row 42 scene); a git failure is forced only through the PATH git shim.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pytest
import pytest_asyncio
from _git_fault_shim import fail_git
from _stacked_repo import (
    D_FILE,
    G_FILE,
    G_RESOLVED,
    P_FILE,
    MergedMainScene,
    RebasedEdgeScene,
    RestackScene,
    add_worktree,
    build_base_on_main,
    build_merged_main_scene,
    build_rebased_edge_scene,
    build_restack_scene,
    commit_files,
    create_stacked_worktree,
    git,
    ledger_of,
    make_repo,
    merge_main_resolving,
    rev_parse,
)

from orchestrator.branch_stack import BaseEdge, EdgeKind, StackBaseLedger, StackRecordState
from orchestrator.git_ops import _run
from orchestrator.own_work_replay import (
    CARRIED_TIP_REF_NAMESPACE,
    CarryEvidence,
    CarryEvidenceKind,
    CarryOutcome,
    OwnWorkReplay,
    ReplayOutcome,
    TreeCarry,
    abort_own_work_replay,
    carry_resolved_tree_onto_main,
    continue_own_work_replay,
    read_carry_evidence,
    replay_own_work_onto_main,
)
from orchestrator.rebase_recovery import abort_recovery_hint, operation_still_in_progress

pytestmark = pytest.mark.medium

_D_BRANCH = 'task/D'
_N_BRANCH = 'task/N'


@pytest_asyncio.fixture
async def scene(tmp_path: Path) -> RestackScene:
    return await build_restack_scene(await make_repo(tmp_path / 'repo'))


@pytest_asyncio.fixture
async def conflict_scene(tmp_path: Path) -> RestackScene:
    """d1 rewrites p.txt over P's old tip; P's new tip, which rewrites it
    differently, has landed on main, so replaying d1 onto main conflicts."""
    scene = await build_restack_scene(await make_repo(tmp_path / 'repo'), conflicting=True)
    await git(scene.root, 'merge', '--no-ff', '-m', 'land task/P', 'task/P')
    return scene


async def _replay(scene: RestackScene) -> OwnWorkReplay:
    return await replay_own_work_onto_main(
        _run, scene.d_worktree, ledger=scene.ledger, branch=_D_BRANCH, main_ref='main',
    )


async def _d_tip(scene: RestackScene) -> str:
    return await rev_parse(scene.root, _D_BRANCH)


async def _resolve(scene: RestackScene, content: str) -> None:
    (scene.d_worktree / P_FILE).write_text(content)
    await git(scene.d_worktree, 'add', '--', P_FILE)


async def _continue(scene: RestackScene, paused: OwnWorkReplay) -> OwnWorkReplay:
    return await continue_own_work_replay(_run, paused, ledger=scene.ledger)


def _ledger_rewritten_before_each_drop(scene: RestackScene, rewritten_to: str) -> StackBaseLedger:
    """The scene's ledger, except that another writer records *rewritten_to*
    for task/D just before each delete of a record reaches git."""
    ref = scene.ledger.ref_for(_D_BRANCH)

    async def run(cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
        if cmd[:3] == ['git', 'update-ref', '-d']:
            await git(scene.root, 'update-ref', ref, rewritten_to)
        return await _run(cmd, cwd=cwd)

    return StackBaseLedger(repo_root=scene.root, run=run)


@pytest.mark.asyncio
class TestCleanReplay:
    async def test_own_work_moves_onto_main_and_the_record_is_dropped(
        self, scene: RestackScene,
    ) -> None:
        result = await _replay(scene)

        new_tip = await rev_parse(scene.d_worktree, 'HEAD')
        assert result.outcome is ReplayOutcome.COMPLETED
        assert result.new_tip == new_tip
        assert await scene.git_ops.is_ancestor_checked(scene.main_tip, new_tip) is True
        assert await scene.git_ops.is_ancestor_checked(scene.p_old, new_tip) is False
        own_paths = await git(scene.d_worktree, 'diff', '--name-only', 'main', 'HEAD')
        assert own_paths.split() == [D_FILE]
        assert (await scene.ledger.read(_D_BRANCH)).state is StackRecordState.ABSENT
        assert result.base == scene.p_old
        assert result.onto == scene.main_tip
        assert result.old_tip == scene.d_tip


@pytest.mark.asyncio
class TestReplayNotStarted:
    async def test_a_branch_with_no_record_is_not_stacked(self, scene: RestackScene) -> None:
        await scene.ledger.forget(_D_BRANCH)

        result = await _replay(scene)

        assert result.outcome is ReplayOutcome.NOT_STACKED
        assert await _d_tip(scene) == scene.d_tip

    async def test_an_unreadable_record_refuses(
        self, scene: RestackScene, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    ) -> None:
        fail_git(monkeypatch, tmp_path / 'bin', 'for-each-ref*')

        result = await _replay(scene)

        assert result.outcome is ReplayOutcome.REFUSED
        assert 'unreadable' in result.detail
        assert await _d_tip(scene) == scene.d_tip

    async def test_a_record_not_below_the_tip_refuses(self, scene: RestackScene) -> None:
        await scene.ledger.record(_D_BRANCH, scene.p_new)

        result = await _replay(scene)

        assert result.outcome is ReplayOutcome.REFUSED
        assert await _d_tip(scene) == scene.d_tip
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_new)

    async def test_a_dirty_worktree_refuses_without_starting_a_rebase(
        self, scene: RestackScene,
    ) -> None:
        (scene.d_worktree / D_FILE).write_text('uncommitted\n')

        result = await _replay(scene)

        assert result.outcome is ReplayOutcome.REFUSED
        assert not operation_still_in_progress(scene.d_worktree)
        assert (scene.d_worktree / D_FILE).read_text() == 'uncommitted\n'
        assert await _d_tip(scene) == scene.d_tip
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_old)

    async def test_an_operation_already_in_progress_refuses(self, scene: RestackScene) -> None:
        rc, _, _ = await _run(['git', 'cherry-pick', scene.p_new], cwd=scene.d_worktree)
        assert rc != 0, 'the cherry-pick of P\'s new tip onto D was expected to conflict'

        result = await _replay(scene)

        assert result.outcome is ReplayOutcome.REFUSED
        assert 'in progress' in result.detail
        assert await _d_tip(scene) == scene.d_tip
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_old)

    async def test_a_head_that_is_not_the_branch_refuses(self, scene: RestackScene) -> None:
        await git(scene.d_worktree, 'checkout', '--detach')

        result = await _replay(scene)

        assert result.outcome is ReplayOutcome.REFUSED
        assert _D_BRANCH in result.detail
        assert await rev_parse(scene.d_worktree, 'HEAD') == scene.d_tip
        assert await _d_tip(scene) == scene.d_tip
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_old)


@pytest.mark.asyncio
class TestAFailedCheckRollsTheBranchBack:
    async def test_a_failed_drop_puts_the_branch_back_and_the_record_stays(
        self, scene: RestackScene, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    ) -> None:
        fail_git(monkeypatch, tmp_path / 'bin', 'update-ref -d*')

        result = await _replay(scene)

        assert result.outcome is ReplayOutcome.CHECK_FAILED
        assert scene.ledger.ref_for(_D_BRANCH) in result.detail
        assert await _d_tip(scene) == scene.d_tip
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_old)

    async def test_the_drop_spares_a_record_rewritten_before_it(self, scene: RestackScene) -> None:
        racing = _ledger_rewritten_before_each_drop(scene, scene.p_new)

        result = await replay_own_work_onto_main(
            _run, scene.d_worktree, ledger=racing, branch=_D_BRANCH, main_ref='main',
        )

        assert result.outcome is ReplayOutcome.CHECK_FAILED
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_new)
        assert await _d_tip(scene) == scene.d_tip

    async def test_a_record_rewritten_while_paused_is_kept_and_the_branch_put_back(
        self, conflict_scene: RestackScene,
    ) -> None:
        scene = conflict_scene
        paused = await _replay(scene)
        await scene.ledger.record(_D_BRANCH, scene.p_new)
        await _resolve(scene, 'resolved\n')

        result = await _continue(scene, paused)

        assert result.outcome is ReplayOutcome.CHECK_FAILED
        assert scene.p_old in result.detail
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_new)
        assert await _d_tip(scene) == scene.d_tip
        assert not operation_still_in_progress(scene.d_worktree)


@pytest.mark.asyncio
class TestConflictPausesTheReplay:
    async def test_rows_17_and_26_pause_then_continue_to_completion(
        self, conflict_scene: RestackScene,
    ) -> None:
        scene = conflict_scene

        paused = await _replay(scene)

        assert paused.outcome is ReplayOutcome.PAUSED
        assert paused.conflicted_paths == (P_FILE,)
        assert operation_still_in_progress(scene.d_worktree)
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_old)

        await _resolve(scene, 'resolved\n')
        done = await _continue(scene, paused)

        new_tip = await rev_parse(scene.d_worktree, 'HEAD')
        assert done.outcome is ReplayOutcome.COMPLETED
        assert done.new_tip == new_tip
        assert await scene.git_ops.is_ancestor_checked(await rev_parse(scene.root, 'main'), new_tip) is True
        assert await scene.git_ops.is_ancestor_checked(scene.p_old, new_tip) is False
        assert not operation_still_in_progress(scene.d_worktree)
        assert (await scene.ledger.read(_D_BRANCH)).state is StackRecordState.ABSENT

    async def test_two_conflicting_own_commits_pause_twice(
        self, conflict_scene: RestackScene,
    ) -> None:
        scene = conflict_scene
        await commit_files(scene.d_worktree, {P_FILE: 'd edits p again\n'}, 'd2: more own work')

        paused = await _replay(scene)
        assert paused.outcome is ReplayOutcome.PAUSED

        await _resolve(scene, 'resolved\n')
        paused_again = await _continue(scene, paused)

        assert paused_again.outcome is ReplayOutcome.PAUSED
        assert paused_again.conflicted_paths == (P_FILE,)
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_old)

        await _resolve(scene, 'resolved again\n')
        done = await _continue(scene, paused_again)

        assert done.outcome is ReplayOutcome.COMPLETED
        assert (await scene.ledger.read(_D_BRANCH)).state is StackRecordState.ABSENT

    async def test_continuing_an_unresolved_conflict_stays_paused(
        self, conflict_scene: RestackScene,
    ) -> None:
        scene = conflict_scene
        paused = await _replay(scene)

        still = await _continue(scene, paused)

        assert still.outcome is ReplayOutcome.PAUSED
        assert still.conflicted_paths == (P_FILE,)
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_old)

    async def test_row_27_abort_puts_branch_and_record_back(
        self, conflict_scene: RestackScene,
    ) -> None:
        scene = conflict_scene
        paused = await _replay(scene)

        aborted = await abort_own_work_replay(_run, paused)

        assert aborted.outcome is ReplayOutcome.ABORTED
        assert await _d_tip(scene) == scene.d_tip
        assert not operation_still_in_progress(scene.d_worktree)
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_old)

    async def test_an_abort_git_refuses_is_an_abort_failure_with_the_recovery(
        self, conflict_scene: RestackScene, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    ) -> None:
        scene = conflict_scene
        paused = await _replay(scene)
        fail_git(monkeypatch, tmp_path / 'bin', '*rebase --abort*')

        result = await abort_own_work_replay(_run, paused)

        assert result.outcome is ReplayOutcome.ABORT_FAILED
        assert abort_recovery_hint(scene.d_worktree) in result.detail
        assert operation_still_in_progress(scene.d_worktree)
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_old)

    async def test_continue_does_not_depend_on_the_editor_environment(
        self, conflict_scene: RestackScene, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        scene = conflict_scene
        paused = await _replay(scene)
        await _resolve(scene, 'resolved\n')
        monkeypatch.setenv('GIT_EDITOR', 'false')

        done = await _continue(scene, paused)

        assert done.outcome is ReplayOutcome.COMPLETED
        assert (await scene.ledger.read(_D_BRANCH)).state is StackRecordState.ABSENT


@pytest.mark.asyncio
class TestContinueAfterTheRebaseEndedOutside:
    async def test_a_replay_continued_outside_is_checked_and_its_record_dropped(
        self, conflict_scene: RestackScene,
    ) -> None:
        scene = conflict_scene
        paused = await _replay(scene)
        await _resolve(scene, 'resolved\n')
        await git(scene.d_worktree, '-c', 'core.editor=true', 'rebase', '--continue')

        done = await _continue(scene, paused)

        assert done.outcome is ReplayOutcome.COMPLETED
        assert done.new_tip == await rev_parse(scene.d_worktree, 'HEAD')
        assert (await scene.ledger.read(_D_BRANCH)).state is StackRecordState.ABSENT

    async def test_a_replay_aborted_outside_is_a_check_failure_and_the_record_stays(
        self, conflict_scene: RestackScene,
    ) -> None:
        scene = conflict_scene
        paused = await _replay(scene)
        await git(scene.d_worktree, 'rebase', '--abort')

        result = await _continue(scene, paused)

        assert result.outcome is ReplayOutcome.CHECK_FAILED
        assert await _d_tip(scene) == scene.d_tip
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_old)


@pytest.mark.asyncio
class TestOnlyAPausedReplayContinuesOrAborts:
    async def test_continue_refuses_a_completed_replay(self, scene: RestackScene) -> None:
        completed = await _replay(scene)

        with pytest.raises(ValueError, match='completed'):
            await _continue(scene, completed)

    async def test_abort_refuses_a_completed_replay(self, scene: RestackScene) -> None:
        completed = await _replay(scene)

        with pytest.raises(ValueError, match='completed'):
            await abort_own_work_replay(_run, completed)


class TestResultInvariants:
    def test_completed_needs_a_new_tip(self) -> None:
        with pytest.raises(ValueError, match='completed'):
            OwnWorkReplay(
                outcome=ReplayOutcome.COMPLETED, branch=_D_BRANCH, worktree=Path('/wt'),
                onto='a' * 40, base='b' * 40, old_tip='c' * 40,
            )

    def test_paused_needs_onto_base_and_old_tip(self) -> None:
        with pytest.raises(ValueError, match='paused'):
            OwnWorkReplay(
                outcome=ReplayOutcome.PAUSED, branch=_D_BRANCH, worktree=Path('/wt'),
                onto=None, base='b' * 40, old_tip='c' * 40,
            )

    def test_rejected_evidence_needs_base_and_old_tip(self) -> None:
        with pytest.raises(ValueError, match='rejected'):
            CarryEvidence(CarryEvidenceKind.REJECTED, _N_BRANCH, Path('/wt'), detail='x')

    def test_undetermined_evidence_needs_a_detail(self) -> None:
        with pytest.raises(ValueError, match='undetermined'):
            CarryEvidence(CarryEvidenceKind.UNDETERMINED, _N_BRANCH, Path('/wt'))


@pytest_asyncio.fixture
async def merged_scene(tmp_path: Path) -> MergedMainScene:
    return await build_merged_main_scene(await make_repo(tmp_path / 'repo'))


async def _evidence(scene: MergedMainScene) -> CarryEvidence:
    return await read_carry_evidence(
        _run, scene.n_worktree, ledger=scene.ledger, branch=_N_BRANCH, main_ref='main',
        edge_landings={},
    )


async def _assert_nothing_moved(scene: MergedMainScene) -> None:
    assert await rev_parse(scene.root, _N_BRANCH) == scene.n_tip
    assert (await scene.ledger.read(_N_BRANCH)).names(scene.base)


@pytest.mark.asyncio
class TestABranchThatMergedMain:
    """Task 14699: a stacked branch that merged main above its base."""

    async def test_the_replay_onto_main_pauses_on_the_resolved_conflict(
        self, merged_scene: MergedMainScene,
    ) -> None:
        scene = merged_scene

        paused = await replay_own_work_onto_main(
            _run, scene.n_worktree, ledger=scene.ledger, branch=_N_BRANCH, main_ref='main',
        )

        assert paused.outcome is ReplayOutcome.PAUSED
        assert G_FILE in paused.conflicted_paths
        aborted = await abort_own_work_replay(_run, paused)
        assert aborted.outcome is ReplayOutcome.ABORTED
        await _assert_nothing_moved(scene)

    async def test_its_evidence_is_carriable_and_reading_it_moves_nothing(
        self, merged_scene: MergedMainScene,
    ) -> None:
        scene = merged_scene

        evidence = await _evidence(scene)

        assert evidence.kind is CarryEvidenceKind.CARRIABLE, evidence.detail
        assert evidence.main == scene.merged_main
        assert evidence.base == scene.base
        assert evidence.old_tip == scene.n_tip
        assert evidence.branch == _N_BRANCH
        await _assert_nothing_moved(scene)

    async def test_a_branch_that_never_merged_main_answers_no_main_merge(
        self, scene: RestackScene,
    ) -> None:
        evidence = await read_carry_evidence(
            _run, scene.d_worktree, ledger=scene.ledger, branch=_D_BRANCH, main_ref='main',
            edge_landings={},
        )

        assert evidence.kind is CarryEvidenceKind.NO_MAIN_MERGE, evidence.detail
        assert await _d_tip(scene) == scene.d_tip



async def _d_evidence(scene: RestackScene, *, main_ref: str = 'main') -> CarryEvidence:
    return await read_carry_evidence(
        _run, scene.d_worktree, ledger=scene.ledger, branch=_D_BRANCH, main_ref=main_ref,
        edge_landings={},
    )


@pytest.mark.asyncio
class TestCarryEvidenceOfABranchThatNeverMergedMain:
    """Detection reads the record, the branch and main only, so the worktree's
    state never makes an ordinary branch read as one that merged main
    (review:14699:0017905ae583)."""

    async def test_a_detached_head_answers_no_main_merge(self, scene: RestackScene) -> None:
        await git(scene.d_worktree, 'checkout', '--detach')

        evidence = await _d_evidence(scene)

        assert evidence.kind is CarryEvidenceKind.NO_MAIN_MERGE, evidence.detail
        assert await _d_tip(scene) == scene.d_tip
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_old)

    async def test_an_operation_in_progress_answers_no_main_merge(self, scene: RestackScene) -> None:
        rc, _, _ = await _run(['git', 'cherry-pick', scene.p_new], cwd=scene.d_worktree)
        assert rc != 0, 'the cherry-pick of P\'s new tip onto D was expected to conflict'

        evidence = await _d_evidence(scene)

        assert evidence.kind is CarryEvidenceKind.NO_MAIN_MERGE, evidence.detail
        assert await _d_tip(scene) == scene.d_tip
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_old)

    async def test_a_modified_tracked_file_answers_no_main_merge(self, scene: RestackScene) -> None:
        (scene.d_worktree / D_FILE).write_text('uncommitted\n')

        evidence = await _d_evidence(scene)

        assert evidence.kind is CarryEvidenceKind.NO_MAIN_MERGE, evidence.detail
        assert (scene.d_worktree / D_FILE).read_text() == 'uncommitted\n'
        assert await _d_tip(scene) == scene.d_tip
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_old)

    async def test_a_record_not_below_the_tip_is_undetermined(self, scene: RestackScene) -> None:
        await scene.ledger.record(_D_BRANCH, scene.p_new)

        evidence = await _d_evidence(scene)

        assert evidence.kind is CarryEvidenceKind.UNDETERMINED
        assert scene.p_new in evidence.detail
        assert await _d_tip(scene) == scene.d_tip
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_new)

    async def test_a_main_that_does_not_resolve_is_undetermined(self, scene: RestackScene) -> None:
        evidence = await _d_evidence(scene, main_ref='refs/heads/no-such-main')

        assert evidence.kind is CarryEvidenceKind.UNDETERMINED
        assert evidence.detail
        assert await _d_tip(scene) == scene.d_tip
        assert (await scene.ledger.read(_D_BRANCH)).names(scene.p_old)


@pytest.mark.asyncio
class TestCarryEvidenceRejects:
    async def test_main_merged_before_the_edge_landed(self, tmp_path: Path) -> None:
        scene = await build_merged_main_scene(
            await make_repo(tmp_path / 'repo'), merge_main_before_landing=True,
        )

        evidence = await _evidence(scene)

        assert evidence.kind is CarryEvidenceKind.REJECTED
        assert scene.s_tip in evidence.detail
        await _assert_nothing_moved(scene)

    async def test_a_merged_foreign_branch(self, merged_scene: MergedMainScene) -> None:
        scene = merged_scene
        f_wt = await add_worktree(scene.git_ops, 'F', scene.merged_main)
        f_tip = await commit_files(f_wt, {'f.txt': 'f\n'}, 'f1: foreign work')
        await git(scene.n_worktree, 'merge', '--no-edit', 'task/F')
        n_tip = await rev_parse(scene.n_worktree, 'HEAD')

        evidence = await _evidence(scene)

        assert evidence.kind is CarryEvidenceKind.REJECTED
        assert f_tip in evidence.detail
        assert await rev_parse(scene.root, _N_BRANCH) == n_tip
        assert (await scene.ledger.read(_N_BRANCH)).names(scene.base)

    async def test_a_modified_tracked_file(self, merged_scene: MergedMainScene) -> None:
        scene = merged_scene
        (scene.n_worktree / G_FILE).write_text('uncommitted\n')

        evidence = await _evidence(scene)

        assert evidence.kind is CarryEvidenceKind.REJECTED
        assert 'tracked' in evidence.detail
        assert evidence.base == scene.base
        assert evidence.old_tip == scene.n_tip
        assert (scene.n_worktree / G_FILE).read_text() == 'uncommitted\n'
        await _assert_nothing_moved(scene)

    async def test_a_rebase_in_progress(self, merged_scene: MergedMainScene) -> None:
        scene = merged_scene
        rc, _, _ = await _run(
            ['git', 'rebase', '--onto', 'main', scene.base], cwd=scene.n_worktree,
        )
        assert rc != 0, 'the rebase of N onto main was expected to stop on g.txt'

        evidence = await _evidence(scene)

        assert evidence.kind is CarryEvidenceKind.REJECTED
        assert 'in progress' in evidence.detail
        assert evidence.base == scene.base
        assert evidence.old_tip == scene.n_tip
        assert operation_still_in_progress(scene.n_worktree)
        await _assert_nothing_moved(scene)

    async def test_a_detached_head(self, merged_scene: MergedMainScene) -> None:
        scene = merged_scene
        await git(scene.n_worktree, 'checkout', '--detach')

        evidence = await _evidence(scene)

        assert evidence.kind is CarryEvidenceKind.REJECTED
        assert _N_BRANCH in evidence.detail
        assert evidence.base == scene.base
        assert evidence.old_tip == scene.n_tip
        await _assert_nothing_moved(scene)


@pytest.mark.asyncio
class TestCarryEvidenceUndetermined:
    """Whether the branch merged main could not be read: not REJECTED, which claims it did."""

    async def test_an_absent_record(self, merged_scene: MergedMainScene) -> None:
        scene = merged_scene
        await scene.ledger.forget(_N_BRANCH)

        evidence = await _evidence(scene)

        assert evidence.kind is CarryEvidenceKind.UNDETERMINED
        assert 'absent' in evidence.detail
        assert await rev_parse(scene.root, _N_BRANCH) == scene.n_tip
        assert (await scene.ledger.read(_N_BRANCH)).state is StackRecordState.ABSENT

    async def test_an_unreadable_record(
        self, merged_scene: MergedMainScene, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    ) -> None:
        scene = merged_scene
        fail_git(monkeypatch, tmp_path / 'bin', 'for-each-ref*')

        evidence = await _evidence(scene)

        assert evidence.kind is CarryEvidenceKind.UNDETERMINED
        assert 'unreadable' in evidence.detail
        monkeypatch.undo()
        await _assert_nothing_moved(scene)


@pytest_asyncio.fixture
async def rebased_scene(tmp_path: Path) -> RebasedEdgeScene:
    return await build_rebased_edge_scene(await make_repo(tmp_path / 'repo'))


async def _rebased_evidence(
    n_worktree: Path, ledger: StackBaseLedger, edge_landings: dict[str, str],
) -> CarryEvidence:
    return await read_carry_evidence(
        _run, n_worktree, ledger=ledger, branch=_N_BRANCH, main_ref='main',
        edge_landings=edge_landings,
    )


@dataclass(frozen=True)
class _MergeOnlyEdge:
    """N stacked on a base built on R, whose tip is a merge of main over r1;
    main landed r1 alone, so R's tip is the only commit of it off main."""

    n_worktree: Path
    ledger: StackBaseLedger
    r_tip: str
    r_landing: str


async def _build_merge_only_edge(root: Path) -> _MergeOnlyEdge:
    git_ops = await make_repo(root)
    r_wt = await add_worktree(git_ops, 'R', 'main')
    r1 = await commit_files(r_wt, {'r1.txt': 'r1\n'}, 'r1: write r1.txt')
    await commit_files(root, {'side.txt': 'side\n'}, 'main: a side commit')
    await git(r_wt, 'merge', '--no-ff', '-m', 'R merges main', 'main')
    r_tip = await rev_parse(r_wt, 'HEAD')
    base = await build_base_on_main(git_ops, BaseEdge('R', r_tip, EdgeKind.LOCK))
    n_wt = await create_stacked_worktree(git_ops, 'N', base)
    await commit_files(n_wt, {G_FILE: 'n\n'}, 'n1: write g.txt')
    await git(root, 'merge', '--no-ff', '-m', 'land r1 alone', r1)
    r_landing = await rev_parse(root, 'HEAD')
    await commit_files(root, {G_FILE: 'x\n'}, 'main writes g.txt')
    await merge_main_resolving(n_wt, {G_FILE: G_RESOLVED})
    return _MergeOnlyEdge(
        n_worktree=n_wt, ledger=ledger_of(git_ops), r_tip=r_tip, r_landing=r_landing,
    )


@pytest.mark.asyncio
class TestCarryEvidenceOfAnEdgeThatLandedRebased:
    """Task 14988: an edge whose task landed rebased is on the merged main by
    its recorded landing plus patch-equivalence, though its tip is not."""

    async def test_a_rebased_edge_with_its_landing_is_carriable(
        self, rebased_scene: RebasedEdgeScene,
    ) -> None:
        scene = rebased_scene
        assert not await _is_ancestor(scene, scene.r_tip, scene.merged_main)

        evidence = await _rebased_evidence(
            scene.n_worktree, scene.ledger, {'R': scene.r_landing},
        )

        assert evidence.kind is CarryEvidenceKind.CARRIABLE, evidence.detail
        assert evidence.main == scene.merged_main
        assert evidence.base == scene.base
        assert evidence.old_tip == scene.n_tip
        assert await rev_parse(scene.root, _N_BRANCH) == scene.n_tip
        assert (await scene.ledger.read(_N_BRANCH)).names(scene.base)

    async def test_a_commit_left_off_main_rejects_naming_it(self, tmp_path: Path) -> None:
        scene = await build_rebased_edge_scene(
            await make_repo(tmp_path / 'repo'), leave_one_commit_off=True,
        )
        assert scene.r_left_off is not None

        evidence = await _rebased_evidence(
            scene.n_worktree, scene.ledger, {'R': scene.r_landing},
        )

        assert evidence.kind is CarryEvidenceKind.REJECTED
        assert 'task R' in evidence.detail
        assert scene.r_tip in evidence.detail
        # r2 is R's tip, so name it in the missing-commits clause, not merely anywhere.
        assert f'commits {scene.r_left_off} have no patch-equivalent' in evidence.detail
        assert await rev_parse(scene.root, _N_BRANCH) == scene.n_tip

    async def test_no_recorded_landing_rejects(self, rebased_scene: RebasedEdgeScene) -> None:
        scene = rebased_scene

        evidence = await _rebased_evidence(scene.n_worktree, scene.ledger, {})

        assert evidence.kind is CarryEvidenceKind.REJECTED
        assert 'task R' in evidence.detail
        assert scene.r_tip in evidence.detail
        assert 'no landing of task R is recorded' in evidence.detail

    async def test_a_landing_not_on_the_merged_main_rejects_naming_it(
        self, rebased_scene: RebasedEdgeScene,
    ) -> None:
        scene = rebased_scene
        later = await commit_files(scene.root, {'later.txt': 'later\n'}, 'main: after N merged')

        evidence = await _rebased_evidence(scene.n_worktree, scene.ledger, {'R': later})

        assert evidence.kind is CarryEvidenceKind.REJECTED
        assert 'task R' in evidence.detail
        assert later in evidence.detail

    async def test_an_edge_whose_only_commits_off_main_are_merges_rejects(
        self, tmp_path: Path,
    ) -> None:
        scene = await _build_merge_only_edge(tmp_path / 'repo')

        evidence = await _rebased_evidence(
            scene.n_worktree, scene.ledger, {'R': scene.r_landing},
        )

        assert evidence.kind is CarryEvidenceKind.REJECTED
        assert 'task R' in evidence.detail
        assert scene.r_tip in evidence.detail


async def _is_ancestor(scene: RebasedEdgeScene, ancestor: str, descendant: str) -> bool:
    rc, _, _ = await _run(
        ['git', 'merge-base', '--is-ancestor', ancestor, descendant], cwd=scene.root,
    )
    return rc == 0


async def _carry(
    scene: MergedMainScene, evidence: CarryEvidence, *, ledger: StackBaseLedger | None = None,
    main_ref: str = 'main',
) -> TreeCarry:
    return await carry_resolved_tree_onto_main(
        _run, evidence, ledger=ledger or scene.ledger, main_ref=main_ref,
    )


def _n_ledger_rewritten_before_each_drop(scene: MergedMainScene, rewritten_to: str) -> StackBaseLedger:
    """The scene's ledger, except that another writer records *rewritten_to*
    for task/N just before each delete of a record reaches git."""
    ref = scene.ledger.ref_for(_N_BRANCH)

    async def run(cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
        if cmd[:3] == ['git', 'update-ref', '-d']:
            await git(scene.root, 'update-ref', ref, rewritten_to)
        return await _run(cmd, cwd=cwd)

    return StackBaseLedger(repo_root=scene.root, run=run)


async def _carried_commits_on_n(scene: MergedMainScene) -> list[str]:
    out = await git(
        scene.root, 'log', '--format=%H', '--grep', 'Settle-carried-from', _N_BRANCH,
    )
    return out.split()


async def _worktree_clean(worktree: Path) -> bool:
    cached, _, _ = await _run(['git', 'diff-index', '--quiet', '--cached', 'HEAD', '--'], cwd=worktree)
    files, _, _ = await _run(['git', 'diff-files', '--quiet'], cwd=worktree)
    return cached == 0 and files == 0


@pytest.mark.asyncio
class TestCarryResolvedTreeOntoMain:
    async def test_the_carry_keeps_the_tree_on_the_merged_main_alone(
        self, merged_scene: MergedMainScene,
    ) -> None:
        scene = merged_scene

        carry = await _carry(scene, await _evidence(scene))

        assert carry.outcome is CarryOutcome.COMPLETED, carry.detail
        new_tip = carry.new_tip
        assert new_tip is not None
        assert await rev_parse(scene.n_worktree, 'HEAD') == new_tip
        head_ref = await git(scene.n_worktree, 'symbolic-ref', 'HEAD')
        assert head_ref.strip() == f'refs/heads/{_N_BRANCH}'
        assert await rev_parse(scene.root, f'{new_tip}^{{tree}}') == await rev_parse(
            scene.root, f'{scene.n_tip}^{{tree}}',
        )
        parents = (await git(scene.root, 'rev-list', '--parents', '-n1', new_tip)).split()
        assert parents == [new_tip, scene.merged_main]
        assert await scene.git_ops.is_ancestor_checked(scene.base, new_tip) is False
        # The runner strips output; the tree equality above pins the bytes.
        assert await git(scene.root, 'show', f'{new_tip}:{G_FILE}') == G_RESOLVED.rstrip('\n')
        assert await _worktree_clean(scene.n_worktree)
        assert (await scene.ledger.read(_N_BRANCH)).state is StackRecordState.ABSENT
        preserved = f'{CARRIED_TIP_REF_NAMESPACE}{_N_BRANCH}/{scene.n_tip}'
        assert await rev_parse(scene.root, preserved) == scene.n_tip
        message = await git(scene.root, 'log', '-1', '--format=%B', new_tip)
        assert f'Settle-carried-from: {scene.n_tip}' in message

    async def test_a_main_that_advanced_after_the_read_still_carries_onto_the_merged_main(
        self, merged_scene: MergedMainScene,
    ) -> None:
        scene = merged_scene
        evidence = await _evidence(scene)
        await commit_files(scene.root, {'later.txt': 'later\n'}, 'main advances')

        carry = await _carry(scene, evidence)

        assert carry.outcome is CarryOutcome.COMPLETED, carry.detail
        parents = (await git(scene.root, 'rev-list', '--parents', '-n1', _N_BRANCH)).split()
        assert parents[1:] == [scene.merged_main]

    async def test_a_branch_moved_after_the_read_is_refused(
        self, merged_scene: MergedMainScene,
    ) -> None:
        scene = merged_scene
        evidence = await _evidence(scene)
        mover = await commit_files(scene.n_worktree, {'late.txt': 'late\n'}, 'n3: late work')

        carry = await _carry(scene, evidence)

        assert carry.outcome is CarryOutcome.REFUSED
        assert await rev_parse(scene.root, _N_BRANCH) == mover
        assert (await scene.ledger.read(_N_BRANCH)).names(scene.base)
        assert await _carried_commits_on_n(scene) == []

    async def test_a_record_rewritten_before_its_drop_puts_the_branch_back(
        self, merged_scene: MergedMainScene,
    ) -> None:
        scene = merged_scene
        evidence = await _evidence(scene)
        racing = _n_ledger_rewritten_before_each_drop(scene, scene.s_tip)

        carry = await _carry(scene, evidence, ledger=racing)

        assert carry.outcome is CarryOutcome.CHECK_FAILED
        assert await rev_parse(scene.root, _N_BRANCH) == scene.n_tip
        assert (await scene.ledger.read(_N_BRANCH)).names(scene.s_tip)
        assert 'back' in carry.detail
        assert await _worktree_clean(scene.n_worktree)

    async def test_a_roll_back_whose_branch_moved_again_says_it_failed(
        self, merged_scene: MergedMainScene,
    ) -> None:
        scene = merged_scene
        evidence = await _evidence(scene)
        ref = scene.ledger.ref_for(_N_BRANCH)

        async def run(cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
            if cmd[:3] == ['git', 'update-ref', '-d']:
                await git(scene.root, 'update-ref', ref, scene.s_tip)
            if 'settle: roll back a carry' in cmd:
                await git(scene.root, 'update-ref', f'refs/heads/{_N_BRANCH}', scene.merged_main)
            return await _run(cmd, cwd=cwd)

        carry = await carry_resolved_tree_onto_main(
            run, evidence, ledger=StackBaseLedger(repo_root=scene.root, run=run), main_ref='main',
        )

        assert carry.outcome is CarryOutcome.CHECK_FAILED
        assert f'putting the branch back on {scene.n_tip} FAILED' in carry.detail
        assert await rev_parse(scene.root, _N_BRANCH) == scene.merged_main

    async def test_a_main_that_does_not_hold_the_merged_main_is_refused(
        self, merged_scene: MergedMainScene,
    ) -> None:
        scene = merged_scene
        evidence = await _evidence(scene)
        m0 = (await git(scene.root, 'rev-list', '--max-parents=0', 'main')).strip()
        await git(scene.root, 'update-ref', 'refs/heads/scratch', m0)

        carry = await _carry(scene, evidence, main_ref='scratch')

        assert carry.outcome is CarryOutcome.REFUSED
        await _assert_nothing_moved(scene)
        assert await _carried_commits_on_n(scene) == []

    async def test_an_interrupted_carry_is_completed_by_dropping_the_record(
        self, merged_scene: MergedMainScene,
    ) -> None:
        scene = merged_scene
        first = await _carry(scene, await _evidence(scene))
        assert first.outcome is CarryOutcome.COMPLETED, first.detail
        await scene.ledger.record(_N_BRANCH, scene.base)

        evidence = await _evidence(scene)

        assert evidence.kind is CarryEvidenceKind.CARRIED, evidence.detail
        assert evidence.carried_from == scene.n_tip
        again = await _carry(scene, evidence)
        assert again.outcome is CarryOutcome.COMPLETED, again.detail
        assert again.new_tip == first.new_tip
        assert await rev_parse(scene.root, _N_BRANCH) == first.new_tip
        assert (await scene.ledger.read(_N_BRANCH)).state is StackRecordState.ABSENT

    async def test_work_above_a_carried_branch_is_not_carried(
        self, merged_scene: MergedMainScene,
    ) -> None:
        scene = merged_scene
        first = await _carry(scene, await _evidence(scene))
        assert first.outcome is CarryOutcome.COMPLETED, first.detail
        await scene.ledger.record(_N_BRANCH, scene.base)
        await commit_files(scene.n_worktree, {'late.txt': 'late\n'}, 'n3: late work')

        evidence = await _evidence(scene)

        assert evidence.kind is CarryEvidenceKind.UNDETERMINED

    async def test_evidence_that_is_not_carriable_raises(
        self, merged_scene: MergedMainScene,
    ) -> None:
        scene = merged_scene
        await scene.ledger.forget(_N_BRANCH)
        undetermined = await _evidence(scene)
        assert undetermined.kind is CarryEvidenceKind.UNDETERMINED

        with pytest.raises(ValueError, match='undetermined'):
            await _carry(scene, undetermined)
        no_merge = CarryEvidence(
            CarryEvidenceKind.NO_MAIN_MERGE, _N_BRANCH, scene.n_worktree,
        )
        with pytest.raises(ValueError, match='no_main_merge'):
            await _carry(scene, no_merge)
