"""Tests for orchestrator.main_replay_conflict (task 14698): whether a branch's
own commits conflict when replayed onto main (carrying the recorded base they
sit on when its edges are recorded, task 15310), the cheap check of the inputs
that answer depends on, and the durable ref ledger that keeps it.

Every test runs against a REAL temp git repository built by the replay scenes
of ``orchestrator/tests/_stacked_repo.py``.  The git runner is
``orchestrator/src/orchestrator/git_run.py::run_in_worktree_triple``, a real
runner over the same shared.git_async spawn that production's default,
``orchestrator/src/orchestrator/git_runner.py::spawn_git``, uses.
"""

from __future__ import annotations

import dataclasses
import logging
import math
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest
from _git import run as _run
from _git_runner_fakes import ScriptedGitRunner
from _git_runner_fakes import git_runner as git_runner
from _stacked_repo import (
    D_FILE,
    F_FILE,
    G_FILE,
    P_FILE,
    ReplayScene,
    add_worktree,
    build_borrowed_conflict_replay,
    build_built_base_replay,
    build_clean_replay,
    build_conflicting_replay,
    build_merged_main_replay,
    commit_files,
    git,
    ledger_of,
    make_repo,
    rev_parse,
)

from orchestrator.branch_stack import BASE_EDGES_REF_NAMESPACE, STACK_BASE_REF_NAMESPACE, EdgeKind
from orchestrator.main_replay_conflict import (
    MAIN_REPLAY_CONFLICT_REF_NAMESPACE,
    InputsCheck,
    MainReplayConflict,
    MainReplayConflictLedger,
    ProbeClean,
    ProbeNoBranch,
    ProbeUnknown,
    inputs_moved,
    probe_main_replay,
)
from orchestrator.ref_ledger import GitRunner

pytestmark = pytest.mark.medium

NOW = 1_766_570_000.5

SceneBuilder = Callable[..., Awaitable[ReplayScene]]


async def _scene(tmp_path: Path, build: SceneBuilder) -> ReplayScene:
    return await build(await make_repo(tmp_path / 'repo'))


async def _probe(
    scene: ReplayScene, *, branch: str | None = None, run: GitRunner = _run,
    max_commits: int = 100,
) -> MainReplayConflict | ProbeClean | ProbeNoBranch | ProbeUnknown:
    return await probe_main_replay(
        run, scene.root, branch=branch or scene.branch, main_ref='main',
        ledger=scene.ledger, max_commits=max_commits, now=NOW,
    )


async def _verdict(scene: ReplayScene) -> MainReplayConflict:
    verdict = await _probe(scene)
    assert isinstance(verdict, MainReplayConflict), verdict
    return verdict


async def _blob(scene: ReplayScene, path: str) -> str:
    return await rev_parse(scene.root, f'main:{path}')


async def _main_conflicts_on_d(scene: ReplayScene) -> ReplayScene:
    """The borrowed scene, after main also adds d.txt, so d1 conflicts on it."""
    main = await commit_files(scene.root, {D_FILE: 'main writes d\n'}, 'main writes d.txt')
    return dataclasses.replace(scene, main=main)


async def _main_deletes(scene: ReplayScene, path: str) -> None:
    await git(scene.root, 'rm', '-q', '--', path)
    await git(scene.root, 'commit', '-q', '-m', f'main deletes {path}')


async def _probe_observables(scene: ReplayScene) -> tuple[str, str]:
    return (
        await git(scene.root, 'for-each-ref'),
        await rev_parse(scene.worktree, 'HEAD'),
    )


def _runner_moving_branch_after_replay_listing(branch: str, to: str) -> GitRunner:
    """The real runner; once the replay has listed its commits, *branch* is
    moved to *to* through a real ``git update-ref``."""
    listing = ('rev-list', '--reverse', '--topo-order', '--no-merges')

    async def run(cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
        answer = await _run(cmd, cwd=cwd)
        if tuple(cmd[1:1 + len(listing)]) == listing:
            rc, _, err = await _run(['git', 'update-ref', f'refs/heads/{branch}', to], cwd=cwd)
            assert rc == 0, err
        return answer

    return run


@pytest.mark.asyncio
class TestProbeMainReplay:
    async def test_an_unrecorded_branch_that_conflicts_with_main_is_a_verdict(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)

        verdict = await _probe(scene)

        assert verdict == MainReplayConflict(
            branch=scene.branch, tip=scene.tip, record_base=None, upstream=scene.main,
            main=scene.main, commit=scene.tip, paths=(F_FILE,),
            main_blobs={F_FILE: await _blob(scene, F_FILE)}, confirmed_at=NOW,
        )

    async def test_a_path_main_deleted_maps_to_no_blob(self, tmp_path: Path) -> None:
        git_ops = await make_repo(tmp_path / 'repo')
        await commit_files(git_ops.project_root, {F_FILE: 'a\n'}, 'main writes f.py')
        wt = await add_worktree(git_ops, 'A', 'main')
        await commit_files(wt, {F_FILE: 'own\n'}, 'a1: rewrite f.py')
        await git(git_ops.project_root, 'rm', '-q', '--', F_FILE)
        await git(git_ops.project_root, 'commit', '-q', '-m', 'main deletes f.py')

        verdict = await probe_main_replay(
            _run, git_ops.project_root, branch='task/A', main_ref='main',
            ledger=ledger_of(git_ops), max_commits=100, now=NOW,
        )

        assert isinstance(verdict, MainReplayConflict)
        assert verdict.paths == (F_FILE,)
        assert dict(verdict.main_blobs) == {F_FILE: None}

    async def test_a_recorded_unlanded_base_replays_from_its_cut(self, tmp_path: Path) -> None:
        scene = await _main_conflicts_on_d(await _scene(tmp_path, build_borrowed_conflict_replay))

        verdict = await _verdict(scene)

        assert (verdict.record_base, verdict.upstream) == (scene.upstream, scene.upstream)
        assert (verdict.commit, verdict.paths, verdict.main) == (scene.tip, (D_FILE,), scene.main)

    async def test_a_branch_that_merged_main_is_a_verdict_at_its_own_commit(
        self, tmp_path: Path,
    ) -> None:
        """The probe follows TODAY's re-stack, which replays main's commits
        taken in by the merge and loses the merge's resolution
        (plans/start-on-queued-work-prd.md section 14 item 6), so a branch
        that merged main is confirmed as a conflict on main.  Task 14702 decides
        whether that re-stack refuses or carries such a branch; it must move
        the probe with the re-stack, and this test with it.
        """
        scene = await _scene(tmp_path, build_merged_main_replay)

        verdict = await _verdict(scene)

        assert verdict.commit == scene.own_commits[0]
        assert verdict.paths == (G_FILE,)
        assert verdict.record_base == scene.upstream

    @pytest.mark.parametrize('kind', [EdgeKind.DEPENDENCY, EdgeKind.LOCK])
    async def test_own_commits_that_edit_the_work_their_recorded_base_was_built_on_are_clean(
        self, tmp_path: Path, kind: EdgeKind,
    ) -> None:
        """A later start is built on that work again while its task is
        sealed, so a conflict only for want of it is no conflict with main
        (task 15310)."""
        scene = await build_built_base_replay(await make_repo(tmp_path / 'repo'), kind=kind)

        assert await _probe(scene) == ProbeClean()

    async def test_a_conflict_with_main_beside_the_carried_base_names_only_mains_path(
        self, tmp_path: Path,
    ) -> None:
        scene = await build_built_base_replay(
            await make_repo(tmp_path / 'repo'), own={P_FILE: 'd\n', F_FILE: 'own\n'},
        )

        verdict = await _verdict(scene)

        assert (verdict.commit, verdict.paths) == (scene.tip, (F_FILE,))
        assert (verdict.record_base, verdict.upstream) == (scene.upstream, scene.upstream)
        assert verdict.main == scene.main

    async def test_main_and_a_recorded_base_that_do_not_merge_is_unknown(
        self, tmp_path: Path,
    ) -> None:
        scene = await build_built_base_replay(
            await make_repo(tmp_path / 'repo'), main_writes={P_FILE: 'main\n'},
        )

        probed = await _probe(scene)

        assert isinstance(probed, ProbeUnknown), probed
        assert scene.upstream in probed.detail
        assert f'do not merge: {P_FILE}' in probed.detail

    async def test_main_and_a_recorded_base_that_git_cannot_merge_is_unknown(
        self, tmp_path: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        scene = await build_built_base_replay(await make_repo(tmp_path / 'repo'))
        git_runner.fail('git', 'merge-tree')

        probed = await _probe(scene, run=git_runner.triple)

        assert isinstance(probed, ProbeUnknown), probed
        assert f'{scene.upstream} could not be merged: fatal: injected failure' in probed.detail
        assert len(git_runner.matching('git', 'merge-tree')) == 1

    async def test_unreadable_edges_of_the_recorded_base_is_unknown(self, tmp_path: Path) -> None:
        scene = await build_built_base_replay(await make_repo(tmp_path / 'repo'))
        bogus = f'{BASE_EDGES_REF_NAMESPACE}{scene.upstream}/edges/bogus/X'
        await git(scene.root, 'update-ref', bogus, scene.upstream)

        probed = await _probe(scene)

        assert isinstance(probed, ProbeUnknown), probed
        assert f'the edges of the recorded base {scene.upstream} are unreadable' in probed.detail
        assert bogus in probed.detail

    async def test_clean_own_commits_are_clean(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, build_clean_replay)

        assert await _probe(scene) == ProbeClean()

    async def test_a_branch_that_does_not_resolve_is_no_branch(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)

        assert await _probe(scene, branch='task/never-created') == ProbeNoBranch()

    async def test_an_unreadable_record_is_unknown(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        blob = await _blob(scene, F_FILE)
        await git(scene.root, 'update-ref', f'{STACK_BASE_REF_NAMESPACE}{scene.branch}', blob)

        probed = await _probe(scene)

        assert isinstance(probed, ProbeUnknown)
        assert blob in probed.detail

    async def test_more_own_commits_than_the_cap_is_unknown(self, tmp_path: Path) -> None:
        scene = await build_clean_replay(await make_repo(tmp_path / 'repo'), own_commits=3)

        assert isinstance(await _probe(scene, max_commits=2), ProbeUnknown)

    async def test_a_transient_git_failure_is_unknown(
        self, tmp_path: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        git_runner.fail('git', 'merge-tree')

        probed = await _probe(scene, run=git_runner.triple)

        assert git_runner.matching('git', 'merge-tree')
        assert isinstance(probed, ProbeUnknown)

    async def test_a_tip_that_moves_while_probed_is_unknown_never_a_verdict(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        moved = (await git(
            scene.root, 'commit-tree', f'{scene.tip}^{{tree}}', '-p', scene.tip, '-m', 'moved',
        )).strip()

        probed = await _probe(
            scene, run=_runner_moving_branch_after_replay_listing(scene.branch, moved),
        )

        assert isinstance(probed, ProbeUnknown)
        assert await rev_parse(scene.root, scene.branch) == moved

    @pytest.mark.parametrize('build', [
        build_conflicting_replay, build_merged_main_replay, build_clean_replay,
        build_built_base_replay,
    ])
    async def test_the_probe_moves_nothing(self, tmp_path: Path, build: SceneBuilder) -> None:
        scene = await _scene(tmp_path, build)
        before = await _probe_observables(scene)

        await _probe(scene)

        assert await _probe_observables(scene) == before


@pytest.mark.asyncio
class TestInputsMoved:
    async def _check(
        self, scene: ReplayScene, verdict: MainReplayConflict, run: GitRunner = _run,
    ) -> InputsCheck:
        return await inputs_moved(run, scene.root, verdict, ledger=scene.ledger, main_ref='main')

    async def test_main_changing_only_other_files_is_unchanged(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        verdict = await _verdict(scene)
        await commit_files(scene.root, {'other.txt': 'other\n'}, 'main writes another file')

        assert await self._check(scene, verdict) is InputsCheck.UNCHANGED

    async def test_a_new_commit_on_the_branch_moved(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        verdict = await _verdict(scene)
        await commit_files(scene.worktree, {'more.txt': 'more\n'}, 'a2: more work')

        assert await self._check(scene, verdict) is InputsCheck.MOVED

    async def test_a_record_written_moved(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        verdict = await _verdict(scene)
        await scene.ledger.record(scene.branch, scene.main)

        assert await self._check(scene, verdict) is InputsCheck.MOVED

    async def test_a_record_dropped_moved(self, tmp_path: Path) -> None:
        scene = await _main_conflicts_on_d(await _scene(tmp_path, build_borrowed_conflict_replay))
        verdict = await _verdict(scene)
        await scene.ledger.forget(scene.branch)

        assert await self._check(scene, verdict) is InputsCheck.MOVED

    async def test_main_changing_a_conflicted_path_moved(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        verdict = await _verdict(scene)
        await commit_files(scene.root, {F_FILE: 'main again\n'}, 'main rewrites f.py again')

        assert await self._check(scene, verdict) is InputsCheck.MOVED

    async def test_main_deleting_a_conflicted_path_moved(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        verdict = await _verdict(scene)
        await _main_deletes(scene, F_FILE)

        assert await self._check(scene, verdict) is InputsCheck.MOVED

    async def test_a_git_failure_is_unknown(
        self, tmp_path: Path, git_runner: ScriptedGitRunner,
    ) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        verdict = await _verdict(scene)

        git_runner.fail('git', 'ls-tree')
        check = await self._check(scene, verdict, run=git_runner.triple)

        assert check is InputsCheck.UNKNOWN


def _ledger(scene: ReplayScene, run: GitRunner = _run) -> MainReplayConflictLedger:
    return MainReplayConflictLedger(scene.root, run)


async def _unparsable_record(scene: ReplayScene, branch: str, message: str) -> None:
    commit = (await git(scene.root, 'commit-tree', f'{scene.tip}^{{tree}}', '-m', message)).strip()
    await git(scene.root, 'update-ref', f'{MAIN_REPLAY_CONFLICT_REF_NAMESPACE}{branch}', commit)


@pytest.mark.asyncio
class TestMainReplayConflictLedger:
    async def test_a_record_reads_back_field_for_field(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        verdict = await _verdict(scene)
        stacked = dataclasses.replace(
            verdict, branch='task/other', record_base=scene.main, main_blobs={F_FILE: None},
        )
        ledger = _ledger(scene)

        assert await ledger.record(verdict)
        assert await ledger.record(stacked)
        read = await ledger.read_all()

        assert dict(read.verdicts) == {scene.branch: verdict, 'task/other': stacked}
        assert read.unreadable == ()

    async def test_the_record_keeps_the_tip_reachable(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        verdict = await _verdict(scene)

        await _ledger(scene).record(verdict)

        ref = f'{MAIN_REPLAY_CONFLICT_REF_NAMESPACE}{scene.branch}'
        assert await rev_parse(scene.root, f'{ref}^') == scene.tip

    async def test_forget_removes_the_record(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        ledger = _ledger(scene)
        verdict = await _verdict(scene)
        await ledger.record(verdict)

        assert await ledger.forget(verdict) is True

        assert dict((await ledger.read_all()).verdicts) == {}

    async def test_forget_keeps_a_newer_verdict_recorded_for_the_branch(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        first = await _verdict(scene)
        second = dataclasses.replace(first, confirmed_at=first.confirmed_at + 60)
        ledger = _ledger(scene)
        await ledger.record(first)
        await ledger.record(second)

        assert await ledger.forget(first) is True

        assert dict((await ledger.read_all()).verdicts) == {scene.branch: second}

    async def test_forget_of_an_absent_record_answers_true(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)

        assert await _ledger(scene).forget(await _verdict(scene)) is True

    async def test_a_failed_forget_logs_and_answers_false(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture, git_runner: ScriptedGitRunner,
    ) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        verdict = await _verdict(scene)
        await _ledger(scene).record(verdict)

        git_runner.fail('git', 'update-ref')
        with caplog.at_level(logging.WARNING, logger='orchestrator.main_replay_conflict'):
            forgotten = await _ledger(scene, git_runner.triple).forget(verdict)

        assert forgotten is False
        assert scene.branch in caplog.text
        assert dict((await _ledger(scene).read_all()).verdicts) == {scene.branch: verdict}

    async def test_prune_drops_a_deleted_branchs_record_and_keeps_the_others(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        verdict = await _verdict(scene)
        ledger = _ledger(scene)
        await ledger.record(verdict)
        await ledger.record(dataclasses.replace(verdict, branch='task/gone'))

        pruned = await ledger.prune_orphans()

        assert pruned == ('task/gone',)
        assert dict((await ledger.read_all()).verdicts) == {scene.branch: verdict}

    async def test_a_record_that_does_not_parse_is_unreadable_not_raised(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        verdict = await _verdict(scene)
        ledger = _ledger(scene)
        await ledger.record(verdict)
        await _unparsable_record(scene, 'task/garbled', 'not the json of a verdict')
        blob = await _blob(scene, F_FILE)
        await git(scene.root, 'update-ref', f'{MAIN_REPLAY_CONFLICT_REF_NAMESPACE}task/blob', blob)

        read = await ledger.read_all()

        assert dict(read.verdicts) == {scene.branch: verdict}
        assert sorted(read.unreadable) == ['task/blob', 'task/garbled']

    async def test_a_second_record_replaces_the_first(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        first = await _verdict(scene)
        second = dataclasses.replace(first, confirmed_at=first.confirmed_at + 60)
        ledger = _ledger(scene)

        await ledger.record(first)
        await ledger.record(second)

        assert dict((await ledger.read_all()).verdicts) == {scene.branch: second}

    async def test_a_failed_write_logs_and_answers_false(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture, git_runner: ScriptedGitRunner,
    ) -> None:
        scene = await _scene(tmp_path, build_conflicting_replay)
        verdict = await _verdict(scene)

        git_runner.fail('git', 'update-ref')
        with caplog.at_level(logging.WARNING, logger='orchestrator.main_replay_conflict'):
            written = await _ledger(scene, git_runner.triple).record(verdict)

        assert written is False
        assert scene.branch in caplog.text
        assert dict((await _ledger(scene).read_all()).verdicts) == {}


_VERDICT = MainReplayConflict(
    branch='task/A', tip='a' * 40, record_base=None, upstream='b' * 40, main='b' * 40,
    commit='c' * 40, paths=(F_FILE,), main_blobs={F_FILE: 'd' * 40}, confirmed_at=NOW,
)


def _a_verdict(**changes: object) -> MainReplayConflict:
    return dataclasses.replace(_VERDICT, **changes)


class TestMainReplayConflictInvariants:
    @pytest.mark.parametrize('changes', [
        {'tip': 'abc123'},
        {'record_base': 'not-a-sha'},
        {'commit': ''},
        {'paths': (), 'main_blobs': {}},
        {'main_blobs': {'other.py': 'd' * 40}},
        {'confirmed_at': math.inf},
        {'branch': ''},
    ])
    def test_an_invalid_verdict_is_rejected(self, changes: dict[str, object]) -> None:
        with pytest.raises(ValueError):
            _a_verdict(**changes)

    def test_the_json_is_one_line_and_round_trips(self) -> None:
        verdict = _a_verdict(record_base='e' * 40, main_blobs={F_FILE: None})

        text = verdict.to_json()

        assert '\n' not in text
        assert MainReplayConflict.from_json(text) == verdict

    def test_json_with_a_bad_field_names_it(self) -> None:
        text = _a_verdict().to_json().replace('c' * 40, 'short')

        with pytest.raises(ValueError, match='commit'):
            MainReplayConflict.from_json(text)

    def test_the_blob_mapping_is_a_copy_of_the_one_given(self) -> None:
        blobs: dict[str, str | None] = {F_FILE: 'd' * 40}
        verdict = _a_verdict(main_blobs=blobs)

        blobs[F_FILE] = None

        assert dict(verdict.main_blobs) == {F_FILE: 'd' * 40}
