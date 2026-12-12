"""The culprit scan engine on real git repos and a real pytest: ``run_tree``, ``run_scan`` and the command.

The repos come from ``_culprit_scan_repo.py``; every test also checks that no
``_culpritscan-*`` worktree, lock or registration is left behind (N3).
"""

from __future__ import annotations

import asyncio
import contextlib
import re
import socket
import sqlite3
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path

import pytest
from _culprit_scan_repo import (
    Batch,
    ScanRepo,
    Session,
    init_scan_repo,
    make_config,
    module_configs,
    probe_id,
    scan_worktrees,
    sessions,
    write_project_config,
)
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT, wait_responsive
from shared.merge_evidence import (
    Check,
    CheckKind,
    Evidence,
    FailingChecks,
    ScanBlocker,
    VerdictFacts,
)
from shared.project_layout import runs_db

from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import culprit_scan, tested_tree
from orchestrator.merge_lane.culprit_scan import (
    CheckStatus,
    MemberVerdict,
    ScanInput,
    ScanMember,
    ScanOutcome,
    TreeProblem,
    TreeRun,
)
from orchestrator.merge_lane.observation import write_merge_observation
from orchestrator.merge_lane.tested_tree import TreeMember
from orchestrator.verify_evidence import UnitOutcome, UnitTier, VerifyUnit

pytestmark = [
    pytest.mark.xdist_group('culprit_scan_real_pytest'),
    pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT),
]

PASS, FAIL, ABSENT, ERROR = CheckStatus.PASS, CheckStatus.FAIL, CheckStatus.ABSENT, CheckStatus.ERROR
CULPRIT, CLEARED, RELEASED, FALLBACK = (
    MemberVerdict.CULPRIT, MemberVerdict.CLEARED, MemberVerdict.RELEASED, MemberVerdict.FALLBACK,
)


def _check(test_id: str) -> Check:
    return Check(kind=CheckKind.TEST, module=None, test_id=test_id)


T = _check(probe_id('t'))
FLAKY = _check(probe_id('flaky'))
OK = _check(probe_id('ok'))
HANG = _check(probe_id('hang'))
ABSENT_FILE = _check('pkg/tests/test_not_here.py::test_x')
MISSING_TEST = _check('pkg/tests/test_probe.py::test_missing')
BROKEN = _check('pkg/tests/test_broken.py::test_x')
NO_MODULE = _check('tests/test_nowhere.py::test_x')


def _run_tree(
    repo: ScanRepo,
    commit: str,
    checks: Sequence[Check],
    *,
    budget_secs: float = 240.0,
    preprovision_command: str = '',
) -> tuple[TreeRun, GitOps]:
    config = make_config(repo.path, preprovision_command=preprovision_command)
    git_ops = GitOps(config.git, repo.path)
    run = asyncio.run(culprit_scan.run_tree(
        git_ops, config, module_configs(), commit, checks, budget_secs=budget_secs,
    ))
    return run, git_ops


@pytest.mark.large
class TestRunTree:
    """One tree, mapped on itself, run twice for what fails; it returns rather than raises."""

    def test_each_check_reads_what_the_tree_says_of_it(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.commit_root({'bad_t.txt': 'breaks test_t\n'})

        run, git_ops = _run_tree(repo, commit, [T, FLAKY, OK, ABSENT_FILE, MISSING_TEST])

        assert run.tree == 'control'
        assert run.problem is None
        assert dict(run.statuses) == {
            T: FAIL, FLAKY: FAIL, OK: PASS, ABSENT_FILE: ABSENT, MISSING_TEST: ABSENT,
        }
        assert dict(run.confirm) == {T: FAIL, FLAKY: PASS}
        assert run.failure is not None
        assert run.failure.category
        assert 'test_t' in run.failure.report
        assert run.secs > 0
        assert scan_worktrees(git_ops) == ()

    def test_an_id_of_a_file_that_does_not_import_is_an_error(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.commit_root({
            'pkg/tests/test_broken.py': 'import not_a_module_anywhere\n\n\ndef test_x():\n    pass\n',
        })

        run, git_ops = _run_tree(repo, commit, [BROKEN, OK])

        assert dict(run.statuses) == {BROKEN: ERROR, OK: PASS}
        assert run.problem is None
        assert scan_worktrees(git_ops) == ()

    def test_an_id_that_maps_to_no_module_is_an_error(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.git('rev-parse', 'HEAD')

        run, git_ops = _run_tree(repo, commit, [NO_MODULE, OK])

        assert dict(run.statuses) == {NO_MODULE: ERROR, OK: PASS}
        assert scan_worktrees(git_ops) == ()

    @pytest.mark.timing(reason='tree budget expiry is the behaviour under test')
    def test_a_hanging_test_is_over_budget(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.git('rev-parse', 'HEAD')

        run, git_ops = _run_tree(repo, commit, [HANG], budget_secs=8.0)

        assert run.problem is TreeProblem.OVER_BUDGET
        assert run.secs > 0
        assert scan_worktrees(git_ops) == ()

    def test_a_commit_that_does_not_exist_cannot_be_provisioned(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')

        run, git_ops = _run_tree(repo, 'f' * 40, [T])

        assert run.problem is TreeProblem.PROVISION_FAILED
        assert dict(run.statuses) == {}
        assert scan_worktrees(git_ops) == ()

    def test_a_failing_provisioning_command_is_a_provisioning_failure(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.git('rev-parse', 'HEAD')

        run, git_ops = _run_tree(repo, commit, [T], preprovision_command='false')

        assert run.problem is TreeProblem.PROVISION_FAILED
        assert run.secs > 0
        assert scan_worktrees(git_ops) == ()


ADDED = _check('pkg/tests/test_added.py::test_new')
NEW_IN_PROBE = _check(probe_id('new'))
NOWHERE = _check('tests/test_nowhere.py::test_x')
A_EITHER_MODULE = _check(probe_id('a', module=None))
CANCEL = _check('pkg/tests/test_cancel.py::test_c')

_FAILING_TEST = "\n\ndef test_new():\n    raise AssertionError('brought by its member')\n"
_HANGING_T = 'import time\n\n\ndef test_t():\n    time.sleep(3600)\n'
#: How long the cancellation test waits for a member tree to start its run, after the controls.
_MEMBER_START_WAIT_SECS = 120
#: How long the cancellation test waits, once the scan is cancelled, for the hanging pytest to exit.
_HANGING_RUN_EXIT_WAIT_SECS = 120
#: Signals on *port* that it is running, then hangs, in a tree holding hang.txt but not fast.txt.
_CANCEL_PROBE = '''\
import socket
import time
from pathlib import Path

_TREE = Path(__file__).resolve().parents[2]


def test_c():
    if (_TREE / 'hang.txt').exists() and not (_TREE / 'fast.txt').exists():
        with socket.create_connection(('127.0.0.1', {port!r})):
            time.sleep(3600)
    assert not (_TREE / 'bad_c.txt').exists()
'''


def _members(batch: Batch, *, owner_own_tree: bool) -> tuple[ScanMember, ...]:
    """``r1``..``rN`` in land order; the owner's own tree is its merge commit on a batch built on main."""
    return tuple(
        ScanMember(
            request_id=f'r{position}',
            tip=tip,
            own_tree=merge if owner_own_tree and position == 1 else None,
        )
        for position, (tip, merge) in enumerate(zip(batch.member_tips, batch.merge_commits, strict=True), start=1)
    )


def _on_main(
    root: str, batch: Batch, checks: Sequence[Check], *, red_test_modules: frozenset[str] = frozenset(),
) -> ScanInput:
    return ScanInput(
        observation_id='obs-1', root_commit=root, base_commit=root, tip_commit=batch.tip,
        members=_members(batch, owner_own_tree=True), checks=tuple(checks), complete=True,
        red_test_modules=red_test_modules,
    )


def _stacked(root: str, batch: Batch, checks: Sequence[Check]) -> ScanInput:
    return ScanInput(
        observation_id='obs-1', root_commit=root, base_commit=batch.base, tip_commit=batch.tip,
        members=_members(batch, owner_own_tree=False), checks=tuple(checks), complete=True,
    )


def _run_scan(
    repo: ScanRepo,
    scan: ScanInput,
    *,
    lib: bool = False,
    tree_budget_secs: float = 240.0,
    concurrency: int = 4,
) -> tuple[dict[str, TreeRun], tuple[str, ...], GitOps]:
    """The scan's runs by tree, the trees in the order run_scan returned them, and its GitOps."""
    config = make_config(repo.path)
    git_ops = GitOps(config.git, repo.path)
    runs = asyncio.run(culprit_scan.run_scan(
        git_ops, config, module_configs(lib=lib), scan,
        tree_budget_secs=tree_budget_secs, concurrency=concurrency,
    ))
    return {run.tree: run for run in runs}, tuple(run.tree for run in runs), git_ops


def _first_runs(runs: dict[str, TreeRun]) -> dict[str, dict[Check, CheckStatus]]:
    return {name: dict(run.statuses) for name, run in runs.items()}


def _ahead_of(repo: ScanRepo, root: str, files: dict[str, str]) -> str:
    """A base of unlanded work: one entry's merge commit onto *root*."""
    return repo.build_batch(root, [repo.member_branch('ahead', root, files)]).tip


@pytest.mark.large
class TestRunScan:
    """run_scan end to end on real batches, then attribute; nothing is left behind (N3)."""

    def test_one_culprit_among_four_on_main(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        root = repo.git('rev-parse', 'HEAD')
        files = [{'m1.txt': '1\n'}, {'m2.txt': '2\n'}, {'bad_t.txt': 'breaks test_t\n'}, {'m4.txt': '4\n'}]
        tips = [repo.member_branch(f'm{i}', root, f) for i, f in enumerate(files, start=1)]
        scan = _on_main(root, repo.build_batch(root, tips), [T])

        runs, order, git_ops = _run_scan(repo, scan)

        assert order == ('root', 'tip', 'r1', 'r2', 'r3', 'r4')
        assert _first_runs(runs) == {
            'root': {T: PASS}, 'tip': {T: FAIL}, 'r1': {T: PASS}, 'r2': {T: PASS}, 'r3': {T: FAIL}, 'r4': {T: PASS},
        }
        assert dict(runs['r3'].confirm) == {T: FAIL}
        assert runs['r3'].failure is not None
        assert 'test_t' in runs['r3'].failure.report
        assert all(run.problem is None and run.secs > 0 for run in runs.values())
        verdict = culprit_scan.attribute(scan, tuple(runs.values()))
        assert verdict.outcome is ScanOutcome.ATTRIBUTED
        assert dict(verdict.members) == {'r1': CLEARED, 'r2': CLEARED, 'r3': CULPRIT, 'r4': CLEARED}
        assert dict(verdict.culprit_checks) == {'r3': (T,)}
        assert scan_worktrees(git_ops) == ()

    def _brought_by_member_two(self, repo: ScanRepo, brought: dict[str, str], check: Check) -> None:
        root = repo.git('rev-parse', 'HEAD')
        tips = [
            repo.member_branch('m1', root, {'m1.txt': '1\n'}),
            repo.member_branch('m2', root, brought),
            repo.member_branch('m3', root, {'m3.txt': '3\n'}),
        ]
        scan = _on_main(root, repo.build_batch(root, tips), [check])

        runs, _order, git_ops = _run_scan(repo, scan)

        assert _first_runs(runs) == {
            'root': {check: ABSENT}, 'tip': {check: FAIL},
            'r1': {check: ABSENT}, 'r2': {check: FAIL}, 'r3': {check: ABSENT},
        }
        assert dict(runs['r2'].confirm) == {check: FAIL}
        verdict = culprit_scan.attribute(scan, tuple(runs.values()))
        assert dict(verdict.members) == {'r1': CLEARED, 'r2': CULPRIT, 'r3': CLEARED}
        assert scan_worktrees(git_ops) == ()

    def test_a_test_whose_file_its_culprit_brought(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        self._brought_by_member_two(repo, {'pkg/tests/test_added.py': _FAILING_TEST.lstrip()}, ADDED)

    def test_a_test_its_culprit_added_to_a_file_the_root_has(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        probe = (repo.path / 'pkg' / 'tests' / 'test_probe.py').read_text(encoding='utf-8')
        self._brought_by_member_two(repo, {'pkg/tests/test_probe.py': probe + _FAILING_TEST}, NEW_IN_PROBE)

    def test_the_work_ahead_fails(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        root = repo.git('rev-parse', 'HEAD')
        base = _ahead_of(repo, root, {'bad_t.txt': 'the work ahead breaks test_t\n'})
        tips = [repo.member_branch(f'm{i}', root, {f'm{i}.txt': f'{i}\n'}) for i in (1, 2)]
        scan = _stacked(root, repo.build_batch(base, tips), [T])

        runs, order, git_ops = _run_scan(repo, scan)

        assert order == ('root', 'base', 'tip')
        assert _first_runs(runs) == {'root': {T: PASS}, 'base': {T: FAIL}, 'tip': {T: FAIL}}
        verdict = culprit_scan.attribute(scan, tuple(runs.values()))
        assert verdict.outcome is ScanOutcome.CONTROL_FAILED
        assert dict(verdict.members) == {'r1': RELEASED, 'r2': RELEASED}
        assert verdict.ahead_failed == (T,)
        assert scan_worktrees(git_ops) == ()

    def test_a_stacked_member_runs_on_the_root_plus_itself(self, tmp_path: Path) -> None:
        log = tmp_path / 'sessions.log'
        repo = init_scan_repo(tmp_path / 'repo', session_log=log)
        root = repo.commit_root({'root.txt': 'root\n'})
        base = _ahead_of(repo, root, {'ahead.txt': 'unlanded\n'})
        tips = [
            repo.member_branch('m1', root, {'m1.txt': '1\n'}),
            repo.member_branch('m2', root, {'bad_t.txt': 'breaks test_t\n'}),
        ]
        scan = _stacked(root, repo.build_batch(base, tips), [T])

        runs, order, git_ops = _run_scan(repo, scan, concurrency=1)

        assert order == ('root', 'base', 'tip', 'r1', 'r2')
        assert _first_runs(runs) == {
            'root': {T: PASS}, 'base': {T: PASS}, 'tip': {T: FAIL}, 'r1': {T: PASS}, 'r2': {T: FAIL},
        }
        verdict = culprit_scan.attribute(scan, tuple(runs.values()))
        assert dict(verdict.members) == {'r1': CLEARED, 'r2': CULPRIT}
        trees: dict[str, list[tuple[str, ...]]] = {}
        for session in sessions(log):
            trees.setdefault(session.tree, []).append(session.files)
        assert len(trees) == 5
        assert list(trees.values())[-1] == [('bad_t.txt', 'root.txt'), ('bad_t.txt', 'root.txt')]
        assert scan_worktrees(git_ops) == ()

    def test_nothing_reproduces_on_the_tip(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        root = repo.git('rev-parse', 'HEAD')
        tips = [repo.member_branch(f'm{i}', root, {f'm{i}.txt': f'{i}\n'}) for i in (1, 2)]
        scan = _on_main(root, repo.build_batch(root, tips), [T])

        runs, order, git_ops = _run_scan(repo, scan)

        assert order == ('root', 'tip')
        assert _first_runs(runs) == {'root': {T: PASS}, 'tip': {T: PASS}}
        verdict = culprit_scan.attribute(scan, tuple(runs.values()))
        assert verdict.outcome is ScanOutcome.NOT_REPRODUCED
        assert dict(verdict.members) == {'r1': FALLBACK, 'r2': FALLBACK}
        assert verdict.dropped == (T,)
        assert scan_worktrees(git_ops) == ()

    def test_an_unmappable_id_and_an_ambiguous_path(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo', lib=True)
        root = repo.git('rev-parse', 'HEAD')
        tips = [
            repo.member_branch('m1', root, {'m1.txt': '1\n'}),
            repo.member_branch('m2', root, {
                'lib/tests/test_probe.py': "def test_a():\n    raise AssertionError('only lib breaks')\n",
            }),
            repo.member_branch('m3', root, {'m3.txt': '3\n'}),
        ]
        scan = _on_main(
            root, repo.build_batch(root, tips), [NOWHERE, A_EITHER_MODULE], red_test_modules=frozenset({'lib'}),
        )

        runs, order, git_ops = _run_scan(repo, scan, lib=True)

        assert order == ('root', 'tip', 'r1', 'r2', 'r3')
        assert _first_runs(runs) == {
            'root': {NOWHERE: ERROR, A_EITHER_MODULE: PASS},
            'tip': {NOWHERE: ERROR, A_EITHER_MODULE: FAIL},
            'r1': {A_EITHER_MODULE: PASS},
            'r2': {A_EITHER_MODULE: FAIL},
            'r3': {A_EITHER_MODULE: PASS},
        }
        verdict = culprit_scan.attribute(scan, tuple(runs.values()))
        assert dict(verdict.members) == {'r1': FALLBACK, 'r2': CULPRIT, 'r3': FALLBACK}
        assert dict(verdict.culprit_checks) == {'r2': (A_EITHER_MODULE,)}
        assert scan_worktrees(git_ops) == ()

    def test_a_member_that_will_not_merge_onto_the_root_alone(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        older = repo.commit_root({'conflict.txt': 'older\n'})
        conflicting = repo.member_branch('m2', older, {'conflict.txt': 'member two\n'})
        root = repo.commit_root({'conflict.txt': 'root\n'})
        tips = [
            repo.member_branch('m1', root, {'m1.txt': '1\n'}),
            conflicting,
            repo.member_branch('m3', root, {'bad_t.txt': 'breaks test_t\n'}),
        ]
        scan = _on_main(root, repo.build_batch(root, tips, take_theirs=True), [T])

        runs, _order, git_ops = _run_scan(repo, scan)

        assert runs['r2'].problem is TreeProblem.MERGE_FAILED
        assert dict(runs['r3'].statuses) == {T: FAIL}
        verdict = culprit_scan.attribute(scan, tuple(runs.values()))
        assert dict(verdict.members) == {'r1': CLEARED, 'r2': RELEASED, 'r3': CULPRIT}
        assert scan_worktrees(git_ops) == ()

    def test_a_member_with_no_tree(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        root = repo.git('rev-parse', 'HEAD')
        batch = repo.build_batch(root, [repo.member_branch('m1', root, {'bad_t.txt': 'breaks test_t\n'})])
        scan = replace(
            _on_main(root, batch, [T]),
            members=(*_members(batch, owner_own_tree=True), ScanMember('r2', tip=None, own_tree=None)),
        )

        runs, order, git_ops = _run_scan(repo, scan)

        assert order == ('root', 'tip', 'r1', 'r2')
        assert runs['r2'].problem is TreeProblem.NO_TREE
        verdict = culprit_scan.attribute(scan, tuple(runs.values()))
        assert dict(verdict.members) == {'r1': CULPRIT, 'r2': RELEASED}
        assert scan_worktrees(git_ops) == ()

    @pytest.mark.timing(reason='tree budget expiry is the behaviour under test')
    def test_a_hanging_tip_is_over_budget(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        root = repo.git('rev-parse', 'HEAD')
        tips = [
            repo.member_branch('m1', root, {'pkg/tests/test_probe.py': _HANGING_T}),
            repo.member_branch('m2', root, {'m2.txt': '2\n'}),
        ]
        scan = _on_main(root, repo.build_batch(root, tips), [T])

        runs, order, git_ops = _run_scan(repo, scan, tree_budget_secs=30.0)

        assert order == ('root', 'tip')
        assert runs['tip'].problem is TreeProblem.OVER_BUDGET
        verdict = culprit_scan.attribute(scan, tuple(runs.values()))
        assert verdict.outcome is ScanOutcome.INCOMPLETE
        assert dict(verdict.members) == {'r1': FALLBACK, 'r2': FALLBACK}
        assert scan_worktrees(git_ops) == ()

    def test_a_cancelled_scan_leaves_nothing_behind(self, tmp_path: Path) -> None:
        listening = socket.create_server(('127.0.0.1', 0))
        port = listening.getsockname()[1]
        repo = init_scan_repo(tmp_path / 'repo')
        root = repo.commit_root({'pkg/tests/test_cancel.py': _CANCEL_PROBE.format(port=port)})
        tips = [
            repo.member_branch('m1', root, {'hang.txt': 'hang\n', 'bad_c.txt': 'breaks test_c\n'}),
            repo.member_branch('m2', root, {'fast.txt': 'fast\n'}),
        ]
        scan = _on_main(root, repo.build_batch(root, tips), [CANCEL])
        config = make_config(repo.path)
        git_ops = GitOps(config.git, repo.path)

        async def scenario() -> None:
            hanging_run: asyncio.Future[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = (
                asyncio.get_running_loop().create_future()
            )

            def on_connect(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
                if hanging_run.done():
                    writer.close()
                else:
                    hanging_run.set_result((reader, writer))

            server = await asyncio.start_server(on_connect, sock=listening)
            scan_task = asyncio.create_task(culprit_scan.run_scan(
                git_ops, config, module_configs(), scan, tree_budget_secs=240.0, concurrency=1,
            ))
            try:
                reader, writer = await wait_responsive(
                    hanging_run, timeout=_MEMBER_START_WAIT_SECS, max_wall_s=_MEMBER_START_WAIT_SECS,
                    label="member r1's tree starts its run",
                )
            finally:
                scan_task.cancel()
                server.close()
            with pytest.raises(asyncio.CancelledError):
                await scan_task
            try:
                # The hanging test holds its connection open until its process ends.
                assert await wait_responsive(
                    reader.read(), timeout=_HANGING_RUN_EXIT_WAIT_SECS, max_wall_s=_HANGING_RUN_EXIT_WAIT_SECS,
                    label="the cancelled member's pytest exits",
                ) == b''
            finally:
                writer.close()

        asyncio.run(scenario())

        assert scan_worktrees(git_ops) == ()


def _sessions_by_name(log: Path) -> dict[str, tuple[Session, ...]]:
    """Each tree's sessions, named by the ``m<i>.txt`` its files hold: none is the root, several the tip."""
    by_dir: dict[str, list[Session]] = {}
    for session in sessions(log):
        by_dir.setdefault(session.tree, []).append(session)
    named: dict[str, tuple[Session, ...]] = {}
    for tree_sessions in by_dir.values():
        marks = [name for name in tree_sessions[0].files if name.startswith('m')]
        name = 'root' if not marks else 'tip' if len(marks) > 1 else f'r{marks[0].removeprefix("m").removesuffix(".txt")}'
        named[name] = tuple(tree_sessions)
    return named


@pytest.mark.large
class TestSideBySide:
    """Row 25, read from recorded session intervals, never from a wall-clock threshold."""

    def test_members_run_four_at_a_time_and_each_confirm_alone(self, tmp_path: Path) -> None:
        log = tmp_path / 'sessions.log'
        repo = init_scan_repo(tmp_path / 'repo', session_log=log, sleep_secs=1.0)
        root = repo.git('rev-parse', 'HEAD')
        culprits = (2, 7)
        tips = [
            repo.member_branch(f'm{i}', root, {
                f'm{i}.txt': f'{i}\n', **({'bad_t.txt': 'breaks test_t\n'} if i in culprits else {}),
            })
            for i in range(1, 9)
        ]
        scan = _on_main(root, repo.build_batch(root, tips), [T])

        runs, _order, git_ops = _run_scan(repo, scan, concurrency=4)

        assert {name for name, run in runs.items() if run.confirm} == {'tip', 'r2', 'r7'}
        named = _sessions_by_name(log)
        members = [f'r{i}' for i in range(1, 9)]
        assert sorted(named) == sorted(['root', 'tip', *members])
        assert {name: len(named[name]) for name in members} == {
            name: 2 if name in ('r2', 'r7') else 1 for name in members
        }
        control_end = max(s.end_ns for name in ('root', 'tip') for s in named[name])
        assert control_end < min(s.start_ns for name in members for s in named[name])
        firsts = [named[name][0] for name in members]
        assert max(sum(1 for o in firsts if o.start_ns <= s.start_ns < o.end_ns) for s in firsts) <= 4
        everything = sessions(log)
        for name in ('r2', 'r7'):
            confirm = named[name][1]
            assert [o.tree for o in everything if o != confirm and o.overlaps(confirm)] == []
        # Admitted in land order, four at a time: the n-th member's first run
        # starts only once n - 4 first runs have ended.
        for position, first in enumerate(firsts, start=1):
            assert sum(1 for o in firsts if o.end_ns < first.start_ns) >= position - 4
        assert scan_worktrees(git_ops) == ()


T_EITHER_MODULE = _check(probe_id('t', module=None))


def _tested_tree(root: str, batch: Batch) -> tested_tree.TestedTree:
    """A batch built on main, its members ``r1``..``rN`` of tasks ``t1``..``tN``."""
    return tested_tree.TestedTree(
        base_commit=root,
        root_commit=root,
        members=tuple(
            TreeMember(request_id=f'r{i}', task_id=f't{i}', merge_commit=merge, tip=tip, own=True)
            for i, (tip, merge) in enumerate(zip(batch.member_tips, batch.merge_commits, strict=True), start=1)
        ),
    )


def _red(*checks: Check, blocker: ScanBlocker | None = None) -> VerdictFacts:
    return VerdictFacts(Evidence.RED, None, FailingChecks(checks, True, blocker), 600.0, 'workstation')


def _observe(root: Path, tree: tested_tree.TestedTree, facts: VerdictFacts) -> str:
    store = EventStore(runs_db(root), run_id='culprit-scan-test')
    observation_id = write_merge_observation(
        store, task_id=tree.owner.task_id, request_id=tree.owner.request_id,
        merge_commit=tree.verified_commit, tree=tree, facts=facts, rule_plan=None,
    )
    assert observation_id is not None
    return observation_id


def _record_red_verify(root: Path, tree: tested_tree.TestedTree, red_module: str) -> None:
    unit = VerifyUnit(unit=f'module:{red_module}:test', tier=UnitTier.MODULE, key=None, outcome=UnitOutcome.RAN_RED)
    EventStore(runs_db(root), run_id='culprit-scan-test').emit(
        EventType.merge_verify,
        task_id=tree.owner.task_id,
        data={'merge_sha': tree.verified_commit, 'passed': False, 'units': [unit.to_dict()]},
    )


def _event_count(root: Path) -> int:
    with contextlib.closing(sqlite3.connect(runs_db(root))) as conn:
        return conn.execute('SELECT COUNT(*) FROM events').fetchone()[0]


def _tree_blocks(out: str) -> dict[str, list[str]]:
    """Each ``tree <name>: ...`` header of the report with the indented lines under it."""
    blocks: dict[str, list[str]] = {}
    current: list[str] | None = None
    for line in out.splitlines():
        if line.startswith('tree '):
            current = blocks.setdefault(line.removeprefix('tree ').partition(':')[0], [line])
        elif line.startswith('  ') and current is not None:
            current.append(line.strip())
        else:
            current = None
    return blocks


def _project_config(root: Path, monkeypatch: pytest.MonkeyPatch, *, lib: bool = False) -> Path:
    """*root*'s config, loadable here: the suite pins ``ORCH_PROJECT_ROOT`` to ``tmp_path``, which outranks the yaml."""
    config = write_project_config(root, lib=lib)
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(config))
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(root))
    return config


def _main(root: Path, config: Path, observation_id: str) -> int:
    return culprit_scan.main([observation_id, '--project-root', str(root), '--config', str(config)])


@pytest.mark.large
class TestCommand:
    """``python -m orchestrator.merge_lane.culprit_scan <observation id>``: it scans and reports, and changes nothing."""

    def test_it_reports_each_tree_and_the_verdict(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    ) -> None:
        repo = init_scan_repo(tmp_path / 'repo', lib=True)
        root = repo.git('rev-parse', 'HEAD')
        tips = [
            repo.member_branch('m1', root, {'m1.txt': '1\n'}),
            repo.member_branch('m2', root, {
                'lib/tests/test_probe.py': "def test_t():\n    raise AssertionError('only lib breaks')\n",
            }),
            repo.member_branch('m3', root, {'m3.txt': '3\n'}),
        ]
        tree = _tested_tree(root, repo.build_batch(root, tips))
        config = _project_config(repo.path, monkeypatch, lib=True)
        observation_id = _observe(repo.path, tree, _red(T_EITHER_MODULE))
        _record_red_verify(repo.path, tree, 'lib')
        rows_before = _event_count(repo.path)

        assert _main(repo.path, config, observation_id) == 0

        out = capsys.readouterr().out
        blocks = _tree_blocks(out)
        assert list(blocks) == ['root', 'tip', 'r1', 'r2', 'r3'], out
        for name, block in blocks.items():
            assert re.fullmatch(rf'tree {name}: ok, \d+\.\d+s', block[0]), block[0]
        test_id = T_EITHER_MODULE.test_id
        assert blocks['root'][1:] == [f'{test_id}: pass']
        assert blocks['r2'][1] == f'{test_id}: fail, confirm fail'
        assert blocks['r1'][1:] == [f'{test_id}: pass']
        assert 'outcome: attributed' in out.splitlines()
        assert {'r1: cleared', f'r2: culprit for {test_id}', 'r3: cleared'} <= {line.strip() for line in out.splitlines()}
        assert _event_count(repo.path) == rows_before
        assert scan_worktrees(GitOps(make_config(repo.path).git, repo.path)) == ()


@pytest.mark.medium
class TestCommandRefusals:
    """What the command will not scan: exit 1 and a message naming the cause; nothing is run."""

    @staticmethod
    def _project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path]:
        root = tmp_path / 'project'
        root.mkdir()
        config = _project_config(root, monkeypatch)
        EventStore(runs_db(root), run_id='culprit-scan-test')
        return root, config

    @staticmethod
    def _tree(root_commit: str | None = 'a' * 40) -> tested_tree.TestedTree:
        return tested_tree.TestedTree(
            base_commit='b' * 40 if root_commit is None else root_commit,
            root_commit=root_commit,
            members=(TreeMember(request_id='r1', task_id='t1', merge_commit='c' * 40, tip='d' * 40, own=True),),
        )

    def test_an_unknown_observation(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    ) -> None:
        root, config = self._project(tmp_path, monkeypatch)

        assert _main(root, config, 'no-such-observation') == 1

        err = capsys.readouterr().err
        assert 'no-such-observation' in err
        assert 'a failed read' in err

    def test_a_passing_observation(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    ) -> None:
        root, config = self._project(tmp_path, monkeypatch)
        observation_id = _observe(root, self._tree(), VerdictFacts(Evidence.PASS, None, None, 600.0, 'workstation'))

        assert _main(root, config, observation_id) == 1

        assert 'its evidence is pass' in capsys.readouterr().err

    def test_a_red_with_a_blocker(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    ) -> None:
        root, config = self._project(tmp_path, monkeypatch)
        observation_id = _observe(root, self._tree(), _red(T, blocker=ScanBlocker.UNSCOPED_GATE))

        assert _main(root, config, observation_id) == 1

        assert 'unscoped_gate' in capsys.readouterr().err

    def test_a_tree_with_no_root(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    ) -> None:
        root, config = self._project(tmp_path, monkeypatch)
        observation_id = _observe(root, self._tree(root_commit=None), _red(T))

        assert _main(root, config, observation_id) == 1

        assert 'no root' in capsys.readouterr().err

    def test_a_config_of_another_tree(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    ) -> None:
        root, config = self._project(tmp_path, monkeypatch)
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(tmp_path))

        assert _main(root, config, 'any-observation') == 1

        assert 'is not the project root' in capsys.readouterr().err
