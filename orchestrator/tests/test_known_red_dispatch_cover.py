"""The known-red cover at dispatch, and the tail of a pass over a known red (task 12439).

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 and §6.13 (K2, K5), §7 rows 34 and 43.
In mode on, one cover per call goes to the local runner, the remote spec and the cross-check
trust anchor alike. A pass over a known red reaches ``on_result``, is cross-checked, seeds no
baseline and is never withheld. Driven on a real git merge worktree through
``merge_lane/post_merge_verify.py::run_post_merge_verify``, with the verify scripted by a
``FakeVerifier`` and the book built by ``_known_red_fakes.make_book``.
"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _git_fixtures import seed_repo
from _known_red_fakes import evidence, make_book
from _merge_lane_fakes import FakeRemoteRunner, FakeVerifier, VerifyScript, lane_scene_pins, passes
from _scene_git import commit, git
from shared.branch_names import QueuedBranch
from shared.merge_evidence import Check, CheckKind, VerdictFacts

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.known_red_wire import CoveredCheck, WireCover
from orchestrator.merge_known_red_config import KnownRedMode, MergeKnownRedConfig
from orchestrator.merge_lane.culprit_scan import CheckStatus, TreeRun
from orchestrator.merge_lane.known_red import ArmSource, KnownRedBook, MainRedRelease
from orchestrator.merge_lane.known_red_ancestry import GitAncestry
from orchestrator.merge_lane.known_red_arm import KnownRedHandles, LogControls
from orchestrator.merge_lane.post_merge_verify import (
    TRIVIAL_PASS_MAIN_RED_REASON_PREFIX,
    run_post_merge_verify,
)
from orchestrator.merge_lane.root_control import FileCheck
from orchestrator.merge_lane.tested_tree import TestedTree as BuiltTree
from orchestrator.merge_lane.tested_tree import TreeMember
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.merge_test_schedule.record import ScheduleTree
from orchestrator.narrow_gate_class import MergeGateResolution
from orchestrator.verify import VerifyResult, cached_main_baseline_failing_ids, seed_main_baseline
from orchestrator.verify_evidence import Leg, UnitOutcome, UnitTier, VerifyUnit, module_leg_name
from orchestrator.verify_runner import MergeVerifySpec

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

TASK_ID = 'kr-77'
FIX_TASK = '1001'
MODULE = 'pkg'
T_ID = 'tests/test_probe.py::test_t'
U_ID = 'tests/test_probe.py::test_u'
T_FILE = 'pkg/tests/test_probe.py'
T = FileCheck(Check(CheckKind.TEST, None, T_ID), T_FILE)
T_COVERED = CoveredCheck(module=MODULE, test_id=T_ID, file=T_FILE)
NEWER = '5' * 40


def _git_config() -> GitConfig:
    return GitConfig(
        main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees',
        push_after_advance=False,
    )


def _red(*test_ids: str) -> VerifyResult:
    """A complete test-failure red of module ``pkg`` on *test_ids*: what K4 lets a cover subtract from."""
    return VerifyResult(
        passed=False, test_output=''.join(f'FAILED {test_id}\n' for test_id in test_ids), lint_output='',
        type_output='', summary='red', category='test_failure',
        failing_test_ids=list(test_ids), failing_test_ids_by_module={MODULE: list(test_ids)},
        failing_leg_categories=['test_failure'], incomplete_causes=[],
        units=(VerifyUnit(module_leg_name(MODULE, Leg.TEST), UnitTier.MODULE, None, UnitOutcome.RAN_RED),),
    )


def _pass_over_t() -> VerifyResult:
    """A remote's pass over T: it subtracted T from a red that failed only T."""
    return VerifyResult(
        passed=True, test_output='', lint_output='', type_output='', summary='green over T',
        failing_test_ids=[], failing_test_ids_by_module={MODULE: []}, over_known_red=(T_COVERED,),
        units=(VerifyUnit(module_leg_name(MODULE, Leg.TEST), UnitTier.MODULE, None, UnitOutcome.RAN_RED),),
    )


def _narrow_pass() -> VerifyResult:
    return VerifyResult(
        passed=True, test_output='', lint_output='', type_output='', summary='docs gate green',
        narrow_gate=MergeGateResolution.DOCS,
    )


class _RecordingRemote(FakeRemoteRunner):
    """A remote verify host that answers *result*, recording each spec it is sent."""

    def __init__(self, result: VerifyResult) -> None:
        super().__init__('laptop')
        self.result = result
        self.specs: list[MergeVerifySpec] = []

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> VerifyResult:
        self.calls.append(merge_sha)
        self.specs.append(spec)
        return self.result


async def _passing_control(
    git_ops: Any, config: Any, module_configs: Any, sha: str, checks: Any, *, budget_secs: float,
) -> TreeRun:
    """A root control in which every check passed: main does not fail them."""
    statuses = {check.run_check: CheckStatus.PASS for check in checks}
    return TreeRun(tree='root', statuses=statuses, confirm={}, failure=None, secs=1.0, problem=None)


class _Scene:
    """A real repo with one task branch merged into a fresh merge worktree, and a book in mode on."""

    def __init__(self, git_ops: GitOps, req: MergeRequest, merge_wt: Path, merge_sha: str, book: KnownRedBook) -> None:
        self.git_ops = git_ops
        self.req = req
        self.merge_wt = merge_wt
        self.merge_sha = merge_sha
        self.book = book
        self.results: list[VerifyResult] = []
        self.halts: list[str] = []
        self.tasks: set[asyncio.Task[Any]] = set()

    @property
    def root(self) -> str:
        """The tested tree's root: the main commit the merge was built on."""
        return git(self.git_ops.project_root, 'rev-parse', 'main')

    def handles(self) -> KnownRedHandles:
        return KnownRedHandles(self.book, LogControls(self.tasks, run=_passing_control))

    async def close(self) -> None:
        """Await every control the red path started."""
        await asyncio.gather(*self.tasks, return_exceptions=True)

    def tree(self, *, built_on_task: str | None = None) -> ScheduleTree:
        own = TreeMember(request_id=f'req-{TASK_ID}', task_id=TASK_ID, merge_commit=self.merge_sha, tip=None, own=True)
        built_on = () if built_on_task is None else (
            TreeMember(
                request_id=f'req-{built_on_task}', task_id=built_on_task, merge_commit=self.root, tip=None, own=False,
            ),
        )
        return ScheduleTree(
            tree=BuiltTree(base_commit=self.root, root_commit=self.root, members=(*built_on, own)),
            in_flight_below=0,
        )

    async def verify(self, verifier: FakeVerifier, **options: Any) -> MergeOutcome | MainRedRelease | None:
        kwargs: dict[str, Any] = {
            'timeouts': {}, 'enospc_retries': {}, 'max_timeouts': 3, 'max_enospc': 1,
            'on_result': self.results.append, 'halt_hook': self.halts.append,
            'known_red': self.handles(), 'schedule_tree': self.tree(),
        }
        kwargs.update(options)
        return await run_post_merge_verify(
            self.git_ops, self.req, self.merge_wt, merge_sha=self.merge_sha, verifier=verifier, **kwargs,
        )


async def _scene(tmp_path: Path, mode: KnownRedMode, *, first_red: str | None = None) -> _Scene:
    repo = seed_repo(tmp_path / 'repo')
    config = OrchestratorConfig(
        project_root=repo, git=_git_config(), escalate_preexisting_main_break=False,
        verify_cross_check_remote_green=True,
        **{**lane_scene_pins(), 'merge_known_red': MergeKnownRedConfig(mode=mode)},
    )
    git_ops = GitOps(_git_config(), repo)
    worktree = (await git_ops.create_worktree(TASK_ID)).path
    (worktree / 'feature.txt').write_text('feature\n')
    await git_ops.commit(worktree, 'Add feature')
    merged = await git_ops.merge_to_main(worktree, f'task/{TASK_ID}')
    assert merged.success and merged.merge_worktree is not None and merged.merge_commit is not None, merged
    req = MergeRequest(
        task_id=TASK_ID, branch=QueuedBranch.parse(f'task/{TASK_ID}', config.git.branch_prefix),
        worktree=worktree, pre_rebased=False, task_files=None, module_configs=[], config=config,
        result=asyncio.get_running_loop().create_future(),
    )
    book_scene = await make_book(tmp_path / 'book', mode=mode.value)
    root = git(repo, 'rev-parse', 'main')
    sha = root if first_red is None else first_red
    await book_scene.book.arm(
        [T], first_red_sha=sha, source=ArmSource.ROOT_CONTROL, evidence=evidence([T], sha), fix_task_id=FIX_TASK,
    )
    if first_red is not None:
        book_scene.ancestry.known[(first_red, root)] = False
    return _Scene(git_ops, req, merged.merge_worktree, merged.merge_commit, book_scene.book)


SceneFactory = Callable[..., Awaitable[_Scene]]


@pytest_asyncio.fixture
async def scenes(tmp_path: Path) -> AsyncIterator[SceneFactory]:
    built: list[_Scene] = []

    async def build(mode: KnownRedMode = KnownRedMode.ON, *, first_red: str | None = None) -> _Scene:
        scene = await _scene(tmp_path / f'scene-{len(built)}', mode, first_red=first_red)
        built.append(scene)
        return scene

    yield build
    for scene in built:
        await scene.close()


@pytest_asyncio.fixture
async def on(scenes: SceneFactory) -> _Scene:
    return await scenes()


class TestTheCoverAtDispatch:
    async def test_the_local_runner_passes_over_the_covered_check(self, on: _Scene) -> None:
        outcome = await on.verify(FakeVerifier(VerifyScript(result=_red(T_ID))))

        assert outcome is None
        [result] = on.results
        assert result.over_known_red == (T_COVERED,)

    async def test_the_remote_spec_carries_the_cover(self, on: _Scene) -> None:
        remote = _RecordingRemote(passes().result)

        await on.verify(FakeVerifier(passes()), runner=remote)

        [spec] = remote.specs
        assert spec.known_red == WireCover(on.root, (T_COVERED,))

    async def test_the_trust_anchor_subtracts_the_same_cover(self, on: _Scene) -> None:
        anchor = FakeVerifier(VerifyScript(result=_red(T_ID)))

        outcome = await on.verify(anchor, runner=_RecordingRemote(_pass_over_t()))

        assert outcome is None
        assert anchor.verified == [TASK_ID], 'the remote pass over T was not cross-checked'
        assert on.halts == []

    async def test_a_covered_remote_verdict_names_the_remote(self, on: _Scene) -> None:
        verdicts: list[tuple[VerdictFacts, VerifyResult]] = []

        await on.verify(
            FakeVerifier(passes()), runner=_RecordingRemote(passes().result),
            verdict_sink=lambda facts, result: verdicts.append((facts, result)),
        )

        [(facts, result)] = verdicts
        assert result.known_red_cover is not None
        assert facts.host == 'laptop'

    async def test_k2_a_tree_holding_the_owner_is_not_covered(self, on: _Scene) -> None:
        remote = _RecordingRemote(passes().result)

        await on.verify(FakeVerifier(passes()), runner=remote, schedule_tree=on.tree(built_on_task=FIX_TASK))

        [spec] = remote.specs
        assert spec.known_red == WireCover(on.root, ())

    async def test_k2_a_red_on_the_owners_check_stays_red(self, on: _Scene) -> None:
        outcome = await on.verify(
            FakeVerifier(VerifyScript(result=_red(T_ID))), schedule_tree=on.tree(built_on_task=FIX_TASK),
        )

        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'

    async def test_scenario_34_a_root_older_than_the_first_red_is_not_covered(self, scenes: SceneFactory) -> None:
        scene = await scenes(first_red=NEWER)

        outcome = await scene.verify(FakeVerifier(VerifyScript(result=_red(T_ID))))

        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'

    @pytest.mark.parametrize('case', ['off', 'log', 'no_handles', 'no_tree'])
    async def test_no_cover_outside_mode_on_or_without_a_root(self, scenes: SceneFactory, case: str) -> None:
        mode = {'off': KnownRedMode.OFF, 'log': KnownRedMode.LOG}.get(case, KnownRedMode.ON)
        scene = await scenes(mode)
        remote = _RecordingRemote(passes().result)
        options: dict[str, Any] = {
            'no_handles': {'known_red': None}, 'no_tree': {'schedule_tree': None},
        }.get(case, {})

        await scene.verify(FakeVerifier(passes()), runner=remote, **options)

        [spec] = remote.specs
        assert spec.known_red is None


class TestGitAncestry:
    async def test_prefetch_answers_from_git(self, tmp_path: Path) -> None:
        repo = seed_repo(tmp_path / 'repo')
        a = git(repo, 'rev-parse', 'main')
        b = commit(repo, 'next', {'b.txt': 'b\n'})
        ancestry = GitAncestry(GitOps(_git_config(), repo).is_ancestor_checked)

        await ancestry.prefetch([(a, b), (b, a), (a, 'f' * 40)])

        assert ancestry(a, b) is True
        assert ancestry(b, a) is False
        assert ancestry(a, 'f' * 40) is None
        assert ancestry(a, a) is True

    async def test_a_pair_is_asked_once(self) -> None:
        asked: list[tuple[str, str]] = []

        async def ask(ancestor: str, descendant: str) -> bool | None:
            asked.append((ancestor, descendant))
            return True

        ancestry = GitAncestry(ask)
        await ancestry.prefetch([('a', 'b'), ('a', 'b')])
        await ancestry.prefetch([('a', 'b')])

        assert asked == [('a', 'b')]


class TestThePassTail:
    async def test_a_remote_pass_over_t_reaches_on_result(self, on: _Scene) -> None:
        await on.verify(FakeVerifier(VerifyScript(result=_red(T_ID))), runner=_RecordingRemote(_pass_over_t()))

        assert [result.over_known_red for result in on.results] == [(T_COVERED,)]

    async def test_k5_a_pass_over_t_seeds_no_baseline(self, on: _Scene) -> None:
        assert await on.verify(FakeVerifier(VerifyScript(result=_red(T_ID)))) is None

        assert cached_main_baseline_failing_ids(on.merge_sha) is None

    async def test_a_pass_over_t_is_never_withheld_by_a_known_red_main(self, on: _Scene) -> None:
        seed_main_baseline(await on.git_ops.get_main_sha(), frozenset({f'{MODULE}/{T_ID}'}))

        assert await on.verify(FakeVerifier(VerifyScript(result=_red(T_ID)))) is None

    async def test_scenario_43_a_narrow_pass_over_a_red_the_book_owns_is_not_withheld(self, on: _Scene) -> None:
        seed_main_baseline(await on.git_ops.get_main_sha(), frozenset({f'{MODULE}/{T_ID}'}))

        assert await on.verify(FakeVerifier(VerifyScript(result=_narrow_pass()))) is None

    async def test_scenario_43_in_mode_log_a_narrow_pass_over_a_red_the_book_owns_is_withheld(
        self, scenes: SceneFactory,
    ) -> None:
        log = await scenes(KnownRedMode.LOG)
        seed_main_baseline(await log.git_ops.get_main_sha(), frozenset({f'{MODULE}/{T_ID}'}))

        outcome = await log.verify(FakeVerifier(VerifyScript(result=_narrow_pass())))

        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'
        assert outcome.reason.startswith(TRIVIAL_PASS_MAIN_RED_REASON_PREFIX), outcome.reason

    async def test_scenario_43_a_narrow_pass_over_a_red_the_book_does_not_own_is_withheld(self, on: _Scene) -> None:
        unowned = f'{MODULE}/{U_ID}'
        seed_main_baseline(await on.git_ops.get_main_sha(), frozenset({f'{MODULE}/{T_ID}', unowned}))

        outcome = await on.verify(FakeVerifier(VerifyScript(result=_narrow_pass())))

        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'
        assert outcome.reason.startswith(TRIVIAL_PASS_MAIN_RED_REASON_PREFIX), outcome.reason
        assert unowned in outcome.reason
        assert f'{MODULE}/{T_ID}' not in outcome.reason
