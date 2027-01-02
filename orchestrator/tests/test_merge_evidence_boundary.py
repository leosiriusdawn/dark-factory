"""plans/merge-pool-batches-prd.md section 7, rows 1-49, against the real lane modules (task 11057).

Each row here runs through the lane's public seam: a running ``MergeLane`` over
a real tmp repo (``_batch_state_scene.py``, ``_scan_scene.py``), verdicts keyed
on the verified tree's files and a ``TreeScanRunner`` answering each scanned
tree, observed through request futures, ``snapshot()``, ``lane.batch_state``
and the events db. A row already proven at that seam by another module, or at
the function or engine seam the row itself names, is cited in ``ROWS`` by the
node ids of the tests that prove it.
"""
from __future__ import annotations

import ast
import asyncio
import dataclasses
import sqlite3
import uuid
from collections.abc import Callable, Mapping
from contextlib import closing
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from _batch_state_scene import (
    HoldingTreeVerifier,
    Running,
    batch_rows,
    chain_items,
    deep_scene,
    first_verdict,
    observation_ids,
    task_request,
    tree_tips,
)
from _merge_intake_fixtures import INTAKE_GIT
from _merge_lane_fakes import (
    RecordingEscalations,
    RestartScene,
    ScanAnswer,
    TreeAnswer,
    TreeKeyedRemote,
    TreeKeyedVerifier,
    TreeScanRunner,
    TreeVerdict,
    healthy_verify_clock,
    make_lane,
    no_tree,
    passes,
    pinned_batch_size,
    running_lane,
    times_out,
    worktree_tree,
)
from _scan_scene import (
    T,
    answers_by_tree,
    event_rows,
    fails_where,
    holding,
    holding_all,
    observations,
    red_leg_on,
    red_of,
    red_result,
    scan_on,
    scan_rows,
    scan_runner,
    scanning,
    stacked,
    submit_together,
    verifies,
)
from _scripts_loader import load_script
from shared.merge_evidence import Check, CheckKind
from shared.task_metadata import RetryLedger

from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane import MergeRequest
from orchestrator.merge_lane.batch_state import ESCALATION_TASK_ID
from orchestrator.merge_lane.culprit_scan import CheckStatus, FailureEvidence, TreeProblem, TreeRun
from orchestrator.merge_lane.queue_store import MergeQueueStore
from orchestrator.merge_lane.types import DiskGuardOutcome, MergeBlockCategory
from orchestrator.merge_verify_facts import BaseRelation
from orchestrator.verify import VerifyResult
from orchestrator.verify_evidence import Leg, UnitOutcome, UnitTier, VerifyUnit, module_leg_name
from orchestrator.verify_runner import UNSCOPED_TYPECHECK_FAILED_CATEGORY
from orchestrator.workflow import evaluate_merge_thrash

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_BATCH = ('S', 'B1', 'B2', 'B3')
U = 'tests/test_u.py::test_u'
_T = Check(CheckKind.TEST, None, T)
_U = Check(CheckKind.TEST, None, U)
FAIL, PASS, ABSENT, ERROR = CheckStatus.FAIL, CheckStatus.PASS, CheckStatus.ABSENT, CheckStatus.ERROR


def _says(statuses: Mapping[Check, CheckStatus], confirm: Mapping[Check, CheckStatus] | None = None,
          problem: TreeProblem | None = None) -> TreeAnswer:
    return TreeAnswer(statuses=statuses, confirm=confirm, problem=problem)


async def _requests(scene: RestartScene, *names: str, **fields: Any) -> dict[str, MergeRequest]:
    return {name: await task_request(scene, name, **fields) for name in names}


def _ids(reqs: Mapping[str, MergeRequest]) -> dict[str, str]:
    return {name: request.request_id for name, request in reqs.items()}


def _alone_reasons(run: Running, reqs: Mapping[str, MergeRequest]) -> dict[str, Any]:
    return {name: run.lane.batch_state.alone_reason(request.request_id) for name, request in reqs.items()}


def _landed_kinds(scene: RestartScene, reqs: Mapping[str, MergeRequest]) -> dict[str, str]:
    by_id = {row['request_id']: row['kind'] for row in batch_rows(scene, 'landed')}
    return {name: by_id[request.request_id] for name, request in reqs.items() if request.request_id in by_id}


class ObservingRemote(TreeKeyedRemote):
    """A remote host recording what ``observe`` reads at each verify, as ``TreeKeyedVerifier`` does locally."""

    def __init__(
        self, name: str, repo: Path, *, verdict: TreeVerdict, observe: Callable[[], object] = lambda: None,
    ) -> None:
        super().__init__(
            name, repo, verdict=verdict, hold=no_tree, release=asyncio.Event(), entered=asyncio.Event(),
        )
        self.observe = observe
        self.observed: list[object] = []

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> VerifyResult:
        self.observed.append(self.observe())
        return await super().run_merge_verify(merge_sha, spec)


class ProbeSeeingGitOps(GitOps):
    """The real GitOps, except that a deferred main-health probe's read of main's sha is recorded and
    refused, as a probe that cannot read main stops there."""

    def __init__(self, config: Any, project_root: Path) -> None:
        super().__init__(config, project_root)
        self.probed: list[str] = []

    async def get_main_sha(self, *args: Any, **kwargs: Any) -> str:
        task = asyncio.current_task()
        name = '' if task is None else task.get_name()
        if name.startswith('main-health-probe-'):
            self.probed.append(name.removeprefix('main-health-probe-'))
            raise RuntimeError('the probe stops at its read of main')
        return await super().get_main_sha(*args, **kwargs)


async def _git(repo: Path, *args: str) -> str:
    proc = await asyncio.create_subprocess_exec(
        'git', *args, cwd=repo, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    out, err = await proc.communicate()
    assert proc.returncode == 0, f'git {args}: {err.decode()}'
    return out.decode().strip()


class MainMovesOnceGitOps(GitOps):
    """The real GitOps, except that one direct commit lands on main as the dispatch reads main's tip,
    as a concurrent direct-to-main commit lands mid-dispatch.

    After the first merge is built the lane reads main twice: its freshness check
    (a move seen there re-merges the item) and then the dispatch's own read, which
    resolves the tree. The commit lands inside the second of those reads. The row
    asserts the dispatch saw main moved, so a change in how often the lane reads
    main fails the row instead of turning it into case 2.
    """

    def __init__(self, config: Any, project_root: Path) -> None:
        super().__init__(config, project_root)
        self.main = config.main_branch
        self.reads_to_go: int | None = None
        self.moved_from: str | None = None
        self.moved_to: str | None = None

    async def merge_to_main(self, worktree: Path, branch: str, base_sha: str | None = None) -> Any:
        if self.moved_to is None and self.reads_to_go is None:
            self.reads_to_go = 2
        return await super().merge_to_main(worktree, branch, base_sha)

    async def get_main_sha(self, *args: Any, **kwargs: Any) -> str:
        if self.reads_to_go is not None and self.moved_to is None:
            self.reads_to_go -= 1
            if self.reads_to_go == 0:
                await self.land_a_direct_commit()
        return await super().get_main_sha(*args, **kwargs)

    async def land_a_direct_commit(self) -> None:
        repo = self.project_root
        self.moved_from = await _git(repo, 'rev-parse', self.main)
        self.moved_to = await _git(
            repo, 'commit-tree', f'{self.moved_from}^{{tree}}', '-p', self.moved_from, '-m', 'A direct commit',
        )
        await _git(repo, 'update-ref', f'refs/heads/{self.main}', self.moved_to, self.moved_from)


class LowDiskOnceVerifier(TreeKeyedVerifier):
    """A ``TreeKeyedVerifier`` whose first pre-verify disk guard finds too little free space."""

    def __init__(self, verdict: TreeVerdict) -> None:
        super().__init__(verdict)
        self.guarded = 0

    async def ensure_disk_space(self, *args: Any, **kwargs: Any) -> DiskGuardOutcome:
        self.guarded += 1
        if self.guarded == 1:
            return DiskGuardOutcome(reason='merge verify skipped: free disk below the floor')
        return await super().ensure_disk_space(*args, **kwargs)


def _probing(scene: RestartScene) -> RestartScene:
    """*scene* with the main-health probe on and its spawn seen by ``ProbeSeeingGitOps``."""
    config = scene.config.model_copy(update={'escalate_preexisting_main_break': True})
    return dataclasses.replace(scene, config=config, git_ops=ProbeSeeingGitOps(INTAKE_GIT, config.project_root))


@dataclasses.dataclass(frozen=True)
class ScanRow:
    """One section 7 row of a red batch S, B1, B2, B3 on main, scanned through the lane.

    ``answers`` gives each scanned tree's answer by control name or member task
    name (every other tree passes); ``red`` makes each test's verdicts. The
    expectations name members by task: ``blocked`` (convicted, with the check
    named in its reason), ``cleared`` and ``new`` (landing with that kind),
    ``alone`` (every one verifying alone in the batch's red set).
    """

    answers: Mapping[str, TreeAnswer]
    red: Callable[[], TreeVerdict]
    blocked: Mapping[str, str] = dataclasses.field(default_factory=dict)
    cleared: tuple[str, ...] = ()
    new: tuple[str, ...] = ()
    alone: tuple[str, ...] = ()
    trees: tuple[str, ...] | None = None
    probe: bool = False
    remote: bool = False


def _red(*names: str) -> Callable[[], TreeVerdict]:
    """Red on T wherever a tree holds one of *names*' files."""
    return lambda: red_of(T, where=holding(*names))


def _first_red(*test_ids: str) -> Callable[[], TreeVerdict]:
    """Red on *test_ids* for the batch's own verify only: the red its members make together."""
    return lambda: first_verdict(red_result(*test_ids), lambda files: passes().result)

_SCAN_ROWS = [
    pytest.param(ScanRow(
        answers={'tip': _says({_T: FAIL}), 'B2': _says({_T: FAIL}), 'B3': _says({_T: FAIL})},
        red=_red('B2', 'B3'), blocked={'B2': T, 'B3': T}, cleared=('S', 'B1'),
    ), id='row6_two_culprits_one_test'),
    pytest.param(ScanRow(
        answers={
            'tip': _says({_T: FAIL}), 'B2': _says({_T: FAIL}), 'B1': _says({_T: FAIL}, confirm={_T: PASS}),
        },
        red=_red('B2'), blocked={'B2': T}, cleared=('S', 'B3'), new=('B1',),
    ), id='row7_a_flaky_failure_beside_a_culprit'),
    pytest.param(ScanRow(
        answers={'tip': _says({_T: FAIL}), 'B1': _says({_T: FAIL}, confirm={_T: PASS})},
        red=_first_red(T), alone=_BATCH,
    ), id='row8_a_flaky_failure_and_no_culprit'),
    pytest.param(ScanRow(
        answers={
            'root': _says({_T: ABSENT}), 'tip': _says({_T: FAIL}), 'B2': _says({_T: FAIL}),
            'S': _says({_T: ABSENT}), 'B1': _says({_T: ABSENT}), 'B3': _says({_T: ABSENT}),
        },
        red=_red('B2'), blocked={'B2': T}, cleared=('S', 'B1', 'B3'),
    ), id='row9_a_test_the_culprit_brought'),
    pytest.param(ScanRow(
        answers={'root': _says({_T: ERROR}), 'tip': _says({_T: FAIL}), 'B2': _says({_T: FAIL})},
        red=_first_red(T), alone=_BATCH,
    ), id='row10_a_test_that_cannot_run_on_the_root'),
    pytest.param(ScanRow(
        answers={'root': _says({_T: FAIL}), 'tip': _says({_T: FAIL})},
        red=_first_red(T),
        new=_BATCH, probe=True,
    ), id='row13_main_is_red'),
    pytest.param(ScanRow(
        answers={'tip': _says({_T: PASS})}, red=_first_red(T), alone=_BATCH, trees=('root', 'tip'), remote=True,
    ), id='row16_nothing_reproduces'),
    pytest.param(ScanRow(
        answers={'tip': _says({_T: FAIL})}, red=_first_red(T), alone=_BATCH,
    ), id='row17_fails_only_together'),
    pytest.param(ScanRow(
        answers={'tip': _says({_T: FAIL}), 'B2': _says({_T: FAIL})},
        red=lambda: red_of(T, where=holding('B2'), global_unit=True), blocked={'B2': T}, new=('S', 'B1', 'B3'),
    ), id='row18_an_owner_with_no_module'),
    pytest.param(ScanRow(
        answers={'tip': _says({_T: ERROR, _U: FAIL}), 'B2': _says({_U: FAIL})},
        red=_first_red(T, U), blocked={'B2': U}, alone=('S', 'B1', 'B3'),
    ), id='row19_an_id_nobody_can_map'),
    pytest.param(ScanRow(
        answers={'tip': _says({_T: FAIL}), 'B2': _says({_T: FAIL}), 'B3': _says({}, problem=TreeProblem.MERGE_FAILED)},
        red=_red('B2'), blocked={'B2': T}, cleared=('S', 'B1'), new=('B3',),
    ), id='row24_a_member_that_will_not_merge_alone'),
]


class TestUnstackedScanVerdicts:
    """Rows 6-10, 13, 16-19 and 24: a red batch on main, scanned; each member ends as the row says."""

    @pytest.mark.parametrize('row', _SCAN_ROWS)
    async def test_each_member_ends_as_the_row_says(self, tmp_path: Path, row: ScanRow) -> None:
        scene = deep_scene(tmp_path)
        if row.probe:
            scene = _probing(scene)
        reqs = await _requests(scene, *_BATCH)
        ids = _ids(reqs)
        runner = TreeScanRunner(answers_by_tree(row.answers, ids), repo=scene.config.project_root)
        red = row.red()
        verifier = TreeKeyedVerifier(red)
        remotes = [ObservingRemote('laptop', scene.config.project_root, verdict=red)] if row.remote else []
        async with scanning(scene, verifier, runner, remote_runners=remotes) as run:
            verifier.observe = lambda: _alone_reasons(run, reqs)
            for remote in remotes:
                remote.observe = verifier.observe
            run.put(*reqs.values())
            outcomes = {name: await run.run.outcome(request) for name, request in reqs.items()}

        assert {name: out.status for name, out in outcomes.items()} == {
            name: 'blocked' if name in row.blocked else 'done' for name in _BATCH
        }
        observed_at_verifies = (
            remotes[0].observed if remotes else [observed for _owner, _files, observed in verifier.calls]
        )
        later_trees = [files for _owner, files, _observed in verifier.calls[1:]]
        for name, check in row.blocked.items():
            assert outcomes[name].block_category is MergeBlockCategory.POST_MERGE_VERIFY, name
            assert f'{ids[name]} failed {check}' in outcomes[name].reason, name
            assert chain_items(scene, name) == [], name
            assert not any(f'{name}.txt' in files for files in later_trees), name
        landed = _landed_kinds(scene, reqs)
        assert {name: landed.get(name) for name in (*row.cleared, *row.new)} == {
            **dict.fromkeys(row.cleared, 'cleared'), **dict.fromkeys(row.new, 'new'),
        }
        red_set = observation_ids(scene, 'S')[0]
        for name in row.alone:
            assert chain_items(scene, name)[-1:] == [1], name
            assert name == 'S' or chain_items(scene, name) == [1], name
        alone_at_verify = [observed for observed in observed_at_verifies[1:] if isinstance(observed, dict)]
        for name in row.alone:
            reasons = [observed[name] for observed in alone_at_verify if observed[name] is not None]
            assert reasons, f'{name} was never alone at a verify'
            assert {(alone.reason.value, alone.red_set) for alone in reasons} == {('scan_fallback', red_set)}, name
        (scan,) = scan_rows(scene)
        assert scan['outcome'] == 'applied'
        assert scan['probe'] is row.probe
        if row.trees is not None:
            assert [tree['tree'] for tree in scan['trees']] == list(row.trees)
        if row.probe:
            assert isinstance(scene.git_ops, ProbeSeeingGitOps)
            assert scene.git_ops.probed == ['S']


class TestRow25:
    """Row 25: the lane hands a scan of 8 its scan_concurrency, and the control trees run before any member."""

    async def test_a_batch_of_eight_is_scanned_at_the_configured_concurrency(self, tmp_path: Path) -> None:
        names = tuple(f'M{i}' for i in range(8))
        settings = scan_on(8).model_copy(update={'scan_concurrency': 4})
        scene = deep_scene(tmp_path, chain_cap=8)
        reqs = await _requests(scene, *names)
        ids = _ids(reqs)
        runner = TreeScanRunner(
            answers_by_tree({'tip': _says({_T: FAIL}), 'M5': _says({_T: FAIL})}, ids), repo=scene.config.project_root,
        )
        async with scanning(scene, TreeKeyedVerifier(_red('M5')()), runner, merge_evidence=settings) as run:
            run.put(*reqs.values())
            statuses = {name: (await run.run.outcome(request)).status for name, request in reqs.items()}

        assert statuses == {name: 'blocked' if name == 'M5' else 'done' for name in names}
        assert [concurrency for _scan, _budget, concurrency in runner.runs] == [settings.scan_concurrency]
        (scan,) = scan_rows(scene)
        assert [tree['tree'] for tree in scan['trees']] == ['root', 'tip', *(ids[name] for name in names)]


class TestRow43:
    """Row 43: a hand-submitted culprit is blocked like any other, and a hand-submitted batch's culprit too."""

    @pytest.mark.parametrize('culprit_by_hand', [True, False], ids=['culprit_by_hand', 'others_by_hand'])
    async def test_the_culprit_is_blocked_however_it_was_submitted(
        self, tmp_path: Path, culprit_by_hand: bool,
    ) -> None:
        scene = deep_scene(tmp_path)
        reqs = {
            name: await task_request(scene, name, awaited_by_workflow=(name == 'B2') != culprit_by_hand)
            for name in _BATCH
        }
        runner = TreeScanRunner(
            answers_by_tree({'tip': _says({_T: FAIL}), 'B2': _says({_T: FAIL})}, _ids(reqs)),
            repo=scene.config.project_root,
        )
        async with scanning(scene, TreeKeyedVerifier(_red('B2')()), runner) as run:
            run.put(*reqs.values())
            outcomes = {name: await run.run.outcome(request) for name, request in reqs.items()}

        assert reqs['B2'].awaited_by_workflow is not culprit_by_hand
        assert {name: out.status for name, out in outcomes.items()} == {
            'S': 'done', 'B1': 'done', 'B2': 'blocked', 'B3': 'done',
        }
        assert outcomes['B2'].block_category is MergeBlockCategory.POST_MERGE_VERIFY
        assert chain_items(scene, 'B2') == []
        landed = _landed_kinds(scene, reqs)
        assert {name: landed[name] for name in ('S', 'B1', 'B3')} == dict.fromkeys(('S', 'B1', 'B3'), 'cleared')


_HEAD, _STACKED = ('A1', 'A2'), ('B1', 'B2')


def _per_scan(runner: TreeScanRunner, *answers: ScanAnswer) -> None:
    """*runner* answers its n-th scan with the n-th of *answers*."""
    runner.answer = lambda tree, files, checks: answers[len(runner.runs) - 1](tree, files, checks)


def _scan_count(scene: RestartScene) -> Callable[[], int]:
    return lambda: len(scan_rows(scene))


class TestStackedScans:
    """Rows 11, 12, 14 and 15: a red batch B1, B2 built on the unlanded head A1, A2, scanned with a base."""

    async def test_row11_the_work_ahead_fails_and_every_member_is_released(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path, chain_cap=2)
        reqs = await _requests(scene, *_HEAD, *_STACKED)
        verifier = TreeKeyedVerifier(_first_red(T)())
        runner = TreeScanRunner(fails_where('A2'), repo=scene.config.project_root)
        async with stacked(
            scene, [reqs[n] for n in _HEAD], [reqs[n] for n in _STACKED], verifier, runner,
            head_verdict=lambda files: passes().result,
        ) as ahead:
            await ahead.run.run.until(lambda: _scan_count(scene)() == 1, label='the stacked scan applied')
            ahead.release_head.set()
            statuses = {name: (await ahead.run.run.outcome(request)).status for name, request in reqs.items()}

        assert statuses == dict.fromkeys(reqs, 'done')
        (scan,) = scan_rows(scene)
        assert (scan['outcome'], scan['verdict']['outcome'], scan['probe']) == ('applied', 'control_failed', False)
        assert [tree['tree'] for tree in scan['trees']] == ['root', 'base', 'tip']
        assert batch_rows(scene, 'cleared') == [] and batch_rows(scene, 'blocked') == []
        assert {name: kind for name, kind in _landed_kinds(scene, reqs).items() if name in _STACKED} == {
            'B1': 'new', 'B2': 'new',
        }

    async def test_row12_a_request_released_twice_verifies_alone(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path, chain_cap=2)
        reqs = await _requests(scene, *_HEAD, *_STACKED)
        ids = _ids(reqs)
        verifier = TreeKeyedVerifier(_red('B2')())
        runner = TreeScanRunner(fails_where('A2'), repo=scene.config.project_root)
        _per_scan(runner, fails_where('A2'), answers_by_tree({
            'tip': _says({_T: FAIL}), 'B2': _says({_T: FAIL}), 'B1': _says({}, problem=TreeProblem.MERGE_FAILED),
        }, ids))
        async with stacked(
            scene, [reqs[n] for n in _HEAD], [reqs[n] for n in _STACKED], verifier, runner,
            head_verdict=lambda files: passes().result,
        ) as ahead:
            await ahead.run.run.until(lambda: _scan_count(scene)() == 2, label='the second scan applied')
            b1_alone = ahead.run.lane.batch_state.alone_reason(ids['B1'])
            ahead.release_head.set()
            statuses = {name: (await ahead.run.run.outcome(request)).status for name, request in reqs.items()}

        assert statuses == {'A1': 'done', 'A2': 'done', 'B1': 'done', 'B2': 'blocked'}
        assert [row['verdict']['outcome'] for row in scan_rows(scene)] == ['control_failed', 'attributed']
        assert b1_alone is not None
        assert (b1_alone.reason.value, b1_alone.red_set) == ('released_twice', None)
        assert chain_items(scene, 'B1')[-1] == 1

    async def test_row14_part_of_the_failure_is_the_bases(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path, chain_cap=2)
        reqs = await _requests(scene, *_HEAD, *_STACKED)
        ids = _ids(reqs)
        verifier = TreeKeyedVerifier(_first_red(T, U)())
        runner = TreeScanRunner(answers_by_tree({
            'base': _says({_T: FAIL}), 'tip': _says({_T: FAIL, _U: FAIL}), 'B2': _says({_U: FAIL}),
        }, ids), repo=scene.config.project_root)
        async with stacked(
            scene, [reqs[n] for n in _HEAD], [reqs[n] for n in _STACKED], verifier, runner,
            head_verdict=lambda files: passes().result,
        ) as ahead:
            await ahead.run.run.until(lambda: _scan_count(scene)() == 1, label='the stacked scan applied')
            ahead.release_head.set()
            outcomes = {name: await ahead.run.run.outcome(request) for name, request in reqs.items()}

        assert {name: out.status for name, out in outcomes.items()} == {
            'A1': 'done', 'A2': 'done', 'B1': 'done', 'B2': 'blocked',
        }
        assert f'{ids["B2"]} failed {U}' in outcomes['B2'].reason
        assert batch_rows(scene, 'cleared') == []
        assert _landed_kinds(scene, reqs)['B1'] == 'new'

    async def test_row15_a_stacked_culprit_is_blocked_from_the_root_plus_itself(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path, chain_cap=2)
        reqs = await _requests(scene, *_HEAD, *_STACKED)
        ids = _ids(reqs)
        seen: dict[str, frozenset[str] | None] = {}
        first = answers_by_tree({'tip': _says({_T: FAIL}), 'B2': _says({_T: FAIL})}, ids)

        def stacked_scan(tree: str, files: frozenset[str] | None, checks: tuple[Check, ...]) -> TreeAnswer:
            seen[tree] = files
            return first(tree, files, checks)
        runner = TreeScanRunner(stacked_scan, repo=scene.config.project_root)
        _per_scan(runner, stacked_scan, fails_where('A2'))
        verifier = TreeKeyedVerifier(_red('A2', 'B2')())
        async with stacked(
            scene, [reqs[n] for n in _HEAD], [reqs[n] for n in _STACKED], verifier, runner,
            head_verdict=_red('A2')(),
        ) as ahead:
            await ahead.run.run.until(lambda: _scan_count(scene)() == 1, label='the stacked scan applied')
            ahead.release_head.set()
            outcomes = {name: await ahead.run.run.outcome(request) for name, request in reqs.items()}

        assert {name: out.status for name, out in outcomes.items()} == {
            'A1': 'done', 'A2': 'blocked', 'B1': 'done', 'B2': 'blocked',
        }
        assert outcomes['B2'].block_category is MergeBlockCategory.POST_MERGE_VERIFY
        assert f'{ids["B2"]} failed {T}' in outcomes['B2'].reason
        assert chain_items(scene, 'B2') == []
        root = seen['root']
        assert root is not None
        assert seen[ids['B2']] == root | {'B2.txt'}
        assert [row['verdict']['outcome'] for row in scan_rows(scene)] == ['attributed', 'attributed']


def _green(files: frozenset[str]) -> VerifyResult:
    return passes().result


def _red_for_verifies(count: int, red: VerifyResult) -> TreeVerdict:
    """*red* for the first *count* verifies, green for every later one."""
    seen: list[frozenset[str]] = []

    def verdict(files: frozenset[str]) -> VerifyResult:
        seen.append(files)
        return red if len(seen) <= count else passes().result
    return verdict


def _on_verify(n: int, result: VerifyResult) -> TreeVerdict:
    """*result* for the *n*-th verify, green for every other one."""
    seen: list[frozenset[str]] = []

    def verdict(files: frozenset[str]) -> VerifyResult:
        seen.append(files)
        return result if len(seen) == n else passes().result
    return verdict


def _seen_at_last_verify(verifier: TreeKeyedVerifier, name: str) -> Any:
    """What ``observe`` read for *name* at the last verify *name* owned."""
    (*_earlier, (_owner, _files, observed)) = [call for call in verifier.calls if call[0] == name]
    assert isinstance(observed, dict), observed
    return observed[name]


def _red_observation(scene: RestartScene) -> dict[str, Any]:
    """The one ``merge_observation`` row whose verdict did not pass."""
    (red,) = [row for row in event_rows(scene, EventType.merge_observation) if row['facts']['evidence'] != 'pass']
    return red


def _alone_rows(scene: RestartScene) -> list[dict[str, Any]]:
    return batch_rows(scene, 'alone')


_NO_IDS = VerifyResult(
    passed=False, test_output='', lint_output='', type_output='', summary='test leg red', category='test',
    failing_test_ids_by_module={'orchestrator': []},
    units=(VerifyUnit(module_leg_name('orchestrator', Leg.TEST), UnitTier.MODULE, None, UnitOutcome.RAN_RED),),
)
_UNSCOPED_GATE = dataclasses.replace(
    red_result(T), category=UNSCOPED_TYPECHECK_FAILED_CATEGORY, summary='orchestrator',
)


class TestRow2:
    """Row 2, case 1: an item built on a landed commit that is no longer main's tip is its own root."""

    async def test_a_base_main_moved_past_is_the_root_with_no_built_on_members(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        moving = MainMovesOnceGitOps(INTAKE_GIT, scene.config.project_root)
        unpure = scene.config.model_copy(update={'merge_gate_history_pure': False})
        scene = dataclasses.replace(scene, git_ops=moving, config=unpure)
        request = await task_request(scene, 'X')
        async with scanning(scene, TreeKeyedVerifier(_green), None) as run:
            run.put(request)
            status = (await run.run.outcome(request)).status

        assert status == 'done'
        assert BaseRelation(verifies(scene, 'X')[0]['base_relation']) is BaseRelation.OLDER_MAIN
        tree = observations(scene, 'X')[0]['tree']
        assert moving.moved_to is not None
        assert tree['root_commit'] == tree['base_commit'] == moving.moved_from
        assert tree['root_commit'] != moving.moved_to
        assert [member['own'] for member in tree['members']] == [True]


class TestRow3:
    """Row 3, the low-disk skip of a batch: no evidence, and every member verifies alone as one red set."""

    async def test_a_skipped_batch_sends_every_member_alone(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        scene = dataclasses.replace(
            scene, config=scene.config.model_copy(update={'merge_verify_min_free_disk_bytes': 1}),
        )
        reqs = await _requests(scene, *_BATCH)
        async with scanning(scene, LowDiskOnceVerifier(_green), None) as run:
            run.put(*reqs.values())
            statuses = {name: (await run.run.outcome(request)).status for name, request in reqs.items()}

        assert statuses == dict.fromkeys(_BATCH, 'done')
        skipped = observations(scene, 'S')[0]
        assert (skipped['facts']['evidence'], skipped['facts']['no_evidence']) == ('none', 'skipped')
        (alone,) = _alone_rows(scene)
        assert (alone['reason'], alone['red_set']) == ('no_evidence', skipped['observation_id'])
        assert sorted(alone['request_ids']) == sorted(_ids(reqs).values())
        for name in _BATCH:
            assert chain_items(scene, name)[-1:] == [1], name


class TestRow20:
    """Row 20: a red the scan cannot run sends every member alone as one red set, and no scan runs."""

    @pytest.mark.parametrize('red', [
        pytest.param(_UNSCOPED_GATE, id='unscoped_type_check_gate'),
        pytest.param(_NO_IDS, id='red_test_leg_with_no_readable_ids'),
    ])
    async def test_every_member_verifies_alone_unscanned(self, tmp_path: Path, red: VerifyResult) -> None:
        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH)
        runner = TreeScanRunner(answers_by_tree({'tip': _says({_T: FAIL})}, _ids(reqs)))
        async with scanning(scene, TreeKeyedVerifier(first_verdict(red, _green)), runner) as run:
            run.put(*reqs.values())
            statuses = {name: (await run.run.outcome(request)).status for name, request in reqs.items()}

        assert statuses == dict.fromkeys(_BATCH, 'done')
        (alone,) = _alone_rows(scene)
        assert (alone['reason'], alone['scanning'], alone['red_set']) == (
            'unscannable', True, observation_ids(scene, 'S')[0],
        )
        assert sorted(alone['request_ids']) == sorted(_ids(reqs).values())
        assert [call for call in runner.calls if call.startswith('run:')] == []
        assert scan_rows(scene) == []


class TestRow27:
    """Row 27: with scan_queue_max scans waiting, the next red batch's members verify alone and no scan is begun."""

    async def test_a_red_batch_behind_a_full_scan_queue_goes_alone(self, tmp_path: Path) -> None:
        pairs = (('P1', 'Q1'), ('P2', 'Q2'), ('P3', 'Q3'))
        names = [name for pair in pairs for name in pair]
        scene = deep_scene(tmp_path, chain_cap=2)
        reqs = await _requests(scene, *names)
        runner = TreeScanRunner(answers_by_tree({}, _ids(reqs)))
        runner.hold = asyncio.Event()
        settings = scan_on(2).model_copy(update={'scan_queue_max': 1})
        verifier = TreeKeyedVerifier(_red_for_verifies(3, red_result(T)))
        async with scanning(scene, verifier, runner, merge_evidence=settings) as run:
            run.put(*reqs.values())
            await run.run.until(lambda: bool(_alone_rows(scene)), label='the third red pair sent alone')
            queue_while_held = run.lane.snapshot()['evidence']['scan_queue']
            runs_while_held = [call for call in runner.calls if call.startswith('run:')]
            runner.hold.set()
            statuses = {name: (await run.run.outcome(request)).status for name, request in reqs.items()}

        assert statuses == dict.fromkeys(names, 'done')
        (alone,) = _alone_rows(scene)
        third = observation_ids(scene, 'P3')[0]
        assert (alone['reason'], alone['scanning'], alone['red_set']) == ('scan_busy', True, third)
        assert sorted(alone['request_ids']) == sorted(reqs[name].request_id for name in pairs[2])
        assert [(entry['observation_id'], entry['running']) for entry in queue_while_held] == [
            (observation_ids(scene, 'P1')[0], True), (observation_ids(scene, 'P2')[0], False),
        ]
        assert len(runs_while_held) == 1
        assert third not in {row['observation_id'] for row in scan_rows(scene)}
        assert len(scan_rows(scene)) == 2


class TestRow28:
    """Row 28: a scan cancelled from outside, or held past its deadline, is abandoned and every member goes alone."""

    @pytest.mark.parametrize('end', ['cancelled', 'overran'])
    async def test_every_member_verifies_alone(self, tmp_path: Path, end: str) -> None:
        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH)
        runner = TreeScanRunner(answers_by_tree({'tip': _says({_T: FAIL}), 'B2': _says({_T: FAIL})}, _ids(reqs)))
        runner.hold = asyncio.Event()
        settings = scan_on()
        clock = healthy_verify_clock()
        verifier = TreeKeyedVerifier(_first_red(T)())
        async with scanning(scene, verifier, runner, merge_evidence=settings, clock=clock) as run:
            verifier.observe = lambda: _alone_reasons(run, reqs)
            run.put(*reqs.values())
            await run.run.reaches(runner.entered, label='the scan under way', unresolved=reqs.values())
            budget = clock.deadlines[-1]
            if end == 'cancelled':
                assert runner.running is not None
                runner.running.cancel()
            else:
                clock.expire_deadline()
            statuses = {name: (await run.run.outcome(request)).status for name, request in reqs.items()}

        assert budget == settings.scan_tree_budget_secs * 2 * (2 + len(_BATCH))
        assert statuses == dict.fromkeys(_BATCH, 'done')
        (scan,) = scan_rows(scene)
        assert (scan['outcome'], scan['reason']) == ('abandoned', end)
        red_set = observation_ids(scene, 'S')[0]
        for name in _BATCH:
            alone = _seen_at_last_verify(verifier, name)
            assert alone is not None, name
            assert (alone.reason.value, alone.red_set) == ('scan_fallback', red_set), name
            assert chain_items(scene, name)[-1:] == [1], name


_FIRST = ('L1', 'L2', 'L3', 'C1', 'C2')
_NEW = ('N1', 'N2', 'N3')


class TestRow47:
    """Row 47: a red batch of 3 new and 2 cleared requests takes the fallback three ways.

    In each, the 3 new verify alone as one red set and the 2 cleared are new again.
    The first batch, L1-L3 and C1, C2, is green and its landing walk stops at C1,
    so C1 and C2 are cleared; N1-N3 wait behind it, and the five batch next.
    """

    @pytest.mark.parametrize('way, alone_reason', [
        pytest.param('unscannable', 'unscannable', id='red_and_unscannable'),
        pytest.param('scanned', 'scan_fallback', id='scanned_and_no_member_fails'),
        pytest.param('timed_out', 'no_evidence', id='timed_out'),
    ])
    async def test_the_new_go_alone_and_the_cleared_are_new_again(
        self, tmp_path: Path, way: str, alone_reason: str,
    ) -> None:
        scene = deep_scene(tmp_path, chain_cap=5, advance_fails_at=4)
        reqs = await _requests(scene, *_FIRST, *_NEW)
        ids = _ids(reqs)
        second = times_out().result if way == 'timed_out' else red_result(T)
        verifier = TreeKeyedVerifier(_on_verify(2, second))
        scanned = way == 'scanned'
        runner = TreeScanRunner(answers_by_tree({'tip': _says({_T: FAIL})}, ids)) if scanned else None
        settings = scan_on(5) if scanned else pinned_batch_size(5)
        async with scanning(scene, verifier, runner, merge_evidence=settings) as run:
            verifier.observe = lambda: {
                name: (run.lane.batch_state.alone_reason(rid), run.lane.batch_state.cleared_at(rid))
                for name, rid in ids.items()
            }
            run.put(*reqs.values())
            statuses = {name: (await run.run.outcome(request)).status for name, request in reqs.items()}

        assert statuses == dict.fromkeys(reqs, 'done')
        red = _red_observation(scene)
        assert sorted(member['request_id'] for member in red['tree']['members']) == sorted(
            ids[name] for name in ('C1', 'C2', *_NEW)
        )
        assert sorted(row['request_id'] for row in batch_rows(scene, 'cleared')) == sorted((ids['C1'], ids['C2']))
        for name in _NEW:
            alone, _cleared = _seen_at_last_verify(verifier, name)
            assert alone is not None, name
            assert (alone.reason.value, alone.red_set) == (alone_reason, red['observation_id']), name
            assert chain_items(scene, name)[-1:] == [1], name
        (_owner, _files, at_next), *_later = [
            call for call in verifier.calls[2:] if 'C1.txt' in call[1] or 'C2.txt' in call[1]
        ]
        assert isinstance(at_next, dict)
        assert {name: at_next[name] for name in ('C1', 'C2')} == {'C1': (None, None), 'C2': (None, None)}
        assert {name: kind for name, kind in _landed_kinds(scene, reqs).items() if name in ('C1', 'C2')} == {
            'C1': 'new', 'C2': 'new',
        }


_FILES_OF_S_AND_L = frozenset({'S.txt', 'L.txt'})


def _l_alone(files: frozenset[str]) -> bool:
    return files & _FILES_OF_S_AND_L == {'L.txt'}


class SecondVerifyHeld(TreeKeyedVerifier):
    """Holds every verify of a tree *hold* selects after the first: a link the head-failure cascade re-dispatched, still verifying."""

    def __init__(self, verdict: TreeVerdict, *, hold: Callable[[frozenset[str]], bool]) -> None:
        super().__init__(verdict)
        self.hold = hold
        self.held_verifies = 0
        self.entered, self.release = asyncio.Event(), asyncio.Event()

    async def run_scoped(
        self, worktree: Path, config: Any, module_configs: list[Any],
        task_files: list[str] | None = None, **options: Any,
    ) -> VerifyResult:
        if self.hold(worktree_tree(worktree)):
            self.held_verifies += 1
            if self.held_verifies > 1:
                self.entered.set()
                await self.release.wait()
        return await super().run_scoped(worktree, config, module_configs, task_files, **options)


def _expiring_scene(tmp_path: Path) -> RestartScene:
    """deep_scene with chain_cap 2 and a link reservation that expires on the lane's clock."""
    scene = deep_scene(tmp_path, chain_cap=2)
    deep = scene.config.merge_deep.model_copy(update={'chain_reservation_timeout_secs': 60.0})
    return dataclasses.replace(scene, config=scene.config.model_copy(update={'merge_deep': deep}))


def _lease_finished(run: Running, request_id: str) -> bool:
    return any(
        row['request_id'] == request_id and row['activity'] in ('finished', 'verified_pending_landing')
        for row in run.lane.snapshot()['occupancy']['leases']
    )


def _picked(run: Running, request_id: str) -> bool:
    return any(
        entry['request_id'] == request_id and entry['state'] != 'queued'
        for entry in run.lane.snapshot()['entries']
    )


class TestRow31:
    """Row 31: a link picked after its reservation expired and named culprit.

    Amended by the ruling on esc-11057-3: the scan does not resolve a link
    whose own verify is still running when the conviction applies, and its own
    verify decides; a link the head-failure cascade already returned to the
    buffer at the scanned tip is convicted like any waiting culprit.
    """

    async def test_a_link_still_verifying_when_the_conviction_applies_is_decided_by_its_own_verify(
        self, tmp_path: Path,
    ) -> None:
        scene = _expiring_scene(tmp_path)
        reqs = await _requests(scene, 'S', 'L')
        ids = _ids(reqs)
        batch_entered, release_batch = asyncio.Event(), asyncio.Event()
        laptop = TreeKeyedRemote(
            'laptop', scene.config.project_root, verdict=_on_verify(1, red_result(T)),
            hold=holding_all('S', 'L'), release=release_batch, entered=batch_entered,
        )
        own = SecondVerifyHeld(_green, hold=_l_alone)
        runner = TreeScanRunner(
            answers_by_tree({'tip': _says({_T: FAIL}), 'L': _says({_T: FAIL})}, ids), repo=scene.config.project_root,
        )
        async with scanning(
            scene, own, runner, speculation_depth=2, remote_runners=[laptop], merge_evidence=scan_on(2),
        ) as run:
            run.put(*reqs.values())
            await run.run.reaches(batch_entered, label="the batch's verify held", unresolved=reqs.values())
            await run.run.until(
                lambda: run.lane.snapshot()['chain_reservations'] == [], label='the reservation expired',
                unresolved=reqs.values(),
            )
            await run.run.until(
                lambda: _lease_finished(run, ids['L']), label="L's own verify finished", unresolved=reqs.values(),
            )
            # L's re-verify may run on either host once the batch's is done: hold it on both.
            laptop.hold, laptop.entered, laptop.release = _l_alone, own.entered, own.release
            release_batch.set()
            await run.run.reaches(own.entered, label='L re-verifying after the cascade', unresolved=reqs.values())
            await run.run.until(lambda: len(scan_rows(scene)) == 1, label='the scan ended', unresolved=[reqs['L']])
            await run.run.until(
                lambda: _picked(run, ids['S']), label='the merger picked after the scan', unresolved=[reqs['L']],
            )
            left_while_verifying = (reqs['L'].result.done(), ids['L'] in run.lane.batch_state.pending_convictions())
            own.release.set()
            outcomes = {name: await run.run.outcome(request) for name, request in reqs.items()}
            pending_after = dict(run.lane.batch_state.pending_convictions())

        (scan,) = scan_rows(scene)
        assert scan['verdict']['members'][ids['L']] == 'culprit'
        assert left_while_verifying == (False, True)
        assert ids['L'] not in pending_after
        assert {name: out.status for name, out in outcomes.items()} == {'S': 'done', 'L': 'done'}
        for change in ('blocked', 'convicted'):
            assert ids['L'] not in {row['request_id'] for row in batch_rows(scene, change)}, change

    async def test_a_link_the_cascade_returned_to_the_buffer_is_convicted(self, tmp_path: Path) -> None:
        scene = _expiring_scene(tmp_path)
        reqs = await _requests(scene, 'S', 'L')
        ids = _ids(reqs)
        batch_entered, release_batch = asyncio.Event(), asyncio.Event()
        laptop = TreeKeyedRemote(
            'laptop', scene.config.project_root, verdict=red_of(T, where=holding_all('S', 'L')),
            hold=holding_all('S', 'L'), release=release_batch, entered=batch_entered,
        )
        own = HoldingTreeVerifier(_green, hold=_l_alone)
        runner = TreeScanRunner(
            answers_by_tree({'tip': _says({_T: FAIL}), 'L': _says({_T: FAIL})}, ids), repo=scene.config.project_root,
        )
        async with scanning(
            scene, own, runner, speculation_depth=2, remote_runners=[laptop], merge_evidence=scan_on(2),
        ) as run:
            run.put(*reqs.values())
            await run.run.reaches(batch_entered, label="the batch's verify held", unresolved=reqs.values())
            await run.run.until(
                lambda: run.lane.snapshot()['chain_reservations'] == [], label='the reservation expired',
                unresolved=reqs.values(),
            )
            await run.run.reaches(own.entered, label="L's own verify held", unresolved=reqs.values())
            release_batch.set()
            outcomes = {name: await run.run.outcome(request) for name, request in reqs.items()}
            pending_after = dict(run.lane.batch_state.pending_convictions())

        (scan,) = scan_rows(scene)
        assert scan['verdict']['members'][ids['L']] == 'culprit'
        assert {name: out.status for name, out in outcomes.items()} == {'S': 'done', 'L': 'blocked'}
        assert outcomes['L'].block_category is MergeBlockCategory.POST_MERGE_VERIFY
        assert f'{ids["L"]} failed {T}' in outcomes['L'].reason
        assert chain_items(scene, 'L') == []
        assert ids['L'] not in pending_after


_GREEN_FIVE = ('S', 'B1', 'B2', 'B3', 'B4')


class TestRow35:
    """Row 35: a green batch of 5 whose landing walk stops after 2 clears the other 3, and they land as cleared."""

    async def test_the_three_unlanded_are_cleared_at_the_tips_the_batch_merged(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path, chain_cap=5, advance_fails_at=3)
        reqs = await _requests(scene, *_GREEN_FIVE)
        async with scanning(scene, TreeKeyedVerifier(_green), None, merge_evidence=pinned_batch_size(5)) as run:
            run.put(*reqs.values())
            statuses = {name: (await run.run.outcome(request)).status for name, request in reqs.items()}

        assert statuses == dict.fromkeys(_GREEN_FIVE, 'done')
        assert chain_items(scene, 'S')[0] == 5
        tips = tree_tips(scene, 'S')
        unlanded = ('B2', 'B3', 'B4')
        assert [(row['request_id'], row['tip']) for row in batch_rows(scene, 'cleared')] == [
            (reqs[name].request_id, tips[reqs[name].request_id]) for name in unlanded
        ]
        assert _landed_kinds(scene, reqs) == {
            'S': 'new', 'B1': 'new', **dict.fromkeys(unlanded, 'cleared'),
        }


class CheckpointReadFailsOnceStore(EventStore):
    """An events db whose first read of the newest batch-state checkpoint raises, as a locked or corrupt db does."""

    def __init__(self, db_path: Path, run_id: str) -> None:
        super().__init__(db_path, run_id)
        self.failed_reads = 0

    def fetch_newest(self, event_type: EventType) -> dict | None:
        if event_type is EventType.merge_batch_state_checkpoint and self.failed_reads == 0:
            self.failed_reads += 1
            raise sqlite3.OperationalError('database disk image is malformed')
        return super().fetch_newest(event_type)


def _rebuilds(scene: RestartScene) -> list[dict[str, Any]]:
    return event_rows(scene, EventType.merge_batch_state_rebuild)


class TestRow41:
    """Row 41, the read that raises: the state starts empty, one L1 is filed, and the next start rebuilds."""

    async def test_a_rebuild_whose_read_raises_starts_empty_and_batching_continues(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        store = CheckpointReadFailsOnceStore(scene.events_db, 'first')
        escalations = RecordingEscalations()
        queue: asyncio.Queue[Any] = asyncio.Queue()
        lane = make_lane(
            scene.git_ops, queue, event_store=store, merge_store=MergeQueueStore(scene.journal),
            merge_evidence=scene.config.merge_evidence, escalation_queue=escalations,
            verifier=TreeKeyedVerifier(_green),
        )
        request = await task_request(scene, 'X')
        async with running_lane(lane) as run:
            await run.until(lambda: lane.snapshot()['evidence']['rebuilt_ok'] is not None, label='the rebuild ran')
            evidence = lane.snapshot()['evidence']
            state = (dict(lane.batch_state.pending_convictions()), lane.batch_state.open_scans())
            queue.put_nowait(request)
            status = (await run.outcome(request)).status

        assert store.failed_reads == 1
        assert evidence['rebuilt_ok'] is False
        assert state == ({}, ())
        assert status == 'done'
        (failed,) = _rebuilds(scene)
        assert (failed['ok'], failed['reason']) == (False, 'read_failed')
        assert len([e for e in escalations.filed if e.level == 1 and e.task_id == ESCALATION_TASK_ID]) == 1

        restarted, _queue, _recovered = await scene.restarted(run_id='second', verifier=TreeKeyedVerifier(_green))
        async with running_lane(restarted) as run:
            await run.until(lambda: restarted.snapshot()['evidence']['rebuilt_ok'] is not None, label='rebuilt again')

        (_failed, again) = _rebuilds(scene)
        assert (again['ok'], again['reason']) == (True, None)
        assert again['checkpoint_age_secs'] is not None


class EvidenceOfTheCheckRunner(TreeScanRunner):
    """A ``TreeScanRunner`` whose failing tree's evidence names the failing check and not the tree,
    as a real tree's test output names the test and not the request."""

    async def run(self, scan: Any, *, tree_budget_secs: float, concurrency: int) -> tuple[TreeRun, ...]:
        runs = await super().run(scan, tree_budget_secs=tree_budget_secs, concurrency=concurrency)
        return tuple(_without_the_tree(run) for run in runs)


def _without_the_tree(run: TreeRun) -> TreeRun:
    if run.failure is None:
        return run
    failure = FailureEvidence(
        category=run.failure.category,
        cause_hint=(run.failure.cause_hint or '').removeprefix(f'{run.tree}: '),
        report=run.failure.report.removeprefix(f'{run.tree} '),
    )
    return dataclasses.replace(run, failure=failure)


def _again(request: MergeRequest) -> MergeRequest:
    """*request*'s branch submitted again by its task: a new request at the same tip."""
    return dataclasses.replace(
        request, request_id=f'mr-{uuid.uuid4().hex[:8]}', result=asyncio.get_running_loop().create_future(),
    )


class TestRow42:
    """Row 42: three scans convicting one branch for the same test at the same tip count three on the thrash ladder."""

    async def test_three_convictions_count_three(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path, chain_cap=2)
        partners = await _requests(scene, 'P1', 'P2', 'P3')
        culprit = await task_request(scene, 'X')
        runner = EvidenceOfTheCheckRunner(fails_where('X'), repo=scene.config.project_root)
        convicted: list[MergeRequest] = []
        outcomes = []
        async with scanning(scene, TreeKeyedVerifier(_red('X')()), runner, merge_evidence=scan_on(2)) as run:
            for partner in partners.values():
                attempt = culprit if not convicted else _again(culprit)
                convicted.append(attempt)
                run.put(partner, attempt)
                outcomes.append(await run.run.outcome(attempt))
                assert (await run.run.outcome(partner)).status == 'done', partner.task_id

        assert [out.status for out in outcomes] == ['blocked'] * 3
        assert {row['request_id'] for row in batch_rows(scene, 'convicted')} == {r.request_id for r in convicted}
        tips = {
            member['tip'] for row in batch_rows(scene, 'scan_begun') for member in row['scan']['members']
            if member['request_id'] in {r.request_id for r in convicted}
        }
        assert len(tips) == 1
        ledger, previous = RetryLedger(), None
        for out in outcomes:
            signature = RetryLedger.compute_merge_outcome_signature(
                out.failure_category, out.failure_cause_hint, out.reason,
            )
            verdict = evaluate_merge_thrash(ledger, previous, signature, threshold=4)
            assert not verdict.escalate
            ledger, previous = verdict.ledger, signature
        assert ledger.consecutive_merge_thrash == 3


class TestRow45:
    """Row 45: with chain_cap 0 every waiting request is dispatched alone, and each verdict writes its observation row."""

    async def test_the_kill_switch_sends_every_request_alone(self, tmp_path: Path) -> None:
        names = ('S', 'B1', 'B2')
        scene = deep_scene(tmp_path, chain_cap=0)
        reqs = await _requests(scene, *names)
        verifier = HoldingTreeVerifier(_green, hold=lambda files: files == {'S.txt'})
        async with scanning(scene, verifier, None) as run:
            run.put(*reqs.values())
            await run.run.reaches(verifier.entered, label="S's verify held", unresolved=reqs.values())
            await run.run.until(
                lambda: {entry['task_id'] for entry in run.lane.snapshot()['entries']} >= set(names),
                label='every request waiting', unresolved=reqs.values(),
            )
            verifier.release.set()
            statuses = {name: (await run.run.outcome(request)).status for name, request in reqs.items()}

        assert statuses == dict.fromkeys(names, 'done')
        for name in names:
            assert chain_items(scene, name) == [1], name
            assert len(observations(scene, name)) == 1, name


_AWAITING_DISPATCH = ('awaiting_verify', 'awaiting_host')


def _state_of(run: Running, task_id: str) -> str | None:
    return next((entry['state'] for entry in run.lane.snapshot()['entries'] if entry['task_id'] == task_id), None)


class TestRow49:
    """Row 49: a conviction pending while the merger waits for a permit is not batched.

    During the scan X verifies alone on the only host, and Y, arriving after
    X's batch was built, is taken as X's look-ahead: it holds the only
    speculation permit waiting for that host, so the merger's next look-ahead
    waits for a permit. The scan ends there: the conviction is
    pending until the permit frees, and the culprit is never verified.
    """

    async def test_a_pending_conviction_is_applied_once_the_permit_frees(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH)
        ahead = await _requests(scene, 'X', 'Y')
        runner = TreeScanRunner(
            answers_by_tree({'tip': _says({_T: FAIL}), 'B2': _says({_T: FAIL})}, _ids(reqs)),
            repo=scene.config.project_root,
        )
        runner.hold = asyncio.Event()
        verifier = HoldingTreeVerifier(_red('B2')(), hold=holding('X'))
        culprit = reqs['B2'].request_id
        async with scanning(scene, verifier, runner) as run:
            run.put(*reqs.values())
            await run.run.reaches(runner.entered, label='the scan under way', unresolved=reqs.values())
            run.put(ahead['X'])
            await run.run.reaches(verifier.entered, label="X's verify holds the only host", unresolved=ahead.values())
            run.put(ahead['Y'])
            await run.run.until(
                lambda: _state_of(run, 'Y') in _AWAITING_DISPATCH, label='Y holds the permit, waiting for the host',
                unresolved=ahead.values(),
            )
            runner.hold.set()
            await run.run.until(
                lambda: culprit in run.lane.batch_state.pending_convictions(),
                label='the conviction pending', unresolved=[reqs['B2']],
            )
            trees_while_pending = len(verifier.calls)
            verifier.release.set()
            outcomes = {name: await run.run.outcome(request) for name, request in reqs.items()}
            ahead_statuses = {name: (await run.run.outcome(request)).status for name, request in ahead.items()}

        assert trees_while_pending == 1
        assert {name: out.status for name, out in outcomes.items()} == {
            'S': 'done', 'B1': 'done', 'B2': 'blocked', 'B3': 'done',
        }
        assert ahead_statuses == {'X': 'done', 'Y': 'done'}
        assert outcomes['B2'].block_category is MergeBlockCategory.POST_MERGE_VERIFY
        assert chain_items(scene, 'B2') == []
        assert not any('B2.txt' in files for _owner, files, _seen in verifier.calls[1:])


readout = load_script('merge_evidence_readout.py', '_merge_evidence_readout_beside_the_boundary_rows')

_TYPE = Check(CheckKind.TYPE, 'orchestrator', None)
_SIZED_AND_SCANNED = MergeEvidenceConfig(scan='on', fit_rates=False)
_HEAD_FILES = frozenset({'H1.txt', 'H2.txt'})
_STACKED_FILES = frozenset({'B1.txt', 'B2.txt'})
_READOUT_SCENE = ('H1', 'H2', 'B1', 'B2', 'N1', 'N2', 'N3', 'N4')


def _sections(out: str) -> dict[str, list[str]]:
    """Each ``-- <title>`` section of the readout, with the lines under it."""
    found: dict[str, list[str]] = {}
    current: list[str] | None = None
    for line in out.splitlines():
        if line.startswith(readout.SECTION_PREFIX):
            current = found.setdefault(line.removeprefix(readout.SECTION_PREFIX), [])
        elif current is not None:
            current.append(line)
    return found


def _a_minute_after_the_last_row(db: Path) -> datetime:
    with closing(sqlite3.connect(f'file:{db}?mode=ro', uri=True)) as conn:
        return datetime.fromisoformat(conn.execute('SELECT max(timestamp) FROM events').fetchone()[0]) + timedelta(
            minutes=1,
        )


def _in_flight_trees(run: Running) -> list[frozenset[str]]:
    """The request ids of each tree an in-flight entry verifies."""
    return [
        frozenset(member['request_id'] for member in entry['tree']['members'])
        for entry in run.lane.snapshot()['entries'] if entry['tree'] is not None
    ]


def _queued(run: Running, request_id: str) -> bool:
    return any(
        entry['request_id'] == request_id and entry['state'] == 'queued' for entry in run.lane.snapshot()['entries']
    )


class TestTheReadoutOverALaneThatScansAndSizes:
    """σ3 and β2 on one lane, read back through scripts/merge_evidence_readout.py.

    The cost rule sizes every batch. The head pair H1, H2 verifies on a held
    remote, red on module orchestrator's type-check leg through H2; the stacked
    pair B1, B2 verifies locally, held. The red head tears the stacked verify
    down and is scanned on its TYPE check: H2 is convicted and H1 cleared.
    While the scan runs B1, B2 verify again (held) and N1, N2 take the other
    permit, so the merger waits for a permit with H1, N3 and N4 waiting: H1
    rides the next batch with the new N3, N4 and lands as cleared.
    """

    async def test_every_section_prints_from_the_scene_rows(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        scene = deep_scene(tmp_path, chain_cap=12, merge_evidence=_SIZED_AND_SCANNED)
        reqs = await _requests(scene, *_READOUT_SCENE)
        ids = _ids(reqs)
        every = list(reqs.values())
        head_entered, release_head = asyncio.Event(), asyncio.Event()
        remote = TreeKeyedRemote(
            'ahead-host', scene.config.project_root, verdict=red_leg_on(Leg.TYPE, 'H2'),
            hold=lambda files: files >= _HEAD_FILES and not files & _STACKED_FILES,
            release=release_head, entered=head_entered,
        )
        local = HoldingTreeVerifier(red_leg_on(Leg.TYPE, 'H2'), hold=lambda files: files >= _STACKED_FILES)
        runner = scan_runner(scene, 'H2', check=_TYPE)
        runner.hold = asyncio.Event()
        intake = scene.events('intake')
        async with scanning(
            scene, local, runner, merge_evidence=_SIZED_AND_SCANNED, speculation_depth=2, remote_runners=[remote],
        ) as run:
            await submit_together(run, intake, reqs['H1'], reqs['H2'])
            await run.run.reaches(head_entered, label="the head pair's verify held on the remote", unresolved=every)
            await submit_together(run, intake, reqs['B1'], reqs['B2'])
            await run.run.reaches(local.entered, label="the stacked pair's verify held locally", unresolved=every)
            # B1, B2 verify again on whichever host is free once the head's is done: hold it on both.
            remote.hold, remote.release = (lambda files: files >= _STACKED_FILES), local.release
            release_head.set()
            await run.run.reaches(runner.entered, label='the head batch in scan', unresolved=every)
            await run.run.until(
                lambda: frozenset({ids['B1'], ids['B2']}) in _in_flight_trees(run),
                label='B1, B2 verifying again on main', unresolved=every,
            )
            await submit_together(run, intake, reqs['N1'], reqs['N2'])
            await run.run.until(
                lambda: any(ids['N1'] in tree for tree in _in_flight_trees(run)), label='N1, N2 hold the other permit',
                unresolved=every,
            )
            await submit_together(run, intake, reqs['N3'], reqs['N4'])
            await run.run.until(
                lambda: _queued(run, ids['N3']) and _queued(run, ids['N4']), label='N3, N4 waiting',
                unresolved=every,
            )
            runner.hold.set()
            await run.run.until(lambda: len(scan_rows(scene)) == 1, label='the scan applied', unresolved=every)
            local.release.set()
            statuses = {name: (await run.run.outcome(request)).status for name, request in reqs.items()}

        assert statuses == {**dict.fromkeys(_READOUT_SCENE, 'done'), 'H2': 'blocked'}
        cancels = event_rows(scene, EventType.merge_verify_cancelled)
        assert ('cascade', 2) in [(row['cause'], row['batch_size']) for row in cancels]
        assert _landed_kinds(scene, reqs)['H1'] == 'cleared'
        assert chain_items(scene, 'H1')[-1] == 3

        db = scene.events_db
        out = _sections(await asyncio.to_thread(_run_readout, db, capsys))
        assert [title for title in out] == [section.title for section in readout.SECTIONS]
        (no_rows_line,) = readout.no_rows('\0')
        head, tail = no_rows_line.split('\0')
        for title, lines in out.items():
            assert lines, title
            no_rows = [line for line in lines if line.startswith(head) and line.endswith(tail)]
            assert bool(no_rows) is (title in _KNOWN_RED_SECTIONS), (title, lines)

        (scan,) = scan_rows(scene)
        scanned = {(s['check']['kind'], s['check']['module']) for tree in scan['trees'] for s in tree['statuses']}
        assert scanned == {('type', 'orchestrator')}
        assert scan['verdict']['members'] == {ids['H1']: 'cleared', ids['H2']: 'culprit'}
        assert out['red batches'][:2] == ['  by scan outcome:', '    attributed: 1']

        chained = [row for row in event_rows(scene, EventType.merge_verify) if row['chain_items'] >= 2]
        assert len(chained) >= 3
        assert {row['chain_depth_reason']['basis'] for row in chained} == {'cost_rule'}
        plans = [row for row in event_rows(scene, EventType.merge_observation) if row['rule_plan'] is not None]
        assert out['rates'][-1] == f'  from {len(plans)} plans'
        assert 'cleared' in {row['kind'] for row in batch_rows(scene, 'landed')}


#: The readout's known-red sections (task 12442): this scene runs no known-red book, so each prints no rows.
_KNOWN_RED_SECTIONS = frozenset({
    'verifies that passed over a known red',
    'known-red releases, by source and by release count',
    'leaks by class',
    'landed requests named as a causing landing',
})


def _run_readout(db: Path, capsys: pytest.CaptureFixture[str]) -> str:
    code = readout.main(
        ['--db', str(db), '--project-root', str(db.parent), '--window', '1d'], now=_a_minute_after_the_last_row(db),
    )
    captured = capsys.readouterr()
    assert code == 0, captured.err
    return captured.out


_M = 'orchestrator/tests/test_merge_evidence_boundary.py'
_SCANS = f'{_M}::TestUnstackedScanVerdicts::test_each_member_ends_as_the_row_says'
_STACKED_SCANS = f'{_M}::TestStackedScans'
_OBSERVATION = 'orchestrator/tests/test_merge_queue_observation.py'
_ENGINE = 'orchestrator/tests/test_culprit_scan.py::TestRunScan'
_SCAN = 'orchestrator/tests/test_merge_queue_scan.py'
_BATCH_STATE = 'orchestrator/tests/test_merge_queue_batch_state.py'
_RESTART = 'orchestrator/tests/test_merge_queue_batch_state_restart.py'
_SIZING = 'orchestrator/tests/test_merge_queue_rule_sizing.py'
_RULE = 'orchestrator/tests/test_merge_lane_batch_rule.py'
_NO_ROOT_AT_DISPATCH = (
    'orchestrator/tests/test_merge_lane_verify_dispatch.py::TestTheTestedTree::test_a_base_no_live_entry_owns_has_no_root'
)

#: plans/merge-pool-batches-prd.md section 7: each row, and the node ids of the tests that prove it, this
#: module's first. A test in another module is cited when it proves the row at the running lane's seam, or at
#: the function or engine seam the row itself names (the rule's cases, the fitted rates, ``run_scan`` on git).
ROWS: dict[int, tuple[str, ...]] = {
    1: (f'{_OBSERVATION}::test_each_entrys_verdict_writes_one_row_with_its_tree',),
    2: (
        f'{_M}::TestRow2::test_a_base_main_moved_past_is_the_root_with_no_built_on_members',
        'orchestrator/tests/test_merge_queue_tested_tree.py::test_each_in_flight_entry_shows_the_tree_it_verifies',
        _NO_ROOT_AT_DISPATCH,
    ),
    3: (
        f'{_M}::TestRow3::test_a_skipped_batch_sends_every_member_alone',
        f'{_BATCH_STATE}::TestNoEvidenceSendsTheBatchAlone::test_each_member_verifies_alone_with_reason_no_evidence',
        f'{_BATCH_STATE}::TestNoEvidenceSendsTheBatchAlone::test_a_trivial_pass_sends_nobody_alone',
        f'{_OBSERVATION}::test_a_verdict_with_no_evidence_writes_one_row_saying_why',
        f'{_OBSERVATION}::test_a_lock_contended_verdict_writes_one_infra_row_beside_its_alarm',
    ),
    4: (f'{_OBSERVATION}::test_a_local_fail_adopted_over_a_remote_green_writes_one_red_row',),
    5: (
        f'{_SCAN}::TestAScanConvictsTheCulprit::test_the_member_failing_on_its_own_tree_is_blocked_and_the_others_land',
        f'{_ENGINE}::test_one_culprit_among_four_on_main',
    ),
    6: (f'{_SCANS}[row6_two_culprits_one_test]',),
    7: (f'{_SCANS}[row7_a_flaky_failure_beside_a_culprit]',),
    8: (f'{_SCANS}[row8_a_flaky_failure_and_no_culprit]',),
    9: (
        f'{_SCANS}[row9_a_test_the_culprit_brought]',
        f'{_ENGINE}::test_a_test_whose_file_its_culprit_brought',
        f'{_ENGINE}::test_a_test_its_culprit_added_to_a_file_the_root_has',
    ),
    10: (f'{_SCANS}[row10_a_test_that_cannot_run_on_the_root]',),
    11: (
        f'{_STACKED_SCANS}::test_row11_the_work_ahead_fails_and_every_member_is_released',
        f'{_ENGINE}::test_the_work_ahead_fails',
    ),
    12: (f'{_STACKED_SCANS}::test_row12_a_request_released_twice_verifies_alone',),
    13: (f'{_SCANS}[row13_main_is_red]',),
    14: (f'{_STACKED_SCANS}::test_row14_part_of_the_failure_is_the_bases',),
    15: (
        f'{_STACKED_SCANS}::test_row15_a_stacked_culprit_is_blocked_from_the_root_plus_itself',
        f'{_ENGINE}::test_a_stacked_member_runs_on_the_root_plus_itself',
    ),
    16: (f'{_SCANS}[row16_nothing_reproduces]', f'{_ENGINE}::test_nothing_reproduces_on_the_tip'),
    17: (f'{_SCANS}[row17_fails_only_together]',),
    18: (f'{_SCANS}[row18_an_owner_with_no_module]',),
    19: (f'{_SCANS}[row19_an_id_nobody_can_map]', f'{_ENGINE}::test_an_unmappable_id_and_an_ambiguous_path'),
    20: (
        f'{_M}::TestRow20::test_every_member_verifies_alone_unscanned',
        'orchestrator/tests/test_merge_lane_scan_lane.py::TestWhatIsScanned::test_what_cannot_be_scanned_begins_nothing'
        '[no_root]',
        _NO_ROOT_AT_DISPATCH,
    ),
    21: (
        f'{_SCAN}::TestARedLegIsScanned::test_the_member_failing_the_leg_on_its_own_tree_is_blocked_and_the_others_land',
        'orchestrator/tests/test_culprit_scan_legs.py::TestRunScanLegs'
        '::test_row_21_the_member_that_broke_the_type_leg_is_the_culprit',
    ),
    22: (f'{_BATCH_STATE}::TestTheReleaseRule::test_a_member_blocked_on_its_own_red_makes_the_others_new',),
    23: (f'{_BATCH_STATE}::TestTheReleaseRule::test_a_time_out_and_a_drop_release_nobody',),
    24: (
        f'{_SCANS}[row24_a_member_that_will_not_merge_alone]',
        f'{_ENGINE}::test_a_member_that_will_not_merge_onto_the_root_alone',
    ),
    25: (
        f'{_M}::TestRow25::test_a_batch_of_eight_is_scanned_at_the_configured_concurrency',
        'orchestrator/tests/test_culprit_scan.py::TestSideBySide::test_members_run_four_at_a_time_and_each_confirm_alone',
    ),
    26: (f'{_SCAN}::TestMembersWaitInScan::test_nothing_is_verified_picked_or_reserved_until_the_scan_ends',),
    27: (f'{_M}::TestRow27::test_a_red_batch_behind_a_full_scan_queue_goes_alone',),
    28: (
        f'{_M}::TestRow28::test_every_member_verifies_alone',
        f'{_ENGINE}::test_a_cancelled_scan_leaves_nothing_behind',
        f'{_ENGINE}::test_a_hanging_tip_is_over_budget',
    ),
    29: (f'{_SCAN}::TestTheOwnerIsTheCulprit::test_the_owner_is_blocked_without_a_verify_alone',),
    30: (f'{_SCAN}::TestAMovedCulpritLapses::test_a_new_commit_on_the_culprit_lapses_its_conviction',),
    31: (
        f'{_M}::TestRow31::test_a_link_still_verifying_when_the_conviction_applies_is_decided_by_its_own_verify',
        f'{_M}::TestRow31::test_a_link_the_cascade_returned_to_the_buffer_is_convicted',
    ),
    32: (
        f'{_SCAN}::TestAutoOffByTheTreeCost::test_a_red_batch_takes_the_fallback_and_one_l1_is_filed',
        f'{_SCAN}::TestAutoOffByTheTreeCost::test_with_scanning_off_a_batch_of_new_requests_is_smaller',
    ),
    33: (
        f'{_RULE}::TestPlanBatchB3::test_a_new_front_over_twenty_new_and_ten_cleared',
        f'{_RULE}::TestPlanBatchB3::test_a_cleared_front_over_ten_cleared_and_twenty_new',
        f'{_SIZING}::TestTheRuleSizesTheBatch::test_the_start_rates_size_a_new_front_and_the_plan_is_the_batch',
    ),
    34: (f'{_SIZING}::TestClearedRequestsRide::test_a_cleared_request_whose_branch_moved_is_sized_as_new',),
    35: (f'{_M}::TestRow35::test_the_three_unlanded_are_cleared_at_the_tips_the_batch_merged',),
    36: (f'{_RULE}::TestPlanBatchSpecialCases::test_b1_each_member_alone_gives_the_depth_table',),
    37: (f'{_SIZING}::TestTheRuleSizesTheBatch::test_a_pinned_size_holds_before_and_after_a_red_batch',),
    38: (f'{_SIZING}::TestClearedRequestsRide::test_members_need_not_be_adjacent',),
    39: (f'{_BATCH_STATE}::TestARaisedBatchVerify::test_the_owner_is_alone_with_no_red_set',),
    40: (
        f'{_RESTART}::TestClearedSurvivesARestart::test_cleared_links_are_cleared_after_a_kill',
        f'{_RESTART}::TestAloneSurvivesARestart::test_a_red_batch_s_members_verify_alone_after_a_restart',
        f'{_RESTART}::TestEveryStartRebuilds::test_a_start_writes_one_ok_rebuild_row',
        f'{_SCAN}::TestAScanSurvivesARestart::test_a_killed_scan_runs_again_and_blocks_the_recovered_culprit',
        f'{_SCAN}::TestAScanSurvivesARestart::test_a_conviction_pending_at_a_stopped_restart_is_applied_after_it',
    ),
    41: (
        f'{_M}::TestRow41::test_a_rebuild_whose_read_raises_starts_empty_and_batching_continues',
        f'{_RESTART}::TestEveryStartRebuilds::test_a_failed_rebuild_starts_empty_and_batching_continues',
    ),
    42: (
        f'{_M}::TestRow42::test_three_convictions_count_three',
        'orchestrator/tests/test_merge_lane_red_outcome.py::TestConvictionOutcome'
        '::test_a_conviction_shares_a_red_single_s_thrash_signature',
    ),
    43: (f'{_M}::TestRow43::test_the_culprit_is_blocked_however_it_was_submitted',),
    44: (f'{_SCAN}::TestNoScanWithoutScanning::test_the_red_batch_verifies_alone_and_writes_no_scan_row',),
    45: (
        f'{_M}::TestRow45::test_the_kill_switch_sends_every_request_alone',
        f'{_SIZING}::TestTheRuleSizesTheBatch::test_a_kill_switched_dispatch_records_no_plan_and_no_reason',
    ),
    46: (
        'orchestrator/tests/test_merge_lane_rule_rates.py::TestFitRates::test_row_46_the_rates_move_from_the_start_toward_the_rows',
        f'{_SIZING}::TestTheRuleSizesTheBatch::test_a_later_batch_is_sized_at_rates_that_count_the_earlier_outcomes',
    ),
    47: (
        f'{_M}::TestRow47::test_the_new_go_alone_and_the_cleared_are_new_again',
        f'{_BATCH_STATE}::TestClearedAndOutcomes::test_a_red_batch_makes_cleared_members_new_and_sends_new_ones_alone',
    ),
    48: (f'{_BATCH_STATE}::TestClearedAndOutcomes::test_links_a_green_batch_did_not_land_are_cleared_and_land_as_cleared',),
    49: (
        f'{_M}::TestRow49::test_a_pending_conviction_is_applied_once_the_permit_frees',
        f'{_SCAN}::TestChainSnapshotHidesAScan::test_members_of_a_begun_scan_leave_the_chain_snapshot',
    ),
}

_REPO = Path(__file__).resolve().parents[2]


def _param_ids(node: ast.AST, assigned: dict[str, ast.expr]) -> set[str]:
    """Every literal ``id=`` under *node*, following a bare name to the module-level value *assigned* gives it."""
    ids: set[str] = set()
    for sub in ast.walk(node):
        if isinstance(sub, ast.Name) and sub.id in assigned:
            ids |= _param_ids(assigned[sub.id], {})
        elif isinstance(sub, ast.keyword) and sub.arg == 'id' and isinstance(sub.value, ast.Constant):
            ids.add(str(sub.value.value))
    return ids


def _defined(path: Path) -> dict[str, set[str]]:
    """``<function>`` and ``<Class>::<function>`` for every test function *path* defines, each with the literal
    parameter ids its decorators name (a ``pytest.param(..., id=...)`` inline or in a module-level list), read by
    ast, never imported."""
    tree = ast.parse(path.read_text(), filename=str(path))
    assigned = {
        target.id: node.value for node in tree.body if isinstance(node, ast.Assign)
        for target in node.targets if isinstance(target, ast.Name)
    }
    functions = (ast.FunctionDef, ast.AsyncFunctionDef)
    found = [(node.name, node) for node in tree.body if isinstance(node, functions)] + [
        (f'{node.name}::{item.name}', item) for node in tree.body if isinstance(node, ast.ClassDef)
        for item in node.body if isinstance(item, functions)
    ]
    return {
        name: set().union(*(_param_ids(decorator, assigned) for decorator in function.decorator_list))
        for name, function in found
    }


def _unresolved(node_id: str) -> str | None:
    """Why *node_id* names no test: its file is not under orchestrator/tests, the file defines no such test, or
    the test has no parameter of the bracketed id."""
    file, _, test = node_id.partition('::')
    path = _REPO / file
    if not file.startswith('orchestrator/tests/') or not path.is_file():
        return f'{file} is no file under orchestrator/tests'
    function, bracket, param = test.partition('[')
    defined = _defined(path)
    if function not in defined:
        return f'{file} defines no {function}'
    if bracket and param.removesuffix(']') not in defined[function]:
        return f'{file}::{function} has no parameter {param.removesuffix("]")}'
    return None


class TestTheRowMap:
    """Every section 7 row is proven here or cited, and every node id names a test that exists."""

    async def test_every_row_is_proven_here_or_cited(self) -> None:
        assert sorted(ROWS) == list(range(1, 50))
        assert [row for row, node_ids in ROWS.items() if not node_ids] == []
        unresolved = {
            node_id: why for node_ids in ROWS.values() for node_id in node_ids
            if (why := _unresolved(node_id)) is not None
        }
        assert unresolved == {}

    @pytest.mark.parametrize('node_id', [
        pytest.param(f'{_SCANS}[row6_no_such_row]', id='an_id_this_module_does_not_name'),
        pytest.param(f'{_SCAN}::TestChainSnapshotHidesAScan::test_no_such_test', id='a_test_another_module_lacks'),
        pytest.param(
            'orchestrator/tests/test_merge_lane_scan_lane.py::TestWhatIsScanned::test_what_cannot_be_scanned_begins_nothing'
            '[no_such_param]', id='an_id_another_module_does_not_name',
        ),
        pytest.param('orchestrator/tests/no_such_file.py::test_t', id='no_such_file'),
    ])
    async def test_a_node_id_naming_no_test_is_reported(self, node_id: str) -> None:
        assert _unresolved(node_id) is not None
