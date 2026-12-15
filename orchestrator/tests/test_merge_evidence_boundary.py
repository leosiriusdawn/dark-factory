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

import asyncio
import dataclasses
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import pytest
from _batch_state_scene import (
    Running,
    batch_rows,
    chain_items,
    deep_scene,
    first_verdict,
    observation_ids,
    task_request,
)
from _merge_intake_fixtures import INTAKE_GIT
from _merge_lane_fakes import (
    RestartScene,
    ScanAnswer,
    TreeAnswer,
    TreeKeyedRemote,
    TreeKeyedVerifier,
    TreeScanRunner,
    TreeVerdict,
    no_tree,
    passes,
)
from _scan_scene import (
    T,
    answers_by_tree,
    fails_where,
    holding,
    red_of,
    red_result,
    scan_on,
    scan_rows,
    scanning,
    stacked,
)
from shared.merge_evidence import Check, CheckKind

from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import MergeRequest
from orchestrator.merge_lane.culprit_scan import CheckStatus, TreeProblem
from orchestrator.merge_lane.types import MergeBlockCategory
from orchestrator.verify import VerifyResult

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

    def __init__(self, name: str, repo: Path, *, verdict: TreeVerdict, observe: Callable[[], object]) -> None:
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
        observe: list[Callable[[], object]] = [lambda: None]
        remotes = (
            [ObservingRemote('laptop', scene.config.project_root, verdict=red, observe=lambda: observe[0]())]
            if row.remote else []
        )
        async with scanning(scene, verifier, runner, remote_runners=remotes) as run:
            observe[0] = verifier.observe = lambda: _alone_reasons(run, reqs)
            run.put(*reqs.values())
            outcomes = {name: await run.run.outcome(request) for name, request in reqs.items()}

        assert {name: out.status for name, out in outcomes.items()} == {
            name: 'blocked' if name in row.blocked else 'done' for name in _BATCH
        }
        verifies = remotes[0].observed if remotes else [observed for _owner, _files, observed in verifier.calls]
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
        alone_at_verify = [observed for observed in verifies[1:] if isinstance(observed, dict)]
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
        b1_alone = lambda: [  # noqa: E731
            files for owner, files, _seen in verifier.calls if owner == 'B1' and 'B2.txt' not in files
        ]
        async with stacked(
            scene, [reqs[n] for n in _HEAD], [reqs[n] for n in _STACKED], verifier, runner,
            head_verdict=lambda files: passes().result,
        ) as ahead:
            verifier.observe = lambda: ahead.run.lane.batch_state.alone_reason(ids['B1'])
            await ahead.run.run.until(lambda: bool(b1_alone()), label="B1's verify alone")
            ahead.release_head.set()
            statuses = {name: (await ahead.run.run.outcome(request)).status for name, request in reqs.items()}

        assert statuses == {'A1': 'done', 'A2': 'done', 'B1': 'done', 'B2': 'blocked'}
        assert [row['verdict']['outcome'] for row in scan_rows(scene)] == ['control_failed', 'attributed']
        (b1_verify,) = [seen for owner, files, seen in verifier.calls if owner == 'B1' and 'B2.txt' not in files]
        assert b1_verify is not None
        assert (b1_verify.reason.value, b1_verify.red_set) == ('released_twice', None)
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
