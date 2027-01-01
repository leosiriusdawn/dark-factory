"""A red batch's culprit scan through the lane (task 11052, plans/merge-pool-batches-prd.md 6.4).

Section 7 rows 5, 26, 29, 30, 40, 44 and 49: a red batch whose failing test
is readable is scanned while its members wait in scan; a member whose own
tree fails the test where main passes it is blocked with that tree's report
and no verify of its own; the others are cleared and ride a later batch. A
culprit whose branch moved verifies again as a new request; a scan cut off by
a restart runs again after it. Live merger and verifier loops over a real tmp
repo (``_batch_state_scene.py``, ``_scan_scene.py``), observed through request
futures, ``snapshot()``, ``lane.batch_state`` and the events db.
"""
from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any

import pytest
from _batch_state_scene import (
    Running,
    batch_rows,
    chain_items,
    deep_scene,
    observation_ids,
    running,
    task_request,
    tree_tips,
)
from _merge_lane_fakes import (
    LaneRun,
    RecordingEscalations,
    RestartScene,
    TreeKeyedVerifier,
    TreeScanRunner,
    killed,
    pinned_batch_size,
    running_lane,
    stopped,
)
from _scan_scene import (
    T,
    event_rows,
    observations,
    recorded_rates,
    red_leg_on,
    red_member_on,
    red_on,
    scan_on,
    scan_rows,
    scan_runner,
    scanning,
    seed_scanned_trees,
)
from shared.merge_evidence import Check, CheckKind

from orchestrator.event_store import EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane import MergeRequest
from orchestrator.merge_lane.batch_rule import Caps, Kind, plan_batch
from orchestrator.merge_lane.batch_state import BatchState
from orchestrator.merge_lane.culprit_scan import (
    FailureEvidence,
    MemberVerdict,
    ScanInput,
    ScanMember,
    ScanOutcome,
    ScanVerdict,
)
from orchestrator.merge_lane.ports import escalation_port
from orchestrator.merge_lane.scan_lane import AUTO_OFF_TASK_ID, read_merge_scan
from orchestrator.merge_lane.types import MergeBlockCategory
from orchestrator.verify_evidence import Leg

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_BATCH = ('S', 'B1', 'B2', 'B3')


async def _requests(scene: RestartScene, *names: str, **fields: Any) -> dict[str, MergeRequest]:
    return {name: await task_request(scene, name, **fields) for name in names}


async def _statuses(run: Running, reqs: dict[str, MergeRequest]) -> dict[str, str]:
    return {name: (await run.run.outcome(request)).status for name, request in reqs.items()}


def _ids(reqs: dict[str, MergeRequest], *names: str) -> list[str]:
    return [reqs[name].request_id for name in names]


def _verified_trees(verifier: TreeKeyedVerifier) -> list[frozenset[str]]:
    return [files for _owner, files, _observed in verifier.calls]


def _in_scan(lane: Any) -> dict[str, bool]:
    return {entry['task_id']: entry['in_scan'] for entry in lane.snapshot()['entries']}


def _held(scene: RestartScene, *culprits: str) -> TreeScanRunner:
    runner = scan_runner(scene, *culprits)
    runner.hold = asyncio.Event()
    return runner


async def _commit_fix(git_ops: GitOps, request: MergeRequest, name: str) -> None:
    """The branch gains a commit replacing ``<name>.txt`` with ``<name>b.txt``."""
    (request.worktree / f'{name}.txt').unlink()
    (request.worktree / f'{name}b.txt').write_text(f'# {name} fixed\n')
    await git_ops.commit(request.worktree, f'Fix {name}')


class TestAScanConvictsTheCulprit:
    """Row 5: the culprit is blocked from its own tree's run, the rest are cleared and land."""

    async def test_the_member_failing_on_its_own_tree_is_blocked_and_the_others_land(
        self, tmp_path: Path,
    ) -> None:
        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH)
        verifier = TreeKeyedVerifier(red_on(T, 'B2'))
        async with scanning(scene, verifier, scan_runner(scene, 'B2')) as run:
            verifier.observe = lambda: {
                entry['task_id']: entry['cleared_at'] for entry in run.lane.snapshot()['entries']
            }
            run.put(*reqs.values())
            outcomes = {name: await run.run.outcome(request) for name, request in reqs.items()}

        assert {name: out.status for name, out in outcomes.items()} == {
            'S': 'done', 'B1': 'done', 'B2': 'blocked', 'B3': 'done',
        }
        b2 = outcomes['B2']
        assert b2.block_category is MergeBlockCategory.POST_MERGE_VERIFY
        assert f'{reqs["B2"].request_id} failed {T}' in b2.reason
        assert chain_items(scene, 'B2') == []
        assert frozenset({'B2.txt'}) not in _verified_trees(verifier)

        (row,) = scan_rows(scene)
        assert row['outcome'] == 'applied'
        assert row['observation_id'] == observation_ids(scene, 'S')[0]
        assert [tree['tree'] for tree in row['trees']] == ['root', 'tip', *_ids(reqs, *_BATCH)]

        tips = tree_tips(scene, 'S')
        after_scan = verifier.calls[1][2]
        assert isinstance(after_scan, dict)
        for name in ('S', 'B1', 'B3'):
            assert after_scan[name] == tips[reqs[name].request_id], name
        landed = {row['request_id']: row['kind'] for row in batch_rows(scene, 'landed')}
        assert {name: landed[reqs[name].request_id] for name in ('S', 'B1', 'B3')} == dict.fromkeys(
            ('S', 'B1', 'B3'), 'cleared',
        )


class TestARedLegIsScanned:
    """Row 21: a batch red on a type-check leg alone is scanned, and the member that broke the leg is blocked."""

    async def test_the_member_failing_the_leg_on_its_own_tree_is_blocked_and_the_others_land(
        self, tmp_path: Path,
    ) -> None:
        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH)
        verifier = TreeKeyedVerifier(red_leg_on(Leg.TYPE, 'B2'))
        type_check = Check(CheckKind.TYPE, 'orchestrator', None)
        async with scanning(scene, verifier, scan_runner(scene, 'B2', check=type_check)) as run:
            run.put(*reqs.values())
            outcomes = {name: await run.run.outcome(request) for name, request in reqs.items()}

        assert {name: out.status for name, out in outcomes.items()} == {
            'S': 'done', 'B1': 'done', 'B2': 'blocked', 'B3': 'done',
        }
        assert outcomes['B2'].block_category is MergeBlockCategory.POST_MERGE_VERIFY
        assert frozenset({'B2.txt'}) not in _verified_trees(verifier)

        (row,) = scan_rows(scene)
        assert row['outcome'] == 'applied'
        scanned = {(s['check']['kind'], s['check']['module']) for tree in row['trees'] for s in tree['statuses']}
        assert scanned == {('type', 'orchestrator')}
        landed = {row['request_id']: row['kind'] for row in batch_rows(scene, 'landed')}
        assert {name: landed[reqs[name].request_id] for name in ('S', 'B1', 'B3')} == dict.fromkeys(
            ('S', 'B1', 'B3'), 'cleared',
        )


class TestARedRunAllMemberIsScanned:
    """A batch red on a run-all member alone is scanned when the project configures the command that runs one."""

    MEMBER = Check(CheckKind.RUN_ALL_MEMBER, None, 'test_boom.sh')

    @staticmethod
    def _settings(member_command: str | None) -> MergeEvidenceConfig:
        return pinned_batch_size(len(_BATCH), scan='on', scan_member_command=member_command)

    async def test_the_request_whose_tree_fails_the_member_is_blocked_and_the_others_are_released_and_land(
        self, tmp_path: Path,
    ) -> None:
        settings = self._settings('ONLY={member} bash suite/run_all.sh')
        scene = deep_scene(tmp_path, merge_evidence=settings)
        reqs = await _requests(scene, *_BATCH)
        verifier = TreeKeyedVerifier(red_member_on('test_boom.sh', 'B2'))
        runner = scan_runner(scene, 'B2', check=self.MEMBER)
        async with scanning(scene, verifier, runner, merge_evidence=settings) as run:
            run.put(*reqs.values())
            outcomes = {name: await run.run.outcome(request) for name, request in reqs.items()}

        assert {name: out.status for name, out in outcomes.items()} == {
            'S': 'done', 'B1': 'done', 'B2': 'blocked', 'B3': 'done',
        }
        assert outcomes['B2'].block_category is MergeBlockCategory.POST_MERGE_VERIFY
        assert f'{reqs["B2"].request_id} failed test_boom.sh' in outcomes['B2'].reason
        assert frozenset({'B2.txt'}) not in _verified_trees(verifier)

        (row,) = scan_rows(scene)
        assert row['outcome'] == 'applied'
        assert {
            (s['check']['kind'], s['check']['test_id']) for tree in row['trees'] for s in tree['statuses']
        } == {('run_all_member', 'test_boom.sh')}
        record = read_merge_scan(row)
        assert record.verdict is not None
        assert dict(record.verdict.members) == {
            reqs[name].request_id: MemberVerdict.CULPRIT if name == 'B2' else MemberVerdict.RELEASED
            for name in _BATCH
        }
        assert len(record.tree_secs) == len(row['trees'])
        assert all(secs > 0 for secs in record.tree_secs)

    async def test_with_no_member_command_the_batch_verifies_alone_and_writes_no_scan_row(
        self, tmp_path: Path,
    ) -> None:
        settings = self._settings(None)
        scene = deep_scene(tmp_path, merge_evidence=settings)
        reqs = await _requests(scene, *_BATCH)
        verifier = TreeKeyedVerifier(red_member_on('test_boom.sh', 'B2'))
        runner = scan_runner(scene, 'B2', check=self.MEMBER)
        async with scanning(scene, verifier, runner, merge_evidence=settings) as run:
            run.put(*reqs.values())
            statuses = await _statuses(run, reqs)

        assert statuses == {'S': 'done', 'B1': 'done', 'B2': 'blocked', 'B3': 'done'}
        assert scan_rows(scene) == []
        (alone,) = batch_rows(scene, 'alone')
        assert alone['reason'] == 'unscannable'
        assert sorted(alone['request_ids']) == sorted(_ids(reqs, *_BATCH))


class TestMembersWaitInScan:
    """Row 26: while a scan runs its members are hidden from every pick, and the merger wakes when it ends."""

    async def test_nothing_is_verified_picked_or_reserved_until_the_scan_ends(self, tmp_path: Path) -> None:
        """While the scan is held, A, X and Y arrive. A's waiter has cancelled
        it, so the merger drops it at dequeue. X and Y then verify as one
        batch, no member in it, and land."""
        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH, awaited_by_workflow=True)
        verifier = TreeKeyedVerifier(red_on(T, 'B2'))
        runner = _held(scene, 'B2')
        assert runner.hold is not None
        async with scanning(scene, verifier, runner) as run:
            run.put(*reqs.values())
            await run.run.reaches(runner.entered, label='the scan under way', unresolved=reqs.values())
            await run.run.until(
                lambda: all(_in_scan(run.lane).get(name) for name in _BATCH),
                label='every member shown in scan', unresolved=reqs.values(),
            )
            abandoned, later, beside = [
                await task_request(scene, name, awaited_by_workflow=True) for name in ('A', 'X', 'Y')
            ]
            abandoned.result.cancel()
            run.put(abandoned, later, beside)
            later_statuses = [(await run.run.outcome(request)).status for request in (later, beside)]
            in_scan = _in_scan(run.lane)
            reservations = run.lane.snapshot()['chain_reservations']
            trees_while_held = _verified_trees(verifier)
            resolved_while_held = [name for name, request in reqs.items() if request.result.done()]
            runner.hold.set()
            statuses = await _statuses(run, reqs)

        assert {name: in_scan.get(name) for name in _BATCH} == dict.fromkeys(_BATCH, True)
        assert later_statuses == ['done', 'done']
        assert reservations == []
        assert len(trees_while_held) == 2
        assert {'X.txt', 'Y.txt'} <= trees_while_held[1]
        assert not trees_while_held[1] & {f'{name}.txt' for name in _BATCH}
        assert resolved_while_held == []
        assert statuses == {'S': 'done', 'B1': 'done', 'B2': 'blocked', 'B3': 'done'}
        (row,) = event_rows(scene, EventType.merge_dequeued, 'X')
        names = {reqs[name].request_id: name for name in _BATCH}
        members = {
            names[entry['request_id']]: (entry['reserved'], entry['in_scan'])
            for entry in row['waiting'] if entry['request_id'] in names
        }
        assert members == dict.fromkeys(_BATCH, (False, True))


class TestTheOwnerIsTheCulprit:
    """Row 29: the owner's conviction is applied once it is requeued into its buffer."""

    async def test_the_owner_is_blocked_without_a_verify_alone(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH)
        async with scanning(scene, TreeKeyedVerifier(red_on(T, 'S')), scan_runner(scene, 'S')) as run:
            run.put(*reqs.values())
            outcomes = {name: await run.run.outcome(request) for name, request in reqs.items()}

        assert {name: out.status for name, out in outcomes.items()} == {
            'S': 'blocked', 'B1': 'done', 'B2': 'done', 'B3': 'done',
        }
        assert outcomes['S'].block_category is MergeBlockCategory.POST_MERGE_VERIFY
        assert chain_items(scene, 'S') == [4]


class TestAMovedCulpritLapses:
    """Row 30: a culprit whose branch moved since the scan is not blocked; it verifies again as new."""

    async def test_a_new_commit_on_the_culprit_lapses_its_conviction(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH)
        runner = _held(scene, 'B2')
        assert runner.hold is not None
        verifier = TreeKeyedVerifier(red_on(T, 'B2'))
        async with scanning(scene, verifier, runner) as run:
            run.put(*reqs.values())
            await run.run.reaches(runner.entered, label='the scan under way', unresolved=reqs.values())
            await _commit_fix(scene.git_ops, reqs['B2'], 'B2')
            runner.hold.set()
            statuses = await _statuses(run, reqs)

        assert statuses == dict.fromkeys(_BATCH, 'done')
        assert [(row['request_id'], row['reason']) for row in batch_rows(scene, 'lapsed')] == [
            (reqs['B2'].request_id, 'moved'),
        ]
        assert any('B2b.txt' in files for files in _verified_trees(verifier))
        assert reqs['B2'].request_id not in {row['request_id'] for row in batch_rows(scene, 'blocked')}


class TestACancelledCulpritLeavesTheLane:
    """6.4: a culprit whose waiter cancels during the scan has its conviction lapse and is dropped at the next pick."""

    async def test_a_culprit_cancelled_in_scan_lapses_and_leaves_its_buffer(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH)
        runner = _held(scene, 'B2')
        assert runner.hold is not None
        culprit = reqs['B2'].request_id
        async with scanning(scene, TreeKeyedVerifier(red_on(T, 'B2')), runner) as run:
            run.put(*reqs.values())
            await run.run.reaches(runner.entered, label='the scan under way', unresolved=reqs.values())
            verdict = run.lane.cancel_request(culprit)
            runner.hold.set()
            others = {name: reqs[name] for name in ('S', 'B1', 'B3')}
            statuses = await _statuses(run, others)
            await run.run.until(
                lambda: not run.lane.batch_state.in_scan(culprit)
                and 'B2' not in {entry['task_id'] for entry in run.lane.snapshot()['entries']},
                label='the cancelled culprit gone from scan and from the lane', unresolved=others.values(),
            )
            pending = dict(run.lane.batch_state.pending_convictions())

        assert verdict.refusal is None
        assert statuses == dict.fromkeys(('S', 'B1', 'B3'), 'done')
        assert pending == {}
        assert [(row['request_id'], row['reason']) for row in batch_rows(scene, 'lapsed')] == [(culprit, 'left')]
        assert culprit not in {row['request_id'] for row in batch_rows(scene, 'blocked')}


def _planted_conviction(scene: RestartScene, recovered: list[MergeRequest], culprit: MergeRequest) -> None:
    """Apply the open scan as another process would have: *culprit* convicted, every other member cleared."""
    state = BatchState(
        store=scene.events('planter'), escalations=escalation_port(RecordingEscalations()),
        settings=scan_on(), now=time.time,
    )
    state.rebuild([r.request_id for r in recovered])
    (scan,) = state.open_scans()
    check = Check(CheckKind.TEST, None, T)
    verdict = ScanVerdict(
        outcome=ScanOutcome.ATTRIBUTED,
        members={
            m.request_id: MemberVerdict.CULPRIT if m.request_id == culprit.request_id else MemberVerdict.CLEARED
            for m in scan.members
        },
        culprit_checks={culprit.request_id: (check,)},
    )
    evidence = FailureEvidence(category='test_failure', cause_hint=T, report=f'planted: {T} failed')
    state.apply_scan(scan.observation_id, verdict, {culprit.request_id: evidence})


class TestAScanSurvivesARestart:
    """Row 40, the scan part: a scan cut off by the process's end runs again, and a pending conviction is applied."""

    async def test_a_killed_scan_runs_again_and_blocks_the_recovered_culprit(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        first = await _requests(scene, *_BATCH)
        held = _held(scene, 'B2')
        await _first_process_ends_while_scanning(scene, first, held, killed)
        assert scan_rows(scene) == []

        again = scan_runner(scene, 'B2')
        lane, _queue, recovered = await scene.restarted(
            run_id='second', verifier=TreeKeyedVerifier(red_on(T, 'B2')), speculation_depth=1,
            remote_runners=[], merge_evidence=scan_on(), scan_runner=again,
        )
        assert sorted(r.task_id for r in recovered) == sorted(_BATCH)
        async with running_lane(lane) as run:
            statuses = {r.task_id: (await run.outcome(r)).status for r in recovered}

        assert statuses == {'S': 'done', 'B1': 'done', 'B2': 'blocked', 'B3': 'done'}
        obs = observation_ids(scene, 'S')[0]
        assert again.calls == ['reclaim', f'run:{obs}']
        assert [row['outcome'] for row in scan_rows(scene)] == ['applied']
        assert chain_items(scene, 'B2') == []

    async def test_a_conviction_pending_at_a_stopped_restart_is_applied_after_it(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        first = await _requests(scene, *_BATCH)
        await _first_process_ends_while_scanning(scene, first, _held(scene, 'B2'), stopped)

        never = _held(scene)
        lane, _queue, recovered = await scene.restarted(
            run_id='second', verifier=TreeKeyedVerifier(red_on(T, 'B2')), speculation_depth=1,
            remote_runners=[], merge_evidence=scan_on(), scan_runner=never,
        )
        culprit = next(r for r in recovered if r.task_id == 'B2')
        _planted_conviction(scene, recovered, culprit)
        async with running_lane(lane) as run:
            statuses = {r.task_id: (await run.outcome(r)).status for r in recovered}

        assert statuses == {'S': 'done', 'B1': 'done', 'B2': 'blocked', 'B3': 'done'}
        assert [call for call in never.calls if call.startswith('run:')] == []
        assert chain_items(scene, 'B2') == []


async def _first_process_ends_while_scanning(
    scene: RestartScene, requests: dict[str, MergeRequest], runner: TreeScanRunner, end: Any,
) -> None:
    """Run a first lane until *runner* (held) scans the red batch, then *end* it."""
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = scene.lane(
        queue, run_id='first', verifier=TreeKeyedVerifier(red_on(T, 'B2')), speculation_depth=1,
        remote_runners=[], merge_evidence=scan_on(), scan_runner=runner,
    )
    run = asyncio.create_task(lane.run())
    for request in requests.values():
        queue.put_nowait(request)
    try:
        await LaneRun(run).reaches(runner.entered, label='the scan under way')
    finally:
        await end(lane, run)


class TestNoScanWithoutScanning:
    """Row 44: scan off, or no scan runner, sends a red batch's members alone as one red set."""

    @pytest.mark.parametrize('scan_settings, with_runner', [
        pytest.param(None, True, id='scan_off'),
        pytest.param(scan_on(), False, id='no_runner'),
    ])
    async def test_the_red_batch_verifies_alone_and_writes_no_scan_row(
        self, tmp_path: Path, scan_settings: Any, with_runner: bool,
    ) -> None:
        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH)
        runner = scan_runner(scene, 'B2') if with_runner else None
        settings: dict[str, Any] = {} if scan_settings is None else {'merge_evidence': scan_settings}
        async with running(scene, TreeKeyedVerifier(red_on(T, 'B2')), scan_runner=runner, **settings) as run:
            run.put(*reqs.values())
            statuses = await _statuses(run, reqs)

        assert statuses == {'S': 'done', 'B1': 'done', 'B2': 'blocked', 'B3': 'done'}
        (row,) = batch_rows(scene, 'alone')
        assert (row['reason'], row['scanning']) == ('unscannable', False)
        assert sorted(row['request_ids']) == sorted(_ids(reqs, *_BATCH))
        assert scan_rows(scene) == []
        assert runner is None or [call for call in runner.calls if call.startswith('run:')] == []


class TestChainSnapshotHidesAScan:
    """Row 49: a request in scan is not chained."""

    async def test_members_of_a_begun_scan_leave_the_chain_snapshot(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path, chain_cap=2)
        reqs = await _requests(scene, 'B1', 'B2')
        async with running(scene, TreeKeyedVerifier(red_on(T))) as run:
            run.lane.halt_admission('hold B1 and B2 in their buffer')
            run.put(*reqs.values())
            await run.run.until(
                lambda: len(_chained(run)) == 2, label='B1 and B2 buffered', unresolved=reqs.values(),
            )
            run.lane.batch_state.begin_scan(_scan_of(reqs['B1'], reqs['B2']))
            after = _chained(run)

        assert after == []


def _chained(run: Running) -> list[str]:
    return [r.request_id for r in run.lane.chain_snapshot()]


def _scan_of(*members: MergeRequest) -> ScanInput:
    return ScanInput(
        observation_id='obs-planted', root_commit='r' * 40, base_commit='r' * 40, tip_commit='t' * 40,
        members=tuple(ScanMember(m.request_id, None, None) for m in members),
        checks=(Check(CheckKind.TEST, None, T),), complete=True,
    )


class TestSnapshotEvidence:
    """The snapshot's evidence block shows whether the lane scans and the scans it holds."""

    async def test_evidence_shows_scanning_and_the_running_scan(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH)
        runner = _held(scene, 'B2')
        assert runner.hold is not None
        async with scanning(scene, TreeKeyedVerifier(red_on(T, 'B2')), runner) as run:
            run.put(*reqs.values())
            await run.run.reaches(runner.entered, label='the scan under way', unresolved=reqs.values())
            evidence = run.lane.snapshot()['evidence']
            runner.hold.set()
            await _statuses(run, reqs)

        assert evidence == {
            'rebuilt_ok': True,
            'scanning': True,
            'scan_queue': [{
                'observation_id': observation_ids(scene, 'S')[0],
                'request_ids': _ids(reqs, *_BATCH),
                'running': True,
            }],
        }

    async def test_evidence_shows_no_scanning_without_a_runner(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        async with running(scene, TreeKeyedVerifier(red_on(T)), merge_evidence=scan_on()) as run:
            await run.run.until(lambda: run.lane.snapshot()['evidence']['rebuilt_ok'] is not None, label='rebuilt')
            evidence = run.lane.snapshot()['evidence']

        assert (evidence['scanning'], evidence['scan_queue']) == (False, [])


class TestAutoOffByTheTreeCost:
    """Row 32: under scan: auto, scanned trees dearer than scan_max_tree_cost turn scanning off.

    A red batch then takes the fallback unscanned, and one L1 asks for scan to be set on or off.
    """

    async def test_a_red_batch_takes_the_fallback_and_one_l1_is_filed(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        seed_scanned_trees(scene, trees=20, tree_secs=1000.0, verify_secs=1000.0)
        reqs = await _requests(scene, *_BATCH)
        escalations = RecordingEscalations(open_once_filed=True)
        async with scanning(
            scene, TreeKeyedVerifier(red_on(T, 'B2')), scan_runner(scene, 'B2'),
            merge_evidence=MergeEvidenceConfig(scan='auto'), escalation_queue=escalations,
        ) as run:
            run.put(*reqs.values())
            statuses = await _statuses(run, reqs)

        assert statuses['B2'] == 'blocked'
        [alone] = batch_rows(scene, 'alone')
        assert (alone['reason'], alone['scanning']) == ('unscannable', False)
        assert sorted(alone['request_ids']) == sorted(_ids(reqs, *_BATCH))
        assert [row['observation_id'] for row in scan_rows(scene)] == ['earlier-red']
        assert len([e for e in escalations.filed if e.task_id == AUTO_OFF_TASK_ID]) == 1
        assert observations(scene, 'S')[0]['rule_plan']['scanning'] is False

    async def test_with_scanning_off_a_batch_of_new_requests_is_smaller(self, tmp_path: Path) -> None:
        """B3 at the rates the plan records (q near 0.14, the dear trees turning auto off):
        a new front over five new requests takes four, where scanning on would take all six."""
        scene = deep_scene(tmp_path, chain_cap=12)
        seed_scanned_trees(scene, trees=20, tree_secs=1000.0, verify_secs=1000.0)
        reqs = await _requests(scene, *_BATCH, 'B4', 'B5')
        async with scanning(
            scene, TreeKeyedVerifier(red_on(T)), scan_runner(scene),
            merge_evidence=MergeEvidenceConfig(scan='auto'), escalation_queue=RecordingEscalations(open_once_filed=True),
        ) as run:
            run.put(*reqs.values())
            statuses = await _statuses(run, reqs)

        assert set(statuses.values()) == {'done'}
        [row] = observations(scene, 'S')
        assert row['rule_plan']['scanning'] is False
        rates, caps = recorded_rates(row['rule_plan']['rates']), Caps.of(MergeEvidenceConfig())
        waiting = [Kind.NEW] * 5
        assert plan_batch(Kind.NEW, waiting, rates, caps=caps, scanning=True).new == 6
        assert plan_batch(Kind.NEW, waiting, rates, caps=caps, scanning=False).new == 4
        assert chain_items(scene, 'S') == [4]
