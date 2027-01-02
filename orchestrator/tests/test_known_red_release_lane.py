"""A release reaching the lane: the owner is requeued unblamed and verified again over the known red (task 12439).

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 and §6.13, §7 rows 18, 22, 31 and 46. In mode
on, a red whose every failing check fails twice on the root is a ``MainRedRelease``: no outcome, no
status write, no escalation, no dry run and nobody made alone; the owner goes back to the queue, and its
next verify passes over the armed checks. Driven through running lanes (``_batch_state_scene.py``) over
a real tmp repo, with the root control a fake (``_known_red_fakes.py``) and every read a public one:
request futures, the lane snapshot, the escalation fakes, the verifier's records and the events db.
"""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from _batch_state_scene import (
    HoldingTreeVerifier,
    batch_rows,
    chain_items,
    nth_call,
    running,
    task_request,
)
from _known_red_fakes import ByCheckRunner, GatedRunner, evidence, make_book
from _known_red_lane_scene import T_CHECK, T_LISTED, U, on_scene, red_on_t, releases, scenario_23
from _merge_lane_fakes import (
    LaneRun,
    ProcessEnd,
    RecordingEscalations,
    TreeKeyedVerifier,
    killed,
    passes,
    pinned_batch_size,
    running_lane,
    stopped,
)
from _scan_scene import T, event_rows, holding, scan_rows, scan_runner, scanning, verifies

from orchestrator.event_store import EventType
from orchestrator.merge_known_red_config import MergeKnownRedConfig
from orchestrator.merge_lane.known_red import ArmSource
from orchestrator.merge_lane.pipeline_items import InflightStatus, InflightVerifyResult


def _status_writes(scheduler: MagicMock) -> list[Any]:
    return [call for call in scheduler.mock_calls if 'status' in call[0] or 'update' in call[0]]


class TestReleaseStatus:
    def test_a_release_result_constructs(self) -> None:
        result = InflightVerifyResult(outcome=None, merge_wt=None, status=InflightStatus.MAIN_RED_RELEASE)

        assert result.status is InflightStatus.MAIN_RED_RELEASE

    def test_a_predispatch_status_is_still_refused(self) -> None:
        with pytest.raises(ValueError):
            InflightVerifyResult(outcome=None, merge_wt=None, status=InflightStatus.REQUEUED_PREDISPATCH)


@pytest.mark.asyncio
@pytest.mark.medium  # a real tmp repo: the scene runs git
class TestScenario18:
    async def test_scenario_18_a_red_only_on_main_s_check_is_released_then_passes_over_it(
        self, tmp_path: Path,
    ) -> None:
        scene = on_scene(tmp_path / 'lane', chain_cap=1)
        book = (await make_book(tmp_path / 'book', mode='on')).book
        runner = ByCheckRunner(failing={T})
        escalations = RecordingEscalations()
        scheduler = MagicMock()
        request = await task_request(scene, 'R')
        verifier = HoldingTreeVerifier(red_on_t(holding('R')), hold=nth_call(2, holding('R')))

        async with running(
            scene, verifier, known_red_book=book, root_control_run=runner,
            escalation_queue=escalations, scheduler=scheduler,
        ) as run:
            run.put(request)
            await run.run.reaches(verifier.entered, label="R's verify after its release", unresolved=(request,))
            resolved_by_release = request.result.done()
            released = releases(scene)
            verifier.release.set()
            outcome = await run.run.outcome(request)

        assert resolved_by_release is False
        ((release,),) = (released,)
        assert (release['request_id'], release['task_id'], release['source']) == (
            request.request_id, 'R', ArmSource.ROOT_CONTROL.value,
        )
        assert release['checks'] == [T_LISTED]
        assert escalations.filed == []
        assert verifier.investigations == []
        assert _status_writes(scheduler) == []
        assert batch_rows(scene, 'alone') == []
        rows = verifies(scene, 'R')
        assert len(rows) == 2
        assert rows[0]['over_known_red']['checks'] == []
        assert rows[1]['over_known_red']['checks'] == [T_LISTED]
        assert outcome.status == 'done'


@pytest.mark.asyncio
@pytest.mark.medium  # a real tmp repo: the scene runs git
class TestScenario22:
    async def test_scenario_22_a_red_chain_released_makes_nobody_alone_and_lands_over_t(
        self, tmp_path: Path,
    ) -> None:
        scene = on_scene(tmp_path / 'lane', chain_cap=3, merge_evidence=pinned_batch_size(3, scan='off'))
        book = (await make_book(tmp_path / 'book', mode='on')).book
        names = ('A', 'B', 'C')
        requests = [await task_request(scene, name) for name in names]
        verifier = TreeKeyedVerifier(red_on_t(holding(*names)))

        async with running(
            scene, verifier, known_red_book=book, root_control_run=ByCheckRunner(failing={T}),
        ) as run:
            run.put(*requests)
            outcomes = {request.task_id: (await run.run.outcome(request)).status for request in requests}

        assert [entry.check for entry in book.open()] == [T_CHECK]
        assert len(releases(scene)) == 1
        assert batch_rows(scene, 'alone') == []
        assert batch_rows(scene, 'blocked') == []
        assert outcomes == dict.fromkeys(names, 'done')
        rows = event_rows(scene, EventType.merge_verify)
        assert [(row['chain_items'], row['over_known_red']['checks']) for row in rows] == [(3, []), (3, [T_LISTED])]


@pytest.mark.asyncio
@pytest.mark.medium  # a real tmp repo: the scene runs git
class TestScenario46:
    async def test_scenario_46_the_fix_task_s_own_check_is_never_covered_and_blames_it(
        self, tmp_path: Path,
    ) -> None:
        scene = on_scene(tmp_path / 'lane', chain_cap=3)
        book_scene = await make_book(tmp_path / 'book', mode='on')
        root = await scene.git_ops.get_main_sha()
        await book_scene.book.arm(
            [T_CHECK], first_red_sha=root, source=ArmSource.ROOT_CONTROL, evidence=evidence([T_CHECK], root),
            fix_task_id='X',
        )
        requests = {name: await task_request(scene, name) for name in ('X', 'A', 'B')}
        verifier = TreeKeyedVerifier(red_on_t(holding('X')))
        runner = ByCheckRunner(failing={T})

        async with scanning(
            scene, verifier, scan_runner(scene, 'X'), merge_evidence=pinned_batch_size(3, scan='on'),
            known_red_book=book_scene.book, root_control_run=runner,
        ) as run:
            run.put(*requests.values())
            outcomes = {name: await run.run.outcome(request) for name, request in requests.items()}

        assert verifies(scene, 'X')[0]['over_known_red']['checks'] == []
        assert outcomes['X'].status == 'blocked'
        assert T in outcomes['X'].reason
        assert (outcomes['A'].status, outcomes['B'].status) == ('done', 'done')
        assert releases(scene) == []
        assert runner.calls == []
        assert [entry.check for entry in book_scene.book.open()] == [T_CHECK]


@pytest.mark.asyncio
@pytest.mark.medium  # a real tmp repo: the scene runs git
class TestARedTheScanTakes:
    async def test_a_batch_red_on_an_unowned_check_is_scanned_with_no_root_control(self, tmp_path: Path) -> None:
        scene = on_scene(tmp_path / 'lane', chain_cap=3)
        book = (await make_book(tmp_path / 'book', mode='on')).book
        requests = {name: await task_request(scene, name) for name in ('X', 'A', 'B')}
        verifier = TreeKeyedVerifier(red_on_t(holding('X')))
        runner = ByCheckRunner(failing={T})

        async with scanning(
            scene, verifier, scan_runner(scene, 'X'), merge_evidence=pinned_batch_size(3, scan='on'),
            known_red_book=book, root_control_run=runner,
        ) as run:
            run.put(*requests.values())
            outcomes = {name: await run.run.outcome(request) for name, request in requests.items()}

        assert runner.calls == []
        assert releases(scene) == []
        assert book.open() == ()
        assert outcomes['X'].status == 'blocked'
        assert 'a culprit scan of a red batch' in outcomes['X'].reason
        assert (outcomes['A'].status, outcomes['B'].status) == ('done', 'done')

    async def test_a_batch_red_the_full_scan_queue_cannot_take_is_released_by_the_control(
        self, tmp_path: Path,
    ) -> None:
        scene = on_scene(tmp_path / 'lane', chain_cap=3)
        book = (await make_book(tmp_path / 'book', mode='on')).book
        names = ('A', 'B', 'C')
        requests = {name: await task_request(scene, name) for name in names}
        verifier = TreeKeyedVerifier(red_on_t(holding(*names)))
        runner = ByCheckRunner(failing={T})

        async with scanning(
            scene, verifier, scan_runner(scene, 'A'),
            merge_evidence=pinned_batch_size(3, scan='on', scan_queue_max=0),
            known_red_book=book, root_control_run=runner,
        ) as run:
            run.put(*requests.values())
            outcomes = {name: (await run.run.outcome(request)).status for name, request in requests.items()}

        assert runner.calls != []
        assert [row['source'] for row in releases(scene)] == [ArmSource.ROOT_CONTROL.value]
        assert batch_rows(scene, 'alone') == []
        assert outcomes == dict.fromkeys(names, 'done')


@pytest.mark.asyncio
@pytest.mark.medium  # a real tmp repo: the scene runs git
class TestScenario23:
    async def test_scenario_23_a_batch_red_on_main_s_t_and_a_member_s_u_arms_t_from_the_scan_and_lands_the_rest(
        self, tmp_path: Path,
    ) -> None:
        ran = await scenario_23(tmp_path)

        assert ran.control.calls == []
        assert [(entry.check, entry.armed_by) for entry in ran.book.open()] == [(T_CHECK, ArmSource.SCAN)]
        assert [row['probe'] for row in scan_rows(ran.scene)] == [False]
        assert ran.outcomes['C'].status == 'blocked'
        assert U in ran.outcomes['C'].reason
        landed = ('A', 'B', 'D')
        assert {name: ran.outcomes[name].status for name in landed} == dict.fromkeys(landed, 'done')
        assert batch_rows(ran.scene, 'alone') == []
        released = [row['request_id'] for row in releases(ran.scene) if row['source'] == ArmSource.SCAN.value]
        assert sorted(released) == sorted(ran.requests[name].request_id for name in landed)


@pytest.mark.asyncio
@pytest.mark.medium  # a real tmp repo: the scene runs git
class TestScenario31:
    async def test_scenario_31_an_armed_check_survives_a_restart_and_files_one_fix_task(
        self, tmp_path: Path,
    ) -> None:
        scene = on_scene(tmp_path / 'lane', chain_cap=1)
        book_scene = await make_book(tmp_path / 'book', mode='on')
        root = await scene.git_ops.get_main_sha()
        await book_scene.book.arm(
            [T_CHECK], first_red_sha=root, source=ArmSource.ROOT_CONTROL, evidence=evidence([T_CHECK], root),
        )
        book = await book_scene.reopen()
        assert [entry.check for entry in book.open()] == [T_CHECK]
        request = await task_request(scene, 'R')

        async with running(
            scene, TreeKeyedVerifier(red_on_t(holding('R'))), known_red_book=book,
            root_control_run=ByCheckRunner(failing={T}),
        ) as run:
            run.put(request)
            outcome = await run.run.outcome(request)

        assert outcome.status == 'done'
        assert verifies(scene, 'R')[-1]['over_known_red']['checks'] == [T_LISTED]
        wait = MergeKnownRedConfig(**book_scene.settings).fix_filing_wait_secs
        await book.tick(book_scene.clock.advance(seconds=wait + 1))
        await book.tick(book_scene.clock.advance(seconds=1))
        assert len(book_scene.filer.breaks) == 1

    @pytest.mark.parametrize('end', [pytest.param(killed, id='killed'), pytest.param(stopped, id='stopped')])
    async def test_scenario_31_a_control_interrupted_by_a_restart_leaves_the_request_waiting(
        self, tmp_path: Path, end: ProcessEnd,
    ) -> None:
        scene = on_scene(tmp_path / 'lane', chain_cap=1)
        book = (await make_book(tmp_path / 'book', mode='on')).book
        request = await task_request(scene, 'R')
        gated = GatedRunner()
        queue: asyncio.Queue[Any] = asyncio.Queue()
        first = scene.lane(
            queue, run_id='first', verifier=TreeKeyedVerifier(red_on_t(holding('R'))), speculation_depth=1,
            remote_runners=[], known_red_book=book, root_control_run=gated,
        )
        task = asyncio.create_task(first.run())
        queue.put_nowait(request)
        try:
            await LaneRun(task).reaches(gated.entered, label="R's control held on the root")
        finally:
            await end(first, task)
        verified_before = len(chain_items(scene, 'R'))

        lane, _, recovered = await scene.restarted(
            run_id='second', verifier=TreeKeyedVerifier(lambda files: passes().result), speculation_depth=1,
            remote_runners=[],
        )
        assert [r.request_id for r in recovered] == [request.request_id]
        async with running_lane(lane) as run:
            outcome = await run.outcome(recovered[0])

        assert outcome.status == 'done'
        assert len(chain_items(scene, 'R')) == verified_before + 1
        assert releases(scene) == []
