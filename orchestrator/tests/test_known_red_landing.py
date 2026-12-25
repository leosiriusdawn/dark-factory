"""Known reds at a landing: the re-read before the advance, and clearing by the landed verdict (task 12439).

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 and §6.13 (K6, K7), §7 rows 25, 28, 35 and 44.
A pass over a known red lands only while the book still holds every check it passed over; a cleared
entry voids it and the request is requeued unblamed. A landing clears the open entries its verdict
reported passing, only when the walk completed and the landed tip is the commit the verdict tested.
Driven through running lanes (``_batch_state_scene.py``) over a real tmp repo whose main holds the
checks' test files, with the book from ``_known_red_fakes.make_book`` and every read a public one.
"""
from __future__ import annotations

import dataclasses
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from _batch_state_scene import (
    HoldingTreeVerifier,
    deep_scene,
    first_verdict,
    nth_call,
    running,
    task_request,
)
from _known_red_fakes import BookScene, evidence, make_book
from _merge_lane_fakes import RestartScene, TreeKeyedVerifier, passes
from _scan_scene import T, event_rows, holding, red_result, verifies
from _scene_git import commit
from shared.merge_evidence import Check, CheckKind

from orchestrator.event_store import EventType
from orchestrator.merge_known_red_config import KnownRedMode, MergeKnownRedConfig
from orchestrator.merge_lane.known_red import ArmSource, ClearReason
from orchestrator.merge_lane.root_control import FileCheck
from orchestrator.verify import VerifyResult
from orchestrator.verify_evidence import Leg, UnitOutcome, UnitTier, VerifyUnit, module_leg_name

MODULE = 'orchestrator'
W = 'tests/test_w.py::test_w'
F_FILE = f'{MODULE}/tests/test_t.py'
G_FILE = f'{MODULE}/tests/test_w.py'
T_CHECK = FileCheck(Check(CheckKind.TEST, None, T), F_FILE)
W_CHECK = FileCheck(Check(CheckKind.TEST, None, W), G_FILE)
NON_COLLECTING = FileCheck(Check(CheckKind.TEST, None, 'tests/test_f.py'), f'{MODULE}/tests/test_f.py')
GONE = FileCheck(Check(CheckKind.TEST, None, 'tests/test_gone.py::test_gone'), f'{MODULE}/tests/test_gone.py')
_TEST_FILES = {
    F_FILE: 'def test_t(): pass\n', G_FILE: 'def test_w(): pass\n', NON_COLLECTING.file: 'import nothing_here\n',
}


def _listed(check: FileCheck) -> dict[str, str]:
    return {'file': check.file, 'test_id': check.test_id}


def _green_reporting() -> VerifyResult:
    """A pass whose ``orchestrator`` test leg ran and wrote a report."""
    return VerifyResult(
        passed=True, test_output='', lint_output='', type_output='', summary='green',
        failing_test_ids=[], failing_test_ids_by_module={MODULE: []}, failing_leg_categories=[], incomplete_causes=[],
        units=(VerifyUnit(module_leg_name(MODULE, Leg.TEST), UnitTier.MODULE, None, UnitOutcome.RAN_GREEN),),
    )


def _red_on(*test_ids: str) -> VerifyResult:
    """A complete test-failure red of ``orchestrator`` on *test_ids*: what a cover may subtract from (K4)."""
    return dataclasses.replace(
        red_result(*test_ids), category='test_failure', failing_leg_categories=['test_failure'], incomplete_causes=[],
    )


def _always(result: VerifyResult):
    return lambda files: result


async def _scene(tmp_path: Path, **overrides: Any) -> RestartScene:
    """A mode-on lane scene whose main holds the checks' test files."""
    scene = deep_scene(tmp_path / 'lane', merge_known_red=MergeKnownRedConfig(mode=KnownRedMode.ON), **overrides)
    commit(scene.config.project_root, 'Add the known-red test files', _TEST_FILES)
    return scene


async def _armed(tmp_path: Path, scene: RestartScene, *checks: FileCheck, **arm: Any) -> BookScene:
    book_scene = await make_book(tmp_path / 'book', mode='on')
    root = await scene.git_ops.get_main_sha()
    await book_scene.book.arm(
        list(checks), first_red_sha=root, source=ArmSource.ROOT_CONTROL, evidence=evidence(list(checks), root), **arm,
    )
    return book_scene


def _cleared(book_scene: BookScene) -> list[tuple[str, str, str | None, str | None]]:
    """``(file, reason, by, moved_sha)`` of each cleared row, oldest first."""
    return [
        (data['file'], data['reason'], data['by'], data['moved_sha']) for _task, data in book_scene.events('cleared')
    ]


def _open_checks(book_scene: BookScene) -> list[FileCheck]:
    return [entry.check for entry in book_scene.book.open()]


@pytest.mark.asyncio
@pytest.mark.medium  # a real tmp repo: the scene runs git
class TestScenario35:
    async def test_scenario_35_a_the_fix_task_s_landing_clears_its_check(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, chain_cap=1)
        book_scene = await _armed(tmp_path, scene, T_CHECK, fix_task_id='X')
        request = await task_request(scene, 'X')

        async with running(scene, TreeKeyedVerifier(_always(_green_reporting())), known_red_book=book_scene.book) as run:
            run.put(request)
            outcome = await run.run.outcome(request)

        landed = await scene.git_ops.get_main_sha()
        assert outcome.status == 'done'
        assert _cleared(book_scene) == [(F_FILE, ClearReason.PASSED_AT_LANDING.value, 'lane', landed)]
        assert _open_checks(book_scene) == []

    async def test_scenario_35_b_a_pass_over_a_check_cleared_before_its_landing_is_requeued_unblamed(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, chain_cap=1)
        book_scene = await _armed(tmp_path, scene, T_CHECK)
        request = await task_request(scene, 'R5')
        scheduler = MagicMock()
        verifier = HoldingTreeVerifier(
            first_verdict(_red_on(T), _always(passes().result)), hold=nth_call(1, holding('R5')),
        )

        async with running(scene, verifier, known_red_book=book_scene.book, scheduler=scheduler) as run:
            run.put(request)
            await run.run.reaches(verifier.entered, label="R5's verify over T", unresolved=(request,))
            await book_scene.book.clear(
                T_CHECK, reason=ClearReason.OPERATOR, by='operator', note='fixed by a direct commit',
            )
            verifier.release.set()
            outcome = await run.run.outcome(request)

        assert outcome.status == 'done'
        rows = verifies(scene, 'R5')
        assert [row['over_known_red']['checks'] for row in rows] == [[_listed(T_CHECK)], []]
        assert event_rows(scene, EventType.merge_main_red_release) == []
        assert [call for call in scheduler.mock_calls if 'status' in call[0] or 'update' in call[0]] == []


    async def test_a_pass_over_t_still_lands_when_another_covered_entry_clears_meanwhile(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, chain_cap=1)
        book_scene = await _armed(tmp_path, scene, T_CHECK, W_CHECK)
        request = await task_request(scene, 'R6')
        verifier = HoldingTreeVerifier(
            first_verdict(_red_on(T), _always(passes().result)), hold=nth_call(1, holding('R6')),
        )

        async with running(scene, verifier, known_red_book=book_scene.book) as run:
            run.put(request)
            await run.run.reaches(verifier.entered, label="R6's verify over T", unresolved=(request,))
            await book_scene.book.clear(W_CHECK, reason=ClearReason.OPERATOR, by='operator', note='W fixed')
            verifier.release.set()
            outcome = await run.run.outcome(request)

        assert outcome.status == 'done'
        assert [row['over_known_red']['checks'] for row in verifies(scene, 'R6')] == [[_listed(T_CHECK)]]
        assert T_CHECK in _open_checks(book_scene)


@pytest.mark.asyncio
@pytest.mark.medium  # a real tmp repo: the scene runs git
class TestClearingAtALanding:
    async def test_scenario_28_the_fixed_check_clears_while_the_subtracted_one_stays(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, chain_cap=1)
        book_scene = await _armed(tmp_path, scene, T_CHECK, W_CHECK)
        request = await task_request(scene, 'FIX')

        async with running(scene, TreeKeyedVerifier(_always(_red_on(W))), known_red_book=book_scene.book) as run:
            run.put(request)
            outcome = await run.run.outcome(request)

        landed = await scene.git_ops.get_main_sha()
        assert outcome.status == 'done'
        assert verifies(scene, 'FIX')[-1]['over_known_red']['checks'] == [_listed(W_CHECK)]
        assert _cleared(book_scene) == [(F_FILE, ClearReason.PASSED_AT_LANDING.value, 'lane', landed)]
        assert _open_checks(book_scene) == [W_CHECK]

    async def test_scenario_25_a_check_that_does_not_collect_clears_at_a_reporting_landing(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, chain_cap=1)
        book_scene = await _armed(tmp_path, scene, NON_COLLECTING, collects=False)
        request = await task_request(scene, 'R')

        async with running(scene, TreeKeyedVerifier(_always(_green_reporting())), known_red_book=book_scene.book) as run:
            run.put(request)
            assert (await run.run.outcome(request)).status == 'done'

        assert [(file, reason) for file, reason, _by, _sha in _cleared(book_scene)] == [
            (NON_COLLECTING.file, ClearReason.PASSED_AT_LANDING.value),
        ]

    async def test_a_check_whose_file_is_gone_from_the_landed_tree_clears_absent(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, chain_cap=1)
        book_scene = await _armed(tmp_path, scene, GONE)
        request = await task_request(scene, 'R')

        async with running(scene, TreeKeyedVerifier(_always(_green_reporting())), known_red_book=book_scene.book) as run:
            run.put(request)
            assert (await run.run.outcome(request)).status == 'done'

        landed = await scene.git_ops.get_main_sha()
        assert _cleared(book_scene) == [(GONE.file, ClearReason.ABSENT_AT_LANDING.value, 'lane', landed)]

    async def test_scenario_44_a_walk_that_stops_early_clears_nothing_at_its_partial_landing(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, chain_cap=2, advance_fails_at=2)
        book_scene = await _armed(tmp_path, scene, T_CHECK)
        requests = [await task_request(scene, name) for name in ('A', 'B')]

        async with running(scene, TreeKeyedVerifier(_always(_green_reporting())), known_red_book=book_scene.book) as run:
            run.put(*requests)
            statuses = [(await run.run.outcome(request)).status for request in requests]

        landed = await scene.git_ops.get_main_sha()
        assert statuses == ['done', 'done']
        assert _cleared(book_scene) == [(F_FILE, ClearReason.PASSED_AT_LANDING.value, 'lane', landed)]

    async def test_a_done_fix_task_clears_nothing(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, chain_cap=1)
        book_scene = await _armed(tmp_path, scene, T_CHECK, fix_task_id='1001')
        book_scene.owners.statuses['1001'] = 'done'

        await book_scene.book.tick(book_scene.clock.advance(seconds=60))

        assert _open_checks(book_scene) == [T_CHECK]
        assert _cleared(book_scene) == []
