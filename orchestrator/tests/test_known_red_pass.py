"""A pass over a known red against junit-spelled ids: owned-red withholding and clearing at a landing (task 12439).

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 and §6.13 (K7), §7 row 43. The book holds
its checks in printed node-id spelling, as the arm writes them; a merge verify's failing ids and
main's known-failing baseline are junit-spelled (verify.py::_junit_testcase_id). Both must name
the same check.
"""
from __future__ import annotations

from pathlib import Path

import pytest
from _known_red_fakes import ROOT, BookScene, evidence, make_book
from _merge_test_schedule_fixtures import SchedRepo
from shared.merge_evidence import Check, CheckKind

from orchestrator.flake_ledger import FlakeCallSite, FlakeSuppression, FlakeVerdict
from orchestrator.known_red_wire import WireCover
from orchestrator.merge_known_red_config import KnownRedMode
from orchestrator.merge_lane.known_red import ArmSource
from orchestrator.merge_lane.known_red_arm import KnownRedHandles, LogControls
from orchestrator.merge_lane.known_red_pass import clear_at_landing, unowned_ids, verdict_of
from orchestrator.merge_lane.root_control import FileCheck
from orchestrator.verify import VerifyResult
from orchestrator.verify_evidence import Leg, UnitOutcome, UnitTier, VerifyUnit, module_leg_name

MODULE = 'orchestrator'
T_FILE = f'{MODULE}/tests/test_t.py'
T_CHECK = FileCheck(Check(CheckKind.TEST, None, 'tests/test_t.py::test_t'), T_FILE)
T_JUNIT = 'tests.test_t::test_t'
U_JUNIT = 'tests.test_u::test_u'


async def _armed(tmp_path: Path) -> tuple[BookScene, KnownRedHandles]:
    book_scene = await make_book(tmp_path / 'book', mode='on')
    await book_scene.book.arm(
        [T_CHECK], first_red_sha=ROOT, source=ArmSource.ROOT_CONTROL, evidence=evidence([T_CHECK], ROOT),
    )
    return book_scene, KnownRedHandles(book_scene.book, LogControls(set()))


def _flake_suppressed_pass_still_naming_t() -> VerifyResult:
    """A pass the flake gate confirmed, whose junit report still names T under its module."""
    return VerifyResult(
        passed=True, test_output='', lint_output='', type_output='', summary='flake suppressed',
        category='merge_flake_suppressed',
        failing_test_ids=[T_JUNIT], failing_test_ids_by_module={MODULE: [T_JUNIT]},
        failing_leg_categories=['test_failure'], incomplete_causes=[],
        units=(VerifyUnit(module_leg_name(MODULE, Leg.TEST), UnitTier.MODULE, None, UnitOutcome.RAN_RED),),
        flake_suppression=FlakeSuppression(
            verdict=FlakeVerdict.passes_in_isolation, test_ids=('tests/test_v.py::test_v',),
            observed_at='2026-12-24T00:00:00+00:00', call_site=FlakeCallSite.merge_gate, runner='local',
            psi_cpu_some10=None, unconfirmable_reason=None,
        ),
        known_red_cover=WireCover(root_sha=ROOT, checks=(T_CHECK.covered,)),
    )


@pytest.mark.asyncio
async def test_scenario_43_a_junit_spelled_baseline_id_of_an_owned_red_does_not_withhold(tmp_path: Path) -> None:
    _book_scene, handles = await _armed(tmp_path)

    assert unowned_ids(handles, frozenset({T_JUNIT, U_JUNIT}), mode=KnownRedMode.ON) == {U_JUNIT}


@pytest.mark.asyncio
async def test_scenario_43_outside_mode_on_an_owned_red_still_withholds(tmp_path: Path) -> None:
    _book_scene, handles = await _armed(tmp_path)

    for mode in (KnownRedMode.LOG, KnownRedMode.OFF):
        assert unowned_ids(handles, frozenset({T_JUNIT, U_JUNIT}), mode=mode) == {T_JUNIT, U_JUNIT}


@pytest.mark.asyncio
@pytest.mark.medium  # a real tmp repo: clearing runs git ls-tree
async def test_a_junit_spelled_still_failing_check_does_not_clear_at_its_landing(tmp_path: Path) -> None:
    book_scene, handles = await _armed(tmp_path)
    repo = SchedRepo.init(tmp_path / 'repo', {T_FILE: 'def test_t(): assert False\n'})
    tested = repo.head()

    verdict = verdict_of(_flake_suppressed_pass_still_naming_t(), tested)
    await clear_at_landing(handles, verdict, repo=repo.root, moved_sha=tested, walk_completed=True)

    assert [entry.check for entry in book_scene.book.open()] == [T_CHECK]
