"""What the known-red book makes of an applied culprit scan (task 12442).

plans/rotating-merge-test-schedule-prd.md §6.12 rows 1-2 and §7 row 23, driven
through ``merge_lane/scan_known_red.py``'s public names. Every ``ScanVerdict``
comes from the engine's own ``culprit_scan.attribute`` over ``TreeRun``s built here.
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence

import pytest
from shared.merge_evidence import Check, CheckKind

from orchestrator.merge_lane.culprit_scan import (
    CheckStatus,
    MemberVerdict,
    ScanInput,
    ScanMember,
    ScanOutcome,
    TreeRun,
    attribute,
)
from orchestrator.merge_lane.scan_known_red import released_by_armed_only

T = Check(kind=CheckKind.TEST, module=None, test_id='tests/test_t.py::test_t')
U = Check(kind=CheckKind.TEST, module=None, test_id='tests/test_u.py::test_u')
V = Check(kind=CheckKind.TEST, module=None, test_id='tests/test_v.py::test_v')
FAIL, PASS, ERROR = CheckStatus.FAIL, CheckStatus.PASS, CheckStatus.ERROR
MEMBERS = ('S', 'B1', 'B2', 'B3')
ROOT = 'c-root'


def scan_of(
    *checks: Check, complete: bool = True, stacked: bool = False, red_test_modules: frozenset[str] = frozenset(),
) -> ScanInput:
    return ScanInput(
        observation_id='obs-23', root_commit=ROOT, base_commit='c-base' if stacked else ROOT, tip_commit='c-tip',
        members=tuple(ScanMember(request_id=m, tip=f'tip-{m}', own_tree=None) for m in MEMBERS),
        checks=checks, complete=complete, red_test_modules=red_test_modules,
    )


def run(
    tree: str, statuses: Mapping[Check, CheckStatus], confirm: Mapping[Check, CheckStatus] | None = None,
) -> TreeRun:
    """A tree's run; by default every check that FAILs fails its confirm too."""
    if confirm is None:
        confirm = {check: FAIL for check, status in statuses.items() if status is FAIL}
    return TreeRun(tree=tree, statuses=statuses, confirm=confirm, failure=None, secs=1.0, problem=None)


def scenario_23_runs(*, root_confirm: CheckStatus = FAIL, b1: TreeRun | None = None) -> list[TreeRun]:
    """The root fails main's T; the tip fails T and U; B2's own tree fails U twice; the others pass U."""
    members = {m: run(m, {U: FAIL} if m == 'B2' else {U: PASS}) for m in MEMBERS}
    if b1 is not None:
        members['B1'] = b1
    return [
        run('root', {T: FAIL, U: PASS}, {T: root_confirm}),
        run('tip', {T: FAIL, U: FAIL}),
        *members.values(),
    ]


def armed_only(scan: ScanInput, runs: Sequence[TreeRun], armed: frozenset[Check]) -> frozenset[str]:
    return released_by_armed_only(scan, runs, attribute(scan, runs), armed)


class TestReleasedByArmedOnly:

    def test_scenario_23_the_members_released_only_by_main_s_armed_t_are_armed_only(self) -> None:
        scan, runs = scan_of(T, U), scenario_23_runs()
        verdict = attribute(scan, runs)
        assert verdict.members == {
            'S': MemberVerdict.RELEASED, 'B1': MemberVerdict.RELEASED, 'B2': MemberVerdict.CULPRIT,
            'B3': MemberVerdict.RELEASED,
        }

        assert released_by_armed_only(scan, runs, verdict, frozenset({T})) == {'S', 'B1', 'B3'}

    @pytest.mark.parametrize(('complete', 'expected'), [(True, set(MEMBERS)), (False, set())])
    def test_a_control_failed_scan_on_main_s_armed_check_is_armed_only_when_complete(
        self, complete: bool, expected: set[str],
    ) -> None:
        scan = scan_of(T, complete=complete)
        runs = [run('root', {T: FAIL}), run('tip', {T: FAIL})]
        assert attribute(scan, runs).outcome is ScanOutcome.CONTROL_FAILED

        assert armed_only(scan, runs, frozenset({T})) == expected

    def test_an_ahead_s_check_beside_armed_t_keeps_every_release_counted(self) -> None:
        scan = scan_of(T, U, stacked=True)
        runs = [run('root', {T: FAIL, U: PASS}), run('base', {T: FAIL, U: FAIL}), run('tip', {T: FAIL, U: FAIL})]

        assert armed_only(scan, runs, frozenset({T})) == set()

    def test_a_main_check_left_unarmed_keeps_every_release_counted(self) -> None:
        scan = scan_of(T, V)
        runs = [run('root', {T: FAIL, V: FAIL}), run('tip', {T: FAIL, V: FAIL})]

        assert armed_only(scan, runs, frozenset({T})) == set()

    def test_a_member_unsure_about_the_live_check_stays_counted(self) -> None:
        scan = scan_of(T, U)
        runs = scenario_23_runs(b1=run('B1', {U: FAIL}, {U: PASS}))

        assert armed_only(scan, runs, frozenset({T})) == {'S', 'B3'}

    def test_a_dropped_check_beside_armed_t_implicates_nobody(self) -> None:
        scan = scan_of(T, V)
        runs = [run('root', {T: FAIL, V: PASS}), run('tip', {T: FAIL, V: PASS})]

        assert armed_only(scan, runs, frozenset({T})) == set(MEMBERS)

    def test_an_unresolved_check_beside_armed_t_keeps_every_release_counted(self) -> None:
        scan = scan_of(T, V)
        runs = [run('root', {T: FAIL}), run('tip', {T: FAIL, V: ERROR})]

        assert armed_only(scan, runs, frozenset({T})) == set()

    def test_nothing_armed_is_never_armed_only(self) -> None:
        scan, runs = scan_of(T, U), scenario_23_runs()

        assert armed_only(scan, runs, frozenset()) == set()
