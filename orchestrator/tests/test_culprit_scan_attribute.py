"""The culprit scan's input, live checks and pure verdict: ``scan_input``, ``live_checks`` and ``attribute``.

plans/merge-pool-batches-prd.md §6.3 "Attributing": the outcome table, the
four member rules in order, and invariants N1, N2 (exhaustively over a small
stacked scan) and N4. No git and no pytest: every ``TreeRun`` is built here.
"""

from __future__ import annotations

import itertools
from collections.abc import Mapping, Sequence

import pytest
from shared.merge_evidence import Check, CheckKind, FailingChecks, ScanBlocker

from orchestrator.merge_lane import tested_tree
from orchestrator.merge_lane.culprit_scan import (
    CheckStatus,
    MemberVerdict,
    ScanInput,
    ScanInputViolation,
    ScanMember,
    ScanOutcome,
    TreeProblem,
    TreeRun,
    attribute,
    live_checks,
    scan_input,
)

T = Check(kind=CheckKind.TEST, module=None, test_id='pkg/tests/test_probe.py::test_t')
U = Check(kind=CheckKind.TEST, module=None, test_id='pkg/tests/test_probe.py::test_u')
PASS, FAIL, ABSENT, ERROR = CheckStatus.PASS, CheckStatus.FAIL, CheckStatus.ABSENT, CheckStatus.ERROR
CULPRIT, CLEARED, RELEASED, FALLBACK = (
    MemberVerdict.CULPRIT, MemberVerdict.CLEARED, MemberVerdict.RELEASED, MemberVerdict.FALLBACK,
)


def _scan(
    members: Sequence[str] = ('m1', 'm2', 'm3', 'm4'),
    *,
    checks: Sequence[Check] = (T,),
    stacked: bool = False,
    complete: bool = True,
) -> ScanInput:
    return ScanInput(
        observation_id='obs-1',
        root_commit='c-root',
        base_commit='c-base' if stacked else 'c-root',
        tip_commit='c-tip',
        members=tuple(ScanMember(request_id=m, tip=f'tip-{m}', own_tree=None) for m in members),
        checks=tuple(checks),
        complete=complete,
    )


def _run(
    tree: str,
    statuses: Mapping[Check, CheckStatus],
    confirm: Mapping[Check, CheckStatus] | None = None,
    *,
    problem: TreeProblem | None = None,
) -> TreeRun:
    """A tree's run; by default every check that FAILs fails its confirm too."""
    if confirm is None:
        confirm = {check: FAIL for check, status in statuses.items() if status is FAIL}
    return TreeRun(
        tree=tree, statuses=statuses, confirm=confirm, failure=None, secs=1.0, problem=problem,
    )


def _controls(
    root: Mapping[Check, CheckStatus],
    tip: Mapping[Check, CheckStatus],
    base: Mapping[Check, CheckStatus] | None = None,
) -> list[TreeRun]:
    runs = [_run('root', root)]
    if base is not None:
        runs.append(_run('base', base))
    return [*runs, _run('tip', tip)]


def _members(passing: Sequence[str], **runs: TreeRun) -> list[TreeRun]:
    return [*(_run(m, {T: PASS}) for m in passing), *runs.values()]


# ---------------------------------------------------------------------------
# The input
# ---------------------------------------------------------------------------


class TestScanInputInvariants:
    @pytest.mark.parametrize(
        ('change', 'named'),
        [
            ({'observation_id': ''}, 'observation_id'),
            ({'members': ()}, 'members'),
            ({'checks': ()}, 'checks'),
            ({'root_commit': ''}, 'root_commit'),
            ({'base_commit': ''}, 'base_commit'),
            ({'tip_commit': ''}, 'tip_commit'),
        ],
    )
    def test_an_empty_field_is_refused_by_name(self, change: dict, named: str) -> None:
        fields = {
            'observation_id': 'obs', 'root_commit': 'r', 'base_commit': 'r', 'tip_commit': 't',
            'members': (ScanMember('m1', 'tip', None),), 'checks': (T,), 'complete': True,
        }
        fields.update(change)
        with pytest.raises(ScanInputViolation) as caught:
            ScanInput(**fields)
        assert named in str(caught.value)

    def test_a_request_listed_twice_is_refused(self) -> None:
        with pytest.raises(ScanInputViolation) as caught:
            _scan(('m1', 'm2', 'm1'))
        assert 'm1' in str(caught.value)

    @pytest.mark.parametrize('control', ['root', 'base', 'tip'])
    def test_a_member_named_as_a_control_tree_is_refused(self, control: str) -> None:
        with pytest.raises(ScanInputViolation) as caught:
            _scan(('m1', control))
        assert repr(control) in str(caught.value)

    def test_the_violation_is_a_value_error(self) -> None:
        assert issubclass(ScanInputViolation, ValueError)


def _tested_tree(*, stacked: bool) -> tested_tree.TestedTree:
    built_on = (tested_tree.TreeMember('r-x', 'x', 'c-x', 'tip-x', own=False),) if stacked else ()
    own = (
        tested_tree.TreeMember('r-a', 'a', 'c-a', 'tip-a', own=True),
        tested_tree.TreeMember('r-b', 'b', 'c-b', 'tip-b', own=True),
    )
    return tested_tree.TestedTree(
        base_commit='c-x' if stacked else 'c-root', root_commit='c-root', members=built_on + own,
    )


class TestScanInputFromATestedTree:
    def test_a_batch_on_main_gives_the_owner_its_merge_commit_as_its_tree(self) -> None:
        failing = FailingChecks(checks=(T, U), complete=False, blocker=None)

        scan = scan_input('obs-9', _tested_tree(stacked=False), failing, red_test_modules=frozenset({'pkg'}))

        assert scan == ScanInput(
            observation_id='obs-9',
            root_commit='c-root',
            base_commit='c-root',
            tip_commit='c-b',
            members=(ScanMember('r-a', 'tip-a', 'c-a'), ScanMember('r-b', 'tip-b', None)),
            checks=(T, U),
            complete=False,
            red_test_modules=frozenset({'pkg'}),
            tree_task_ids=frozenset({'a', 'b'}),
        )

    def test_a_stacked_batch_names_the_built_on_task_beside_its_own(self) -> None:
        failing = FailingChecks(checks=(T,), complete=True, blocker=None)

        assert scan_input('obs-9', _tested_tree(stacked=True), failing).tree_task_ids == frozenset({'x', 'a', 'b'})

    def test_a_stacked_batch_gives_no_member_its_own_tree(self) -> None:
        failing = FailingChecks(checks=(T,), complete=True, blocker=None)

        scan = scan_input('obs-9', _tested_tree(stacked=True), failing)

        assert scan.base_commit == 'c-x'
        assert scan.root_commit == 'c-root'
        assert scan.members == (ScanMember('r-a', 'tip-a', None), ScanMember('r-b', 'tip-b', None))

    def test_a_tree_with_no_root_is_refused(self) -> None:
        tree = tested_tree.TestedTree(
            base_commit='c-elsewhere', root_commit=None,
            members=(tested_tree.TreeMember('r-a', 'a', 'c-a', 'tip-a', own=True),),
        )
        with pytest.raises(ScanInputViolation) as caught:
            scan_input('obs-9', tree, FailingChecks(checks=(T,), complete=True, blocker=None))
        assert 'root' in str(caught.value)

    def test_a_red_with_a_blocker_is_refused(self) -> None:
        failing = FailingChecks(checks=(T,), complete=True, blocker=ScanBlocker.NO_IDS)
        with pytest.raises(ScanInputViolation) as caught:
            scan_input('obs-9', _tested_tree(stacked=False), failing)
        assert 'no_ids' in str(caught.value)


# ---------------------------------------------------------------------------
# The live checks
# ---------------------------------------------------------------------------


class TestLiveChecks:

    @pytest.mark.parametrize('on_root', [PASS, ABSENT])
    def test_a_check_failing_on_the_tip_and_clean_on_the_root_is_live(self, on_root: CheckStatus) -> None:
        assert live_checks(_scan(), _controls(root={T: on_root}, tip={T: FAIL})) == (T,)

    @pytest.mark.parametrize('on_base', [PASS, ABSENT])
    def test_a_check_clean_on_the_root_and_the_base_of_a_stacked_scan_is_live(self, on_base: CheckStatus) -> None:
        controls = _controls(root={T: PASS}, base={T: on_base}, tip={T: FAIL})

        assert live_checks(_scan(stacked=True), controls) == (T,)

    def test_a_check_failing_on_the_root_is_not_live(self) -> None:
        assert live_checks(_scan(), _controls(root={T: FAIL}, tip={T: FAIL})) == ()

    def test_a_check_failing_on_the_base_of_a_stacked_scan_is_not_live(self) -> None:
        controls = _controls(root={T: PASS}, base={T: FAIL}, tip={T: FAIL})

        assert live_checks(_scan(stacked=True), controls) == ()

    def test_a_check_passing_on_the_tip_is_not_live(self) -> None:
        assert live_checks(_scan(checks=(T, U)), _controls(root={T: PASS, U: PASS}, tip={T: PASS, U: FAIL})) == (U,)

    def test_a_control_with_a_problem_gives_none(self) -> None:
        controls = [_run('root', {}, problem=TreeProblem.MERGE_FAILED), _run('tip', {T: FAIL})]

        assert live_checks(_scan(), controls) == ()

    def test_a_missing_control_gives_none(self) -> None:
        controls = _controls(root={T: PASS}, tip={T: FAIL})

        assert live_checks(_scan(stacked=True), controls) == ()


# ---------------------------------------------------------------------------
# The outcome table
# ---------------------------------------------------------------------------


class TestIncomplete:
    @pytest.mark.parametrize('tree', ['root', 'base', 'tip'])
    def test_a_control_with_a_problem(self, tree: str) -> None:
        runs = [
            _run(name, {T: PASS if name != 'tip' else FAIL},
                 problem=TreeProblem.OVER_BUDGET if name == tree else None)
            for name in ('root', 'base', 'tip')
        ]
        verdict = attribute(_scan(stacked=True), [*runs, *_members(('m1', 'm2', 'm3', 'm4'))])

        assert verdict.outcome is ScanOutcome.INCOMPLETE
        assert set(verdict.members.values()) == {FALLBACK}

    @pytest.mark.parametrize('missing', ['root', 'base', 'tip'])
    def test_a_missing_control(self, missing: str) -> None:
        runs = [
            _run(name, {T: PASS if name != 'tip' else FAIL})
            for name in ('root', 'base', 'tip') if name != missing
        ]
        verdict = attribute(_scan(stacked=True), runs)

        assert verdict.outcome is ScanOutcome.INCOMPLETE
        assert set(verdict.members.values()) == {FALLBACK}

    def test_a_missing_member_run_while_a_check_is_live(self) -> None:
        runs = _controls(root={T: PASS}, tip={T: FAIL}) + _members(('m1', 'm2', 'm4'))

        verdict = attribute(_scan(), runs)

        assert verdict.outcome is ScanOutcome.INCOMPLETE
        assert set(verdict.members.values()) == {FALLBACK}


class TestNotReproduced:
    def test_no_check_fails_on_the_tip(self) -> None:
        """Row 16: the verify's T passes on the tip."""
        verdict = attribute(_scan(), _controls(root={T: PASS}, tip={T: PASS}))

        assert verdict.outcome is ScanOutcome.NOT_REPRODUCED
        assert set(verdict.members.values()) == {FALLBACK}
        assert verdict.dropped == (T,)


class TestControlFailed:
    def test_main_is_red(self) -> None:
        """Row 13: T fails on the root."""
        verdict = attribute(_scan(), _controls(root={T: FAIL}, tip={T: FAIL}))

        assert verdict.outcome is ScanOutcome.CONTROL_FAILED
        assert set(verdict.members.values()) == {RELEASED}
        assert verdict.main_failed == (T,)
        assert verdict.ahead_failed == ()

    def test_the_work_ahead_fails(self) -> None:
        """Row 11: T passes on the root and fails on the base."""
        verdict = attribute(_scan(stacked=True), _controls(root={T: PASS}, base={T: FAIL}, tip={T: FAIL}))

        assert verdict.outcome is ScanOutcome.CONTROL_FAILED
        assert set(verdict.members.values()) == {RELEASED}
        assert verdict.main_failed == ()
        assert verdict.ahead_failed == (T,)


# ---------------------------------------------------------------------------
# ATTRIBUTED: the member rules
# ---------------------------------------------------------------------------


class TestAttributed:
    def test_one_culprit(self) -> None:
        """Row 5."""
        runs = _controls(root={T: PASS}, tip={T: FAIL}) + _members(
            ('m1', 'm2', 'm4'), m3=_run('m3', {T: FAIL}),
        )
        verdict = attribute(_scan(), runs)

        assert verdict.outcome is ScanOutcome.ATTRIBUTED
        assert dict(verdict.members) == {'m1': CLEARED, 'm2': CLEARED, 'm3': CULPRIT, 'm4': CLEARED}
        assert dict(verdict.culprit_checks) == {'m3': (T,)}

    def test_two_culprits_on_one_test(self) -> None:
        """Row 6."""
        runs = _controls(root={T: PASS}, tip={T: FAIL}) + _members(
            ('m1', 'm2'), m3=_run('m3', {T: FAIL}), m4=_run('m4', {T: FAIL}),
        )
        verdict = attribute(_scan(), runs)

        assert dict(verdict.members) == {'m1': CLEARED, 'm2': CLEARED, 'm3': CULPRIT, 'm4': CULPRIT}

    def test_a_flaky_failure_beside_a_culprit_is_released(self) -> None:
        """Row 7."""
        runs = _controls(root={T: PASS}, tip={T: FAIL}) + _members(
            ('m1', 'm4'), m2=_run('m2', {T: FAIL}, {T: PASS}), m3=_run('m3', {T: FAIL}),
        )
        verdict = attribute(_scan(), runs)

        assert dict(verdict.members) == {'m1': CLEARED, 'm2': RELEASED, 'm3': CULPRIT, 'm4': CLEARED}

    def test_a_flaky_failure_and_no_culprit_falls_back(self) -> None:
        """Row 8."""
        runs = _controls(root={T: PASS}, tip={T: FAIL}) + _members(
            ('m1', 'm3', 'm4'), m2=_run('m2', {T: FAIL}, {T: PASS}),
        )
        verdict = attribute(_scan(), runs)

        assert verdict.outcome is ScanOutcome.ATTRIBUTED
        assert set(verdict.members.values()) == {FALLBACK}

    def test_a_test_that_cannot_run_on_the_root_convicts_nobody(self) -> None:
        """Row 10: T reads error on the root, so it is unresolved and never live."""
        runs = _controls(root={T: ERROR}, tip={T: FAIL}) + _members(
            ('m1', 'm2', 'm4'), m3=_run('m3', {T: FAIL}),
        )
        verdict = attribute(_scan(), runs)

        assert verdict.outcome is ScanOutcome.ATTRIBUTED
        assert set(verdict.members.values()) == {FALLBACK}

    def test_part_of_the_failure_is_the_bases(self) -> None:
        """Row 14: T is the base's; U is live and failed twice by one member."""
        runs = _controls(
            root={T: PASS, U: PASS}, base={T: FAIL, U: PASS}, tip={T: FAIL, U: FAIL},
        ) + [
            _run('m1', {U: PASS}), _run('m2', {U: FAIL}), _run('m3', {U: PASS}),
        ]
        verdict = attribute(_scan(('m1', 'm2', 'm3'), checks=(T, U), stacked=True), runs)

        assert verdict.outcome is ScanOutcome.ATTRIBUTED
        assert dict(verdict.members) == {'m1': RELEASED, 'm2': CULPRIT, 'm3': RELEASED}
        assert dict(verdict.culprit_checks) == {'m2': (U,)}
        assert verdict.ahead_failed == (T,)

    def test_fails_only_together(self) -> None:
        """Row 17."""
        runs = _controls(root={T: PASS}, tip={T: FAIL}) + _members(('m1', 'm2', 'm3', 'm4'))
        verdict = attribute(_scan(), runs)

        assert set(verdict.members.values()) == {FALLBACK}

    def test_an_incomplete_red_releases_the_innocent(self) -> None:
        """Row 18: complete is false."""
        runs = _controls(root={T: PASS}, tip={T: FAIL}) + _members(
            ('m1', 'm2', 'm4'), m3=_run('m3', {T: FAIL}),
        )
        verdict = attribute(_scan(complete=False), runs)

        assert dict(verdict.members) == {'m1': RELEASED, 'm2': RELEASED, 'm3': CULPRIT, 'm4': RELEASED}

    def test_an_unresolved_check_beside_an_explained_one(self) -> None:
        """Row 19: U is error on the tip; A is explained by one member."""
        a = Check(kind=CheckKind.TEST, module=None, test_id='tests/test_probe.py::test_a')
        runs = _controls(root={U: ERROR, a: PASS}, tip={U: ERROR, a: FAIL}) + [
            _run('m1', {a: PASS}), _run('m2', {a: FAIL}), _run('m3', {a: PASS}),
        ]
        verdict = attribute(_scan(('m1', 'm2', 'm3'), checks=(U, a)), runs)

        assert dict(verdict.members) == {'m1': FALLBACK, 'm2': CULPRIT, 'm3': FALLBACK}
        assert dict(verdict.culprit_checks) == {'m2': (a,)}

    def test_a_member_that_will_not_merge_alone_is_released(self) -> None:
        """Row 24."""
        runs = _controls(root={T: PASS}, tip={T: FAIL}) + _members(
            ('m1', 'm4'), m2=_run('m2', {}, problem=TreeProblem.MERGE_FAILED), m3=_run('m3', {T: FAIL}),
        )
        verdict = attribute(_scan(), runs)

        assert dict(verdict.members) == {'m1': CLEARED, 'm2': RELEASED, 'm3': CULPRIT, 'm4': CLEARED}

    def test_a_member_on_which_the_test_is_absent_passes_it(self) -> None:
        """Row 9: the member that brought T is its culprit."""
        runs = _controls(root={T: ABSENT}, tip={T: FAIL}) + [
            _run('m1', {T: ABSENT}), _run('m2', {T: FAIL}), _run('m3', {T: ABSENT}),
        ]
        verdict = attribute(_scan(('m1', 'm2', 'm3')), runs)

        assert dict(verdict.members) == {'m1': CLEARED, 'm2': CULPRIT, 'm3': CLEARED}


# ---------------------------------------------------------------------------
# Invariants
# ---------------------------------------------------------------------------

_STATUSES = (PASS, FAIL, ABSENT, ERROR)
_CONFIRMS: tuple[CheckStatus | None, ...] = (None, PASS, FAIL, ERROR)
_PROBLEMS: tuple[TreeProblem | None, ...] = (None, TreeProblem.MERGE_FAILED)


def _member_runs(name: str) -> list[TreeRun]:
    return [
        _run(
            name,
            {T: first},
            {} if confirm is None else {T: confirm},
            problem=problem,
        )
        for first, confirm, problem in itertools.product(_STATUSES, _CONFIRMS, _PROBLEMS)
    ]


def test_n1_and_n2_hold_for_every_run_of_a_one_check_two_member_stacked_scan() -> None:
    """No CULPRIT unless T is PASS/ABSENT on root and base and both its runs on that member FAIL."""
    scan = _scan(('m1', 'm2'), stacked=True)
    m1_runs, m2_runs = _member_runs('m1'), _member_runs('m2')
    culprits = 0
    for root, base, tip in itertools.product(_STATUSES, repeat=3):
        controls = _controls(root={T: root}, base={T: base}, tip={T: tip})
        for m1, m2 in itertools.product(m1_runs, m2_runs):
            verdict = attribute(scan, [*controls, m1, m2])
            for run in (m1, m2):
                if verdict.members[run.tree] is not CULPRIT:
                    continue
                culprits += 1
                assert root in (PASS, ABSENT) and base in (PASS, ABSENT), (root, base, run)
                assert run.statuses.get(T) is FAIL and run.confirm.get(T) is FAIL, run
                assert run.problem is None, run
    assert culprits, 'the sweep never produced a culprit, so it proved nothing'


@pytest.mark.parametrize('complete', [True, False])
@pytest.mark.parametrize('defective', [('m1', 'm3'), ('m2', 'm2'), ('m3', 'm1')])
def test_n4_each_defective_member_is_the_culprit_and_no_other(
    complete: bool, defective: tuple[str, str],
) -> None:
    """T depends on one member and U on one member; no control fails and no tree has a problem."""
    fails = {T: defective[0], U: defective[1]}
    members = ('m1', 'm2', 'm3')
    runs = _controls(root={T: PASS, U: PASS}, tip={T: FAIL, U: FAIL}) + [
        _run(m, {check: FAIL if fails[check] == m else PASS for check in (T, U)}) for m in members
    ]

    verdict = attribute(_scan(members, checks=(T, U), complete=complete), runs)

    innocent = RELEASED if not complete else CLEARED
    assert dict(verdict.members) == {
        m: CULPRIT if m in fails.values() else innocent for m in members
    }
