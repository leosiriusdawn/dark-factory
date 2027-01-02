"""The verdict's facts read off a verify's final result (plans/merge-pool-batches-prd.md §6.2).

Pure tests over hand-built ``VerifyResult``s, except that an unmeasured
session's flake observation comes from the real producer,
``verify.py::confirm_merge_verify_flake_suppressible``, so the reason strings
the facts read are the ones the flake gate writes.
"""

from __future__ import annotations

import asyncio
import dataclasses
from pathlib import Path
from typing import Any

import pytest
from _xdist_crash_fixtures import XDIST_Q_TRUNCATED_OUTPUT
from shared.branch_names import QueuedBranch
from shared.merge_evidence import (
    Check,
    CheckKind,
    Evidence,
    FailingChecks,
    MergeEvidenceDecodeError,
    NoEvidence,
    ScanBlocker,
    VerdictFacts,
)

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.flake_ledger import FlakeCallSite, FlakeSuppression, FlakeVerdict
from orchestrator.known_red_wire import CoveredCheck
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane import tested_tree
from orchestrator.merge_lane.batch_rule import Candidate, Caps, Kind, RulePlan, plan_members
from orchestrator.merge_lane.observation import (
    ChainBuild,
    ChainBuildViolation,
    MergeObservationRecord,
    VerdictCapture,
    VerdictDeliveredTwice,
    merge_observation_data,
    read_merge_observation,
    skipped_facts,
    verdict_facts,
)
from orchestrator.merge_lane.pipeline_items import ChainPlan, ChainResult
from orchestrator.merge_lane.rule_rates import start_rates
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.merge_verify_facts import ChainTruncationReason
from orchestrator.narrow_gate_class import MergeGateResolution
from orchestrator.verify import VerifyResult, confirm_merge_verify_flake_suppressible
from orchestrator.verify_categories import INFRA_TRANSIENT_CATEGORIES
from orchestrator.verify_evidence import (
    GLOBAL_MODULE,
    Leg,
    UnitOutcome,
    UnitTier,
    VerifyUnit,
    module_leg_name,
)
from orchestrator.verify_runner import (
    UNSCOPED_TYPECHECK_FAILED_CATEGORY,
    UNSCOPED_TYPECHECK_TIMEOUT_CATEGORY,
    make_flock_contention_result,
)

ID_X = 'orchestrator/tests/test_a.py::test_x'
ID_Y = 'orchestrator/tests/test_a.py::test_y'
ID_OTHER = 'shared/tests/test_b.py::test_other'
DISK_FULL = 'E   OSError: [Errno 28] No space left on device'


def _result(*, passed: bool = False, **fields: object) -> VerifyResult:
    base = VerifyResult(
        passed=passed, test_output='', lint_output='', type_output='',
        summary='pass' if passed else 'fail', category='' if passed else 'test_failure',
    )
    return dataclasses.replace(base, **fields)


def _failed_lines(*ids: str) -> str:
    return ''.join(f'FAILED {nodeid} - assert 0\n' for nodeid in ids)


def _unit(module: str | None, leg: Leg, outcome: UnitOutcome) -> VerifyUnit:
    return VerifyUnit(module_leg_name(module, leg), UnitTier.MODULE, None, outcome)


def _suppression(
    test_ids: tuple[str, ...], *, verdict: FlakeVerdict = FlakeVerdict.fails_in_isolation,
    reason: str | None = None,
) -> FlakeSuppression:
    return FlakeSuppression(
        verdict=verdict, test_ids=test_ids, observed_at='2026-12-05T00:00:00+00:00',
        call_site=FlakeCallSite.merge_gate, runner='local', psi_cpu_some10=None,
        unconfirmable_reason=reason,
    )


def _facts(result: VerifyResult, *, scans_members: bool = True) -> VerdictFacts:
    return verdict_facts(result, duration_secs=12.5, host='laptop', scans_members=scans_members)


def _failing(result: VerifyResult, *, scans_members: bool = True) -> FailingChecks:
    facts = _facts(result, scans_members=scans_members)
    assert facts.evidence is Evidence.RED, facts
    assert facts.failing is not None
    return facts.failing


def _test_checks(*ids: str) -> tuple[Check, ...]:
    return tuple(Check(CheckKind.TEST, None, nodeid) for nodeid in ids)


class TestEvidence:
    def test_a_pass_that_ran_the_suite_is_pass_and_carries_duration_and_host(self) -> None:
        assert _facts(_result(passed=True)) == VerdictFacts(
            Evidence.PASS, None, None, 12.5, 'laptop',
        )

    def test_a_narrow_gate_pass_is_pass(self) -> None:
        narrow = _result(passed=True, narrow_gate=MergeGateResolution.DOCS)

        assert _facts(narrow).evidence is Evidence.PASS

    def test_a_trivial_pass_is_no_evidence(self) -> None:
        facts = _facts(_result(passed=True, trivial=True))

        assert (facts.evidence, facts.no_evidence) == (Evidence.NONE, NoEvidence.TRIVIAL)

    @pytest.mark.parametrize(
        'result',
        [
            pytest.param(_result(timed_out=True, category=''), id='timed_out'),
            pytest.param(
                _result(timed_out=True, category=UNSCOPED_TYPECHECK_TIMEOUT_CATEGORY, summary='shared'),
                id='unscoped_typecheck_timeout',
            ),
        ],
    )
    def test_a_timeout_is_no_evidence(self, result: VerifyResult) -> None:
        facts = _facts(result)

        assert (facts.evidence, facts.no_evidence) == (Evidence.NONE, NoEvidence.TIMED_OUT)

    @pytest.mark.parametrize(
        'result',
        [
            pytest.param(_result(test_output=DISK_FULL, summary='disk full'), id='enospc'),
            pytest.param(
                _result(category=sorted(INFRA_TRANSIENT_CATEGORIES)[0]), id='infra_transient',
            ),
            pytest.param(make_flock_contention_result('laptop', 11, 12), id='flock_contention'),
        ],
    )
    def test_an_infra_red_is_no_evidence(self, result: VerifyResult) -> None:
        facts = _facts(result)

        assert (facts.evidence, facts.no_evidence) == (Evidence.NONE, NoEvidence.INFRA)

    def test_a_failed_unscoped_gate_with_disk_full_text_is_red_not_infra(self) -> None:
        sentinel = _result(
            category=UNSCOPED_TYPECHECK_FAILED_CATEGORY, summary='shared',
            type_output='error: No space left on device',
        )

        assert _failing(sentinel).blocker is ScanBlocker.UNSCOPED_GATE


class TestChecks:
    def test_the_flake_observations_ids_are_the_test_checks_in_order(self) -> None:
        red = _result(
            test_output=_failed_lines(ID_OTHER),
            flake_suppression=_suppression((ID_X, ID_Y)),
        )

        assert _failing(red).checks == _test_checks(ID_X, ID_Y)

    @pytest.mark.parametrize(
        'suppression',
        [None, _suppression((), verdict=FlakeVerdict.unconfirmable, reason='no_recoverable_node_ids')],
        ids=['no_observation', 'observation_without_ids'],
    )
    def test_without_observed_ids_the_test_output_names_the_test_checks(
        self, suppression: FlakeSuppression | None,
    ) -> None:
        red = _result(test_output=_failed_lines(ID_X, ID_OTHER), flake_suppression=suppression)

        assert _failing(red).checks == _test_checks(ID_X, ID_OTHER)

    def test_a_check_the_verify_passed_over_is_not_a_failing_check(self) -> None:
        passed_over = CoveredCheck(module=None, test_id=ID_X, file='orchestrator/tests/test_a.py')
        red = _result(test_output=_failed_lines(ID_X, ID_OTHER), over_known_red=(passed_over,))

        assert _failing(red).checks == _test_checks(ID_OTHER)

    def test_lint_and_type_checks_are_the_module_legs_that_ran_red(self) -> None:
        red = _result(
            test_output=_failed_lines(ID_X),
            units=(
                _unit('m1', Leg.LINT, UnitOutcome.RAN_RED),
                _unit('m2', Leg.TYPE, UnitOutcome.RAN_RED),
                _unit('m3', Leg.LINT, UnitOutcome.RAN_GREEN),
            ),
        )

        assert _failing(red).checks == (
            *_test_checks(ID_X),
            Check(CheckKind.LINT, 'm1', None),
            Check(CheckKind.TYPE, 'm2', None),
        )


class TestBlocker:
    def test_no_check_at_all(self) -> None:
        assert _failing(_result(summary='opaque')).blocker is ScanBlocker.NO_CHECKS

    @pytest.mark.parametrize(
        'red',
        [
            pytest.param(
                _result(test_leg_failed=True, units=(_unit('m1', Leg.LINT, UnitOutcome.RAN_RED),)),
                id='test_leg_failed',
            ),
            pytest.param(
                _result(units=(
                    _unit('m1', Leg.TEST, UnitOutcome.RAN_RED),
                    _unit('m1', Leg.LINT, UnitOutcome.RAN_RED),
                )),
                id='red_module_test_unit',
            ),
        ],
    )
    def test_a_red_test_leg_with_no_test_id(self, red: VerifyResult) -> None:
        assert _failing(red).blocker is ScanBlocker.NO_IDS

    def test_test_checks_and_a_red_leg_can_be_scanned(self) -> None:
        red = _result(
            test_output=_failed_lines(ID_X), units=(_unit('m1', Leg.LINT, UnitOutcome.RAN_RED),),
        )

        assert _failing(red).blocker is None

    def test_a_red_leg_alone_can_be_scanned(self) -> None:
        red = _result(
            category='lint_error',
            failing_test_ids_by_module={'m1': []},
            units=(_unit('m1', Leg.TEST, UnitOutcome.RAN_GREEN), _unit('m1', Leg.LINT, UnitOutcome.RAN_RED)),
        )

        failing = _failing(red)

        assert failing.checks == (Check(CheckKind.LINT, 'm1', None),)
        assert failing.blocker is None
        assert failing.complete is True

    @pytest.mark.parametrize('leg', [Leg.LINT, Leg.TYPE])
    def test_red_global_legs_alone_are_a_blocker(self, leg: Leg) -> None:
        red = _result(category='lint_error', units=(_unit(GLOBAL_MODULE, leg, UnitOutcome.RAN_RED),))

        failing = _failing(red)

        assert [check.module for check in failing.checks] == [GLOBAL_MODULE]
        assert failing.blocker is ScanBlocker.GLOBAL_LEG

    @pytest.mark.parametrize(
        'red',
        [
            pytest.param(
                _result(
                    test_output=_failed_lines(ID_X),
                    units=(_unit(GLOBAL_MODULE, Leg.LINT, UnitOutcome.RAN_RED),),
                ),
                id='beside_a_test_check',
            ),
            pytest.param(
                _result(
                    category='lint_error',
                    units=(
                        _unit(GLOBAL_MODULE, Leg.TYPE, UnitOutcome.RAN_RED),
                        _unit('m1', Leg.LINT, UnitOutcome.RAN_RED),
                    ),
                ),
                id='beside_a_module_leg',
            ),
        ],
    )
    def test_a_red_global_leg_beside_a_check_the_scan_runs_can_be_scanned(self, red: VerifyResult) -> None:
        assert _failing(red).blocker is None

    def test_the_unscoped_gate_stays_a_blocker_beside_a_red_leg(self) -> None:
        red = _result(
            category=UNSCOPED_TYPECHECK_FAILED_CATEGORY, summary='shared',
            units=(_unit('m1', Leg.TYPE, UnitOutcome.RAN_RED),),
        )

        assert _failing(red).blocker is ScanBlocker.UNSCOPED_GATE

    def test_test_checks_only_can_be_scanned(self) -> None:
        assert _failing(_result(test_output=_failed_lines(ID_X))).blocker is None


_GLOBAL_TEST_RED = _unit(GLOBAL_MODULE, Leg.TEST, UnitOutcome.RAN_RED)
_NEXTEST_FAILURE = '        FAIL [   0.012s] ( 1/1) some-crate geometry::tests::test_fillet\n'


def _member_checks(*names: str) -> tuple[Check, ...]:
    return tuple(Check(CheckKind.RUN_ALL_MEMBER, None, name) for name in names)


def _members_red(*names: str, units: tuple[VerifyUnit, ...] = (), **fields: Any) -> VerifyResult:
    """A red of a project whose one global test command failed the run-all members *names*."""
    return _result(
        test_leg_failed=True, run_all_failed_members=list(names), units=(_GLOBAL_TEST_RED, *units), **fields,
    )


class TestRunAllMembers:
    def test_each_failed_member_is_a_check_the_scan_can_run(self) -> None:
        failing = _failing(_members_red('test_a.sh', 'test_b.sh'))

        assert failing == FailingChecks(_member_checks('test_a.sh', 'test_b.sh'), complete=False, blocker=None)

    def test_a_project_with_no_member_command_keeps_the_checks_and_says_why_it_cannot(self) -> None:
        failing = _failing(_members_red('test_a.sh', 'test_b.sh'), scans_members=False)

        assert failing.checks == _member_checks('test_a.sh', 'test_b.sh')
        assert failing.blocker is ScanBlocker.NO_MEMBER_COMMAND

    @pytest.mark.parametrize('members', [[], None], ids=['none_named', 'no_run_all'])
    def test_a_red_that_names_no_member_has_no_check(self, members: list[str] | None) -> None:
        red = _result(test_leg_failed=True, run_all_failed_members=members, units=(_GLOBAL_TEST_RED,))

        failing = _failing(red)

        assert (failing.checks, failing.blocker) == ((), ScanBlocker.NO_CHECKS)

    def test_the_checks_are_the_tests_then_the_members_then_the_legs(self) -> None:
        failing = _failing(_members_red(
            'test_a.sh', test_output=_failed_lines(ID_X), units=(_unit('m1', Leg.LINT, UnitOutcome.RAN_RED),),
        ))

        assert failing.checks == (
            *_test_checks(ID_X), *_member_checks('test_a.sh'), Check(CheckKind.LINT, 'm1', None),
        )
        assert failing.blocker is None

    @pytest.mark.parametrize('red', [
        pytest.param(_members_red('test_a.sh', test_output=_NEXTEST_FAILURE), id='beside_a_nextest_failure'),
        pytest.param(
            _members_red('test_a.sh', units=(_unit(GLOBAL_MODULE, Leg.LINT, UnitOutcome.RAN_RED),)),
            id='beside_a_red_global_lint_leg',
        ),
    ])
    def test_a_red_that_also_fails_what_the_scan_cannot_run_is_scanned_on_its_members(self, red: VerifyResult) -> None:
        failing = _failing(red)

        assert _member_checks('test_a.sh')[0] in failing.checks
        assert failing.blocker is None
        assert failing.complete is False

    def test_the_unscoped_gate_stays_the_blocker_beside_a_member(self) -> None:
        red = _members_red('test_a.sh', category=UNSCOPED_TYPECHECK_FAILED_CATEGORY, summary='shared')

        assert _failing(red).blocker is ScanBlocker.UNSCOPED_GATE

    def test_a_pytest_red_reads_the_same_with_and_without_a_member_command(self) -> None:
        red = _result(test_output=_failed_lines(ID_X), units=(_unit('m1', Leg.TEST, UnitOutcome.RAN_RED),))

        assert _facts(red, scans_members=True) == _facts(red, scans_members=False)


_REPORTED_M1 = {'m1': [ID_X]}


class TestComplete:
    def test_every_module_test_leg_that_ran_wrote_a_report(self) -> None:
        red = _result(
            test_output=_failed_lines(ID_X), failing_test_ids=[ID_X],
            failing_test_ids_by_module=_REPORTED_M1,
            units=(_unit('m1', Leg.TEST, UnitOutcome.RAN_RED),),
        )

        assert _failing(red).complete is True

    def test_a_cache_hit_test_leg_needs_no_report(self) -> None:
        red = _result(
            test_output=_failed_lines(ID_X), failing_test_ids=[ID_X],
            failing_test_ids_by_module=_REPORTED_M1,
            units=(
                _unit('m1', Leg.TEST, UnitOutcome.RAN_RED),
                _unit('m2', Leg.TEST, UnitOutcome.CACHE_HIT),
            ),
        )

        assert _failing(red).complete is True

    def test_the_global_test_command_is_never_complete(self) -> None:
        red = _result(
            test_output=_failed_lines(ID_X), failing_test_ids=[ID_X],
            failing_test_ids_by_module=_REPORTED_M1,
            units=(
                _unit('m1', Leg.TEST, UnitOutcome.RAN_RED),
                _unit(GLOBAL_MODULE, Leg.TEST, UnitOutcome.RAN_GREEN),
            ),
        )

        assert _failing(red).complete is False

    def test_a_reported_would_hit_test_leg_is_a_verdict(self) -> None:
        red = _result(
            test_output=_failed_lines(ID_X), failing_test_ids=[ID_X],
            failing_test_ids_by_module={'m1': [ID_X], 'm2': []},
            units=(
                _unit('m1', Leg.TEST, UnitOutcome.RAN_RED),
                _unit('m2', Leg.TEST, UnitOutcome.WOULD_HIT),
            ),
        )

        assert _failing(red).complete is True

    @pytest.mark.parametrize('outcome', [
        UnitOutcome.RAN_RED, UnitOutcome.RAN_GREEN, UnitOutcome.WOULD_HIT, UnitOutcome.UNAVAILABLE,
    ])
    @pytest.mark.parametrize('by_module', [_REPORTED_M1, None], ids=['other_module_only', 'none'])
    def test_a_module_test_leg_that_wrote_no_report(
        self, outcome: UnitOutcome, by_module: dict[str, list[str]] | None,
    ) -> None:
        red = _result(
            test_output=_failed_lines(ID_X),
            failing_test_ids=[ID_X] if by_module else None,
            failing_test_ids_by_module=by_module,
            units=(
                _unit('m1', Leg.TEST, UnitOutcome.RAN_RED),
                _unit('m2', Leg.TEST, outcome),
            ),
        )

        assert _failing(red).complete is False

    def test_unrecorded_units_are_never_complete(self) -> None:
        red = _result(
            test_output=_failed_lines(ID_X), failing_test_ids=[ID_X],
            failing_test_ids_by_module=_REPORTED_M1, units=None,
        )

        assert _failing(red).complete is False


def _config(tmp_path: Path) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=tmp_path,
        git=GitConfig(main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees'),
    )


def _complete_red(**fields: object) -> VerifyResult:
    base = {
        'test_output': _failed_lines(ID_X), 'failing_test_ids': [ID_X],
        'failing_test_ids_by_module': _REPORTED_M1,
        'units': (_unit('m1', Leg.TEST, UnitOutcome.RAN_RED),),
        'failing_leg_categories': ['test_failure'],
    }
    return _result(**{**base, **fields})


@pytest.mark.asyncio
class TestCompleteReadsTheFlakeGatesObservation:
    @pytest.mark.parametrize(
        ('fields', 'reason'),
        [
            pytest.param(
                {'test_output': XDIST_Q_TRUNCATED_OUTPUT}, 'session_truncated', id='worker_death',
            ),
            pytest.param(
                {'failing_leg_categories': ['infra_abort']}, 'leg_without_verdict:infra_abort',
                id='leg_without_verdict',
            ),
        ],
    )
    async def test_an_unmeasured_session_is_not_complete(
        self, tmp_path: Path, fields: dict[str, object], reason: str,
    ) -> None:
        failing = _complete_red(**fields)
        observation = await confirm_merge_verify_flake_suppressible(
            _config(tmp_path), failing, worktree=tmp_path, module_configs=[],
        )
        assert observation.unconfirmable_reason == reason

        observed = dataclasses.replace(failing, flake_suppression=observation)

        assert _failing(observed).complete is False

    async def test_an_observation_with_no_recoverable_ids_leaves_it_complete(self) -> None:
        observed = _complete_red(flake_suppression=_suppression(
            (), verdict=FlakeVerdict.unconfirmable, reason='no_recoverable_node_ids',
        ))

        assert _failing(observed).complete is True


class TestSkippedAndCapture:
    def test_skipped_facts(self) -> None:
        assert skipped_facts(host='local') == VerdictFacts(
            Evidence.NONE, NoEvidence.SKIPPED, None, 0.0, 'local',
        )

    def test_a_capture_keeps_the_one_verdict_it_was_handed(self) -> None:
        capture = VerdictCapture('req-1')
        result = _result(passed=True)
        facts = _facts(result)

        capture(facts, result)

        assert capture.delivered == (facts, result)
        assert capture.verdict_of(None, host='elsewhere') == facts
        skipped = MergeOutcome('blocked', reason='low', verify_skipped=True)
        assert capture.verdict_of(skipped, host='elsewhere') == facts

    def test_a_second_delivery_is_refused_naming_the_request(self) -> None:
        capture = VerdictCapture('req-1')
        result = _result(passed=True)
        capture(_facts(result), result)

        with pytest.raises(VerdictDeliveredTwice, match='req-1'):
            capture(_facts(result), result)

    def test_with_nothing_delivered_only_the_disk_skip_has_facts(self) -> None:
        capture = VerdictCapture('req-1')
        skipped = MergeOutcome('blocked', reason='low', verify_skipped=True)

        assert capture.delivered is None
        assert capture.verdict_of(skipped, host='h') == skipped_facts(host='h')
        assert capture.verdict_of(None, host='h') is None
        assert capture.verdict_of(MergeOutcome('blocked', reason='red'), host='h') is None


_SINGLE = ChainBuild(reserved=1, built=1, truncated_reason=None)


class TestObservationData:
    def test_the_row_carries_the_tree_and_the_facts(self) -> None:
        tree = tested_tree.TestedTree(
            'base0', 'base0', (tested_tree.TreeMember('req-1', '11', 'm1', 'tip1', True),),
        )
        facts = _facts(_result(test_output=_failed_lines(ID_X)))

        data = merge_observation_data(
            observation_id='obs-1', request_id='req-1', merge_commit='m1', tree=tree, facts=facts,
            rule_plan=None, chain_build=_SINGLE,
        )

        assert data == {
            'observation_id': 'obs-1', 'request_id': 'req-1', 'merge_commit': 'm1',
            'tree': tree.to_wire(), 'facts': facts.to_event_data(), 'rule_plan': None,
            'chain_build': {'reserved': 1, 'built': 1, 'truncated_reason': None},
        }
        assert VerdictFacts.from_event_data(data['facts']) == facts

    def test_the_row_carries_the_rules_shadow_plan(self) -> None:
        plan = plan_members(
            Candidate('req-1', Kind.NEW), [Candidate('req-2', Kind.NEW)], start_rates(MergeEvidenceConfig()),
            caps=Caps(max_fresh=12, max_total=24), scanning=False,
        )

        data = merge_observation_data(
            observation_id='obs-1', request_id='req-1', merge_commit='m1', tree=None,
            facts=skipped_facts(host='h'), rule_plan=plan, chain_build=_SINGLE,
        )

        assert data['rule_plan'] == plan.to_wire()

    def test_a_row_without_a_tree(self) -> None:
        facts = skipped_facts(host='h')

        data = merge_observation_data(
            observation_id='obs-2', request_id='req-2', merge_commit='m2', tree=None, facts=facts,
            rule_plan=None, chain_build=_SINGLE,
        )

        assert data['tree'] is None


def _built_on_tree() -> tested_tree.TestedTree:
    """A tree of one built-on member, then two own members in land order."""
    return tested_tree.TestedTree('base0', 'root0', (
        tested_tree.TreeMember('req-0', '10', 'm0', 'tip0', False),
        tested_tree.TreeMember('req-1', '11', 'm1', 'tip1', True),
        tested_tree.TreeMember('req-2', '12', 'm2', 'tip2', True),
    ))


def _plan() -> RulePlan:
    return plan_members(
        Candidate('req-1', Kind.NEW), [Candidate('req-2', Kind.NEW), Candidate('req-3', Kind.CLEARED)],
        start_rates(MergeEvidenceConfig()), caps=Caps(max_fresh=12, max_total=24), scanning=True,
    )


class TestReadMergeObservation:
    _FACTS = VerdictFacts(
        Evidence.RED, None, FailingChecks(_test_checks(ID_X), complete=True, blocker=None), 12.5, 'local',
    )

    def _data(self, *, with_tree_and_plan: bool = True) -> dict[str, Any]:
        return merge_observation_data(
            observation_id='obs-1', request_id='req-1', merge_commit='m2',
            tree=_built_on_tree() if with_tree_and_plan else None, facts=self._FACTS,
            rule_plan=_plan() if with_tree_and_plan else None,
            chain_build=ChainBuild(reserved=3, built=2, truncated_reason='conflict'),
        )

    def test_a_row_reads_back_whole(self) -> None:
        assert read_merge_observation(self._data()) == MergeObservationRecord(
            observation_id='obs-1', request_id='req-1', merge_commit='m2', tree=_built_on_tree(),
            facts=self._FACTS, rule_plan=_plan(),
            chain_build=ChainBuild(reserved=3, built=2, truncated_reason='conflict'),
        )

    def test_a_row_written_before_the_chain_build_was_recorded_reads_with_none(self) -> None:
        data = self._data()
        del data['chain_build']

        assert read_merge_observation(data).chain_build is None

    def test_a_row_written_before_the_rule_plan_was_recorded_reads_with_none(self) -> None:
        data = self._data()
        del data['rule_plan'], data['chain_build']

        record = read_merge_observation(data)

        assert (record.rule_plan, record.chain_build) == (None, None)
        assert record.tree == _built_on_tree()

    def test_a_row_without_a_tree_or_a_plan(self) -> None:
        record = read_merge_observation(self._data(with_tree_and_plan=False))

        assert (record.tree, record.rule_plan) == (None, None)

    def test_a_bad_evidence_is_refused_by_its_path_in_the_row(self) -> None:
        data = self._data()
        data['facts'] = {**self._FACTS.to_event_data(), 'evidence': 'maybe'}

        with pytest.raises(MergeEvidenceDecodeError) as raised:
            read_merge_observation(data)
        assert raised.value.field == 'facts.evidence'

    def test_an_unknown_truncation_reason_is_refused_by_its_path(self) -> None:
        data = self._data()
        data['chain_build'] = {'reserved': 3, 'built': 2, 'truncated_reason': 'gremlins'}

        with pytest.raises(MergeEvidenceDecodeError) as raised:
            read_merge_observation(data)
        assert raised.value.field == 'chain_build.truncated_reason'

    @pytest.mark.parametrize(
        ('key', 'overlay', 'invariant'),
        [
            ('tree', {'members': []}, 'no own member'),
            ('facts', {'failing': None}, 'failing is set exactly when'),
            ('chain_build', {'built': 4}, 'built_within_reserved'),
        ],
    )
    def test_a_broken_invariant_is_refused_at_its_values_path(
        self, key: str, overlay: dict[str, object], invariant: str,
    ) -> None:
        data = self._data()
        data[key] = {**data[key], **overlay}

        with pytest.raises(MergeEvidenceDecodeError, match=invariant) as raised:
            read_merge_observation(data)
        assert raised.value.field == key


class TestChainBuild:
    @pytest.mark.parametrize(('reserved', 'built'), [(2, 3), (1, 0), (0, 0)])
    def test_refuses_a_build_outside_what_was_reserved(self, reserved: int, built: int) -> None:
        with pytest.raises(ChainBuildViolation, match=f'reserved={reserved}'):
            ChainBuild(reserved=reserved, built=built, truncated_reason=None)

    def test_wire_form(self) -> None:
        build = ChainBuild(reserved=3, built=2, truncated_reason='conflict')

        assert build.to_wire() == {'reserved': 3, 'built': 2, 'truncated_reason': 'conflict'}
        assert ChainBuild.from_wire(build.to_wire(), 'chain_build') == build


async def _chain_plan(tmp_path: Path, links: int) -> ChainPlan:
    """A plan reserving *links* requests behind the dispatching one: depth ``1 + links``."""
    config = _config(tmp_path)
    return ChainPlan(
        links=tuple(
            MergeRequest(
                task_id=f'link-{i}', branch=QueuedBranch.parse(f'task/link-{i}', 'task/'), worktree=tmp_path,
                pre_rebased=False, task_files=None, module_configs=[], config=config,
                result=asyncio.get_running_loop().create_future(),
            )
            for i in range(links)
        ),
        base='b' * 40, verify_is_local=True,
    )


def _built(links: int, reason: ChainTruncationReason | None = None) -> ChainResult:
    return ChainResult(links=[(f'link-{i}', f'm{i}') for i in range(links)], tip='t' * 40, truncated_reason=reason)


@pytest.mark.asyncio
class TestChainBuildOf:
    async def test_a_build_cut_short_carries_its_reason(self, tmp_path: Path) -> None:
        assert ChainBuild.of(await _chain_plan(tmp_path, 2), _built(1, 'conflict')) == ChainBuild(
            reserved=3, built=2, truncated_reason='conflict',
        )

    async def test_a_plan_that_fell_back_to_the_adjacent_verify_built_the_owner_alone(self, tmp_path: Path) -> None:
        assert ChainBuild.of(await _chain_plan(tmp_path, 1), None) == ChainBuild(
            reserved=2, built=1, truncated_reason=None,
        )

    async def test_a_chain_with_no_plan_reserved_what_it_built(self) -> None:
        assert ChainBuild.of(None, _built(2)) == ChainBuild(reserved=3, built=3, truncated_reason=None)

    async def test_no_plan_and_no_chain_is_the_owner_alone(self) -> None:
        assert ChainBuild.of(None, None) == ChainBuild(reserved=1, built=1, truncated_reason=None)

    async def test_a_build_beyond_its_plan_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(ChainBuildViolation, match='reserved=2, built=3'):
            ChainBuild.of(await _chain_plan(tmp_path, 1), _built(2))


class TestOwnMembers:
    def test_the_own_members_in_land_order_without_the_built_on_ones(self) -> None:
        assert [m.request_id for m in _built_on_tree().own_members] == ['req-1', 'req-2']
