"""The contagion guard's record and its two renderings (task 12045).

Pure: no I/O. The record's wire shape and INFO line are defined by
orchestrator/src/orchestrator/main_probe_record.py::MainProbeEvent.
"""

from __future__ import annotations

import hashlib

import pytest
from shared.task_metadata import RetryLedger

from orchestrator.main_probe_record import (
    MAIN_PROBE_INFO_FORMAT,
    SKIP_PATHS,
    AuditOutcome,
    BaselineShadow,
    ColdFill,
    Corroboration,
    CorroborationMatch,
    FailingLeg,
    MainProbeEvent,
    MainProbeRecord,
    ProbeCallContext,
    ProbeDecision,
    ProbedFailure,
    ProbePath,
    ProbeReason,
    ProbeRun,
    ProbeScope,
    ProbeVerdict,
    StageTimes,
    TipSeeded,
    probe_cpu_secs,
    skip_path,
)
from orchestrator.task_verify_reds import FailingTests
from orchestrator.verify_categories import PREEXISTING_BREAK_SKIP_CATEGORIES
from orchestrator.verify_command_resources import Capture, CommandResources
from orchestrator.verify_evidence import (
    UnitOutcome,
    UnitTier,
    VerifyUnit,
    module_leg_unit,
    per_test_unit_id,
    plan_hash,
)

_SHA = '0123456789abcdef0123456789abcdef01234567'


def _digest(hint: str) -> str:
    return hashlib.sha1(RetryLedger.normalize_cause_hint(hint).encode()).hexdigest()[:16]


class TestProbedFailure:
    def test_legs_come_only_from_ran_red_module_units(self) -> None:
        units = (
            module_leg_unit('B', 'type', 1),
            module_leg_unit('A', 'test', 1),
            module_leg_unit('A', 'lint', 0),
            module_leg_unit('A', 'type', 1),
            VerifyUnit(unit=per_test_unit_id('A/tests/test_a.py::t'), tier=UnitTier.TEST, key=None,
                       outcome=UnitOutcome.RAN_RED),
        )

        failure = ProbedFailure.of('test_failure', 'boom', units, ['tests/test_a.py::t'])

        assert failure.legs == (FailingLeg('A', 'test'), FailingLeg('A', 'type'), FailingLeg('B', 'type'))
        assert failure.failing_modules == ('A', 'B')

    def test_hint_digest_is_the_sha1_prefix_of_the_normalised_hint(self) -> None:
        one = ProbedFailure.of('test_failure', 'Error at foo.py:12 boom', None, [])
        two = ProbedFailure.of('test_failure', 'error at   foo.py:99 BOOM', None, [])

        assert one.hint_digest == _digest('Error at foo.py:12 boom')
        assert one.hint_digest == two.hint_digest
        assert len(one.hint_digest) == 16

    def test_tests_are_the_failing_tests_of_the_ids(self) -> None:
        ids = ['b.py::t', 'a.py::t', 'a.py::t']

        failure = ProbedFailure.of('test_failure', '', None, ids)

        assert failure.tests == FailingTests.of(ids)
        assert failure.legs == ()
        assert failure.failing_modules == ()


class TestProbeScope:
    def test_scope_kinds_and_plan_hash_span_every_plan(self) -> None:
        run_a = {'module': 'A', 'scope_kind': 'file_scoped', 'cmd': 'pytest a'}
        run_b = {'module': 'B', 'scope_kind': 'full_suite', 'cmd': 'pytest b'}
        run_c = {'module': 'C', 'scope_kind': 'file_scoped', 'cmd': 'pytest c'}

        scope = ProbeScope.of([{'runs': [run_a, run_b]}, {'runs': [run_c]}], ['B', 'A'])

        assert scope.modules == ('A', 'B')
        assert scope.test_scope_kinds == ('file_scoped', 'full_suite')
        assert scope.plan_hash == plan_hash({'runs': [run_a, run_b, run_c]})

    def test_plan_hash_is_none_when_any_plan_is_none(self) -> None:
        run_a = {'module': 'A', 'scope_kind': 'file_scoped', 'cmd': 'pytest a'}

        scope = ProbeScope.of([{'runs': [run_a]}, None], ['A'])

        assert scope.plan_hash is None
        assert scope.test_scope_kinds == ('file_scoped',)


class TestSkipPath:
    def test_none_when_nothing_applies(self) -> None:
        assert skip_path(enabled=True, timed_out=False, category='test_failure') is None

    def test_disabled_beats_timed_out_beats_category(self) -> None:
        skip_category = next(iter(PREEXISTING_BREAK_SKIP_CATEGORIES))

        assert skip_path(enabled=False, timed_out=True, category=skip_category) is ProbePath.SKIPPED_DISABLED
        assert skip_path(enabled=True, timed_out=True, category=skip_category) is ProbePath.SKIPPED_TIMED_OUT

    @pytest.mark.parametrize('category', sorted(PREEXISTING_BREAK_SKIP_CATEGORIES))
    def test_every_probe_skip_category_is_skipped_category(self, category: str) -> None:
        assert skip_path(enabled=True, timed_out=False, category=str(category)) is ProbePath.SKIPPED_CATEGORY


_FAILURE = ProbedFailure.of('test_failure', 'boom', None, ['tests/test_a.py::test_x'])


class TestMainProbeRecordInvariants:
    @pytest.mark.parametrize('verdict', [ProbeVerdict.INHERITED, ProbeVerdict.TASK_OWN])
    def test_a_weighed_verdict_needs_a_reason_off_the_cache_path(self, verdict: ProbeVerdict) -> None:
        with pytest.raises(ValueError, match=r'legacy_probe.*' + verdict.value + r'.*None'):
            MainProbeRecord(_FAILURE, ProbeDecision(ProbePath.LEGACY_PROBE, verdict))

    def test_a_cache_hit_carries_no_reason(self) -> None:
        MainProbeRecord(_FAILURE, ProbeDecision(ProbePath.PROBE_CACHE_HIT, ProbeVerdict.INHERITED), main_sha=_SHA)

        with pytest.raises(ValueError, match='probe_cache_hit'):
            MainProbeRecord(_FAILURE, ProbeDecision(
                ProbePath.PROBE_CACHE_HIT, ProbeVerdict.INHERITED, ProbeReason.SIGNATURE_MATCH,
            ))

    def test_a_failsafe_verdict_carries_no_reason(self) -> None:
        with pytest.raises(ValueError, match=r'error.*failsafe.*probe_passed'):
            MainProbeRecord(_FAILURE, ProbeDecision(ProbePath.ERROR, ProbeVerdict.FAILSAFE, ProbeReason.PROBE_PASSED))

    @pytest.mark.parametrize('path', sorted(SKIP_PATHS))
    def test_a_skipped_path_is_failsafe(self, path: ProbePath) -> None:
        with pytest.raises(ValueError, match=path.value):
            MainProbeRecord(_FAILURE, ProbeDecision(path, ProbeVerdict.TASK_OWN, ProbeReason.PROBE_PASSED))

    def test_skipped_builds_a_failsafe_record_with_no_main_sha(self) -> None:
        record = MainProbeRecord.skipped(_FAILURE, ProbePath.SKIPPED_TIMED_OUT)

        assert record.decision == ProbeDecision(ProbePath.SKIPPED_TIMED_OUT, ProbeVerdict.FAILSAFE)
        assert record.main_sha is None
        assert record.failure is _FAILURE
        assert not record.decision.inherited


class TestFailedTwiceOnMain:
    """What main failed twice rides only an inherited decision (tasks 15254, 15275)."""

    def test_an_inherited_decision_carries_the_ids(self) -> None:
        decision = ProbeDecision(
            ProbePath.LEGACY_PROBE, ProbeVerdict.INHERITED, ProbeReason.SIGNATURE_MATCH,
            failed_twice_on_main=frozenset({'A/tests/test_a.py::test_x'}),
        )

        assert decision.failed_twice_on_main == frozenset({'A/tests/test_a.py::test_x'})

    def test_the_ids_default_to_none(self) -> None:
        assert ProbeDecision(ProbePath.PROBE_CACHE_HIT, ProbeVerdict.INHERITED).failed_twice_on_main == frozenset()

    @pytest.mark.parametrize('verdict', [ProbeVerdict.TASK_OWN, ProbeVerdict.FAILSAFE])
    def test_ids_on_a_decision_not_inherited_are_refused(self, verdict: ProbeVerdict) -> None:
        with pytest.raises(ValueError, match=rf'{verdict.value}.*test_x'):
            ProbeDecision(ProbePath.LEGACY_PROBE, verdict, failed_twice_on_main=frozenset({'tests/test_a.py::test_x'}))


_ATTRIBUTED = ProbeDecision(
    ProbePath.BASELINE_HIT, ProbeVerdict.TASK_OWN, ProbeReason.BASELINE_ATTRIBUTED, cache_entry_age_secs=90.0,
)
_AUDITED = [
    pytest.param(
        ProbeDecision(ProbePath.LEGACY_PROBE, ProbeVerdict.TASK_OWN, ProbeReason.PROBE_PASSED),
        AuditOutcome.AGREED, 'agreed', id='task_own',
    ),
    pytest.param(
        ProbeDecision(ProbePath.LEGACY_PROBE, ProbeVerdict.INHERITED, ProbeReason.SIGNATURE_MATCH),
        AuditOutcome.DISAGREED, 'disagreed', id='inherited',
    ),
    pytest.param(
        ProbeDecision(ProbePath.WORKTREE_ERROR, ProbeVerdict.FAILSAFE),
        AuditOutcome.INCONCLUSIVE, 'inconclusive', id='failsafe',
    ),
]


class TestBaselineAttributed:
    """The guard answered from the gate pass at main's tip, so nothing ran on main (task 15697)."""

    def test_the_row_carries_the_reason_and_no_probe_field(self) -> None:
        data = MainProbeEvent(
            ProbeCallContext.task('7', 1, 'local'), MainProbeRecord(_FAILURE, _ATTRIBUTED, main_sha=_SHA),
        ).event_data()

        assert (data['path'], data['verdict'], data['reason']) == ('baseline_hit', 'task_own', 'baseline_attributed')
        assert data['cache_entry_age_secs'] == 90.0
        assert data['audit'] is None
        assert [data[key] for key in (
            'probe_host', 'worktree_setup_secs', 'probe_wall_secs', 'teardown_secs', 'probe_cpu_secs',
            'probe_scope', 'cold_fill_secs', 'flake_gate_secs',
        )] == [None] * 8


class TestAudit:
    """An audited call probed a red the baseline had cleared; its outcome is read off the probe's verdict (task 15697)."""

    @pytest.mark.parametrize(('decision', 'outcome', 'rendered'), _AUDITED)
    def test_the_outcome_follows_the_verdict(self, decision: ProbeDecision, outcome: AuditOutcome, rendered: str) -> None:
        record = MainProbeRecord(_FAILURE, decision, main_sha=_SHA, audited=True)
        event = MainProbeEvent(ProbeCallContext.task('7', 1, 'local'), record)

        assert record.audit is outcome
        assert event.event_data()['audit'] == rendered
        assert type(event.event_data()['audit']) is str
        assert (MAIN_PROBE_INFO_FORMAT % event.log_args()).endswith(f' audit={rendered}')

    @pytest.mark.parametrize(('decision', 'outcome', 'rendered'), _AUDITED)
    def test_an_unaudited_record_has_none(self, decision: ProbeDecision, outcome: AuditOutcome, rendered: str) -> None:
        assert MainProbeRecord(_FAILURE, decision, main_sha=_SHA).audit is None

    @pytest.mark.parametrize('path', sorted(SKIP_PATHS))
    def test_a_skipped_path_cannot_be_audited(self, path: ProbePath) -> None:
        with pytest.raises(ValueError, match=rf'{path.value}.*None'):
            MainProbeRecord(_FAILURE, ProbeDecision(path, ProbeVerdict.FAILSAFE), audited=True)

    def test_the_answer_an_audit_checks_is_not_itself_audited(self) -> None:
        with pytest.raises(ValueError, match=r'baseline_hit.*baseline_attributed'):
            MainProbeRecord(_FAILURE, _ATTRIBUTED, main_sha=_SHA, audited=True)


def _populated_event() -> MainProbeEvent:
    failure = ProbedFailure.of(
        'test_failure', 'boom',
        (module_leg_unit('A', 'test', 1),),
        ['tests/test_a.py::test_x', 'tests/test_b.py::test_y'],
    )
    decision = ProbeDecision(
        ProbePath.BASELINE_UNATTRIBUTABLE_FALLTHROUGH,
        ProbeVerdict.INHERITED,
        ProbeReason.SIGNATURE_MATCH,
        probe=ProbeRun(
            host='local',
            times=StageTimes(setup_secs=12.34, probe_secs=56.78, teardown_secs=1.5),
            cpu_secs=300.25,
            scope=ProbeScope(modules=('A',), test_scope_kinds=('file_scoped',), plan_hash='ph'),
        ),
        cold_fill=ColdFill(modules=('A',), secs=40.0),
        flake_gate_secs=7.25,
        cache_entry_age_secs=3.5,
    )
    record = MainProbeRecord(
        failure, decision, main_sha=_SHA, duration_secs=118.7654,
        tip_seeded=TipSeeded(seeded=True, entry_age_secs=60.0),
        ids_wholly_in_baseline=BaselineShadow(wholly=False, mapped_root_to_module=True),
    )
    return MainProbeEvent(
        ProbeCallContext.merge('42', 3, origin_is_local=False), record,
        main_tip_age_secs=900.0,
        failing_files_all_task_added=False,
        corroborated=Corroboration(within_6h=False, within_24h=True, within_72h=True, match=CorroborationMatch.TEST_IDS),
    )


def _skipped_event() -> MainProbeEvent:
    record = MainProbeRecord.skipped(ProbedFailure.of('infra_timeout', '', None, []), ProbePath.SKIPPED_CATEGORY)
    return MainProbeEvent(ProbeCallContext.task('7', 2, 'local'), record)


class TestEventData:
    def test_a_populated_event(self) -> None:
        assert _populated_event().event_data() == {
            'attempt': 3,
            'origin_host': 'remote',
            'probe_host': 'local',
            'main_sha': _SHA,
            'main_tip_age_secs': 900.0,
            'category': 'test_failure',
            'hint_digest': _digest('boom'),
            'failing_modules': ['A'],
            'failing_legs': [{'module': 'A', 'label': 'test'}],
            'n_failing_ids': 2,
            'failing_ids': ['tests/test_a.py::test_x', 'tests/test_b.py::test_y'],
            'path': 'baseline_unattributable_fallthrough',
            'verdict': 'inherited',
            'reason': 'signature_match',
            'worktree_setup_secs': 12.34,
            'probe_wall_secs': 56.78,
            'teardown_secs': 1.5,
            'probe_cpu_secs': 300.25,
            'probe_scope': {'modules': ['A'], 'test_scope_kinds': ['file_scoped'], 'plan_hash': 'ph'},
            'cold_fill_modules': ['A'],
            'cold_fill_secs': 40.0,
            'flake_gate_secs': 7.25,
            'cache_entry_age_secs': 3.5,
            'audit': None,
            'shadow': {
                'corroborated': {'6h': False, '24h': True, '72h': True, 'match': 'test_ids'},
                'tip_seeded': {'seeded': True, 'entry_age_secs': 60.0},
                'ids_wholly_in_baseline': {'wholly': False, 'mapped_root_to_module': True},
                'failing_files_all_task_added': False,
            },
        }

    def test_a_skipped_event_has_nulls_and_empty_lists(self) -> None:
        data = _skipped_event().event_data()

        assert data == {
            'attempt': 2,
            'origin_host': 'local',
            'probe_host': None,
            'main_sha': None,
            'main_tip_age_secs': None,
            'category': 'infra_timeout',
            'hint_digest': _digest(''),
            'failing_modules': [],
            'failing_legs': [],
            'n_failing_ids': 0,
            'failing_ids': [],
            'path': 'skipped_category',
            'verdict': 'failsafe',
            'reason': None,
            'worktree_setup_secs': None,
            'probe_wall_secs': None,
            'teardown_secs': None,
            'probe_cpu_secs': None,
            'probe_scope': None,
            'cold_fill_modules': [],
            'cold_fill_secs': None,
            'flake_gate_secs': None,
            'cache_entry_age_secs': None,
            'audit': None,
            'shadow': {
                'corroborated': None,
                'tip_seeded': None,
                'ids_wholly_in_baseline': None,
                'failing_files_all_task_added': None,
            },
        }
        assert all(type(data[key]) is str for key in ('path', 'verdict'))


class TestInfoLine:
    def test_a_populated_line(self) -> None:
        line = MAIN_PROBE_INFO_FORMAT % _populated_event().log_args()

        assert line == (
            'contagion_guard task=42 role=merge attempt=3 path=baseline_unattributable_fallthrough '
            'verdict=inherited reason=signature_match main=0123456789 cat=test_failure origin=remote '
            'probe_host=local setup=12.3s probe=56.8s cold_fill=40.0s flake_gate=7.2s '
            'corroborated=n/y/y:test_ids tip_seeded=True audit=-'
        )

    def test_a_skipped_line(self) -> None:
        line = MAIN_PROBE_INFO_FORMAT % _skipped_event().log_args()

        assert line == (
            'contagion_guard task=7 role=task attempt=2 path=skipped_category verdict=failsafe reason=- '
            'main=- cat=infra_timeout origin=local probe_host=- setup=0.0s probe=0.0s cold_fill=- '
            'flake_gate=0.0s corroborated=- tip_seeded=- audit=-'
        )


def test_duration_ms_rounds_the_guard_time() -> None:
    assert _populated_event().duration_ms == round(118.7654 * 1000)
    assert _skipped_event().duration_ms == 0


def _resources(cpu_usec: int | None) -> CommandResources:
    if cpu_usec is None:
        return CommandResources(capture=Capture.UNAVAILABLE, capture_reason='no cgroup')
    return CommandResources(capture=Capture.EXIT, capture_reason='exited', cpu_usec=cpu_usec)


class TestProbeCpuSecs:
    def test_sums_every_record_of_every_group(self) -> None:
        assert probe_cpu_secs([(_resources(1_500_000),), (_resources(500_000), _resources(250_000))]) == 2.25

    def test_none_when_no_record_exists(self) -> None:
        assert probe_cpu_secs([]) is None
        assert probe_cpu_secs([None]) is None
        assert probe_cpu_secs([()]) is None

    def test_none_when_any_record_is_unmeasured(self) -> None:
        assert probe_cpu_secs([(_resources(1_000_000), _resources(None))]) is None
