"""What a verify's test-unit sessions add up to (units/verify_record.py): one record however many legs
and modules ran, R1's no-verdict rule over all of them together, and the fields both verify events
carry (A8.4 How a session ended, R1, A8.8 rows 13a and 31)."""
from __future__ import annotations

import pytest
from _verify_cache_test_units import run, rust_unit
from _verify_cache_units_sessions import DEPLOYED, divergence, report, shared_path, unit_report

from orchestrator.deployed_sha import DeployedSha
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.verify_record import (
    CacheUse,
    LegSession,
    NoVerdict,
    OffReason,
    SessionUse,
    TestUnitsRecord,
    UnreportedReason,
)
from orchestrator.verify_evidence import Leg

RUST = docs.TestUnitClass.RUST
_ON = frozenset({RUST})
_LOG: frozenset[docs.TestUnitClass] = frozenset()
_ADDS, _PLATE, _BEAM = rust_unit('tests::adds'), rust_unit('beam::plate'), rust_unit('beam::cantilever')
_DECISION = docs.TestUnitDecision


def _session(
    use: SessionUse = SessionUse.REPORTED, *, module: str | None = 'alpha', leg: Leg = Leg.TEST,
    reason: OffReason | UnreportedReason | None = None, report_: docs.SessionReport | None = None, failed_units: bool = False,
    unended: bool = False, stopped: bool = False, classes_on: frozenset[docs.TestUnitClass] = _ON,
    faults: tuple[str, ...] = (), superseded: bool = False, fell_back: tuple[str, ...] = (),
) -> LegSession:
    if use is SessionUse.UNREPORTED and reason is None:
        reason = UnreportedReason.NO_REPORT
    if report_ is None and use in (SessionUse.REPORTED, SessionUse.VOID):
        report_ = report(divergences=(shared_path(_ADDS),)) if use is SessionUse.VOID else report()
    return LegSession(
        module, leg, use, reason, report_, failed_units, unended, stopped, classes_on, faults, superseded, fell_back=fell_back)


def _record(*sessions: LegSession) -> TestUnitsRecord:
    return TestUnitsRecord.of(DEPLOYED, sessions)


class TestOneRecordPerVerify:
    def test_the_records_of_several_modules_join_into_one(self):
        alpha = _record(_session(module='alpha'), _session(module='alpha', leg=Leg.LINT))
        beta = _record(_session(module='beta'))

        joined = TestUnitsRecord.joined([alpha, beta])

        assert joined is not None
        assert [(s.module, s.leg) for s in joined.sessions] == [('alpha', Leg.TEST), ('alpha', Leg.LINT), ('beta', Leg.TEST)]
        assert (joined.deployed_sha, joined.deployed_flagged) == (DEPLOYED.sha, False)
        assert joined.no_verdict is None and joined.second_run is False

    def test_they_join_under_the_verifys_role_and_host_which_a_second_run_keeps(self):
        records = [
            TestUnitsRecord.of(DEPLOYED, [_session(module=module)], role='merge', host='ws-1') for module in ('alpha', 'beta')
        ]

        joined = TestUnitsRecord.joined(records)

        assert joined is not None
        assert (joined.role, joined.host) == ('merge', 'ws-1')
        assert (joined.second_ran().role, joined.second_ran().host) == ('merge', 'ws-1')

    def test_they_join_under_every_class_any_of_them_left_unobserved(self):
        infra, gui = docs.TestUnitClass.INFRA, docs.TestUnitClass.GUI
        records = [TestUnitsRecord.of(DEPLOYED, (), classes=frozenset(docs.TestUnitClass), unobserved=frozenset(unobserved))
                   for unobserved in ((infra,), (), (gui,))]

        joined = TestUnitsRecord.joined(records)

        assert joined is not None and joined.unobserved == {infra, gui}

    def test_offline_recordings_join_into_one(self):
        joined = TestUnitsRecord.joined([TestUnitsRecord.of(DEPLOYED, (), offline_recording=True)] * 2)

        assert joined is not None and joined.offline_recording

    def test_no_records_join_into_none(self):
        assert TestUnitsRecord.joined([]) is None

    def test_a_flagged_deployed_sha_is_flagged_and_none_is_unknown(self):
        flagged = DeployedSha(sha='e' * 40, indeterminate=True, dirty_wire_path=False)

        assert TestUnitsRecord.of(flagged, ()).deployed_flagged is True
        assert (TestUnitsRecord.of(None, ()).deployed_sha, TestUnitsRecord.of(None, ()).deployed_flagged) == (None, None)


_OFF_BY_RULE = (OffReason.NO_CLASS_ALLOWED, OffReason.FORCED_OFF, OffReason.KILL_SWITCH, OffReason.NO_ACCESS)
_OFF_UNUSABLE = (OffReason.NO_CLIENT, OffReason.NOT_PREPARED, OffReason.KILL_SWITCH_UNREADABLE)
_CANARY_DUE = report(canary=docs.CanaryState.DUE)


class TestWhetherAVerifyUsedTheCache:
    """R1's streak: a verify used it, could not, or asked nothing of it."""

    @pytest.mark.parametrize(('record', 'use'), [
        *(pytest.param(_record(LegSession.off('alpha', Leg.TEST, reason)), CacheUse.NOT_ASKED, id=f'off-{reason}')
          for reason in _OFF_BY_RULE),
        *(pytest.param(_record(LegSession.off('alpha', Leg.TEST, reason)), CacheUse.UNUSABLE, id=f'off-{reason}')
          for reason in _OFF_UNUSABLE),
        pytest.param(_record(), CacheUse.NOT_ASKED, id='no-session'),
        pytest.param(_record(_session(SessionUse.UNUSED)), CacheUse.NOT_ASKED, id='unused'),
        pytest.param(_record(_session(SessionUse.UNUSED, faults=('no policy',))), CacheUse.UNUSABLE, id='unused-at-fault'),
        pytest.param(_record(_session(SessionUse.UNREPORTED)), CacheUse.UNUSABLE, id='unreported'),
        pytest.param(_record(_session()), CacheUse.USED, id='reported'),
        pytest.param(_record(_session(SessionUse.VOID)), CacheUse.USED, id='void'),
        pytest.param(_record(_session(report_=report(units=(unit_report(_ADDS),)), faults=('one unit',))),
                     CacheUse.USED, id='reported-with-a-fault'),
        pytest.param(_record(_session(report_=report(units=(unit_report(_ADDS),)), fell_back=(_PLATE,))),
                     CacheUse.UNUSABLE, id='a-unit-fell-back'),
        pytest.param(_record(_session(report_=report(canary=docs.CanaryState.FAILED))), CacheUse.UNUSABLE, id='canary-failed'),
        pytest.param(_record(_session(report_=_CANARY_DUE)), CacheUse.UNUSABLE, id='canary-never-ended'),
        pytest.param(_record(_session(), _session(report_=_CANARY_DUE)), CacheUse.UNUSABLE,
                     id='canary-never-ended-over-used'),
        pytest.param(_record(_session(report_=report(not_recorded={docs.NotRecordedReason.UNTRACED: 1}))),
                     CacheUse.UNUSABLE, id='untraced'),
        pytest.param(_record(_session(report_=report(units=(
            unit_report(_ADDS), unit_report(_PLATE, reason=docs.DecisionReason.UNDECIDED))))),
                     CacheUse.UNUSABLE, id='a-unit-no-call-decided'),
        pytest.param(_record(_session(report_=report(units=(
            unit_report(_ADDS), unit_report(_PLATE, reason=docs.DecisionReason.FLAKE_DEBT_UNREADABLE))))),
                     CacheUse.UNUSABLE, id='the-flake-debt-could-not-be-read'),
        pytest.param(_record(_session(report_=report(units=(
            unit_report(_ADDS, reason=docs.DecisionReason.FAULT), unit_report(_PLATE, reason=docs.DecisionReason.RETRY))))),
                     CacheUse.USED, id='units-run-for-other-reasons'),
        pytest.param(_record(_session(report_=report(not_recorded={docs.NotRecordedReason.LIVE: 1}))),
                     CacheUse.USED, id='not-recorded-otherwise'),
        pytest.param(_record(_session()).second_ran(), CacheUse.UNUSABLE, id='second-run'),
        pytest.param(_record(_session(), _session(SessionUse.UNREPORTED)), CacheUse.UNUSABLE, id='unusable-over-used'),
        pytest.param(_record(_session(SessionUse.UNUSED), _session()), CacheUse.USED, id='used-over-not-asked'),
    ])
    def test_is_told_from_all_its_sessions_together(self, record, use):
        assert record.cache_use is use


class TestR1:
    def test_a_passing_verify_with_a_void_session_has_no_verdict(self):
        assert _record(_session(), _session(SessionUse.VOID)).no_verdict_for(True) is NoVerdict.VOID

    def test_a_passing_verify_with_an_unreported_session_of_a_class_on_has_no_verdict(self):
        assert _record(_session(), _session(SessionUse.UNREPORTED)).no_verdict_for(True) is NoVerdict.UNREPORTED

    def test_an_unreported_session_of_log_classes_only_keeps_the_verdict(self):
        assert _record(_session(SessionUse.UNREPORTED, classes_on=_LOG)).no_verdict_for(True) is None

    def test_a_lost_lint_report_beside_a_test_report_is_one_no_verdict(self):
        record = _record(_session(leg=Leg.TEST), _session(SessionUse.UNREPORTED, leg=Leg.LINT))

        assert record.no_verdict_for(True) is NoVerdict.UNREPORTED

    @pytest.mark.parametrize('use', [SessionUse.VOID, SessionUse.UNREPORTED])
    def test_a_pass_keeps_its_verdict_over_a_session_whose_commands_result_was_superseded(self, use):
        record = _record(_session(use, superseded=True), _session())

        assert record.no_verdict_for(True) is None
        assert record.refuses_later_pass() is None

    @pytest.mark.parametrize(('use', 'no_verdict'), [
        (SessionUse.VOID, NoVerdict.VOID), (SessionUse.UNREPORTED, NoVerdict.UNREPORTED),
    ])
    def test_a_pass_whose_superseding_session_left_a_gap_has_no_verdict(self, use, no_verdict):
        record = _record(_session(SessionUse.UNREPORTED, superseded=True), _session(use))

        assert record.no_verdict_for(True) is no_verdict

    def test_a_failing_verify_reads_the_units_of_superseded_sessions_too(self):
        unended = _session(SessionUse.UNREPORTED, unended=True, superseded=True)

        assert _record(unended, _session()).no_verdict_for(False) is NoVerdict.UNENDED
        assert _record(unended, _session(failed_units=True)).no_verdict_for(False) is None

    def test_a_failing_verify_with_an_unended_unit_and_no_failed_unit_has_no_verdict(self):
        record = _record(_session(), _session(SessionUse.UNREPORTED, unended=True))

        assert record.no_verdict_for(False) is NoVerdict.UNENDED

    def test_a_unit_left_unended_by_the_dispatchers_timeout_keeps_the_verdict(self):
        assert _record(_session(unended=True, stopped=True)).no_verdict_for(False) is None

    def test_a_failed_unit_in_any_session_keeps_the_verdict(self):
        record = _record(_session(unended=True), _session(leg=Leg.LINT, failed_units=True))

        assert record.no_verdict_for(False) is None

    def test_a_failing_verify_keeps_its_verdict_over_a_void_or_unreported_session(self):
        assert _record(_session(SessionUse.VOID), _session(SessionUse.UNREPORTED)).no_verdict_for(False) is None

    def test_sessions_that_were_off_or_unused_keep_the_verdict(self):
        record = _record(_session(SessionUse.OFF, reason=OffReason.NO_CLASS_ALLOWED), _session(SessionUse.UNUSED))

        assert record.no_verdict_for(True) is None
        assert record.no_verdict_for(False) is None


@pytest.mark.defect('review:15449:39389d7586c1')
class TestARedTurnedIntoAPassAfterItsSessionsWereSettled:
    """R1 let the red stand, so whoever turns it into a pass must ask it again, for a pass."""

    @pytest.mark.parametrize(('use', 'no_verdict'), [
        (SessionUse.VOID, NoVerdict.VOID), (SessionUse.UNREPORTED, NoVerdict.UNREPORTED),
    ])
    def test_is_refused_for_the_no_verdict_a_pass_would_have_had(self, use, no_verdict):
        settled = _record(_session(), _session(use)).settled(None)

        assert settled.refuses_later_pass() is no_verdict

    def test_is_allowed_when_a_pass_would_have_kept_its_verdict(self):
        assert _record(_session(), _session(SessionUse.UNREPORTED, classes_on=_LOG)).refuses_later_pass() is None

    def test_is_allowed_when_the_red_is_that_of_a_second_run_with_no_sessions(self):
        settled = _record(_session(SessionUse.VOID)).settled(NoVerdict.UNBACKED).second_ran()

        assert settled.refuses_later_pass() is None


class TestALegSessionsReason:
    @pytest.mark.parametrize(('use', 'reason'), [
        (SessionUse.OFF, UnreportedReason.NO_REPORT), (SessionUse.UNREPORTED, OffReason.NO_CLIENT),
        (SessionUse.UNUSED, OffReason.NO_CLIENT), (SessionUse.UNUSED, UnreportedReason.NO_REPORT),
    ])
    def test_is_one_of_its_own_ending(self, use, reason):
        with pytest.raises(ValueError, match='reason'):
            _session(use, reason=reason)

    @pytest.mark.parametrize('use', [SessionUse.OFF, SessionUse.UNREPORTED])
    def test_is_never_missing_from_an_off_or_an_unreported_session(self, use):
        with pytest.raises(ValueError, match='reason'):
            LegSession('alpha', Leg.TEST, use, None, None, False, False, False, _LOG)


class TestWhatAVerifyRestsOn:
    def test_the_replay_citations_are_those_of_units_decided_replay(self):
        replayed = unit_report(_ADDS, decision=_DECISION.REPLAY, cites=docs.Citation(3, 7))
        would = unit_report(_PLATE, decision=_DECISION.WOULD_REPLAY, cites=docs.Citation(4, 7))
        record = _record(_session(report_=report(units=(replayed, would))))

        assert record.replay_citations == (docs.Citation(3, 7),)

    def test_the_replay_citations_cover_the_builds_programs_were_left_out_on(self):
        replayed = unit_report(_ADDS, decision=_DECISION.REPLAY, cites=docs.Citation(3, 7))
        left_out = docs.LeftOutProgram('fixture-core@debug', ('tests::adds',), docs.BuildCitation(3, 7))
        record = _record(_session(report_=report(units=(replayed,), left_out=(left_out,))))

        assert record.replay_citations == (docs.Citation(3, 7), docs.BuildCitation(3, 7))

    def test_a_leg_rests_on_replays_when_a_unit_replayed_or_a_program_was_left_out(self):
        replayed = unit_report(_ADDS, decision=_DECISION.REPLAY, cites=docs.Citation(3, 7))
        would = unit_report(_PLATE, decision=_DECISION.WOULD_REPLAY, cites=docs.Citation(4, 7))
        left_out = docs.LeftOutProgram('fixture-core@debug', ('tests::adds',), docs.BuildCitation(5, 7))

        assert _session(report_=report(units=(replayed,))).replayed is True
        assert _session(report_=report(left_out=(left_out,))).replayed is True
        assert _session(report_=report(units=(would,))).replayed is False
        assert _session(SessionUse.OFF, reason=OffReason.NO_CLIENT).replayed is False

    @pytest.mark.defect('review:15449:001eebaff99d')
    def test_a_leg_whose_lost_report_may_have_held_a_replay_rests_on_replays(self):
        assert _session(SessionUse.UNREPORTED, classes_on=_ON).replayed is True
        assert _session(SessionUse.UNREPORTED, classes_on=_LOG).replayed is False
        assert _session(SessionUse.UNUSED, classes_on=_ON).replayed is False


class TestEventFields:
    def test_counts_every_complete_report_of_the_verify_and_names_the_programs_left_out(self):
        cited = docs.Citation(3, 7)
        test = report(
            units=(
                unit_report(_ADDS, decision=_DECISION.REPLAY, cites=cited, cpu_seconds=2.0),
                unit_report(_PLATE, decision=_DECISION.WOULD_REPLAY, cites=docs.Citation(4, 7), cpu_seconds=1.5),
                unit_report(_BEAM, reason=docs.DecisionReason.NO_RECORDING),
            ),
            recordings=(run(_BEAM),),
            built=(docs.ProgramTests('reify-eval::harness_modal@debug', ('beam::cantilever',)),),
            left_out=tuple(docs.LeftOutProgram(program, ('tests::adds',), docs.BuildCitation(5, 7))
                           for program in ('fixture-tools@debug', 'fixture-core@debug')),
            checked_builds=('reify-eval::harness_modal@debug',),
            not_recorded={docs.NotRecordedReason.FAILED: 1},
        )
        lint = report(
            units=(unit_report('tests/infra/check.sh', unit_class=docs.TestUnitClass.INFRA,
                               reason=docs.DecisionReason.PINNED),),
            not_recorded={docs.NotRecordedReason.FAILED: 2, docs.NotRecordedReason.LIVE: 1},
            divergences=(divergence(docs.DivergenceKind.MISSED_INPUT, _BEAM), divergence(docs.DivergenceKind.WRONG_BUILD,
                                                                                        'fixture-core@debug')),
        )
        record = _record(
            _session(report_=test), _session(leg=Leg.LINT, report_=lint),
            _session(SessionUse.UNREPORTED, module='beta', faults=('prepare failed',), superseded=True),
            _session(SessionUse.OFF, module='gamma', reason=OffReason.FORCED_OFF),
        )

        fields = record.event_fields()

        assert fields == {
            'deployed_sha': DEPLOYED.sha, 'deployed_sha_flagged': False,
            'sessions': [
                {'module': 'alpha', 'leg': 'test', 'ending': 'reported', 'reason': None, 'faults': [], 'superseded': False},
                {'module': 'alpha', 'leg': 'lint', 'ending': 'reported', 'reason': None, 'faults': [], 'superseded': False},
                {'module': 'beta', 'leg': 'test', 'ending': 'unreported', 'reason': 'no_report',
                 'faults': ['prepare failed'], 'superseded': True},
                {'module': 'gamma', 'leg': 'test', 'ending': 'off', 'reason': 'forced_off', 'faults': [], 'superseded': False},
            ],
            'replayed': 1, 'would_replay': 1, 'ran': 2,
            'ran_because': {'no_recording': 1, 'pinned': 1},
            'not_recorded': {'failed': 3, 'live': 1},
            'recordings': 1, 'builds': 0, 'programs_built': 1,
            'programs_left_out': ['fixture-core@debug', 'fixture-tools@debug'], 'contents_checked': 1,
            'checked': 1, 'divergences': {'missed_input': 1, 'wrong_build': 1}, 'saved_cpu_seconds': 3.5,
            'tracer_cpu_seconds': pytest.approx(test.tracer_cpu_seconds + lint.tracer_cpu_seconds),
            'no_verdict': None, 'second_run': False,
        }

    def test_a_record_of_a_second_run_says_so_with_the_first_runs_no_verdict(self):
        record = _record(_session(SessionUse.VOID))
        settled = record.settled(NoVerdict.VOID).second_ran()

        fields = settled.event_fields()

        assert (fields['no_verdict'], fields['second_run'], fields['divergences']) == ('void', True, {'shared_path': 1})
        assert fields['sessions'] == [
            {'module': 'alpha', 'leg': 'test', 'ending': 'void', 'reason': None, 'faults': [], 'superseded': False},
        ]
