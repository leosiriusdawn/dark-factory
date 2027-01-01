"""The session's report (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4 The session, R3, R10),
built from a hand-made session directory: its session.json, journal, decisions, collected units and
saved pass, with every observation asked through an injected ask."""
from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from _verify_cache_test_units import NOW, PROGRAM, build, run, rust_unit, session
from _verify_cache_unit_dirs import write_later_run

from orchestrator.verify_cache.units import collector, decide, journal, parts
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import session as session_report
from orchestrator.verify_cache.units.documents import SavedPass, SavedProgram
from orchestrator.verify_cache.units.observations import Asked, NotAskable

D, R, E, NR = docs.TestUnitDecision, docs.DecisionReason, docs.TestUnitEnding, docs.NotRecordedReason
K = parts.ObservationKind
POLICY_KEY = 'ab' * 8
UNITS_TEMP_BASE = '/scratch/units'
IDENTITY = 'identity-2'
PROGRAM_PATH = '/w/target/debug/deps/harness_modal-0123'
TESTS = ('beam::cantilever', 'beam::plate', 'beam::shell', 'beam::truss', 'beam::frame', 'beam::arch')
LAUNCH = parts.RecordedLaunch(
    parts.ProcessStart(env={'PATH': '/bin'}, cpus=2, affinity=(0, 1), limits={}), files={}, facts={'nextest': '1'},
)
START = parts.ProcessStart(env={'PATH': '/usr/bin'}, cpus=4, affinity=(0, 1, 2, 3), limits={'nofile': (1024, 4096)})
SHARED = parts.Observation(K.FILE, 'target/debug/out.json', 'sha256:before')
TRACKED = parts.Observation(K.TRACKED, 'crates/reify-eval/data/beam.json', 'blob:1f 100644')
CLASSES = {docs.TestUnitClass.RUST: docs.ClassState.ON, docs.TestUnitClass.INFRA: docs.ClassState.LOG}


def _command(test_unit: str, env: Mapping[str, str] | None = None) -> parts.TestUnitCommand:
    start = START if env is None else replace(START, env=env)
    return parts.TestUnitCommand(('target/debug/deps/harness_modal-0123', '--exact', test_unit), '@DF_CHECKOUT@', start)


@dataclass
class Scene:
    """A session directory being written, and the answers its observations get now."""

    directory: Path
    answers: dict[str, Asked | NotAskable] = field(default_factory=dict)
    held: list[docs.CitedRun] = field(default_factory=list)
    clock_ns: int = 1_000

    def ask(self, kind: parts.ObservationKind, path: str) -> Asked | NotAskable:
        return self.answers.get(path) or Asked(_recorded_answer(path), 0)

    def seams(self) -> session_report.Seams:
        return session_report.Seams(ask=lambda _session_dir, _key: self.ask, host=lambda: 'fallback-host')

    def _tick(self) -> int:
        self.clock_ns += 10
        return self.clock_ns

    def entered(
        self, test_unit: str, unit_dir: str, *, unit_class: docs.TestUnitClass = docs.TestUnitClass.RUST,
        attempt: int = 1, command_matched: bool | None = None,
    ) -> journal.Entered:
        journal.unit_directory(self.directory, unit_dir).mkdir(parents=True)
        record = journal.Entered(
            test_unit=test_unit, unit_class=unit_class, attempt=attempt, limit_seconds=None, unit_dir=unit_dir,
            policy_key=POLICY_KEY, untraced_reason=None if attempt == 1 else journal.UntracedReason.LATER_ATTEMPT,
            started_ns=self._tick(), pid=1, cwd='/w', unit_temp=f'{UNITS_TEMP_BASE}/df-unit-{unit_dir}',
            command_matched=command_matched,
        )
        journal.append(self.directory, record)
        return record

    def ran(
        self, test_unit: str, unit_dir: str, *, exit_code: int = 0, unit_class: docs.TestUnitClass = docs.TestUnitClass.RUST,
        attempt: int = 1, command_matched: bool | None = None, env: Mapping[str, str] | None = None,
        observations: tuple[parts.Observation, ...] = (TRACKED,), later: Sequence[int] = (), stopped: bool = False,
    ) -> collector.CollectedUnit:
        """One attempt of *test_unit*, and a later run that ended with each exit code of *later*."""
        self.entered(test_unit, unit_dir, unit_class=unit_class, attempt=attempt, command_matched=command_matched)
        journal.append(self.directory, journal.Ended(unit_dir, exit_code, None, stopped, 0.25, 0.5))
        for number, code in enumerate(later, start=1):
            write_later_run(self.directory, unit_dir, number, exit_code=code)
        reasons = {NR.INCOMPLETE} if stopped else {NR.FAILED} if exit_code else set()
        if attempt > 1:
            reasons.add(NR.LATER_ATTEMPT)
        collected = collector.CollectedUnit(
            test_unit=test_unit, unit_class=unit_class, unit_dir=unit_dir, attempt=attempt,
            ended=E.STOPPED if stopped else E.PASSED if exit_code == 0 else E.FAILED, exit_code=exit_code, signal=None,
            started_at=NOW + timedelta(seconds=self.clock_ns), wall_seconds=0.5, cpu_seconds=0.25,
            tracer_cpu_seconds=0.125, command=_command(test_unit, env),
            outputs=(parts.RecordedOutput(collector.output_placeholder(1), b'out\n'),),
            observations=parts.ObservationSet(observations), writes=(), live=(), reasons=frozenset(reasons), fault=None,
        )
        collector.dump_collected(self.directory, collected)
        return collected

    def replayed(self, test_unit: str) -> None:
        journal.append(self.directory, journal.Replayed(
            test_unit=test_unit, unit_class=docs.TestUnitClass.RUST, attempt=1, started_ns=self._tick(), pid=1,
            policy_key=POLICY_KEY,
        ))

    def decided(
        self, test_unit: str, decision: docs.TestUnitDecision, *, observations: tuple[parts.Observation, ...] = (TRACKED,),
        reason: docs.DecisionReason = R.HELD, unit_class: docs.TestUnitClass = docs.TestUnitClass.RUST,
        launch: parts.RecordedLaunch | None = None, unheld: docs.Unheld | None = None,
    ) -> docs.CitedRun | None:
        """Writes *test_unit*'s decision, which holds a recording unless it runs for a reason that is not
        compared; the recording is one of the session's, made under *launch*, or else under the launch
        of the run() helper, which is not the pass's LAUNCH."""
        held = None
        if decision is not D.RUN or reason in docs.RUN_AND_COMPARED:
            recorded = replace(run(test_unit, unit_class=unit_class, observations=observations, cpu_seconds=0.75),
                               command=_command(test_unit))
            if launch is not None:
                recorded = replace(recorded, launch=launch)
            held = docs.CitedRun(docs.Citation(len(self.held) + 1, 7), recorded)
            self.held.append(held)
            recordings = docs.dump_recordings(docs.SessionRecordings(tuple(self.held), ()))
            (self.directory / 'recordings').write_text(recordings)
        decide.write_decision(self.directory, decide.Decided(test_unit, unit_class, decision, reason, held, unheld))
        return held

    def report(self) -> docs.SessionReport:
        return session_report.build_report(self.directory, self.seams())


def _recorded_answer(path: str) -> str:
    return {SHARED.path: SHARED.answer, TRACKED.path: TRACKED.answer}.get(path, 'answer')


@pytest.fixture
def scene(tmp_path: Path) -> Scene:
    directory = tmp_path / 'session'
    directory.mkdir()
    given = session(classes=CLASSES, recordings=str(directory / 'recordings'))
    (directory / journal.SESSION_FILE).write_text(docs.dump_session(given))
    journal.append(directory, journal.FirstUse(host='ws-7', pid=1, sid=1, cwd='/w', at=NOW))
    (directory / journal.PASSES_DIR).mkdir()
    saved = SavedPass(docs.TestUnitClass.RUST, LAUNCH, (
        SavedProgram(PROGRAM, PROGRAM_PATH, IDENTITY, TESTS, build()),
    ))
    (directory / journal.PASSES_DIR / 'pass-1').write_text(json.dumps(saved.to_wire()))
    journal.append(directory, journal.Opened(NOW, 'pass-1', (PROGRAM_PATH,)))
    return Scene(directory)


def _unit(report: docs.SessionReport, test_unit: str) -> docs.TestUnitReport:
    [unit] = [unit for unit in report.units if unit.test_unit == test_unit]
    return unit


def _recordings(report: docs.SessionReport, test_unit: str) -> list[docs.RecordedRun]:
    return [recording for recording in report.recordings if recording.test_unit == test_unit]


def test_a_replayed_unit_cites_its_recording_and_makes_no_new_one(scene: Scene) -> None:
    unit = rust_unit(TESTS[0])
    held = scene.decided(unit, D.REPLAY)
    scene.replayed(unit)

    report = scene.report()

    assert held is not None
    assert _unit(report, unit) == docs.TestUnitReport(
        unit, docs.TestUnitClass.RUST, D.REPLAY, R.HELD, E.REPLAYED, None, None, held.cites, 0.75, (), (),
    )
    assert _recordings(report, unit) == []
    assert report.saved_cpu_seconds == 0.75


def test_a_would_be_replay_that_passed_is_checked_and_recorded_again_with_its_pass(scene: Scene) -> None:
    unit = rust_unit(TESTS[1])
    held = scene.decided(unit, D.WOULD_REPLAY)
    collected = scene.ran(unit, 'u-would', command_matched=True)

    report = scene.report()

    assert held is not None
    reported = _unit(report, unit)
    assert (reported.decision, reported.reason, reported.ended) == (D.WOULD_REPLAY, R.HELD, E.PASSED)
    assert (reported.cpu_seconds, reported.tracer_cpu_seconds, reported.cites) == (0.25, 0.125, held.cites)
    assert report.checked == 1
    [recording] = _recordings(report, unit)
    assert recording.code == (IDENTITY,)
    assert recording.launch == LAUNCH
    assert (recording.observations, recording.command, recording.outputs) == (
        collected.observations, collected.command, collected.outputs,
    )
    assert recording.ran_at == collected.started_at


@pytest.mark.parametrize(('launch', 'of_no_use_to_begin'), [(LAUNCH, True), (None, False)],
                         ids=['held-under-the-pass-launch', 'held-under-another-launch'])
def test_a_held_unit_whose_command_differed_ran_naming_the_variable(
    scene: Scene, launch: parts.RecordedLaunch | None, of_no_use_to_begin: bool,
) -> None:
    unit = rust_unit(TESTS[2])
    held = scene.decided(unit, D.REPLAY, launch=launch)
    scene.ran(unit, 'u-differs', command_matched=False, env={**START.env, 'DF_NEW': 'x'})

    report = scene.report()

    assert held is not None
    reported = _unit(report, unit)
    assert (reported.decision, reported.reason, reported.cites) == (D.RUN, R.COMMAND_DIFFERS, held.cites)
    assert (reported.differing, reported.differed) == ((docs.CommandPart.ENV,), ('DF_NEW',))
    assert reported.of_no_use_to_begin is of_no_use_to_begin
    assert report.citations_of_no_use_to_begin == ((held.cites,) if of_no_use_to_begin else ())
    assert report.checked == 0


def test_a_would_be_replay_held_under_the_pass_launch_whose_command_matched_is_of_use_to_begin(scene: Scene) -> None:
    unit = rust_unit(TESTS[1])
    scene.decided(unit, D.WOULD_REPLAY, launch=LAUNCH)
    scene.ran(unit, 'u-would', command_matched=True)

    report = scene.report()

    reported = _unit(report, unit)
    assert (reported.decision, reported.of_no_use_to_begin) == (D.WOULD_REPLAY, False)
    assert report.citations_of_no_use_to_begin == ()


def test_a_unit_whose_recording_no_longer_held_reports_what_no_longer_answered(scene: Scene) -> None:
    unit = rust_unit(TESTS[3])
    unheld = docs.Unheld(TRACKED.kind, TRACKED.path)
    scene.decided(unit, D.RUN, reason=R.NOT_HELD, unheld=unheld)
    scene.ran(unit, 'u-not-held')

    reported = _unit(scene.report(), unit)

    assert (reported.decision, reported.reason, reported.unheld) == (D.RUN, R.NOT_HELD, unheld)


def test_a_pinned_unit_run_with_the_recordings_command_cites_it_and_is_checked(scene: Scene) -> None:
    unit = rust_unit(TESTS[2])
    held = scene.decided(unit, D.RUN, reason=R.PINNED)
    scene.ran(unit, 'u-pinned', command_matched=True)

    report = scene.report()

    assert held is not None
    reported = _unit(report, unit)
    assert (reported.decision, reported.reason, reported.cites) == (D.RUN, R.PINNED, held.cites)
    assert (report.checked, report.held_units) == (1, {unit})
    assert len(_recordings(report, unit)) == 1


def test_a_pinned_unit_whose_command_differed_is_reported_pinned_and_cites_nothing(scene: Scene) -> None:
    unit = rust_unit(TESTS[2])
    scene.decided(unit, D.RUN, reason=R.PINNED)
    scene.ran(unit, 'u-pinned', command_matched=False, env={**START.env, 'DF_NEW': 'x'})

    report = scene.report()

    reported = _unit(report, unit)
    assert (reported.decision, reported.reason, reported.cites) == (D.RUN, R.PINNED, None)
    assert report.checked == 0


def test_a_unit_no_call_decided_ran_undecided_and_one_with_no_end_is_unended(scene: Scene) -> None:
    scene.ran('scripts/infra.sh', 'u-infra', unit_class=docs.TestUnitClass.INFRA)
    unended = rust_unit(TESTS[3])
    scene.decided(unended, D.RUN, reason=R.NO_RECORDING)
    scene.entered(unended, 'u-unended')

    report = scene.report()

    infra = _unit(report, 'scripts/infra.sh')
    assert (infra.decision, infra.reason, infra.ended) == (D.RUN, R.UNDECIDED, E.PASSED)
    [recording] = _recordings(report, 'scripts/infra.sh')
    assert recording.code == ()
    assert recording.launch == parts.RecordedLaunch(START, files={}, facts={})
    stopped = _unit(report, unended)
    assert (stopped.reason, stopped.ended, stopped.cpu_seconds) == (R.NO_RECORDING, E.UNENDED, None)
    assert _recordings(report, unended) == []


@pytest.mark.defect('review:15447:1c39b008daf8')
def test_in_a_retry_session_a_unit_no_call_decided_ran_for_retry(scene: Scene) -> None:
    (scene.directory / journal.SESSION_FILE).write_text(docs.dump_session(session(retry=True, classes=CLASSES)))
    scene.ran('scripts/infra.sh', 'u-infra', unit_class=docs.TestUnitClass.INFRA)
    unit = rust_unit(TESTS[5])
    scene.decided(unit, D.RUN, reason=R.RETRY)
    scene.ran(unit, 'u-rust')

    report = scene.report()

    for test_unit in ('scripts/infra.sh', unit):
        reported = _unit(report, test_unit)
        assert (reported.decision, reported.reason) == (D.RUN, R.RETRY)
    assert report.decided == {R.RETRY: 2}


def test_the_report_of_a_session_whose_canary_failed_says_so_and_why_its_units_ran(scene: Scene) -> None:
    failed = session(canary=docs.CanaryState.FAILED, classes=CLASSES)
    (scene.directory / journal.SESSION_FILE).write_text(docs.dump_session(failed))
    scene.ran('scripts/infra.sh', 'u-infra', unit_class=docs.TestUnitClass.INFRA)

    report = scene.report()

    assert report.canary is docs.CanaryState.FAILED
    assert report.decided == {R.CANARY_FAILED: 1}
    assert report.divergences == ()


def test_a_failed_unit_is_not_recorded_and_its_later_attempts_change_nothing(scene: Scene) -> None:
    unit = rust_unit(TESTS[4])
    scene.decided(unit, D.RUN, reason=R.NO_RECORDING)
    scene.ran(unit, 'u-failed', exit_code=1)
    scene.ran(unit, 'u-again', attempt=2)

    report = scene.report()

    reported = _unit(report, unit)
    assert (reported.decision, reported.reason, reported.ended) == (D.RUN, R.NO_RECORDING, E.FAILED)
    assert _recordings(report, unit) == []
    assert report.not_recorded[NR.FAILED] == 1


def test_a_replayed_unit_whose_shared_observation_changed_voids_the_session(scene: Scene) -> None:
    unit = rust_unit(TESTS[0])
    scene.decided(unit, D.REPLAY, observations=(TRACKED, SHARED))
    scene.replayed(unit)
    scene.answers[SHARED.path] = Asked('sha256:after', 0)

    report = scene.report()

    assert report.divergences == (docs.Divergence(
        docs.DivergenceKind.SHARED_PATH, unit, docs.TestUnitClass.RUST, parts.ObservationSet((TRACKED, SHARED)), None,
    ),)
    assert report.void


def test_a_unit_whose_shared_observation_an_earlier_test_wrote_is_not_recorded(scene: Scene) -> None:
    unit = rust_unit(TESTS[5])
    scene.decided(unit, D.RUN, reason=R.NO_RECORDING)
    scene.ran(unit, 'u-shared', observations=(TRACKED, SHARED))
    scene.answers[SHARED.path] = Asked(SHARED.answer, 10**12)

    report = scene.report()

    assert _recordings(report, unit) == []
    assert report.not_recorded[NR.SHARED_PATH] == 1
    assert not report.void


def test_the_report_names_the_built_programs_their_builds_and_the_host(scene: Scene) -> None:
    report = scene.report()

    assert report.built == (docs.ProgramTests(PROGRAM, TESTS),)
    assert report.builds == (build(),)
    assert report.host == 'ws-7'
    assert (report.ending, report.canary, report.drawn, report.left_out, report.complete) == (
        docs.SessionEnding.CLOSED, docs.CanaryState.NOT_DUE, (), (), True,
    )


def test_a_session_the_collector_abandoned_ends_abandoned(scene: Scene) -> None:
    (scene.directory / journal.COLLECTOR_STATE).write_text(json.dumps({'ending': 'abandoned'}))

    assert scene.report().ending is docs.SessionEnding.ABANDONED


def test_the_report_written_reads_back_equal(scene: Scene) -> None:
    unit, differs = rust_unit(TESTS[1]), rust_unit(TESTS[2])
    scene.decided(unit, D.WOULD_REPLAY)
    scene.ran(unit, 'u-would', command_matched=True)
    scene.decided(differs, D.REPLAY, launch=LAUNCH)
    scene.ran(differs, 'u-differs', command_matched=False, env={**START.env, 'DF_NEW': 'x'})
    report = scene.report()
    assert _unit(report, differs).of_no_use_to_begin

    session_report.write_report(scene.directory, report)

    assert docs.load_report((scene.directory / journal.REPORT).read_bytes()) == report


def _mistype_decision(scene: Scene, test_unit: str) -> None:
    path = scene.directory / journal.DECIDED_DIR / decide.decision_key(test_unit) / journal.DECISION
    path.write_text(json.dumps({**json.loads(path.read_text()), 'held': 'not a recording'}))


def _lose_the_recording(scene: Scene, _test_unit: str) -> None:
    (scene.directory / 'recordings').write_text(docs.dump_recordings(docs.SessionRecordings((), ())))


def _lose_the_recordings(scene: Scene, _test_unit: str) -> None:
    (scene.directory / 'recordings').unlink()


_UNREADABLE = pytest.mark.parametrize('damage', [_mistype_decision, _lose_the_recording, _lose_the_recordings],
                                      ids=['mistyped', 'its-recording-gone', 'no-recordings-file'])


@_UNREADABLE
def test_an_entered_unit_whose_decision_cannot_be_typed_ran_undecided(
    scene: Scene, damage: Callable[[Scene, str], None],
) -> None:
    unit = rust_unit(TESTS[4])
    scene.decided(unit, D.WOULD_REPLAY)
    damage(scene, unit)
    scene.ran(unit, 'u-mistyped', command_matched=True)

    reported = _unit(scene.report(), unit)

    assert (reported.decision, reported.reason, reported.cites) == (D.RUN, R.UNDECIDED, None)


@_UNREADABLE
def test_a_replayed_unit_whose_decision_cannot_be_typed_is_no_report(
    scene: Scene, damage: Callable[[Scene, str], None],
) -> None:
    unit = rust_unit(TESTS[5])
    scene.decided(unit, D.REPLAY)
    damage(scene, unit)
    scene.replayed(unit)

    with pytest.raises(ValueError, match='replayed'):
        scene.report()


def test_a_pass_document_that_cannot_be_typed_is_refused_as_a_document(scene: Scene) -> None:
    path = scene.directory / journal.PASSES_DIR / 'pass-1'
    path.write_text(json.dumps({**json.loads(path.read_text()), 'programs': 'none'}))

    with pytest.raises(docs.DocumentError, match='pass'):
        scene.report()


# --- divergences (A8.6) --------------------------------------------------------------------------------

DK, LR = docs.DivergenceKind, docs.LaterRunOutcome
#: Read in place of TRACKED by the run whose observations a case tells apart from its recording's.
ELSEWHERE = parts.Observation(K.TRACKED, 'crates/reify-eval/data/plate.json', 'blob:2e 100644')


def test_a_would_be_replay_that_failed_with_two_later_failures_is_a_missed_input(scene: Scene) -> None:
    unit = rust_unit(TESTS[1])
    scene.decided(unit, D.WOULD_REPLAY)
    scene.ran(unit, 'u-missed', exit_code=7, command_matched=True, observations=(TRACKED, ELSEWHERE), later=(7, 7))

    report = scene.report()

    assert report.divergences == (docs.Divergence(
        DK.MISSED_INPUT, unit, docs.TestUnitClass.RUST, parts.ObservationSet((TRACKED,)),
        parts.ObservationSet((TRACKED, ELSEWHERE)), (LR.FAILED, LR.FAILED),
    ),)
    reported = _unit(report, unit)
    assert (reported.decision, reported.reason, reported.ended) == (D.WOULD_REPLAY, R.HELD, E.FAILED)
    assert (report.checked, report.held_units, report.void) == (1, frozenset(), False)


def test_the_later_runs_are_neither_units_nor_attempts_nor_recorded_nor_counted(scene: Scene) -> None:
    unit = rust_unit(TESTS[1])
    scene.decided(unit, D.WOULD_REPLAY)
    scene.ran(unit, 'u-failed', exit_code=7, command_matched=True)
    before = scene.report()

    for number, code in enumerate((0, 0), start=1):
        write_later_run(scene.directory, 'u-failed', number, exit_code=code)

    after = scene.report()
    assert [divergence.kind for divergence in after.divergences] == [DK.UNSTABLE_RESULT]
    assert replace(after, divergences=before.divergences) == before, 'the units, recordings and counts are the same'


def test_a_pinned_unit_is_compared_as_in_log(scene: Scene) -> None:
    unit = rust_unit(TESTS[1])
    scene.decided(unit, D.RUN, reason=R.PINNED)
    scene.ran(unit, 'u-pinned', exit_code=7, command_matched=True, later=(7, 0, 7))

    assert [divergence.kind for divergence in scene.report().divergences] == [DK.MISSED_INPUT]


def test_a_unit_that_ran_because_its_replay_could_not_be_read_is_compared_too(scene: Scene) -> None:
    unit = rust_unit(TESTS[1])
    scene.decided(unit, D.REPLAY)
    scene.ran(unit, 'u-fault', exit_code=7, command_matched=True)

    report = scene.report()

    assert _unit(report, unit).reason is R.FAULT
    assert [divergence.kind for divergence in report.divergences] == [DK.UNCLASSIFIED]


@pytest.mark.parametrize(('decision', 'reason', 'ran'), [
    (D.WOULD_REPLAY, R.HELD, {'command_matched': False, 'env': {**START.env, 'DF_NEW': 'x'}}),
    (D.RUN, R.PINNED, {'command_matched': False}), (D.RUN, R.NO_RECORDING, {}),
    (D.WOULD_REPLAY, R.HELD, {'command_matched': True, 'stopped': True}),
], ids=['command-differed', 'pinned-and-command-differed', 'held-nothing', 'stopped-by-the-runner'])
def test_a_failure_that_says_nothing_of_a_recording_is_no_divergence(
    scene: Scene, decision: docs.TestUnitDecision, reason: docs.DecisionReason, ran: dict[str, Any],
) -> None:
    unit = rust_unit(TESTS[1])
    scene.decided(unit, decision, reason=reason)
    scene.ran(unit, 'u-failed', exit_code=7, **ran)

    assert scene.report().divergences == ()


def test_a_unit_that_passed_reading_a_file_its_recording_does_not_name_diverged_and_is_recorded(scene: Scene) -> None:
    unit = rust_unit(TESTS[1])
    scene.decided(unit, D.WOULD_REPLAY)
    scene.ran(unit, 'u-elsewhere', command_matched=True, observations=(TRACKED, ELSEWHERE))

    report = scene.report()

    assert [divergence.kind for divergence in report.divergences] == [DK.UNSTABLE_OBSERVATIONS]
    assert len(_recordings(report, unit)) == 1
    assert (report.checked, report.held_units) == (1, frozenset())


def test_a_later_attempt_changes_no_divergence(scene: Scene) -> None:
    unit = rust_unit(TESTS[1])
    scene.decided(unit, D.WOULD_REPLAY)
    scene.ran(unit, 'u-first', exit_code=7, command_matched=True, later=(7, 7))
    before = scene.report().divergences

    scene.ran(unit, 'u-second', attempt=2)

    assert len(before) == 1 and scene.report().divergences == before
