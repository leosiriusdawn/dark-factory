"""``begin`` for one pass (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4 The calls, Before a
build, R8, R9): before a pass builds its test programs, which of them it has to build.

begin_pass prepares the session's conf for the policy, since begin may be a session's first call,
and goes on only once the collector has read every unit that ended before it (collector.drain), so
the pass's build cannot change a file the collector has yet to read. It then judges each program
of the document, which names no inputs: begin asks a recording's own lists again.

- Every program is built when the session's target/ may become the warm base (R9), in a session that
  runs everything (Session.runs_everything), and when the session's recordings cannot be read.
- Otherwise a program could be left out (R8) only when a build recording of it, of this class,
  selection and facts, holds: each input answers again as stored and each input variable has its
  stored value in begin's own environment. A program the policy never build-records has none. The
  builds that hold must agree on what came out of them, the program's content identity and its tests,
  and hold at least one test, since only a unit's recording keeps the launch.
  Each of those tests is a unit that decide.decide has replay, or would in log, on a recording made
  under the launch begin computes now (launch.py, as open computes it) and not marked of no use to
  begin, with that identity as its code and every observation answering again. The unit's own program is answered by the identity:
  a program left out is never run, so what lies in target/ is not asked.
- A program with a unit whose held recording read another test program, or the content of a file
  in a place a verify can write (shared_paths.is_shared), is always built.

With the class on in the session such a program is left out with its tests; in log it is built and
named among those on would have left out. begin decides no unit and writes no decision: a program
begin left out may still be built, and open then decides its units. What it found it hands on to open
before it answers (leave_out.py): the recordings each left-out program rests on, and for every program
it has built, for whatever reason, the build recordings that held, since a build of the same inputs
must come out as they say. A session that runs everything compares nothing, and nor does one that does
not list the class.
"""
from __future__ import annotations

import os
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Final

from orchestrator.verify_cache.units import (
    collector,
    decide,
    journal,
    leave_out,
    open_pass,
    shared_paths,
)
from orchestrator.verify_cache.units.build_recording import is_build_of
from orchestrator.verify_cache.units.decide import Decided
from orchestrator.verify_cache.units.documents import (
    BuildAnswer,
    BuildOutcome,
    CitedBuild,
    CitedRun,
    ClassState,
    DecisionReason,
    ProgramEntry,
    Programs,
    ProgramsCall,
    ProgramTests,
    Session,
    SessionRecordings,
    TestUnitClass,
    TestUnitDecision,
    load_policy,
    load_programs,
    load_session,
    rust_unit_id,
)
from orchestrator.verify_cache.units.launch import process_start_now, recorded_launch
from orchestrator.verify_cache.units.observations import (
    Asker,
    Moment,
    program_answer,
)
from orchestrator.verify_cache.units.parts import (
    Observation,
    ObservationKind,
    ObservationSet,
    RecordedLaunch,
)

#: How long begin waits for the collector: half of the time a caller gives begin to answer.
DRAIN_SECONDS: Final = open_pass.CALL_DEADLINE_SECONDS // 2
#: The kinds of observation that read a file's content.
_CONTENT: Final = frozenset({ObservationKind.FILE, ObservationKind.BYTECODE})


class BuildReason(StrEnum):
    """Why begin builds a program."""

    WARM_BASE = 'warm_base'
    RETRY = 'retry'
    CANARY_FAILED = 'canary_failed'
    NO_RECORDINGS = 'no_recordings'
    """The session's recordings could not be read."""
    NO_BUILD = 'no_build'
    """No build recording of the program under this class, selection and facts."""
    INPUTS_CHANGED = 'inputs_changed'
    """Such build recordings exist, and none holds."""
    UNSTABLE_BUILD = 'unstable_build'
    """Those that hold disagree on the program's content identity or tests."""
    NO_TESTS = 'no_tests'
    """The build that holds holds no test, so no recording keeps a launch to compare."""
    UNIT_RUNS = 'unit_runs'
    WRITABLE_CONTENT = 'writable_content'
    """A unit's held recording read another test program, or content a verify can write."""


#: The reasons that name the unit they are about.
_NAMES_A_UNIT: Final = frozenset({BuildReason.UNIT_RUNS, BuildReason.WRITABLE_CONTENT})


@dataclass(frozen=True)
class Built:
    """A program begin builds, and why: for UNIT_RUNS the unit that would run and its reason, with
    the variables of the launch now that differ from its most recent recording's; for
    WRITABLE_CONTENT the unit whose recording read it."""

    program: str
    reason: BuildReason
    unit: str | None = None
    unit_reason: DecisionReason | None = None
    differed: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if (self.unit is not None) != (self.reason in _NAMES_A_UNIT):
            raise ValueError(f'built {self.program!r}: reason {self.reason.value} with unit {self.unit!r}; '
                             f'a unit is named exactly for {sorted(reason.value for reason in _NAMES_A_UNIT)}')
        runs = self.reason is BuildReason.UNIT_RUNS
        if runs != (self.unit_reason is not None) or (self.differed and not runs):
            raise ValueError(f'built {self.program!r}: reason {self.reason.value} with unit reason '
                             f'{self.unit_reason!r} and differed {list(self.differed)}; a unit reason is given '
                             f'exactly for {BuildReason.UNIT_RUNS.value}, and differed only for it')


@dataclass(frozen=True)
class LeftOut:
    """A program begin could leave out: the build recording that holds, and the decision of each of
    its units, each holding a recording."""

    program: str
    build: CitedBuild
    units: tuple[Decided, ...]


Verdict = Built | LeftOut


@dataclass(frozen=True)
class Begun:
    """begin's answer, and the verdict on each program of the document, in its order."""

    answer: BuildAnswer
    verdicts: tuple[Verdict, ...]


@dataclass(frozen=True)
class _Judgement:
    """The verdict on a program, and the build recordings of it that held: the most recent of each
    outcome, the most recent of all first."""

    verdict: Verdict
    held: tuple[CitedBuild, ...] = ()


@dataclass(frozen=True)
class Seams:
    """What begin asks of the world: the session's conf prepared for a policy, which returns the
    conf's path (client_setup.prepare), and the collector's seams for the drain."""

    prepare: Callable[[Path, Path], Path]
    collector: collector.Seams = collector.REAL_SEAMS


class _Judged:
    """What begin makes of the observations of a unit of a program of some identity, worked out once
    for each distinct set and identity, since the units of one program mostly share theirs. The
    unit's own program is left out: the identity answers for it."""

    def __init__(self, changes: decide.Changes, places: shared_paths.SharedPlaces) -> None:
        self._changes = changes
        self._places = places
        self._others: dict[tuple[ObservationSet, str], ObservationSet] = {}
        self._writable: dict[tuple[ObservationSet, str], bool] = {}

    def first_change(self, observations: ObservationSet, identity: str) -> Observation | None:
        """The first of *observations*, but for the program *identity* itself, that no longer answers."""
        return self._changes.first(self._others_of(observations, identity))

    def reads_writable_content(self, observations: ObservationSet, identity: str) -> bool:
        """Whether *observations* read another test program than *identity*, or content a verify can write."""
        held = observations, identity
        if held not in self._writable:
            self._writable[held] = any(
                observation.kind is ObservationKind.PROGRAM
                or (observation.kind in _CONTENT and shared_paths.is_shared(observation, self._places))
                for observation in self._others_of(*held)
            )
        return self._writable[held]

    def _others_of(self, observations: ObservationSet, identity: str) -> ObservationSet:
        held = observations, identity
        if held not in self._others:
            own = program_answer(identity)
            self._others[held] = ObservationSet(
                observation for observation in observations
                if observation.kind is not ObservationKind.PROGRAM or observation.answer != own
            )
        return self._others[held]


@dataclass(frozen=True)
class _Now:
    """What begin compares a recording with: the launch now, its own environment, what changed of a
    build's inputs, and what it makes of a unit's observations."""

    launch: RecordedLaunch
    environ: Mapping[str, str]
    changes: decide.Changes
    judged: _Judged


def begin_pass(
    session_dir: Path, programs_path: Path, policy_path: Path, seams: Seams, *, environ: Mapping[str, str],
) -> Begun | collector.Late:
    """Judges every program *programs_path* names and answers which to build; Late, judging none,
    when the collector does not drain in time. A document, policy or file that cannot be read
    raises. *environ* is begin's own environment."""
    programs = load_programs(programs_path.read_bytes(), ProgramsCall.BEGIN)
    conf = seams.prepare(session_dir, policy_path)
    drained = collector.drain(session_dir, seams.collector.clock() + DRAIN_SECONDS, seams.collector)
    if isinstance(drained, collector.Late):
        return drained
    session = load_session((session_dir / journal.SESSION_FILE).read_bytes())
    policy = load_policy(Path(os.path.join(os.getcwd(), policy_path)).read_text())
    checkout = collector.checkout_from_conf(session_dir, conf.name)
    moment = Moment(checkout, Asker(object_format=checkout.object_format))
    changes = decide.Changes(moment.ask_stored)
    places = _places(environ)
    now = _Now(
        launch=recorded_launch(programs.launch, moment, process_start_now(
            policy, environ, dispatcher_variables=session.dispatcher_variables,
        )),
        environ=environ, changes=changes, judged=_Judged(changes, places),
    )
    never_recorded = frozenset(row.program for row in policy.never_record_build)
    judgements = _judge(programs, session, decide.session_recordings(session), never_recorded, now)
    verdicts = tuple(judged.verdict for judged in judgements)
    answer = _answer(programs.unit_class, session, verdicts)
    if programs.unit_class in session.classes:
        leave_out.hand_on(
            session_dir, leave_out.BegunPass(conf.name, places.units_temp_base, _handed_on(judgements, answer)))
    return Begun(answer, verdicts)


def _handed_on(judgements: Sequence[_Judgement], answer: BuildAnswer) -> tuple[leave_out.BegunProgram, ...]:
    """What open is told of each program whose builds held: what its units replay, if *answer* leaves it out."""
    left_out = {entry.program for entry in answer.left_out}
    return tuple(
        leave_out.BegunProgram(judged.held, _replays(judged.verdict) if judged.verdict.program in left_out else None)
        for judged in judgements if judged.held
    )


def _replays(verdict: Verdict) -> tuple[CitedRun, ...]:
    """The recording each unit of a program that could be left out holds."""
    return () if isinstance(verdict, Built) else tuple(unit.held for unit in verdict.units if unit.held is not None)


def _judge(
    programs: Programs, session: Session, recordings: SessionRecordings | None, never_recorded: frozenset[str], now: _Now,
) -> tuple[_Judgement, ...]:
    """The judgement on each program of *programs*, in its order; no recording counts of those *never_recorded*."""
    if recordings is None or session.runs_everything is not None:
        every = _every_program_built(session)
        return tuple(_Judgement(Built(entry.program, every)) for entry in programs.programs)
    builds: dict[str, list[CitedBuild]] = {}
    for cited in recordings.builds:
        if cited.build.program not in never_recorded:
            builds.setdefault(cited.build.program, []).append(cited)
    return tuple(
        _judgement_on(entry, programs.unit_class, session, recordings, builds.get(entry.program, []), now)
        for entry in programs.programs
    )


def _answer(unit_class: TestUnitClass, session: Session, verdicts: Sequence[Verdict]) -> BuildAnswer:
    """With *unit_class* on, every program not left out is built and those left out are named with
    their tests; in log every program is built and those left out are what on would leave out."""
    left = tuple(ProgramTests(verdict.program, verdict.build.build.tests)
                 for verdict in verdicts if isinstance(verdict, LeftOut))
    if session.classes.get(unit_class) is ClassState.ON:
        return BuildAnswer(tuple(verdict.program for verdict in verdicts if isinstance(verdict, Built)), left, ())
    return BuildAnswer(tuple(verdict.program for verdict in verdicts), (), left)


def _every_program_built(session: Session) -> BuildReason:
    """Why a session whose recordings may be unreadable builds every program: the warm base first."""
    if session.warm_base:
        return BuildReason.WARM_BASE
    return BuildReason(session.runs_everything.value) if session.runs_everything else BuildReason.NO_RECORDINGS


def _judgement_on(
    entry: ProgramEntry, unit_class: TestUnitClass, session: Session, recordings: SessionRecordings,
    builds: Sequence[CitedBuild], now: _Now,
) -> _Judgement:
    """The judgement on *entry*'s program, of whose *builds* only those under this class, selection and
    facts count: built unless they hold with one outcome that has a test, and so does every unit of it."""
    candidates = [cited for cited in builds if is_build_of(cited.build, entry, unit_class)]
    held = _that_hold(candidates, now)
    latest = next(iter(held), None)
    if session.warm_base:
        reason = BuildReason.WARM_BASE
    elif latest is None:
        reason = BuildReason.INPUTS_CHANGED if candidates else BuildReason.NO_BUILD
    elif len(held) > 1:
        reason = BuildReason.UNSTABLE_BUILD
    elif not latest.build.tests:
        reason = BuildReason.NO_TESTS
    else:
        return _Judgement(_units_verdict(entry.program, latest, unit_class, session, recordings, now), held)
    return _Judgement(Built(entry.program, reason), held)


def _that_hold(builds: Sequence[CitedBuild], now: _Now) -> tuple[CitedBuild, ...]:
    """The most recent of *builds* of each outcome that holds, the most recent of all first."""
    held: dict[BuildOutcome, CitedBuild] = {}
    for cited in sorted(builds, key=lambda cited: cited.build.built_at, reverse=True):
        if cited.build.outcome not in held and _build_holds(cited, now):
            held[cited.build.outcome] = cited
    return tuple(held.values())


def _units_verdict(
    program: str, held: CitedBuild, unit_class: TestUnitClass, session: Session, recordings: SessionRecordings,
    now: _Now,
) -> Verdict:
    """*program* left out with the decision of each test of *held*, unless one of those units runs
    or its held recording read content a verify can write."""
    identity = held.build.identity
    units: list[Decided] = []
    for test in held.build.tests:
        test_unit = rust_unit_id(program, test)
        runs = recordings.runs_of(test_unit)
        decided = decide.decide(unit_class, test_unit, session, runs, lambda cited: _why_not_held(cited, identity, now))
        if decided.held is None or decided.decision is TestUnitDecision.RUN:
            differed = _differed(runs[0].run.launch, now.launch) if runs else ()
            return Built(program, BuildReason.UNIT_RUNS, test_unit, decided.reason, differed)
        if now.judged.reads_writable_content(decided.held.run.observations, identity):
            return Built(program, BuildReason.WRITABLE_CONTENT, test_unit)
        units.append(decided)
    return LeftOut(program, held, tuple(units))


def _build_holds(cited: CitedBuild, now: _Now) -> bool:
    build = cited.build
    same_env = all(now.environ.get(name) == value for name, value in build.input_env.items())
    return same_env and now.changes.first(build.inputs) is None


def _why_not_held(cited: CitedRun, identity: str, now: _Now) -> decide.NotHeld | None:
    """None when *cited* holds before the build: not of no use to begin, made under this launch, with
    *identity* as its code, and every observation but those of its own program answering again."""
    run = cited.run
    if cited.of_no_use_to_begin or run.launch != now.launch:
        return decide.NotHeld(None)
    return decide.why_not_held(run, (identity,), lambda observations: now.judged.first_change(observations, identity))


def _differed(recorded: RecordedLaunch, now: RecordedLaunch) -> tuple[str, ...]:
    """The variables whose values differ between two launches' starts, by name."""
    held, given = recorded.start.env, now.start.env
    return tuple(sorted(name for name in held.keys() | given.keys() if held.get(name) != given.get(name)))


def _places(environ: Mapping[str, str]) -> shared_paths.SharedPlaces:
    """The places outside the checkout a verify can write: the units' temporary directories lie under
    the TMPDIR the client inherits when it is absolute, as df_verify_units_client.c::make_unit_temp
    makes them, and under /tmp otherwise."""
    base = environ.get('TMPDIR', '')
    return shared_paths.SharedPlaces(os.path.realpath(base if base.startswith('/') else shared_paths.TMP))
