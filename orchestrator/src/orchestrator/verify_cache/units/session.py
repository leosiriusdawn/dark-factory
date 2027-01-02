"""The session's report (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4 The session, R3, R10):
what was decided for each unit the command started, how its first attempt ended, the recordings and
build recordings it made, why the rest made none, and the divergences close found.

build_report reads the session alone: session.json, the journal, what begin handed on (leave_out.py),
the pass documents open saved, each unit's decision (decide.py), the recordings those cite, and each
collected unit (collector.py). A unit's first attempt fixes its decision and ending; a later attempt
changes neither (R10).

A unit that ran is recorded when the collector found no reason against it and every shared
observation it made still holds (shared_paths.recheck); one that does not is counted under
SHARED_PATH. A replayed unit whose recording's shared observation no longer answers as stored is a
SHARED_PATH divergence, which voids the session (R1).

Every unit of a program left out of the build that nothing started is reported as one that replayed,
citing its recording (R2), and its shared observations are asked again in the same way. Of what open
found, the report takes over every wrong build, and a changed shared answer only for such a unit: one
started since has a result of its own.

A unit whose first attempt ran with the command of a recording it held is compared with that recording,
whatever reason it is reported to have run for, and divergence.py says what the two, and the later runs
of one that failed, show (A8.6). A later run is no attempt: it adds no unit, no recording and no count.
A Rust unit's recording carries its program's identity and launch from the pass; a unit of a class
decided at run carries no code and a launch of its own start. A held unit whose command differed under
its recording's launch marks that recording as of no use to begin (A8.4 Which process does this). A unit
that runs for one of documents.RUN_AND_COMPARED is reported so whatever its recording, which it cites
only when the command matched: what cites a recording and ran was compared with it.

An entered unit with no collected document is reported unended; when the journal says it did end,
the collector was late, and the report is not complete.
"""
from __future__ import annotations

import socket
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path, PurePosixPath
from types import MappingProxyType
from typing import Final, NamedTuple

from shared.safe_io import atomic_write_text

from orchestrator.verify_cache.units import (
    collector,
    decide,
    divergence,
    journal,
    later_runs,
    leave_out,
    shared_paths,
)
from orchestrator.verify_cache.units.collector import CollectedUnit
from orchestrator.verify_cache.units.decide import Decided
from orchestrator.verify_cache.units.documents import (
    RUN_AND_COMPARED,
    CitedRun,
    CommandPart,
    DecisionReason,
    Divergence,
    DivergenceKind,
    LaterRunOutcome,
    LeftOutProgram,
    NotRecordedReason,
    ProgramTests,
    RecordedBuild,
    RecordedRun,
    SavedPass,
    SavedProgram,
    Session,
    SessionEnding,
    SessionRecordings,
    SessionReport,
    TestUnitClass,
    TestUnitDecision,
    TestUnitEnding,
    TestUnitReport,
    dump_report,
    load_pass,
    load_session,
    rust_unit_program,
)
from orchestrator.verify_cache.units.observations import Ask, Asker, Moment
from orchestrator.verify_cache.units.parts import RecordedLaunch, TestUnitCommand


def _real_ask(session_dir: Path, policy_key: str) -> Ask:
    checkout = collector.checkout_from_conf(session_dir, policy_key)
    return Moment(checkout, Asker(object_format=checkout.object_format)).ask_stored


@dataclass(frozen=True)
class Seams:
    """What the report asks of the world: an observation asked again in the checkout of a session's
    conf, and the host's name when the journal has no FirstUse."""

    ask: Callable[[Path, str], Ask] = _real_ask
    host: Callable[[], str] = socket.gethostname


REAL_SEAMS: Final = Seams()


@dataclass(frozen=True)
class _Passes:
    """Every pass open saved: the programs by name, with the launch of the pass each came from, those
    whose builds open compared, and the divergences it found."""

    programs: Mapping[str, tuple[SavedProgram, RecordedLaunch]]
    checked_builds: tuple[str, ...]
    divergences: tuple[Divergence, ...]

    @property
    def built(self) -> tuple[ProgramTests, ...]:
        return tuple(ProgramTests(name, program.tests) for name, (program, _) in self.programs.items())

    @property
    def builds(self) -> tuple[RecordedBuild, ...]:
        return tuple(program.build for program, _ in self.programs.values() if program.build is not None)

    def program_of(self, test_unit: str) -> tuple[SavedProgram, RecordedLaunch] | None:
        """*test_unit*'s program and the launch of its pass; None for a program no pass saved."""
        return self.programs.get(rust_unit_program(test_unit))

    def launch_of(self, unit_class: TestUnitClass, test_unit: str) -> RecordedLaunch | None:
        """The launch of the pass *test_unit*'s program came from; None for a class decided at run,
        or a program no pass saved."""
        if unit_class is not decide.DECIDED_AT_OPEN:
            return None
        found = self.program_of(test_unit)
        return None if found is None else found[1]


@dataclass
class _Tally:
    """What the report gathers unit by unit."""

    recordings: list[RecordedRun]
    not_recorded: Counter[NotRecordedReason]
    divergences: list[Divergence]
    complete: bool = True


def build_report(session_dir: Path, seams: Seams = REAL_SEAMS) -> SessionReport:
    """The report of the session in *session_dir*, as far as it is collected now."""
    session = load_session((session_dir / journal.SESSION_FILE).read_bytes())
    records = journal.readable_records(session_dir)
    passes = _passes(session_dir, records)
    collected = {unit.unit_dir: unit for unit in collector.load_collected(session_dir)}
    ended = {record.unit_dir for record in records if isinstance(record, journal.Ended)}
    asks = _Asks(session_dir, seams)
    places = _places(records)
    thresholds = shared_paths.thresholds_ns(records)
    held_runs = _HeldRuns(session)
    left_out = _left_out(session_dir, records, passes, held_runs)
    tally = _Tally(
        [], Counter(reason for unit in collected.values() for reason in unit.reasons),
        _taken_over(passes.divergences, left_out),
    )
    units: list[TestUnitReport] = []
    later = tuple(record for record in records if isinstance(record, journal.LaterRunEnded))
    for first in _first_attempts(records):
        decided = _decision(session_dir, first.test_unit, held_runs)
        if isinstance(first, journal.Replayed):
            units.append(_replayed_unit(first, decided))
            _recheck_replayed(first, decided, asks.of(first.policy_key), places, tally)
            continue
        unit = collected.get(first.unit_dir)
        if unit is None and first.unit_dir in ended:
            tally.complete = False
        ran_as = decided or decide.undecided(first.unit_class, first.test_unit, session)
        units.append(_ran_unit(first, ran_as, unit, passes.launch_of(first.unit_class, first.test_unit)))
        if unit is not None and decided is not None and decided.held is not None and first.command_matched:
            _compare(unit, decided.held.run, later_runs.outcomes(session_dir, first.unit_dir, later), tally)
        if unit is not None and unit.recorded:
            _record(first, unit, passes, asks.of(first.policy_key), thresholds[first.unit_dir], tally)
    units.extend(_replay_of(cited) for program in left_out for cited in program.replays)
    _recheck_left_out(left_out, asks, tally)
    return SessionReport(
        host=_host(records, seams), ending=_ending(session_dir), built=passes.built,
        left_out=tuple(LeftOutProgram(program.program, program.build.build.tests, program.build.cites) for program in left_out),
        units=tuple(units), recordings=tuple(tally.recordings), builds=passes.builds, checked_builds=passes.checked_builds,
        not_recorded=MappingProxyType(dict(tally.not_recorded)), divergences=tuple(tally.divergences), drawn=(),
        canary=session.canary, complete=tally.complete,
    )


def write_report(session_dir: Path, report: SessionReport) -> None:
    """Puts *report* in place as the session's report.json, whole."""
    atomic_write_text(session_dir / journal.REPORT, dump_report(report))


class _Asks:
    """One Ask per conf of the session, made when first needed."""

    def __init__(self, session_dir: Path, seams: Seams) -> None:
        self._session_dir = session_dir
        self._seams = seams
        self._made: dict[str, Ask] = {}

    def of(self, policy_key: str) -> Ask:
        if policy_key not in self._made:
            self._made[policy_key] = self._seams.ask(self._session_dir, policy_key)
        return self._made[policy_key]


def _passes(session_dir: Path, records: Sequence[journal.Record]) -> _Passes:
    programs: dict[str, tuple[SavedProgram, RecordedLaunch]] = {}
    checked_builds: dict[str, None] = {}
    divergences: list[Divergence] = []
    for opened in (record for record in records if isinstance(record, journal.Opened)):
        saved: SavedPass = load_pass((session_dir / journal.PASSES_DIR / opened.pass_name).read_bytes())
        for program in saved.programs:
            programs.setdefault(program.program, (program, saved.launch))
        checked_builds.update(dict.fromkeys(saved.checked_builds))
        divergences.extend(saved.divergences)
    return _Passes(MappingProxyType(programs), tuple(checked_builds), tuple(divergences))


def _places(records: Sequence[journal.Record]) -> shared_paths.SharedPlaces:
    """The session's shared places: the units' temporary directories lie under the TMPDIR its
    first entered unit's client inherited, or /tmp when no unit was entered."""
    first = next((record for record in records if isinstance(record, journal.Entered)), None)
    base = shared_paths.TMP if first is None else str(PurePosixPath(first.unit_temp).parent)
    return shared_paths.SharedPlaces(units_temp_base=base)


def _first_attempts(records: Iterable[journal.Record]) -> tuple[journal.Entered | journal.Replayed, ...]:
    """Each unit's first attempt, entered or replayed, in journal order."""
    seen: set[str] = set()
    firsts: list[journal.Entered | journal.Replayed] = []
    for record in records:
        if isinstance(record, (journal.Entered, journal.Replayed)) and record.test_unit not in seen:
            seen.add(record.test_unit)
            firsts.append(record)
    return tuple(firsts)


class _HeldRuns:
    """The runs a session's decisions hold, its recordings read once something cites one."""

    def __init__(self, session: Session) -> None:
        self._session = session

    @cached_property
    def recordings(self) -> SessionRecordings | None:
        return decide.session_recordings(self._session)

    def cited_run(self, recording_id: int) -> CitedRun | None:
        return None if self.recordings is None else self.recordings.cited_run(recording_id)


def _left_out(
    session_dir: Path, records: Sequence[journal.Record], passes: _Passes, held_runs: _HeldRuns,
) -> tuple[leave_out.StaysLeftOut, ...]:
    """The programs left out of the session's builds, with the units of them that nothing started."""
    handed_on = [record for record in records if isinstance(record, journal.Begun)]
    if not handed_on:
        return ()
    return leave_out.stays_left_out(
        leave_out.begun_passes(session_dir, handed_on, held_runs.recordings),
        built=passes.programs, started=journal.units_started(records),
    )


def _taken_over(found_by_open: Iterable[Divergence], left_out: Iterable[leave_out.StaysLeftOut]) -> list[Divergence]:
    """What the report takes over of *found_by_open*: a changed shared answer only for a unit that replays as
    one of *left_out*. One started since has a result of its own."""
    replaying = {cited.run.test_unit for program in left_out for cited in program.replays}
    return [one for one in found_by_open if one.kind is not DivergenceKind.SHARED_PATH or one.subject in replaying]


def _decision(session_dir: Path, test_unit: str, held_runs: _HeldRuns) -> Decided | None:
    try:
        return decide.read_decision(session_dir, test_unit, held_runs.cited_run)
    except (OSError, ValueError):
        return None


def _replayed_unit(replayed: journal.Replayed, decided: Decided | None) -> TestUnitReport:
    if decided is None or decided.held is None or decided.decision is not TestUnitDecision.REPLAY:
        raise ValueError(f'unit {replayed.test_unit!r} was replayed, yet its decision holds no recording to replay')
    return _replay_of(decided.held)


def _replay_of(held: CitedRun) -> TestUnitReport:
    """The report of a unit whose earlier pass *held* stands."""
    return TestUnitReport(
        held.run.test_unit, held.run.unit_class, TestUnitDecision.REPLAY, DecisionReason.HELD, TestUnitEnding.REPLAYED,
        None, None, held.cites, held.run.cpu_seconds, (), (),
    )


def _ran_unit(
    entered: journal.Entered, decided: Decided, unit: CollectedUnit | None, launch: RecordedLaunch | None,
) -> TestUnitReport:
    ending = TestUnitEnding.UNENDED if unit is None else unit.ended
    cpu = None if unit is None else unit.cpu_seconds
    tracer = None if unit is None else unit.tracer_cpu_seconds
    reported = _ran_decision(entered, decided, unit, launch)
    held = decided.held if entered.command_matched or decided.reason not in RUN_AND_COMPARED else None
    return TestUnitReport(
        entered.test_unit, entered.unit_class, reported.decision, reported.reason, ending, cpu, tracer,
        None if held is None else held.cites, None if held is None else held.run.cpu_seconds, reported.differing,
        reported.differed, reported.of_no_use_to_begin, decided.unheld,
    )


class _RanDecision(NamedTuple):
    """What a unit that was started reports as decided."""

    decision: TestUnitDecision
    reason: DecisionReason
    differing: tuple[CommandPart, ...] = ()
    differed: tuple[str, ...] = ()
    of_no_use_to_begin: bool = False


def _ran_decision(
    entered: journal.Entered, decided: Decided, unit: CollectedUnit | None, launch: RecordedLaunch | None,
) -> _RanDecision:
    """What a unit that was started, under *launch* when it came from a pass, reports as decided: a
    reason of RUN_AND_COMPARED as it is; for any other a held recording it did not replay ran it as a
    would-be replay when the command matched, for a differing command when it did not, and as a fault
    when the client could not compare or could not replay. A differing command under the held recording's own launch makes that recording of no
    use to begin."""
    if decided.held is None or decided.reason in RUN_AND_COMPARED:
        return _RanDecision(TestUnitDecision.RUN, decided.reason)
    if entered.command_matched and decided.decision is TestUnitDecision.WOULD_REPLAY:
        return _RanDecision(TestUnitDecision.WOULD_REPLAY, DecisionReason.HELD)
    if entered.command_matched is False and unit is not None and unit.command is not None:
        differing, differed = differing_parts(decided.held.run.command, unit.command)
        if differing:
            under_its_launch = launch is not None and launch == decided.held.run.launch
            return _RanDecision(TestUnitDecision.RUN, DecisionReason.COMMAND_DIFFERS, differing, differed, under_its_launch)
    return _RanDecision(TestUnitDecision.RUN, DecisionReason.FAULT)


def _compare(
    unit: CollectedUnit, held: RecordedRun, later: tuple[LaterRunOutcome, ...], tally: _Tally,
) -> None:
    found = divergence.after_first_attempt(unit, held, later)
    if found is not None:
        tally.divergences.append(found)


def differing_parts(held: TestUnitCommand, now: TestUnitCommand) -> tuple[tuple[CommandPart, ...], tuple[str, ...]]:
    """The parts of *now* that differ from *held*, and the variables that differ, by name."""
    parts = {
        CommandPart.ARGV: held.argv != now.argv,
        CommandPart.CWD: held.cwd != now.cwd,
        CommandPart.ENV: dict(held.start.env) != dict(now.start.env),
        CommandPart.PROCESSORS: held.start.cpus != now.start.cpus,
        CommandPart.AFFINITY: held.start.affinity != now.start.affinity,
        CommandPart.LIMITS: dict(held.start.limits) != dict(now.start.limits),
    }
    names = held.start.env.keys() | now.start.env.keys()
    differed = sorted(name for name in names if held.start.env.get(name) != now.start.env.get(name))
    return tuple(part for part, differs in parts.items() if differs), tuple(differed)


def _record(
    entered: journal.Entered, unit: CollectedUnit, passes: _Passes, ask: Ask, threshold: int, tally: _Tally,
) -> None:
    """Adds *unit*'s recording, unless a shared observation an earlier test could have written (from
    *threshold* on) no longer holds, or its program is not one open saw."""
    places = shared_paths.SharedPlaces(units_temp_base=str(PurePosixPath(entered.unit_temp).parent))
    shared = [observation for observation in unit.observations if shared_paths.is_shared(observation, places)]
    if shared_paths.recheck(shared, ask, threshold):
        tally.not_recorded[NotRecordedReason.SHARED_PATH] += 1
        return
    code_and_launch = _code_and_launch(unit, passes)
    if code_and_launch is None or unit.command is None:
        tally.not_recorded[NotRecordedReason.FAULT] += 1
        return
    code, launch = code_and_launch
    tally.recordings.append(RecordedRun(
        test_unit=unit.test_unit, unit_class=unit.unit_class, code=code, command=unit.command, launch=launch,
        observations=unit.observations, outputs=unit.outputs, cpu_seconds=unit.cpu_seconds,
        wall_seconds=unit.wall_seconds, ran_at=unit.started_at,
    ))


def _code_and_launch(unit: CollectedUnit, passes: _Passes) -> tuple[tuple[str, ...], RecordedLaunch] | None:
    if unit.command is None:
        return None
    if unit.unit_class is not decide.DECIDED_AT_OPEN:
        return (), RecordedLaunch(unit.command.start, files={}, facts={})
    found = passes.program_of(unit.test_unit)
    if found is None:
        return None
    program, launch = found
    return None if program.identity is None else ((program.identity,), launch)


def _recheck_replayed(
    replayed: journal.Replayed, decided: Decided | None, ask: Ask, places: shared_paths.SharedPlaces, tally: _Tally,
) -> None:
    if decided is None or decided.held is None:
        return
    shared = [observation for observation in decided.held.run.observations
              if shared_paths.is_shared(observation, places)]
    if shared_paths.recheck_replayed(shared, ask):
        tally.divergences.append(divergence.of_replay(decided.held.run))


def _recheck_left_out(left_out: Sequence[leave_out.StaysLeftOut], asks: _Asks, tally: _Tally) -> None:
    """Adds the divergence of each unit of *left_out* a shared answer of which has changed, but for those
    open had found already."""
    found = {one.subject for one in tally.divergences if one.kind is DivergenceKind.SHARED_PATH}
    tally.divergences.extend(
        divergence.of_replay(run)
        for run in leave_out.with_changed_answers(left_out, asks.of, leave_out.ALL_BUT_THE_PROGRAM)
        if run.test_unit not in found
    )


def _host(records: Sequence[journal.Record], seams: Seams) -> str:
    first = next((record for record in records if isinstance(record, journal.FirstUse)), None)
    return seams.host() if first is None else first.host


def _ending(session_dir: Path) -> SessionEnding:
    return SessionEnding.ABANDONED if collector.read_ending(session_dir) is SessionEnding.ABANDONED else SessionEnding.CLOSED
