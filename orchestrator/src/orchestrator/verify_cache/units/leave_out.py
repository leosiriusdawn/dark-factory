"""What becomes of a program that could be left out of a build
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.4 Before a build, R2, R8).

begin judges every program of a pass before its build, and open and the session's report come after
it, each in a process of its own. This module is what begin hands on to them, a BegunPass: each
program of which a build recording held when begin asked its inputs again, with those recordings, and,
for a program begin left out, the recording each of its units replays. hand_on saves it under
BEGUN_DIR, before begin answers, and journals its name. The document cites recordings by their ids, as
a unit's decision does (decide.py), and the session's recordings hold the rest.

- stays_left_out is the one rule of which programs were left out in the end. A build tool may build
  one begin left out, and then open sees it built.
- with_changed_answers asks the units of those again about places a verify can write: open their
  absences, which the build may have ended, and the report everything, as for a unit that replayed.
- compare_builds holds what open was told of each built program against its builds that had held. They
  are those begin found to hold, since the build itself may change what open reads of its inputs, and
  of every begin of the session, since a project may begin several passes before it opens the first.
"""
from __future__ import annotations

import json
import secrets
from collections.abc import Callable, Container, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

from shared.safe_io import atomic_write_text

from orchestrator.verify_cache.units import divergence, journal, shared_paths
from orchestrator.verify_cache.units.build_recording import is_build_of
from orchestrator.verify_cache.units.documents import (
    BuildCitation,
    Citation,
    CitedBuild,
    CitedRun,
    Divergence,
    DocumentError,
    ProgramEntry,
    RecordedRun,
    SavedProgram,
    SessionRecordings,
    TestUnitClass,
    loaded,
)
from orchestrator.verify_cache.units.fields import Fields
from orchestrator.verify_cache.units.observations import Ask
from orchestrator.verify_cache.units.parts import ObservationKind, ObservationSet

BEGUN_SCHEMA: Final = 'df.verify-begun/1'
#: What open asks again of the units of a program left out.
ABSENCES: Final = frozenset({ObservationKind.ABSENT})
#: What the report does: all but their own program. Begin builds a program of which a unit read another,
#: and for its own the build recording answers, whatever lies in target/.
ALL_BUT_THE_PROGRAM: Final = frozenset(ObservationKind) - {ObservationKind.PROGRAM}


@dataclass(frozen=True)
class BegunProgram:
    """A program of which build recordings *held* when begin judged it: the most recent of each
    outcome, the most recent of all first. *replays* is the recording each of its units replays, in the
    order of the first build's tests, when begin left the program out; None when it had it built."""

    held: tuple[CitedBuild, ...]
    replays: tuple[CitedRun, ...] | None = None

    def __post_init__(self) -> None:
        if len({cited.build.program for cited in self.held}) != 1:
            raise ValueError(f'the held builds of one program are of {[cited.build.program for cited in self.held]}')
        if self.replays is not None and len(self.replays) != len(self.held[0].build.tests):
            raise ValueError(f'{self.program!r} was left out with {len(self.replays)} recordings '
                             f'for its {len(self.held[0].build.tests)} tests')

    @property
    def program(self) -> str:
        return self.held[0].build.program

    def to_wire(self) -> dict[str, Any]:
        return {
            'program': self.program, 'held': [cited.cites.to_wire() for cited in self.held],
            'replays': None if self.replays is None else [cited.cites.to_wire() for cited in self.replays],
        }

    @classmethod
    def from_wire(cls, raw: object, recordings: SessionRecordings, where: str) -> BegunProgram:
        fields = Fields(raw, where, ('program', 'held', 'replays'))
        found = cls(
            fields.objects('held', lambda cites, at: _cited_build(BuildCitation.from_wire(cites, at), recordings, at)),
            None if fields.is_null('replays') else fields.objects(
                'replays', lambda cites, at: _cited_run(Citation.from_wire(cites, at), recordings, at)),
        )
        if found.program != fields.text('program'):
            raise ValueError(f'{where} is of {fields.text("program")!r} and cites the builds of {found.program!r}')
        return found


@dataclass(frozen=True)
class BegunPass:
    """What begin hands on of one pass: the conf it asked under, the base of the units' temporary
    directories, and its programs of which a build recording held."""

    policy_key: str
    units_temp_base: str
    programs: tuple[BegunProgram, ...]

    def to_wire(self) -> dict[str, Any]:
        return {
            'schema': BEGUN_SCHEMA, 'policy_key': self.policy_key, 'units_temp_base': self.units_temp_base,
            'programs': [program.to_wire() for program in self.programs],
        }

    @classmethod
    def from_wire(cls, raw: object, recordings: SessionRecordings, where: str = 'begun') -> BegunPass:
        fields = Fields(raw, where, ('schema', 'policy_key', 'units_temp_base', 'programs'))
        if (schema := fields.text('schema')) != BEGUN_SCHEMA:
            raise ValueError(f'{fields.at("schema")} is {schema!r}, expected {BEGUN_SCHEMA!r}')
        return cls(
            fields.text('policy_key'), fields.text('units_temp_base'),
            fields.objects('programs', lambda program, at: BegunProgram.from_wire(program, recordings, at)),
        )


def _cited_build(cites: BuildCitation, recordings: SessionRecordings, where: str) -> CitedBuild:
    found = recordings.cited_build(cites.build_id)
    if found is None or found.cites != cites:
        raise ValueError(f"{where} cites the build recording {cites.build_id}, which is not among the session's")
    return found


def _cited_run(cites: Citation, recordings: SessionRecordings, where: str) -> CitedRun:
    found = recordings.cited_run(cites.recording_id)
    if found is None or found.cites != cites:
        raise ValueError(f"{where} cites the recording {cites.recording_id}, which is not among the session's")
    return found


def hand_on(session_dir: Path, begun: BegunPass) -> None:
    """Saves *begun* and journals the document that holds it; nothing for a pass none of whose builds held."""
    if not begun.programs:
        return
    directory = session_dir / journal.BEGUN_DIR
    directory.mkdir(exist_ok=True)
    document = f'{secrets.token_hex(8)}.json'
    atomic_write_text(directory / document, json.dumps(begun.to_wire()))
    journal.append(session_dir, journal.Begun(document))


def begun_passes(
    session_dir: Path, records: Iterable[journal.Begun], recordings: SessionRecordings | None,
) -> tuple[BegunPass, ...]:
    """What the begins of *records* handed on, its citations resolved in *recordings*, the session's (None:
    they cannot be read). DocumentError for a document that cannot be read so: a program may have been
    left out that nothing else names."""
    return tuple(_begun_pass(session_dir / journal.BEGUN_DIR / record.document, recordings) for record in records)


def _begun_pass(path: Path, recordings: SessionRecordings | None) -> BegunPass:
    if recordings is None:
        raise DocumentError(f"begun {path}: the session's recordings, which it cites, cannot be read")
    text = path.read_bytes()
    return loaded(f'begun {path}', lambda: BegunPass.from_wire(json.loads(text), recordings))


@dataclass(frozen=True)
class HandedOn:
    """What the begins of a session handed on by the time a pass is opened: of *every* pass begun, and of
    those begun *since_open*, since a pass was last opened. The latter are the pass being opened, any
    before it whose open failed, and any begun already that is opened later."""

    every: tuple[BegunPass, ...]
    since_open: tuple[BegunPass, ...]


def handed_on(
    session_dir: Path, records: Iterable[journal.Record], recordings: SessionRecordings | None,
) -> HandedOn:
    """What begin handed on by the session's journal's *records*, read as begun_passes does."""
    begun: list[journal.Begun] = []
    before_open = 0
    for record in records:
        if isinstance(record, journal.Opened):
            before_open = len(begun)
        elif isinstance(record, journal.Begun):
            begun.append(record)
    every = begun_passes(session_dir, begun, recordings)
    return HandedOn(every, every[before_open:])


@dataclass(frozen=True)
class StaysLeftOut:
    """A program that stays left out: the build recording it was left out on, the recording each of its
    units that nothing started replays, and under which conf and for which places begin asked them."""

    build: CitedBuild
    replays: tuple[CitedRun, ...]
    policy_key: str
    places: shared_paths.SharedPlaces

    @property
    def program(self) -> str:
        return self.build.build.program


def stays_left_out(
    begun: Iterable[BegunPass], *, built: Container[str], started: Container[str],
) -> tuple[StaysLeftOut, ...]:
    """Each program one of *begun* left out, unless it is among *built*, the programs an open saw, or
    every unit of it is among *started*. So one that no open settled still counts as left out, until the
    project has run it all: nothing else would say that its tests were not run."""
    left: dict[str, StaysLeftOut] = {}
    for one in begun:
        for program in one.programs:
            if program.replays is None or program.program in built or program.program in left:
                continue
            not_started = tuple(cited for cited in program.replays if cited.run.test_unit not in started)
            if not_started:
                left[program.program] = StaysLeftOut(
                    program.held[0], not_started, one.policy_key, shared_paths.SharedPlaces(one.units_temp_base))
    return tuple(left.values())


def with_changed_answers(
    left_out: Iterable[StaysLeftOut], ask_of: Callable[[str], Ask], kinds: frozenset[ObservationKind],
) -> tuple[RecordedRun, ...]:
    """The recorded run of each unit of *left_out* of which an observation of *kinds* in a shared place
    no longer answers as stored, asked through what *ask_of* gives for a conf. Each distinct set of
    observations is judged once, since the units of one program mostly share theirs."""
    judged: dict[tuple[str, shared_paths.SharedPlaces, ObservationSet], bool] = {}

    def changed(program: StaysLeftOut, observations: ObservationSet) -> bool:
        asked = program.policy_key, program.places, observations
        if asked not in judged:
            shared = [one for one in observations if one.kind in kinds and shared_paths.is_shared(one, program.places)]
            judged[asked] = bool(shared_paths.recheck_replayed(shared, ask_of(program.policy_key)))
        return judged[asked]

    return tuple(cited.run for program in left_out for cited in program.replays if changed(program, cited.run.observations))


@dataclass(frozen=True)
class Compared:
    """The programs whose builds were compared with recordings that had held, and the wrong builds among them."""

    checked: tuple[str, ...]
    wrong: tuple[Divergence, ...]


def compare_builds(
    begun: Iterable[BegunPass], unit_class: TestUnitClass, built: Iterable[tuple[ProgramEntry, SavedProgram]],
) -> Compared:
    """Compares what came out of each build of a pass of *unit_class*, *built* giving what open was told
    of it and what open made of that, with the recordings *begun* says held, those of this selection and
    these facts. A program that could not be read is not compared."""
    held: dict[str, list[CitedBuild]] = {}
    for program in (program for one in begun for program in one.programs):
        held.setdefault(program.program, []).extend(program.held)
    checked: list[str] = []
    wrong: list[Divergence] = []
    for entry, saved in built:
        recorded = [cited.build for cited in held.get(entry.program, ()) if is_build_of(cited.build, entry, unit_class)]
        if not recorded or saved.outcome is None:
            continue
        checked.append(entry.program)
        found = divergence.after_build(saved.outcome, None if saved.build is None else saved.build.inputs, recorded)
        if found is not None:
            wrong.append(found)
    return Compared(tuple(checked), tuple(wrong))
