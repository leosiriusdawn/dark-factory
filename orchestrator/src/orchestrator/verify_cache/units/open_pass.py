"""``open`` for one pass (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4 The calls): after a
pass is built, and before any of its units runs, decide every unit of it.

open_pass prepares the session's conf for the policy, so open may be a session's first call. It
records each built program (build_recording.py) and the session's launch (launch.py), decides each
unit <program>$<test> (decide.py) with the program's content identity now as its code, saves the
pass document under PASSES_DIR, journals Opened naming it and the programs' absolute paths, and
answers that every program is built: a program built although begin left it out counts as built.

The project treats a begin or open that has not answered within CALL_DEADLINE_SECONDS as late, and
builds and runs everything (A8.12 item 4, decided by leaf C2).
"""
from __future__ import annotations

import json
import os
import posixpath
import secrets
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Final

from df_child_trace import NotTracing, Tracer
from shared.safe_io import atomic_write_text

from orchestrator.verify_cache.units import client_setup, collector, decide, journal
from orchestrator.verify_cache.units.build_recording import record_build
from orchestrator.verify_cache.units.content_identity import ElfError, content_identity
from orchestrator.verify_cache.units.documents import (
    BuildAnswer,
    DocumentError,
    Policy,
    ProgramEntry,
    ProgramsCall,
    RecordedBuild,
    RecordedLaunch,
    Session,
    SessionRecordings,
    TestUnitClass,
    load_policy,
    load_programs,
    load_recordings,
    load_session,
    rust_unit_id,
)
from orchestrator.verify_cache.units.launch import process_start_now, recorded_launch
from orchestrator.verify_cache.units.observations import Asker
from orchestrator.verify_cache.wire import optional_field, typed_field, wire_fields

CALL_DEADLINE_SECONDS: Final = 120
PASS_SCHEMA: Final = 'df.verify-pass/1'
_PASS_KEYS: Final = frozenset({'schema', 'class', 'launch', 'programs'})
_PROGRAM_KEYS: Final = frozenset({'program', 'path', 'identity', 'tests', 'build'})


@dataclass(frozen=True)
class Seams:
    """What open asks of the world, as prepare does: the shim and the tracer probe, the collector's
    spawn, the host's name, the wall clock and a directory's git top level."""

    shim: Path
    probe: Callable[[Path], Tracer | NotTracing]
    spawn_collector: Callable[[Path], None]
    host: str
    clock: Callable[[], datetime]
    top_level: Callable[[Path], Path]


@dataclass(frozen=True)
class SavedProgram:
    """One program of a saved pass: its name, absolute path, content identity (None when it could
    not be read), tests, and build recording."""

    program: str
    path: str
    identity: str | None
    tests: tuple[str, ...]
    build: RecordedBuild | None

    def to_wire(self) -> dict[str, Any]:
        return {
            'program': self.program, 'path': self.path, 'identity': self.identity, 'tests': list(self.tests),
            'build': None if self.build is None else self.build.to_wire(),
        }

    @classmethod
    def from_wire(cls, raw: object, where: str) -> SavedProgram:
        fields = wire_fields(raw, _PROGRAM_KEYS, where)
        tests = typed_field(fields, 'tests', list, where)
        if not all(isinstance(test, str) for test in tests):
            raise TypeError(f'{where}.tests must be a list of strings, got {tests!r}')
        build = fields['build']
        return cls(
            program=typed_field(fields, 'program', str, where),
            path=typed_field(fields, 'path', str, where),
            identity=optional_field(fields, 'identity', str, where),
            tests=tuple(tests),
            build=None if build is None else RecordedBuild.from_wire(build, f'{where}.build'),
        )


@dataclass(frozen=True)
class SavedPass:
    """A pass as open saw it: its class, the session's launch, and its programs."""

    unit_class: TestUnitClass
    launch: RecordedLaunch
    programs: tuple[SavedProgram, ...]

    def to_wire(self) -> dict[str, Any]:
        return {
            'schema': PASS_SCHEMA, 'class': self.unit_class.value, 'launch': self.launch.to_wire(),
            'programs': [program.to_wire() for program in self.programs],
        }

    @classmethod
    def from_wire(cls, raw: object, where: str = 'pass') -> SavedPass:
        fields = wire_fields(raw, _PASS_KEYS, where)
        if fields['schema'] != PASS_SCHEMA:
            raise ValueError(f'{where}.schema is {fields["schema"]!r}, expected {PASS_SCHEMA!r}')
        programs = typed_field(fields, 'programs', list, where)
        return cls(
            unit_class=TestUnitClass(typed_field(fields, 'class', str, where)),
            launch=RecordedLaunch.from_wire(fields['launch'], f'{where}.launch'),
            programs=tuple(SavedProgram.from_wire(item, f'{where}.programs[{at}]') for at, item in enumerate(programs)),
        )


def load_pass(data: str | bytes) -> SavedPass:
    """A pass document open saved."""
    return SavedPass.from_wire(json.loads(data))


def open_pass(session_dir: Path, programs_path: Path, policy_path: Path, seams: Seams) -> BuildAnswer:
    """Decides every unit of the pass *programs_path* describes and answers its build. A document,
    policy or file that cannot be read raises before any decision is written."""
    programs = load_programs(programs_path.read_bytes(), ProgramsCall.OPEN)
    conf = client_setup.prepare(
        session_dir, policy_path, shim=seams.shim, probe=seams.probe, spawn_collector=seams.spawn_collector,
        host=seams.host, clock=seams.clock, top_level=seams.top_level,
    )
    session = load_session((session_dir / journal.SESSION_FILE).read_bytes())
    policy = load_policy(Path(os.path.join(os.getcwd(), policy_path)).read_text())
    checkout = collector.checkout_from_conf(session_dir, conf.name)
    asker = Asker(object_format=checkout.object_format)
    now = seams.clock()
    saved = SavedPass(
        programs.unit_class,
        recorded_launch(programs.launch, checkout, asker, process_start_now(policy, os.environ)),
        tuple(_saved(entry, programs.unit_class, checkout, asker, session, policy, now) for entry in programs.programs),
    )
    recordings = _recordings(session)
    for program in saved.programs:
        for test in program.tests:
            decide.write_decision(session_dir, _decided(saved.unit_class, program, test, session, recordings, checkout, asker))
    pass_name = f'{secrets.token_hex(8)}.json'
    passes = session_dir / journal.PASSES_DIR
    passes.mkdir(exist_ok=True)
    atomic_write_text(passes / pass_name, json.dumps(saved.to_wire(), sort_keys=True))
    journal.append(session_dir, journal.Opened(now, pass_name, tuple(program.path for program in saved.programs)))
    return BuildAnswer(tuple(program.program for program in saved.programs), (), ())


def _saved(
    entry: ProgramEntry, unit_class: TestUnitClass, checkout: collector.Checkout, asker: Asker, session: Session,
    policy: Policy, now: datetime,
) -> SavedProgram:
    built = entry.built
    if built is None:
        raise DocumentError(f'programs: {entry.program!r} names no built program')
    path = posixpath.normpath(checkout.roots.asked(built.path))
    try:
        build = record_build(entry, checkout, asker, session, policy, now, unit_class=unit_class)
        identity = build.identity if build is not None else content_identity(Path(path)).digest
    except (OSError, ElfError):
        build, identity = None, None
    return SavedProgram(entry.program, path, identity, built.tests, build)


def _recordings(session: Session) -> SessionRecordings | None:
    try:
        return load_recordings(Path(session.recordings).read_bytes())
    except (OSError, DocumentError):
        return None


def _decided(
    unit_class: TestUnitClass, program: SavedProgram, test: str, session: Session,
    recordings: SessionRecordings | None, checkout: collector.Checkout, asker: Asker,
) -> decide.Decided:
    test_unit = rust_unit_id(program.program, test)
    if recordings is None or program.identity is None:
        return decide.faulted(unit_class, test_unit, session)
    ask = decide.real_ask(checkout, asker)
    code = (program.identity,)
    return decide.decide(
        unit_class, test_unit, session, recordings.runs_of(test_unit), lambda run: decide.holds(run, code, ask),
    )
