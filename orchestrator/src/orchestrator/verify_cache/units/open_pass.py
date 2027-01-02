"""``open`` for one pass (plans/verify-result-cache-prd-a8-recorded-runs.md A8.4 The calls): after a
pass is built, and before any of its units runs, decide every unit of it.

open_pass prepares the session's conf for the policy, so open may be a session's first call. It
reads every program's content identity, several at a time since their content is most of what a call
reads, records each built program (build_recording.py), unless the session does not list the pass's
class, and the session's launch (launch.py), decides each unit <program>$<test> (decide.py) with its
program's identity as its code, saves the pass document under PASSES_DIR, journals Opened naming it
and the programs' absolute paths, and answers.

Every program of its document was built, and is built in its answer, whatever begin had answered. Left
out are those begin left out that are not in it and that the project has not run since, as it does after
an open that failed (leave_out.py). The absences their units rely on in places a verify can write are
asked again, since the build may have ended one. What came out of each build is compared with the
recordings that held when begin asked. What either finds goes with the pass document into the session's
report. An open that cannot read what begin handed on fails, and the project then builds and runs
everything.

The project treats a begin or open that has not answered within CALL_DEADLINE_SECONDS as late, and
builds and runs everything (A8.12 item 4, decided by leaf C2).
"""
from __future__ import annotations

import os
import posixpath
import secrets
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Final

from df_child_trace import NotTracing, Tracer
from shared.safe_io import atomic_write_text

from orchestrator.verify_cache.units import (
    client_setup,
    collector,
    decide,
    divergence,
    journal,
    leave_out,
)
from orchestrator.verify_cache.units.build_recording import record_build
from orchestrator.verify_cache.units.client_setup import CanaryRun
from orchestrator.verify_cache.units.content_identity import ElfError
from orchestrator.verify_cache.units.documents import (
    BuildAnswer,
    BuiltProgram,
    DocumentError,
    Policy,
    ProgramEntry,
    ProgramsCall,
    ProgramTests,
    SavedPass,
    SavedProgram,
    Session,
    SessionRecordings,
    TestUnitClass,
    dump_pass,
    load_policy,
    load_programs,
    load_session,
    rust_unit_id,
)
from orchestrator.verify_cache.units.launch import process_start_now, recorded_launch
from orchestrator.verify_cache.units.observations import Asker, Moment, new_asker

CALL_DEADLINE_SECONDS: Final = 120
#: How many programs open reads, and decisions it writes, at a time: the threads wait for the disk,
#: or hash with the interpreter's lock released.
IO_THREADS: Final = 16


@dataclass(frozen=True)
class Seams:
    """What open asks of the world, as prepare does: the shim and the tracer probe, the collector's
    spawn, the host's name, the wall clock, a directory's git top level and the canary; and the asker
    of an object format."""

    shim: Path
    probe: Callable[[Path], Tracer | NotTracing]
    spawn_collector: Callable[[Path], None]
    host: str
    clock: Callable[[], datetime]
    top_level: Callable[[Path], Path]
    canary: Callable[[Path], CanaryRun]
    make_asker: Callable[[str], Asker] = new_asker


def open_pass(session_dir: Path, programs_path: Path, policy_path: Path, seams: Seams) -> BuildAnswer:
    """Decides every unit of the pass *programs_path* describes, and answers what was built and what was
    left out. A document, policy or file that cannot be read raises before any decision is written."""
    programs = load_programs(programs_path.read_bytes(), ProgramsCall.OPEN)
    conf = client_setup.prepare(
        session_dir, policy_path, shim=seams.shim, probe=seams.probe, spawn_collector=seams.spawn_collector,
        host=seams.host, clock=seams.clock, top_level=seams.top_level, canary=seams.canary,
    )
    session = load_session((session_dir / journal.SESSION_FILE).read_bytes())
    recordings = decide.session_recordings(session)
    records = journal.readable_records(session_dir)
    begun = leave_out.begun_since_open(session_dir, records, recordings)
    policy = load_policy(Path(os.path.join(os.getcwd(), policy_path)).read_text())
    checkout = collector.checkout_from_conf(session_dir, conf.name)
    asker = seams.make_asker(checkout.object_format)
    moment = Moment(checkout, asker)
    now = seams.clock()
    paths = tuple(_path_of(entry, moment) for entry in programs.programs)
    with ThreadPoolExecutor(IO_THREADS) as pool:
        identities = tuple(pool.map(lambda path: _identity(asker, path), paths))
        built = tuple(
            _saved(entry, path, identity, programs.unit_class, moment, session, policy, now)
            for entry, path, identity in zip(programs.programs, paths, identities, strict=True)
        )
        left_out = leave_out.stays_left_out(
            begun, built=frozenset(program.program for program in built),
            started=journal.units_entered_or_replayed(records),
        )
        gone = leave_out.with_changed_answers(left_out, lambda _conf: moment.ask_stored, leave_out.ABSENCES)
        compared = leave_out.compare_builds(begun, programs.unit_class, zip(programs.programs, built, strict=True))
        saved = SavedPass(
            programs.unit_class,
            recorded_launch(programs.launch, moment, process_start_now(
                policy, os.environ, dispatcher_variables=session.dispatcher_variables,
            )),
            built, compared.checked, (*compared.wrong, *(divergence.of_replay(run) for run in gone)),
        )
        decisions = _decisions(saved, session, recordings, decide.Changes(moment.ask_stored))
        for _written in pool.map(lambda decided: decide.write_decision(session_dir, decided), decisions):
            pass
    pass_name = f'{secrets.token_hex(8)}.json'
    passes = session_dir / journal.PASSES_DIR
    passes.mkdir(exist_ok=True)
    atomic_write_text(passes / pass_name, dump_pass(saved))
    journal.append(session_dir, journal.Opened(now, pass_name, tuple(program.path for program in saved.programs)))
    return BuildAnswer(
        tuple(program.program for program in built),
        tuple(ProgramTests(program.program, program.build.build.tests) for program in left_out), (),
    )


def _built(entry: ProgramEntry) -> BuiltProgram:
    if entry.built is None:
        raise DocumentError(f'programs: {entry.program!r} names no built program')
    return entry.built


def _path_of(entry: ProgramEntry, moment: Moment) -> str:
    """The absolute path of *entry*'s program."""
    return posixpath.normpath(moment.checkout.roots.asked(_built(entry).path))


def _identity(asker: Asker, path: str) -> str | None:
    """The content identity of the program at *path*; None when it cannot be read."""
    try:
        return asker.program_identity(path)
    except (OSError, ElfError):
        return None


def _saved(
    entry: ProgramEntry, path: str, identity: str | None, unit_class: TestUnitClass, moment: Moment,
    session: Session, policy: Policy, now: datetime,
) -> SavedProgram:
    """*entry*'s program with its build recording; one with no identity, or of a class *session* does
    not list, gets none."""
    build = None
    if identity is not None and unit_class in session.classes:
        build = record_build(entry, identity, moment, session, policy, now, unit_class=unit_class)
    return SavedProgram(entry.program, path, identity, _built(entry).tests, build)


def _decisions(
    saved: SavedPass, session: Session, recordings: SessionRecordings | None, changes: decide.Changes,
) -> Iterator[decide.Decided]:
    """The decision of every unit of *saved*, in its order."""
    for program in saved.programs:
        for test in program.tests:
            yield _decided(saved.unit_class, program, test, session, recordings, changes)


def _decided(
    unit_class: TestUnitClass, program: SavedProgram, test: str, session: Session,
    recordings: SessionRecordings | None, changes: decide.Changes,
) -> decide.Decided:
    test_unit = rust_unit_id(program.program, test)
    if recordings is None or program.identity is None:
        return decide.faulted(unit_class, test_unit, session)
    code = (program.identity,)
    return decide.decide(
        unit_class, test_unit, session, recordings.runs_of(test_unit),
        lambda cited: decide.why_not_held(cited.run, code, changes.first),
    )
