"""One pass of two programs as begin is asked about it: a git checkout whose build inputs, launch file
and run-time files are real, and recordings of the programs' builds and units that hold in it until a
test changes something. Shared by the tests of begin and of what becomes of a program it left out."""
from __future__ import annotations

import json
import subprocess
from collections.abc import Collection, Mapping
from dataclasses import replace
from pathlib import Path, PurePosixPath
from typing import Any

import pytest
from _verify_cache_test_units import NOW, run, session
from df_access_classes import tracked_tree_from_ls_files
from df_child_trace import NotTracing

from orchestrator.verify_cache.units import begin, client_setup, collector, journal, parts
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.documents import ClassState, TestUnitClass
from orchestrator.verify_cache.units.launch import process_start_now, recorded_launch
from orchestrator.verify_cache.units.observations import (
    ABSENCE,
    Asked,
    Asker,
    Checkout,
    Moment,
    input_file,
    input_tree,
    program_answer,
)
from orchestrator.verify_cache.units.parts import ObservationKind

PROGRAM = 'fixture::units@debug'
OTHER = 'fixture::other@debug'
#: Each program's tests and the build input files beside the input directory data/ they share.
PROGRAMS: Mapping[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    PROGRAM: (('tests::one', 'tests::two'), ('src/lib.rs',)),
    OTHER: (('tests::three',), ('src/other.rs',)),
}
IDENTITY = 'identity-1'
OWN_PROGRAM = 'target/debug/deps/units-0123'
FACTS = {'packages': 'workspace', 'rustc': '1.92.0'}
LAUNCH = docs.LaunchSpec(('.config/nextest.toml',), {'nextest': '0.9.136'})
RUST_ON = {TestUnitClass.RUST: ClassState.ON}
NO_TRACER = NotTracing('no tracer in this test')


def git(root: Path, *arguments: str) -> str:
    return subprocess.run(['git', '-C', str(root), *arguments], capture_output=True, text=True, check=True).stdout


def write(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    return path


def programs_document(**overrides: Any) -> dict[str, Any]:
    entries = [{'program': name, 'selection': 'sel-1', 'facts': dict(FACTS), **overrides} for name in PROGRAMS]
    return {
        'schema': docs.PROGRAMS_SCHEMA, 'class': 'rust',
        'launch': {'files': list(LAUNCH.files), 'facts': dict(LAUNCH.facts)}, 'programs': entries,
    }


class Scene:
    """A git checkout with two programs' build inputs, a launch file and a file one unit reads at
    run time; a policy that fixes TZ; the environment begin is given; and a session directory."""

    def __init__(self, base: Path) -> None:
        self.root = base / 'checkout'
        write(self.root / 'src/lib.rs', 'pub fn one() -> u32 { 1 }\n')
        write(self.root / 'src/other.rs', 'pub fn three() -> u32 { 3 }\n')
        write(self.root / 'data/beam.json', '{"span": 3}\n')
        write(self.root / '.config/nextest.toml', '[profile.default]\n')
        self.policy = write(self.root / 'ci/policy.toml', (
            f'schema = "{docs.POLICY_SCHEMA}"\n'
            '[[fix]]\nname = "TZ"\nvalue = "UTC"\nreason = "tests read the clock in UTC"\n'
        ))
        git(base, 'init', '-q', str(self.root))
        git(self.root, 'add', '.')
        self.environ = {'PATH': '/usr/bin', 'TMPDIR': str(base / 'tmp')}
        self.programs = write(base / 'programs.json', json.dumps(programs_document()))
        self.session_dir = base / 'session'
        self.session_dir.mkdir()
        self.recordings_path = self.session_dir / 'recordings'
        self._asker = Asker(object_format='sha1')

    @property
    def checkout(self) -> Checkout:
        return Checkout(
            root=PurePosixPath(self.root), git_common_dir=PurePosixPath(self.root / '.git'),
            tree=tracked_tree_from_ls_files(git(self.root, 'ls-files', '-s', '-z')), object_format='sha1',
            ignore=(), second_roots=(),
        )

    def observed(self, kind: ObservationKind, path: str) -> parts.Observation:
        """*path*, relative to the checkout, observed as *kind* now."""
        asked = self._asker.ask(kind, str(self.root / path), self.checkout.roots)
        assert isinstance(asked, Asked), asked
        return parts.Observation(kind, path, asked.answer)

    def launch(self, environ: Mapping[str, str] | None = None) -> parts.RecordedLaunch:
        policy = docs.load_policy(self.policy.read_text())
        start = process_start_now(policy, self.environ if environ is None else environ)
        return recorded_launch(LAUNCH, Moment(self.checkout, self._asker), start)

    def build(self, program: str = PROGRAM, **overrides: Any) -> docs.RecordedBuild:
        tests, files = PROGRAMS[program]
        moment = Moment(self.checkout, self._asker)
        built = docs.RecordedBuild(
            program=program, unit_class=TestUnitClass.RUST, selection='sel-1', identity=IDENTITY, tests=tests,
            inputs=parts.ObservationSet((
                *(input_file(path, moment) for path in files),
                input_tree('data', moment),
            )),
            input_env={'RUSTFLAGS': None}, facts=dict(FACTS), built_at=NOW,
        )
        return replace(built, **overrides)

    def unit(
        self, test: str, program: str = PROGRAM, *, extra: tuple[parts.Observation, ...] = (),
        code: tuple[str, ...] = (IDENTITY,), launch: parts.RecordedLaunch | None = None,
    ) -> docs.RecordedRun:
        """A recording of *program*'s unit *test*: it read data/beam.json, ran its own program, found
        a library in target/ absent, and observed *extra*."""
        observations = (
            self.observed(ObservationKind.TRACKED, 'data/beam.json'),
            parts.Observation(ObservationKind.PROGRAM, OWN_PROGRAM, program_answer(IDENTITY)),
            parts.Observation(ObservationKind.ABSENT, 'target/debug/deps/libfoo.so', ABSENCE),
            *extra,
        )
        recorded = run(docs.rust_unit_id(program, test), code=code, observations=observations)
        return replace(recorded, launch=self.launch() if launch is None else launch)

    def every_unit(self) -> list[docs.RecordedRun]:
        return [self.unit(test, program) for program, (tests, _) in PROGRAMS.items() for test in tests]

    def start(
        self, runs: list[docs.RecordedRun], builds: list[docs.RecordedBuild], *, warm_base: bool = False,
        of_no_use_to_begin: Collection[int] = (), **given: Any,
    ) -> None:
        """A session whose recordings are *runs*, each cited by its 1-based position, and *builds*; the
        runs at the positions *of_no_use_to_begin* names are marked of no use to begin."""
        recordings = docs.SessionRecordings(
            tuple(docs.CitedRun(docs.Citation(index, 7), recorded, index in of_no_use_to_begin)
                  for index, recorded in enumerate(runs, 1)),
            tuple(docs.CitedBuild(index, 7, built) for index, built in enumerate(builds, 1)),
        )
        self.recordings_path.write_text(docs.dump_recordings(recordings))
        prepared = replace(session(recordings=str(self.recordings_path), **given), warm_base=warm_base)
        (self.session_dir / journal.SESSION_FILE).write_text(docs.dump_session(prepared))

    def holding(self, **given: Any) -> None:
        """A session whose recordings hold every unit and build of both programs."""
        self.start(self.every_unit(), [self.build(program) for program in PROGRAMS], **given)

    def begin(
        self, environ: Mapping[str, str] | None = None, collector_seams: collector.Seams = collector.REAL_SEAMS,
    ) -> begin.Begun | collector.Late:
        def prepare(session_dir: Path, policy: Path) -> Path:
            return client_setup.prepare(
                session_dir, policy, shim=self.root.parent / 'shim.so', probe=lambda _shim: NO_TRACER,
                spawn_collector=lambda _dir: None, host='ws', clock=lambda: NOW, top_level=client_setup.git_top_level,
                canary=lambda directory: pytest.fail(f'a canary ran in {directory}'),
            )

        return begin.begin_pass(
            self.session_dir, self.programs, self.policy, begin.Seams(prepare=prepare, collector=collector_seams),
            environ=self.environ if environ is None else environ,
        )

    def begun(self, environ: Mapping[str, str] | None = None) -> begin.Begun:
        begun = self.begin(environ)
        assert isinstance(begun, begin.Begun), begun
        return begun

    def verdict(self, program: str = PROGRAM, environ: Mapping[str, str] | None = None) -> begin.Built | begin.LeftOut:
        return next(verdict for verdict in self.begun(environ).verdicts if verdict.program == program)
