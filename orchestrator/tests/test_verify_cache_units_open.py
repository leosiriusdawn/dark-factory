"""``open`` for one pass (A8.4 The calls): the build answer, the pass it saves and journals, and one
decision per unit. Git runs on a tmp checkout whose program is a byte copy of a real ELF; the
collector's spawn and the tracer probe go through seams."""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path, PurePosixPath
from typing import Any

import df_verify_units
import pytest
from _verify_cache_test_units import NOW, run, session
from df_child_trace import NotCompiled, NotTracing

from orchestrator.verify_cache.units import client_setup, collector, decide, journal, open_pass
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.content_identity import content_identity
from orchestrator.verify_cache.units.documents import (
    ClassState,
    DecisionReason,
    ObservationKind,
    TestUnitClass,
    TestUnitDecision,
)
from orchestrator.verify_cache.units.observations import Asked, Asker, CheckoutRoots
from orchestrator.verify_cache.units.store import BuildRecording, TestUnitRecording, TestUnitStore

pytestmark = pytest.mark.medium

_PROGRAM = 'fixture::units@debug'
_PROGRAM_PATH = 'target/debug/deps/units-0123'
_TESTS = ('tests::one', 'tests::two')
_NO_TRACER = NotTracing('no tracer in this test')


def _git(root: Path, *arguments: str) -> str:
    return subprocess.run(['git', '-C', str(root), *arguments], capture_output=True, text=True, check=True).stdout


def _write(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    return path


def _programs_document(**overrides: Any) -> dict[str, Any]:
    entry = {
        'program': _PROGRAM, 'selection': 'sel-1', 'facts': {'packages': 'workspace'},
        'path': _PROGRAM_PATH, 'tests': list(_TESTS),
        'inputs': ['src/lib.rs'], 'input_dirs': ['data'], 'input_env': {'RUSTFLAGS': None},
    }
    entry.update(overrides)
    return {
        'schema': docs.PROGRAMS_SCHEMA, 'class': 'rust',
        'launch': {'files': ['.config/nextest.toml'], 'facts': {'nextest': '0.9.136'}}, 'programs': [entry],
    }


class _Scene:
    def __init__(self, base: Path) -> None:
        self.root = base / 'checkout'
        _write(self.root / 'src/lib.rs', 'pub fn one() -> u32 { 1 }\n')
        _write(self.root / 'data/beam.json', '{"span": 3}\n')
        _write(self.root / '.config/nextest.toml', '[profile.default]\n')
        self.policy = _write(self.root / 'ci/policy.toml', f'schema = "{docs.POLICY_SCHEMA}"\n')
        _git(base, 'init', '-q', str(self.root))
        _git(self.root, 'add', '.')
        program = self.root / _PROGRAM_PATH
        program.parent.mkdir(parents=True)
        shutil.copyfile(os.path.realpath(sys.executable), program)
        self.program = program
        self.programs = _write(base / 'programs.json', json.dumps(_programs_document()))
        self.session_dir = base / 'session'
        self.session_dir.mkdir()
        self.recordings_path = self.session_dir / 'recordings'

    def start(self, recordings: tuple[docs.CitedRun, ...] = (), **given: Any) -> None:
        self.recordings_path.write_text(docs.dump_recordings(docs.SessionRecordings(recordings, ())))
        prepared = session(recordings=str(self.recordings_path), **given)
        (self.session_dir / journal.SESSION_FILE).write_text(docs.dump_session(prepared))

    def holding(self) -> docs.CitedRun:
        asked = Asker(object_format='sha1').ask(
            ObservationKind.TRACKED, str(self.root / 'data/beam.json'), CheckoutRoots(PurePosixPath(self.root), ()),
        )
        assert isinstance(asked, Asked)
        recorded = run(
            docs.rust_unit_id(_PROGRAM, 'tests::one'), code=(content_identity(self.program).digest,),
            observations=(docs.Observation(ObservationKind.TRACKED, 'data/beam.json', asked.answer),),
        )
        return docs.CitedRun(docs.Citation(1, 7), recorded)

    def open(self) -> docs.BuildAnswer:
        seams = open_pass.Seams(
            shim=self.root.parent / 'shim.so', probe=lambda _shim: _NO_TRACER, spawn_collector=lambda _dir: None,
            host='ws', clock=lambda: NOW, top_level=client_setup.git_top_level,
        )
        return open_pass.open_pass(self.session_dir, self.programs, self.policy, seams)

    def decided(self, test: str) -> decide.Decided:
        return decide.read_decision(self.session_dir, docs.rust_unit_id(_PROGRAM, test))


@pytest.fixture
def scene(tmp_path: Path) -> _Scene:
    return _Scene(tmp_path)


class TestOpen:
    def test_the_answer_builds_every_program_and_leaves_none_out(self, scene: _Scene) -> None:
        scene.start()

        assert scene.open() == docs.BuildAnswer((_PROGRAM,), (), ())

    def test_it_journals_first_use_once_and_the_pass_it_saved(self, scene: _Scene) -> None:
        scene.start()

        scene.open()
        scene.open()

        records, _ = journal.read_journal(scene.session_dir)
        assert sum(isinstance(record, journal.FirstUse) for record in records) == 1
        opened = [record for record in records if isinstance(record, journal.Opened)]
        assert len(opened) == 2 and opened[0].pass_name != opened[1].pass_name
        assert opened[0].programs == (str(scene.program),)
        assert (scene.session_dir / journal.PASSES_DIR / opened[0].pass_name).is_file()

    def test_the_pass_holds_each_programs_tests_build_recording_and_the_launch(self, scene: _Scene) -> None:
        scene.start()

        scene.open()

        records, _ = journal.read_journal(scene.session_dir)
        opened = next(record for record in records if isinstance(record, journal.Opened))
        saved = open_pass.load_pass((scene.session_dir / journal.PASSES_DIR / opened.pass_name).read_bytes())
        assert saved.unit_class is TestUnitClass.RUST
        (program,) = saved.programs
        assert (program.program, program.path, program.tests) == (_PROGRAM, str(scene.program), _TESTS)
        assert program.identity == content_identity(scene.program).digest
        assert program.build is not None and program.build.identity == program.identity
        assert sorted(program.build.inputs, key=lambda item: item.path)[0].kind is ObservationKind.TREE
        assert dict(saved.launch.facts) == {'nextest': '0.9.136'}
        assert list(saved.launch.files) == ['.config/nextest.toml']

    def test_with_no_recording_every_unit_runs(self, scene: _Scene) -> None:
        scene.start()

        scene.open()

        for test in _TESTS:
            decided = scene.decided(test)
            assert (decided.decision, decided.reason) == (TestUnitDecision.RUN, DecisionReason.NO_RECORDING)

    def test_a_holding_recording_would_replay_in_log(self, scene: _Scene) -> None:
        scene.start((scene.holding(),))

        scene.open()

        decided = scene.decided('tests::one')
        assert (decided.decision, decided.reason) == (TestUnitDecision.WOULD_REPLAY, DecisionReason.HELD)
        assert scene.decided('tests::two').reason is DecisionReason.NO_RECORDING

    def test_with_the_class_on_it_replays_and_the_held_command_is_the_recorded_one(self, scene: _Scene) -> None:
        held = scene.holding()
        scene.start((held,), classes={TestUnitClass.RUST: ClassState.ON})

        scene.open()

        assert scene.decided('tests::one').decision is TestUnitDecision.REPLAY
        directory = scene.session_dir / journal.DECIDED_DIR / decide.decision_key(held.run.test_unit)
        assert (directory / journal.HELD_COMMAND).read_bytes() == collector.render_command(held.run.command)

    def test_an_edited_tracked_file_is_not_held(self, scene: _Scene) -> None:
        scene.start((scene.holding(),))
        _write(scene.root / 'data/beam.json', '{"span": 4}\n')

        scene.open()

        assert scene.decided('tests::one').reason is DecisionReason.NOT_HELD

    def test_another_program_identity_is_not_held(self, scene: _Scene) -> None:
        held = scene.holding()
        scene.start((replace(held, run=replace(held.run, code=('another-identity',))),))

        scene.open()

        assert scene.decided('tests::one').reason is DecisionReason.NOT_HELD

    def test_a_retry_session_makes_no_build_recording_and_runs_every_unit(self, scene: _Scene) -> None:
        scene.start((scene.holding(),), retry=True)

        scene.open()

        records, _ = journal.read_journal(scene.session_dir)
        opened = next(record for record in records if isinstance(record, journal.Opened))
        saved = open_pass.load_pass((scene.session_dir / journal.PASSES_DIR / opened.pass_name).read_bytes())
        assert saved.programs[0].build is None
        assert {scene.decided(test).reason for test in _TESTS} == {DecisionReason.RETRY}


def _cli_seams() -> df_verify_units.Seams:
    return df_verify_units.Seams(
        clock=lambda: NOW, host=lambda: 'ws', probe=lambda _shim: _NO_TRACER, spawn_collector=lambda _dir: None,
    )


class TestOpenCall:
    def test_it_prints_the_build_answer(
        self, scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    ) -> None:
        scene.start()
        monkeypatch.setenv(df_verify_units.SESSION_VARIABLE, str(scene.session_dir))

        code = df_verify_units.main(
            ['open', '--programs', str(scene.programs), '--policy', str(scene.policy), '--shim', 'shim.so'],
            seams=_cli_seams(),
        )

        assert code == 0
        assert docs.load_build_answer(capsys.readouterr().out) == docs.BuildAnswer((_PROGRAM,), (), ())

    def test_a_programs_document_that_does_not_load_exits_1_naming_the_field_and_decides_nothing(
        self, scene: _Scene, capsys: pytest.CaptureFixture[str],
    ) -> None:
        scene.start()
        broken = _programs_document()
        del broken['programs'][0]['selection']
        scene.programs.write_text(json.dumps(broken))

        code = df_verify_units.main(
            ['open', '--session', str(scene.session_dir), '--programs', str(scene.programs),
             '--policy', str(scene.policy), '--shim', 'shim.so'],
            seams=_cli_seams(),
        )

        assert code == 1
        assert 'selection' in capsys.readouterr().err
        assert not (scene.session_dir / journal.DECIDED_DIR).exists()


_FIXTURE = Path(__file__).with_name('_verify_units_fixture')
_READS = 'fixture-core::reads_data@debug$reads_greeting'
_RUST_UNITS = (_READS, 'fixture-core@debug$tests::adds', 'fixture-tools@debug$tests::doubles')
_RUST_PROGRAMS = ('fixture-core::reads_data@debug', 'fixture-core@debug', 'fixture-tools@debug')
#: The variables the fixture's verify inherits, so one unit is started alike in every session.
_INHERITED = ('PATH', 'HOME', 'CARGO_HOME', 'RUSTUP_HOME')
#: How long one verify of the fixture may take: a cold cargo build, then three traced units.
_VERIFY_TIMEOUT_SECONDS = 600
#: How long teardown waits for a session's collector to stop.
_STOP_WAIT_SECONDS = 60


class _Fixture:
    """A git copy of the fixture project, its target directory and TMPDIR outside it, a private
    store, and the fixed environment its verify runs in."""

    def __init__(self, base: Path) -> None:
        self.checkout = base / 'fixture'
        shutil.copytree(_FIXTURE, self.checkout, ignore=shutil.ignore_patterns('target'))
        for command in (['git', 'init', '--quiet'], ['git', 'add', '--all']):
            subprocess.run(command, cwd=self.checkout, check=True, capture_output=True)
        self.store = base / 'store'
        temp = base / 'tmp'
        temp.mkdir()
        self.env = {
            **{name: os.environ[name] for name in _INHERITED if name in os.environ},
            'TMPDIR': str(temp), 'CARGO_TARGET_DIR': str(base / 'target'),
        }
        self.client = self._build(base / 'bin')
        self.sessions: list[Path] = []
        self._exports: dict[str, str] = {}

    @staticmethod
    def _build(directory: Path) -> str:
        built = df_verify_units.build(directory)
        assert not isinstance(built, NotCompiled), f'the client did not build here: {built.reason}'
        return str(built.path)

    def session(self, on: frozenset[TestUnitClass] = frozenset()) -> Path:
        prepared = df_verify_units.new_session(self.store, self.client, on=on, role='task')
        self.sessions.append(prepared.directory)
        self._exports = dict(prepared.exports)
        return prepared.directory

    def verify(self, extra: dict[str, str] | None = None, *, in_session: bool = True) -> subprocess.CompletedProcess[str]:
        session = self._exports if in_session else {}
        return subprocess.run(
            ['python3', 'verify.py'], cwd=self.checkout, env={**self.env, **(extra or {}), **session},
            capture_output=True, text=True, timeout=_VERIFY_TIMEOUT_SECONDS, check=False,
        )

    def verified(self, on: frozenset[TestUnitClass] = frozenset(), extra: dict[str, str] | None = None) -> Path:
        session_dir = self.session(on)
        verified = self.verify(extra)
        assert verified.returncode == 0, (verified.stdout, verified.stderr)
        return session_dir

    def stored_runs(self, unit: str) -> tuple[TestUnitRecording, ...]:
        registry = TestUnitStore(self.store / df_verify_units.STORE_FILE)
        return asyncio.run(registry.recordings([unit])).get(unit, ())

    def stored_builds(self, program: str) -> tuple[BuildRecording, ...]:
        registry = TestUnitStore(self.store / df_verify_units.STORE_FILE)
        return asyncio.run(registry.build_recordings([program])).get(program, ())


@pytest.fixture
def fixture_project(tmp_path: Path) -> Iterator[_Fixture]:
    made = _Fixture(tmp_path)
    yield made
    for session_dir in made.sessions:
        if (session_dir / journal.SESSION_FILE).exists():
            collector.stop(session_dir, time.monotonic() + _STOP_WAIT_SECONDS)


def _report(session_dir: Path) -> docs.SessionReport:
    return docs.load_report((session_dir / journal.REPORT).read_bytes())


def _units(session_dir: Path) -> dict[str, docs.TestUnitReport]:
    return {unit.test_unit: unit for unit in _report(session_dir).units}


def _decisions(session_dir: Path) -> dict[str, tuple[TestUnitDecision, DecisionReason]]:
    return {name: (unit.decision, unit.reason) for name, unit in _units(session_dir).items()}


def _journalled(session_dir: Path, kind: type[journal.Entered] | type[journal.Replayed]) -> list[str]:
    records, _ = journal.read_journal(session_dir)
    return sorted(record.test_unit for record in records if isinstance(record, kind))


_RUST_ON = frozenset({TestUnitClass.RUST})


@pytest.mark.host
def test_the_fixtures_verify_records_then_would_replay_then_replays_then_runs_what_no_longer_holds(
    fixture_project: _Fixture,
) -> None:
    first = fixture_project.verified()
    report = _report(first)
    assert report.complete, report
    assert _decisions(first) == {unit: (TestUnitDecision.RUN, DecisionReason.NO_RECORDING) for unit in _RUST_UNITS}
    assert sorted(run.test_unit for run in report.recordings) == sorted(_RUST_UNITS), report
    assert sorted(build.program for build in report.builds) == sorted(_RUST_PROGRAMS), report
    assert all(fixture_project.stored_runs(unit) for unit in _RUST_UNITS)
    assert all(fixture_project.stored_builds(program) for program in _RUST_PROGRAMS)

    second = fixture_project.verified()
    assert _decisions(second) == {unit: (TestUnitDecision.WOULD_REPLAY, DecisionReason.HELD) for unit in _RUST_UNITS}
    assert _journalled(second, journal.Entered) == sorted(_RUST_UNITS)

    third = fixture_project.verified(_RUST_ON)
    assert _decisions(third) == {unit: (TestUnitDecision.REPLAY, DecisionReason.HELD) for unit in _RUST_UNITS}
    assert _journalled(third, journal.Replayed) == sorted(_RUST_UNITS)
    assert _journalled(third, journal.Entered) == []

    greeting = fixture_project.checkout / 'crates/core/data/greeting.txt'
    greeting.write_text('hello \n')
    fourth = fixture_project.verified(_RUST_ON)
    expected = {unit: (TestUnitDecision.REPLAY, DecisionReason.HELD) for unit in _RUST_UNITS}
    expected[_READS] = (TestUnitDecision.RUN, DecisionReason.NOT_HELD)
    assert _decisions(fourth) == expected
    assert _journalled(fourth, journal.Entered) == [_READS]

    fifth = fixture_project.verified(_RUST_ON, extra={'DF_FIXTURE_UNNAMED': 'set'})
    assert _decisions(fifth) == {unit: (TestUnitDecision.RUN, DecisionReason.COMMAND_DIFFERS) for unit in _RUST_UNITS}
    assert {unit.differed for unit in _units(fifth).values()} == {('DF_FIXTURE_UNNAMED',)}


@pytest.mark.host
def test_without_a_session_the_fixtures_verify_runs_the_workspace_under_nextest_and_exits_with_its_status(
    fixture_project: _Fixture,
) -> None:
    passed = fixture_project.verify(in_session=False)
    assert passed.returncode == 0, (passed.stdout, passed.stderr)
    assert '3 tests run: 3 passed' in passed.stderr, passed.stderr

    (fixture_project.checkout / 'crates/core/data/greeting.txt').write_text('goodbye\n')
    failed = fixture_project.verify(in_session=False)
    assert failed.returncode != 0, (failed.stdout, failed.stderr)
    assert '1 failed' in failed.stderr, failed.stderr
    assert not fixture_project.sessions
