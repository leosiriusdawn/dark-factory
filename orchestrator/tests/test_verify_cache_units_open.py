"""``open`` for one pass (A8.4 The calls): the build answer, the pass it saves and journals, and one
decision per unit. Git runs on a tmp checkout whose program is a byte copy of a real ELF; the
collector's spawn and the tracer probe go through seams."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path, PurePosixPath
from typing import Any, BinaryIO

import df_verify_units
import pytest
from _verify_cache_test_units import NOW, run, session
from _verify_cache_units_fixture_project import (
    FIXTURE_TESTS,
    FixtureProject,
    begin_answer,
    read_report,
)
from df_child_trace import NotTracing

from orchestrator.verify_cache.units import (
    client_setup,
    collector,
    decide,
    journal,
    open_pass,
    parts,
)
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.content_identity import content_identity
from orchestrator.verify_cache.units.documents import (
    ClassState,
    DecisionReason,
    TestUnitClass,
    TestUnitDecision,
)
from orchestrator.verify_cache.units.observations import (
    REAL_READS,
    Asked,
    Asker,
    CheckoutRoots,
    Reads,
    program_answer,
)
from orchestrator.verify_cache.units.parts import ObservationKind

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
            observations=(parts.Observation(ObservationKind.TRACKED, 'data/beam.json', asked.answer),),
        )
        return docs.CitedRun(docs.Citation(1, 7), recorded)

    def build_programs(self, *overrides: dict[str, Any]) -> None:
        """A pass of one program for each of *overrides* of _PROGRAM's entry, each at a path of its own
        that holds a copy of _PROGRAM's file, unless something is there already."""
        entries = []
        for index, changes in enumerate(overrides):
            path = f'target/debug/deps/built-{index}'
            if not (self.root / path).exists():
                shutil.copyfile(self.program, self.root / path)
            entries += _programs_document(path=path, **changes)['programs']
        self.programs.write_text(json.dumps({**_programs_document(), 'programs': entries}))

    def open(self, reads: Reads = REAL_READS) -> docs.BuildAnswer:
        seams = open_pass.Seams(
            shim=self.root.parent / 'shim.so', probe=lambda _shim: _NO_TRACER, spawn_collector=lambda _dir: None,
            host='ws', clock=lambda: NOW, top_level=client_setup.git_top_level,
            canary=lambda directory: pytest.fail(f'a canary ran in {directory}'),
            make_asker=lambda object_format: Asker(object_format=object_format, reads=reads),
        )
        return open_pass.open_pass(self.session_dir, self.programs, self.policy, seams)

    def decided(self, test: str, program: str = _PROGRAM) -> decide.Decided:
        recordings = docs.load_recordings(self.recordings_path.read_bytes())
        return decide.read_decision(self.session_dir, docs.rust_unit_id(program, test), recordings.cited_run)

    def saved(self) -> docs.SavedPass:
        """The pass the last open saved."""
        records, _ = journal.read_journal(self.session_dir)
        opened = [record for record in records if isinstance(record, journal.Opened)]
        return docs.load_pass((self.session_dir / journal.PASSES_DIR / opened[-1].pass_name).read_bytes())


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
        saved = docs.load_pass((scene.session_dir / journal.PASSES_DIR / opened.pass_name).read_bytes())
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

    @pytest.mark.parametrize(('given', 'reason'), [
        ({'retry': True}, DecisionReason.RETRY), ({'canary': docs.CanaryState.FAILED}, DecisionReason.CANARY_FAILED),
    ])
    def test_a_session_that_runs_everything_makes_no_build_recording_and_runs_every_unit(
        self, scene: _Scene, given: dict[str, Any], reason: DecisionReason,
    ) -> None:
        scene.start((scene.holding(),), **given)

        scene.open()

        records, _ = journal.read_journal(scene.session_dir)
        opened = next(record for record in records if isinstance(record, journal.Opened))
        saved = docs.load_pass((scene.session_dir / journal.PASSES_DIR / opened.pass_name).read_bytes())
        assert saved.programs[0].build is None
        assert {scene.decided(test).reason for test in _TESTS} == {reason}


class TestAPassOfAClassTheSessionDoesNotList:
    def test_makes_no_build_recording_and_runs_every_unit(self, scene: _Scene) -> None:
        scene.start((scene.holding(),), classes={TestUnitClass.INFRA: ClassState.ON})

        answer = scene.open()

        assert answer == docs.BuildAnswer((_PROGRAM,), (), ())
        assert scene.saved().programs[0].build is None
        assert {(scene.decided(test).decision, scene.decided(test).reason) for test in _TESTS} == {
            (TestUnitDecision.RUN, DecisionReason.CLASS_OFF),
        }


_OTHER = 'fixture::others@debug'


def _reads_noting(opened: list[str], listed: list[str]) -> Reads:
    """The real reads, each opened file noted in *opened* and each listed directory in *listed*."""
    def open_bytes(path: str) -> BinaryIO:
        opened.append(path)
        return REAL_READS.open_bytes(path)

    def list_entries(path: str) -> list[tuple[str, str]]:
        listed.append(path)
        return REAL_READS.list_entries(path)

    return Reads(open_bytes, list_entries, REAL_READS.read_link)


class TestAPassOfManyPrograms:
    def test_a_directory_two_programs_were_built_from_is_listed_once(self, scene: _Scene) -> None:
        scene.start()
        scene.build_programs({}, {'program': _OTHER})
        listed: list[str] = []

        scene.open(_reads_noting([], listed))

        assert listed == [str(scene.root / 'data')]
        first, second = scene.saved().programs
        assert first.build is not None and second.build is not None
        assert first.build.inputs == second.build.inputs

    @pytest.mark.parametrize('observes_itself', [False, True], ids=['build-alone', 'build-and-observation'])
    def test_a_programs_content_is_opened_once_for_its_identity_and_what_observed_it(
        self, scene: _Scene, observes_itself: bool,
    ) -> None:
        identity = content_identity(scene.program).digest
        held = scene.holding()
        if observes_itself:
            itself = parts.Observation(ObservationKind.PROGRAM, _PROGRAM_PATH, program_answer(identity))
            observations = parts.ObservationSet((*held.run.observations, itself))
            held = replace(held, run=replace(held.run, observations=observations))
        scene.start((held,))
        opened: list[str] = []

        scene.open(_reads_noting(opened, []))

        assert opened.count(str(scene.program)) == 1
        [program] = scene.saved().programs
        assert program.identity == identity
        assert scene.decided('tests::one').reason is DecisionReason.HELD

    def test_a_program_that_is_no_elf_file_faults_its_own_units_alone(self, scene: _Scene) -> None:
        _write(scene.root / 'target/debug/deps/built-0', 'no program')
        scene.start((scene.holding(),))
        scene.build_programs({'program': _OTHER}, {})

        answer = scene.open()

        assert answer.build == (_OTHER, _PROGRAM)
        broken, built = scene.saved().programs
        assert (broken.program, broken.identity, broken.build) == (_OTHER, None, None)
        assert (built.program, built.identity) == (_PROGRAM, content_identity(scene.program).digest)
        assert built.build is not None
        assert {scene.decided(test, _OTHER).reason for test in _TESTS} == {DecisionReason.FAULT}
        assert [scene.decided(test).reason for test in _TESTS] == [DecisionReason.HELD, DecisionReason.NO_RECORDING]

    def test_every_unit_of_every_program_has_its_own_decision(self, scene: _Scene) -> None:
        programs = tuple(f'fixture::units_{index}@debug' for index in range(4))
        tests = tuple(f'tests::case_{index}' for index in range(40))
        held = {(program, test) for program in programs for test in tests[::7]}
        template = scene.holding()
        scene.start(tuple(
            docs.CitedRun(docs.Citation(index, 7), replace(template.run, test_unit=docs.rust_unit_id(program, test)))
            for index, (program, test) in enumerate(sorted(held), start=1)
        ))
        scene.build_programs(*({'program': program, 'tests': list(tests)} for program in programs))

        scene.open()

        for program in programs:
            for test in tests:
                decided = scene.decided(test, program)
                expected = DecisionReason.HELD if (program, test) in held else DecisionReason.NO_RECORDING
                assert (decided.test_unit, decided.reason) == (docs.rust_unit_id(program, test), expected)
                assert decided.held is None or decided.held.run.test_unit == decided.test_unit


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

    def test_git_failing_on_the_checkout_exits_1_naming_the_document(
        self, scene: _Scene, capsys: pytest.CaptureFixture[str],
    ) -> None:
        scene.start()

        def no_checkout(directory: Path) -> Path:
            raise subprocess.CalledProcessError(128, ['git', '-C', str(directory), 'rev-parse', '--show-toplevel'])

        code = df_verify_units.main(
            ['open', '--session', str(scene.session_dir), '--programs', str(scene.programs),
             '--policy', str(scene.policy), '--shim', 'shim.so'],
            seams=replace(_cli_seams(), top_level=no_checkout),
        )

        captured = capsys.readouterr()
        assert (code, captured.out) == (1, '')
        assert captured.err.startswith(f'open {scene.programs}: '), captured.err


_READS = docs.rust_unit_id('fixture-core::reads_data@debug', 'reads_greeting')
_RUST_UNITS = tuple(docs.rust_unit_id(program, test) for program, tests in FIXTURE_TESTS.items() for test in tests)
_RUST_PROGRAMS = tuple(FIXTURE_TESTS)


@pytest.fixture
def fixture_project(tmp_path: Path) -> Iterator[FixtureProject]:
    made = FixtureProject(tmp_path)
    yield made
    made.stop()


def _units(session_dir: Path) -> dict[str, docs.TestUnitReport]:
    return {unit.test_unit: unit for unit in read_report(session_dir).units}


def _decisions(session_dir: Path) -> dict[str, tuple[TestUnitDecision, DecisionReason]]:
    return {name: (unit.decision, unit.reason) for name, unit in _units(session_dir).items()}


def _journalled(session_dir: Path, kind: type[journal.Entered] | type[journal.Replayed]) -> list[str]:
    records, _ = journal.read_journal(session_dir)
    return sorted(record.test_unit for record in records if isinstance(record, kind))


def _built_and_left_out(session_dir: Path) -> tuple[list[str], list[str]]:
    report = read_report(session_dir)
    return sorted(entry.program for entry in report.built), sorted(entry.program for entry in report.left_out)


_RUST_ON = frozenset({TestUnitClass.RUST})


@pytest.mark.host
def test_the_fixtures_verify_records_then_would_replay_then_builds_and_runs_only_what_no_longer_holds(
    fixture_project: FixtureProject,
) -> None:
    first = fixture_project.verified()
    report = read_report(first)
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
    assert _built_and_left_out(third) == ([], sorted(_RUST_PROGRAMS))
    assert _journalled(third, journal.Replayed) == _journalled(third, journal.Entered) == []

    tools = fixture_project.checkout / 'crates/tools/src/lib.rs'
    tools.write_text(tools.read_text() + '\n// an edit that changes no code\n')
    fourth = fixture_project.verified(_RUST_ON)
    libraries = ['fixture-core@debug', 'fixture-tools@debug']
    assert _built_and_left_out(fourth) == (libraries, ['fixture-core::reads_data@debug'])
    assert read_report(fourth).checked_builds == ('fixture-core@debug',), 'begin left it out and cargo built it with the other'
    assert _decisions(fourth) == _decisions(third)
    assert _journalled(fourth, journal.Replayed) == sorted(set(_RUST_UNITS) - {_READS})

    greeting = fixture_project.checkout / 'crates/core/data/greeting.txt'
    greeting.write_text('hello \n')
    fifth = fixture_project.verified(_RUST_ON)
    expected = {unit: (TestUnitDecision.REPLAY, DecisionReason.HELD) for unit in _RUST_UNITS}
    expected[_READS] = (TestUnitDecision.RUN, DecisionReason.NOT_HELD)
    assert _decisions(fifth) == expected
    assert _built_and_left_out(fifth) == (['fixture-core::reads_data@debug'], libraries)
    assert _journalled(fifth, journal.Entered) == [_READS]

    sixth = fixture_project.verified(_RUST_ON, extra={'DF_FIXTURE_UNNAMED': 'set'})
    assert _decisions(sixth) == {unit: (TestUnitDecision.RUN, DecisionReason.COMMAND_DIFFERS) for unit in _RUST_UNITS}
    assert {unit.differed for unit in _units(sixth).values()} == {('DF_FIXTURE_UNNAMED',)}


def _without_open(project: FixtureProject) -> None:
    """Gives *project* a client that fails every open and is the real one for all else. It is no shell
    script: a shell adds variables of its own to the launch."""
    client = Path(project.client)
    failing = client.with_name('client-without-open')
    failing.write_text(
        f'#!{sys.executable} -I\nimport os, sys\n'
        f'sys.exit(1) if sys.argv[1] == "open" else os.execv({str(client)!r}, [{str(client)!r}, *sys.argv[1:]])\n')
    failing.chmod(0o755)
    project.client = str(failing)


@pytest.mark.host
def test_when_open_fails_after_programs_were_left_out_the_fixture_builds_and_runs_them_all(
    fixture_project: FixtureProject,
) -> None:
    fixture_project.verified()
    _without_open(fixture_project)
    fixture_project.session(_RUST_ON)

    verified = fixture_project.verify()

    assert verified.returncode == 0, (verified.stdout, verified.stderr)
    assert sorted(entry.program for entry in begin_answer(verified).left_out) == sorted(_RUST_PROGRAMS)
    session_dir = fixture_project.sessions[-1]
    assert _journalled(session_dir, journal.Entered) == sorted(_RUST_UNITS)
    assert _built_and_left_out(session_dir) == ([], [])
    assert {reason for _, reason in _decisions(session_dir).values()} == {DecisionReason.UNDECIDED}


@pytest.mark.host
def test_without_a_session_the_fixtures_verify_runs_the_workspace_under_nextest_and_exits_with_its_status(
    fixture_project: FixtureProject,
) -> None:
    passed = fixture_project.verify(in_session=False)
    assert passed.returncode == 0, (passed.stdout, passed.stderr)
    assert '3 tests run: 3 passed' in passed.stderr, passed.stderr

    (fixture_project.checkout / 'crates/core/data/greeting.txt').write_text('goodbye\n')
    failed = fixture_project.verify(in_session=False)
    assert failed.returncode != 0, (failed.stdout, failed.stderr)
    assert '1 failed' in failed.stderr, failed.stderr
    assert not fixture_project.sessions
