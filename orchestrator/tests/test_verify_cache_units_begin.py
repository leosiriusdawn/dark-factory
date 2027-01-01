"""``begin`` for one pass (A8.4 The calls, Before a build, R8, R9): which programs the pass has to
build. Git runs on a tmp checkout whose build inputs, launch file and run-time files are real, so
every recording begin is given is asked again for real; the tracer probe and the collector's
spawn go through seams."""
from __future__ import annotations

import fcntl
import itertools
import json
import os
import shutil
import subprocess
import sys
from collections.abc import Collection, Iterator, Mapping
from dataclasses import replace
from datetime import timedelta
from pathlib import Path, PurePosixPath
from typing import Any

import df_verify_units
import pytest
from _verify_cache_test_units import NOW, run, session
from _verify_cache_units_fixture_project import FIXTURE_TESTS, FixtureProject, begin_answer
from df_access_classes import tracked_tree_from_ls_files
from df_child_trace import NotTracing

from orchestrator.verify_cache.units import begin, client_setup, collector, journal, parts
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.content_identity import content_identity
from orchestrator.verify_cache.units.documents import (
    ClassState,
    DecisionReason,
    ProgramTests,
    TestUnitClass,
    TestUnitDecision,
)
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

pytestmark = pytest.mark.medium

_PROGRAM = 'fixture::units@debug'
_OTHER = 'fixture::other@debug'
#: Each program's tests and the build input files beside the input directory data/ they share.
_PROGRAMS: Mapping[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    _PROGRAM: (('tests::one', 'tests::two'), ('src/lib.rs',)),
    _OTHER: (('tests::three',), ('src/other.rs',)),
}
_IDENTITY = 'identity-1'
_OWN_PROGRAM = 'target/debug/deps/units-0123'
_FACTS = {'packages': 'workspace', 'rustc': '1.92.0'}
_LAUNCH = docs.LaunchSpec(('.config/nextest.toml',), {'nextest': '0.9.136'})
_RUST_ON = {TestUnitClass.RUST: ClassState.ON}
_NO_TRACER = NotTracing('no tracer in this test')


def _git(root: Path, *arguments: str) -> str:
    return subprocess.run(['git', '-C', str(root), *arguments], capture_output=True, text=True, check=True).stdout


def _write(path: Path, content: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    return path


def _programs_document(**overrides: Any) -> dict[str, Any]:
    entries = [{'program': name, 'selection': 'sel-1', 'facts': dict(_FACTS), **overrides} for name in _PROGRAMS]
    return {
        'schema': docs.PROGRAMS_SCHEMA, 'class': 'rust',
        'launch': {'files': list(_LAUNCH.files), 'facts': dict(_LAUNCH.facts)}, 'programs': entries,
    }


def _left_out(*programs: str) -> tuple[ProgramTests, ...]:
    return tuple(ProgramTests(program, _PROGRAMS[program][0]) for program in programs)


class _Scene:
    """A git checkout with two programs' build inputs, a launch file and a file one unit reads at
    run time; a policy that fixes TZ; the environment begin is given; and a session directory."""

    def __init__(self, base: Path) -> None:
        self.root = base / 'checkout'
        _write(self.root / 'src/lib.rs', 'pub fn one() -> u32 { 1 }\n')
        _write(self.root / 'src/other.rs', 'pub fn three() -> u32 { 3 }\n')
        _write(self.root / 'data/beam.json', '{"span": 3}\n')
        _write(self.root / '.config/nextest.toml', '[profile.default]\n')
        self.policy = _write(self.root / 'ci/policy.toml', (
            f'schema = "{docs.POLICY_SCHEMA}"\n'
            '[[fix]]\nname = "TZ"\nvalue = "UTC"\nreason = "tests read the clock in UTC"\n'
        ))
        _git(base, 'init', '-q', str(self.root))
        _git(self.root, 'add', '.')
        self.environ = {'PATH': '/usr/bin', 'TMPDIR': str(base / 'tmp')}
        self.programs = _write(base / 'programs.json', json.dumps(_programs_document()))
        self.session_dir = base / 'session'
        self.session_dir.mkdir()
        self.recordings_path = self.session_dir / 'recordings'
        self._asker = Asker(object_format='sha1')

    @property
    def checkout(self) -> Checkout:
        return Checkout(
            root=PurePosixPath(self.root), git_common_dir=PurePosixPath(self.root / '.git'),
            tree=tracked_tree_from_ls_files(_git(self.root, 'ls-files', '-s', '-z')), object_format='sha1',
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
        return recorded_launch(_LAUNCH, Moment(self.checkout, self._asker), start)

    def build(self, program: str = _PROGRAM, **overrides: Any) -> docs.RecordedBuild:
        tests, files = _PROGRAMS[program]
        moment = Moment(self.checkout, self._asker)
        built = docs.RecordedBuild(
            program=program, unit_class=TestUnitClass.RUST, selection='sel-1', identity=_IDENTITY, tests=tests,
            inputs=parts.ObservationSet((
                *(input_file(path, moment) for path in files),
                input_tree('data', moment),
            )),
            input_env={'RUSTFLAGS': None}, facts=dict(_FACTS), built_at=NOW,
        )
        return replace(built, **overrides)

    def unit(
        self, test: str, program: str = _PROGRAM, *, extra: tuple[parts.Observation, ...] = (),
        code: tuple[str, ...] = (_IDENTITY,), launch: parts.RecordedLaunch | None = None,
    ) -> docs.RecordedRun:
        """A recording of *program*'s unit *test*: it read data/beam.json, ran its own program, found
        a library in target/ absent, and observed *extra*."""
        observations = (
            self.observed(ObservationKind.TRACKED, 'data/beam.json'),
            parts.Observation(ObservationKind.PROGRAM, _OWN_PROGRAM, program_answer(_IDENTITY)),
            parts.Observation(ObservationKind.ABSENT, 'target/debug/deps/libfoo.so', ABSENCE),
            *extra,
        )
        recorded = run(docs.rust_unit_id(program, test), code=code, observations=observations)
        return replace(recorded, launch=self.launch() if launch is None else launch)

    def every_unit(self) -> list[docs.RecordedRun]:
        return [self.unit(test, program) for program, (tests, _) in _PROGRAMS.items() for test in tests]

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
        self.start(self.every_unit(), [self.build(program) for program in _PROGRAMS], **given)

    def begin(
        self, environ: Mapping[str, str] | None = None, collector_seams: collector.Seams = collector.REAL_SEAMS,
    ) -> begin.Begun | collector.Late:
        def prepare(session_dir: Path, policy: Path) -> Path:
            return client_setup.prepare(
                session_dir, policy, shim=self.root.parent / 'shim.so', probe=lambda _shim: _NO_TRACER,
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

    def verdict(self, program: str = _PROGRAM, environ: Mapping[str, str] | None = None) -> begin.Built | begin.LeftOut:
        return next(verdict for verdict in self.begun(environ).verdicts if verdict.program == program)


@pytest.fixture
def scene(tmp_path: Path) -> _Scene:
    return _Scene(tmp_path)


def _built(scene: _Scene, program: str = _PROGRAM, environ: Mapping[str, str] | None = None) -> begin.Built:
    verdict = scene.verdict(program, environ)
    assert isinstance(verdict, begin.Built), verdict
    return verdict


class TestTheAnswer:
    def test_with_no_recording_every_program_is_built_and_none_would_be_left_out(self, scene: _Scene) -> None:
        scene.start([], [])

        begun = scene.begun()

        assert begun.answer == docs.BuildAnswer((_PROGRAM, _OTHER), (), ())
        assert {verdict.reason for verdict in begun.verdicts if isinstance(verdict, begin.Built)} == {
            begin.BuildReason.NO_BUILD,
        }

    def test_in_log_a_program_that_holds_is_built_and_named_as_one_on_would_leave_out(self, scene: _Scene) -> None:
        scene.holding()

        assert scene.begun().answer == docs.BuildAnswer((_PROGRAM, _OTHER), (), _left_out(_PROGRAM, _OTHER))

    def test_with_the_class_on_it_is_left_out_with_its_tests_and_its_units_replay(self, scene: _Scene) -> None:
        scene.holding(classes=_RUST_ON)

        begun = scene.begun()

        assert begun.answer == docs.BuildAnswer((), _left_out(_PROGRAM, _OTHER), ())
        left = next(verdict for verdict in begun.verdicts if verdict.program == _PROGRAM)
        assert isinstance(left, begin.LeftOut) and left.build.build.program == _PROGRAM
        assert [(unit.test_unit, unit.decision) for unit in left.units] == [
            (docs.rust_unit_id(_PROGRAM, test), TestUnitDecision.REPLAY) for test in _PROGRAMS[_PROGRAM][0]
        ]

    def test_a_units_own_program_is_answered_by_the_builds_identity_and_never_read_from_target(
        self, scene: _Scene,
    ) -> None:
        scene.holding(classes=_RUST_ON)

        assert not (scene.root / _OWN_PROGRAM).exists()
        assert isinstance(scene.verdict(), begin.LeftOut)

    @pytest.mark.parametrize(('given', 'reason'), [
        ({'warm_base': True}, begin.BuildReason.WARM_BASE),
        ({'retry': True}, begin.BuildReason.RETRY),
        ({'canary': docs.CanaryState.FAILED}, begin.BuildReason.CANARY_FAILED),
        ({'canary': docs.CanaryState.FAILED, 'classes': {TestUnitClass.RUST: ClassState.LOG}}, begin.BuildReason.CANARY_FAILED),
    ])
    def test_a_session_whose_target_may_be_the_warm_base_or_that_runs_everything_builds_every_program(
        self, scene: _Scene, given: dict[str, Any], reason: begin.BuildReason,
    ) -> None:
        scene.holding(**{'classes': _RUST_ON, **given})

        begun = scene.begun()

        assert begun.answer == docs.BuildAnswer((_PROGRAM, _OTHER), (), ())
        assert list(begun.verdicts) == [begin.Built(_PROGRAM, reason), begin.Built(_OTHER, reason)]

    def test_recordings_that_cannot_be_read_build_every_program(self, scene: _Scene) -> None:
        scene.holding(classes=_RUST_ON)
        scene.recordings_path.write_text('not the recordings')

        begun = scene.begun()

        assert begun.answer == docs.BuildAnswer((_PROGRAM, _OTHER), (), ())
        assert {verdict.reason for verdict in begun.verdicts if isinstance(verdict, begin.Built)} == {
            begin.BuildReason.NO_RECORDINGS,
        }


class TestTheBuildRecording:
    def test_an_edited_input_file_builds_that_program_and_leaves_the_other_out(self, scene: _Scene) -> None:
        scene.holding(classes=_RUST_ON)
        _write(scene.root / 'src/lib.rs', 'pub fn one() -> u32 { 1 } // the same code\n')

        begun = scene.begun()

        assert begun.answer == docs.BuildAnswer((_PROGRAM,), _left_out(_OTHER), ())
        assert begin.Built(_PROGRAM, begin.BuildReason.INPUTS_CHANGED) in begun.verdicts

    def test_a_new_file_in_an_input_directory_builds_every_program_built_from_it(self, scene: _Scene) -> None:
        scene.holding(classes=_RUST_ON)
        _write(scene.root / 'data/beam/mod.json', '{}\n')

        begun = scene.begun()

        assert begun.answer == docs.BuildAnswer((_PROGRAM, _OTHER), (), ())

    def test_an_input_variable_with_another_value_builds_the_program(self, scene: _Scene) -> None:
        scene.holding(classes=_RUST_ON)

        built = _built(scene, environ={**scene.environ, 'RUSTFLAGS': '-O'})

        assert built.reason is begin.BuildReason.INPUTS_CHANGED

    def test_another_selection_builds_the_program(self, scene: _Scene) -> None:
        scene.holding(classes=_RUST_ON)
        scene.programs.write_text(json.dumps(_programs_document(selection='sel-2')))

        assert _built(scene).reason is begin.BuildReason.NO_BUILD

    def test_a_build_that_holds_under_another_selection_does_not_serve_this_one(self, scene: _Scene) -> None:
        before_the_edit = scene.build()
        _write(scene.root / 'src/lib.rs', 'pub fn one() -> u32 { 2 }\n')
        scene.start(scene.every_unit(), [before_the_edit, scene.build(selection='sel-2')], classes=_RUST_ON)

        assert _built(scene).reason is begin.BuildReason.INPUTS_CHANGED

    def test_other_facts_build_the_program(self, scene: _Scene) -> None:
        scene.holding(classes=_RUST_ON)
        scene.programs.write_text(json.dumps(_programs_document(facts={**_FACTS, 'rustc': '1.93.0'})))

        assert _built(scene).reason is begin.BuildReason.NO_BUILD

    def test_holding_builds_that_disagree_on_the_program_build_it(self, scene: _Scene) -> None:
        scene.start(scene.every_unit(), [scene.build(), scene.build(identity='identity-2')], classes=_RUST_ON)

        assert _built(scene).reason is begin.BuildReason.UNSTABLE_BUILD

    def test_a_build_holding_no_test_builds_the_program_since_no_launch_can_be_compared(self, scene: _Scene) -> None:
        scene.start(scene.every_unit(), [scene.build(tests=())], classes=_RUST_ON)

        assert _built(scene).reason is begin.BuildReason.NO_TESTS


class TestTheUnits:
    def test_a_unit_whose_run_time_file_changed_builds_its_program(self, scene: _Scene) -> None:
        recordings = scene.every_unit()
        _write(scene.root / 'data/beam.json', '{"span": 4}\n')
        scene.start([*recordings[:2], scene.unit('tests::three', _OTHER)],
                    [scene.build(program) for program in _PROGRAMS], classes=_RUST_ON)

        begun = scene.begun()

        assert begun.answer == docs.BuildAnswer((_PROGRAM,), _left_out(_OTHER), ())
        assert begin.Built(
            _PROGRAM, begin.BuildReason.UNIT_RUNS, docs.rust_unit_id(_PROGRAM, 'tests::one'), DecisionReason.NOT_HELD,
        ) in begun.verdicts

    def test_a_unit_with_no_recording_builds_its_program(self, scene: _Scene) -> None:
        scene.start([scene.unit('tests::one')], [scene.build()], classes=_RUST_ON)

        built = _built(scene)

        assert (built.reason, built.unit, built.unit_reason) == (
            begin.BuildReason.UNIT_RUNS, docs.rust_unit_id(_PROGRAM, 'tests::two'), DecisionReason.NO_RECORDING,
        )

    def test_a_unit_recorded_running_another_program_builds_its_program(self, scene: _Scene) -> None:
        scene.start([scene.unit(test, code=('identity-0',)) for test in _PROGRAMS[_PROGRAM][0]], [scene.build()],
                    classes=_RUST_ON)

        assert _built(scene).unit_reason is DecisionReason.NOT_HELD

    def test_an_absence_in_target_that_no_longer_holds_builds_the_program(self, scene: _Scene) -> None:
        scene.holding(classes=_RUST_ON)
        _write(scene.root / 'target/debug/deps/libfoo.so', '')

        assert _built(scene).unit_reason is DecisionReason.NOT_HELD

    @pytest.mark.parametrize('pins', [
        {'pinned_programs': frozenset({_PROGRAM})},
        {'pinned_units': frozenset({docs.rust_unit_id(_PROGRAM, 'tests::two')})},
    ])
    def test_a_pinned_program_or_unit_builds_the_program(self, scene: _Scene, pins: dict[str, frozenset[str]]) -> None:
        scene.holding(classes=_RUST_ON, **pins)

        assert _built(scene).unit_reason is DecisionReason.PINNED

    def test_in_log_a_pinned_units_program_is_not_named_as_one_on_would_leave_out(self, scene: _Scene) -> None:
        scene.holding(pinned_units=frozenset({docs.rust_unit_id(_PROGRAM, 'tests::two')}))

        assert scene.begun().answer == docs.BuildAnswer((_PROGRAM, _OTHER), (), _left_out(_OTHER))

    def test_a_unit_that_read_a_file_a_verify_can_write_builds_its_program_though_it_holds(
        self, scene: _Scene,
    ) -> None:
        _write(scene.root / 'target/debug/build/out/generated.txt', 'made by a build script\n')
        written = scene.observed(ObservationKind.FILE, 'target/debug/build/out/generated.txt')
        scene.start([scene.unit('tests::one', extra=(written,)), scene.unit('tests::two')], [scene.build()],
                    classes=_RUST_ON)

        built = _built(scene)

        assert (built.reason, built.unit) == (
            begin.BuildReason.WRITABLE_CONTENT, docs.rust_unit_id(_PROGRAM, 'tests::one'),
        )

    def test_a_unit_that_ran_another_test_program_builds_its_program_though_it_holds(self, scene: _Scene) -> None:
        other = scene.root / 'target/debug/deps/other-4567'
        other.parent.mkdir(parents=True)
        shutil.copyfile(os.path.realpath(sys.executable), other)
        ran = parts.Observation(ObservationKind.PROGRAM, 'target/debug/deps/other-4567',
                               program_answer(content_identity(other).digest))
        scene.start([scene.unit('tests::one'), scene.unit('tests::two', extra=(ran,))], [scene.build()],
                    classes=_RUST_ON)

        assert _built(scene).reason is begin.BuildReason.WRITABLE_CONTENT

    def test_a_unit_that_read_a_file_under_the_tmpdir_begin_is_given_builds_its_program_though_it_holds(
        self, scene: _Scene,
    ) -> None:
        another_units = _write(Path(scene.environ['TMPDIR']) / 'df-unit-7/written.txt', 'made by another unit\n')
        written = scene.observed(ObservationKind.FILE, os.path.realpath(another_units))
        scene.start([scene.unit('tests::one'), scene.unit('tests::two', extra=(written,))], [scene.build()],
                    classes=_RUST_ON)

        built = _built(scene)

        assert (built.reason, built.unit) == (
            begin.BuildReason.WRITABLE_CONTENT, docs.rust_unit_id(_PROGRAM, 'tests::two'),
        )


class TestTheVerdict:
    @pytest.mark.parametrize('fields', [
        {'reason': begin.BuildReason.NO_BUILD, 'unit': docs.rust_unit_id(_PROGRAM, 'tests::one')},
        {'reason': begin.BuildReason.WRITABLE_CONTENT},
        {'reason': begin.BuildReason.UNIT_RUNS, 'unit': docs.rust_unit_id(_PROGRAM, 'tests::one')},
        {'reason': begin.BuildReason.WRITABLE_CONTENT, 'unit': docs.rust_unit_id(_PROGRAM, 'tests::one'),
         'unit_reason': DecisionReason.NOT_HELD},
        {'reason': begin.BuildReason.WRITABLE_CONTENT, 'unit': docs.rust_unit_id(_PROGRAM, 'tests::one'),
         'differed': ('TZ',)},
    ])
    def test_a_built_program_names_a_unit_only_for_a_reason_about_one_and_its_reason_only_when_it_runs(
        self, fields: dict[str, Any],
    ) -> None:
        with pytest.raises(ValueError, match=fields['reason'].value):
            begin.Built(_PROGRAM, **fields)


class TestTheLaunch:
    def test_a_variable_the_policy_does_not_name_builds_the_program_naming_it(self, scene: _Scene) -> None:
        scene.holding(classes=_RUST_ON)

        built = _built(scene, environ={**scene.environ, 'DF_UNNAMED': 'set'})

        assert (built.reason, built.unit_reason, built.differed) == (
            begin.BuildReason.UNIT_RUNS, DecisionReason.NOT_HELD, ('DF_UNNAMED',),
        )

    def test_a_variable_the_policy_fixes_may_differ_outside(self, scene: _Scene) -> None:
        scene.holding(classes=_RUST_ON)

        begun = scene.begun({**scene.environ, 'TZ': 'Europe/Berlin'})

        assert begun.answer == docs.BuildAnswer((), _left_out(_PROGRAM, _OTHER), ())

    def test_an_edited_launch_file_builds_every_program(self, scene: _Scene) -> None:
        scene.holding(classes=_RUST_ON)
        _write(scene.root / '.config/nextest.toml', '[profile.default]\nretries = 2\n')

        assert scene.begun().answer == docs.BuildAnswer((_PROGRAM, _OTHER), (), ())

    def test_an_older_recording_made_under_this_launch_still_holds(self, scene: _Scene) -> None:
        elsewhere = scene.launch({**scene.environ, 'DF_UNNAMED': 'set'})
        newer = [replace(scene.unit(test, launch=elsewhere), ran_at=NOW + timedelta(minutes=1))
                 for test in _PROGRAMS[_PROGRAM][0]]
        scene.start([*newer, *scene.every_unit()], [scene.build(program) for program in _PROGRAMS], classes=_RUST_ON)

        assert isinstance(scene.verdict(), begin.LeftOut)

    @pytest.mark.defect('followup:15448:1fa2a263a03c5cc8')
    def test_a_recording_of_no_use_to_begin_builds_its_program_though_its_launch_is_equal(
        self, scene: _Scene,
    ) -> None:
        scene.start(scene.every_unit(), [scene.build(program) for program in _PROGRAMS], classes=_RUST_ON,
                    of_no_use_to_begin={1})

        begun = scene.begun()

        assert begun.answer == docs.BuildAnswer((_PROGRAM,), _left_out(_OTHER), ())
        assert begin.Built(
            _PROGRAM, begin.BuildReason.UNIT_RUNS, docs.rust_unit_id(_PROGRAM, 'tests::one'), DecisionReason.NOT_HELD,
        ) in begun.verdicts

    def test_an_older_recording_not_marked_still_holds_past_a_newer_marked_one(self, scene: _Scene) -> None:
        newer = replace(scene.unit('tests::one'), ran_at=NOW + timedelta(minutes=1))
        scene.start([newer, *scene.every_unit()], [scene.build(program) for program in _PROGRAMS], classes=_RUST_ON,
                    of_no_use_to_begin={1})

        verdict = scene.verdict()

        assert isinstance(verdict, begin.LeftOut), verdict
        [one] = [unit for unit in verdict.units if unit.test_unit == docs.rust_unit_id(_PROGRAM, 'tests::one')]
        assert one.held is not None and one.held.cites.recording_id == 2


@pytest.fixture
def lock_held(scene: _Scene) -> Iterator[None]:
    """The collector's lock held, as a serving collector holds it."""
    descriptor = os.open(scene.session_dir / journal.COLLECTOR_LOCK, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
    fcntl.flock(descriptor, fcntl.LOCK_EX)
    yield
    os.close(descriptor)


class TestTheCollector:
    def test_it_answers_only_once_the_serving_collector_has_drained_the_journal(
        self, scene: _Scene, lock_held: None,
    ) -> None:
        scene.holding()
        answered: list[str] = []

        def collector_answers(_seconds: float) -> None:
            request = (scene.session_dir / journal.DRAIN_REQUEST).read_text()
            answered.append(request)
            (scene.session_dir / journal.DRAIN_DONE).write_text(request)

        begun = scene.begin(collector_seams=collector.Seams(pause=collector_answers))

        assert isinstance(begun, begin.Begun)
        assert answered == [str((scene.session_dir / journal.JOURNAL).stat().st_size)]

    def test_a_collector_that_does_not_drain_in_time_is_late(self, scene: _Scene, lock_held: None) -> None:
        scene.holding()
        ticks = itertools.count(step=begin.DRAIN_SECONDS)

        late = scene.begin(collector_seams=collector.Seams(clock=lambda: float(next(ticks)), pause=lambda _s: None))

        assert isinstance(late, collector.Late)


def _cli_seams(collector_seams: collector.Seams = collector.REAL_SEAMS) -> df_verify_units.Seams:
    return df_verify_units.Seams(
        clock=lambda: NOW, host=lambda: 'ws', probe=lambda _shim: _NO_TRACER, spawn_collector=lambda _dir: None,
        collector=collector_seams,
    )


def _call(scene: _Scene, *extra: str, seams: df_verify_units.Seams | None = None) -> int:
    return df_verify_units.main(
        ['begin', '--session', str(scene.session_dir), '--programs', str(scene.programs), '--policy', str(scene.policy),
         '--shim', 'shim.so', *extra],
        seams=_cli_seams() if seams is None else seams,
    )


def _recorded_as_the_call_starts(scene: _Scene, monkeypatch: pytest.MonkeyPatch) -> None:
    """Has *scene* record under the environment the call computes its launch from, its own, in which
    the build's input variable is unset as the build recorded it."""
    monkeypatch.delenv('RUSTFLAGS', raising=False)
    scene.environ = dict(os.environ)


class TestBeginCall:
    def test_it_prints_the_build_answer(
        self, scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _recorded_as_the_call_starts(scene, monkeypatch)
        scene.holding(classes=_RUST_ON)

        code = _call(scene)

        assert code == 0
        assert docs.load_build_answer(capsys.readouterr().out) == docs.BuildAnswer((), _left_out(_PROGRAM, _OTHER), ())

    def test_it_takes_the_session_from_the_variable_the_session_hands_its_command(
        self, scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    ) -> None:
        scene.start([], [])
        monkeypatch.setenv(df_verify_units.SESSION_VARIABLE, str(scene.session_dir))

        code = df_verify_units.main(
            ['begin', '--programs', str(scene.programs), '--policy', str(scene.policy), '--shim', 'shim.so'],
            seams=_cli_seams(),
        )

        assert code == 0
        assert docs.load_build_answer(capsys.readouterr().out).build == (_PROGRAM, _OTHER)

    def test_a_document_naming_what_only_open_is_told_exits_1_naming_the_field(
        self, scene: _Scene, capsys: pytest.CaptureFixture[str],
    ) -> None:
        scene.start([], [])
        scene.programs.write_text(json.dumps(_programs_document(path=_OWN_PROGRAM)))

        code = _call(scene)

        captured = capsys.readouterr()
        assert (code, captured.out) == (1, '')
        assert 'path' in captured.err

    def test_a_late_collector_exits_1_naming_it_and_answers_nothing(
        self, scene: _Scene, lock_held: None, capsys: pytest.CaptureFixture[str],
    ) -> None:
        scene.holding(classes=_RUST_ON)
        ticks = itertools.count(step=begin.DRAIN_SECONDS)

        code = _call(scene, seams=_cli_seams(collector.Seams(clock=lambda: float(next(ticks)), pause=lambda _s: None)))

        captured = capsys.readouterr()
        assert (code, captured.out) == (1, '')
        assert 'collector' in captured.err

    def test_show_names_each_program_and_why_it_is_built(
        self, scene: _Scene, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _recorded_as_the_call_starts(scene, monkeypatch)
        scene.holding()
        _write(scene.root / 'src/lib.rs', 'pub fn one() -> u32 { 2 }\n')

        code = _call(scene, '--show')

        lines = capsys.readouterr().err.splitlines()
        assert code == 0
        built = [line for line in lines if _PROGRAM in line]
        assert len(built) == 1 and begin.BuildReason.INPUTS_CHANGED.value in built[0]
        held = [line for line in lines if _OTHER in line]
        assert len(held) == 1 and 'would be left out' in held[0], held


@pytest.fixture
def fixture_project(tmp_path: Path) -> Iterator[FixtureProject]:
    made = FixtureProject(tmp_path)
    yield made
    made.stop()


def _begun_in_verify(project: FixtureProject, on: frozenset[TestUnitClass] = frozenset()) -> tuple[Any, ...]:
    """What begin answered in a passing verify of *project*, each list sorted by program."""
    project.session(on)
    verified = project.verify()
    assert verified.returncode == 0, (verified.stdout, verified.stderr)
    answer = begin_answer(verified)
    return (
        sorted(answer.build),
        sorted((entry.program, entry.tests) for entry in answer.left_out),
        sorted((entry.program, entry.tests) for entry in answer.would_leave_out),
    )


def _fixture_tests(*programs: str) -> list[tuple[str, tuple[str, ...]]]:
    return sorted((program, FIXTURE_TESTS[program]) for program in programs)


@pytest.mark.host
def test_on_the_fixture_begin_builds_all_in_log_naming_what_on_leaves_out_and_with_on_what_an_edit_reaches(
    fixture_project: FixtureProject,
) -> None:
    every = sorted(FIXTURE_TESTS)
    assert _begun_in_verify(fixture_project) == (every, [], [])
    assert _begun_in_verify(fixture_project) == (every, [], _fixture_tests(*every))

    assert _begun_in_verify(fixture_project, frozenset({TestUnitClass.RUST})) == ([], _fixture_tests(*every), [])

    tools = fixture_project.checkout / 'crates/tools/src/lib.rs'
    tools.write_text(tools.read_text() + '\n// an edit that reaches only the program built from this package\n')
    core = ['fixture-core::reads_data@debug', 'fixture-core@debug']
    assert _begun_in_verify(fixture_project, frozenset({TestUnitClass.RUST})) == (
        ['fixture-tools@debug'], _fixture_tests(*core), [],
    )
