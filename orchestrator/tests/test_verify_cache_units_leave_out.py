"""What becomes of a program that could be left out of a build (units/leave_out.py;
plans/verify-result-cache-prd-a8-recorded-runs.md A8.4 Before a build, R2, R8, A8.6's *wrong build*):
begin hands on what it found, open settles which programs stay left out and compares the built ones
with their recordings, and the session's report says both. The checkout and its recordings are real."""
from __future__ import annotations

import json
from collections.abc import Collection, Mapping
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from _verify_cache_test_units import NOW
from _verify_cache_units_pass import (
    FACTS,
    IDENTITY,
    NO_TRACER,
    OTHER,
    OWN_PROGRAM,
    PROGRAM,
    PROGRAMS,
    RUST_ON,
    Scene,
    programs_document,
    write,
)

from orchestrator.verify_cache.units import client_setup, decide, journal, leave_out, open_pass
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import session as session_report
from orchestrator.verify_cache.units.content_identity import ElfError
from orchestrator.verify_cache.units.documents import ClassState, DivergenceKind, TestUnitClass
from orchestrator.verify_cache.units.observations import Asker
from orchestrator.verify_cache.units.parts import ObservationKind

pytestmark = pytest.mark.medium

#: What every test program is built to, unless a test says otherwise.
_BUILT = {PROGRAM: IDENTITY, OTHER: IDENTITY}


class _Identities(Asker):
    """An asker that takes the content identity of the program at each path from *identities*."""

    def __init__(self, object_format: str, identities: Mapping[str, str | None]) -> None:
        super().__init__(object_format=object_format)
        self._identities = identities

    def program_identity(self, path: str) -> str:
        identity = self._identities[path]
        if identity is None:
            raise ElfError(f'{path} is no program')
        return identity


class _Pass(Scene):
    """The scene after begin: the pass's build and open."""

    def pass_of(self, *programs: str) -> None:
        """What begin is asked about from now on: a pass of *programs* alone."""
        every = programs_document()
        named = [entry for entry in every['programs'] if entry['program'] in programs]
        write(self.programs, json.dumps({**every, 'programs': named}))

    def open(self, built: Mapping[str, str | None], **overrides: Any) -> docs.BuildAnswer:
        """open, told that the programs of *built* were built, each to the content identity it gives (None:
        what was built is no program); *overrides* are put over every entry."""
        paths = {program: f'target/debug/deps/built-{index}' for index, program in enumerate(PROGRAMS)}
        return self.open_document({'programs': [{
            'program': program, 'selection': 'sel-1', 'facts': dict(FACTS), 'path': paths[program],
            'tests': list(PROGRAMS[program][0]), 'inputs': list(PROGRAMS[program][1]), 'input_dirs': ['data'],
            'input_env': {'RUSTFLAGS': None}, **overrides,
        } for program in built]}, {paths[program]: identity for program, identity in built.items()})

    def open_document(self, document: Mapping[str, Any], identities: Mapping[str, str | None]) -> docs.BuildAnswer:
        """open given *document*, put over the document begin is given, where the program at each path of
        *identities* has that content identity."""
        opened = write(self.root.parent / 'opened.json', json.dumps({**programs_document(), **document}))
        at_path = {str(self.root / path): identity for path, identity in identities.items()}
        return open_pass.open_pass(self.session_dir, opened, self.policy, open_pass.Seams(
            shim=self.root.parent / 'shim.so', probe=lambda _shim: NO_TRACER, spawn_collector=lambda _dir: None,
            host='ws', clock=lambda: NOW, top_level=client_setup.git_top_level,
            canary=lambda directory: pytest.fail(f'a canary ran in {directory}'),
            make_asker=lambda object_format: _Identities(object_format, at_path),
        ))

    def saved(self) -> docs.SavedPass:
        """The pass the last open saved."""
        records, _ = journal.read_journal(self.session_dir)
        opened = [record for record in records if isinstance(record, journal.Opened)]
        return docs.load_pass((self.session_dir / journal.PASSES_DIR / opened[-1].pass_name).read_bytes())

    def entered(self, test_unit: str) -> None:
        """Journals that *test_unit*'s first attempt was started."""
        journal.append(self.session_dir, journal.Entered(
            test_unit=test_unit, unit_class=TestUnitClass.RUST, attempt=1, limit_seconds=None,
            unit_dir=f'u-{decide.decision_key(test_unit)}', policy_key=client_setup.policy_key(str(self.policy)),
            untraced_reason=None, started_ns=1, pid=1, cwd=str(self.root), unit_temp=f'{self.environ["TMPDIR"]}/df-unit-1',
        ))

    def fell_back(self, test_unit: str) -> None:
        """Journals that *test_unit*'s `run` met a fault before the test, which it then started itself."""
        journal.append(self.session_dir, journal.Fault(test_unit, "the unit's directory cannot be made"))

    def report(self) -> docs.SessionReport:
        return session_report.build_report(self.session_dir)


@pytest.fixture
def scene(tmp_path: Path) -> _Pass:
    return _Pass(tmp_path)


def _tests(*programs: str) -> tuple[docs.ProgramTests, ...]:
    return tuple(docs.ProgramTests(program, PROGRAMS[program][0]) for program in programs)


def _units(*programs: str) -> list[str]:
    return [docs.rust_unit_id(program, test) for program in programs for test in PROGRAMS[program][0]]


def _begun(scene: _Pass) -> tuple[leave_out.BegunPass, ...]:
    """What every begin of the session handed on, as open and the report read it."""
    session = docs.load_session((scene.session_dir / journal.SESSION_FILE).read_bytes())
    records, _ = journal.read_journal(scene.session_dir)
    begun = [record for record in records if isinstance(record, journal.Begun)]
    return leave_out.begun_passes(scene.session_dir, begun, decide.session_recordings(session))


def _handed_on(scene: _Pass) -> dict[str, leave_out.BegunProgram]:
    """What one begin of the session handed on of each program."""
    scene.begun()
    return {program.program: program for begun in _begun(scene) for program in begun.programs}


class TestWhatBeginHandsOn:
    def test_with_the_class_on_it_is_the_builds_that_held_and_the_recording_each_unit_replays(self, scene: _Pass) -> None:
        scene.holding(classes=RUST_ON)

        found = _handed_on(scene)

        assert {name: [held.build_id for held in program.held] for name, program in found.items()} == {PROGRAM: [1], OTHER: [2]}
        assert {name: [cited.run.test_unit for cited in program.replays or ()] for name, program in found.items()} == {
            name: _units(name) for name in PROGRAMS
        }

    def test_it_says_where_the_units_temporary_directories_lie_and_under_which_conf_it_asked(self, scene: _Pass) -> None:
        scene.holding(classes=RUST_ON)

        scene.begun()

        [begun] = _begun(scene)
        assert begun.units_temp_base == scene.environ['TMPDIR']
        assert (scene.session_dir / journal.CLIENT_DIR / begun.policy_key).is_file()

    @pytest.mark.parametrize(('given', 'environ'), [
        ({}, {}),
        ({'classes': RUST_ON, 'warm_base': True}, {}),
        ({'classes': RUST_ON, 'pinned_programs': frozenset({PROGRAM, OTHER})}, {}),
        ({'classes': RUST_ON}, {'DF_NEW': 'set'}),
    ], ids=['log', 'warm-base', 'pinned', 'another-launch'])
    def test_a_program_that_is_built_although_its_build_held_replays_nothing(
        self, scene: _Pass, given: dict[str, Any], environ: dict[str, str],
    ) -> None:
        scene.holding(**given)
        scene.environ |= environ

        found = _handed_on(scene)

        assert {name: ([held.build_id for held in program.held], program.replays) for name, program in found.items()} == {
            PROGRAM: ([1], None), OTHER: ([2], None),
        }

    @pytest.mark.parametrize('given', [
        {'retry': True}, {'canary': docs.CanaryState.FAILED}, {'classes': {TestUnitClass.INFRA: ClassState.ON}},
    ], ids=['retry', 'canary-failed', 'class-off'])
    def test_a_session_that_compares_nothing_is_handed_nothing(self, scene: _Pass, given: dict[str, Any]) -> None:
        scene.holding(**given)

        assert _handed_on(scene) == {}

    def test_a_program_whose_inputs_changed_is_not_handed_on(self, scene: _Pass) -> None:
        scene.holding()
        write(scene.root / 'src/lib.rs', 'pub fn one() -> u32 { 2 }\n')

        assert list(_handed_on(scene)) == [OTHER]

    def test_a_program_the_policy_never_build_records_is_built_and_not_handed_on(self, scene: _Pass) -> None:
        write(scene.policy, scene.policy.read_text() + (
            f'[[never_record_build]]\nprogram = "{PROGRAM}"\nreason = "its content differs from build to build"\n'
            'owner = {task = 15454}\n'
        ))
        scene.holding(classes=RUST_ON)

        begun = scene.begun()

        assert begun.answer.build == (PROGRAM,)
        assert [program.program for found in _begun(scene) for program in found.programs] == [OTHER]

    def test_of_builds_that_hold_it_is_the_most_recent_of_each_outcome_whatever_the_order_of_its_tests(
        self, scene: _Pass,
    ) -> None:
        latest, earlier = scene.build(), NOW - timedelta(days=1)
        scene.start(scene.every_unit(), [
            replace(latest, built_at=earlier, tests=latest.tests[::-1]), latest,
            replace(latest, built_at=earlier, identity='identity-2'),
        ], classes=RUST_ON)

        found = _handed_on(scene)

        assert [held.build_id for held in found[PROGRAM].held] == [2, 3]

    def test_recordings_that_are_gone_are_refused_as_the_document(self, scene: _Pass) -> None:
        scene.holding(classes=RUST_ON)
        scene.begun()
        scene.recordings_path.unlink()

        with pytest.raises(docs.DocumentError, match='begun'):
            _begun(scene)


class TestWhatOpenAnswers:
    def test_what_begin_left_out_and_was_not_built_is_left_out(self, scene: _Pass) -> None:
        scene.holding(classes=RUST_ON)
        scene.begun()

        assert scene.open({}) == docs.BuildAnswer((), _tests(PROGRAM, OTHER), ())

    def test_a_program_built_anyway_is_built_and_not_left_out(self, scene: _Pass) -> None:
        scene.holding(classes=RUST_ON)
        scene.begun()

        assert scene.open({OTHER: IDENTITY}) == docs.BuildAnswer((OTHER,), _tests(PROGRAM), ())

    def test_in_log_nothing_is_left_out(self, scene: _Pass) -> None:
        scene.holding()
        scene.begun()

        assert scene.open(_BUILT) == docs.BuildAnswer((PROGRAM, OTHER), (), ())

    def test_what_an_earlier_pass_left_out_is_not_this_ones(self, scene: _Pass) -> None:
        scene.holding(classes=RUST_ON)
        scene.begun()
        scene.open({})

        assert scene.open({}) == docs.BuildAnswer((), (), ())

    def test_without_the_recordings_it_cannot_tell_what_was_left_out_and_fails(self, scene: _Pass) -> None:
        scene.holding(classes=RUST_ON)
        scene.begun()
        scene.recordings_path.unlink()

        with pytest.raises(docs.DocumentError, match='begun'):
            scene.open({})


class TestAnAbsenceTheLeftOutUnitsRelyOn:
    _LIBRARY = 'target/debug/deps/libfoo.so'

    @staticmethod
    def _diverged(scene: _Pass) -> list[tuple[DivergenceKind, str]]:
        return [(found.kind, found.subject) for found in scene.saved().divergences]

    def test_that_still_holds_is_no_divergence(self, scene: _Pass) -> None:
        scene.holding(classes=RUST_ON)
        scene.begun()
        scene.open({})

        assert self._diverged(scene) == []

    def test_that_is_gone_is_a_shared_path_divergence_of_each_unit_of_a_program_left_out(self, scene: _Pass) -> None:
        scene.holding(classes=RUST_ON)
        scene.begun()
        write(scene.root / self._LIBRARY, 'built')

        answer = scene.open({OTHER: IDENTITY})

        assert answer.left_out == _tests(PROGRAM)
        assert self._diverged(scene) == [(DivergenceKind.SHARED_PATH, unit) for unit in _units(PROGRAM)]
        [one, _] = scene.saved().divergences
        assert one.recorded_observations == scene.every_unit()[0].observations

    def test_beneath_the_units_temporary_directories_counts_as_well(self, scene: _Pass) -> None:
        mark = Path(scene.environ['TMPDIR']) / 'mark'
        absent = replace(scene.observed(ObservationKind.ABSENT, 'mark'), path=str(mark))
        scene.start([scene.unit('tests::three', OTHER, extra=(absent,))], [scene.build(OTHER)], classes=RUST_ON)
        scene.begun()
        write(mark, 'made')

        scene.open({PROGRAM: IDENTITY})

        assert self._diverged(scene) == [(DivergenceKind.SHARED_PATH, unit) for unit in _units(OTHER)]

    def test_is_all_that_open_asks_again(self, scene: _Pass) -> None:
        listed = write(scene.root / 'target/debug/deps/one.d', '').parent
        listing = scene.observed(ObservationKind.DIRECTORY, str(listed.relative_to(scene.root)))
        scene.start([scene.unit('tests::three', OTHER, extra=(listing,))], [scene.build(OTHER)], classes=RUST_ON)
        scene.begun()
        write(listed / 'two.d', '')

        answer = scene.open({PROGRAM: IDENTITY})

        assert answer.left_out == _tests(OTHER)
        assert self._diverged(scene) == []


class TestAPassAfterOneWhoseOpenFailed:
    @pytest.mark.defect('review:15454:c177d1d56eb2')
    def test_has_nothing_to_say_of_the_programs_that_pass_then_built_and_ran(self, scene: _Pass) -> None:
        scene.holding(classes=RUST_ON)
        scene.pass_of(PROGRAM)
        assert scene.begun().answer.left_out == _tests(PROGRAM)
        with pytest.raises(docs.DocumentError, match='tests'):
            scene.open({PROGRAM: IDENTITY}, tests='no list')
        write(scene.root / 'target/debug/deps/libfoo.so', 'built')
        for unit in _units(PROGRAM):
            scene.entered(unit)
        scene.pass_of(OTHER)
        scene.begun()

        answer = scene.open({OTHER: IDENTITY})

        assert answer == docs.BuildAnswer((OTHER,), (), ())
        assert scene.saved().divergences == ()
        report = scene.report()
        assert (report.left_out, report.void) == ((), False)

    @pytest.mark.defect('review:15454:c618f35548d2')
    @pytest.mark.parametrize('faulted', [1, 2], ids=['one-of-them', 'them-all'])
    def test_has_nothing_to_say_of_their_units_that_fell_back_either(self, scene: _Pass, faulted: int) -> None:
        scene.holding(classes=RUST_ON)
        scene.pass_of(PROGRAM)
        scene.begun()
        with pytest.raises(docs.DocumentError, match='tests'):
            scene.open({PROGRAM: IDENTITY}, tests='no list')
        write(scene.root / 'target/debug/deps/libfoo.so', 'built')
        units = _units(PROGRAM)
        for unit in units[:faulted]:
            scene.fell_back(unit)
        for unit in units[faulted:]:
            scene.entered(unit)
        scene.pass_of(OTHER)
        scene.begun()

        answer = scene.open({OTHER: IDENTITY})

        assert answer == docs.BuildAnswer((OTHER,), (), ())
        assert scene.saved().divergences == ()


class TestABuildWhoseRecordingHeld:
    @pytest.mark.parametrize('given', [{}, {'classes': RUST_ON, 'warm_base': True}, {'classes': RUST_ON}],
                             ids=['log', 'warm-base', 'built-anyway'])
    def test_that_came_out_as_recorded_is_checked(self, scene: _Pass, given: dict[str, Any]) -> None:
        scene.holding(**given)
        scene.begun()

        scene.open(_BUILT)

        saved = scene.saved()
        assert (saved.checked_builds, saved.divergences) == ((PROGRAM, OTHER), ())

    def test_lists_its_tests_in_no_order(self, scene: _Pass) -> None:
        scene.holding()
        scene.begun()

        scene.open({PROGRAM: IDENTITY}, tests=list(PROGRAMS[PROGRAM][0])[::-1])

        saved = scene.saved()
        assert (saved.checked_builds, saved.divergences) == ((PROGRAM,), ())

    @pytest.mark.parametrize(('identity', 'tests'), [
        ('identity-2', PROGRAMS[PROGRAM][0]), (IDENTITY, ('tests::one',)), (IDENTITY, (*PROGRAMS[PROGRAM][0], 'tests::new')),
    ], ids=['other-content', 'a-test-gone', 'a-test-more'])
    def test_that_came_out_otherwise_is_a_wrong_build_of_the_program(
        self, scene: _Pass, identity: str, tests: Collection[str],
    ) -> None:
        scene.holding()
        scene.begun()

        scene.open({PROGRAM: identity}, tests=list(tests))

        saved, held = scene.saved(), scene.build()
        assert saved.checked_builds == (PROGRAM,)
        assert saved.divergences == (docs.Divergence(
            DivergenceKind.WRONG_BUILD, PROGRAM, TestUnitClass.RUST, held.inputs, held.inputs,
            outcomes=docs.OutcomesDiffer(held.outcome, docs.BuildOutcome(identity, frozenset(tests))),
        ),)

    def test_is_compared_although_the_build_changed_an_input_of_its_own(self, scene: _Pass) -> None:
        scene.holding()
        held = scene.build()
        scene.begun()
        write(scene.root / 'data/generated.json', '{}\n')

        scene.open({PROGRAM: 'identity-2'})

        [wrong] = scene.saved().divergences
        assert (wrong.recorded_observations, wrong.run_observations) == (held.inputs, scene.build().inputs)
        assert wrong.recorded_observations != wrong.run_observations

    def test_is_wrong_if_any_recording_that_held_says_otherwise(self, scene: _Pass) -> None:
        other = scene.build(identity='identity-2', built_at=NOW - timedelta(days=1))
        scene.start([], [scene.build(), other])
        scene.begun()

        scene.open({PROGRAM: IDENTITY})

        [wrong] = scene.saved().divergences
        assert wrong.outcomes == docs.OutcomesDiffer(other.outcome, scene.build().outcome)

    def test_has_nothing_it_observed_when_its_inputs_are_not_given(self, scene: _Pass) -> None:
        scene.holding()
        scene.begun()
        entry = {'program': PROGRAM, 'selection': 'sel-1', 'facts': dict(FACTS), 'path': 'target/debug/deps/built-0',
                 'tests': list(PROGRAMS[PROGRAM][0])}

        scene.open_document({'programs': [entry]}, {'target/debug/deps/built-0': 'identity-2'})

        [wrong] = scene.saved().divergences
        assert (wrong.kind, wrong.run_observations) == (DivergenceKind.WRONG_BUILD, None)


class TestPassesBegunBeforeAnyIsOpened:
    @staticmethod
    def _begin_both(scene: _Pass) -> None:
        for program in PROGRAMS:
            scene.pass_of(program)
            scene.begun()

    def test_each_compare_their_builds_with_what_their_own_begin_found(self, scene: _Pass) -> None:
        scene.holding()
        self._begin_both(scene)

        scene.open({PROGRAM: IDENTITY})
        first = scene.saved()
        scene.open({OTHER: 'identity-2'})
        second = scene.saved()

        assert (first.checked_builds, first.divergences) == ((PROGRAM,), ())
        assert second.checked_builds == (OTHER,)
        assert [(found.kind, found.subject) for found in second.divergences] == [(DivergenceKind.WRONG_BUILD, OTHER)]
        report = scene.report()
        assert report.checked_builds == (PROGRAM, OTHER)
        assert report.held_programs == {PROGRAM}

    def test_compare_a_program_begin_left_out_that_was_built_anyway(self, scene: _Pass) -> None:
        scene.holding(classes=RUST_ON)
        self._begin_both(scene)
        scene.open({PROGRAM: IDENTITY})

        answer = scene.open({OTHER: 'identity-2'})

        assert answer == docs.BuildAnswer((OTHER,), (), ())
        report = scene.report()
        assert report.left_out == ()
        assert [(found.kind, found.subject) for found in report.divergences] == [(DivergenceKind.WRONG_BUILD, OTHER)]


class TestABuildThatIsNotCompared:
    def test_is_one_open_is_told_of_under_another_selection(self, scene: _Pass) -> None:
        scene.holding()
        scene.begun()

        scene.open({PROGRAM: 'identity-2'}, selection='sel-2')

        assert (scene.saved().checked_builds, scene.saved().divergences) == ((), ())

    def test_is_one_that_left_no_program_that_can_be_read(self, scene: _Pass) -> None:
        scene.holding()
        scene.begun()

        scene.open({PROGRAM: None, OTHER: IDENTITY})

        assert (scene.saved().checked_builds, scene.saved().divergences) == ((OTHER,), ())

    def test_is_one_whose_inputs_had_changed(self, scene: _Pass) -> None:
        scene.holding()
        write(scene.root / 'src/lib.rs', 'pub fn one() -> u32 { 2 }\n')
        scene.begun()

        scene.open({PROGRAM: 'identity-2', OTHER: IDENTITY})

        assert (scene.saved().checked_builds, scene.saved().divergences) == ((OTHER,), ())

    def test_is_any_when_begin_was_not_asked(self, scene: _Pass) -> None:
        scene.holding()

        scene.open({PROGRAM: 'identity-2'})

        assert (scene.saved().checked_builds, scene.saved().divergences) == ((), ())


class TestTheReport:
    """What the session's report says once begin, the build and open are done."""

    @staticmethod
    def _replays(report: docs.SessionReport) -> dict[str, docs.Citation | None]:
        return {unit.test_unit: unit.cites for unit in report.units if unit.decision is docs.TestUnitDecision.REPLAY}

    @staticmethod
    def _diverged(report: docs.SessionReport) -> list[tuple[DivergenceKind, str]]:
        return [(found.kind, found.subject) for found in report.divergences]

    def test_names_each_program_left_out_with_its_build_and_its_units_as_replays_citing_their_recordings(
        self, scene: _Pass,
    ) -> None:
        scene.holding(classes=RUST_ON)
        scene.begun()
        scene.open({OTHER: IDENTITY})

        report = scene.report()

        assert report.complete and not report.void
        assert report.left_out == (docs.LeftOutProgram(PROGRAM, PROGRAMS[PROGRAM][0], docs.BuildCitation(1, 7)),)
        assert [entry.program for entry in report.built] == [OTHER]
        assert self._replays(report) == {unit: docs.Citation(at, 7) for at, unit in enumerate(_units(PROGRAM), 1)}
        assert all(unit.ended is docs.TestUnitEnding.REPLAYED for unit in report.units)
        assert report.saved_cpu_seconds == sum(run.cpu_seconds for run in scene.every_unit()[:2])

    def test_in_log_names_none(self, scene: _Pass) -> None:
        scene.holding()
        scene.begun()
        scene.open(_BUILT)

        report = scene.report()

        assert (report.left_out, report.units) == ((), ())

    def test_carries_the_builds_open_compared_and_the_wrong_ones_among_them(self, scene: _Pass) -> None:
        scene.holding()
        scene.begun()
        scene.open({PROGRAM: 'identity-2', OTHER: IDENTITY})

        report = scene.report()

        assert report.checked_builds == (PROGRAM, OTHER)
        assert self._diverged(report) == [(DivergenceKind.WRONG_BUILD, PROGRAM)]
        assert report.held_programs == {OTHER}
        assert not report.void

    def test_is_void_for_a_left_out_unit_whose_shared_answer_changed_by_the_end(self, scene: _Pass) -> None:
        listed = write(scene.root / 'target/debug/deps/one.d', '').parent
        listing = scene.observed(ObservationKind.DIRECTORY, str(listed.relative_to(scene.root)))
        scene.start([scene.unit('tests::three', OTHER, extra=(listing,))], [scene.build(OTHER)], classes=RUST_ON)
        scene.begun()
        scene.open({PROGRAM: IDENTITY})
        write(listed / 'two.d', '')

        report = scene.report()

        assert report.void
        assert self._diverged(report) == [(DivergenceKind.SHARED_PATH, unit) for unit in _units(OTHER)]

    @pytest.mark.parametrize('put_back', [True, False])
    def test_is_void_once_for_each_unit_whose_absence_was_gone_at_open(self, scene: _Pass, put_back: bool) -> None:
        scene.holding(classes=RUST_ON)
        scene.begun()
        library = write(scene.root / 'target/debug/deps/libfoo.so', 'built')
        scene.open({OTHER: IDENTITY})
        if put_back:
            library.unlink()

        report = scene.report()

        assert report.void
        assert self._diverged(report) == [(DivergenceKind.SHARED_PATH, unit) for unit in _units(PROGRAM)]

    @pytest.mark.defect('review:15454:c177d1d56eb2')
    @pytest.mark.parametrize(('started', 'left_out'), [(1, [PROGRAM]), (2, [])], ids=['one-of-them', 'them-all'])
    def test_is_not_void_for_a_unit_that_was_started_after_open_found_its_absence_gone(
        self, scene: _Pass, started: int, left_out: list[str],
    ) -> None:
        scene.holding(classes=RUST_ON)
        scene.begun()
        write(scene.root / 'target/debug/deps/libfoo.so', 'built')
        scene.open({OTHER: IDENTITY})
        units = _units(PROGRAM)
        assert [found.subject for found in scene.saved().divergences] == units
        for unit in units[:started]:
            scene.entered(unit)

        report = scene.report()

        assert self._diverged(report) == [(DivergenceKind.SHARED_PATH, unit) for unit in units[started:]]
        assert [entry.program for entry in report.left_out] == left_out
        assert report.void == bool(left_out)

    def test_asks_nothing_of_what_lies_where_a_left_out_program_was_built(self, scene: _Pass) -> None:
        scene.holding(classes=RUST_ON)
        scene.begun()
        scene.open({})
        write(scene.root / OWN_PROGRAM, 'an older build')

        assert not scene.report().void

    def test_names_a_program_begin_left_out_when_no_open_settled_it(self, scene: _Pass) -> None:
        scene.holding(classes=RUST_ON)
        scene.begun()

        report = scene.report()

        assert [entry.program for entry in report.left_out] == [PROGRAM, OTHER]
        assert sorted(self._replays(report)) == sorted(_units(PROGRAM, OTHER))

    def test_names_none_of_them_once_the_project_has_run_them_all(self, scene: _Pass) -> None:
        scene.holding(classes=RUST_ON)
        scene.begun()
        for unit in _units(PROGRAM, OTHER):
            scene.entered(unit)

        report = scene.report()

        assert (report.left_out, self._replays(report)) == ((), {})
        assert {unit.reason for unit in report.units} == {docs.DecisionReason.UNDECIDED}

    @pytest.mark.defect('review:15454:c618f35548d2')
    @pytest.mark.parametrize('faulted', [1, 2], ids=['one-of-them', 'them-all'])
    def test_counts_a_unit_that_fell_back_as_run(self, scene: _Pass, faulted: int) -> None:
        scene.holding(classes=RUST_ON)
        scene.pass_of(PROGRAM)
        scene.begun()
        write(scene.root / 'target/debug/deps/libfoo.so', 'built')
        units = _units(PROGRAM)
        for unit in units[:faulted]:
            scene.fell_back(unit)
        for unit in units[faulted:]:
            scene.entered(unit)

        report = scene.report()

        assert (report.left_out, self._replays(report), report.void) == ((), {}, False)
        assert [unit.test_unit for unit in report.units] == units[faulted:]

    def test_reports_a_unit_that_was_started_as_it_ran_and_the_rest_of_its_program_as_replays(self, scene: _Pass) -> None:
        scene.holding(classes=RUST_ON)
        scene.begun()
        scene.open({OTHER: IDENTITY})
        started, not_started = _units(PROGRAM)
        scene.entered(started)

        report = scene.report()

        assert [entry.program for entry in report.left_out] == [PROGRAM]
        assert [(unit.test_unit, unit.decision) for unit in report.units] == [
            (started, docs.TestUnitDecision.RUN), (not_started, docs.TestUnitDecision.REPLAY),
        ]

    def test_cannot_be_made_without_the_recordings_the_left_out_units_replay(self, scene: _Pass) -> None:
        scene.holding(classes=RUST_ON)
        scene.begun()
        scene.open({})
        scene.recordings_path.unlink()

        with pytest.raises(docs.DocumentError, match='begun'):
            scene.report()
