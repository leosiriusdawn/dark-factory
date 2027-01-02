"""What becomes of a program that could be left out of a build (units/leave_out.py;
plans/verify-result-cache-prd-a8-recorded-runs.md A8.4 Before a build, R2, R8, A8.6's *wrong build*):
begin hands on what it found, open settles which programs stay left out and compares the built ones
with their recordings, and the session's report says both. The checkout and its recordings are real."""
from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from _verify_cache_test_units import NOW
from _verify_cache_units_pass import OTHER, PROGRAM, PROGRAMS, RUST_ON, Scene, write

from orchestrator.verify_cache.units import decide, journal, leave_out
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.documents import ClassState, TestUnitClass

pytestmark = pytest.mark.medium


@pytest.fixture
def scene(tmp_path: Path) -> Scene:
    return Scene(tmp_path)


def _begun(scene: Scene) -> tuple[leave_out.BegunPass, ...]:
    """What every begin of the session handed on, as open and the report read it."""
    session = docs.load_session((scene.session_dir / journal.SESSION_FILE).read_bytes())
    records, _ = journal.read_journal(scene.session_dir)
    return leave_out.begun_passes(scene.session_dir, records, decide.session_recordings(session))


def _handed_on(scene: Scene) -> dict[str, leave_out.BegunProgram]:
    """What one begin of the session handed on of each program."""
    scene.begun()
    return {program.program: program for begun in _begun(scene) for program in begun.programs}


class TestWhatBeginHandsOn:
    def test_with_the_class_on_it_is_the_builds_that_held_and_the_recording_each_unit_replays(self, scene: Scene) -> None:
        scene.holding(classes=RUST_ON)

        found = _handed_on(scene)

        assert {name: [held.build_id for held in program.held] for name, program in found.items()} == {PROGRAM: [1], OTHER: [2]}
        assert {name: [cited.run.test_unit for cited in program.replays or ()] for name, program in found.items()} == {
            name: [docs.rust_unit_id(name, test) for test in tests] for name, (tests, _) in PROGRAMS.items()
        }

    def test_it_says_where_the_units_temporary_directories_lie_and_under_which_conf_it_asked(self, scene: Scene) -> None:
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
        self, scene: Scene, given: dict[str, Any], environ: dict[str, str],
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
    def test_a_session_that_compares_nothing_is_handed_nothing(self, scene: Scene, given: dict[str, Any]) -> None:
        scene.holding(**given)

        assert _handed_on(scene) == {}

    def test_a_program_whose_inputs_changed_is_not_handed_on(self, scene: Scene) -> None:
        scene.holding()
        write(scene.root / 'src/lib.rs', 'pub fn one() -> u32 { 2 }\n')

        assert list(_handed_on(scene)) == [OTHER]

    def test_a_program_the_policy_never_build_records_is_built_and_not_handed_on(self, scene: Scene) -> None:
        write(scene.policy, scene.policy.read_text() + (
            f'[[never_record_build]]\nprogram = "{PROGRAM}"\nreason = "its content differs from build to build"\n'
            'owner = {task = 15454}\n'
        ))
        scene.holding(classes=RUST_ON)

        begun = scene.begun()

        assert begun.answer.build == (PROGRAM,)
        assert [program.program for found in _begun(scene) for program in found.programs] == [OTHER]

    def test_of_builds_that_hold_it_is_the_most_recent_of_each_outcome_whatever_the_order_of_its_tests(
        self, scene: Scene,
    ) -> None:
        latest, earlier = scene.build(), NOW - timedelta(days=1)
        scene.start(scene.every_unit(), [
            replace(latest, built_at=earlier, tests=latest.tests[::-1]), latest,
            replace(latest, built_at=earlier, identity='identity-2'),
        ], classes=RUST_ON)

        found = _handed_on(scene)

        assert [held.build_id for held in found[PROGRAM].held] == [2, 3]

    def test_recordings_that_are_gone_are_refused_as_the_document(self, scene: Scene) -> None:
        scene.holding(classes=RUST_ON)
        scene.begun()
        scene.recordings_path.unlink()

        with pytest.raises(docs.DocumentError, match='begun'):
            _begun(scene)
