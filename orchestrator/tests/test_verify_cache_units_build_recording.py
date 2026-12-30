"""The build recording of one built program (A8.3 Builds), read after its build, on a tmp git checkout
whose program is a byte copy of a real ELF."""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
from dataclasses import replace
from pathlib import Path, PurePosixPath
from types import MappingProxyType

import pytest
from _verify_cache_test_units import NOW, session
from df_access_classes import tracked_tree_from_ls_files

from orchestrator.verify_cache.units import build_recording
from orchestrator.verify_cache.units.content_identity import content_identity
from orchestrator.verify_cache.units.documents import (
    BuildInputs,
    BuiltProgram,
    NeverBuildRecorded,
    Owner,
    Policy,
    ProgramEntry,
    RecordedBuild,
    TestUnitClass,
)
from orchestrator.verify_cache.units.observations import (
    REAL_READS,
    Asked,
    Asker,
    Checkout,
    CheckoutRoots,
    Moment,
)
from orchestrator.verify_cache.units.parts import Observation, ObservationKind

pytestmark = pytest.mark.medium

_PROGRAM = 'fixture::units@debug'
_PROGRAM_PATH = 'target/debug/deps/units-0123'


def _git(root: Path, *arguments: str) -> str:
    return subprocess.run(['git', '-C', str(root), *arguments], capture_output=True, text=True, check=True).stdout


def _write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)


@pytest.fixture
def root(tmp_path: Path) -> Path:
    root = tmp_path / 'checkout'
    _write(root / 'src/lib.rs', 'pub fn one() -> u32 { 1 }\n')
    _write(root / 'assets/a/greeting.txt', 'hello\n')
    _git(root.parent, 'init', '-q', str(root))
    _git(root, 'add', 'src/lib.rs')
    _write(root / 'build/generated.rs', '// generated\n')
    program = root / _PROGRAM_PATH
    program.parent.mkdir(parents=True)
    shutil.copyfile(os.path.realpath(sys.executable), program)
    return root


def _checkout(root: Path) -> Checkout:
    return Checkout(
        root=PurePosixPath(root), git_common_dir=PurePosixPath(root / '.git'),
        tree=tracked_tree_from_ls_files(_git(root, 'ls-files', '-s', '-z')),
        object_format='sha1', ignore=(), second_roots=(),
    )


def _entry(inputs: BuildInputs | None = None, program: str = _PROGRAM) -> ProgramEntry:
    if inputs is None:
        inputs = BuildInputs(('src/lib.rs', 'build/generated.rs'), ('assets',), MappingProxyType({'RUSTFLAGS': None}))
    return ProgramEntry(
        program, 'sel-1', MappingProxyType({'packages': 'workspace', 'rustc': '1.92.0'}),
        BuiltProgram(_PROGRAM_PATH, ('tests::one', 'tests::two'), inputs),
    )


def _record(
    root: Path, entry: ProgramEntry | None = None, *, retry: bool = False, policy: Policy | None = None,
    moment: Moment | None = None,
) -> RecordedBuild | None:
    return build_recording.record_build(
        entry if entry is not None else _entry(), moment or Moment(_checkout(root), Asker(object_format='sha1')),
        session(retry=retry), policy if policy is not None else Policy(), NOW, unit_class=TestUnitClass.RUST,
    )


def _answer(kind: ObservationKind, path: Path, root: Path) -> str:
    asked = Asker(object_format='sha1').ask(kind, str(path), CheckoutRoots(PurePosixPath(root), ()))
    assert isinstance(asked, Asked)
    return asked.answer


class TestRecordBuild:
    def test_it_carries_the_identity_tests_inputs_env_and_facts(self, root: Path) -> None:
        recorded = _record(root)

        assert recorded is not None
        assert recorded.program == _PROGRAM
        assert recorded.unit_class is TestUnitClass.RUST
        assert recorded.selection == 'sel-1'
        assert recorded.identity == content_identity(root / _PROGRAM_PATH).digest
        assert recorded.tests == ('tests::one', 'tests::two')
        assert set(recorded.inputs) == {
            Observation(ObservationKind.TRACKED, 'src/lib.rs', _answer(ObservationKind.TRACKED, root / 'src/lib.rs', root)),
            Observation(
                ObservationKind.FILE, 'build/generated.rs',
                _answer(ObservationKind.FILE, root / 'build/generated.rs', root),
            ),
            Observation(ObservationKind.TREE, 'assets', _answer(ObservationKind.TREE, root / 'assets', root)),
        }
        assert dict(recorded.input_env) == {'RUSTFLAGS': None}
        assert dict(recorded.facts) == {'packages': 'workspace', 'rustc': '1.92.0'}
        assert recorded.built_at == NOW

    def test_editing_an_input_file_changes_the_inputs(self, root: Path) -> None:
        before = _record(root)

        _write(root / 'src/lib.rs', 'pub fn one() -> u32 { 2 }\n')

        after = _record(root)
        assert before is not None and after is not None
        assert after.inputs != before.inputs

    def test_adding_a_file_under_an_input_dir_changes_the_inputs(self, root: Path) -> None:
        before = _record(root)

        _write(root / 'assets/a/b/more.txt', 'more\n')

        after = _record(root)
        assert before is not None and after is not None
        assert after.inputs != before.inputs

    def test_a_built_program_without_inputs_gets_none(self, root: Path) -> None:
        entry = ProgramEntry(
            _PROGRAM, 'sel-1', MappingProxyType({'packages': 'workspace'}), BuiltProgram(_PROGRAM_PATH, ('tests::one',), None),
        )

        assert _record(root, entry) is None

    def test_a_program_the_policy_never_build_records_gets_none(self, root: Path) -> None:
        policy = Policy(never_record_build=(NeverBuildRecorded(_PROGRAM, 'build script reads the network', Owner(task=1)),))

        assert _record(root, policy=policy) is None

    def test_any_program_of_a_retry_session_gets_none(self, root: Path) -> None:
        assert _record(root, retry=True) is None

    def test_two_programs_naming_one_input_directory_at_one_moment_list_it_once(self, root: Path) -> None:
        listed: list[str] = []

        def list_entries(path: str) -> list[tuple[str, str]]:
            listed.append(path)
            return REAL_READS.list_entries(path)

        asker = Asker(object_format='sha1', reads=replace(REAL_READS, list_entries=list_entries))
        moment = Moment(_checkout(root), asker)

        first = _record(root, moment=moment)
        second = _record(root, _entry(program='fixture::others@debug'), moment=moment)

        assert first is not None and second is not None
        assert first.inputs == second.inputs
        assert sorted(listed) == [str(root / 'assets'), str(root / 'assets/a')]
