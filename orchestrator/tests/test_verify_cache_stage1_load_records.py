"""Load records in the stage-1 figures: the tests a DEFECT access made while a module loaded blocks (row 29), and
the module contents whose load records differ between the times they were recorded (task 13330, PRD A7 leaf R2)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

import pytest
from _stage1_figures_fixtures import FixtureRepo
from _stage1_report_fixtures import (
    child,
    child_read,
    header,
    observed_load,
    observed_test,
    path_access,
    write_observations,
)
from df_access_classes import Row
from df_observation_file import (
    FunctionId,
    Header,
    ModuleOwner,
    ObservedAccess,
    PackageOwner,
    Record,
    read_observation_dir,
)

from orchestrator.merge_test_schedule.git_reads import GitCli
from orchestrator.verify_cache.definition_graph import DefinitionGraph, build_graph
from orchestrator.verify_cache.graph_parts import PartStore
from orchestrator.verify_cache.keyed_pairs import LoadOwner, LoadRecordSummary, OwnerKind
from orchestrator.verify_cache.observation_store import PassRun, TestRef, observation_dir
from orchestrator.verify_cache.report_key import KeyObservation
from orchestrator.verify_cache.stage1.key_inputs import NotKeyable, SampledTest
from orchestrator.verify_cache.stage1.load_records import blocked_at_load, differing_load_records
from orchestrator.verify_cache.stage1.passes import ModuleObservations

NOW = datetime(2026, 12, 9, 3, 0, tzinfo=UTC)
MODULE = 'alpha'
HOME_LISTING = '/home/someone'
A_OWNER = ModuleOwner('pkg/a.py', 'oid-a')
YAML_OWNER = PackageOwner('yaml')

_FILES = {
    'pkg/__init__.py': '',
    'pkg/a.py': 'import os\n\nNAMES = os.listdir(os.path.expanduser("~"))\n',
    'pkg/uses_yaml.py': 'import yaml\n',
    'tests/test_b.py': 'import pkg.a\n\n\ndef test_b1():\n    pass\n\n\ndef test_b2():\n    pass\n',
    'tests/test_c.py': 'def test_c():\n    pass\n',
    'tests/test_d.py': 'import pkg.uses_yaml\n\n\ndef test_d():\n    pass\n',
}


def _module(
    root: Path, records_by_worker: Sequence[tuple[Header, Sequence[Record]]], module: str = MODULE,
) -> ModuleObservations:
    run_dir = root / 'pass'
    for worker_header, records in records_by_worker:
        write_observations(run_dir, module, records, worker_header=worker_header)
    return ModuleObservations.of(module, read_observation_dir(observation_dir(run_dir, PassRun.FIRST, module)))


def _sampled(nodeid: str, test_file: str | None = None) -> SampledTest:
    observation = NotKeyable('no file') if test_file is None else KeyObservation(test_file=test_file)
    return SampledTest(TestRef(MODULE, nodeid), 1.0, observation)


SAMPLE = (
    _sampled('tests/test_b.py::test_b1', 'tests/test_b.py'),
    _sampled('tests/test_b.py::test_b2', 'tests/test_b.py'),
    _sampled('tests/test_c.py::test_c', 'tests/test_c.py'),
    _sampled('tests/test_d.py::test_d', 'tests/test_d.py'),
    _sampled('tests/test_e.py::test_e'),
)


@pytest.fixture
def head_graph(tmp_path: Path) -> DefinitionGraph:
    (tmp_path / 'git').mkdir()
    repo = FixtureRepo.create(tmp_path / 'git')
    head = repo.commit_on_main(_FILES, 'seed')
    return build_graph(head, GitCli(repo.checkout), PartStore(tmp_path / 'parts.db'), now=NOW)


def _home_listing(site: ModuleOwner | PackageOwner) -> ObservedAccess:
    return path_access(HOME_LISTING, Row.UNLISTED_OUTSIDE_PATH, site)


@pytest.mark.medium
class TestBlockedAtLoad:
    def test_row_29_a_defect_access_while_a_module_loads_blocks_every_test_whose_imports_reach_it(
        self, tmp_path: Path, head_graph: DefinitionGraph,
    ) -> None:
        load = observed_load(A_OWNER, accesses=(_home_listing(A_OWNER),))
        module = _module(tmp_path, [(header(), [load, observed_test('tests/test_c.py::test_c')])])

        found = blocked_at_load([module], head_graph, SAMPLE)

        owner = LoadOwner(OwnerKind.MODULE, 'pkg/a.py')
        assert found.owners == {owner: (load.accesses[0],)}
        assert found.blocked == {
            TestRef(MODULE, 'tests/test_b.py::test_b1'): frozenset({owner}),
            TestRef(MODULE, 'tests/test_b.py::test_b2'): frozenset({owner}),
        }

    def test_a_childs_defect_access_during_a_load_blocks_too(self, tmp_path: Path, head_graph: DefinitionGraph) -> None:
        load = observed_load(A_OWNER, children=(child(A_OWNER, accesses=(child_read(HOME_LISTING, Row.UNLISTED_OUTSIDE_PATH),)),))
        module = _module(tmp_path, [(header(), [load])])

        found = blocked_at_load([module], head_graph, SAMPLE)

        assert set(found.blocked) == {
            TestRef(MODULE, 'tests/test_b.py::test_b1'), TestRef(MODULE, 'tests/test_b.py::test_b2'),
        }

    def test_a_package_load_blocks_the_tests_reaching_a_file_that_imports_the_package(
        self, tmp_path: Path, head_graph: DefinitionGraph,
    ) -> None:
        load = observed_load(YAML_OWNER, accesses=(_home_listing(YAML_OWNER),))
        module = _module(tmp_path, [(header(), [load])])

        found = blocked_at_load([module], head_graph, SAMPLE)

        assert found.blocked == {
            TestRef(MODULE, 'tests/test_d.py::test_d'): frozenset({LoadOwner(OwnerKind.PACKAGE, 'yaml')}),
        }

    def test_a_load_whose_accesses_are_keyable_or_ignored_blocks_nothing(
        self, tmp_path: Path, head_graph: DefinitionGraph,
    ) -> None:
        load = observed_load(
            A_OWNER,
            accesses=(
                path_access('/work/repo/pkg/data.txt', Row.TRACKED_FILE, A_OWNER),
                path_access('/etc/os-release', Row.PLATFORM, A_OWNER),
            ),
        )
        module = _module(tmp_path, [(header(), [load])])

        found = blocked_at_load([module], head_graph, SAMPLE)

        assert found.owners == {}
        assert found.blocked == {}

    def test_a_load_in_another_modules_session_blocks_none_of_this_modules_tests(
        self, tmp_path: Path, head_graph: DefinitionGraph,
    ) -> None:
        load = observed_load(A_OWNER, accesses=(_home_listing(A_OWNER),))
        other = _module(tmp_path, [(header(), [load])], module='beta')

        assert blocked_at_load([other], head_graph, SAMPLE).blocked == {}


def _fn(path: str, qualname: str) -> FunctionId:
    return FunctionId(path, qualname, 1)


class TestDifferingLoadRecords:
    def test_contents_recorded_more_than_once_are_compared_field_by_field(self, tmp_path: Path) -> None:
        same = ModuleOwner('pkg/same.py', 'oid-same')
        moved = ModuleOwner('pkg/moved.py', 'oid-moved')
        alpha = _module(tmp_path / 'one', [
            (header('gw0'), [
                observed_load(same, worker='gw0', functions=[_fn('pkg/same.py', 'f')]),
                observed_load(moved, worker='gw0', accesses=(path_access('/work/repo/x', Row.TRACKED_FILE, moved),)),
            ]),
            (header('gw1'), [
                observed_load(same, 'tests/test_b.py::test_b1', worker='gw1', functions=[_fn('pkg/same.py', 'f')]),
            ]),
        ])
        beta = _module(tmp_path / 'two', [
            (header('gw0'), [observed_load(moved, worker='gw0', accesses=(path_access('/work/repo/y', Row.TRACKED_FILE, moved),))]),
        ], module='beta')

        found = differing_load_records([alpha, beta])

        assert found == LoadRecordSummary(
            compared=2, differing=1, by_field={'accesses': 1}, without_object_id=0, package_loads=0,
        )

    def test_a_content_recorded_once_is_not_compared(self, tmp_path: Path) -> None:
        alpha = _module(tmp_path, [(header(), [observed_load(A_OWNER)])])

        assert differing_load_records([alpha]) == LoadRecordSummary(0, 0, {}, 0, 0)

    def test_loads_without_an_object_id_and_package_loads_are_counted_apart(self, tmp_path: Path) -> None:
        unkeyed = ModuleOwner('pkg/new.py', None)
        alpha = _module(tmp_path, [
            (header('gw0'), [
                observed_load(unkeyed, worker='gw0', functions=[_fn('pkg/new.py', 'f')]),
                observed_load(YAML_OWNER, worker='gw0'),
            ]),
            (header('gw1'), [
                observed_load(unkeyed, worker='gw1', functions=[_fn('pkg/new.py', 'g')]),
                observed_load(YAML_OWNER, worker='gw1', functions=[_fn('pkg/a.py', 'h')]),
            ]),
        ])

        assert differing_load_records([alpha]) == LoadRecordSummary(
            compared=0, differing=0, by_field={}, without_object_id=2, package_loads=2,
        )
