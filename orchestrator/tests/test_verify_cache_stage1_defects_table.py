"""Table 1 of the stage-1 report: the sites whose tests depend on what they should not (A7.4, row 28)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path, PurePosixPath

import pytest
from _stage1_report_fixtures import (
    PassSpec,
    child,
    child_access,
    child_read,
    connection,
    fixture_phase,
    memo_beside,
    observed_load,
    observed_pass,
    observed_test,
    path_access,
)
from df_access_classes import Connection, Row, UnixSocket
from df_observation_file import (
    COLLECTION,
    ChildAccess,
    FixtureWork,
    FunctionId,
    ModuleOwner,
    ObservedAccess,
    PackageOwner,
    Phase,
    Record,
)

from orchestrator.verify_cache.defect_filing import ChildReadSite, CodeSite, DefectTable
from orchestrator.verify_cache.observation_store import ObservationStore, TestRef
from orchestrator.verify_cache.run_budget import RunBudget
from orchestrator.verify_cache.stage1.defects_table import (
    DefectsTableBuilder,
    DefectsTableRow,
)
from orchestrator.verify_cache.stage1.passes import ReadPasses, read_store
from orchestrator.verify_cache.stage1.sites import site_text

THING_READ = FunctionId('orchestrator/src/orchestrator/x.py', 'Thing.read', 10)
OTHER = FunctionId('orchestrator/src/orchestrator/y.py', 'other', 3)
T = 'tests/test_x.py::test_t'
T2 = 'tests/test_x.py::test_t2'


@pytest.fixture
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    home = tmp_path / 'home'
    home.mkdir()
    monkeypatch.setenv('HOME', str(home))
    return home


@pytest.fixture
def tree(tmp_path: Path) -> Path:
    return tmp_path / 'tree'


@pytest.fixture
def store(tmp_path: Path) -> ObservationStore:
    return ObservationStore(tmp_path / 'store')


def _table(
    store: ObservationStore,
    tree: Path,
    home: Path,
    records: Sequence[Record],
    *,
    module: str = 'orchestrator',
    main_checkout: Path | None = None,
) -> tuple[DefectsTableRow, ...]:
    return _table_of(store, tree, home, {module: records}, main_checkout=main_checkout)


def _table_of(
    store: ObservationStore,
    tree: Path,
    home: Path,
    observations: Mapping[str, Sequence[Record]],
    *,
    main_checkout: Path | None = None,
) -> tuple[DefectsTableRow, ...]:
    observed_pass(store, PassSpec(observations=observations))
    builder = DefectsTableBuilder(tree=tree, home=home, main_checkout=main_checkout or tree)
    read = read_store(store, builder.add, memo=memo_beside(store), budget=RunBudget.unbounded())
    assert isinstance(read, ReadPasses)
    return builder.rows(read.tables_seconds)


def _ref(test: str, module: str = 'orchestrator') -> TestRef:
    return TestRef(module, test)


def _unix_socket(path: str | None) -> ObservedAccess:
    """A connection to the unix socket at *path* (None for an abstract or unnamed one), made at THING_READ."""
    address = UnixSocket(None if path is None else PurePosixPath(path))
    return ObservedAccess(address, THING_READ, Row.OTHER_CONNECTION)


def _ran(program: str, row: Row) -> ChildAccess:
    """A child's exec of *program*, which the trace records as a read of the program's own path."""
    return child_read(program, row, program=None)


def _exec_row(program: str) -> Row:
    """The row the observed pass gives the exec of a test program: the in-tree script is tracked."""
    return Row.TRACKED_FILE if program.startswith('{tree}') else Row.PLATFORM


def _read_in_call(site: FunctionId) -> tuple[Record, ...]:
    """Test T, whose own call of *site* read /srv/data."""
    return (observed_test(T, accesses=(path_access('/srv/data', Row.UNLISTED_OUTSIDE_PATH, site),)),)


def _read_in_load(owner: ModuleOwner | PackageOwner, triggered_in: str = COLLECTION) -> tuple[Record, ...]:
    """Test T, and a load of *owner* triggered in *triggered_in* that read /srv/data."""
    access = path_access('/srv/data', Row.UNLISTED_OUTSIDE_PATH, owner)
    return (observed_test(T), observed_load(owner, triggered_in, accesses=(access,)))


class TestRow28:
    def test_a_read_under_home_is_one_home_only_row_and_a_platform_read_is_none(
        self, store: ObservationStore, tree: Path, home: Path,
    ) -> None:
        records = (
            observed_test(T, seconds=4.0, accesses=(path_access(f'{home}/.netrc', Row.UNLISTED_OUTSIDE_PATH, THING_READ),)),
            observed_test(T2, seconds=2.0, accesses=(path_access('/etc/nsswitch.conf', Row.PLATFORM, OTHER),)),
        )
        [row] = _table(store, tree, home, records)
        assert row.site == CodeSite('orchestrator/src/orchestrator/x.py::Thing.read')
        assert row.tests == frozenset({_ref(T)})
        assert row.seconds == 4.0
        assert row.home_only


class TestSiteRule:
    def test_a_module_owner_load_gives_its_path(self, store: ObservationStore, tree: Path, home: Path) -> None:
        owner = ModuleOwner('orchestrator/src/orchestrator/conf.py', None)
        records = (
            observed_test(T, functions=(FunctionId(owner.path, 'f', 1),)),
            observed_load(owner, accesses=(path_access('/srv/conf', Row.UNLISTED_OUTSIDE_PATH, owner),)),
        )
        [row] = _table(store, tree, home, records)
        assert row.site == CodeSite('orchestrator/src/orchestrator/conf.py')
        assert row.tests == frozenset({_ref(T)})

    @pytest.mark.parametrize(
        ('program', 'path', 'expected'),
        [
            ('/usr/bin/cat', '{home}/.gitconfig', ChildReadSite('cat', '~/.gitconfig')),
            ('{tree}/scripts/run.sh', '{tree}/data/state.json', ChildReadSite('scripts/run.sh', 'data/state.json')),
            ('/usr/bin/git', '/srv/other/x', ChildReadSite('git', '/srv/other/x')),
        ],
        ids=['home', 'tree', 'elsewhere'],
    )
    def test_a_child_read_gives_a_child_read_site(
        self, store: ObservationStore, tree: Path, home: Path, program: str, path: str, expected: ChildReadSite,
    ) -> None:
        filled = {'home': home, 'tree': tree}
        ran = _ran(program.format(**filled), _exec_row(program))
        read = child_read(path.format(**filled), Row.UNLISTED_OUTSIDE_PATH, program.format(**filled))
        records = (observed_test(T, children=(child(THING_READ, accesses=(ran, read)),)),)
        [row] = _table(store, tree, home, records)
        assert row.site == expected

    def test_a_child_connection_gives_the_child_s_own_site(self, store: ObservationStore, tree: Path, home: Path) -> None:
        reach = child_access(Connection('10.0.0.1', 443), Row.OTHER_CONNECTION, '/usr/bin/curl')
        records = (observed_test(T, children=(child(THING_READ, accesses=(reach,)),)),)
        [row] = _table(store, tree, home, records)
        assert row.site == CodeSite('orchestrator/src/orchestrator/x.py::Thing.read')
        assert row.site_text == site_text(THING_READ)
        assert not row.home_only

    def test_a_package_load_is_a_library_row_that_is_not_fileable(
        self, store: ObservationStore, tree: Path, home: Path,
    ) -> None:
        owner = PackageOwner('yaml')
        records = (
            observed_test(T),
            observed_load(owner, T, accesses=(path_access('/srv/yaml.conf', Row.UNLISTED_OUTSIDE_PATH, owner),)),
        )
        [row] = _table(store, tree, home, records)
        assert row.site == owner
        assert row.site_text == site_text(owner)
        assert not row.fileable
        assert row.unfileable_reason is not None
        assert 'library package' in row.unfileable_reason
        assert '§13' in row.unfileable_reason

    def test_a_collection_load_no_test_ran_a_function_of_is_a_row_that_is_not_fileable(
        self, store: ObservationStore, tree: Path, home: Path,
    ) -> None:
        owner = ModuleOwner('orchestrator/src/orchestrator/conf.py', None)
        records = (
            observed_test(T),
            observed_load(owner, accesses=(path_access('/srv/conf', Row.UNLISTED_OUTSIDE_PATH, owner),)),
        )
        [row] = _table(store, tree, home, records)
        assert row.site == CodeSite('orchestrator/src/orchestrator/conf.py')
        assert row.tests == frozenset()
        assert not row.fileable
        assert row.unfileable_reason is not None
        assert 'no test was charged' in row.unfileable_reason

    @pytest.mark.parametrize(
        ('program', 'path', 'program_text'),
        [('/opt/my tool', '/srv/x', 'my tool'), ('/usr/bin/cat', '/srv/x:12', 'cat')],
        ids=['whitespace-in-program', 'line-pin-suffix'],
    )
    def test_a_child_read_f1_cannot_write_is_a_row_that_is_not_fileable(
        self, store: ObservationStore, tree: Path, home: Path, program: str, path: str, program_text: str,
    ) -> None:
        read = child_read(path, Row.UNLISTED_OUTSIDE_PATH, program)
        records = (observed_test(T, children=(child(THING_READ, accesses=(read,)),)),)
        [row] = _table(store, tree, home, records)
        assert not row.fileable
        assert row.unfileable_reason is not None
        assert 'F1 cannot write this child read as a site' in row.unfileable_reason
        assert program_text in row.site_text
        assert path in row.site_text

    @pytest.mark.parametrize(
        ('records', 'path'),
        [
            (_read_in_call(FunctionId('orchestrator/../x.py', 'f', 1)), 'orchestrator/../x.py'),
            (_read_in_call(FunctionId('orchestrator/src/orchestrator/x.py', '', 1)), 'orchestrator/src/orchestrator/x.py'),
            (_read_in_call(FunctionId('orchestrator/src/orchestrator/x.py', 'A::b', 1)), 'orchestrator/src/orchestrator/x.py'),
            (_read_in_load(ModuleOwner('/srv/conf.py', None), T), '/srv/conf.py'),
        ],
        ids=['dot-dot-segment', 'no-member', 'two-separators', 'absolute-module'],
    )
    def test_a_code_site_f1_refuses_is_a_row_that_is_not_fileable(
        self, store: ObservationStore, tree: Path, home: Path, records: tuple[Record, ...], path: str,
    ) -> None:
        [row] = _table(store, tree, home, records)
        assert not row.fileable
        assert row.unfileable_reason is not None
        assert 'F1 cannot write' in row.unfileable_reason
        assert path in row.site_text


class TestProgramAnchor:
    """A child's program is anchored repo-relative only when it is tracked, its file name otherwise (contract §13)."""

    @pytest.mark.parametrize(
        ('program', 'exec_row', 'expected'),
        [
            ('{tree}/.venv/bin/python', Row.TOOLCHAIN, ChildReadSite('python', '/srv/x')),
            ('{tree}/build/tool', Row.UNTRACKED_STATE, ChildReadSite('tool', '/srv/x')),
            ('{tree}/scripts/run.sh', None, ChildReadSite('run.sh', '/srv/x')),
        ],
        ids=['toolchain-in-tree', 'untracked-in-tree', 'exec-not-seen'],
    )
    def test_an_untracked_program_in_the_tree_is_its_file_name(
        self, store: ObservationStore, tree: Path, home: Path, program: str, exec_row: Row | None,
        expected: ChildReadSite,
    ) -> None:
        filled = program.format(tree=tree)
        ran = () if exec_row is None else (_ran(filled, exec_row),)
        read = child_read('/srv/x', Row.UNLISTED_OUTSIDE_PATH, filled)
        records = (observed_test(T, children=(child(THING_READ, accesses=(*ran, read)),)),)
        assert expected in {row.site for row in _table(store, tree, home, records)}

    def test_a_tracked_program_in_the_tree_is_repo_relative(
        self, store: ObservationStore, tree: Path, home: Path,
    ) -> None:
        program = f'{tree}/scripts/run.sh'
        read = child_read('/srv/x', Row.UNLISTED_OUTSIDE_PATH, program)
        records = (observed_test(T, children=(child(THING_READ, accesses=(_ran(program, Row.TRACKED_FILE), read)),)),)
        [row] = _table(store, tree, home, records)
        assert row.site == ChildReadSite('scripts/run.sh', '/srv/x')


class TestTreeUnderHome:
    """The lane's tree is a worktree of the main checkout, and both sit under the user's home on this host."""

    @pytest.fixture
    def main_checkout(self, home: Path) -> Path:
        return home / 'src' / 'repo'

    @pytest.fixture
    def nested_tree(self, main_checkout: Path) -> Path:
        return main_checkout / '.worktrees' / 'lane'

    @pytest.mark.parametrize(
        ('program', 'path', 'expected'),
        [
            ('/usr/bin/cat', '{tree}/data/state.json', ChildReadSite('cat', 'data/state.json')),
            ('{tree}/scripts/run.sh', '{tree}/data/state.json', ChildReadSite('scripts/run.sh', 'data/state.json')),
            ('/usr/bin/cat', '{home}/.gitconfig', ChildReadSite('cat', '~/.gitconfig')),
            ('/usr/bin/git', '{main}/.git/objects/ab/cdef', ChildReadSite('git', '.git/objects/ab/cdef')),
            ('/usr/bin/ls', '{tree}', ChildReadSite('ls', '.')),
            ('/usr/bin/git', '{main}', ChildReadSite('git', '.')),
        ],
        ids=[
            'read-in-tree', 'program-and-read-in-tree', 'read-in-home', 'read-in-main-checkout',
            'read-of-the-tree-root', 'read-of-the-main-checkout-root',
        ],
    )
    def test_a_child_read_inside_the_repository_is_repo_relative(
        self, store: ObservationStore, nested_tree: Path, main_checkout: Path, home: Path,
        program: str, path: str, expected: ChildReadSite,
    ) -> None:
        filled = {'home': home, 'tree': nested_tree, 'main': main_checkout}
        ran = _ran(program.format(**filled), _exec_row(program))
        read = child_read(path.format(**filled), Row.UNLISTED_OUTSIDE_PATH, program.format(**filled))
        records = (observed_test(T, children=(child(THING_READ, accesses=(ran, read)),)),)
        [row] = _table(store, nested_tree, home, records, main_checkout=main_checkout)
        assert row.site == expected

    @pytest.mark.parametrize(
        ('path', 'row_class'),
        [
            ('{tree}/data/state.json', Row.UNTRACKED_STATE),
            ('{main}/.git/objects/ab/cdef', Row.GIT_STORE),
        ],
        ids=['untracked-state', 'git-store'],
    )
    def test_a_read_of_the_repository_is_not_home_only(
        self, store: ObservationStore, nested_tree: Path, main_checkout: Path, home: Path, path: str, row_class: Row,
    ) -> None:
        filled = path.format(tree=nested_tree, main=main_checkout)
        records = (observed_test(T, accesses=(path_access(filled, row_class, THING_READ),)),)
        [row] = _table(store, nested_tree, home, records, main_checkout=main_checkout)
        assert not row.home_only

    def test_a_child_read_inside_the_tree_is_not_home_only(
        self, store: ObservationStore, nested_tree: Path, main_checkout: Path, home: Path,
    ) -> None:
        read = child_read(f'{nested_tree}/data/state.json', Row.UNTRACKED_STATE)
        records = (observed_test(T, children=(child(THING_READ, accesses=(read,)),)),)
        [row] = _table(store, nested_tree, home, records, main_checkout=main_checkout)
        assert not row.home_only

    def test_a_read_of_home_outside_the_repository_stays_home_only(
        self, store: ObservationStore, nested_tree: Path, main_checkout: Path, home: Path,
    ) -> None:
        records = (observed_test(T, accesses=(path_access(f'{home}/.netrc', Row.UNLISTED_OUTSIDE_PATH, THING_READ),)),)
        [row] = _table(store, nested_tree, home, records, main_checkout=main_checkout)
        assert row.home_only

    @pytest.mark.parametrize('socket', ['{tree}/run/app.sock', '{main}/run/app.sock'], ids=['in-tree', 'in-main-checkout'])
    def test_a_unix_socket_inside_the_repository_is_not_home_only(
        self, store: ObservationStore, nested_tree: Path, main_checkout: Path, home: Path, socket: str,
    ) -> None:
        filled = socket.format(tree=nested_tree, main=main_checkout)
        records = (observed_test(T, accesses=(_unix_socket(filled),)),)
        [row] = _table(store, nested_tree, home, records, main_checkout=main_checkout)
        assert not row.home_only


class TestRows:
    def test_two_tests_at_one_site_are_one_row_with_their_seconds_summed(
        self, store: ObservationStore, tree: Path, home: Path,
    ) -> None:
        access = path_access('/srv/data', Row.UNLISTED_OUTSIDE_PATH, THING_READ)
        fixture = {FixtureWork('tests', 'db', 'module', Phase.SETUP): fixture_phase(accesses=(access,))}
        records = (
            observed_test(T, seconds=3.0, accesses=(access,), fixtures=fixture),
            observed_test(T2, seconds=1.5, accesses=(access,)),
        )
        [row] = _table(store, tree, home, records)
        assert row.tests == frozenset({_ref(T), _ref(T2)})
        assert row.seconds == 4.5

    def test_a_site_reached_from_two_modules_is_one_row_with_both_modules_tests_and_seconds(
        self, store: ObservationStore, tree: Path, home: Path,
    ) -> None:
        access = path_access('/srv/data', Row.UNLISTED_OUTSIDE_PATH, THING_READ)
        observations = {
            'orchestrator': (observed_test(T, seconds=3.0, accesses=(access,)),),
            'shared': (observed_test(T, seconds=1.5, accesses=(access,)),),
        }
        [row] = _table_of(store, tree, home, observations)
        assert row.tests == frozenset({_ref(T), _ref(T, 'shared')})
        assert row.seconds == 4.5

    def test_a_row_with_a_defect_access_outside_home_is_not_home_only(
        self, store: ObservationStore, tree: Path, home: Path,
    ) -> None:
        records = (
            observed_test(T, accesses=(path_access(f'{home}/.netrc', Row.UNLISTED_OUTSIDE_PATH, THING_READ),)),
            observed_test(T2, accesses=(path_access('/srv/data', Row.UNLISTED_OUTSIDE_PATH, THING_READ),)),
        )
        [row] = _table(store, tree, home, records)
        assert not row.home_only

    def test_an_other_connection_gives_a_row_at_its_site(self, store: ObservationStore, tree: Path, home: Path) -> None:
        records = (observed_test(T, accesses=(connection('10.0.0.1', 443, Row.OTHER_CONNECTION, THING_READ),)),)
        [row] = _table(store, tree, home, records)
        assert row.site == CodeSite('orchestrator/src/orchestrator/x.py::Thing.read')
        assert not row.home_only

    def test_a_unix_socket_under_home_is_home_only(self, store: ObservationStore, tree: Path, home: Path) -> None:
        records = (observed_test(T, accesses=(_unix_socket(f'{home}/.gnupg/S.gpg-agent'),)),)
        [row] = _table(store, tree, home, records)
        assert row.site == CodeSite('orchestrator/src/orchestrator/x.py::Thing.read')
        assert row.home_only

    def test_an_abstract_unix_socket_is_not_home_only(self, store: ObservationStore, tree: Path, home: Path) -> None:
        records = (observed_test(T, accesses=(_unix_socket(None),)),)
        [row] = _table(store, tree, home, records)
        assert not row.home_only

    def test_rows_are_selected_by_their_class_alone(self, store: ObservationStore, tree: Path, home: Path) -> None:
        sites = {row: FunctionId(f'orchestrator/src/orchestrator/{row.name.lower()}.py', 'f', 1) for row in Row}
        accesses = tuple(path_access(f'/srv/{row.name}', row, site) for row, site in sites.items())
        rows = _table(store, tree, home, (observed_test(T, accesses=accesses),))
        defect_sites = {CodeSite(f'{site.path}::f') for row, site in sites.items() if row.access_class.value == 'defect'}
        assert {row.site for row in rows} == defect_sites
        assert CodeSite(f'{sites[Row.GIT_STORE].path}::f') in defect_sites
        assert CodeSite(f'{sites[Row.UNTRACKED_STATE].path}::f') in defect_sites
        assert CodeSite(f'{sites[Row.SCRATCH].path}::f') not in defect_sites
        assert CodeSite(f'{sites[Row.TOOLCHAIN].path}::f') not in defect_sites

    def test_a_defect_access_with_no_site_makes_no_row(self, store: ObservationStore, tree: Path, home: Path) -> None:
        records = (observed_test(T, accesses=(path_access('/srv/data', Row.UNLISTED_OUTSIDE_PATH, None),)),)
        assert _table(store, tree, home, records) == ()

    def test_rows_come_largest_first(self, store: ObservationStore, tree: Path, home: Path) -> None:
        records = (
            observed_test(T, seconds=1.0, accesses=(path_access('/srv/a', Row.UNLISTED_OUTSIDE_PATH, OTHER),)),
            observed_test(T2, seconds=9.0, accesses=(path_access('/srv/b', Row.UNLISTED_OUTSIDE_PATH, THING_READ),)),
        )
        assert [row.seconds for row in _table(store, tree, home, records)] == [9.0, 1.0]


class TestToDefectRow:
    def test_a_row_becomes_an_f1_row_of_table_1_naming_its_tests_and_accesses(
        self, store: ObservationStore, tree: Path, home: Path,
    ) -> None:
        records = (
            observed_test(T, seconds=2.0, accesses=(path_access('/srv/data', Row.UNLISTED_OUTSIDE_PATH, THING_READ),)),
        )
        [row] = _table(store, tree, home, records)
        filed = row.to_defect_row(hold='waits for the switch')
        assert filed.table is DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT
        assert filed.site == row.site
        assert filed.tests == (f'orchestrator::{T}',)
        assert filed.seconds == 2.0
        assert '/srv/data' in filed.statement
        assert filed.hold == 'waits for the switch'

    def test_an_unheld_row_carries_no_hold(self, store: ObservationStore, tree: Path, home: Path) -> None:
        records = (observed_test(T, accesses=(path_access('/srv/data', Row.UNLISTED_OUTSIDE_PATH, THING_READ),)),)
        [row] = _table(store, tree, home, records)
        assert row.to_defect_row(hold=None).hold is None

    @pytest.mark.parametrize(
        'records',
        [
            _read_in_call(FunctionId('orchestrator/../x.py', 'f', 1)),
            _read_in_load(ModuleOwner('/srv/conf.py', None), T),
            _read_in_load(ModuleOwner('orchestrator/src/orchestrator/conf.py', None)),
            (observed_test(T, children=(child(THING_READ, accesses=(child_read('/srv/x', Row.UNLISTED_OUTSIDE_PATH, '/opt/my tool'),)),)),),
            _read_in_load(PackageOwner('yaml'), T),
        ],
        ids=['refused-code-site', 'refused-module', 'collection-load-no-test-was-charged-with', 'refused-child-read', 'library-package'],
    )
    def test_a_row_that_is_not_fileable_refuses_to_become_an_f1_row(
        self, store: ObservationStore, tree: Path, home: Path, records: tuple[Record, ...],
    ) -> None:
        [row] = _table(store, tree, home, records)
        assert not row.fileable
        with pytest.raises(ValueError, match='not fileable'):
            row.to_defect_row(hold=None)

    def test_the_statement_lists_a_bounded_number_of_accesses(self, store: ObservationStore, tree: Path, home: Path) -> None:
        accesses = tuple(path_access(f'/srv/data/{index}', Row.UNLISTED_OUTSIDE_PATH, THING_READ) for index in range(50))
        [row] = _table(store, tree, home, (observed_test(T, accesses=accesses),))
        statement = row.to_defect_row(hold=None).statement
        assert '/srv/data/0' in statement
        assert '/srv/data/49' not in statement
        assert 'more' in statement

    def test_the_statement_describes_an_abstract_socket_as_such(
        self, store: ObservationStore, tree: Path, home: Path,
    ) -> None:
        [row] = _table(store, tree, home, (observed_test(T, accesses=(_unix_socket(None),)),))
        statement = row.to_defect_row(hold=None).statement
        assert 'abstract' in statement
        assert 'None' not in statement

    def test_the_statement_names_a_named_socket_s_path(self, store: ObservationStore, tree: Path, home: Path) -> None:
        [row] = _table(store, tree, home, (observed_test(T, accesses=(_unix_socket('/run/app.sock'),)),))
        assert 'unix socket /run/app.sock' in row.to_defect_row(hold=None).statement
