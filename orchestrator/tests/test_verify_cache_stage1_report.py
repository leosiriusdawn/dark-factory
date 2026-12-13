"""The stage-1 report command: its sections, its exit status, and what it files (A7.4, rows 43 and 48)."""

from __future__ import annotations

import fcntl
import functools
import gc
import json
import shutil
import subprocess
import weakref
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from _fake_task_server import FakeTaskServer
from _git_checkouts import main_checkout_with_lane
from _stage1_report_fixtures import (
    HEAD,
    STARTED,
    Flags,
    PassSpec,
    child,
    child_read,
    observed_load,
    observed_pass,
    observed_test,
    path_access,
)
from click.testing import CliRunner, Result
from df_access_classes import Row
from df_observation_file import ChildTrace, FunctionId, ModuleOwner, PackageOwner, Record
from shared.finding_area import load_area_map
from shared.project_layout import main_checkout_of
from shared.testing_mcp_stub import StubMcpServer
from shared.testing_sockets import refused_port

from orchestrator.cli import main
from orchestrator.verify_cache import registry, stage1_report
from orchestrator.verify_cache.defect_filing import (
    CodeSite,
    DefectRow,
    DefectTable,
    Filed,
    FilingRun,
    FilingState,
    Instrument,
    RowOutcome,
    file_rows,
    read_run_record,
    row_key,
    run_record_path,
)
from orchestrator.verify_cache.keys import RecordedInputs, UnitKey
from orchestrator.verify_cache.observation_store import (
    ObservationStore,
    PassRun,
    TestRef,
    observation_dir,
    store_of,
)
from orchestrator.verify_cache.observed_pass import NO_LONGER_OBSERVED_AFTER
from orchestrator.verify_cache.registry import Registry, registry_db_path
from orchestrator.verify_cache.stage1.home_switch import HOME_SWITCH_GUARD
from orchestrator.verify_cache.stage1.passes import (
    ModuleObservations,
    NoProducer,
    ReadFailure,
    StoreRead,
    UnknownSeconds,
    read_store,
)
from orchestrator.verify_cache.stage1_report import (
    EXIT_COULD_NOT_READ,
    STATE_TEXT,
    FilingAttempted,
    FilingInterrupted,
    FilingNotAttempted,
    FilingOutcome,
    PassSummary,
    ReadSummary,
    Report,
    ReportInputs,
    ReportRunRecord,
    SectionState,
    Tables,
    report_record_path,
    run_report,
)
from orchestrator.verify_cache.stage1_report_limits import FILING_CAP
from orchestrator.verify_evidence import UnitTier

pytestmark = pytest.mark.medium

NOW = STARTED + timedelta(days=1)
MODULE = 'orchestrator'
THING_READ = FunctionId('orchestrator/src/orchestrator/x.py', 'Thing.read', 10)
OTHER_READ = FunctionId('orchestrator/src/orchestrator/y.py', 'Other.read', 4)
T = 'tests/test_x.py::test_t'
T2 = 'tests/test_x.py::test_t2'
HEADINGS = (
    'Table 1',
    'Table 2',
    'Table 3',
    'Failed unobserved too',
    'Table 4: On the widest key',
)


@dataclass(frozen=True)
class Layout:
    """A main checkout with a lane tree, the lane's observation store, and a home for the report."""

    checkout: Path
    lane: Path
    store: ObservationStore
    home: Path


@pytest.fixture
def layout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Layout:
    checkout, lane = main_checkout_with_lane(tmp_path)
    home = tmp_path / 'home'
    home.mkdir()
    monkeypatch.setenv('HOME', str(home))
    store = store_of(lane)
    assert isinstance(store, ObservationStore)
    return Layout(main_checkout_of(lane), lane, store, home)


@pytest.fixture
def fake() -> FakeTaskServer:
    return FakeTaskServer()


@pytest.fixture
def server_url(fake: FakeTaskServer) -> Iterator[str]:
    with fake.serve() as server:
        yield server.url


def _inputs(layout: Layout, url: str, *, now: datetime = NOW) -> ReportInputs:
    return ReportInputs(
        tree=layout.lane,
        store=layout.store,
        main_checkout=layout.checkout,
        filer=functools.partial(file_rows, url),
        file_every_hours=24.0,
        now=now,
        home=layout.home,
    )


async def _report(
    layout: Layout, url: str, capsys: pytest.CaptureFixture[str], *, now: datetime = NOW,
) -> tuple[int, list[str]]:
    status = await run_report(_inputs(layout, url, now=now))
    return status, capsys.readouterr().out.splitlines()


def _section(lines: list[str], heading: str) -> list[str]:
    """The lines from *heading*'s line up to the next section heading."""
    start = next(index for index, line in enumerate(lines) if heading in line)
    following = [index for index, line in enumerate(lines) if index > start and any(h in line for h in HEADINGS)]
    return lines[start:following[0] if following else len(lines)]


@pytest.mark.asyncio
class TestRow43:
    async def test_an_empty_store_prints_every_section_with_no_producer_and_exits_0(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        for heading in HEADINGS:
            section = _section(lines, heading)
            assert any(STATE_TEXT[SectionState.NO_PRODUCER] in line for line in section[1:]), (heading, section)

    async def test_every_line_is_lane_inert(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _, lines = await _report(layout, server_url, capsys)
        assert lines
        for line in lines:
            assert line.startswith('# ')
            assert '::' not in line

    async def test_a_filing_attempt_still_probes_the_server(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        await _report(layout, server_url, capsys)
        assert fake.calls('find_tasks_by_metadata')
        assert not fake.calls('submit_task')


@pytest.mark.asyncio
class TestStates:
    async def test_passes_none_usable_print_that_with_the_newest_one_s_reasons(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        observed_pass(layout.store, PassSpec(observations={MODULE: (observed_test(T),)}, incomplete=frozenset({MODULE})))
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        for heading in ('Table 1', 'Table 2'):
            section = _section(lines, heading)
            assert any(STATE_TEXT[SectionState.NO_USABLE_PASS] in line for line in section)
            assert any('did not complete' in line for line in section)
            assert not any(STATE_TEXT[SectionState.NO_PRODUCER] in line for line in section)

    async def test_each_measured_section_names_the_passes_it_read(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        newest_head = 'b' * 40
        observed_pass(layout.store, PassSpec(observations={MODULE: (observed_test(T),)}))
        observed_pass(
            layout.store,
            PassSpec(
                started_at=STARTED + timedelta(hours=1), head=newest_head,
                observations={MODULE: (observed_test(T),)}, incomplete=frozenset({MODULE}),
            ),
        )
        _, lines = await _report(layout, server_url, capsys)
        for heading in ('Table 1', 'Table 2'):
            [provenance] = [line for line in _section(lines, heading) if 'observed pass started' in line]
            assert HEAD in provenance and newest_head not in provenance, provenance
        [every] = [line for line in _section(lines, 'Table 3') if 'observed pass' in line]
        assert 'the 2 observed passes' in every and every.index(HEAD) < every.index(newest_head), every
        [newest] = [line for line in _section(lines, 'Failed unobserved too')[1:] if 'observed pass started' in line]
        assert newest_head in newest and HEAD not in newest, newest

    async def test_a_malformed_pass_record_exits_1_names_it_files_nothing_and_records_could_not_read(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        pass_json = _a_malformed_pass(layout)
        status, lines = await _report(layout, server_url, capsys)
        assert status == EXIT_COULD_NOT_READ == 1
        assert any(pass_json in line for line in lines)
        assert fake.calls() == ()
        record = _last_run(layout)
        assert any(pass_json in reason for reason in record['read']['failure'])
        assert record['read']['passes'] == []
        assert record['read']['tables_pass'] is None
        assert set(record['sections']) == {'table_1', 'table_2', 'table_3', 'failed_unobserved_too', 'table_4'}
        for name in ('table_1', 'table_2', 'table_3', 'table_4'):
            assert record['sections'][name] == {'state': 'could_not_read', 'rows': 0, 'tests': 0, 'seconds': 0.0}
        assert record['sections']['failed_unobserved_too'] == {
            'state': 'could_not_read', 'rows': 0, 'tests': 0, 'seconds': None,
        }
        filing = record['filing']
        assert filing['attempted'] is False
        assert filing['why_not'] == 'could not read what the passes wrote'
        assert filing['submitted'] == 0
        assert filing['counts'] == {}

    async def test_an_observation_file_of_another_format_exits_1_names_it_and_files_nothing(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        run_dir = observed_pass(layout.store, PassSpec(observations={MODULE: (observed_test(T),)}))
        [path] = observation_dir(run_dir, PassRun.FIRST, MODULE).iterdir()
        text = path.read_text()
        path.write_text(text.replace('"format": 2', '"format": 1', 1))
        status, lines = await _report(layout, server_url, capsys)
        assert status == EXIT_COULD_NOT_READ
        assert any(str(path) in line for line in lines)
        assert fake.calls() == ()

    async def test_an_older_pass_s_unreadable_flagged_module_prints_its_seconds_unknown_exits_0_and_files(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        flags = Flags(failed_only_observed=frozenset({TestRef(MODULE, T2)}))
        older = observed_pass(layout.store, PassSpec(observations={MODULE: (observed_test(T2),)}, flags=flags))
        [path] = observation_dir(older, PassRun.FIRST, MODULE).iterdir()
        path.write_text(path.read_text().replace('"format": 2', '"format": 1', 1))
        newer = PassSpec(started_at=STARTED + timedelta(hours=1), observations={MODULE: (_read_at('/srv/data', THING_READ, 2.0),)})
        observed_pass(layout.store, newer)
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        assert any('unknown' in line and str(path) in line for line in _section(lines, 'Table 3')), lines
        assert _site_key(THING_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout) in fake.submitted_keys()
        read = _last_run(layout)['read']
        assert read['failure'] is None
        [unknown] = read['unknown_seconds']
        assert unknown['tests'] == [f'{MODULE}: {T2}']
        assert str(path) in unknown['reason']


def _measured_pass(layout: Layout) -> None:
    flagged = TestRef(MODULE, T2)
    records = (
        observed_test(T, seconds=1.0, accesses=(path_access('/srv/small', Row.UNLISTED_OUTSIDE_PATH, OTHER_READ),)),
        observed_test(T2, seconds=9.0, accesses=(path_access('/srv/large', Row.UNLISTED_OUTSIDE_PATH, THING_READ),)),
    )
    flags = Flags(failed_only_observed=frozenset({flagged}), failed_unobserved_too=frozenset({TestRef(MODULE, T)}))
    observed_pass(layout.store, PassSpec(observations={MODULE: records}, flags=flags))
    test_file = layout.lane / MODULE / 'tests' / 'test_x.py'
    test_file.parent.mkdir(parents=True)
    test_file.write_text('')


@pytest.mark.asyncio
class TestRows:
    async def test_each_table_prints_its_rows_largest_first_with_site_tests_and_seconds(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _measured_pass(layout)
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        table_1 = _section(lines, 'Table 1')
        large = next(index for index, line in enumerate(table_1) if 'orchestrator/src/orchestrator/x.py:Thing.read' in line)
        small = next(index for index, line in enumerate(table_1) if 'orchestrator/src/orchestrator/y.py:Other.read' in line)
        assert large < small
        assert '1 test' in table_1[large]
        assert '9.0' in table_1[large]
        table_3 = _section(lines, 'Table 3')
        assert any('orchestrator/tests/test_x.py:test_t2' in line for line in table_3)
        assert any(STATE_TEXT[SectionState.NO_PRODUCER] in line for line in _section(lines, 'Table 4')[1:])

    async def test_the_failed_unobserved_too_list_follows_table_3_with_each_test_s_module(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _measured_pass(layout)
        _, lines = await _report(layout, server_url, capsys)
        table_3 = next(index for index, line in enumerate(lines) if 'Table 3' in line)
        listed = _section(lines, 'Failed unobserved too')
        assert lines.index(listed[0]) > table_3
        assert any(MODULE in line and 'tests/test_x.py:test_t' in line and 'test_t2' not in line for line in listed[1:])


    async def test_the_tables_keep_no_module_once_it_has_been_added_to_them(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        observed_pass(layout.store, PassSpec(observations={
            'alpha': (_read_at('/srv/alpha', OTHER_READ, 1.0),), MODULE: (_read_at('/srv/data', THING_READ, 2.0),),
        }))
        added: list[weakref.ref[object]] = []
        released: list[bool] = []

        def watching_read(store: ObservationStore, each_module: Callable[[ModuleObservations], None]) -> StoreRead:
            def watched(module: ModuleObservations) -> None:
                each_module(module)
                added.append(weakref.ref(module))
                added.extend(weakref.ref(observed) for observed in module.files)

            read = read_store(store, watched)
            gc.collect()
            released.append(all(ref() is None for ref in added))
            return read

        monkeypatch.setattr(stage1_report, 'read_store', watching_read)
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        assert len(added) >= 2
        assert released == [True]
        table_1 = _section(lines, 'Table 1')
        assert all(any(site in line for line in table_1) for site in ('y.py:Other.read', 'x.py:Thing.read')), table_1


# --- filing, holds, the run record and row 48 ---------------------------------------------------


def _git(repo: Path, *args: str) -> str:
    done = subprocess.run(
        ['git', '-c', 'user.email=t@t', '-c', 'user.name=t', *args],
        cwd=repo, check=True, capture_output=True, text=True,
    )
    return done.stdout.strip()


def _heads(layout: Layout) -> tuple[str, str]:
    """The lane's head without the home switch's guard, then a commit adding it."""
    without = _git(layout.lane, 'rev-parse', 'HEAD')
    guard = layout.lane / HOME_SWITCH_GUARD
    guard.parent.mkdir(parents=True)
    guard.write_text('def test_masked():\n    pass\n')
    _git(layout.lane, 'add', HOME_SWITCH_GUARD)
    _git(layout.lane, 'commit', '-m', 'the home switch')
    return without, _git(layout.lane, 'rev-parse', 'HEAD')


def _site_key(anchor: str, table: DefectTable, layout: Layout) -> str:
    row = DefectRow(site=CodeSite(anchor), table=table, tests=('t',), seconds=0.0, statement='s')
    return row_key(row, load_area_map(layout.lane))


def _read_at(path: str, site: FunctionId, seconds: float, test: str = T) -> Record:
    return observed_test(test, seconds=seconds, accesses=(path_access(path, Row.UNLISTED_OUTSIDE_PATH, site),))


def _write_test_file(layout: Layout) -> None:
    test_file = layout.lane / MODULE / 'tests' / 'test_x.py'
    test_file.parent.mkdir(parents=True, exist_ok=True)
    test_file.write_text('')


def _last_run(layout: Layout) -> dict[str, Any]:
    return json.loads(report_record_path(layout.checkout).read_text())


@contextmanager
def _serving_then_breaking(fake: FakeTaskServer, record_dir: Path) -> Iterator[StubMcpServer]:
    """Serve *fake*; once it has served submit_task, *record_dir* is a file, so F1's next record write fails."""

    def handler(name: str, arguments: Mapping[str, Any]) -> Mapping[str, Any]:
        answer = fake.handler(name, arguments)
        if name == 'submit_task':
            if record_dir.is_dir():
                shutil.rmtree(record_dir)
            record_dir.write_text('')
        return answer

    with StubMcpServer(stateful=False, tools=handler) as server:
        yield server


THING_ANCHOR = 'orchestrator/src/orchestrator/x.py::Thing.read'
OTHER_ANCHOR = 'orchestrator/src/orchestrator/y.py::Other.read'
FLAGGED_ANCHOR = 'orchestrator/tests/test_x.py::test_t2'
CONF_ANCHOR = 'orchestrator/src/orchestrator/conf.py'


async def _report_beside_a_filed_row(
    layout: Layout, url: str, capsys: pytest.CaptureFixture[str], unfileable: Record,
) -> list[str]:
    """Report one pass holding an ordinary Table 1 row at THING_ANCHOR and *unfileable*; the exit must be 0."""
    records = (_read_at('/srv/data', THING_READ, 2.0), unfileable)
    observed_pass(layout.store, PassSpec(observations={MODULE: records}))
    status, lines = await _report(layout, url, capsys)
    assert status == 0
    return lines


@pytest.mark.asyncio
class TestFiling:
    async def test_table_1_rows_and_fileable_table_3_rows_are_submitted_and_table_2_files_nothing(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _write_test_file(layout)
        flags = Flags(failed_only_observed=frozenset({TestRef(MODULE, T2)}))
        records = (
            _read_at('/srv/large', THING_READ, 9.0),
            _read_at('/srv/small', OTHER_READ, 1.0, T2),
            observed_test('tests/test_x.py::test_gap', children=(child(OTHER_READ, trace=ChildTrace.NOT_FINAL),)),
        )
        for day in range(NO_LONGER_OBSERVED_AFTER):
            spec = PassSpec(started_at=STARTED + timedelta(hours=day), observations={MODULE: records}, flags=flags)
            observed_pass(layout.store, spec)
        status, _ = await _report(layout, server_url, capsys)
        assert status == 0
        submitted = fake.submitted_keys()
        assert set(submitted) == {
            _site_key(THING_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout),
            _site_key(OTHER_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout),
            _site_key(FLAGGED_ANCHOR, DefectTable.FAILS_ONLY_UNDER_OBSERVATION, layout),
        }
        assert submitted[0] == _site_key(THING_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout)

    async def test_a_flagged_file_node_is_filed_at_its_module_and_the_exit_stays_0(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _write_test_file(layout)
        flags = Flags(failed_only_observed=frozenset({TestRef(MODULE, 'tests/test_x.py')}))
        for day in range(NO_LONGER_OBSERVED_AFTER):
            spec = PassSpec(started_at=STARTED + timedelta(hours=day), observations={MODULE: (observed_test(T),)}, flags=flags)
            observed_pass(layout.store, spec)
        status, _ = await _report(layout, server_url, capsys)
        assert status == 0
        assert fake.submitted_keys() == (
            _site_key('orchestrator/tests/test_x.py', DefectTable.FAILS_ONLY_UNDER_OBSERVATION, layout),
        )
        assert _last_run(layout)['filing']['attempted'] is True

    async def test_a_table_3_row_not_yet_three_passes_running_is_held(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _write_test_file(layout)
        flags = Flags(failed_only_observed=frozenset({TestRef(MODULE, T2)}))
        observed_pass(layout.store, PassSpec(observations={MODULE: (observed_test(T2),)}, flags=flags))
        await _report(layout, server_url, capsys)
        assert fake.submitted_keys() == ()
        assert _last_run(layout)['filing']['counts']['held'] == 1

    async def test_a_home_only_row_waits_for_a_pass_taken_with_the_home_switch_in(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        without, _ = _heads(layout)
        records = (_read_at(f'{layout.home}/.netrc', THING_READ, 2.0), _read_at('/srv/data', OTHER_READ, 1.0))
        observed_pass(layout.store, PassSpec(head=without, observations={MODULE: records}))
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        assert fake.submitted_keys() == (_site_key(OTHER_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout),)
        assert any(HOME_SWITCH_GUARD in line and 'x.py:Thing.read' in line for line in lines)

    async def test_a_home_only_row_is_filed_once_the_pass_holds_the_home_switch(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _, with_guard = _heads(layout)
        records = (_read_at(f'{layout.home}/.netrc', THING_READ, 2.0),)
        observed_pass(layout.store, PassSpec(head=with_guard, observations={MODULE: records}))
        await _report(layout, server_url, capsys)
        assert fake.submitted_keys() == (_site_key(THING_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout),)

    async def test_a_read_of_the_tree_under_home_is_filed_before_the_home_switch(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        without, _ = _heads(layout)
        under_home = replace(layout, home=layout.checkout.parent)
        state = path_access(f'{layout.lane}/data/state.json', Row.UNTRACKED_STATE, THING_READ)
        observed_pass(layout.store, PassSpec(head=without, observations={MODULE: (observed_test(T, accesses=(state,)),)}))
        status, _ = await _report(under_home, server_url, capsys)
        assert status == 0
        assert fake.submitted_keys() == (_site_key(THING_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout),)

    async def test_rows_seen_only_in_an_older_pass_are_never_submitted(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        without, with_guard = _heads(layout)
        old = (_read_at(f'{layout.home}/.netrc', OTHER_READ, 2.0),)
        observed_pass(layout.store, PassSpec(head=without, observations={MODULE: old}))
        new = (_read_at('/srv/data', THING_READ, 1.0),)
        observed_pass(layout.store, PassSpec(started_at=STARTED + timedelta(hours=1), head=with_guard, observations={MODULE: new}))
        await _report(layout, server_url, capsys)
        assert fake.submitted_keys() == (_site_key(THING_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout),)

    async def test_an_unreadable_head_holds_the_home_row_with_why_and_exits_0(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        records = (_read_at(f'{layout.home}/.netrc', THING_READ, 2.0),)
        observed_pass(layout.store, PassSpec(head='f' * 40, observations={MODULE: records}))
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        assert fake.submitted_keys() == ()
        assert any('could not read' in line and 'x.py:Thing.read' in line for line in lines)

    async def test_a_library_package_row_is_printed_and_not_submitted(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        owner = PackageOwner('yaml')
        records = (
            observed_test(T),
            observed_load(owner, T, accesses=(path_access('/srv/yaml.conf', Row.UNLISTED_OUTSIDE_PATH, owner),)),
        )
        observed_pass(layout.store, PassSpec(observations={MODULE: records}))
        _, lines = await _report(layout, server_url, capsys)
        assert fake.submitted_keys() == ()
        assert any('library package yaml' in line for line in lines)

    async def test_a_collection_load_no_test_ran_a_function_of_is_printed_not_filed_beside_a_filed_row(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        owner = ModuleOwner(CONF_ANCHOR, None)
        load = observed_load(owner, accesses=(path_access('/srv/conf', Row.UNLISTED_OUTSIDE_PATH, owner),))
        lines = await _report_beside_a_filed_row(layout, server_url, capsys, load)
        assert any(CONF_ANCHOR in line and 'not filed:' in line and 'no test was charged' in line for line in lines)
        unfiled = _site_key(CONF_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout)
        assert fake.submitted_keys() == (_site_key(THING_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout),)
        assert unfiled not in fake.submitted_keys()
        assert _last_run(layout)['filing']['attempted'] is True

    async def test_a_child_read_f1_cannot_write_is_printed_not_filed_beside_a_filed_row(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        read = child_read('/srv/x', Row.UNLISTED_OUTSIDE_PATH, '/opt/my tool')
        reader = observed_test(T2, children=(child(OTHER_READ, accesses=(read,)),))
        lines = await _report_beside_a_filed_row(layout, server_url, capsys, reader)
        assert any('my tool' in line and 'not filed:' in line and 'F1 cannot write' in line for line in lines)
        assert fake.submitted_keys() == (_site_key(THING_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout),)
        assert _last_run(layout)['filing']['attempted'] is True

    async def test_a_code_site_f1_refuses_is_printed_not_filed_beside_a_filed_row(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        refused = _read_at('/srv/x', FunctionId('orchestrator/../x.py', 'f', 1), 1.0, T2)
        lines = await _report_beside_a_filed_row(layout, server_url, capsys, refused)
        assert any('..' in line and 'not filed:' in line and 'F1 cannot write' in line for line in lines)
        assert fake.submitted_keys() == (_site_key(THING_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout),)
        assert _last_run(layout)['filing']['attempted'] is True

    async def test_a_table_3_row_whose_file_the_tree_lacks_is_printed_not_filed_beside_a_filed_row(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        flags = Flags(failed_only_observed=frozenset({TestRef(MODULE, T2)}))
        records = (_read_at('/srv/data', THING_READ, 2.0), observed_test(T2))
        observed_pass(layout.store, PassSpec(observations={MODULE: records}, flags=flags))
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        assert any('test_t2' in line and 'not filed:' in line and 'no test file' in line for line in lines)
        assert fake.submitted_keys() == (_site_key(THING_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout),)
        assert _last_run(layout)['filing']['attempted'] is True

    async def test_rows_f1_refuses_are_printed_and_recorded_as_not_filed_and_the_exit_is_0(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        records = (
            _read_at('/srv/a', FunctionId('orchestrator/src/orchestrator/Conf.py', 'f', 1), 2.0),
            _read_at('/srv/b', FunctionId('orchestrator/src/orchestrator/conf.py', 'f', 1), 1.0, T2),
        )
        observed_pass(layout.store, PassSpec(observations={MODULE: records}))
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        assert any('orchestrator/src/orchestrator/Conf.py:f' in line for line in lines)
        assert any('orchestrator/src/orchestrator/conf.py:f' in line for line in lines)
        assert any(line.startswith('# Filing: not attempted:') and 'mint the finding key' in line for line in lines)
        assert fake.submitted_keys() == ()
        filing = _last_run(layout)['filing']
        assert filing['attempted'] is False
        assert 'mint the finding key' in filing['why_not']

    async def test_at_most_ten_are_submitted_and_a_second_run_in_the_window_submits_none(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        records = tuple(
            _read_at(f'/srv/data/{index}', FunctionId(f'orchestrator/src/orchestrator/m{index:02d}.py', 'f', 1), 1.0 + index,
                     f'tests/test_x.py::test_{index}')
            for index in range(12)
        )
        observed_pass(layout.store, PassSpec(observations={MODULE: records}))
        await _report(layout, server_url, capsys)
        assert len(fake.submitted_keys()) == FILING_CAP == 10
        _, lines = await _report(layout, server_url, capsys, now=NOW + timedelta(hours=1))
        assert len(fake.submitted_keys()) == FILING_CAP
        assert any('not yet filed' in line for line in lines)

    async def test_a_filing_in_progress_is_printed_and_recorded_with_exit_0(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        record = run_record_path(layout.checkout, Instrument.REPORT)
        lock = record.with_name(f'{record.name}.lock')
        lock.parent.mkdir(parents=True)
        with lock.open('ab') as handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        assert any('in progress' in line for line in lines)
        filing = _last_run(layout)['filing']
        assert filing['attempted'] is False
        assert 'in progress' in filing['why_not']

    async def test_an_unreadable_filing_run_record_is_printed_and_recorded_with_exit_0_and_no_call(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        observed_pass(layout.store, PassSpec(observations={MODULE: (_read_at('/srv/data', THING_READ, 2.0),)}))
        record = run_record_path(layout.checkout, Instrument.REPORT)
        record.parent.mkdir(parents=True)
        record.write_text('{not json')
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        assert fake.calls() == ()
        assert any(
            line.startswith('# Filing: not attempted:') and 'unreadable' in line and str(record) in line for line in lines
        )
        filing = _last_run(layout)['filing']
        assert filing['attempted'] is False
        assert 'unreadable' in filing['why_not']
        assert str(record) in filing['why_not']
        assert filing['submitted'] == 0
        assert record.read_text() == '{not json'

    async def test_a_value_error_after_submissions_is_recorded_as_interrupted_not_as_not_attempted(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        observed_pass(layout.store, PassSpec(observations={MODULE: (_read_at('/srv/data', THING_READ, 2.0),)}))

        async def submits_then_fails(
            rows: Sequence[DefectRow], cap: int, since_last_filing_hours: float, run: FilingRun,
        ) -> Filed:
            await file_rows(server_url, rows, cap, since_last_filing_hours, run)
            raise ValueError('an invariant F1 checks after submitting broke')

        status = await run_report(replace(_inputs(layout, server_url), filer=submits_then_fails))
        lines = capsys.readouterr().out.splitlines()
        assert status == 0
        assert fake.submitted_keys() == (_site_key(THING_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout),)
        assert not any(line.startswith('# Filing: not attempted') for line in lines)
        assert any(
            line.startswith('# Filing: interrupted')
            and 'ValueError' in line and 'an invariant F1 checks after submitting broke' in line
            for line in lines
        )
        filing = _last_run(layout)['filing']
        assert filing['attempted'] is True
        assert filing['why_not'] is None
        assert filing['submitted'] is None
        assert 'ValueError' in filing['interrupted']

    async def test_an_f1_record_directory_that_is_a_file_is_recorded_as_not_attempted_and_calls_nothing(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        observed_pass(layout.store, PassSpec(observations={MODULE: (_read_at('/srv/data', THING_READ, 2.0),)}))
        record_dir = run_record_path(layout.checkout, Instrument.REPORT).parent
        record_dir.parent.mkdir(parents=True, exist_ok=True)
        record_dir.write_text('')
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        assert fake.calls() == ()
        assert any(line.startswith('# Filing: not attempted:') for line in lines)
        filing = _last_run(layout)['filing']
        assert filing['attempted'] is False
        assert str(record_dir) in filing['why_not']

    async def test_an_os_error_after_submissions_is_recorded_as_interrupted_not_as_not_attempted(
        self, layout: Layout, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        observed_pass(layout.store, PassSpec(observations={MODULE: (_read_at('/srv/data', THING_READ, 2.0),)}))
        record_dir = run_record_path(layout.checkout, Instrument.REPORT).parent
        with _serving_then_breaking(fake, record_dir) as server:
            status, lines = await _report(layout, server.url, capsys)
        assert status == 0
        assert fake.submitted_keys() == (_site_key(THING_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout),)
        assert not any(line.startswith('# Filing: not attempted') for line in lines)
        assert any(line.startswith('# Filing: interrupted') and str(record_dir) in line for line in lines)
        filing = _last_run(layout)['filing']
        assert filing['attempted'] is True
        assert filing['submitted'] is None
        assert filing['interrupted'].startswith(('FileExistsError', 'NotADirectoryError'))
        assert str(record_dir) in filing['interrupted']

    async def test_an_unreachable_server_is_printed_and_recorded_with_exit_0(
        self, layout: Layout, capsys: pytest.CaptureFixture[str],
    ) -> None:
        with refused_port() as port:
            status, lines = await _report(layout, f'http://127.0.0.1:{port}', capsys)
        assert status == 0
        assert any('did not answer' in line for line in lines)
        filing = _last_run(layout)['filing']
        assert filing['attempted'] is True
        assert filing['server_answered'] is False
        assert filing['lookup_failure']


def _an_empty_store(layout: Layout) -> str:
    """Leave the store empty; the report's body then includes Table 4's heading, its last section heading, which this returns."""
    return HEADINGS[-1]


def _a_malformed_pass(layout: Layout) -> str:
    """Write a pass whose pass.json is of another format; the report's body then names that file, which this returns."""
    run_dir = observed_pass(layout.store, PassSpec(observations={MODULE: (observed_test(T),)}))
    pass_json = run_dir / 'pass.json'
    pass_json.write_text('{"format": 2}')
    return str(pass_json)


_HELD_ROW = DefectRow(
    site=CodeSite(THING_ANCHOR), table=DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, tests=(T,), seconds=2.0, statement='s',
)
_ONE_HELD = Filed(
    outcomes=(RowOutcome(_HELD_ROW, 'key', FilingState.HELD, reason='waits'),),
    server_answered=False,
    lookup_failure='refused',
    submitted=0,
)
_USABLE = PassSummary(Path('/passes/usable'), HEAD, STARTED, True)
_UNUSABLE = PassSummary(Path('/passes/unusable'), HEAD, STARTED, False)
_FAILURE = ('pass.json is malformed',)
_UNKNOWN = UnknownSeconds(frozenset({TestRef(MODULE, T)}), 'its observation file was unreadable')


@pytest.mark.asyncio
class TestRunRecord:
    @pytest.mark.parametrize(
        ('arrange', 'expected'),
        [(_an_empty_store, 0), (_a_malformed_pass, EXIT_COULD_NOT_READ)],
        ids=['read', 'could-not-read'],
    )
    async def test_a_run_record_that_cannot_be_written_is_printed_and_the_exit_is_unchanged(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
        arrange: Callable[[Layout], str], expected: int,
    ) -> None:
        body = arrange(layout)
        blocked = report_record_path(layout.checkout).parent
        blocked.parent.mkdir(parents=True, exist_ok=True)
        blocked.write_text('')
        status, lines = await _report(layout, server_url, capsys)
        assert status == expected
        [warning] = [index for index, line in enumerate(lines) if line.startswith('# the run record was not written:')]
        assert all(line.startswith('# ') and '::' not in line for line in lines)
        assert any(body in line for line in lines[:warning])
        assert blocked.is_file()
        assert not report_record_path(layout.checkout).exists()

    async def test_the_run_record_holds_what_was_read_each_section_and_the_filing(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        unusable = observed_pass(
            layout.store,
            PassSpec(started_at=STARTED + timedelta(hours=1), observations={MODULE: ()}, incomplete=frozenset({MODULE})),
        )
        usable = observed_pass(layout.store, PassSpec(observations={MODULE: (_read_at('/srv/data', THING_READ, 2.0),)}))
        await _report(layout, server_url, capsys)
        record = _last_run(layout)
        assert record['format'] == 2
        assert record['at'] == NOW.isoformat()
        assert record['run_id']
        passes = record['read']['passes']
        assert [entry['directory'] for entry in passes] == [str(usable), str(unusable)]
        assert [entry['usable'] for entry in passes] == [True, False]
        assert passes[0]['head'] == 'a' * 40
        assert passes[0]['started_at'] == STARTED.isoformat()
        assert record['read']['tables_pass'] == str(usable)
        assert record['read']['unknown_seconds'] == []
        table_1 = record['sections']['table_1']
        assert table_1 == {'state': 'measured', 'rows': 1, 'tests': 1, 'seconds': 2.0}
        assert record['sections']['table_4']['state'] == 'no_producer'
        filing = record['filing']
        assert filing['attempted'] is True
        assert filing['server_answered'] is True
        assert filing['lookup_failure'] is None
        assert filing['submitted'] == 1
        assert filing['counts']['filed'] + filing['counts']['awaiting ticket'] == 1
        f1_record = Path(record['filing_run_record'])
        assert f1_record == run_record_path(layout.checkout, Instrument.REPORT)
        assert json.loads(f1_record.read_text())['last_filing_at'] is not None

    async def test_passes_none_usable_record_tables_1_and_2_as_no_usable_pass(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        observed_pass(layout.store, PassSpec(observations={MODULE: (observed_test(T),)}, incomplete=frozenset({MODULE})))
        await _report(layout, server_url, capsys)
        sections = _last_run(layout)['sections']
        assert sections['table_1']['state'] == 'no_usable_pass'
        assert sections['table_2']['state'] == 'no_usable_pass'

    async def test_a_section_s_seconds_count_each_test_once_however_many_sites_it_reaches(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        reads = (
            path_access('/srv/one', Row.UNLISTED_OUTSIDE_PATH, THING_READ),
            path_access('/srv/two', Row.UNLISTED_OUTSIDE_PATH, OTHER_READ),
        )
        observed_pass(layout.store, PassSpec(observations={MODULE: (observed_test(T, seconds=2.0, accesses=reads),)}))
        await _report(layout, server_url, capsys)
        assert _last_run(layout)['sections']['table_1'] == {'state': 'measured', 'rows': 2, 'tests': 1, 'seconds': 2.0}

    @pytest.mark.parametrize(
        ('arrange', 'expected'),
        [
            (_measured_pass, {'state': 'measured', 'rows': 1, 'tests': 1, 'seconds': None}),
            (_an_empty_store, {'state': 'no_producer', 'rows': 0, 'tests': 0, 'seconds': None}),
        ],
        ids=['measured', 'no-producer'],
    )
    async def test_the_failed_unobserved_too_list_records_its_seconds_as_not_measured(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
        arrange: Callable[[Layout], object], expected: dict[str, object],
    ) -> None:
        arrange(layout)
        await _report(layout, server_url, capsys)
        assert _last_run(layout)['sections']['failed_unobserved_too'] == expected

    async def test_the_record_holds_the_read_and_the_filing_as_typed_values(self, layout: Layout) -> None:
        usable = observed_pass(layout.store, PassSpec(observations={MODULE: (observed_test(T),)}))
        unusable = observed_pass(
            layout.store,
            PassSpec(started_at=STARTED + timedelta(hours=1), observations={MODULE: ()}, incomplete=frozenset({MODULE})),
        )
        report = Report(read_store(layout.store, lambda module: None), Tables(), FilingNotAttempted('why'))
        record = ReportRunRecord.of(report, _inputs(layout, 'http://127.0.0.1:1'))
        assert record.filing is report.filing
        assert record.read == ReadSummary(
            passes=(
                PassSummary(usable, HEAD, STARTED, True),
                PassSummary(unusable, HEAD, STARTED + timedelta(hours=1), False),
            ),
            tables_pass=usable,
        )

    async def test_a_read_summary_of_no_producer_or_a_failed_read_holds_no_passes(self) -> None:
        assert ReadSummary.of(NoProducer()) == ReadSummary()
        assert ReadSummary.of(ReadFailure(('r',))) == ReadSummary(failure=('r',))

    @pytest.mark.parametrize(
        ('fields', 'named'),
        [
            ({'passes': (_USABLE,), 'failure': _FAILURE}, '/passes/usable'),
            ({'tables_pass': _USABLE.directory, 'failure': _FAILURE}, '/passes/usable'),
            ({'unknown_seconds': (_UNKNOWN,), 'failure': _FAILURE}, _UNKNOWN.reason),
            ({'passes': (_USABLE,), 'tables_pass': Path('/passes/elsewhere')}, '/passes/elsewhere'),
            ({'passes': (_USABLE, _UNUSABLE), 'tables_pass': _UNUSABLE.directory}, '/passes/unusable'),
        ],
        ids=['failure-with-passes', 'failure-with-tables-pass', 'failure-with-unknown-seconds',
             'tables-pass-not-read', 'tables-pass-unusable'],
    )
    async def test_a_read_summary_no_read_could_give_is_refused_naming_what_does_not_fit(
        self, fields: dict[str, Any], named: str,
    ) -> None:
        with pytest.raises(ValueError) as raised:
            ReadSummary(**fields)
        assert named in str(raised.value)

    async def test_a_read_summary_of_passes_none_usable_names_no_tables_pass(self, layout: Layout) -> None:
        incomplete = observed_pass(
            layout.store, PassSpec(observations={MODULE: (observed_test(T),)}, incomplete=frozenset({MODULE})),
        )
        summary = ReadSummary.of(read_store(layout.store, lambda module: None))
        assert summary.tables_pass is None
        assert summary.to_json() == {
            'passes': [{'directory': str(incomplete), 'head': HEAD, 'started_at': STARTED.isoformat(), 'usable': False}],
            'tables_pass': None,
            'failure': None,
            'unknown_seconds': [],
        }

    @pytest.mark.parametrize(
        ('filing', 'expected'),
        [
            (
                FilingNotAttempted('w'),
                {
                    'attempted': False, 'why_not': 'w', 'interrupted': None, 'server_answered': None,
                    'lookup_failure': None, 'submitted': 0, 'counts': {},
                },
            ),
            (
                FilingInterrupted('w'),
                {
                    'attempted': True, 'why_not': None, 'interrupted': 'w', 'server_answered': None,
                    'lookup_failure': None, 'submitted': None, 'counts': {},
                },
            ),
            (
                FilingAttempted(_ONE_HELD),
                {
                    'attempted': True, 'why_not': None, 'interrupted': None, 'server_answered': False,
                    'lookup_failure': 'refused', 'submitted': 0,
                    'counts': {state.value: int(state is FilingState.HELD) for state in FilingState},
                },
            ),
        ],
        ids=['not-attempted', 'interrupted', 'attempted'],
    )
    async def test_each_filing_outcome_records_every_key_of_the_filing(
        self, filing: FilingOutcome, expected: dict[str, object],
    ) -> None:
        assert filing.to_json() == expected


def _data_files(checkout: Path) -> dict[Path, tuple[int, int]]:
    return {path: (path.stat().st_mtime_ns, path.stat().st_size) for path in (checkout / 'data').rglob('*') if path.is_file()}


@pytest.mark.asyncio
async def test_row_48_the_report_changes_no_registry_entry_and_writes_only_its_run_records(
    layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
) -> None:
    store_registry = Registry(registry_db_path(layout.checkout))
    key = UnitKey.of('module:alpha:test', UnitTier.MODULE, 'spec-1', (('spec', 'spec-1'), ('tree:alpha', 'a' * 40)))
    await store_registry.record_green(key, evidence_event_id=7, run_id='r0', sha='s0')
    recording = registry.TestRecording(
        module='alpha',
        nodeid='alpha/tests/test_alpha.py::test_a',
        inputs=RecordedInputs(
            test_file=('alpha/tests/test_alpha.py', 'f' * 40), conftest_chain=(), reads=('alpha/src/a.py',), import_time=(),
        ),
        interpreter='/usr/bin/python3.13',
        uv_lock_blob='l' * 40,
        sha='s' * 40,
        recorded_at=STARTED,
    )
    await store_registry.replace_module_recordings('alpha', [recording])
    observed_pass(layout.store, PassSpec(observations={MODULE: (_read_at('/srv/data', THING_READ, 2.0),)}))
    summary_before = await store_registry.summary()
    recordings_before = await store_registry.test_recordings('alpha')
    files_before = _data_files(layout.checkout)

    await _report(layout, server_url, capsys)

    assert await store_registry.summary() == summary_before
    assert await store_registry.test_recordings('alpha') == recordings_before
    f1_record = run_record_path(layout.checkout, Instrument.REPORT)
    allowed = {report_record_path(layout.checkout), f1_record, f1_record.with_name(f'{f1_record.name}.lock')}
    files_after = _data_files(layout.checkout)
    changed = {path for path in files_before.keys() | files_after.keys() if files_before.get(path) != files_after.get(path)}
    assert changed <= allowed
    assert report_record_path(layout.checkout) in changed


# --- the CLI ------------------------------------------------------------------------------------


class TestCli:
    @pytest.fixture
    def config_path(self, layout: Layout, server_url: str, monkeypatch: pytest.MonkeyPatch) -> Path:
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(layout.lane))
        path = layout.lane / 'dark-factory-orchestrator.yaml'
        path.write_text(yaml.safe_dump({'project_root': str(layout.lane), 'fused_memory': {'url': server_url}}))
        return path

    def _invoke(self, config_path: Path, *options: str) -> Result:
        return CliRunner().invoke(main, ['verify-cache', 'report', '--config', str(config_path), *options])

    def test_an_empty_store_exits_0_and_says_no_producer_has_written(self, config_path: Path) -> None:
        result = self._invoke(config_path)
        assert result.exit_code == 0, result.output
        assert STATE_TEXT[SectionState.NO_PRODUCER] in result.output

    @pytest.mark.parametrize(('options', 'hours'), [(('--file-every-hours', '6'), 6.0), ((), 24.0)], ids=['6', 'default'])
    def test_the_filing_window_reaches_the_filing_attempt(
        self, layout: Layout, config_path: Path, options: tuple[str, ...], hours: float,
    ) -> None:
        result = self._invoke(config_path, *options)
        assert result.exit_code == 0, result.output
        attempt = read_run_record(layout.checkout, Instrument.REPORT).last_attempt
        assert attempt is not None
        assert attempt.since_last_filing_hours == hours

    def test_a_zero_window_is_refused(self, config_path: Path) -> None:
        result = self._invoke(config_path, '--file-every-hours', '0')
        assert result.exit_code == 2
        assert '--file-every-hours' in result.output

    def test_a_project_root_with_no_main_checkout_exits_1_with_one_lane_inert_line(
        self, tmp_path: Path, server_url: str, fake: FakeTaskServer, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        tree = tmp_path / 'tree'
        tree.mkdir()
        (tree / '.git').write_text('not a pointer\n')
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(tree))
        path = tmp_path / 'config.yaml'
        path.write_text(yaml.safe_dump({'project_root': str(tree), 'fused_memory': {'url': server_url}}))
        result = self._invoke(path)
        assert result.exit_code == EXIT_COULD_NOT_READ, result.output
        assert isinstance(result.exception, SystemExit), result.exception
        lines = result.stdout.splitlines()
        assert lines
        assert all(line.startswith('# ') and '::' not in line for line in lines)
        assert any('could not read what the passes wrote' in line and 'no main checkout for' in line for line in lines)
        assert fake.calls() == ()

    def test_a_malformed_pass_record_exits_1(self, layout: Layout, config_path: Path) -> None:
        _a_malformed_pass(layout)
        assert self._invoke(config_path).exit_code == EXIT_COULD_NOT_READ
