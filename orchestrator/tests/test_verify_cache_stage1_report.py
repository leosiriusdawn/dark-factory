"""The stage-1 report command: its sections, its exit status, and what it files (A7.4, rows 43 and 48)."""

from __future__ import annotations

import asyncio
import dataclasses
import fcntl
import functools
import gc
import json
import os
import shutil
import weakref
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pytest
import yaml
from _fake_task_server import FakeTaskServer
from _git_checkouts import main_checkout_with_lane
from _scene_git import git
from _stage1_figures_fixtures import (
    ROOT_PYPROJECT,
    FixtureRepo,
    MergeVerifyRow,
    observed_pass_at,
    plain_pass_at,
    write_merge_verifies,
)
from _stage1_report_fixtures import (
    HEAD,
    STARTED,
    Flags,
    PassSpec,
    child,
    child_read,
    commit_home_switch_guard,
    memo_beside,
    observed_load,
    observed_pass,
    observed_test,
    path_access,
    spent_budget,
)
from click.testing import CliRunner, Result
from df_access_classes import Row
from df_observation_file import ChildTrace, FunctionId, ModuleOwner, PackageOwner, Record
from shared.finding_area import load_area_map
from shared.project_layout import main_checkout_of
from shared.project_layout import runs_db as runs_db_of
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
from orchestrator.verify_cache.graph_parts import graph_parts_db_path
from orchestrator.verify_cache.keyed_pairs import keyed_directory, report_directory
from orchestrator.verify_cache.keys import RecordedInputs, UnitKey
from orchestrator.verify_cache.landing_places import landings_path
from orchestrator.verify_cache.observation_store import (
    CpuTimes,
    ObservationStore,
    PassRun,
    TestRef,
    observation_dir,
    store_of,
)
from orchestrator.verify_cache.observed_pass import NO_LONGER_OBSERVED_AFTER
from orchestrator.verify_cache.registry import Registry, registry_db_path
from orchestrator.verify_cache.run_budget import RunBudget
from orchestrator.verify_cache.source_model import RULE_VERSION
from orchestrator.verify_cache.stage1.capstone_anchor import (
    ANCHOR_AFTER_LIVE,
    CONFIG_FILE,
    NoAnchor,
)
from orchestrator.verify_cache.stage1.flagged_seconds import FLAGGED_SECONDS_DIRNAME
from orchestrator.verify_cache.stage1.home_switch import HOME_SWITCH_GUARD
from orchestrator.verify_cache.stage1.keying_run import KeyingLimits, KeyingProgress
from orchestrator.verify_cache.stage1.observing_cost import LOWER_BOUND, OBSERVING_COST_HEADING
from orchestrator.verify_cache.stage1.passes import (
    ModuleObservations,
    NoProducer,
    ReadFailure,
    ReadPasses,
    StoreRead,
    UnknownSeconds,
    read_store,
)
from orchestrator.verify_cache.stage1_figures import (
    BLOCKED_HEADING,
    KEY_HELD_HEADING,
    KEYING_HEADING,
    LANDINGS_HEADING,
    LIMITS,
    LIMITS_HEADING,
    LOAD_RECORDS_HEADING,
    SAME_KEY_HEADING,
    TABLE_4_HEADING,
    FigureInputs,
    KeyVariant,
    SampleKind,
    measure_figures,
)
from orchestrator.verify_cache.stage1_report import (
    AWAITING_PRODUCER_SECTIONS,
    EXIT_COULD_NOT_READ,
    FIGURE_SECTION_NAMES,
    REPORT_SECTION_NAMES,
    FilingAttempted,
    FilingInterrupted,
    FilingKind,
    FilingNotAttempted,
    FilingOutcome,
    FilingSummary,
    KeyingRecord,
    NewestReport,
    PassSummary,
    ReadSummary,
    Report,
    ReportInputs,
    ReportRecordAbsent,
    ReportRecordUnreadable,
    ReportRunRecord,
    Tables,
    read_report_record,
    report_record_path,
    run_report,
)
from orchestrator.verify_cache.stage1_report_limits import (
    FILING_CAP,
    KEY_FILES_PER_MODULE_DEFAULT,
    KEY_UNITS_PER_RUN_DEFAULT,
    LANDINGS_PER_RUN_DEFAULT,
    LANE_BOUND_SHARE,
)
from orchestrator.verify_cache.stage1_states import STATE_TEXT, SectionState, Unproduced
from orchestrator.verify_evidence import UnitTier

pytestmark = [pytest.mark.medium, pytest.mark.usefixtures('loop_clock_held')]

NOW = STARTED + timedelta(days=1)
MODULE = 'orchestrator'
THING_READ = FunctionId('orchestrator/src/orchestrator/x.py', 'Thing.read', 10)
OTHER_READ = FunctionId('orchestrator/src/orchestrator/y.py', 'Other.read', 4)
T = 'tests/test_x.py::test_t'
T2 = 'tests/test_x.py::test_t2'
FIGURE_HEADINGS = (
    KEY_HELD_HEADING,
    SAME_KEY_HEADING,
    BLOCKED_HEADING,
    LOAD_RECORDS_HEADING,
    LANDINGS_HEADING,
    KEYING_HEADING,
)
HEADINGS = (
    'Table 1',
    'Table 2',
    'Table 3',
    'Failed unobserved too',
    TABLE_4_HEADING,
    *FIGURE_HEADINGS,
)
R1_SECTIONS = ('table_1', 'table_2', 'table_3', 'failed_unobserved_too', 'table_4')
FIGURE_SECTIONS = (
    *(f'key_held_{variant}' for variant in KeyVariant),
    *(f'same_key_{variant}_{kind}' for variant in KeyVariant for kind in SampleKind),
    'blocked_at_load',
    'load_records',
    'landings',
)
BY_REASON_SECTIONS = tuple(f'key_held_by_reason_{variant}' for variant in KeyVariant)
R3_SECTIONS = ('observing_cost', *BY_REASON_SECTIONS)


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


def _main_ref(layout: Layout) -> str:
    return git(layout.checkout, 'symbolic-ref', '--short', 'HEAD')


def _inputs(layout: Layout, url: str, *, now: datetime = NOW, budget: RunBudget | None = None) -> ReportInputs:
    return ReportInputs(
        tree=layout.lane,
        store=layout.store,
        main_checkout=layout.checkout,
        filer=functools.partial(file_rows, url),
        file_every_hours=24.0,
        now=now,
        home=layout.home,
        runs_db=runs_db_of(layout.checkout),
        main_ref=_main_ref(layout),
        budget=budget or RunBudget.unbounded(),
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
        assert set(record['sections']) == {*R1_SECTIONS, *FIGURE_SECTIONS, *R3_SECTIONS}
        for name in ('table_1', 'table_2', 'table_3', 'table_4'):
            assert record['sections'][name] == {'state': 'could_not_read', 'rows': 0, 'tests': 0, 'seconds': 0.0, 'not_yet_keyed': None}
        for name in (*FIGURE_SECTIONS, *R3_SECTIONS):
            assert record['sections'][name]['state'] == 'could_not_read', name
        assert record['keying']['state'] == 'could_not_read'
        assert not keyed_directory(layout.checkout).exists()
        assert record['sections']['failed_unobserved_too'] == {
            'state': 'could_not_read', 'rows': 0, 'tests': 0, 'seconds': None, 'not_yet_keyed': None,
        }
        filing = record['filing']
        assert filing['kind'] == 'not attempted'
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

    async def test_a_budget_spent_before_the_tables_pass_is_read_exits_1_says_so_and_files_nothing(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        observed_pass(layout.store, PassSpec(observations={MODULE: (observed_test(T),)}))
        budget = spent_budget()
        status = await run_report(_inputs(layout, server_url, budget=budget))
        lines = capsys.readouterr().out.splitlines()
        assert status == EXIT_COULD_NOT_READ
        ran_out = budget.ran_out('')
        heading = next(index for index, line in enumerate(lines) if STATE_TEXT[SectionState.COULD_NOT_READ] in line)
        assert any(ran_out in line for line in lines[heading + 1:]), lines
        record = _last_run(layout)
        assert any(ran_out in reason for reason in record['read']['failure'])
        assert record['filing']['kind'] == 'not attempted'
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

    async def test_a_flagged_seconds_memo_that_cannot_be_kept_is_named_under_table_3_and_exits_0(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        flags = Flags(failed_only_observed=frozenset({TestRef(MODULE, T2)}))
        observed_pass(layout.store, PassSpec(observations={MODULE: (observed_test(T2),)}, flags=flags))
        newer = PassSpec(started_at=STARTED + timedelta(hours=1), observations={MODULE: (observed_test(T),)})
        observed_pass(layout.store, newer)
        blocked = report_directory(layout.checkout) / FLAGGED_SECONDS_DIRNAME
        blocked.parent.mkdir(parents=True, exist_ok=True)
        blocked.write_text('a regular file where the memo directory belongs\n')
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        table_3 = _section(lines, 'Table 3')
        assert any('flagged-seconds memo not kept' in line and str(blocked) in line for line in table_3), lines


def _write_test_file(layout: Layout) -> None:
    test_file = layout.lane / MODULE / 'tests' / 'test_x.py'
    test_file.parent.mkdir(parents=True, exist_ok=True)
    test_file.write_text('')


def _measured_pass(layout: Layout) -> None:
    flagged = TestRef(MODULE, T2)
    records = (
        observed_test(T, seconds=1.0, accesses=(path_access('/srv/small', Row.UNLISTED_OUTSIDE_PATH, OTHER_READ),)),
        observed_test(T2, seconds=9.0, accesses=(path_access('/srv/large', Row.UNLISTED_OUTSIDE_PATH, THING_READ),)),
    )
    flags = Flags(failed_only_observed=frozenset({flagged}), failed_unobserved_too=frozenset({TestRef(MODULE, T)}))
    observed_pass(layout.store, PassSpec(observations={MODULE: records}, flags=flags))
    _write_test_file(layout)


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
        [table_4_state] = [line for line in _section(lines, TABLE_4_HEADING)[1:] if HEAD in line]
        assert STATE_TEXT[SectionState.INPUT_UNREADABLE] in table_4_state

    async def test_the_failed_unobserved_too_list_follows_table_3_with_each_test_s_module(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _measured_pass(layout)
        _, lines = await _report(layout, server_url, capsys)
        table_3 = next(index for index, line in enumerate(lines) if 'Table 3' in line)
        listed = _section(lines, 'Failed unobserved too')
        assert lines.index(listed[0]) > table_3
        assert any(MODULE in line and 'tests/test_x.py:test_t' in line and 'test_t2' not in line for line in listed[1:])

    async def test_a_child_command_holding_an_undecodable_byte_prints_escaped_and_the_run_completes(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        command = ('git', 'add', '--', os.fsdecode(b'caf\xe9.py'))
        gap = observed_test(T, children=(child(OTHER_READ, trace=ChildTrace.NOT_FINAL, command=command),))
        observed_pass(layout.store, PassSpec(observations={MODULE: (gap,)}))
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        assert len([line for line in _section(lines, 'Table 2') if 'git add -- caf\\udce9.py' in line]) == 1
        for line in lines:
            assert line.startswith('# ')
            assert '::' not in line
        assert _last_run(layout)['sections']['table_2']['rows'] == 1


    async def test_the_tables_keep_no_module_once_it_has_been_added_to_them(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        observed_pass(layout.store, PassSpec(observations={
            'alpha': (_read_at('/srv/alpha', OTHER_READ, 1.0),), MODULE: (_read_at('/srv/data', THING_READ, 2.0),),
        }))
        added: list[weakref.ref[object]] = []
        released: list[bool] = []

        def watching_read(
            store: ObservationStore, each_module: Callable[[ModuleObservations], None], **options: Any,
        ) -> StoreRead:
            def watched(module: ModuleObservations) -> None:
                each_module(module)
                added.append(weakref.ref(module))
                added.extend(weakref.ref(observed) for observed in module.files)

            read = read_store(store, watched, **options)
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


def _heads(layout: Layout) -> tuple[str, str]:
    """The lane's head without the home switch's guard, then a commit adding it."""
    without = git(layout.lane, 'rev-parse', 'HEAD')
    return without, commit_home_switch_guard(layout.lane)


def _site_key(anchor: str, table: DefectTable, layout: Layout) -> str:
    row = DefectRow(site=CodeSite(anchor), table=table, tests=('t',), seconds=0.0, statement='s')
    return row_key(row, load_area_map(layout.lane))


def _read_at(path: str, site: FunctionId, seconds: float, test: str = T) -> Record:
    return observed_test(test, seconds=seconds, accesses=(path_access(path, Row.UNLISTED_OUTSIDE_PATH, site),))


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
        assert _last_run(layout)['filing']['kind'] == 'attempted'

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
        assert _last_run(layout)['filing']['kind'] == 'attempted'

    async def test_a_child_read_f1_cannot_write_is_printed_not_filed_beside_a_filed_row(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        read = child_read('/srv/x', Row.UNLISTED_OUTSIDE_PATH, '/opt/my tool')
        reader = observed_test(T2, children=(child(OTHER_READ, accesses=(read,)),))
        lines = await _report_beside_a_filed_row(layout, server_url, capsys, reader)
        assert any('my tool' in line and 'not filed:' in line and 'F1 cannot write' in line for line in lines)
        assert fake.submitted_keys() == (_site_key(THING_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout),)
        assert _last_run(layout)['filing']['kind'] == 'attempted'

    async def test_a_code_site_f1_refuses_is_printed_not_filed_beside_a_filed_row(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        refused = _read_at('/srv/x', FunctionId('orchestrator/../x.py', 'f', 1), 1.0, T2)
        lines = await _report_beside_a_filed_row(layout, server_url, capsys, refused)
        assert any('..' in line and 'not filed:' in line and 'F1 cannot write' in line for line in lines)
        assert fake.submitted_keys() == (_site_key(THING_ANCHOR, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, layout),)
        assert _last_run(layout)['filing']['kind'] == 'attempted'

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
        assert _last_run(layout)['filing']['kind'] == 'attempted'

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
        assert filing['kind'] == 'not attempted'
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
        assert filing['kind'] == 'not attempted'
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
        assert filing['kind'] == 'not attempted'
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
        assert filing['kind'] == 'interrupted'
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
        assert filing['kind'] == 'not attempted'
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
        assert filing['kind'] == 'interrupted'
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
        assert filing['kind'] == 'attempted'
        assert filing['server_answered'] is False
        assert filing['lookup_failure']


def _an_empty_store(layout: Layout) -> str:
    """Leave the store empty; the report's body then includes Table 4's heading, which this returns."""
    return TABLE_4_HEADING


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
        assert record['format'] == 4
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
        assert table_1 == {'state': 'measured', 'rows': 1, 'tests': 1, 'seconds': 2.0, 'not_yet_keyed': None}
        assert set(record['sections']) == {*R1_SECTIONS, *FIGURE_SECTIONS, *R3_SECTIONS}
        assert record['sections']['table_4']['state'] == 'input_unreadable'
        filing = record['filing']
        assert filing['kind'] == 'attempted'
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
        assert _last_run(layout)['sections']['table_1'] == {'state': 'measured', 'rows': 2, 'tests': 1, 'seconds': 2.0, 'not_yet_keyed': None}

    @pytest.mark.parametrize(
        ('arrange', 'expected'),
        [
            (_measured_pass, {'state': 'measured', 'rows': 1, 'tests': 1, 'seconds': None, 'not_yet_keyed': None}),
            (_an_empty_store, {'state': 'no_producer', 'rows': 0, 'tests': 0, 'seconds': None, 'not_yet_keyed': None}),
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
        inputs = _inputs(layout, 'http://127.0.0.1:1')
        read = read_store(
            layout.store, lambda module: None, memo=memo_beside(layout.store), budget=RunBudget.unbounded(),
        )
        assert isinstance(read, ReadPasses)
        figures = await asyncio.to_thread(
            measure_figures,
            FigureInputs(layout.lane, layout.checkout, inputs.runs_db, inputs.keying, NOW, inputs.main_ref),
            read,
        )
        report = Report(read, Tables(), FilingNotAttempted('why'), figures, Unproduced('a plain pass'), NoAnchor('n'))
        record = ReportRunRecord.of(report, inputs)
        assert record.filing is report.filing
        progress = figures.progress
        assert isinstance(progress, KeyingProgress)
        assert record.keying == KeyingRecord(
            state=SectionState.MEASURED,
            rule_version=RULE_VERSION,
            units_keyed=progress.units_keyed,
            units_remaining=progress.units_remaining,
            landings_remaining=progress.landings_remaining,
            events=SectionState.NO_PRODUCER,
        )
        for field in dataclasses.fields(KeyingRecord):
            with pytest.raises(dataclasses.FrozenInstanceError):
                setattr(record.keying, field.name, None)
        assert record.to_json()['keying'] == {
            'state': 'measured',
            'rule_version': RULE_VERSION,
            'units_keyed': progress.units_keyed,
            'units_remaining': progress.units_remaining,
            'landings_remaining': progress.landings_remaining,
            'events': 'no_producer',
            'failure': None,
        }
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
        summary = ReadSummary.of(read_store(layout.store, lambda module: None, memo=memo_beside(layout.store), budget=RunBudget.unbounded()))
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
                    'kind': 'not attempted', 'why_not': 'w', 'interrupted': None,
                    'server_answered': None, 'lookup_failure': None, 'submitted': 0, 'unticketed': 0, 'counts': {},
                },
            ),
            (
                FilingInterrupted('w'),
                {
                    'kind': 'interrupted', 'why_not': None, 'interrupted': 'w',
                    'server_answered': None, 'lookup_failure': None, 'submitted': None, 'unticketed': None, 'counts': {},
                },
            ),
            (
                FilingAttempted(_ONE_HELD),
                {
                    'kind': 'attempted', 'why_not': None, 'interrupted': None,
                    'server_answered': False, 'lookup_failure': 'refused', 'submitted': 0, 'unticketed': 0,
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
    parts = graph_parts_db_path(layout.checkout)
    allowed = {
        report_record_path(layout.checkout), f1_record, f1_record.with_name(f'{f1_record.name}.lock'),
        landings_path(layout.checkout), parts, parts.with_name(f'{parts.name}-wal'), parts.with_name(f'{parts.name}-shm'),
    }
    files_after = _data_files(layout.checkout)
    changed = {path for path in files_before.keys() | files_after.keys() if files_before.get(path) != files_after.get(path)}
    keyed = {path for path in changed if path.parent == keyed_directory(layout.checkout)}
    assert changed - keyed <= allowed
    assert report_record_path(layout.checkout) in changed
    assert keyed


# --- R2's figures in the report -----------------------------------------------------------------

ALPHA = 'alpha'
NODE_A = 'tests/test_t.py::test_t'
TEST_A = FunctionId('tests/test_t.py', 'test_t', 4)
DYNAMIC_F = FunctionId('pkg/m.py', 'f', 1)
_DYNAMIC_SEED = {
    'pyproject.toml': ROOT_PYPROJECT,
    'pkg/__init__.py': '',
    'pkg/m.py': 'def f(x=None, name="real"):\n    return getattr(x, name)\n',
    'tests/test_t.py': 'from pkg.m import f\n\n\ndef test_t():\n    assert f() is None\n',
}
_STATIC_SEED = {**_DYNAMIC_SEED, 'pkg/m.py': 'def f(x=None, name="real"):\n    return None\n'}


@dataclass(frozen=True)
class KeyedScene:
    """An observed pass at a real head of the fixture repository, one commit landed after it, and a runs.db
    holding that commit's merge verify inside the pass's window."""

    head: str
    landed: str
    runs_db: Path


def _keyed_scene(
    layout: Layout,
    *,
    runs_db: bool = True,
    seed: Mapping[str, str] = _DYNAMIC_SEED,
    landing: Mapping[str, str | None] = MappingProxyType({'docs/l1.txt': 'l1\n'}),
) -> KeyedScene:
    repo = FixtureRepo(layout.checkout, layout.lane)
    head = repo.commit_on_main(seed, 'seed')
    landed = repo.commit_on_main(landing, 'L1')
    spec = PassSpec(observations={ALPHA: (observed_test(NODE_A, seconds=2.0, functions=(TEST_A, DYNAMIC_F)),)})
    observed_pass_at(layout.store, spec, head, STARTED)
    db = runs_db_of(layout.checkout)
    if runs_db:
        db.parent.mkdir(parents=True, exist_ok=True)
        write_merge_verifies(db, [MergeVerifyRow(STARTED + timedelta(hours=1), landed)])
    return KeyedScene(head, landed, db)


def _heading_index(lines: list[str], heading: str) -> int:
    return next(index for index, line in enumerate(lines) if line.startswith(f'# {heading}'))


@pytest.mark.asyncio
class TestFigures:
    async def test_a_keyed_pass_prints_table_4_s_rows_and_every_figure_after_the_tables_then_the_limits(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _keyed_scene(layout)
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        order = [
            _heading_index(lines, heading)
            for heading in ('Table 3', 'Failed unobserved too', TABLE_4_HEADING, *FIGURE_HEADINGS, LIMITS_HEADING)
        ]
        assert order == sorted(order), lines
        table_4 = _section(lines, TABLE_4_HEADING)
        assert any('pkg/m.py f' in line for line in table_4[1:]), table_4
        for variant in KeyVariant:
            held = _section(lines, f'{KEY_HELD_HEADING}, {variant} key')
            assert not any(text in line for line in held[1:] for text in STATE_TEXT.values()), held
        limits = lines[_heading_index(lines, LIMITS_HEADING):]
        assert all(any(sentence in line for line in limits) for sentence in LIMITS)
        assert all(line.startswith('# ') and '::' not in line for line in lines)

    async def test_the_run_record_holds_each_figure_s_state_and_the_keying_block(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _keyed_scene(layout)
        await _report(layout, server_url, capsys)
        record = _last_run(layout)
        assert record['format'] == 4
        sections = record['sections']
        assert set(sections) == {*R1_SECTIONS, *FIGURE_SECTIONS, *R3_SECTIONS}
        assert sections['table_4']['state'] == 'measured'
        assert sections['table_4']['rows'] == 1
        for variant in KeyVariant:
            assert sections[f'key_held_{variant}']['state'] == 'measured'
        assert sections['landings']['state'] == 'measured'
        assert all(sections[name]['state'] in set(SectionState) for name in FIGURE_SECTIONS)
        assert record['keying'] == {
            'state': 'measured',
            'rule_version': RULE_VERSION,
            'units_keyed': 2,
            'units_remaining': 0,
            'landings_remaining': 0,
            'events': 'measured',
            'failure': None,
        }

    async def test_a_partly_keyed_figure_prints_and_records_how_many_merge_verifies_remain(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        scene = _keyed_scene(layout, runs_db=False)
        later = FixtureRepo(layout.checkout, layout.lane).commit_on_main({'docs/l2.txt': 'l2\n'}, 'L2')
        scene.runs_db.parent.mkdir(parents=True, exist_ok=True)
        write_merge_verifies(scene.runs_db, [
            MergeVerifyRow(STARTED + timedelta(hours=1), scene.landed),
            MergeVerifyRow(STARTED + timedelta(hours=2), later),
        ])
        head_and_first_verify = KeyingLimits(2, LANDINGS_PER_RUN_DEFAULT, KEY_FILES_PER_MODULE_DEFAULT)

        await run_report(replace(_inputs(layout, server_url), keying=head_and_first_verify))

        held = _section(capsys.readouterr().out.splitlines(), f'{KEY_HELD_HEADING}, {KeyVariant.NARROW} key')
        assert any(f'{STATE_TEXT[SectionState.NOT_YET_KEYED]}: 1 merge verifies' in line for line in held), held
        sections = _last_run(layout)['sections']
        assert sections[f'key_held_{KeyVariant.NARROW}']['state'] == 'measured'
        assert sections[f'key_held_{KeyVariant.NARROW}']['not_yet_keyed'] == 1
        assert sections['landings']['not_yet_keyed'] == 0
        assert sections['table_1']['not_yet_keyed'] is None

    async def test_a_landing_that_adds_a_fall_back_place_is_listed_and_files_nothing(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        scene = _keyed_scene(layout, seed=_STATIC_SEED, landing={'pkg/m.py': _DYNAMIC_SEED['pkg/m.py']})

        status, lines = await _report(layout, server_url, capsys)

        assert status == 0
        landings = _section(lines, LANDINGS_HEADING)
        assert any(scene.landed in line and '1 added, 0 removed' in line for line in landings), landings
        assert any('added pkg/m.py f' in line and 'sampled s reach it' in line for line in landings), landings
        assert _last_run(layout)['sections']['landings']['rows'] == 1
        assert not fake.calls('submit_task')

    async def test_the_figures_file_nothing(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _keyed_scene(layout)
        await _report(layout, server_url, capsys)
        assert not fake.calls('submit_task')


@pytest.mark.asyncio
class TestFiguresI19:
    async def test_an_unreadable_runs_db_prints_input_unreadable_and_exits_0(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        scene = _keyed_scene(layout, runs_db=False)
        scene.runs_db.parent.mkdir(parents=True, exist_ok=True)
        scene.runs_db.write_bytes(b'this is not a database' * 100)
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        held = _section(lines, f'{KEY_HELD_HEADING}, {KeyVariant.NARROW} key')
        assert any(STATE_TEXT[SectionState.INPUT_UNREADABLE] in line and str(scene.runs_db) in line for line in held)
        record = _last_run(layout)
        assert record['sections'][f'key_held_{KeyVariant.NARROW}']['state'] == 'input_unreadable'
        assert record['keying']['events'] == 'input_unreadable'

    async def test_a_pass_keyed_at_a_commit_git_cannot_read_prints_input_unreadable_and_exits_0(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        observed_pass(layout.store, PassSpec(observations={MODULE: (observed_test(T),)}))
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        table_4 = _section(lines, TABLE_4_HEADING)
        assert any(STATE_TEXT[SectionState.INPUT_UNREADABLE] in line and HEAD in line for line in table_4), table_4
        assert _last_run(layout)['sections']['table_4']['state'] == 'input_unreadable'

    async def test_a_keyed_record_that_cannot_be_written_prints_figures_failed_and_exits_0(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _keyed_scene(layout)
        blocked = keyed_directory(layout.checkout)
        blocked.parent.mkdir(parents=True, exist_ok=True)
        blocked.write_text('')
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        table_4 = _section(lines, TABLE_4_HEADING)
        assert any(STATE_TEXT[SectionState.FIGURES_FAILED] in line for line in table_4[1:]), table_4
        assert not any(STATE_TEXT[SectionState.INPUT_UNREADABLE] in line for line in table_4[1:]), table_4
        assert any('Table 1' in line for line in lines)
        record = _last_run(layout)
        for name in ('table_4', *FIGURE_SECTIONS, *BY_REASON_SECTIONS):
            assert record['sections'][name]['state'] == 'figures_failed', name
        assert record['keying']['state'] == 'figures_failed'
        assert record['keying']['failure']
        assert blocked.is_file()

    async def test_a_malformed_pass_record_keys_nothing(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _keyed_scene(layout)
        _a_malformed_pass(layout)
        status, _ = await _report(layout, server_url, capsys)
        assert status == EXIT_COULD_NOT_READ
        assert not keyed_directory(layout.checkout).exists()
        assert not landings_path(layout.checkout).exists()


# --- the CLI ------------------------------------------------------------------------------------


class TestCli:
    @pytest.fixture
    def config_path(self, layout: Layout, server_url: str, monkeypatch: pytest.MonkeyPatch) -> Path:
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(layout.lane))
        path = layout.lane / 'dark-factory-orchestrator.yaml'
        path.write_text(yaml.safe_dump({
            'project_root': str(layout.lane), 'fused_memory': {'url': server_url}, 'git': {'main_branch': _main_ref(layout)},
        }))
        return path

    def _invoke(self, config_path: Path, *options: str) -> Result:
        return CliRunner().invoke(main, ['verify-cache', 'report', '--config', str(config_path), *options])

    def _reached_inputs(self, config_path: Path, monkeypatch: pytest.MonkeyPatch, *options: str) -> ReportInputs:
        """The ReportInputs the command hands run_report, which is replaced so that nothing runs."""
        reached: list[ReportInputs] = []

        async def capturing(inputs: ReportInputs) -> int:
            reached.append(inputs)
            return 0

        monkeypatch.setattr(stage1_report, 'run_report', capturing)
        result = self._invoke(config_path, *options)
        assert result.exit_code == 0, result.output
        [inputs] = reached
        return inputs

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

    def test_the_units_budget_reaches_the_keying_run(
        self, layout: Layout, config_path: Path,
    ) -> None:
        _keyed_scene(layout)
        result = self._invoke(
            config_path, '--key-units-per-run', '1', '--landings-per-run', '1', '--key-files-per-module', '1',
        )
        assert result.exit_code == 0, result.output
        assert any('units keyed this run: 1; units remaining: 1' in line for line in result.output.splitlines())
        keying = _last_run(layout)['keying']
        assert (keying['units_keyed'], keying['units_remaining']) == (1, 1)

    @pytest.mark.parametrize(
        ('options', 'limits'),
        [
            (
                ('--key-units-per-run', '3', '--landings-per-run', '4', '--key-files-per-module', '5'),
                KeyingLimits(3, 4, 5),
            ),
            ((), KeyingLimits(KEY_UNITS_PER_RUN_DEFAULT, LANDINGS_PER_RUN_DEFAULT, KEY_FILES_PER_MODULE_DEFAULT)),
        ],
        ids=['given', 'default'],
    )
    def test_each_keying_option_reaches_the_report_inputs_or_takes_its_default(
        self, layout: Layout, config_path: Path, monkeypatch: pytest.MonkeyPatch,
        options: tuple[str, ...], limits: KeyingLimits,
    ) -> None:
        inputs = self._reached_inputs(config_path, monkeypatch, *options)
        assert inputs.keying == limits
        assert inputs.runs_db == runs_db_of(layout.checkout)
        assert inputs.main_ref == _main_ref(layout)

    def test_the_run_s_budget_ends_its_share_of_the_lane_s_bound_after_it_starts(
        self, config_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        bound = 4000.0
        config = yaml.safe_load(config_path.read_text())
        config['git']['offline_lane_run_timeout_secs'] = bound
        config_path.write_text(yaml.safe_dump(config))

        inputs = self._reached_inputs(config_path, monkeypatch)

        assert inputs.budget.deadline is not None
        assert inputs.budget.deadline - inputs.now == timedelta(seconds=LANE_BOUND_SHARE * bound)

    @pytest.mark.parametrize('option', ['--key-units-per-run', '--landings-per-run', '--key-files-per-module'])
    def test_a_zero_keying_budget_is_refused(self, config_path: Path, option: str) -> None:
        result = self._invoke(config_path, option, '0')
        assert result.exit_code == 2
        assert option in result.output


# --- R3: the figures from other stores, the capstone anchor, and the record the checks read ---------

LIVE_YAML = (
    'git:\n  offline_lane_commands:\n'
    '    - name: verify-cache-observe\n      command: orchestrator verify-cache observe-run\n'
)
LIVE_AT = datetime(2026, 12, 12, 9, 0, tzinfo=UTC)


def _cost_section(lines: list[str]) -> list[str]:
    start = _heading_index(lines, OBSERVING_COST_HEADING)
    end = next(index for index, line in enumerate(lines) if line.startswith('# Capstone anchor:'))
    assert start < end, lines
    return lines[start:end]


def _anchor_line(lines: list[str]) -> str:
    [line] = [line for line in lines if line.startswith('# Capstone anchor:')]
    return line


@pytest.mark.asyncio
class TestObservingCost:
    async def test_before_any_plain_pass_the_cost_of_observing_reads_no_producer(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        observed_pass(layout.store, PassSpec(observations={MODULE: (observed_test(T),)}))
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        section = _cost_section(lines)
        assert STATE_TEXT[SectionState.NO_PRODUCER] in section[1], section
        assert not any(LOWER_BOUND in line for line in section)
        assert _last_run(layout)['sections']['observing_cost']['state'] == 'no_producer'

    async def test_an_observed_and_a_plain_pass_print_each_module_s_figure_with_its_pairs_and_the_lower_bound(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        observed_pass(
            layout.store, PassSpec(observations={MODULE: (observed_test(T),)}, cpu={MODULE: CpuTimes(3.0, 1.0)}),
        )
        plain_pass_at(layout.store, HEAD, STARTED + timedelta(hours=2), [MODULE], cpu={MODULE: CpuTimes(1.0, 1.0)})
        status, lines = await _report(layout, server_url, capsys)
        assert status == 0
        section = _cost_section(lines)
        assert any('1 pair ' in line for line in section), section
        assert any(f'{MODULE}: 2.00 times' in line for line in section), section
        assert any(LOWER_BOUND in line for line in section), section
        assert _heading_index(lines, KEYING_HEADING) < _heading_index(lines, OBSERVING_COST_HEADING)
        observing = _last_run(layout)['sections']['observing_cost']
        assert observing['state'] == 'measured'
        assert observing['rows'] == 1


@pytest.mark.asyncio
class TestCapstoneAnchorLine:
    async def test_before_observation_goes_live_the_report_says_there_is_no_anchor_yet(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _, lines = await _report(layout, server_url, capsys)
        assert 'no anchor yet' in _anchor_line(lines)

    async def test_live_observation_alone_anchors_21_days_on_with_data_not_taken_with_both_switches(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        FixtureRepo(layout.checkout, layout.lane).commit_on_main_at({CONFIG_FILE: LIVE_YAML}, 'live', LIVE_AT)
        _, lines = await _report(layout, server_url, capsys)
        line = _anchor_line(lines)
        assert str(LIVE_AT.date() + ANCHOR_AFTER_LIVE) in line, line
        assert 'after observation went live' in line
        assert 'not taken with both test-environment switches in' in line

    async def test_the_home_switch_landing_first_anchors_on_its_day_with_both_switches_in(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        repo = FixtureRepo(layout.checkout, layout.lane)
        repo.commit_on_main_at({CONFIG_FILE: LIVE_YAML}, 'live', LIVE_AT)
        repo.commit_on_main_at(
            {HOME_SWITCH_GUARD: 'def test_masked():\n    pass\n'}, 'home switch', LIVE_AT + timedelta(days=3),
        )
        _, lines = await _report(layout, server_url, capsys)
        line = _anchor_line(lines)
        assert str(LIVE_AT.date() + timedelta(days=3)) in line, line
        assert 'home switch' in line
        assert 'its data taken with both test-environment switches in' in line

    async def test_a_store_read_failure_still_exits_1_and_the_new_sections_change_no_exit(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        FixtureRepo(layout.checkout, layout.lane).commit_on_main_at({CONFIG_FILE: LIVE_YAML}, 'live', LIVE_AT)
        plain_pass_at(layout.store, HEAD, STARTED, [MODULE])
        status, _ = await _report(layout, server_url, capsys)
        assert status == 0
        _a_malformed_pass(layout)
        status, _ = await _report(layout, server_url, capsys)
        assert status == EXIT_COULD_NOT_READ

    async def test_an_unreadable_main_ref_prints_why_and_exits_0(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        inputs = replace(_inputs(layout, server_url), main_ref='no-such-ref')
        status = await run_report(inputs)
        line = _anchor_line(capsys.readouterr().out.splitlines())
        assert status == 0
        assert 'could not read main' in line


class TestRecordFormat4:
    @pytest.mark.asyncio
    async def test_the_record_is_format_4_with_every_r3_section_and_the_filing_s_kind_and_unticketed(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        observed_pass(layout.store, PassSpec(observations={MODULE: (_read_at('/srv/data', THING_READ, 2.0),)}))
        await _report(layout, server_url, capsys)
        record = _last_run(layout)
        assert record['format'] == 4
        for name in R3_SECTIONS:
            assert record['sections'][name]['state'] in set(SectionState), name
        assert record['filing']['kind'] == 'attempted'
        assert record['filing']['unticketed'] == 0
        assert 'attempted' not in record['filing']

    def test_the_sections_allowed_to_await_their_producer_are_the_r3_sections(self) -> None:
        assert set(AWAITING_PRODUCER_SECTIONS) == set(R3_SECTIONS)

    def test_the_figure_sections_name_every_figure_section_split_by_run_reason_included(self) -> None:
        assert set(FIGURE_SECTION_NAMES) == {*FIGURE_SECTIONS, *BY_REASON_SECTIONS}

    def test_the_record_s_section_names_are_every_section_each_once(self) -> None:
        assert len(REPORT_SECTION_NAMES) == len(set(REPORT_SECTION_NAMES))
        assert set(REPORT_SECTION_NAMES) == {*R1_SECTIONS, *FIGURE_SECTIONS, *R3_SECTIONS}

    @pytest.mark.parametrize(
        ('filing', 'kind'),
        [
            (FilingNotAttempted('w'), FilingKind.NOT_ATTEMPTED),
            (FilingInterrupted('w'), FilingKind.INTERRUPTED),
            (FilingAttempted(_ONE_HELD), FilingKind.ATTEMPTED),
        ],
        ids=['not-attempted', 'interrupted', 'attempted'],
    )
    def test_each_filing_outcome_names_its_kind(self, filing: FilingOutcome, kind: FilingKind) -> None:
        assert filing.kind is kind


class TestReadReportRecord:
    @pytest.mark.asyncio
    async def test_it_reads_back_the_newest_run_exactly_as_written(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        observed_pass(layout.store, PassSpec(observations={MODULE: (_read_at('/srv/data', THING_READ, 2.0),)}))
        await _report(layout, server_url, capsys, now=NOW)
        later = NOW + timedelta(hours=1)
        await _report(layout, server_url, capsys, now=later)
        written = _last_run(layout)

        newest = read_report_record(layout.checkout)

        assert isinstance(newest, NewestReport), newest
        assert newest.at == later
        assert newest.run_id == written['run_id']
        assert dict(newest.sections) == {
            name: SectionState(section['state']) for name, section in written['sections'].items()
        }
        assert newest.filing == FilingSummary(
            FilingKind(written['filing']['kind']), written['filing']['server_answered'],
            written['filing']['submitted'], written['filing']['unticketed'],
        )

    @pytest.mark.asyncio
    async def test_a_not_attempted_filing_reads_back_with_its_kind(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _a_malformed_pass(layout)
        await _report(layout, server_url, capsys)
        newest = read_report_record(layout.checkout)
        assert isinstance(newest, NewestReport), newest
        assert newest.filing == FilingSummary(FilingKind.NOT_ATTEMPTED, None, 0, 0)
        assert newest.sections['observing_cost'] is SectionState.COULD_NOT_READ

    def test_no_record_reads_as_absent(self, layout: Layout) -> None:
        assert isinstance(read_report_record(layout.checkout), ReportRecordAbsent)

    @pytest.mark.parametrize(
        'body',
        ['not json', '{"format": 3}', '[]', '{"format": 4}'],
        ids=['not-json', 'format-3', 'not-an-object', 'missing-keys'],
    )
    def test_a_record_of_another_shape_reads_as_unreadable_naming_the_file(self, layout: Layout, body: str) -> None:
        path = report_record_path(layout.checkout)
        path.parent.mkdir(parents=True)
        path.write_text(body)
        unreadable = read_report_record(layout.checkout)
        assert isinstance(unreadable, ReportRecordUnreadable), unreadable
        assert unreadable.path == path
        assert str(path) in unreadable.describe()

    @pytest.mark.asyncio
    async def test_a_section_in_a_state_no_writer_uses_reads_as_unreadable(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        await _report(layout, server_url, capsys)
        path = report_record_path(layout.checkout)
        record = json.loads(path.read_text())
        record['sections']['table_1']['state'] = 'perhaps'
        path.write_text(json.dumps(record))
        assert isinstance(read_report_record(layout.checkout), ReportRecordUnreadable)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('edit', ['missing', 'unexpected'])
    async def test_a_record_without_exactly_the_writer_s_sections_reads_as_unreadable_naming_them(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str], edit: str,
    ) -> None:
        await _report(layout, server_url, capsys)
        path = report_record_path(layout.checkout)
        record = json.loads(path.read_text())
        if edit == 'missing':
            name = BY_REASON_SECTIONS[0]
            del record['sections'][name]
        else:
            name = 'table_9'
            record['sections'][name] = record['sections']['table_1']
        path.write_text(json.dumps(record))
        unreadable = read_report_record(layout.checkout)
        assert isinstance(unreadable, ReportRecordUnreadable), unreadable
        assert name in unreadable.reason
