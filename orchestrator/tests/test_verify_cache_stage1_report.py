"""The stage-1 report command: its sections, its exit status, and what it files (A7.4, rows 43 and 48)."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import timedelta
from pathlib import Path

import pytest
from _fake_task_server import FakeTaskServer
from _git_checkouts import main_checkout_with_lane
from _stage1_report_fixtures import (
    STARTED,
    Flags,
    PassSpec,
    observed_pass,
    observed_test,
    path_access,
)
from df_access_classes import Row
from df_observation_file import FunctionId
from shared.project_layout import main_checkout_of

from orchestrator.verify_cache.observation_store import (
    ObservationStore,
    PassRun,
    TestRef,
    observation_dir,
    store_of,
)
from orchestrator.verify_cache.stage1_report import (
    EXIT_COULD_NOT_READ,
    NO_PRODUCER_TEXT,
    ReportInputs,
    run_report,
)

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


def _inputs(layout: Layout, url: str, **changes: object) -> ReportInputs:
    inputs = ReportInputs(
        tree=layout.lane,
        store=layout.store,
        main_checkout=layout.checkout,
        base_url=url,
        file_every_hours=24.0,
        now=NOW,
        home=layout.home,
    )
    return replace(inputs, **changes)  # type: ignore[arg-type]


async def _report(layout: Layout, url: str, capsys: pytest.CaptureFixture[str], **changes: object) -> tuple[int, list[str]]:
    status = await run_report(_inputs(layout, url, **changes))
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
            assert any(NO_PRODUCER_TEXT in line for line in section[1:]), (heading, section)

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
            assert any('no observed pass is usable' in line for line in section)
            assert any('did not complete' in line for line in section)
            assert not any(NO_PRODUCER_TEXT in line for line in section)

    async def test_a_malformed_pass_record_exits_1_names_it_and_files_nothing(
        self, layout: Layout, server_url: str, fake: FakeTaskServer, capsys: pytest.CaptureFixture[str],
    ) -> None:
        run_dir = observed_pass(layout.store, PassSpec(observations={MODULE: (observed_test(T),)}))
        (run_dir / 'pass.json').write_text('{"format": 2}')
        status, lines = await _report(layout, server_url, capsys)
        assert status == EXIT_COULD_NOT_READ == 1
        assert any(str(run_dir / 'pass.json') in line for line in lines)
        assert fake.calls() == ()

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
        assert any(NO_PRODUCER_TEXT in line for line in _section(lines, 'Table 4')[1:])

    async def test_the_failed_unobserved_too_list_follows_table_3_with_each_test_s_module(
        self, layout: Layout, server_url: str, capsys: pytest.CaptureFixture[str],
    ) -> None:
        _measured_pass(layout)
        _, lines = await _report(layout, server_url, capsys)
        table_3 = next(index for index, line in enumerate(lines) if 'Table 3' in line)
        listed = _section(lines, 'Failed unobserved too')
        assert lines.index(listed[0]) > table_3
        assert any(MODULE in line and 'tests/test_x.py:test_t' in line and 'test_t2' not in line for line in listed[1:])

