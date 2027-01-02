"""The defect-row filing helper: keys, severities and row checks, then whole attempts over a fake task server."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from _fake_task_server import FakeTaskServer
from shared.finding_area import load_area_map
from shared.finding_key import finding_key
from shared.task_statuses import TERMINAL, TaskStatus
from shared.testing_sockets import refused_port

from orchestrator.verify_cache.defect_filing import (
    ChildReadSite,
    CodeSite,
    DefectRow,
    DefectTable,
    Filed,
    FilingInProgress,
    FilingLockUnavailable,
    FilingNotStarted,
    FilingRun,
    FilingState,
    Instrument,
    RunRecordUnreadable,
    Severity,
    TaskStore,
    TestUnitDaySite,
    TestUnitSite,
    check_attempt,
    file_rows,
    read_run_record,
    row_key,
    run_record_path,
    severity_of,
)
from orchestrator.verify_cache.modes import TestUnitClass

pytestmark = [pytest.mark.medium, pytest.mark.usefixtures('loop_clock_held')]

REPO_ROOT = Path(__file__).resolve().parents[2]
_MEMBERS = ('orchestrator', 'fused-memory', 'shared')


class _FirstSegmentArea:
    """A stand-in for the contract §3 rule: a member's top directory, else repo."""

    def area_of(self, anchor: str) -> str:
        head = anchor.partition('/')[0]
        return head if head in _MEMBERS else 'repo'


RULE = _FirstSegmentArea()


def _row(
    site: CodeSite | ChildReadSite | None = None,
    table: DefectTable = DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT,
    *,
    seconds: float = 1.0,
    tests: tuple[str, ...] = ('orchestrator/tests/test_x.py::test_y',),
    statement: str = 'reads the user git configuration',
) -> DefectRow:
    return DefectRow(
        site=site or CodeSite('orchestrator/tests/test_x.py::test_y'),
        table=table,
        tests=tests,
        seconds=seconds,
        statement=statement,
    )


class TestRowKey:
    def test_a_code_site_key_is_the_finding_key_of_its_area_anchor_and_table(self) -> None:
        row = _row(CodeSite('orchestrator/tests/test_x.py::test_y'))

        assert row_key(row, RULE) == finding_key(
            'orchestrator',
            'orchestrator/tests/test_x.py::test_y',
            'kind:depends-on-what-it-should-not',
        )

    def test_the_contract_area_rule_from_shared_keys_a_code_site_by_its_briefing_member(
        self, tmp_path: Path,
    ) -> None:
        (tmp_path / 'review').mkdir()
        (tmp_path / 'review' / 'briefing.yaml').write_text('subprojects:\n  orchestrator: {}\n  shared: {}\n')
        run = FilingRun(
            project_root=tmp_path, instrument=Instrument.REPORT, run_id='run-1', at=T0,
            area_rule=load_area_map(tmp_path),
        )

        assert row_key(_row(CodeSite('orchestrator/tests/test_x.py::test_y')), run.area_rule) == finding_key(
            'orchestrator',
            'orchestrator/tests/test_x.py::test_y',
            'kind:depends-on-what-it-should-not',
        )

    def test_a_child_read_site_is_anchored_child_program_path(self) -> None:
        site = ChildReadSite(program='git', path='~/.gitconfig')
        row = _row(site)

        assert site.anchor == 'child:git:~/.gitconfig'
        assert row_key(row, RULE) == finding_key(
            'repo', 'child:git:~/.gitconfig', 'kind:depends-on-what-it-should-not',
        )

    def test_the_table_is_part_of_the_key(self) -> None:
        site = CodeSite('orchestrator/src/orchestrator/config.py')

        first = row_key(_row(site, DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT), RULE)
        third = row_key(_row(site, DefectTable.FAILS_ONLY_UNDER_OBSERVATION), RULE)

        assert first != third

    def test_the_same_site_and_table_mint_the_same_key_every_time(self) -> None:
        site = ChildReadSite(program='git', path='~/.gitconfig')

        assert row_key(_row(site), RULE) == row_key(_row(site, seconds=99.0), RULE)


class TestCodeSiteRefusals:
    @pytest.mark.parametrize('anchor', [
        '/home/leo/src/dark-factory/orchestrator/x.py',
        'orchestrator\\src\\x.py',
        'orchestrator/../shared/x.py',
        'slug:verify-cache',
        'child:git:~/.gitconfig',
        'orchestrator/src/orchestrator/config.py:12',
        ' orchestrator/src/orchestrator/config.py',
        'orchestrator/src/orchestrator/config.py ',
        'orchestrator/tests/test_x.py::TestA::test_b',
        'orchestrator/tests/test_x.py::',
        '::TestA.test_b',
        '',
    ])
    def test_an_anchor_outside_the_code_site_form_is_refused(self, anchor: str) -> None:
        with pytest.raises(ValueError) as refusal:
            CodeSite(anchor)

        assert repr(anchor) in str(refusal.value)

    def test_the_one_double_colon_frame_form_is_not_refused(self) -> None:
        site = CodeSite('orchestrator/tests/test_x.py::TestA.test_b')

        assert site.anchor == 'orchestrator/tests/test_x.py::TestA.test_b'


class TestChildReadSiteRefusals:
    @pytest.mark.parametrize(('program', 'path', 'named'), [
        ('', '~/.gitconfig', "''"),
        ('git:x', '~/.gitconfig', "'git:x'"),
        ('my git', '~/.gitconfig', "'my git'"),
        ('git', '', "''"),
        ('git', '42', "'child:git:42'"),
        ('git', '~/.gitconfig ', "'child:git:~/.gitconfig '"),
        ('git', 'a::b::c', "'child:git:a::b::c'"),
        ('/usr/bin/git', '~/.gitconfig', "'/usr/bin/git'"),
    ])
    def test_a_site_whose_anchor_is_not_reproducible_is_refused(
        self, program: str, path: str, named: str,
    ) -> None:
        with pytest.raises(ValueError) as refusal:
            ChildReadSite(program=program, path=path)

        assert named in str(refusal.value)

    @pytest.mark.parametrize('under_home', ['', '/.gitconfig', '/.config/git/config'])
    def test_a_path_in_the_home_is_refused_unless_written_with_a_tilde(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, under_home: str,
    ) -> None:
        monkeypatch.setenv('HOME', str(tmp_path))
        path = f'{tmp_path}{under_home}'

        with pytest.raises(ValueError, match='~/') as refusal:
            ChildReadSite(program='git', path=path)

        assert repr(path) in str(refusal.value)

    @pytest.mark.parametrize(('program', 'path'), [
        ('git', '~/.gitconfig'),
        ('scripts/verify_cache/probe.sh', 'orchestrator/pyproject.toml'),
        ('git', '/etc/gitconfig'),
    ])
    def test_the_contract_forms_are_not_refused(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, program: str, path: str,
    ) -> None:
        monkeypatch.setenv('HOME', str(tmp_path))

        assert ChildReadSite(program=program, path=path).anchor == f'child:{program}:{path}'


class TestDefectRowRefusals:
    def test_a_row_without_tests_is_refused(self) -> None:
        with pytest.raises(ValueError, match='tests'):
            _row(tests=())

    def test_a_row_with_negative_seconds_is_refused(self) -> None:
        with pytest.raises(ValueError, match='-1'):
            _row(seconds=-1.0)

    def test_a_row_without_a_statement_is_refused(self) -> None:
        with pytest.raises(ValueError, match='statement'):
            _row(statement='')


class TestSeverity:
    @pytest.mark.parametrize(('table', 'seconds', 'severity'), [
        (DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, 29.9, Severity.LOW),
        (DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, 30.0, Severity.MEDIUM),
        (DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT, 300.0, Severity.HIGH),
        (DefectTable.FAILS_ONLY_UNDER_OBSERVATION, 1.0, Severity.MEDIUM),
        (DefectTable.FAILS_ONLY_UNDER_OBSERVATION, 300.0, Severity.HIGH),
        (DefectTable.CENSUS_WORKING_DIRECTORY, 1.0, Severity.HIGH),
        (DefectTable.CENSUS_HOME_AND_GIT, 1.0, Severity.HIGH),
        (DefectTable.COST_CLASS_GROWTH, 29.9, Severity.LOW),
        (DefectTable.COST_CLASS_GROWTH, 30.0, Severity.MEDIUM),
        (DefectTable.COST_CLASS_GROWTH, 300.0, Severity.HIGH),
        (DefectTable.TEST_UNIT_MISSED_INPUT, 0.0, Severity.HIGH),
        (DefectTable.TEST_UNIT_WRONG_BUILD, 0.0, Severity.HIGH),
        (DefectTable.TEST_UNIT_UNSTABLE_RESULT, 0.0, Severity.MEDIUM),
    ])
    def test_the_time_band_is_raised_to_the_table_floor(
        self, table: DefectTable, seconds: float, severity: Severity,
    ) -> None:
        assert severity_of(_row(table=table, seconds=seconds)) is severity

    def test_severity_values_are_task_priorities(self) -> None:
        assert {s.value for s in Severity} == {'high', 'medium', 'low'}


class TestInstrument:
    def test_the_report_tables_belong_to_the_report(self) -> None:
        assert DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT.instrument is Instrument.REPORT
        assert DefectTable.FAILS_ONLY_UNDER_OBSERVATION.instrument is Instrument.REPORT
        assert Instrument.REPORT.value == 'verify-cache-report'

    def test_the_census_lists_belong_to_the_census(self) -> None:
        assert DefectTable.CENSUS_WORKING_DIRECTORY.instrument is Instrument.CENSUS
        assert DefectTable.CENSUS_HOME_AND_GIT.instrument is Instrument.CENSUS
        assert Instrument.CENSUS.value == 'verify-cache-env-census'

    def test_each_table_value_is_its_primary_tag(self) -> None:
        assert [t.value for t in DefectTable] == [
            'kind:depends-on-what-it-should-not',
            'kind:fails-only-under-observation',
            'kind:census-working-directory',
            'kind:census-home-and-git',
            'kind:cost-class-growth',
            'kind:test-unit-missed-input',
            'kind:test-unit-unstable-observations',
            'kind:test-unit-unclassified',
            'kind:test-unit-unstable-result',
            'kind:test-unit-wrong-build',
            'kind:test-unit-shared-path',
            'kind:test-unit-cache-storm',
            'kind:test-unit-project-storm',
        ]

    def test_the_growth_table_belongs_to_the_cost_class_cadence(self) -> None:
        assert DefectTable.COST_CLASS_GROWTH.instrument is Instrument.COST_CLASS_CADENCE
        assert Instrument.COST_CLASS_CADENCE.value == 'cost-class-cadence'

    def test_an_instrument_says_after_which_statuses_of_its_tasks_it_files_a_key_again(self) -> None:
        assert {i: i.refiled_after for i in Instrument} == {
            Instrument.REPORT: frozenset(), Instrument.CENSUS: frozenset(),
            Instrument.COST_CLASS_CADENCE: {TaskStatus.DONE},
            Instrument.TEST_UNITS_CACHE: TERMINAL, Instrument.TEST_UNITS_PROJECT: TERMINAL,
        }

    def test_each_instrument_spec_names_a_doc_in_the_repo(self) -> None:
        assert {i: i.spec_doc for i in Instrument if not (REPO_ROOT / i.spec_doc).is_file()} == {}

    def test_the_run_record_is_one_file_per_instrument_under_data(self, tmp_path: Path) -> None:
        assert run_record_path(tmp_path, Instrument.REPORT) == (
            tmp_path / 'data' / 'verify_cache' / 'defect_filing' / 'verify-cache-report.json'
        )


# --- whole attempts over the fake task server ---------------------------------

T0 = datetime(2026, 12, 1, 6, 0, tzinfo=UTC)
CAP = 10
WINDOW_HOURS = 24
H2_HOLD = "under the user's home before the home switch (H2)"


def _run(tmp_path: Path, at: datetime, run_id: str = 'run-1') -> FilingRun:
    return FilingRun(
        project_root=tmp_path, instrument=Instrument.REPORT, run_id=run_id, at=at, area_rule=RULE,
    )


def _numbered_rows(count: int, holds: Sequence[int] = ()) -> list[DefectRow]:
    """*count* table-1 rows; row i reaches i % 3 + 1 tests summing 10 * (i + 1) seconds."""
    return [
        DefectRow(
            site=CodeSite(f'orchestrator/src/orchestrator/module_{i:02d}.py::Thing.method'),
            table=DefectTable.DEPENDS_ON_WHAT_IT_SHOULD_NOT,
            tests=tuple(f'orchestrator/tests/test_m{i:02d}.py::test_{n}' for n in range(i % 3 + 1)),
            seconds=10.0 * (i + 1),
            statement=f'module {i:02d} reads the user git configuration at import',
            hold=H2_HOLD if i in holds else None,
        )
        for i in range(count)
    ]


def _key(row: DefectRow) -> str:
    return row_key(row, RULE)


def _largest(rows: Sequence[DefectRow], count: int) -> list[DefectRow]:
    return sorted(rows, key=lambda row: (-row.seconds, _key(row)))[:count]


async def _attempt(url: str, rows: Sequence[DefectRow], run: FilingRun) -> Filed:
    return await file_rows(url, rows, cap=CAP, since_last_filing_hours=WINDOW_HOURS, run=run)


class TestRow45:
    """Forty rows, six runs a day: at most ten tasks, never one for a keyed or held site."""

    KEYED_PENDING = (39, 30, 5)
    KEYED_CANCELLED = 38
    HELD = (37, 20, 10, 0)

    def _seeded(self, fake: FakeTaskServer) -> list[DefectRow]:
        rows = _numbered_rows(40, holds=self.HELD)
        for i in self.KEYED_PENDING:
            fake.seed('pending', {'x_finding_key': [_key(rows[i])]})
        fake.seed('cancelled', {'x_finding_key': _key(rows[self.KEYED_CANCELLED])})
        return rows

    def _fileable(self, rows: list[DefectRow]) -> list[DefectRow]:
        skipped = {*self.KEYED_PENDING, self.KEYED_CANCELLED, *self.HELD}
        return [row for i, row in enumerate(rows) if i not in skipped]

    @pytest.mark.asyncio
    async def test_six_runs_in_a_day_file_ten_tasks_and_never_a_keyed_or_held_site(
        self, tmp_path: Path,
    ) -> None:
        fake = FakeTaskServer()
        rows = self._seeded(fake)
        never = {
            _key(rows[i])
            for i in (*self.KEYED_PENDING, self.KEYED_CANCELLED, *self.HELD)
        }

        with fake.serve() as server:
            attempts = [
                await _attempt(server.url, rows, _run(tmp_path, T0 + timedelta(hours=4 * n), f'run-{n}'))
                for n in range(6)
            ]

        expected = {_key(row) for row in _largest(self._fileable(rows), CAP)}
        created = fake.created_tasks()
        assert len(created) == CAP
        assert {task['metadata']['x_finding_key'][0] for task in created} == expected
        assert never.isdisjoint(fake.submitted_keys())
        assert all(a.counts()[FilingState.NOT_YET_FILED] == 22 for a in attempts)
        first, last = attempts[0], attempts[-1]
        assert first.counts()[FilingState.FILED] == CAP
        assert first.counts()[FilingState.ALREADY_KEYED] == 4
        assert first.counts()[FilingState.HELD] == 4
        assert {o.task_id for o in first.of(FilingState.FILED)} == {task['id'] for task in created}
        assert last.counts()[FilingState.ALREADY_KEYED] == 14
        assert last.counts()[FilingState.HELD] == 4
        assert last.counts()[FilingState.FILED] == 0

    @pytest.mark.asyncio
    async def test_a_filed_task_carries_the_key_the_run_and_the_source(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        rows = self._seeded(fake)
        run = _run(tmp_path, T0)

        with fake.serve() as server:
            filed = await _attempt(server.url, rows, run)

        by_key = {_key(row): row for row in rows}
        assert len(filed.of(FilingState.FILED)) == CAP
        for outcome in filed.of(FilingState.FILED):
            assert outcome.task_id is not None
            task = fake.task(outcome.task_id)
            row = by_key[outcome.key]
            assert task['metadata'] == {
                'x_finding_key': [outcome.key],
                'x_finding_run': run.run_id,
                'source': 'verify-cache-report',
            }
            assert task['priority'] == severity_of(row).value
            assert row.site.anchor in task['title']
            assert row.statement in task['description']
            assert outcome.key in task['description']
            assert f'Tests affected: {len(row.tests)}' in task['description']

    @pytest.mark.asyncio
    async def test_the_window_reopens_after_the_interval(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        rows = self._seeded(fake)

        with fake.serve() as server:
            await _attempt(server.url, rows, _run(tmp_path, T0))
            last_in_window = await _attempt(server.url, rows, _run(tmp_path, T0 + timedelta(hours=20)))
            seventh = await _attempt(server.url, rows, _run(tmp_path, T0 + timedelta(hours=24)))

        assert last_in_window.counts()[FilingState.FILED] == 0
        largest = _largest(self._fileable(rows), 2 * CAP)
        assert {o.key for o in seventh.of(FilingState.FILED)} == {_key(row) for row in largest[CAP:]}
        assert seventh.counts()[FilingState.NOT_YET_FILED] == 12
        assert len(fake.created_tasks()) == 2 * CAP

    @pytest.mark.asyncio
    async def test_the_run_record_holds_the_stamp_and_the_attempt(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        rows = self._seeded(fake)

        with fake.serve() as server:
            await _attempt(server.url, rows, _run(tmp_path, T0))

        record = read_run_record(tmp_path, Instrument.REPORT)
        assert record.last_filing_at == T0
        assert record.last_attempt is not None
        assert record.last_attempt.server_answered is True
        assert record.last_attempt.submitted == CAP
        assert record.last_attempt.lookup_calls == 40


class TestOneAttemptAtATime:
    @pytest.mark.asyncio
    async def test_an_attempt_begun_while_another_runs_is_refused_and_files_nothing(
        self, tmp_path: Path,
    ) -> None:
        fake = FakeTaskServer()
        rows = _numbered_rows(2 * CAP)

        with fake.serve() as server:
            running, overlapping = await asyncio.gather(
                _attempt(server.url, rows, _run(tmp_path, T0, 'run-a')),
                _attempt(server.url, rows, _run(tmp_path, T0, 'run-b')),
                return_exceptions=True,
            )
            later = await _attempt(server.url, rows, _run(tmp_path, T0 + timedelta(hours=1), 'run-c'))

        assert isinstance(running, Filed)
        assert running.counts()[FilingState.FILED] == CAP
        assert isinstance(overlapping, FilingInProgress)
        assert isinstance(overlapping, FilingNotStarted)
        assert later.server_answered is True
        assert len(fake.calls('submit_task')) == CAP
        record = read_run_record(tmp_path, Instrument.REPORT)
        assert record.last_attempt is not None and record.last_attempt.run_id == 'run-c'


class TestRefusedBeforeAnyCall:
    @pytest.mark.asyncio
    async def test_a_row_of_another_instrument_is_refused(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        census_row = _row(table=DefectTable.CENSUS_HOME_AND_GIT)

        with fake.serve() as server, pytest.raises(ValueError, match='kind:census-home-and-git'):
            await _attempt(server.url, [census_row], _run(tmp_path, T0))

        assert fake.calls() == ()

    @pytest.mark.asyncio
    async def test_two_rows_with_one_key_are_refused(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        twin = _row(seconds=5.0)

        with fake.serve() as server, pytest.raises(ValueError, match=_key(twin)):
            await _attempt(server.url, [_row(seconds=1.0), twin], _run(tmp_path, T0))

        assert fake.calls() == ()

    @pytest.mark.asyncio
    async def test_a_record_directory_that_is_a_file_raises_filing_lock_unavailable_before_any_call(
        self, tmp_path: Path,
    ) -> None:
        fake = FakeTaskServer()
        record_dir = run_record_path(tmp_path, Instrument.REPORT).parent
        record_dir.parent.mkdir(parents=True)
        record_dir.write_text('')

        with fake.serve() as server, pytest.raises(FilingLockUnavailable) as unavailable:
            await _attempt(server.url, _numbered_rows(2), _run(tmp_path, T0))

        assert str(record_dir) in str(unavailable.value)
        assert isinstance(unavailable.value, FilingNotStarted)
        assert fake.calls() == ()

    @pytest.mark.parametrize(('rows', 'cap', 'hours', 'match'), [
        ([_row(table=DefectTable.CENSUS_HOME_AND_GIT)], CAP, WINDOW_HOURS, 'kind:census-home-and-git'),
        ([_row(seconds=1.0), _row(seconds=5.0)], CAP, WINDOW_HOURS, _key(_row(seconds=5.0))),
        (_numbered_rows(1), -1, WINDOW_HOURS, 'cap'),
        (_numbered_rows(1), CAP, 0.0, 'filing interval'),
    ], ids=['another-instrument', 'one-key-twice', 'negative-cap', 'zero-window'])
    def test_check_attempt_refuses_what_file_rows_refuses(
        self, tmp_path: Path, rows: list[DefectRow], cap: int, hours: float, match: str,
    ) -> None:
        with pytest.raises(ValueError, match=match):
            check_attempt(rows, cap, hours, _run(tmp_path, T0))

    def test_check_attempt_accepts_rows_file_rows_would_file_and_touches_no_file(self, tmp_path: Path) -> None:
        assert check_attempt(_numbered_rows(3), CAP, WINDOW_HOURS, _run(tmp_path, T0)) is None

        assert not run_record_path(tmp_path, Instrument.REPORT).parent.exists()


class TestTicketStatuses:
    """One fileable row; the fake scripts what its ticket resolves to."""

    @staticmethod
    def _row() -> DefectRow:
        return _numbered_rows(1)[0]

    @staticmethod
    async def _attempts(
        fake: FakeTaskServer, tmp_path: Path, rows: Sequence[DefectRow], *hours: float,
    ) -> list[Filed]:
        with fake.serve() as server:
            return [
                await _attempt(server.url, rows, _run(tmp_path, T0 + timedelta(hours=h), f'run-{n}'))
                for n, h in enumerate(hours)
            ]

    @pytest.mark.parametrize('existing', [
        ['fk-aaaaaaaaaaaa', 'fk-bbbbbbbbbbbb'], 'fk-cccccccccccc',
    ], ids=['list', 'scalar'])
    @pytest.mark.asyncio
    async def test_a_combine_adds_the_key_to_the_target_task(
        self, tmp_path: Path, existing: list[str] | str,
    ) -> None:
        fake = FakeTaskServer()
        row = self._row()
        target = fake.seed('pending', {'x_finding_key': existing})
        fake.script_next_ticket(_key(row), {'status': 'combined', 'task_id': target})

        first, second = await self._attempts(fake, tmp_path, [row], 0, 25)

        old = existing if isinstance(existing, list) else [existing]
        assert fake.task(target)['metadata']['x_finding_key'] == [*old, _key(row)]
        [filed] = first.of(FilingState.FILED)
        assert filed.task_id == target
        [keyed] = second.of(FilingState.ALREADY_KEYED)
        assert keyed.task_id == target
        assert len(fake.calls('submit_task')) == 1

    @pytest.mark.asyncio
    async def test_a_combine_adds_the_key_to_a_target_that_has_closed(self, tmp_path: Path) -> None:
        """The key is all that keeps this instrument, whose caller follows no task, from filing the row again."""
        fake = FakeTaskServer()
        row = self._row()
        target = fake.seed('done', {})
        fake.script_next_ticket(_key(row), {'status': 'combined', 'task_id': target})

        await self._attempts(fake, tmp_path, [row], 0)

        assert fake.task(target)['metadata']['x_finding_key'] == [_key(row)]

    @pytest.mark.parametrize(('status', 'reason'), [
        ('refused', 'premise_cancelled'), ('cancelled', 'user_cancelled'),
    ])
    @pytest.mark.asyncio
    async def test_a_refused_or_cancelled_ticket_drops_the_key_for_good(
        self, tmp_path: Path, status: str, reason: str,
    ) -> None:
        fake = FakeTaskServer()
        row = self._row()
        fake.script_next_ticket(_key(row), {'status': status, 'reason': reason})

        first, second = await self._attempts(fake, tmp_path, [row], 0, 25)

        [dropped] = first.of(FilingState.DROPPED)
        assert dropped.reason == reason
        entry = read_run_record(tmp_path, Instrument.REPORT).dropped[_key(row)]
        assert (entry.status, entry.reason, entry.ticket) == (status, reason, dropped.ticket)
        assert entry.ticket is not None
        assert second.counts()[FilingState.DROPPED] == 1
        assert len(fake.calls('submit_task')) == 1

    @pytest.mark.parametrize('combine_step', ['get_task', 'update_task'])
    @pytest.mark.asyncio
    async def test_a_combine_whose_key_was_not_written_is_completed_at_the_next_attempt(
        self, tmp_path: Path, combine_step: str,
    ) -> None:
        fake = FakeTaskServer()
        row = self._row()
        target = fake.seed('pending', {'x_finding_key': ['fk-aaaaaaaaaaaa']})
        fake.script_next_ticket(_key(row), {'status': 'combined', 'task_id': target})
        fake.refuse_next(combine_step)

        first, second, third = await self._attempts(fake, tmp_path, [row], 0, 1, 2)

        [awaiting] = first.of(FilingState.AWAITING_TICKET)
        [filed] = second.of(FilingState.FILED)
        assert (filed.ticket, filed.task_id) == (awaiting.ticket, target)
        assert fake.task(target)['metadata']['x_finding_key'] == ['fk-aaaaaaaaaaaa', _key(row)]
        [keyed] = third.of(FilingState.ALREADY_KEYED)
        assert keyed.task_id == target
        assert len(fake.calls('resolve_ticket')) == 2
        assert len(fake.calls('submit_task')) == 1

    @pytest.mark.asyncio
    async def test_a_submission_that_gets_no_ticket_leaves_the_window_open(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = self._row()
        fake.refuse_next('submit_task')

        with fake.serve() as server:
            first = await _attempt(server.url, [row], _run(tmp_path, T0))
            after_first = read_run_record(tmp_path, Instrument.REPORT)
            second = await _attempt(server.url, [row], _run(tmp_path, T0 + timedelta(hours=1)))

        [unfiled] = first.of(FilingState.NOT_YET_FILED)
        assert unfiled.reason is not None and 'ToolError' in unfiled.reason
        assert after_first.last_filing_at is None
        assert after_first.tickets == {}
        assert second.counts()[FilingState.FILED] == 1
        assert read_run_record(tmp_path, Instrument.REPORT).last_filing_at == T0 + timedelta(hours=1)
        assert len(fake.calls('submit_task')) == 2

    @pytest.mark.parametrize('reason', ['server_restart', 'unknown_ticket'])
    @pytest.mark.asyncio
    async def test_a_retryable_failure_is_resubmitted_once_and_then_files(
        self, tmp_path: Path, reason: str,
    ) -> None:
        fake = FakeTaskServer()
        row = self._row()
        fake.script_next_ticket(_key(row), {'status': 'failed', 'reason': reason})

        first, second = await self._attempts(fake, tmp_path, [row], 0, 25)

        assert first.counts()[FilingState.NOT_YET_FILED] == 1
        assert fake.submitted_keys() == (_key(row), _key(row))
        assert second.counts()[FilingState.FILED] == 1

    @pytest.mark.asyncio
    async def test_an_open_ticket_the_server_lost_is_resubmitted_when_the_window_opens(
        self, tmp_path: Path,
    ) -> None:
        fake = FakeTaskServer()
        row = self._row()
        fake.script_next_ticket(
            _key(row), {'status': 'pending', 'reason': 'wait_timeout'},
            {'status': 'failed', 'reason': 'unknown_ticket'},
        )

        first, second, third = await self._attempts(fake, tmp_path, [row], 0, 1, 25)

        assert first.counts()[FilingState.AWAITING_TICKET] == 1
        [unfiled] = second.of(FilingState.NOT_YET_FILED)
        assert unfiled.ticket is None
        assert len(fake.calls('submit_task')) == 2
        assert third.counts()[FilingState.FILED] == 1

    @pytest.mark.asyncio
    async def test_a_second_server_restart_drops_the_key(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = self._row()
        restart = {'status': 'failed', 'reason': 'server_restart'}

        with fake.serve() as server:
            fake.script_next_ticket(_key(row), restart)
            await _attempt(server.url, [row], _run(tmp_path, T0))
            fake.script_next_ticket(_key(row), restart)
            second = await _attempt(server.url, [row], _run(tmp_path, T0 + timedelta(hours=25)))
            await _attempt(server.url, [row], _run(tmp_path, T0 + timedelta(hours=50)))

        assert second.counts()[FilingState.DROPPED] == 1
        assert len(fake.calls('submit_task')) == 2

    @pytest.mark.asyncio
    async def test_any_other_failure_drops_the_key_at_once(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = self._row()
        fake.script_next_ticket(_key(row), {'status': 'failed', 'reason': 'worker_dead'})

        first, second = await self._attempts(fake, tmp_path, [row], 0, 25)

        assert first.counts()[FilingState.DROPPED] == 1
        assert second.counts()[FilingState.DROPPED] == 1
        assert len(fake.calls('submit_task')) == 1

    @pytest.mark.parametrize('open_status', ['pending', 'awaiting_curation'])
    @pytest.mark.asyncio
    async def test_an_open_ticket_is_resolved_again_never_resubmitted(
        self, tmp_path: Path, open_status: str,
    ) -> None:
        fake = FakeTaskServer()
        row = self._row()
        fake.script_next_ticket(
            _key(row), {'status': open_status, 'reason': 'wait_timeout'}, {'status': 'created'},
        )

        first, second = await self._attempts(fake, tmp_path, [row], 0, 1)

        [awaiting] = first.of(FilingState.AWAITING_TICKET)
        assert awaiting.ticket is not None
        assert fake.calls('resolve_ticket')[-1]['ticket'] == awaiting.ticket
        assert len(fake.calls('resolve_ticket')) == 2
        assert len(fake.calls('submit_task')) == 1
        [filed] = second.of(FilingState.FILED)
        assert filed.task_id == fake.created_tasks()[0]['id']

    @pytest.mark.asyncio
    async def test_a_recorded_ticket_is_followed_after_its_row_is_gone(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = self._row()
        fake.script_next_ticket(_key(row), {'status': 'pending', 'reason': 'wait_timeout'}, {'status': 'created'})

        with fake.serve() as server:
            first = await _attempt(server.url, [row], _run(tmp_path, T0))
            second = await _attempt(server.url, [], _run(tmp_path, T0 + timedelta(hours=1)))
            third = await _attempt(server.url, [], _run(tmp_path, T0 + timedelta(hours=2)))

        assert first.counts()[FilingState.AWAITING_TICKET] == 1
        assert second.outcomes == () and third.outcomes == ()
        assert [call['value'] for call in fake.calls('find_tasks_by_metadata')] == [_key(row)] * 3
        assert len(fake.calls('resolve_ticket')) == 2
        assert len(fake.created_tasks()) == 1
        assert _key(row) not in read_run_record(tmp_path, Instrument.REPORT).tickets

    @pytest.mark.asyncio
    async def test_a_key_awaiting_resubmission_leaves_the_record_once_its_row_is_gone(
        self, tmp_path: Path,
    ) -> None:
        fake = FakeTaskServer()
        row = self._row()
        fake.script_next_ticket(_key(row), {'status': 'failed', 'reason': 'server_restart'})

        with fake.serve() as server:
            await _attempt(server.url, [row], _run(tmp_path, T0))
            freed = read_run_record(tmp_path, Instrument.REPORT).tickets[_key(row)]
            await _attempt(server.url, [], _run(tmp_path, T0 + timedelta(hours=1)))
            lookups_before = len(fake.calls('find_tasks_by_metadata'))
            await _attempt(server.url, [], _run(tmp_path, T0 + timedelta(hours=2)))

        assert freed.ticket is None
        assert read_run_record(tmp_path, Instrument.REPORT).tickets == {}
        [probe] = fake.calls('find_tasks_by_metadata')[lookups_before:]
        assert 'value' not in probe


class TestLookupFact:
    """Every attempt asks the task server, and records whether it answered."""

    @pytest.mark.asyncio
    async def test_nothing_to_file_still_looks_every_key_up(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        filed_row, held_row, keyed_row = _numbered_rows(3, holds=(1,))
        rows = [filed_row, held_row, keyed_row]
        fake.seed('done', {'x_finding_key': [_key(keyed_row)]})

        with fake.serve() as server:
            await _attempt(server.url, rows, _run(tmp_path, T0))
            lookups_before = len(fake.calls('find_tasks_by_metadata'))
            second = await _attempt(server.url, rows, _run(tmp_path, T0 + timedelta(hours=25)))

        second_lookups = fake.calls('find_tasks_by_metadata')[lookups_before:]
        assert sorted(call['value'] for call in second_lookups) == sorted(_key(row) for row in rows)
        assert len(fake.calls('submit_task')) == 1
        assert second.server_answered is True
        assert second.counts()[FilingState.ALREADY_KEYED] == 2
        assert second.counts()[FilingState.HELD] == 1
        record = read_run_record(tmp_path, Instrument.REPORT)
        assert record.last_filing_at == T0
        assert record.last_attempt is not None
        assert record.last_attempt.server_answered is True
        assert record.last_attempt.lookup_calls == 3
        assert record.last_attempt.submitted == 0

    @pytest.mark.asyncio
    async def test_no_rows_sends_one_probe(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()

        with fake.serve() as server:
            filed = await _attempt(server.url, [], _run(tmp_path, T0))

        [probe] = fake.calls('find_tasks_by_metadata')
        assert 'value' not in probe
        assert probe['key'] == 'x_finding_key'
        assert filed.server_answered is True
        record = read_run_record(tmp_path, Instrument.REPORT)
        assert record.last_attempt is not None
        assert record.last_attempt.server_answered is True
        assert record.last_attempt.lookup_calls == 1

    @pytest.mark.asyncio
    async def test_an_unreachable_server_files_nothing_and_says_so(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        dropped_row, awaiting_row, held_row, new_row = _numbered_rows(4, holds=(2,))
        fake.script_next_ticket(_key(dropped_row), {'status': 'refused', 'reason': 'premise_cancelled'})
        fake.script_next_ticket(_key(awaiting_row), {'status': 'pending', 'reason': 'wait_timeout'})
        with fake.serve() as server:
            await _attempt(server.url, [dropped_row, awaiting_row, held_row], _run(tmp_path, T0))
        before = read_run_record(tmp_path, Instrument.REPORT)

        with refused_port() as port:
            filed = await _attempt(
                f'http://127.0.0.1:{port}', [dropped_row, awaiting_row, held_row, new_row],
                _run(tmp_path, T0 + timedelta(hours=25)),
            )

        assert filed.server_answered is False
        assert filed.lookup_failure is not None and '0 of 4 lookups answered' in filed.lookup_failure
        assert [o.state for o in filed.outcomes] == [
            FilingState.DROPPED, FilingState.AWAITING_TICKET, FilingState.HELD, FilingState.NOT_YET_FILED,
        ]
        assert filed.outcomes[1].ticket == before.tickets[_key(awaiting_row)].ticket
        after = read_run_record(tmp_path, Instrument.REPORT)
        assert after.last_attempt is not None
        assert after.last_attempt.server_answered is False
        assert after.last_attempt.failure == filed.lookup_failure
        assert after.last_attempt.lookup_calls == 0
        assert (after.tickets, after.dropped, after.last_filing_at) == (
            before.tickets, before.dropped, before.last_filing_at,
        )

    @pytest.mark.asyncio
    async def test_a_lookup_refused_for_one_key_files_nothing(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        rows = _numbered_rows(3)
        fake.refuse_lookup(_key(rows[1]))

        with fake.serve() as server:
            filed = await _attempt(server.url, rows, _run(tmp_path, T0))

        assert filed.server_answered is False
        assert filed.lookup_failure is not None and 'ToolError' in filed.lookup_failure
        assert '2 of 3 lookups answered' in filed.lookup_failure
        assert filed.counts()[FilingState.NOT_YET_FILED] == 3
        assert fake.calls('submit_task') == ()
        record = read_run_record(tmp_path, Instrument.REPORT)
        assert record.last_attempt is not None
        assert record.last_attempt.server_answered is False
        assert record.last_attempt.failure == filed.lookup_failure
        assert record.last_attempt.lookup_calls == 3
        assert record.last_filing_at is None

    @pytest.mark.parametrize('text', [
        '{not json',
        '{"format": 99, "last_filing_at": null, "last_attempt": null, "tickets": {}, "dropped": {}}',
        '{"format": 1, "last_filing_at": null, "tickets": {}, "dropped": {}}',
        '{"format": 1, "last_filing_at": null, "last_attempt": null, "tickets": [], "dropped": {}}',
        '{"format": 1, "last_filing_at": null, "last_attempt": null,'
        ' "tickets": {"fk-aaaaaaaaaaaa": {"ticket": null, "submits": true}}, "dropped": {}}',
    ], ids=['invalid-json', 'unknown-format', 'missing-field', 'wrong-type', 'boolean-count'])
    @pytest.mark.asyncio
    async def test_an_unreadable_run_record_stops_the_attempt_before_any_call(
        self, tmp_path: Path, text: str,
    ) -> None:
        fake = FakeTaskServer()
        path = run_record_path(tmp_path, Instrument.REPORT)
        path.parent.mkdir(parents=True)
        path.write_text(text)

        with fake.serve() as server, pytest.raises(RunRecordUnreadable) as unreadable:
            await _attempt(server.url, _numbered_rows(2), _run(tmp_path, T0))

        assert str(path) in str(unreadable.value)
        assert isinstance(unreadable.value, FilingNotStarted)
        assert fake.calls() == ()


class TestUnticketed:
    """How many of an attempt's submissions came back with no ticket, on the outcome and in the run record."""

    @pytest.mark.asyncio
    async def test_an_attempt_whose_every_submission_got_a_ticket_records_none_unticketed(
        self, tmp_path: Path,
    ) -> None:
        fake = FakeTaskServer()

        with fake.serve() as server:
            filed = await _attempt(server.url, _numbered_rows(2), _run(tmp_path, T0))

        attempt = read_run_record(tmp_path, Instrument.REPORT).last_attempt
        assert attempt is not None
        assert (filed.submitted, filed.unticketed) == (2, 0)
        assert (attempt.submitted, attempt.unticketed) == (2, 0)

    @pytest.mark.asyncio
    async def test_a_submission_that_came_back_with_no_ticket_is_counted(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        fake.refuse_next('submit_task')

        with fake.serve() as server:
            filed = await _attempt(server.url, _numbered_rows(2), _run(tmp_path, T0))

        attempt = read_run_record(tmp_path, Instrument.REPORT).last_attempt
        assert attempt is not None
        assert (filed.submitted, filed.unticketed) == (2, 1)
        assert (attempt.submitted, attempt.unticketed) == (2, 1)

    @pytest.mark.asyncio
    async def test_an_unanswered_lookup_records_none_unticketed(self, tmp_path: Path) -> None:
        with refused_port() as port:
            filed = await _attempt(f'http://127.0.0.1:{port}', _numbered_rows(2), _run(tmp_path, T0))

        attempt = read_run_record(tmp_path, Instrument.REPORT).last_attempt
        assert attempt is not None
        assert (filed.unticketed, attempt.unticketed, attempt.server_answered) == (0, 0, False)

    @pytest.mark.asyncio
    async def test_a_format_1_record_is_read_with_the_count_unknown_and_rewritten_as_format_2(
        self, tmp_path: Path,
    ) -> None:
        path = run_record_path(tmp_path, Instrument.REPORT)
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps({
            'format': 1,
            'last_filing_at': '2026-12-12T03:00:00+00:00',
            'last_attempt': {
                'at': '2026-12-12T03:00:00+00:00', 'run_id': 'census-1', 'lookup_calls': 3,
                'server_answered': True, 'failure': None, 'submitted': 1, 'cap': 10,
                'since_last_filing_hours': 24.0, 'counts': {state.value: 0 for state in FilingState},
            },
            'tickets': {'fk-aaaaaaaaaaaa': {'ticket': 'tkt_1', 'submits': 1}},
            'dropped': {},
        }))

        record = read_run_record(tmp_path, Instrument.REPORT)

        assert record.last_attempt is not None
        assert record.last_attempt.unticketed is None
        assert record.tickets['fk-aaaaaaaaaaaa'].ticket == 'tkt_1'
        with FakeTaskServer().serve() as server:
            await _attempt(server.url, [], _run(tmp_path, T0))
        assert json.loads(path.read_text())['format'] == 2

    @pytest.mark.parametrize('unticketed', [-1, 3])
    def test_an_outcome_refuses_an_unticketed_count_outside_what_it_submitted(self, unticketed: int) -> None:
        with pytest.raises(ValueError, match='unticketed') as raised:
            Filed((), server_answered=True, lookup_failure=None, submitted=2, unticketed=unticketed)

        assert str(unticketed) in str(raised.value)
        assert 'submitted=2' in str(raised.value)


class TestCostClassCadence:
    """The cadence re-files a growth key whose every carrying task is done (contract §8 step 1c)."""

    CADENCE_CAP = 3
    CADENCE_HOURS = 144

    @staticmethod
    def _growth_row(module: str = 'orchestrator', seconds: float = 120.0) -> DefectRow:
        return DefectRow(
            site=CodeSite(module),
            table=DefectTable.COST_CLASS_GROWTH,
            tests=(f'{module}/tests/test_slow.py::test_slow', f'{module}/tests/test_slower.py::test_slower'),
            seconds=seconds,
            statement=f'{module} medium grew from 1000.0 s to {1000.0 + seconds:.1f} s per pass',
        )

    @staticmethod
    def _cadence_run(tmp_path: Path, at: datetime, run_id: str = 'cost-class-cadence-1') -> FilingRun:
        return FilingRun(
            project_root=tmp_path, instrument=Instrument.COST_CLASS_CADENCE, run_id=run_id, at=at, area_rule=RULE,
        )

    async def _file(self, url: str, rows: Sequence[DefectRow], run: FilingRun) -> Filed:
        return await file_rows(url, rows, cap=self.CADENCE_CAP, since_last_filing_hours=self.CADENCE_HOURS, run=run)

    @pytest.mark.asyncio
    async def test_a_fresh_growth_row_is_filed_superseding_nothing(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = self._growth_row()

        with fake.serve() as server:
            filed = await self._file(server.url, [row], self._cadence_run(tmp_path, T0))

        [outcome] = filed.of(FilingState.FILED)
        assert outcome.task_id is not None
        task = fake.task(outcome.task_id)
        assert task['metadata'] == {
            'x_finding_key': [_key(row)], 'x_finding_run': 'cost-class-cadence-1', 'source': 'cost-class-cadence',
        }
        assert task['title'] == 'Test cost grew: orchestrator'

    @pytest.mark.asyncio
    async def test_a_key_only_a_done_task_carries_is_filed_superseding_it(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = self._growth_row()
        older = fake.seed('done', {'x_finding_key': [_key(row)]})
        newest = fake.seed('done', {'x_finding_key': [_key(row)]})

        with fake.serve() as server:
            filed = await self._file(server.url, [row], self._cadence_run(tmp_path, T0))

        [outcome] = filed.of(FilingState.FILED)
        assert outcome.task_id not in (None, older, newest)
        task = fake.task(str(outcome.task_id))
        assert task['metadata']['x_supersedes_task'] == newest
        assert task['title'] == f'Test cost grew: orchestrator (supersedes task {newest})'

    @pytest.mark.parametrize('open_first', [True, False], ids=['open-then-done', 'done-then-open'])
    @pytest.mark.asyncio
    async def test_a_key_a_done_and_an_open_task_carry_is_keyed_by_the_open_one(
        self, tmp_path: Path, open_first: bool,
    ) -> None:
        fake = FakeTaskServer()
        row = self._growth_row()
        if open_first:
            open_task = fake.seed('pending', {'x_finding_key': [_key(row)]})
            fake.seed('done', {'x_finding_key': [_key(row)]})
        else:
            fake.seed('done', {'x_finding_key': [_key(row)]})
            open_task = fake.seed('pending', {'x_finding_key': [_key(row)]})

        with fake.serve() as server:
            filed = await self._file(server.url, [row], self._cadence_run(tmp_path, T0))

        [keyed] = filed.of(FilingState.ALREADY_KEYED)
        assert keyed.task_id == open_task
        assert fake.calls('submit_task') == ()

    @pytest.mark.parametrize('status', ['cancelled', 'deferred', 'blocked', 'not-a-status'])
    @pytest.mark.asyncio
    async def test_a_key_any_other_status_carries_stays_keyed(self, tmp_path: Path, status: str) -> None:
        fake = FakeTaskServer()
        row = self._growth_row()
        carrier = fake.seed(status, {'x_finding_key': [_key(row)]})

        with fake.serve() as server:
            filed = await self._file(server.url, [row], self._cadence_run(tmp_path, T0))

        [keyed] = filed.of(FilingState.ALREADY_KEYED)
        assert keyed.task_id == carrier
        assert fake.calls('submit_task') == ()

    @pytest.mark.asyncio
    async def test_a_filed_growth_task_once_done_is_filed_again_at_the_next_window(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = self._growth_row()

        with fake.serve() as server:
            first = await self._file(server.url, [row], self._cadence_run(tmp_path, T0, 'week-1'))
            [filed_first] = first.of(FilingState.FILED)
            assert filed_first.task_id is not None
            first_ticket = read_run_record(tmp_path, Instrument.COST_CLASS_CADENCE).tickets[_key(row)].ticket
            fake.set_status(filed_first.task_id, 'done')
            second = await self._file(
                server.url, [row], self._cadence_run(tmp_path, T0 + timedelta(hours=self.CADENCE_HOURS), 'week-2'),
            )

        [filed_second] = second.of(FilingState.FILED)
        assert filed_second.task_id not in (None, filed_first.task_id)
        assert fake.task(str(filed_second.task_id))['metadata']['x_supersedes_task'] == filed_first.task_id
        entry = read_run_record(tmp_path, Instrument.COST_CLASS_CADENCE).tickets[_key(row)]
        assert (entry.submits, entry.ticket != first_ticket) == (1, True)
        assert len(fake.created_tasks()) == 2

    @pytest.mark.asyncio
    async def test_a_growth_task_filed_and_done_between_two_attempts_is_filed_again_at_once(self, tmp_path: Path) -> None:
        """The later row is measured anew, so it is not the done task's (contract §8 step 1c)."""
        fake = FakeTaskServer()
        row = self._growth_row()
        fake.script_next_ticket(_key(row), {'status': 'pending', 'reason': 'wait_timeout'}, {'status': 'created'})

        with fake.serve() as server:
            await self._file(server.url, [row], self._cadence_run(tmp_path, T0, 'week-1'))
            [first_task] = fake.curate()
            fake.set_status(first_task, 'done')
            second = await self._file(
                server.url, [row], self._cadence_run(tmp_path, T0 + timedelta(hours=self.CADENCE_HOURS), 'week-2'),
            )

        [filed] = second.of(FilingState.FILED)
        assert fake.task(str(filed.task_id))['metadata']['x_supersedes_task'] == first_task

    @pytest.mark.asyncio
    @pytest.mark.defect('review:13851:3db5187bf0e1')
    async def test_a_superseding_ticket_still_pending_is_followed_at_the_next_attempt(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = self._growth_row()
        fake.seed('done', {'x_finding_key': [_key(row)]})
        target = fake.seed('pending', {})
        fake.script_next_ticket(
            _key(row), {'status': 'pending', 'reason': 'wait_timeout'}, {'status': 'combined', 'task_id': target},
        )

        with fake.serve() as server:
            first = await self._file(server.url, [row], self._cadence_run(tmp_path, T0, 'attempt-1'))
            second = await self._file(
                server.url, [row], self._cadence_run(tmp_path, T0 + timedelta(hours=1), 'attempt-2'),
            )

        assert [outcome.state for outcome in first.outcomes] == [FilingState.AWAITING_TICKET]
        [filed] = second.of(FilingState.FILED)
        assert filed.task_id == target
        assert _key(row) in fake.task(target)['metadata']['x_finding_key']
        assert len(fake.calls('submit_task')) == 1

    @pytest.mark.parametrize('resolved', [
        {'status': 'refused', 'reason': 'premise_cancelled'}, {'status': 'failed', 'reason': 'worker_dead'},
    ], ids=['refused', 'failed'])
    @pytest.mark.asyncio
    async def test_a_dropped_growth_key_lapses_one_filing_interval_after_the_drop(
        self, tmp_path: Path, resolved: dict[str, str],
    ) -> None:
        fake = FakeTaskServer()
        row = self._growth_row()
        fake.script_next_ticket(_key(row), resolved)

        with fake.serve() as server:
            dropped = await self._file(server.url, [row], self._cadence_run(tmp_path, T0, 'week-1'))
            waiting = await self._file(
                server.url, [row], self._cadence_run(tmp_path, T0 + timedelta(hours=self.CADENCE_HOURS - 1), 'mid'),
            )
            submits_while_dropped = len(fake.calls('submit_task'))
            lapsed = await self._file(
                server.url, [row], self._cadence_run(tmp_path, T0 + timedelta(hours=self.CADENCE_HOURS), 'week-2'),
            )

        assert [(outcome.state, outcome.state.settled) for outcome in dropped.outcomes] == [
            (FilingState.DROPPED, True),
        ]
        assert [outcome.state for outcome in waiting.outcomes] == [FilingState.NOT_YET_FILED]
        assert submits_while_dropped == 1
        assert [outcome.state for outcome in lapsed.outcomes] == [FilingState.FILED]
        assert len(fake.calls('submit_task')) == 2
        assert _key(row) not in read_run_record(tmp_path, Instrument.COST_CLASS_CADENCE).dropped

    @pytest.mark.asyncio
    async def test_growth_offered_while_an_earlier_drop_stands_waits_one_interval_from_the_drop(
        self, tmp_path: Path,
    ) -> None:
        fake = FakeTaskServer()
        row = self._growth_row()
        fake.script_next_ticket(
            _key(row), {'status': 'pending', 'reason': 'wait_timeout'},
            {'status': 'refused', 'reason': 'premise_cancelled'},
        )
        drop_at = T0 + timedelta(hours=24)
        lapse_at = drop_at + timedelta(hours=self.CADENCE_HOURS)

        with fake.serve() as server:
            awaiting = await self._file(server.url, [row], self._cadence_run(tmp_path, T0, 'week-1'))
            dropped = await self._file(server.url, [row], self._cadence_run(tmp_path, drop_at, 'pass'))
            window_open = await self._file(
                server.url, [row], self._cadence_run(tmp_path, T0 + timedelta(hours=self.CADENCE_HOURS), 'week-2'),
            )
            record_before_the_lapse = read_run_record(tmp_path, Instrument.COST_CLASS_CADENCE)
            submits_before_the_lapse = len(fake.calls('submit_task'))
            lapsed = await self._file(server.url, [row], self._cadence_run(tmp_path, lapse_at, 'lapsed'))

        assert [outcome.state for outcome in awaiting.outcomes] == [FilingState.AWAITING_TICKET]
        assert [outcome.state for outcome in dropped.outcomes] == [FilingState.DROPPED]
        [waiting] = window_open.outcomes
        assert (waiting.state, waiting.state.settled) == (FilingState.NOT_YET_FILED, False)
        assert waiting.reason is not None and lapse_at.isoformat() in waiting.reason
        assert record_before_the_lapse.dropped[_key(row)].at == drop_at
        assert submits_before_the_lapse == 1
        assert [outcome.state for outcome in lapsed.outcomes] == [FilingState.FILED]
        assert len(fake.calls('submit_task')) == 2

    @pytest.mark.asyncio
    async def test_a_standing_drop_reads_as_not_yet_filed_when_the_lookup_is_unanswered(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = self._growth_row()
        fake.script_next_ticket(_key(row), {'status': 'refused', 'reason': 'premise_cancelled'})
        with fake.serve() as server:
            await self._file(server.url, [row], self._cadence_run(tmp_path, T0, 'week-1'))

        with refused_port() as port:
            filed = await self._file(
                f'http://127.0.0.1:{port}', [row],
                self._cadence_run(tmp_path, T0 + timedelta(hours=self.CADENCE_HOURS - 1), 'mid'),
            )

        [outcome] = filed.outcomes
        assert (outcome.state, outcome.state.settled) == (FilingState.NOT_YET_FILED, False)
        assert _key(row) in read_run_record(tmp_path, Instrument.COST_CLASS_CADENCE).dropped

    @pytest.mark.asyncio
    async def test_a_lapsed_drop_reads_as_not_yet_filed_when_the_lookup_is_unanswered(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = self._growth_row()
        fake.script_next_ticket(_key(row), {'status': 'refused', 'reason': 'premise_cancelled'})
        with fake.serve() as server:
            await self._file(server.url, [row], self._cadence_run(tmp_path, T0, 'week-1'))
        assert _key(row) in read_run_record(tmp_path, Instrument.COST_CLASS_CADENCE).dropped

        with refused_port() as port:
            filed = await self._file(
                f'http://127.0.0.1:{port}', [row],
                self._cadence_run(tmp_path, T0 + timedelta(hours=self.CADENCE_HOURS), 'week-2'),
            )

        [outcome] = filed.outcomes
        assert (outcome.state, outcome.state.settled) == (FilingState.NOT_YET_FILED, False)
        assert _key(row) not in read_run_record(tmp_path, Instrument.COST_CLASS_CADENCE).dropped

    @pytest.mark.asyncio
    async def test_an_open_carrier_past_the_first_lookup_page_keeps_the_key(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = self._growth_row()
        for _ in range(51):
            fake.seed('done', {'x_finding_key': [_key(row)]})
        open_carrier = fake.seed('pending', {'x_finding_key': [_key(row)]})

        with fake.serve() as server:
            filed = await self._file(server.url, [row], self._cadence_run(tmp_path, T0))

        [keyed] = filed.of(FilingState.ALREADY_KEYED)
        assert keyed.task_id == open_carrier
        assert fake.calls('submit_task') == ()

    @pytest.mark.asyncio
    async def test_a_refiled_key_supersedes_the_newest_done_carrier_past_the_first_page(
        self, tmp_path: Path,
    ) -> None:
        fake = FakeTaskServer()
        row = self._growth_row()
        done = [fake.seed('done', {'x_finding_key': [_key(row)]}) for _ in range(51)]

        with fake.serve() as server:
            filed = await self._file(server.url, [row], self._cadence_run(tmp_path, T0))

        [outcome] = filed.of(FilingState.FILED)
        assert fake.task(str(outcome.task_id))['metadata']['x_supersedes_task'] == done[50]

    @pytest.mark.asyncio
    async def test_a_lookup_that_claims_more_carriers_than_it_serves_files_nothing(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = self._growth_row()
        fake.claim_more_carriers()

        with fake.serve() as server:
            filed = await self._file(server.url, [row], self._cadence_run(tmp_path, T0))

        assert filed.server_answered is False
        assert filed.lookup_failure is not None
        assert 'has_more' in filed.lookup_failure and _key(row) in filed.lookup_failure
        assert fake.calls('submit_task') == ()

    @pytest.mark.asyncio
    async def test_a_report_key_only_a_done_task_carries_stays_keyed(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = _row()
        done = fake.seed('done', {'x_finding_key': [_key(row)]})

        with fake.serve() as server:
            filed = await _attempt(server.url, [row], _run(tmp_path, T0))

        [keyed] = filed.of(FilingState.ALREADY_KEYED)
        assert keyed.task_id == done
        assert fake.calls('submit_task') == ()

    @pytest.mark.asyncio
    async def test_a_growth_description_uses_its_tables_labels_and_spec(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = self._growth_row(seconds=120.0)

        with fake.serve() as server:
            filed = await self._file(server.url, [row], self._cadence_run(tmp_path, T0))

        [outcome] = filed.of(FilingState.FILED)
        description = fake.task(str(outcome.task_id))['description']
        assert 'Costliest tests now: 2 (120.0 s of growth per pass)' in description
        assert 'docs/test-cost-classes.md' in description
        assert 'Tests affected' not in description and 'A7.4' not in description

    @pytest.mark.asyncio
    async def test_a_report_description_keeps_its_labels_and_spec(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = _row(seconds=7.5)

        with fake.serve() as server:
            filed = await _attempt(server.url, [row], _run(tmp_path, T0))

        [outcome] = filed.of(FilingState.FILED)
        description = fake.task(str(outcome.task_id))['description']
        assert 'Tests affected: 1 (7.5 s summed)' in description
        assert 'Spec: plans/verify-result-cache-prd-a7-per-test.md A7.4.' in description


_REIFY_UNIT = TestUnitSite('reify', TestUnitClass.RUST, 'reify-eval::harness_modal@debug')


def _divergence_row(site: TestUnitSite = _REIFY_UNIT, statement: str = 'something was not observed') -> DefectRow:
    return DefectRow(site, DefectTable.TEST_UNIT_MISSED_INPUT, (f'{site.name}$beam::cantilever',), 0.0, statement)


class TestTestUnitSites:
    @pytest.mark.parametrize('name', [
        'reify-eval::harness_modal@debug', 'scripts/check.sh', 'smoke:2', 'a::b::c', 'odd\\name ', 'two words',
    ])
    def test_every_name_a_program_a_script_or_a_command_may_have_makes_an_anchor(self, name: str) -> None:
        site = TestUnitSite('reify', TestUnitClass.GUI, name)

        assert site.anchor.startswith('test-unit:reify/')
        assert row_key(_divergence_row(site), RULE) == finding_key('repo', site.anchor, 'kind:test-unit-missed-input')

    def test_the_project_the_class_and_the_name_each_tell_two_sites_apart(self) -> None:
        sites = [
            _REIFY_UNIT, dataclasses.replace(_REIFY_UNIT, project='autotrade'),
            dataclasses.replace(_REIFY_UNIT, unit_class=TestUnitClass.INFRA),
            dataclasses.replace(_REIFY_UNIT, name='reify-eval@debug'),
        ]

        assert len({row_key(_divergence_row(site), RULE) for site in sites}) == len(sites)

    def test_a_storm_is_one_site_per_project_class_and_day(self) -> None:
        site = TestUnitDaySite('reify', TestUnitClass.RUST, date(2026, 12, 25))
        others = [
            dataclasses.replace(site, project='autotrade'), dataclasses.replace(site, unit_class=TestUnitClass.INFRA),
            dataclasses.replace(site, day=date(2026, 12, 26)),
        ]

        assert len({one.anchor for one in (site, *others)}) == 4

    def test_a_code_site_does_not_take_a_test_units_prefix(self) -> None:
        with pytest.raises(ValueError, match='test-unit:'):
            CodeSite('test-unit:reify/scripts/check.sh')


class TestTestUnitDivergences:
    """The dispatcher's two instruments: one for the kinds that are dark-factory's, one for the project's."""

    @staticmethod
    def _divergence_run(tmp_path: Path, at: datetime = T0, run_id: str = 'verify-run-1') -> FilingRun:
        """A run of reify's dispatcher that files into dark-factory."""
        return FilingRun(
            project_root=tmp_path / 'reify', instrument=Instrument.TEST_UNITS_CACHE, run_id=run_id, at=at,
            area_rule=RULE, filed_into=tmp_path / 'dark-factory',
        )

    async def _file(self, url: str, rows: Sequence[DefectRow], run: FilingRun, cap: int = CAP) -> Filed:
        return await file_rows(url, rows, cap=cap, since_last_filing_hours=WINDOW_HOURS, run=run)

    @pytest.mark.asyncio
    async def test_a_task_goes_into_the_other_project_and_the_run_record_stays_in_its_own(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row, run = _divergence_row(), self._divergence_run(tmp_path)

        with fake.serve() as server:
            filed = await self._file(server.url, [row], run)

        [outcome] = filed.of(FilingState.FILED)
        [task] = fake.created_tasks(str(tmp_path / 'dark-factory'))
        assert task['id'] == outcome.task_id
        assert task['metadata'] == {
            'x_finding_key': [_key(row)], 'x_finding_run': 'verify-run-1', 'source': 'verify-units-cache',
            'filed_from_project': 'reify',
        }
        assert {arguments['project_root'] for arguments in fake.calls()} == {str(tmp_path / 'dark-factory')}
        assert run_record_path(tmp_path / 'reify', Instrument.TEST_UNITS_CACHE).is_file()
        assert not (tmp_path / 'dark-factory').exists()

    @pytest.mark.asyncio
    async def test_a_task_filed_into_its_own_project_names_no_other_and_no_seconds(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = dataclasses.replace(_divergence_row(), table=DefectTable.TEST_UNIT_UNSTABLE_RESULT)
        run = FilingRun(
            project_root=tmp_path / 'reify', instrument=Instrument.TEST_UNITS_PROJECT, run_id='verify-run-1', at=T0,
            area_rule=RULE,
        )

        with fake.serve() as server:
            await self._file(server.url, [row], run)

        [task] = fake.created_tasks(str(tmp_path / 'reify'))
        assert 'filed_from_project' not in task['metadata']
        assert 'Pinned: 1\n- `reify-eval::harness_modal@debug$beam::cantilever`' in task['description']
        assert 'Spec: plans/verify-result-cache-prd-a8-recorded-runs.md A8.6' in task['description']

    @pytest.mark.parametrize(('instrument', 'filed_into'), [
        (Instrument.TEST_UNITS_CACHE, None), (Instrument.TEST_UNITS_PROJECT, 'dark-factory'),
    ])
    def test_a_run_names_another_root_exactly_when_its_instrument_files_into_dark_factory(
        self, tmp_path: Path, instrument: Instrument, filed_into: str | None,
    ) -> None:
        with pytest.raises(ValueError, match=instrument.value):
            FilingRun(
                project_root=tmp_path / 'reify', instrument=instrument, run_id='verify-run-1', at=T0, area_rule=RULE,
                filed_into=None if filed_into is None else tmp_path / filed_into,
            )

    def test_the_cache_side_files_into_dark_factory_and_every_other_instrument_into_its_project(self) -> None:
        assert {i for i in Instrument if i.files_into is TaskStore.DARK_FACTORY} == {Instrument.TEST_UNITS_CACHE}

    @pytest.mark.parametrize('closed', sorted(TERMINAL))
    @pytest.mark.asyncio
    async def test_a_key_only_closed_tasks_carry_is_filed_again_superseding_the_newest(
        self, tmp_path: Path, closed: TaskStatus,
    ) -> None:
        fake = FakeTaskServer()
        row = _divergence_row()
        fake.seed('done', {'x_finding_key': [_key(row)]})
        newest = fake.seed(closed, {'x_finding_key': [_key(row)]})

        with fake.serve() as server:
            filed = await self._file(server.url, [row], self._divergence_run(tmp_path))

        [outcome] = filed.of(FilingState.FILED)
        assert fake.task(str(outcome.task_id))['metadata']['x_supersedes_task'] == newest

    @pytest.mark.parametrize('closed', sorted(TERMINAL))
    @pytest.mark.asyncio
    async def test_a_task_it_filed_and_that_closed_since_does_not_settle_the_key(
        self, tmp_path: Path, closed: TaskStatus,
    ) -> None:
        fake = FakeTaskServer()
        row = _divergence_row()

        with fake.serve() as server:
            first = await self._file(server.url, [row], self._divergence_run(tmp_path))
            [filed_first] = first.of(FilingState.FILED)
            fake.set_status(str(filed_first.task_id), closed)
            second = await self._file(server.url, [row], self._divergence_run(tmp_path, T0 + timedelta(hours=1)))

        [filed_second] = second.of(FilingState.FILED)
        assert filed_second.task_id != filed_first.task_id
        assert fake.task(str(filed_second.task_id))['metadata']['x_supersedes_task'] == filed_first.task_id

    @pytest.mark.parametrize('closed', sorted(TERMINAL))
    @pytest.mark.asyncio
    async def test_a_task_filed_and_closed_between_two_attempts_is_told_once_and_then_frees_the_key(
        self, tmp_path: Path, closed: TaskStatus,
    ) -> None:
        fake = FakeTaskServer()
        row = _divergence_row()
        fake.script_next_ticket(_key(row), {'status': 'pending', 'reason': 'wait_timeout'}, {'status': 'created'})

        with fake.serve() as server:
            await self._file(server.url, [row], self._divergence_run(tmp_path))
            [first_task] = fake.curate()
            fake.set_status(first_task, closed)
            told, after = [
                await self._file(server.url, [row], self._divergence_run(tmp_path, T0 + timedelta(hours=hours)))
                for hours in (1, 2)
            ]

        assert [outcome.task_id for outcome in told.of(FilingState.FILED)] == [first_task]
        [filed] = after.of(FilingState.FILED)
        assert fake.task(str(filed.task_id))['metadata']['x_supersedes_task'] == first_task

    @pytest.mark.defect('review:15452:b5ac5086fc54')
    @pytest.mark.parametrize('decided', ['before the other rows attempt', 'when that attempt reads the ticket'])
    @pytest.mark.asyncio
    async def test_an_awaited_key_is_told_its_task_though_an_attempt_with_other_rows_came_first(
        self, tmp_path: Path, decided: str,
    ) -> None:
        fake = FakeTaskServer()
        _, [row, other] = self._covered_rows()
        fake.script_next_ticket(_key(row), {'status': 'pending', 'reason': 'wait_timeout'}, {'status': 'created'})

        with fake.serve() as server:
            await self._file(server.url, [row], self._divergence_run(tmp_path))
            if decided == 'before the other rows attempt':
                fake.curate()
            await self._file(
                server.url, [other],
                dataclasses.replace(self._divergence_run(tmp_path), awaited=frozenset({_key(row), _key(other)})))
            [task, _] = fake.created_tasks()
            fake.set_status(task['id'], 'done')
            told = await self._file(server.url, [row], self._divergence_run(tmp_path, T0 + timedelta(hours=1)))

        assert [outcome.task_id for outcome in told.of(FilingState.FILED)] == [task['id']]
        assert read_run_record(tmp_path / 'reify', Instrument.TEST_UNITS_CACHE).tickets == {}

    @pytest.mark.defect('review:15452:b5ac5086fc54')
    @pytest.mark.asyncio
    async def test_only_an_awaited_key_keeps_its_place_among_the_two_submissions_when_it_is_not_offered(
        self, tmp_path: Path,
    ) -> None:
        fake = FakeTaskServer()
        _, [awaited, gone, other] = self._covered_rows(3)
        for row in (awaited, gone):
            fake.script_next_ticket(_key(row), {'status': 'failed', 'reason': 'server_restart'})

        with fake.serve() as server:
            await self._file(server.url, [awaited, gone], self._divergence_run(tmp_path))
            await self._file(
                server.url, [other],
                dataclasses.replace(self._divergence_run(tmp_path), awaited=frozenset({_key(awaited)})))

        tickets = read_run_record(tmp_path / 'reify', Instrument.TEST_UNITS_CACHE).tickets
        assert {key: (entry.ticket, entry.submits) for key, entry in tickets.items()} == {_key(awaited): (None, 1)}

    def test_only_a_caller_that_follows_its_tasks_awaits_keys(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match='awaited'):
            dataclasses.replace(_run(tmp_path, T0), awaited=frozenset({'fk-aaaaaaaaaaaa'}))

    @staticmethod
    def _covered_rows(count: int = 2) -> tuple[DefectRow, list[DefectRow]]:
        """A day's summary row, and the *count* rows whose keys it covers."""
        rows = [_divergence_row(dataclasses.replace(_REIFY_UNIT, name=f'scripts/{n}.sh')) for n in range(count)]
        summary = DefectRow(
            TestUnitDaySite('reify', TestUnitClass.RUST, T0.date()), DefectTable.TEST_UNIT_CACHE_STORM,
            ('scripts/0.sh', 'scripts/1.sh'), 0.0, 'more than the day has tasks for',
            covers=tuple(_key(row) for row in rows), details='- scripts/0.sh\n- scripts/1.sh',
        )
        return summary, rows

    @pytest.mark.asyncio
    async def test_a_row_files_the_keys_it_covers_and_its_details_with_its_task(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        summary, rows = self._covered_rows()

        with fake.serve() as server:
            await self._file(server.url, [summary], self._divergence_run(tmp_path))

        [task] = fake.created_tasks()
        assert task['metadata']['x_finding_key'] == [_key(summary), *map(_key, rows)]
        assert task['details'] == '- scripts/0.sh\n- scripts/1.sh'
        assert fake.calls('update_task') == ()

    @pytest.mark.asyncio
    async def test_covered_rows_follow_the_covering_rows_ticket_whichever_attempt_reads_it(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        summary, rows = self._covered_rows()
        target = fake.seed('pending', {'x_finding_key': ['fk-aaaaaaaaaaaa']}, details='another plan')
        undecided = {'status': 'pending', 'reason': 'wait_timeout'}
        fake.script_next_ticket(_key(summary), undecided, undecided, {'status': 'combined', 'task_id': target})

        with fake.serve() as server:
            await self._file(server.url, [summary], self._divergence_run(tmp_path))
            waiting, filed = [
                await self._file(server.url, rows, self._divergence_run(tmp_path, T0 + timedelta(hours=hours)))
                for hours in (24, 25)
            ]

        assert [outcome.state for outcome in waiting.outcomes] == [FilingState.AWAITING_TICKET] * 2
        assert [(outcome.state, outcome.task_id) for outcome in filed.outcomes] == [(FilingState.FILED, target)] * 2
        assert set(fake.task(target)['metadata']['x_finding_key']) == {
            'fk-aaaaaaaaaaaa', _key(summary), *map(_key, rows)}
        assert fake.task(target)['details'] == 'another plan\n\n- scripts/0.sh\n- scripts/1.sh'
        assert len(fake.calls('submit_task')) == 1
        assert len(fake.calls('resolve_ticket')) == 3

    @pytest.mark.defect('review:15452:bcce20b45bcd')
    @pytest.mark.parametrize('closed', sorted(TERMINAL))
    @pytest.mark.asyncio
    async def test_a_closed_task_the_ticket_was_folded_into_is_told_and_left_unwritten(
        self, tmp_path: Path, closed: TaskStatus,
    ) -> None:
        fake = FakeTaskServer()
        summary, rows = self._covered_rows()
        target = fake.seed(closed, {'x_finding_key': ['fk-aaaaaaaaaaaa']}, details='another plan')
        before = fake.task(target)
        fake.script_next_ticket(_key(summary), {'status': 'combined', 'task_id': target})

        with fake.serve() as server:
            filed = await self._file(server.url, [summary], self._divergence_run(tmp_path))

        assert [(outcome.state, outcome.task_id) for outcome in filed.outcomes] == [(FilingState.FILED, target)]
        assert fake.task(target) == before
        assert fake.calls('update_task') == ()

    @pytest.mark.asyncio
    async def test_a_dropped_ticket_drops_what_its_row_covers_until_the_drop_lapses(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        summary, rows = self._covered_rows()
        fake.script_next_ticket(_key(summary), {'status': 'refused', 'reason': 'premise_cancelled'})

        with fake.serve() as server:
            await self._file(server.url, [summary], self._divergence_run(tmp_path))
            states = [
                {outcome.state for outcome in (
                    await self._file(server.url, rows, self._divergence_run(tmp_path, T0 + timedelta(hours=hours)))
                ).outcomes}
                for hours in (23, 24)
            ]

        assert states == [{FilingState.NOT_YET_FILED}, {FilingState.FILED}]

    @pytest.mark.asyncio
    async def test_a_row_beside_one_that_covers_it_is_refused_before_any_call(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        summary, rows = self._covered_rows()

        with fake.serve() as server, pytest.raises(ValueError, match=_key(rows[0])):
            await self._file(server.url, [summary, rows[0]], self._divergence_run(tmp_path))

        assert fake.calls() == ()

    @pytest.mark.asyncio
    async def test_attempts_of_one_day_each_file_up_to_the_cap_their_caller_gives(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        rows = [_divergence_row(dataclasses.replace(_REIFY_UNIT, name=f'scripts/{n}.sh')) for n in range(4)]

        with fake.serve() as server:
            first = await self._file(server.url, rows[:1], self._divergence_run(tmp_path), cap=3)
            second = await self._file(
                server.url, rows, self._divergence_run(tmp_path, T0 + timedelta(minutes=1)), cap=2)

        assert (first.submitted, second.submitted) == (1, 2)
        [left_out] = second.of(FilingState.NOT_YET_FILED)
        assert left_out.over_cap
        assert not any(outcome.over_cap for outcome in second.outcomes if outcome is not left_out)

    @pytest.mark.asyncio
    async def test_a_row_whose_submission_got_no_ticket_is_not_over_the_cap(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        fake.refuse_next('submit_task')

        with fake.serve() as server:
            filed = await self._file(server.url, [_divergence_row()], self._divergence_run(tmp_path))

        [outcome] = filed.outcomes
        assert (outcome.state, outcome.over_cap) == (FilingState.NOT_YET_FILED, False)
        assert filed.unticketed == 1

    @pytest.mark.asyncio
    async def test_a_row_outside_a_shut_window_is_not_over_the_cap(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        rows = _numbered_rows(2)

        with fake.serve() as server:
            await _attempt(server.url, rows[:1], _run(tmp_path, T0))
            filed = await _attempt(server.url, rows, _run(tmp_path, T0 + timedelta(hours=1)))

        [waiting] = filed.of(FilingState.NOT_YET_FILED)
        assert not waiting.over_cap

    @pytest.mark.asyncio
    async def test_a_dropped_key_is_offered_again_a_day_later(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = _divergence_row()
        fake.script_next_ticket(_key(row), {'status': 'refused', 'reason': 'premise_cancelled'})

        with fake.serve() as server:
            states = [
                [outcome.state for outcome in (
                    await self._file(server.url, [row], self._divergence_run(tmp_path, T0 + timedelta(hours=hours)))
                ).outcomes]
                for hours in (0, 23, 24)
            ]

        assert states == [[FilingState.DROPPED], [FilingState.NOT_YET_FILED], [FilingState.FILED]]


class TestSettled:
    """FilingState.settled is the filer's contract for which rows an instrument must offer again."""

    def test_a_row_is_settled_once_a_task_carries_its_key_or_the_curator_dropped_it(self) -> None:
        assert {state: state.settled for state in FilingState} == {
            FilingState.FILED: True,
            FilingState.ALREADY_KEYED: True,
            FilingState.DROPPED: True,
            FilingState.HELD: False,
            FilingState.NOT_YET_FILED: False,
            FilingState.AWAITING_TICKET: False,
        }

    @pytest.mark.asyncio
    async def test_the_filed_row_is_settled_and_the_row_over_the_cap_is_not(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        larger, smaller = _largest(_numbered_rows(2), 2)

        with fake.serve() as server:
            filed = await file_rows(
                server.url, [smaller, larger], cap=1, since_last_filing_hours=WINDOW_HOURS, run=_run(tmp_path, T0),
            )

        settled = {outcome.key: outcome.state.settled for outcome in filed.outcomes}
        assert settled == {_key(larger): True, _key(smaller): False}

    @pytest.mark.asyncio
    async def test_a_ticket_freed_for_resubmission_is_not_settled(self, tmp_path: Path) -> None:
        fake = FakeTaskServer()
        row = _numbered_rows(1)[0]
        fake.script_next_ticket(_key(row), {'status': 'failed', 'reason': 'server_restart'})

        with fake.serve() as server:
            filed = await file_rows(
                server.url, [row], cap=1, since_last_filing_hours=WINDOW_HOURS, run=_run(tmp_path, T0),
            )

        [outcome] = filed.outcomes
        assert (outcome.state, outcome.state.settled) == (FilingState.NOT_YET_FILED, False)
