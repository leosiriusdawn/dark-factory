"""The defect-row filing helper: keys, severities and row checks, then whole attempts over a fake task server."""

from __future__ import annotations

from pathlib import Path

import pytest
from shared.finding_key import finding_key

from orchestrator.verify_cache.defect_filing import (
    ChildReadSite,
    CodeSite,
    DefectRow,
    DefectTable,
    Instrument,
    Severity,
    row_key,
    run_record_path,
    severity_of,
)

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
        '',
    ])
    def test_an_anchor_outside_the_code_site_form_is_refused(self, anchor: str) -> None:
        with pytest.raises(ValueError) as refusal:
            CodeSite(anchor)

        assert repr(anchor) in str(refusal.value)


class TestChildReadSiteRefusals:
    @pytest.mark.parametrize(('program', 'path', 'named'), [
        ('', '~/.gitconfig', "''"),
        ('git:x', '~/.gitconfig', "'git:x'"),
        ('my git', '~/.gitconfig', "'my git'"),
        ('git', '', "''"),
        ('git', '42', "'child:git:42'"),
        ('git', '~/.gitconfig ', "'child:git:~/.gitconfig '"),
    ])
    def test_a_site_whose_anchor_is_not_reproducible_is_refused(
        self, program: str, path: str, named: str,
    ) -> None:
        with pytest.raises(ValueError) as refusal:
            ChildReadSite(program=program, path=path)

        assert named in str(refusal.value)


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
        ]

    def test_the_run_record_is_one_file_per_instrument_under_data(self, tmp_path: Path) -> None:
        assert run_record_path(tmp_path, Instrument.REPORT) == (
            tmp_path / 'data' / 'verify_cache' / 'defect_filing' / 'verify-cache-report.json'
        )
