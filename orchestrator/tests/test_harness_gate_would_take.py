"""The harness-gate would-take observer: allowlist, full-gate record, classifier and recorder."""
from __future__ import annotations

import dataclasses
import json
from pathlib import Path

from _harness_gate_fixtures import write_manifest

from orchestrator.merge_lane.harness_gate_would_take import (
    LIST_CAP,
    MANIFEST_PATH,
    HarnessAllowlist,
    RedClass,
    full_gate_record,
    load_allowlist,
)
from orchestrator.verify import VerifyResult

_HARNESS_GLOBS = ('tests/infra/*', 'scripts/*', 'hooks/*')


class TestHarnessAllowlist:
    def test_comments_blanks_and_whitespace_are_ignored(self) -> None:
        allowlist = HarnessAllowlist.parse('# a comment\n\n   \n  scripts/*  \n\t# indented comment\n')
        assert allowlist.include == ('scripts/*',)
        assert allowlist.exclude == ()

    def test_plain_lines_are_includes_whose_star_crosses_slashes(self) -> None:
        allowlist = HarnessAllowlist.parse('\n'.join(_HARNESS_GLOBS))
        assert allowlist.admits('tests/infra/test_x.sh')
        assert allowlist.admits('scripts/a/b.py')
        assert allowlist.admits('hooks/pre-commit')

    def test_an_exclusion_beats_any_inclusion(self) -> None:
        allowlist = HarnessAllowlist.parse('scripts/*\n!*.rs\n')
        assert not allowlist.admits('scripts/gen.rs')
        assert allowlist.admits('scripts/x.sh')

    def test_exclusion_whitespace_after_the_bang_is_stripped(self) -> None:
        allowlist = HarnessAllowlist.parse('scripts/*\n!  *.rs\n')
        assert allowlist.exclude == ('*.rs',)

    def test_a_path_matching_no_include_is_not_admitted(self) -> None:
        allowlist = HarnessAllowlist.parse('\n'.join(_HARNESS_GLOBS))
        assert not allowlist.admits('crates/reify-eval/src/lib.rs')
        assert not allowlist.admits('docs/x.md')

    def test_matching_is_case_sensitive(self) -> None:
        assert not HarnessAllowlist.parse('scripts/*').admits('Scripts/x.sh')

    def test_an_empty_or_comments_only_manifest_admits_nothing(self) -> None:
        for text in ('', '# only a comment\n\n'):
            allowlist = HarnessAllowlist.parse(text)
            assert not allowlist.admits('scripts/x.sh')
            assert not allowlist.admits('.gitignore')

    def test_a_literal_root_config_file_is_admitted(self) -> None:
        allowlist = HarnessAllowlist.parse('.gitignore\nscripts/*\n')
        assert allowlist.admits('.gitignore')
        assert not allowlist.admits('Cargo.toml')

    def test_include_and_exclude_keep_file_order(self) -> None:
        allowlist = HarnessAllowlist.parse('hooks/*\n!*.rs\nscripts/*\n!*.ts\ntests/infra/*\n')
        assert allowlist.include == ('hooks/*', 'scripts/*', 'tests/infra/*')
        assert allowlist.exclude == ('*.rs', '*.ts')

    def test_load_allowlist_reads_the_manifest_only_when_present(self, tmp_path: Path) -> None:
        assert Path('scripts/harness-lane-paths.txt') == MANIFEST_PATH
        assert load_allowlist(tmp_path) is None
        write_manifest(tmp_path, ['scripts/*', '!*.rs'])
        assert load_allowlist(tmp_path) == HarnessAllowlist(include=('scripts/*',), exclude=('*.rs',))


def _nextest_line(verdict: str, test: str, index: int = 3) -> str:
    return f'        {verdict} [   1.200s] ({index:>3}/250) reify-eval::harness_engine {test}'


_RED = VerifyResult(
    passed=False, test_output='', lint_output='', type_output='', summary='red', category='test_failure',
)


def _red(**overrides: object) -> VerifyResult:
    return dataclasses.replace(_RED, **overrides)


def _record(verdict: VerifyResult) -> dict[str, object]:
    return full_gate_record(verdict, runner='local', duration_ms=1234)


class TestFullGateRecord:
    def test_a_passed_verdict_is_green_and_carries_runner_and_duration(self) -> None:
        verdict = VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='ok')
        record = full_gate_record(verdict, runner='laptop', duration_ms=42)
        assert record['red_class'] == 'green'
        assert record['passed'] is True
        assert record['nextest_failures'] == []
        assert record['run_all_failures'] == []
        assert record['runner'] == 'laptop'
        assert record['duration_ms'] == 42

    def test_nextest_fail_or_timeout_lines_are_skipped_class(self) -> None:
        output = '\n'.join([
            _nextest_line('FAIL', 'some::test'),
            _nextest_line('TIMEOUT', 'slow::test', 4),
            _nextest_line('PASS', 'ok::test', 5),
        ])
        record = _record(_red(test_output=output))
        assert record['red_class'] == RedClass.SKIPPED_CLASS.value
        assert record['nextest_failures'] == [
            'reify-eval::harness_engine slow::test',
            'reify-eval::harness_engine some::test',
        ]
        assert record['nextest_failure_count'] == 2
        assert record['run_all_failures'] == []

    def test_a_run_all_marker_alone_is_run_class(self) -> None:
        record = _record(_red(test_output='=== FAILED: test_a.sh test_b.sh ===\nFAILED test_a.sh test_b.sh\n'))
        assert record['red_class'] == 'run_class'
        assert record['run_all_failures'] == ['test_a.sh', 'test_b.sh']

    def test_the_run_all_channel_wins_over_an_empty_output(self) -> None:
        record = _record(_red(test_output='', run_all_failed_members=['test_c.sh']))
        assert record['red_class'] == 'run_class'
        assert record['run_all_failures'] == ['test_c.sh']

    def test_nextest_failures_beside_run_all_members_are_skipped_class(self) -> None:
        output = f"{_nextest_line('FAIL', 'some::test')}\nFAILED test_a.sh\n"
        record = _record(_red(test_output=output))
        assert record['red_class'] == 'skipped_class'
        assert record['run_all_failures'] == ['test_a.sh']

    def test_a_red_naming_no_failure_is_undetermined(self) -> None:
        reds = [
            _red(lint_output='clippy: error', category='lint_failure'),
            _red(timed_out=True, category='timeout'),
            _red(test_output='FAILED a.sh (partial)\n'),
        ]
        for verdict in reds:
            record = _record(verdict)
            assert record['red_class'] == 'undetermined'
            assert record['nextest_failures'] == []
            assert record['run_all_failures'] == []

    def test_verdict_facts_are_copied_verbatim(self) -> None:
        verdict = _red(
            category='test_failure', timed_out=True, test_leg_failed=True,
            archive_log_paths=['/archive/a.log'], failing_leg_categories=['test'],
        )
        record = _record(verdict)
        assert record['category'] == 'test_failure'
        assert record['timed_out'] is True
        assert record['test_leg_failed'] is True
        assert record['archive_log_paths'] == ['/archive/a.log']
        assert record['failing_leg_categories'] == ['test']
        assert record['breadth'] == 'whole_tree'
        assert _record(_red())['failing_leg_categories'] is None

    def test_nextest_failures_are_capped_while_the_count_is_true(self) -> None:
        total = LIST_CAP + 5
        output = '\n'.join(_nextest_line('FAIL', f't{n:04d}::test', n) for n in range(total))
        record = _record(_red(test_output=output))
        failures = record['nextest_failures']
        assert isinstance(failures, list)
        assert len(failures) == LIST_CAP
        assert record['nextest_failure_count'] == total

    def test_the_record_is_json_native(self) -> None:
        record = _record(_red(test_output=_nextest_line('FAIL', 'some::test'), failing_leg_categories=['test']))
        assert json.loads(json.dumps(record)) == record
        assert type(record['red_class']) is str
