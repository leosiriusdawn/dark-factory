"""The harness-gate would-take observer: allowlist, full-gate record, classifier and recorder."""
from __future__ import annotations

from pathlib import Path

from _harness_gate_fixtures import write_manifest

from orchestrator.merge_lane.harness_gate_would_take import (
    MANIFEST_PATH,
    HarnessAllowlist,
    load_allowlist,
)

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
        assert MANIFEST_PATH == Path('scripts/harness-lane-paths.txt')
        assert load_allowlist(tmp_path) is None
        write_manifest(tmp_path, ['scripts/*', '!*.rs'])
        assert load_allowlist(tmp_path) == HarnessAllowlist(include=('scripts/*',), exclude=('*.rs',))
