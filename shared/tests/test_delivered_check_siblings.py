"""``shared.delivered_check_siblings``: what other open tasks' delivered_checks promise to remove.

Pure: no git. The claims are read only from siblings' PRODUCER ``expect=absent`` descriptors,
because ``metadata.files`` carries no delete declaration (docs/task-authoring.md §3.3).
"""

from __future__ import annotations

from typing import Any

import pytest

from shared.delivered_check_siblings import SiblingClaims, sibling_claims


def _path_absent(*paths: str, **overrides: Any) -> dict[str, Any]:
    return {'name': 'gone', 'kind': 'path', 'expect': 'absent', 'paths': list(paths), **overrides}


def _grep_absent(pattern: str, *paths: str, **overrides: Any) -> dict[str, Any]:
    return {
        'name': 'retired',
        'kind': 'grep',
        'expect': 'absent',
        'pattern': pattern,
        'paths': list(paths),
        **overrides,
    }


class TestPathDeletion:
    def test_a_path_absent_check_deletes_and_retires_its_path(self):
        claims = sibling_claims([(12, [_path_absent('src/doomed.py')])])

        assert claims.deleting('src/doomed.py') == ('12',)
        assert claims.retiring('src/doomed.py', 'anything') == ('12',)
        assert claims.deleting('src/kept.py') == ()
        assert claims.retiring('src/kept.py', 'anything') == ()

    @pytest.mark.parametrize('entry', ['src/legacy', 'src/legacy/'])
    def test_a_directory_entry_covers_the_files_beneath_it(self, entry):
        claims = sibling_claims([(12, [_path_absent(entry)])])

        assert claims.deleting('src/legacy/old.py') == ('12',)
        assert claims.retiring('src/legacy/deep/x.py', 'line') == ('12',)
        assert claims.deleting('src/legacy_other.py') == ()

    @pytest.mark.parametrize('entry', ['src/legacy', 'src/legacy/'])
    @pytest.mark.parametrize('path', ['src/legacy', 'src/legacy/'])
    def test_a_directory_entry_covers_the_directory_however_either_is_written(
        self, entry, path
    ):
        claims = sibling_claims([(12, [_path_absent(entry)])])

        assert claims.deleting(path) == ('12',)


class TestGrepRetirement:
    def test_a_grep_absent_check_retires_matching_lines_in_its_scope(self):
        claims = sibling_claims([('13', [_grep_absent('legacy_token', 'src/a.py')])])

        assert claims.retiring('src/a.py', 'x = legacy_token') == ('13',)
        assert claims.retiring('src/a.py', 'unrelated = 1') == ()
        assert claims.retiring('src/b.py', 'legacy_token') == ()

    def test_retiring_lines_answers_each_line_as_retiring_does(self):
        claims = sibling_claims(
            [('13', [_grep_absent('legacy_token', 'src/a.py')]), (12, [_path_absent('src/a.py')])]
        )
        lines = ['x = legacy_token', 'unrelated = 1']

        assert claims.retiring_lines('src/a.py', lines) == [
            claims.retiring('src/a.py', line) for line in lines
        ]
        assert claims.retiring_lines('src/a.py', lines) == [('12', '13'), ('12',)]
        assert claims.retiring_lines('src/b.py', lines) == [(), ()]

    def test_a_grep_removes_lines_not_files(self):
        claims = sibling_claims([('13', [_grep_absent('legacy_token', 'src/a.py')])])

        assert claims.deleting('src/a.py') == ()

    def test_an_unscoped_grep_retires_a_matching_line_anywhere(self):
        claims = sibling_claims([('14', [_grep_absent('legacy_token')])])

        assert claims.retiring('any/where.py', 'legacy_token = 3') == ('14',)
        assert claims.retiring('any/where.py', 'nothing here') == ()


class TestContributesNothing:
    @pytest.mark.parametrize(
        'value',
        [
            [{**_path_absent('src/doomed.py'), 'expect': 'present'}],
            [{**_grep_absent('legacy_token'), 'expect': 'present'}],
            [{'name': 's', 'kind': 'script', 'script': 'scripts/x.sh', 'timeout_secs': 5}],
            [_path_absent('src/doomed.py', role='substrate')],
            [_grep_absent('legacy_token', role='substrate')],
            [{'kind': 'path', 'expect': 'absent', 'paths': ['src/doomed.py']}],
            [{'name': 'gone', 'expect': 'absent', 'paths': ['src/doomed.py']}],
            ['src/doomed.py', 7, None],
            _path_absent('src/doomed.py'),
            'src/doomed.py',
            None,
            [_path_absent('src/*.py')],
            [_path_absent(':(glob)src/doomed.py')],
            [_path_absent()],
            [_grep_absent(r'\<legacy_token')],
            [_grep_absent('legacy_token', 'src/*.py')],
        ],
        ids=[
            'path-present',
            'grep-present',
            'script',
            'substrate-path',
            'substrate-grep',
            'no-name',
            'no-kind',
            'non-dict-entries',
            'bare-dict-value',
            'str-value',
            'none-value',
            'glob-path',
            'magic-path',
            'no-paths',
            'untranslatable-pattern',
            'grep-glob-scope',
        ],
    )
    def test_the_value_claims_no_removal(self, value):
        claims = sibling_claims([(12, value)])

        assert claims.deleting('src/doomed.py') == ()
        assert claims.retiring('src/doomed.py', 'legacy_token') == ()
        assert claims.retiring('src/a.py', 'legacy_token') == ()


class TestIdentity:
    def test_several_siblings_come_back_sorted_and_deduplicated(self):
        claims = sibling_claims(
            [
                (30, [_path_absent('src/doomed.py')]),
                ('4', [_path_absent('src/doomed.py'), _path_absent('src')]),
                ('30', [_grep_absent('token', 'src/doomed.py')]),
            ]
        )

        assert claims.deleting('src/doomed.py') == ('30', '4')
        assert claims.retiring('src/doomed.py', 'token') == ('30', '4')

    def test_without_drops_one_task_and_leaves_the_original_unchanged(self):
        claims = sibling_claims(
            [(12, [_path_absent('src/doomed.py')]), (13, [_path_absent('src/doomed.py')])]
        )

        pruned = claims.without('12')

        assert pruned.deleting('src/doomed.py') == ('13',)
        assert claims.deleting('src/doomed.py') == ('12', '13')

    def test_the_empty_claims_answer_nothing(self):
        claims = SiblingClaims()

        assert claims.deleting('src/doomed.py') == ()
        assert claims.retiring('src/doomed.py', 'legacy_token') == ()
        assert claims.without('12').deleting('src/doomed.py') == ()
