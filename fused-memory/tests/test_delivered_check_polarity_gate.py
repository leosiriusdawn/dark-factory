"""Tests for fused_memory.middleware.delivered_check_polarity_gate (task 6035).

The gate turns a write's ``metadata.delivered_checks`` into a polarity
rejection or warnings. The rules themselves are
``shared.delivered_check_polarity``'s and are tested in shared/tests; these
tests pin what each write path judges, against a real git root whose
``main`` holds ``src/seeded.py``.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from _fm_git_repos import _init_single_commit_repo
from fused_memory.middleware.delivered_check_polarity_gate import (
    PolarityVerdict,
    gate_submission,
    lint_checks,
    with_polarity_warnings,
)

pytestmark = pytest.mark.medium

_SEEDED = 'class AlreadyLandedSymbol:\n    pass\n\n\nWidelyUsedSymbol = 1\n'


@pytest.fixture
def seeded_root(tmp_path: Path) -> Path:
    root = tmp_path / 'repo'
    (root / 'src').mkdir(parents=True)
    _init_single_commit_repo(root, {'src/seeded.py': _SEEDED}, 'seed')
    return root


@pytest.fixture
def non_git_root(tmp_path: Path) -> Path:
    root = tmp_path / 'not-a-repo'
    root.mkdir()
    return root


def _check(name: str = 'cap', pattern: str = 'BrandNewSymbol', **overrides: object) -> dict:
    return {
        'name': name,
        'kind': 'grep',
        'pattern': pattern,
        'expect': 'present',
        'paths': ['src/'],
        **overrides,
    }


_VACUOUS = _check('landed', 'AlreadyLandedSymbol')


class TestLintChecks:
    @pytest.mark.asyncio
    async def test_no_checks_is_a_clean_verdict(self, non_git_root):
        verdict = await lint_checks([], files=[], project_root=str(non_git_root), task_id='42')

        assert verdict == PolarityVerdict()

    @pytest.mark.asyncio
    async def test_a_vacuous_check_is_a_rejection_naming_the_task(self, seeded_root):
        verdict = await lint_checks(
            [_VACUOUS], files=['src/seeded.py'], project_root=str(seeded_root), task_id='42'
        )

        assert verdict.rejection is not None
        assert verdict.rejection['error_type'] == 'DeliveredCheckPolarityViolation'
        assert '(task 42)' in verdict.rejection['error']

    @pytest.mark.asyncio
    async def test_a_forward_looking_check_is_clean(self, seeded_root):
        verdict = await lint_checks(
            [_check()], files=['src/seeded.py'], project_root=str(seeded_root), task_id='42'
        )

        assert verdict == PolarityVerdict()

    @pytest.mark.asyncio
    async def test_an_unevaluable_check_is_an_errored_warning(self, non_git_root):
        verdict = await lint_checks(
            [_check()], files=[], project_root=str(non_git_root), task_id='42'
        )

        assert verdict.rejection is None
        [warning] = verdict.warnings
        assert {k: v for k, v in warning.items() if k != 'message'} == {
            'task_id': '42',
            'name': 'cap',
            'code': 'unevaluable',
            'severity': 'errored',
        }
        assert warning['message']


class TestGateSubmission:
    @pytest.mark.asyncio
    async def test_planning_mode_is_left_to_the_commit_and_release_gates(self, seeded_root):
        verdict = await gate_submission(
            {'delivered_checks': [_VACUOUS]}, project_root=str(seeded_root), planning_mode=True
        )

        assert verdict == PolarityVerdict()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('encode', [lambda m: m, json.dumps], ids=['dict', 'json-string'])
    async def test_a_curator_submission_with_a_vacuous_check_is_rejected(
        self, seeded_root, encode
    ):
        verdict = await gate_submission(
            encode({'delivered_checks': [_VACUOUS]}),
            project_root=str(seeded_root),
            planning_mode=False,
        )

        assert verdict.rejection is not None
        assert verdict.rejection['error_type'] == 'DeliveredCheckPolarityViolation'
        assert '(task' not in verdict.rejection['error']

    @pytest.mark.asyncio
    async def test_declared_files_come_from_the_submitted_metadata(self, seeded_root):
        metadata = {
            'files': ['src/zeta_strand.py'],
            'delivered_checks': [_check('strand', 'zeta_strand')],
        }

        verdict = await gate_submission(
            metadata, project_root=str(seeded_root), planning_mode=False
        )

        assert verdict.rejection is not None
        assert [c['code'] for c in verdict.rejection['checks']] == ['filename_shaped']

    @pytest.mark.asyncio
    async def test_metadata_without_delivered_checks_is_clean(self, seeded_root):
        verdict = await gate_submission(
            {'files': ['src/seeded.py']}, project_root=str(seeded_root), planning_mode=False
        )

        assert verdict == PolarityVerdict()


_WARNING = {
    'task_id': None,
    'name': 'cap',
    'code': 'unevaluable',
    'severity': 'errored',
    'message': 'could not be evaluated',
}


class TestWithPolarityWarnings:
    def test_warnings_are_attached_as_a_list(self):
        result = with_polarity_warnings({'ticket': 'tkt_1'}, PolarityVerdict(warnings=(_WARNING,)))

        assert result == {'ticket': 'tkt_1', 'delivered_check_warnings': [_WARNING]}

    def test_a_verdict_without_warnings_leaves_the_result_alone(self):
        result = {'success': True}

        assert with_polarity_warnings(result, PolarityVerdict()) is result

    @pytest.mark.parametrize(
        'result',
        [
            pytest.param({'error': 'boom', 'error_type': 'X'}, id='error-dict'),
            pytest.param(['not', 'a', 'dict'], id='non-dict'),
            pytest.param(None, id='none'),
        ],
    )
    def test_an_error_or_non_dict_result_is_left_alone(self, result):
        assert with_polarity_warnings(result, PolarityVerdict(warnings=(_WARNING,))) is result
