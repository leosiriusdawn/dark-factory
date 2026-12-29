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
from unittest.mock import AsyncMock, MagicMock

import pytest
from _fm_git_repos import _init_single_commit_repo
from _polarity_check_builders import SEEDED, SEEDED_REL, VACUOUS, grep_check
from shared.delivered_check_siblings import SiblingClaims, sibling_claims

from fused_memory.backends.metadata_lookup import DEFAULT_LOOKUP_LIMIT
from fused_memory.middleware.delivered_check_polarity_gate import (
    PolarityVerdict,
    gate_release,
    gate_submission,
    gate_update,
    lint_checks,
    read_sibling_claims,
    with_polarity_warnings,
)

pytestmark = pytest.mark.medium



@pytest.fixture
def seeded_root(tmp_path: Path) -> Path:
    root = tmp_path / 'repo'
    (root / 'src').mkdir(parents=True)
    _init_single_commit_repo(root, {SEEDED_REL: SEEDED}, 'seed')
    return root


@pytest.fixture
def non_git_root(tmp_path: Path) -> Path:
    root = tmp_path / 'not-a-repo'
    root.mkdir()
    return root


class TestLintChecks:
    @pytest.mark.asyncio
    async def test_no_checks_is_a_clean_verdict(self, non_git_root):
        verdict = await lint_checks([], files=[], project_root=str(non_git_root), task_id='42')

        assert verdict == PolarityVerdict()

    @pytest.mark.asyncio
    async def test_a_vacuous_check_is_a_rejection_naming_the_task(self, seeded_root):
        verdict = await lint_checks(
            [VACUOUS], files=['src/seeded.py'], project_root=str(seeded_root), task_id='42'
        )

        assert verdict.rejection is not None
        assert verdict.rejection['error_type'] == 'DeliveredCheckPolarityViolation'
        assert '(task 42)' in verdict.rejection['error']

    @pytest.mark.asyncio
    async def test_a_forward_looking_check_is_clean(self, seeded_root):
        verdict = await lint_checks(
            [grep_check()], files=['src/seeded.py'], project_root=str(seeded_root), task_id='42'
        )

        assert verdict == PolarityVerdict()

    @pytest.mark.asyncio
    async def test_an_unevaluable_check_is_an_errored_warning(self, non_git_root):
        verdict = await lint_checks(
            [grep_check()], files=[], project_root=str(non_git_root), task_id='42'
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
            {'delivered_checks': [VACUOUS]}, project_root=str(seeded_root), planning_mode=True
        )

        assert verdict == PolarityVerdict()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('encode', [lambda m: m, json.dumps], ids=['dict', 'json-string'])
    async def test_a_curator_submission_with_a_vacuous_check_is_rejected(
        self, seeded_root, encode
    ):
        verdict = await gate_submission(
            encode({'delivered_checks': [VACUOUS]}),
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
            'delivered_checks': [grep_check('strand', 'zeta_strand')],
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

    def test_an_update_tasks_record_reply_is_a_successful_write(self):
        record = {'id': '42', 'status': 'pending'}

        result = with_polarity_warnings(record, PolarityVerdict(warnings=(_WARNING,)))

        assert result == {**record, 'delivered_check_warnings': [_WARNING]}

    @pytest.mark.parametrize(
        'result',
        [
            pytest.param({'error': 'boom', 'error_type': 'X'}, id='error-dict'),
            pytest.param(
                {'success': False, 'error_type': 'StatusWriteNotPersisted', 'message': 'lost'},
                id='success-false-without-error-key',
            ),
            pytest.param(
                {'success': False, 'results': [{'task_id': '42', 'result': {'error': 'x'}}]},
                id='failed-batch',
            ),
            pytest.param({}, id='empty-dict'),
            pytest.param(['not', 'a', 'dict'], id='non-dict'),
            pytest.param(None, id='none'),
        ],
    )
    def test_a_reply_that_is_not_a_successful_write_is_left_alone(self, result):
        """The attach rule is ``shared.mcp_envelope.write_failure_reason``'s."""
        assert with_polarity_warnings(result, PolarityVerdict(warnings=(_WARNING,))) is result


def _task(status: str, *checks: dict, files: list[str] | None = None) -> dict:
    metadata: dict = {'delivered_checks': list(checks)}
    if files is not None:
        metadata['files'] = files
    return {'id': '42', 'status': status, 'metadata': metadata}


def _reader(task: object):
    async def read_task() -> object:
        return task

    return read_task


class TestGateUpdate:
    @pytest.mark.asyncio
    async def test_a_write_without_delivered_checks_reads_nothing(self, seeded_root):
        read_task = AsyncMock(return_value=_task('pending', VACUOUS))

        verdict = await gate_update(
            {'files': ['src/seeded.py']},
            task_id='42',
            project_root=str(seeded_root),
            read_task=read_task,
        )

        assert verdict == PolarityVerdict()
        read_task.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_new_vacuous_check_on_a_pending_task_is_rejected(self, seeded_root):
        verdict = await gate_update(
            {'delivered_checks': [VACUOUS]},
            task_id='42',
            project_root=str(seeded_root),
            read_task=_reader(_task('pending', grep_check())),
        )

        assert verdict.rejection is not None
        assert '(task 42)' in verdict.rejection['error']

    @pytest.mark.asyncio
    async def test_an_unchanged_echo_of_the_stored_checks_is_not_judged(self, seeded_root):
        """Merge, additive and replace alike: only what the write introduces
        or changes is judged, so echoing a stored vacuous check is clean."""
        stored = _task('pending', VACUOUS, grep_check())

        verdict = await gate_update(
            json.dumps({'delivered_checks': [VACUOUS, grep_check()], 'note': 'retire a key'}),
            task_id='42',
            project_root=str(seeded_root),
            read_task=_reader(stored),
        )

        assert verdict == PolarityVerdict()

    @pytest.mark.asyncio
    async def test_changing_a_stored_entry_to_a_vacuous_one_is_rejected(self, seeded_root):
        stored = _task('pending', grep_check('cap'), grep_check('other', 'OtherNewSymbol'))

        verdict = await gate_update(
            {
                'delivered_checks': [
                    grep_check('cap', 'AlreadyLandedSymbol'),
                    grep_check('other', 'OtherNewSymbol'),
                ]
            },
            task_id='42',
            project_root=str(seeded_root),
            read_task=_reader(stored),
        )

        assert verdict.rejection is not None
        assert [c['name'] for c in verdict.rejection['checks']] == ['cap']

    @pytest.mark.asyncio
    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    async def test_a_terminal_task_is_not_judged(self, seeded_root, status):
        """For a landed producer main is no longer the pre-task tree, so the
        2x2 inverts: a correct repair is green at main."""
        verdict = await gate_update(
            {'delivered_checks': [VACUOUS]},
            task_id='42',
            project_root=str(seeded_root),
            read_task=_reader(_task(status)),
        )

        assert verdict == PolarityVerdict()

    @pytest.mark.asyncio
    async def test_declared_files_fall_back_to_the_stored_ones(self, seeded_root):
        strand = grep_check('strand', 'test_zeta_strand', paths=['tests/'])

        verdict = await gate_update(
            {'delivered_checks': [strand]},
            task_id='42',
            project_root=str(seeded_root),
            read_task=_reader(_task('pending', files=['tests/test_zeta_strand.py'])),
        )

        assert verdict.rejection is not None
        assert [c['code'] for c in verdict.rejection['checks']] == ['filename_shaped']

    @pytest.mark.asyncio
    async def test_declared_files_supplied_by_the_write_win(self, seeded_root):
        strand = grep_check('strand', 'test_zeta_strand', paths=['tests/'])

        verdict = await gate_update(
            {'delivered_checks': [strand], 'files': ['src/other.py']},
            task_id='42',
            project_root=str(seeded_root),
            read_task=_reader(_task('pending', files=['tests/test_zeta_strand.py'])),
        )

        assert verdict == PolarityVerdict()

    @pytest.mark.asyncio
    async def test_an_unreadable_stored_task_judges_the_incoming_entries(self, seeded_root):
        verdict = await gate_update(
            {'delivered_checks': [VACUOUS]},
            task_id='42',
            project_root=str(seeded_root),
            read_task=_reader(MagicMock()),
        )

        assert verdict.rejection is not None

    @pytest.mark.asyncio
    async def test_a_failed_stored_read_is_logged_and_judges_the_incoming_entries(
        self, seeded_root, caplog
    ):
        verdict = await gate_update(
            {'delivered_checks': [VACUOUS]},
            task_id='42',
            project_root=str(seeded_root),
            read_task=AsyncMock(side_effect=RuntimeError('store unavailable')),
        )

        assert verdict.rejection is not None
        assert [
            r.levelname for r in caplog.records if r.name == 'fused_memory.middleware.delivered_check_polarity_gate'
        ] == ['WARNING']


def _store(tasks: dict[str, dict]):
    """A reader over *tasks*; an id it does not hold raises, as an unknown id does."""

    async def read_task(task_id: str) -> dict:
        return tasks[task_id]

    return read_task


class TestGateRelease:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('status', ['done', 'in-progress', 'deferred', 'blocked'])
    async def test_a_status_other_than_pending_reads_nothing(self, seeded_root, status):
        read_task = AsyncMock(return_value=_task('deferred', VACUOUS))

        verdict = await gate_release(
            ['42'], status=status, project_root=str(seeded_root), read_task=read_task
        )

        assert verdict == PolarityVerdict()
        read_task.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_releasing_a_deferred_task_with_a_vacuous_check_is_rejected(
        self, seeded_root
    ):
        verdict = await gate_release(
            ['42'],
            status='pending',
            project_root=str(seeded_root),
            read_task=_store({'42': _task('deferred', VACUOUS)}),
        )

        assert verdict.rejection is not None
        assert '(task 42)' in verdict.rejection['error']

    @pytest.mark.asyncio
    @pytest.mark.parametrize('stored_status', ['blocked', 'in-progress'])
    async def test_a_task_not_stored_deferred_is_not_judged(self, seeded_root, stored_status):
        verdict = await gate_release(
            ['42'],
            status='pending',
            project_root=str(seeded_root),
            read_task=_store({'42': _task(stored_status, VACUOUS)}),
        )

        assert verdict == PolarityVerdict()

    @pytest.mark.asyncio
    async def test_one_vacuous_task_rejects_the_whole_batch(self, seeded_root):
        verdict = await gate_release(
            ['41', '43'],
            status='pending',
            project_root=str(seeded_root),
            read_task=_store(
                {'41': _task('deferred', grep_check()), '43': _task('deferred', VACUOUS)}
            ),
        )

        assert verdict.rejection is not None
        assert '(task 43)' in verdict.rejection['error']

    @pytest.mark.asyncio
    async def test_warnings_accumulate_across_the_batch(self, non_git_root):
        verdict = await gate_release(
            ['41', '43'],
            status='pending',
            project_root=str(non_git_root),
            read_task=_store(
                {'41': _task('deferred', grep_check()), '43': _task('deferred', grep_check('b'))}
            ),
        )

        assert verdict.rejection is None
        assert [(w['task_id'], w['name'], w['severity']) for w in verdict.warnings] == [
            ('41', 'cap', 'errored'),
            ('43', 'b', 'errored'),
        ]

    @pytest.mark.asyncio
    async def test_a_task_whose_read_fails_is_left_unjudged(self, seeded_root):
        verdict = await gate_release(
            ['41', '999999'],
            status='pending',
            project_root=str(seeded_root),
            read_task=_store({'41': _task('deferred', grep_check())}),
        )

        assert verdict == PolarityVerdict()

    @pytest.mark.asyncio
    async def test_a_failed_read_does_not_spare_a_vacuous_sibling(self, seeded_root):
        verdict = await gate_release(
            ['999999', '43'],
            status='pending',
            project_root=str(seeded_root),
            read_task=_store({'43': _task('deferred', VACUOUS)}),
        )

        assert verdict.rejection is not None
        assert '(task 43)' in verdict.rejection['error']


def _deletes(*paths: str) -> dict:
    return {'name': 'gone', 'kind': 'path', 'expect': 'absent', 'paths': list(paths)}


def _row(task_id: int, *checks: dict) -> dict:
    return {'task_id': task_id, 'matched_value': list(checks)}


#: Over-broad for a task declaring only src/other.py: it matches src/seeded.py.
_OVERBROAD = grep_check('seeded-gone', 'AlreadyLandedSymbol', expect='absent')


class TestSiblingClaims:
    """commit_planning hands the lint other open tasks' removal claims (task 7150)."""

    @pytest.mark.asyncio
    async def test_read_sibling_claims_pages_until_the_total(self):
        pages = [
            {'results': [_row(11, grep_check())], 'total': 2},
            {'results': [_row(12, _deletes('src/doomed.py'))], 'total': 2},
        ]
        requested: list[tuple[int, int]] = []

        async def lookup_page(limit: int, offset: int) -> dict:
            requested.append((limit, offset))
            return pages[len(requested) - 1]

        claims = await read_sibling_claims(lookup_page)

        assert claims.deleting('src/doomed.py') == ('12',)
        assert requested == [(DEFAULT_LOOKUP_LIMIT, 0), (DEFAULT_LOOKUP_LIMIT, 1)]

    @pytest.mark.asyncio
    async def test_a_failed_read_judges_without_siblings(self, caplog):
        async def lookup_page(limit: int, offset: int) -> dict:
            raise ConnectionError('store unavailable')

        with caplog.at_level('WARNING', logger='fused_memory.middleware.delivered_check_polarity_gate'):
            claims = await read_sibling_claims(lookup_page)

        assert claims == SiblingClaims()
        assert any(r.levelname == 'WARNING' for r in caplog.records)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'reply',
        [
            {'total': 1},
            {'results': [_row(12, _deletes('src/doomed.py'))]},
            {'results': 'junk', 'total': 1},
            None,
        ],
        ids=['no-results', 'no-total', 'junk-results', 'none'],
    )
    async def test_a_malformed_reply_never_raises(self, reply, caplog):
        async def lookup_page(limit: int, offset: int) -> object:
            return reply

        with caplog.at_level('WARNING', logger='fused_memory.middleware.delivered_check_polarity_gate'):
            claims = await read_sibling_claims(lookup_page)

        assert claims == SiblingClaims()
        assert any(r.levelname == 'WARNING' for r in caplog.records)

    @pytest.mark.asyncio
    async def test_junk_rows_are_skipped_and_good_rows_kept(self):
        async def lookup_page(limit: int, offset: int) -> dict:
            return {
                'results': ['junk', {'matched_value': []}, _row(12, _deletes('src/doomed.py'))],
                'total': 3,
            }

        claims = await read_sibling_claims(lookup_page)

        assert claims.deleting('src/doomed.py') == ('12',)

    @pytest.mark.asyncio
    async def test_a_task_is_never_its_own_sibling(self, seeded_root):
        claims = sibling_claims([(5, [_deletes(SEEDED_REL)])])

        verdict = await lint_checks(
            [_OVERBROAD],
            files=['src/other.py'],
            project_root=str(seeded_root),
            task_id='5',
            siblings=claims,
        )

        assert [w['code'] for w in verdict.warnings] == ['absent_overbroad']

    @pytest.mark.asyncio
    async def test_another_tasks_claims_turn_the_warning_sequential(self, seeded_root):
        claims = sibling_claims([(5, [_deletes(SEEDED_REL)])])

        verdict = await lint_checks(
            [_OVERBROAD],
            files=['src/other.py'],
            project_root=str(seeded_root),
            task_id='9',
            siblings=claims,
        )

        assert verdict.rejection is None
        [warning] = verdict.warnings
        assert set(warning) == {'task_id', 'name', 'code', 'severity', 'message'}
        assert warning['task_id'] == '9'
        assert warning['code'] == 'absent_overbroad_sibling'
        assert warning['severity'] == 'warn'
        assert '5' in warning['message']

    @pytest.mark.asyncio
    async def test_without_siblings_the_warning_is_plain_absent_overbroad(self, seeded_root):
        verdict = await lint_checks(
            [_OVERBROAD], files=['src/other.py'], project_root=str(seeded_root), task_id='9'
        )

        assert [w['code'] for w in verdict.warnings] == ['absent_overbroad']
