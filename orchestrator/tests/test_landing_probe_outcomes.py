"""Reading the defect plugin's outcome file into one result per test function: landing_probe/outcomes.py.

Plugin-shaped JSON written to tmp files; no spawns.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from orchestrator.landing_probe.outcomes import (
    FunctionResult,
    MalformedPluginOutcomes,
    ProbeOutcome,
    function_result,
    read_plugin_outcomes,
)

_FN = 'tests/test_a.py::test_a'


def _rec(side_outcome, exc_type=None, message=None, module=None, symbol=None, owner_type=None):
    return {
        'side_outcome': side_outcome,
        'exc_type': exc_type,
        'module': module,
        'symbol': symbol,
        'owner_type': owner_type,
        'message': message,
    }


def _records(tmp_path: Path, payload: object):
    path = tmp_path / 'o.json'
    path.write_text(json.dumps(payload), encoding='utf-8')
    records = read_plugin_outcomes(path)
    assert records is not None
    return records


def _result(tmp_path: Path, payload: dict, nodeid: str = _FN) -> FunctionResult:
    return function_result(nodeid, _records(tmp_path, payload))


class TestReadingTheFile:
    def test_an_absent_file_reads_as_none(self, tmp_path):
        assert read_plugin_outcomes(tmp_path / 'absent.json') is None

    def test_a_record_without_a_message_key_reads_as_no_message(self, tmp_path):
        payload = {_FN: {k: v for k, v in _rec('failed', 'builtins.AssertionError').items() if k != 'message'}}
        assert _records(tmp_path, payload)[_FN].message is None

    def test_an_unknown_side_outcome_names_the_file_and_key(self, tmp_path):
        path = tmp_path / 'o.json'
        path.write_text(json.dumps({_FN: _rec('exploded')}), encoding='utf-8')
        with pytest.raises(MalformedPluginOutcomes, match=r'o\.json') as raised:
            read_plugin_outcomes(path)
        assert _FN in str(raised.value)

    def test_a_non_object_record_names_the_file_and_key(self, tmp_path):
        path = tmp_path / 'o.json'
        path.write_text(json.dumps({_FN: ['passed']}), encoding='utf-8')
        with pytest.raises(MalformedPluginOutcomes, match=r'o\.json') as raised:
            read_plugin_outcomes(path)
        assert _FN in str(raised.value)

    def test_a_non_object_payload_names_the_file(self, tmp_path):
        path = tmp_path / 'o.json'
        path.write_text('[]', encoding='utf-8')
        with pytest.raises(MalformedPluginOutcomes, match=r'o\.json'):
            read_plugin_outcomes(path)


class TestTheTestsOwnRecord:
    def test_failed(self, tmp_path):
        result = _result(tmp_path, {_FN: _rec('failed', 'builtins.AssertionError', 'assert 2 == 1')})
        assert result == FunctionResult(
            outcome=ProbeOutcome.FAILED, exc_type='builtins.AssertionError', message='assert 2 == 1',
            module=None, symbol=None,
        )

    @pytest.mark.parametrize('side_outcome', ['error_attributed', 'error_unattributed'])
    def test_a_setup_or_teardown_error(self, tmp_path, side_outcome):
        result = _result(tmp_path, {_FN: _rec(side_outcome, 'builtins.RuntimeError', 'boom')})
        assert result.outcome is ProbeOutcome.ERRORED
        assert (result.exc_type, result.message) == ('builtins.RuntimeError', 'boom')

    def test_not_collected(self, tmp_path):
        assert _result(tmp_path, {_FN: _rec('not_collected')}).outcome is ProbeOutcome.COULD_NOT_COLLECT

    def test_passed(self, tmp_path):
        assert _result(tmp_path, {_FN: _rec('passed')}) == FunctionResult(ProbeOutcome.PASSED, None, None, None, None)

    def test_skipped(self, tmp_path):
        assert _result(tmp_path, {_FN: _rec('skipped')}).outcome is ProbeOutcome.SKIPPED

    def test_no_record_at_all(self, tmp_path):
        assert _result(tmp_path, {'tests/test_b.py::test_b': _rec('failed')}) == FunctionResult(
            ProbeOutcome.NO_RESULT, None, None, None, None
        )

    def test_a_longer_name_sharing_the_prefix_is_not_the_test(self, tmp_path):
        assert _result(tmp_path, {'tests/test_a.py::test_ab': _rec('failed')}).outcome is ProbeOutcome.NO_RESULT


_COLLECT_ERROR = _rec(
    'error_attributed', 'builtins.ImportError', "cannot import name 'gone'", module='pkg.mod', symbol='gone'
)


class TestAnErroredCollector:
    @pytest.mark.parametrize('collector', ['tests/test_a.py', 'tests/test_a.py::TestA', 'tests'])
    def test_an_errored_ancestor_means_the_test_could_not_be_collected(self, tmp_path, collector):
        result = _result(tmp_path, {collector: _COLLECT_ERROR}, nodeid='tests/test_a.py::TestA::test_x')
        assert result == FunctionResult(
            outcome=ProbeOutcome.COULD_NOT_COLLECT,
            exc_type='builtins.ImportError',
            message="cannot import name 'gone'",
            module='pkg.mod',
            symbol='gone',
        )

    def test_the_nearest_ancestor_wins(self, tmp_path):
        payload = {
            'tests': _rec('error_unattributed', 'builtins.RuntimeError', 'far'),
            'tests/test_a.py': _COLLECT_ERROR,
        }
        result = _result(tmp_path, payload, nodeid='tests/test_a.py::TestA::test_x')
        assert result.message == "cannot import name 'gone'"

    def test_a_collector_of_another_file_is_not_an_ancestor(self, tmp_path):
        assert _result(tmp_path, {'tests/test_b.py': _COLLECT_ERROR}).outcome is ProbeOutcome.NO_RESULT


class TestAParametrisedFunction:
    def test_one_failing_case_fails_the_function(self, tmp_path):
        payload = {
            f'{_FN}[1]': _rec('passed'),
            f'{_FN}[2]': _rec('failed', 'builtins.AssertionError', 'case two'),
        }
        result = _result(tmp_path, payload)
        assert (result.outcome, result.message) == (ProbeOutcome.FAILED, 'case two')

    def test_the_detail_comes_from_the_first_case_by_node_id(self, tmp_path):
        payload = {
            f'{_FN}[b]': _rec('failed', 'builtins.AssertionError', 'case b'),
            f'{_FN}[a]': _rec('failed', 'builtins.AssertionError', 'case a'),
        }
        assert _result(tmp_path, payload).message == 'case a'

    def test_the_worst_outcome_wins(self, tmp_path):
        payload = {
            f'{_FN}[1]': _rec('failed', 'builtins.AssertionError'),
            f'{_FN}[2]': _rec('error_unattributed', 'builtins.RuntimeError'),
            f'{_FN}[3]': _rec('not_collected'),
        }
        assert _result(tmp_path, payload).outcome is ProbeOutcome.COULD_NOT_COLLECT

    def test_all_passed(self, tmp_path):
        payload = {f'{_FN}[1]': _rec('passed'), f'{_FN}[2]': _rec('passed')}
        assert _result(tmp_path, payload).outcome is ProbeOutcome.PASSED

    def test_passed_and_skipped_is_passed(self, tmp_path):
        payload = {f'{_FN}[1]': _rec('passed'), f'{_FN}[2]': _rec('skipped')}
        assert _result(tmp_path, payload).outcome is ProbeOutcome.PASSED

    def test_all_skipped(self, tmp_path):
        payload = {f'{_FN}[1]': _rec('skipped'), f'{_FN}[2]': _rec('skipped')}
        assert _result(tmp_path, payload).outcome is ProbeOutcome.SKIPPED
