"""Contract of orchestrator/src/orchestrator/attempt_summary.py: a runner's per-module attempt summary records on the VerifyResult wire."""

from __future__ import annotations

import dataclasses
import json
import logging
from typing import Any

import pytest

from orchestrator.attempt_summary import AttemptSummary
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import result_from_json, result_to_json

pytestmark = pytest.mark.medium

_LOGGER = 'orchestrator.attempt_summary'


def _record(prefix: str | None) -> dict[str, Any]:
    """A record shaped as verify.py::_build_summary_payload shapes one: role 'task', one green test command."""
    command = {
        'label': 'test', 'cmd': f'pytest {prefix or "."}', 'rc': 0, 'timed_out': False,
        'started_at': '2026-12-15T13:00:00+00:00', 'duration_secs': 12.5, 'category': 'pass',
        'segments': None, 'load': None, 'carried_over': None, 'resources': None,
    }
    return {
        'role': 'task', 'category': 'pass', 'cause_hint': '', 'label': 'test', 'rc': 0, 'cmd': command['cmd'],
        'timed_out': False, 'started_at': command['started_at'], 'duration_secs': 12.5, 'commands': [command],
    }


_SUMMARIES = (AttemptSummary('orchestrator', _record('orchestrator')), AttemptSummary(None, _record(None)))


def _verdict(attempt_summaries: tuple[AttemptSummary, ...] | None = None) -> VerifyResult:
    return VerifyResult(
        passed=True, test_output='', lint_output='', type_output='', summary='green',
        attempt_summaries=attempt_summaries,
    )


class TestOnTheVerifyResultWire:
    def test_attempt_summaries_cross_typed_and_equal(self) -> None:
        parsed = result_from_json(result_to_json(_verdict(_SUMMARIES)))

        assert parsed.attempt_summaries == _SUMMARIES
        assert all(isinstance(s, AttemptSummary) for s in parsed.attempt_summaries or ())

    @pytest.mark.parametrize(
        'malformed',
        [
            pytest.param([{'module_prefix': 'x'}], id='record-missing'),
            pytest.param({'module_prefix': 'x', 'record': {}}, id='not-a-list'),
            pytest.param([{'module_prefix': 7, 'record': {}}], id='non-str-module-prefix'),
            pytest.param([{'module_prefix': 'x', 'record': ['not', 'an', 'object']}], id='non-object-record'),
        ],
    )
    def test_a_malformed_payload_costs_only_the_summaries(
        self, malformed: object, caplog: pytest.LogCaptureFixture,
    ) -> None:
        wire = json.loads(result_to_json(_verdict(_SUMMARIES)))
        wire['attempt_summaries'] = malformed

        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            parsed = result_from_json(json.dumps(wire))

        assert (parsed.passed, parsed.summary, parsed.attempt_summaries) == (True, 'green', None)
        assert [r.levelno for r in caplog.records if r.name == _LOGGER] == [logging.WARNING]

    def test_a_payload_without_the_key_parses_with_none(self) -> None:
        wire = json.loads(result_to_json(_verdict(_SUMMARIES)))
        wire.pop('attempt_summaries', None)

        assert result_from_json(json.dumps(wire)).attempt_summaries is None

    def test_no_summaries_cross_as_no_summaries_not_as_none(self) -> None:
        assert result_from_json(result_to_json(_verdict(()))).attempt_summaries == ()

    def test_results_differing_only_in_summaries_compare_equal(self) -> None:
        verdict = _verdict(_SUMMARIES)

        assert verdict == dataclasses.replace(verdict, attempt_summaries=None)
