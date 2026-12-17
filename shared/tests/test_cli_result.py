"""Tests for shared.cli_result — the CLI result leaf (S20 C4).

Every test drives a public name of ``shared.cli_result``: the ``CliSubtype``
vocabulary, ``parse_claude_output`` through a ``SubprocessResult``, and the
two public cause helpers.  Pure in-memory: nothing is spawned.
"""

from __future__ import annotations

import dataclasses
import json

import pytest

from shared.cli_result import (
    CLI_INPUT_REQUIRED_MARKERS,
    RESUME_REJECTED_MARKERS,
    CliSubtype,
    SubprocessResult,
    cli_input_rejection_cause,
    parse_claude_output,
    resume_rejection_cause,
)
from shared.mcp_connect_status import FailedMcpServer
from shared.testing_cli_runner import canned_claude_result
from shared.testing_resume_rejection import measured_resume_rejection

# C4 spells these; the test copies them on purpose so a renamed or respelled
# member fails here rather than drifting silently.
_WIRE = {
    'SUCCESS': 'success',
    'ERROR_MAX_TURNS': 'error_max_turns',
    'ERROR_MAX_BUDGET_USD': 'error_max_budget_usd',
}
_MINTED = {
    'ERROR': 'error',
    'ERROR_EMPTY_OUTPUT': 'error_empty_output',
    'ERROR_CLI_INPUT_REJECTED': 'error_cli_input_rejected',
    'ERROR_TIMEOUT_KILLED_WITH_PROGRESS': 'error_timeout_killed_with_progress',
    'TEXT_OUTPUT': 'text_output',
}


def _subprocess(stdout: str = '', stderr: str = '', **kw: object) -> SubprocessResult:
    fields: dict = {'returncode': 1, 'duration_ms': 10, **kw}
    return SubprocessResult(stdout=stdout, stderr=stderr, **fields)


class TestCliSubtypeContract:
    def test_members_are_exactly_c4(self):
        assert {m.name: m.value for m in CliSubtype} == {**_WIRE, **_MINTED}

    @pytest.mark.parametrize('name', sorted(_WIRE))
    def test_wire_members_are_not_minted(self, name):
        assert CliSubtype[name].minted is False

    @pytest.mark.parametrize('name', sorted(_MINTED))
    def test_repo_members_are_minted(self, name):
        assert CliSubtype[name].minted is True

    @pytest.mark.parametrize('member', list(CliSubtype))
    def test_member_equals_and_hashes_like_its_string(self, member):
        assert member == member.value
        assert hash(member) == hash(member.value)
        assert member in {member.value}

    def test_success_is_found_in_a_set_of_strings(self):
        assert CliSubtype.SUCCESS in {'success'}

    @pytest.mark.parametrize('member', list(CliSubtype))
    def test_repr_is_the_value_repr(self, member):
        """``subtype={result.subtype!r}`` renders byte-identically to the old str."""
        assert repr(member) == repr(member.value)
        assert f'subtype={member!r}' == f'subtype={member.value!r}'

    @pytest.mark.parametrize('member', list(CliSubtype))
    def test_str_and_format_are_the_value(self, member):
        assert str(member) == member.value
        assert f'{member}' == member.value
        assert json.dumps(member) == json.dumps(member.value)


class TestCliSubtypeParse:
    @pytest.mark.parametrize('member', list(CliSubtype))
    def test_known_spelling_returns_the_member(self, member):
        assert CliSubtype.parse(member.value) is member

    def test_unknown_string_comes_back_unchanged_as_str(self):
        parsed = CliSubtype.parse('error_new_kind')
        assert parsed == 'error_new_kind'
        assert type(parsed) is str

    def test_empty_string_returns_empty(self):
        parsed = CliSubtype.parse('')
        assert parsed == ''
        assert type(parsed) is str

    @pytest.mark.parametrize('raw', [None, 3, 1.5, ['success'], {'subtype': 'success'}])
    def test_non_str_returns_empty(self, raw):
        assert CliSubtype.parse(raw) == ''


class TestParseProducesMembers:
    """B4 producer half: the parser hands out members, or the raw unknown str."""

    def test_unknown_wire_subtype_survives_as_plain_str(self):
        result = parse_claude_output(canned_claude_result(subtype='error_new_kind', is_error=True))
        assert result.subtype == 'error_new_kind'
        assert type(result.subtype) is str

    def test_budget_subtype_is_the_member(self):
        result = parse_claude_output(
            canned_claude_result(subtype='error_max_budget_usd', is_error=True)
        )
        assert result.subtype is CliSubtype.ERROR_MAX_BUDGET_USD

    def test_max_turns_subtype_is_the_member(self):
        result = parse_claude_output(canned_claude_result(subtype='error_max_turns', is_error=True))
        assert result.subtype is CliSubtype.ERROR_MAX_TURNS

    def test_success_envelope_is_the_member(self):
        result = parse_claude_output(canned_claude_result())
        assert result.subtype is CliSubtype.SUCCESS
        assert result.success is True

    def test_non_str_wire_subtype_parses_to_empty(self):
        result = parse_claude_output(canned_claude_result(subtype=7))
        assert result.subtype == ''


class TestParseMintSites:
    """Every subtype parse_claude_output mints itself is a member."""

    def test_timeout_with_progress(self):
        result = parse_claude_output(_subprocess(timed_out=True, transcript_turns=3))
        assert result.subtype is CliSubtype.ERROR_TIMEOUT_KILLED_WITH_PROGRESS

    def test_cli_input_rejected(self):
        stderr = f'Warning: no stdin data received in 3s\nError: {CLI_INPUT_REQUIRED_MARKERS[0]}'
        result = parse_claude_output(_subprocess(stderr=stderr))
        assert result.subtype is CliSubtype.ERROR_CLI_INPUT_REJECTED

    @pytest.mark.parametrize('kw', [
        {},
        {'timed_out': True, 'transcript_turns': 0},
        {'timed_out': True, 'transcript_turns': None},
    ])
    def test_empty_output(self, kw):
        result = parse_claude_output(_subprocess(**kw))
        assert result.subtype is CliSubtype.ERROR_EMPTY_OUTPUT

    def test_timed_out_input_rejection_stays_empty_output(self):
        """A killed run is never a pre-turn rejection, whatever stderr says."""
        result = parse_claude_output(
            _subprocess(stderr=CLI_INPUT_REQUIRED_MARKERS[0], timed_out=True)
        )
        assert result.subtype is CliSubtype.ERROR_EMPTY_OUTPUT

    def test_text_output(self):
        result = parse_claude_output(_subprocess(stdout='plain prose, not JSON', returncode=0))
        assert result.subtype is CliSubtype.TEXT_OUTPUT

    def test_json_non_dict_is_text_output(self):
        result = parse_claude_output(_subprocess(stdout='[1, 2]', returncode=0))
        assert result.subtype is CliSubtype.TEXT_OUTPUT


class TestTokenNormalisation:
    """A zero or absent usage count means the provider did not report one."""

    @staticmethod
    def _input_tokens(usage: dict) -> int | None:
        return parse_claude_output(canned_claude_result(usage=usage)).input_tokens

    def test_zero_is_none(self):
        assert self._input_tokens({'input_tokens': 0}) is None

    def test_absent_is_none(self):
        assert self._input_tokens({}) is None

    def test_positive_count_passes_through(self):
        assert self._input_tokens({'input_tokens': 42}) == 42

    def test_every_usage_field_is_normalised(self):
        result = parse_claude_output(canned_claude_result(usage={
            'input_tokens': 0,
            'output_tokens': 7,
            'cache_read_input_tokens': 0,
            'cache_creation_input_tokens': 9,
        }))
        assert (
            result.input_tokens,
            result.output_tokens,
            result.cache_read_tokens,
            result.cache_create_tokens,
        ) == (None, 7, None, 9)


class TestCauseHelpers:
    def test_input_rejection_cause_returns_the_marker_line_verbatim(self):
        marker_line = (
            'Error: Input must be provided either through stdin or as a prompt '
            'argument when using --print'
        )
        stderr = f'Warning: no stdin data received in 3s\n  {marker_line}  \ntrailer'
        assert cli_input_rejection_cause(stderr) == marker_line

    def test_input_rejection_cause_falls_back_to_last_non_empty_line(self):
        assert cli_input_rejection_cause('first\nlast line\n\n') == 'last line'

    @pytest.mark.parametrize('stderr', ['', '\n  \n'])
    def test_input_rejection_cause_without_stderr(self, stderr):
        assert cli_input_rejection_cause(stderr) == '<no stderr captured>'

    def test_resume_rejection_cause_returns_the_measured_line(self):
        measured = measured_resume_rejection('abc-123')
        stderr = f'some preamble\n{measured.stderr}\nshutting down'
        assert resume_rejection_cause(stderr) == 'No conversation found with session ID: abc-123'

    def test_resume_rejection_cause_falls_back_to_last_non_empty_line(self):
        assert resume_rejection_cause('one\ntwo') == 'two'

    def test_resume_rejection_cause_without_stderr(self):
        assert resume_rejection_cause('') == '<no stderr captured>'

    def test_marker_tables_are_lower_case(self):
        """The scan lower-cases stderr, so an upper-case marker could never match."""
        for marker in (*CLI_INPUT_REQUIRED_MARKERS, *RESUME_REJECTED_MARKERS):
            assert marker == marker.lower()


_PLAN_TOOLS_TIMEOUT = (FailedMcpServer('plan-tools', 'CONNECT_TIMEOUT'),)


def _mcp_killed(subprocess_result: SubprocessResult, failed=_PLAN_TOOLS_TIMEOUT) -> SubprocessResult:
    return dataclasses.replace(subprocess_result, failed_mcp_servers=failed)


class TestMcpConnectFailurePropagates:
    """A run the watchdog ended on a required MCP connect failure (task 14083) is never a success."""

    @pytest.mark.parametrize(
        'subprocess_result',
        [
            pytest.param(_subprocess(stdout='', returncode=0), id='empty-stdout'),
            pytest.param(_subprocess(stdout='plain text, not json', returncode=0), id='non-json'),
            pytest.param(canned_claude_result(), id='json-success'),
            pytest.param(
                canned_claude_result(
                    is_error=True, subtype='error_max_turns', structured_output={'verdict': 'ok'}
                ),
                id='json-schema-salvage',
            ),
        ],
    )
    def test_every_return_path_carries_the_servers_and_fails(self, subprocess_result):
        result = parse_claude_output(_mcp_killed(subprocess_result))

        assert result.failed_mcp_servers == _PLAN_TOOLS_TIMEOUT
        assert result.success is False

    @pytest.mark.parametrize(
        'subprocess_result, success',
        [
            pytest.param(_subprocess(stdout='plain text, not json', returncode=0), True, id='non-json'),
            pytest.param(canned_claude_result(), True, id='json-success'),
            pytest.param(
                canned_claude_result(
                    is_error=True, subtype='error_max_turns', structured_output={'verdict': 'ok'}
                ),
                True,
                id='json-schema-salvage',
            ),
        ],
    )
    def test_a_result_without_the_field_keeps_todays_verdict(self, subprocess_result, success):
        result = parse_claude_output(subprocess_result)

        assert result.failed_mcp_servers == ()
        assert result.success is success


class TestApiErrorField:
    """B20 parser half: the CLI result JSON's ``api_error`` reaches ``AgentResult``."""

    def test_usage_limit_value_is_kept(self):
        result = parse_claude_output(canned_claude_result(
            is_error=True,
            api_error='usage_limit_reached',
            api_error_status=429,
            result='API Error: Claude usage limit reached.',
        ))
        assert result.api_error == 'usage_limit_reached'

    def test_unknown_str_value_survives_verbatim(self):
        """Like an unknown subtype, a value nobody has measured yet still reaches diagnostics."""
        result = parse_claude_output(
            canned_claude_result(is_error=True, api_error='invalid_request_error')
        )
        assert result.api_error == 'invalid_request_error'

    def test_absent_key_is_none(self):
        assert parse_claude_output(canned_claude_result()).api_error is None

    @pytest.mark.parametrize(
        'raw',
        [429, None, True, {'type': 'usage_limit_reached'}, ['usage_limit_reached']],
    )
    def test_non_str_value_is_none(self, raw):
        result = parse_claude_output(canned_claude_result(is_error=True, api_error=raw))
        assert result.api_error is None

    @pytest.mark.parametrize(
        'subprocess_result',
        [
            pytest.param(_subprocess(), id='empty-stdout'),
            pytest.param(_subprocess(stdout='plain prose', returncode=0), id='non-json'),
        ],
    )
    def test_non_dict_return_paths_leave_it_none(self, subprocess_result):
        assert parse_claude_output(subprocess_result).api_error is None
