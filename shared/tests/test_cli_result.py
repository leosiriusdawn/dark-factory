"""Tests for shared.cli_result — the CLI result leaf (S20 C4).

Every test drives a public name of ``shared.cli_result``: the ``CliSubtype``
vocabulary, ``parse_claude_output`` through a ``SubprocessResult``, the
two public cause helpers, the ``AgentResult``/``SubprocessResult`` fields,
the timeout predicates and ``classify_cap_kill``.  Pure in-memory: nothing is
spawned.
"""

from __future__ import annotations

import dataclasses
import json
from typing import Any

import pytest
from _claude_runner_fixtures import CLAUDE_VALID_JSON_STDOUT

from shared.cgroup_placement import AttemptResources, CgroupCapture
from shared.cli_result import (
    CLI_INPUT_REQUIRED_MARKERS,
    RESUME_REJECTED_MARKERS,
    AgentResult,
    CliSubtype,
    SubprocessResult,
    classify_cap_kill,
    cli_input_rejection_cause,
    is_timed_out_with_progress,
    is_zero_output_timeout,
    parse_claude_output,
    resume_rejection_cause,
)
from shared.cost_store import CapReason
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
    'ERROR_NO_SESSION': 'error_no_session',
    'ERROR_NO_ROOT_SESSION': 'error_no_root_session',
    'ERROR_CHATGPT_LOGIN_ABSENT': 'error_chatgpt_login_absent',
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


class TestAgentResultAccountNameField:

    def test_account_name_field_defaults_empty(self):
        """AgentResult has account_name field that defaults to empty string."""
        result = AgentResult(success=True, output='ok')
        assert result.account_name == ''


class TestAgentResultTimedOutField:

    def test_agent_result_has_timed_out_field_defaults_false(self):
        """AgentResult has timed_out field that defaults to False."""
        result = AgentResult(success=True, output='ok')
        assert result.timed_out is False


class TestSubprocessResultTimedOutField:

    def test_subprocess_result_has_timed_out_field_defaults_false(self):
        """SubprocessResult has timed_out field that defaults to False."""
        result = SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=0)
        assert result.timed_out is False


# ── parse_claude_output timed_out propagation ───────────────────────────────

class TestParseClaudeOutputPropagatesTimedOut:
    """Parser always sets timed_out — callers no longer need to patch it post-hoc."""

    @pytest.mark.parametrize('input_timed_out', [True, False])
    @pytest.mark.parametrize(
        'stdout,stderr,returncode',
        [
            ('', 'timeout stderr', 1),
            ('not valid json', '', 1),
            (CLAUDE_VALID_JSON_STDOUT, '', 0),
        ],
        ids=['empty_stdout', 'json_decode_error', 'normal_parse'],
    )
    def test_propagates_timed_out(self, stdout, stderr, returncode, input_timed_out):
        """parse_claude_output propagates timed_out from the subprocess result."""
        sub = SubprocessResult(stdout=stdout, stderr=stderr, returncode=returncode,
                                duration_ms=100, timed_out=input_timed_out)
        agent = parse_claude_output(sub)
        assert agent.timed_out is input_timed_out

    def test_empty_output_preserves_duration_ms(self):
        """A subprocess that produced no stdout (e.g. SIGTERM'd on timeout)
        must forward its real duration to AgentResult so downstream heuristics
        can distinguish a true zero-cost instant exit from a long timeout.
        """
        sub = SubprocessResult(
            stdout='', stderr='terminated', returncode=-15,
            duration_ms=240_003, timed_out=True,
        )
        agent = parse_claude_output(sub)
        assert agent.subtype == 'error_empty_output'
        assert agent.timed_out is True
        assert agent.duration_ms == 240_003


class TestParseClaudeOutputDistinctTimeoutSubtype:
    """Task 2360 fix #3: the empty-stdout branch must distinguish a
    PRODUCTIVE timeout (transcript_turns>0 — the wall killed real work) from
    a genuine pre-turn wedge (transcript_turns==0/None) via ``subtype``, so
    downstream telemetry/steward/dry_run consumers can tell them apart
    instead of a fabricated 'error_empty_output' hiding real progress
    (reify-4827).
    """

    def test_timed_out_with_progress_gets_distinct_subtype(self):
        """timed_out=True + transcript_turns>0 → error_timeout_killed_with_progress."""
        sub = SubprocessResult(
            stdout='', stderr='terminated', returncode=-15,
            duration_ms=1_200_000, timed_out=True, transcript_turns=13,
        )
        agent = parse_claude_output(sub)
        assert agent.subtype == 'error_timeout_killed_with_progress'
        assert agent.success is False
        assert agent.timed_out is True
        assert agent.transcript_turns == 13

    def test_timed_out_zero_turns_keeps_empty_output_subtype(self):
        """timed_out=True + transcript_turns==0 → stays error_empty_output (wedge)."""
        sub = SubprocessResult(
            stdout='', stderr='terminated', returncode=-15,
            duration_ms=300_000, timed_out=True, transcript_turns=0,
        )
        agent = parse_claude_output(sub)
        assert agent.subtype == 'error_empty_output'
        assert agent.success is False
        assert agent.timed_out is True
        assert agent.transcript_turns == 0

    def test_timed_out_none_turns_keeps_empty_output_subtype(self):
        """timed_out=True + transcript_turns=None (unreadable) → stays error_empty_output."""
        sub = SubprocessResult(
            stdout='', stderr='terminated', returncode=-15,
            duration_ms=300_000, timed_out=True, transcript_turns=None,
        )
        agent = parse_claude_output(sub)
        assert agent.subtype == 'error_empty_output'
        assert agent.success is False
        assert agent.timed_out is True
        assert agent.transcript_turns is None

    def test_not_timed_out_stays_empty_output_regardless_of_turns(self):
        """timed_out=False (no kill) → always error_empty_output, even with a
        stray positive transcript_turns reading — the distinct subtype is
        reserved for an actual wall-clock TIMEOUT kill, not any progress
        reading in isolation.
        """
        sub = SubprocessResult(
            stdout='', stderr='', returncode=1,
            duration_ms=100, timed_out=False, transcript_turns=5,
        )
        agent = parse_claude_output(sub)
        assert agent.subtype == 'error_empty_output'
        assert agent.success is False


# ── transcript_turns field + propagation ─────────────────────────────────────


class TestTranscriptTurnsFieldAndPropagation:
    """Tests for transcript_turns field on SubprocessResult + AgentResult,
    and propagation through parse_claude_output on all three return paths.

    transcript_turns defaults to None and is propagated from the subprocess
    result to the AgentResult on every code path in parse_claude_output.
    """

    def test_subprocess_result_defaults_transcript_turns_none(self):
        """SubprocessResult.transcript_turns defaults to None."""
        r = SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=10)
        assert r.transcript_turns is None

    def test_agent_result_defaults_transcript_turns_none(self):
        """AgentResult.transcript_turns defaults to None."""
        r = AgentResult(success=True, output='ok')
        assert r.transcript_turns is None

    def test_propagation_empty_stdout_path(self):
        """Empty stdout path: SubprocessResult(transcript_turns=7) → AgentResult.transcript_turns==7.

        subtype is 'error_timeout_killed_with_progress' (not
        'error_empty_output') because timed_out=True with transcript_turns=7
        is a productive run killed at the wall, not a wedge (task 2360 fix
        #3) — see TestParseClaudeOutputDistinctTimeoutSubtype for the
        dedicated coverage of this branch.
        """
        sub = SubprocessResult(
            stdout='', stderr='', returncode=1,
            duration_ms=100, timed_out=True, transcript_turns=7,
        )
        agent = parse_claude_output(sub)
        assert agent.subtype == 'error_timeout_killed_with_progress'
        assert agent.transcript_turns == 7

    def test_propagation_json_decode_error_path(self):
        """JSON decode error path: transcript_turns=4 → AgentResult.transcript_turns==4."""
        sub = SubprocessResult(
            stdout='not json at all', stderr='', returncode=1,
            duration_ms=100, timed_out=True, transcript_turns=4,
        )
        agent = parse_claude_output(sub)
        assert agent.subtype == 'text_output'
        assert agent.transcript_turns == 4

    def test_propagation_valid_json_path(self):
        """Valid JSON parsed path: transcript_turns=2 → AgentResult.transcript_turns==2."""
        sub = SubprocessResult(
            stdout=CLAUDE_VALID_JSON_STDOUT, stderr='', returncode=0,
            duration_ms=100, transcript_turns=2,
        )
        agent = parse_claude_output(sub)
        assert agent.transcript_turns == 2

    def test_propagation_default_none(self):
        """Default (transcript_turns not set) → AgentResult.transcript_turns is None."""
        sub = SubprocessResult(
            stdout='', stderr='', returncode=1, duration_ms=100,
        )
        agent = parse_claude_output(sub)
        assert agent.transcript_turns is None


# ── schema salvage (R1) ────────────────────────────────────────────────────────


class TestParseClaudeOutputSchemaSalvage:
    """When the CLI reports is_error=True but a structured_output dict is
    attached, the parser salvages it: success=True and schema_salvaged=True.

    This covers the error_max_turns + valid --json-schema payload case that
    previously blocked the curator's drop/combine decisions (see task #1922
    investigation notes in plans/floating-snuggling-pebble.md).
    """

    def test_is_error_with_structured_output_is_salvaged(self):
        stdout = json.dumps({
            'subtype': 'error_max_turns',
            'is_error': True,
            'cost_usd': 0.01,
            'duration_ms': 500,
            'num_turns': 2,
            'session_id': 'sess-x',
            'structured_output': {'action': 'drop', 'justification': 'dup'},
            'result': 'boom',
        })
        sub = SubprocessResult(stdout=stdout, stderr='', returncode=1,
                                duration_ms=500, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.success is True
        assert agent.schema_salvaged is True
        assert agent.structured_output == {
            'action': 'drop', 'justification': 'dup',
        }
        # Raw error text preserved for diagnostics
        assert agent.output == 'boom'

    def test_is_error_without_structured_output_not_salvaged(self):
        stdout = json.dumps({
            'subtype': 'error_max_turns',
            'is_error': True,
            'cost_usd': 0.0,
            'duration_ms': 100,
            'num_turns': 1,
            'result': 'just an error',
        })
        sub = SubprocessResult(stdout=stdout, stderr='', returncode=1,
                                duration_ms=100, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.success is False
        assert agent.schema_salvaged is False

    def test_clean_success_sets_schema_salvaged_false(self):
        stdout = CLAUDE_VALID_JSON_STDOUT
        sub = SubprocessResult(stdout=stdout, stderr='', returncode=0,
                                duration_ms=100, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.success is True
        assert agent.schema_salvaged is False

    def test_is_error_with_non_dict_structured_output_not_salvaged(self):
        # structured_output is a string, not a dict — no salvage.
        stdout = json.dumps({
            'subtype': 'error_max_turns',
            'is_error': True,
            'cost_usd': 0.0,
            'duration_ms': 100,
            'num_turns': 1,
            'structured_output': 'not-a-dict',
            'result': 'err',
        })
        sub = SubprocessResult(stdout=stdout, stderr='', returncode=1,
                                duration_ms=100, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.success is False
        assert agent.schema_salvaged is False


# ── api_error_status surfacing ────────────────────────────────────────────────


class TestAgentResultApiErrorStatusField:
    """AgentResult surfaces HTTP error status for auth/permission failures."""

    def test_api_error_status_defaults_none(self):
        """AgentResult.api_error_status defaults to None when not set."""
        result = AgentResult(success=True, output='ok')
        assert result.api_error_status is None

    def test_api_error_status_accepts_int(self):
        """api_error_status can be set to an HTTP status code."""
        result = AgentResult(success=False, output='forbidden', api_error_status=403)
        assert result.api_error_status == 403


class TestParseClaudeOutputApiErrorStatus:
    """parse_claude_output populates api_error_status when present in CLI JSON."""

    def test_populated_when_present(self):
        """api_error_status passes through from CLI JSON."""
        stdout = json.dumps({
            'subtype': 'error',
            'is_error': True,
            'cost_usd': 0.0,
            'duration_ms': 100,
            'num_turns': 0,
            'api_error_status': 403,
            'result': 'Your organization does not have access to Claude',
        })
        sub = SubprocessResult(stdout=stdout, stderr='', returncode=1,
                                duration_ms=100, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.api_error_status == 403
        assert agent.success is False

    def test_none_when_absent(self):
        """api_error_status is None when CLI JSON omits the field."""
        sub = SubprocessResult(stdout=CLAUDE_VALID_JSON_STDOUT, stderr='',
                                returncode=0, duration_ms=100, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.api_error_status is None

    def test_none_on_empty_output(self):
        """api_error_status is None for the empty-output early return."""
        sub = SubprocessResult(stdout='', stderr='', returncode=1,
                                duration_ms=10, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.api_error_status is None

    def test_none_on_json_decode_error(self):
        """api_error_status is None for the text-output fallback path."""
        sub = SubprocessResult(stdout='not json', stderr='', returncode=0,
                                duration_ms=10, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.api_error_status is None


class TestBudgetExhaustedSubtype:
    """The CLI wire value every package compares a budget abort against."""

    def test_is_the_claude_cli_wire_value(self):
        assert CliSubtype.ERROR_MAX_BUDGET_USD == 'error_max_budget_usd'


class TestSchemaToolDenied:
    """Detect the schema-tool-denied signature (CLI tool-exclusion semantics
    changed again): ``is_error`` with no structured payload and a
    ``StructuredOutput`` permission denial.  This is NOT salvaged to success —
    it sets ``schema_tool_denied`` so the curator can raise a loud escalation.
    """

    def _denied_result(self, denials):
        data = {
            'subtype': 'error_max_structured_output_retries',
            'is_error': True,
            'structured_output': None,
            'permission_denials': denials,
            'result': 'tool denied',
            'cost_usd': 0.0,
            'num_turns': 4,
        }
        return _subprocess(stdout=json.dumps(data))

    def test_structuredoutput_denial_sets_flag_not_salvaged(self):
        result = self._denied_result([
            {'tool_name': 'StructuredOutput',
             'tool_input': {'action': 'drop', 'justification': 'x'}},
        ])
        parsed = parse_claude_output(result)
        assert parsed.success is False  # explicitly NOT salvaged to success
        assert parsed.schema_tool_denied is True

    def test_non_schema_denial_does_not_set_flag(self):
        result = self._denied_result([
            {'tool_name': 'Bash', 'tool_input': {'command': 'ls'}},
        ])
        parsed = parse_claude_output(result)
        assert parsed.success is False
        assert parsed.schema_tool_denied is False


# ── parse_claude_output proc_tree propagation ────────────────────────────────


class TestParseClaudeOutputProcTree:
    """parse_claude_output propagates proc_tree from SubprocessResult onto AgentResult.

    Fails RED because neither SubprocessResult nor AgentResult has a proc_tree
    field yet.
    """

    @pytest.mark.parametrize('stdout,returncode', [
        ('', 1),
        ('not-json', 1),
        (CLAUDE_VALID_JSON_STDOUT, 0),
    ], ids=['empty_stdout', 'json_decode_error', 'normal_parse'])
    def test_proc_tree_propagated_on_all_parse_paths(self, stdout, returncode):
        """proc_tree is copied to AgentResult on every parse_claude_output return path."""
        tree = 'snapshot_process_group(55555): 1 process(es) in group:\n  pid=55555 ppid=1 state=S wchan=hrtimer_nanosleep comm=sleep\n'
        sub = SubprocessResult(
            stdout=stdout, stderr='', returncode=returncode,
            duration_ms=100, timed_out=True, proc_tree=tree,
        )
        agent = parse_claude_output(sub)
        assert agent.proc_tree == tree, (
            f'Expected proc_tree to be propagated, got: {agent.proc_tree!r}'
        )

    def test_proc_tree_defaults_empty_when_not_set(self):
        """proc_tree is empty string by default (no proc_tree on SubprocessResult)."""
        sub = SubprocessResult(stdout='', stderr='', returncode=1,
                                duration_ms=10, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.proc_tree == ''


class TestIsZeroOutputTimeout:
    """Unit tests for the is_zero_output_timeout() predicate.

    This predicate captures the fresh-invocation wedge condition first observed
    in reify-4429 (2026-06-11): the CLI subprocess hangs for the full
    invocation_timeout producing zero output.  The same three-field condition
    is used by the task-1532 resume-variant wedge guard
    (invoke_with_cap_retry:644-648).
    """

    def _zero_output_result(self) -> AgentResult:
        """Build a canonical zero-output timed-out AgentResult."""
        return AgentResult(
            success=False,
            output='Agent produced no output',
            timed_out=True,
            turns=0,
            cost_usd=0.0,
            duration_ms=1_200_000,
        )

    def test_true_for_canonical_zero_output_timeout(self):
        """timed_out=True, turns=0, cost_usd=0.0 → True."""
        result = self._zero_output_result()
        assert is_zero_output_timeout(result) is True

    def test_false_when_not_timed_out(self):
        """timed_out=False makes it a normal (non-wedged) result."""
        result = self._zero_output_result()
        result.timed_out = False
        assert is_zero_output_timeout(result) is False

    def test_false_when_turns_nonzero(self):
        """turns>0 means the CLI did real agentic work — not a zero-output wedge."""
        result = self._zero_output_result()
        result.turns = 1
        assert is_zero_output_timeout(result) is False

    def test_false_when_cost_nonzero(self):
        """cost_usd>0.0 means tokens were consumed — not a zero-output wedge."""
        result = self._zero_output_result()
        result.cost_usd = 0.01
        assert is_zero_output_timeout(result) is False

    def test_false_for_successful_result(self):
        """A successful result is definitionally not a zero-output wedge."""
        result = AgentResult(
            success=True,
            output='Done!',
            timed_out=False,
            turns=5,
            cost_usd=0.25,
        )
        assert is_zero_output_timeout(result) is False

    # ── transcript_turns-driven cases (task 1778) ─────────────────────────────

    def test_transcript_turns_zero_is_true(self):
        """timed_out=True, transcript_turns=0 → True (transcript says no work)."""
        result = AgentResult(
            success=False, output='', timed_out=True,
            turns=0, cost_usd=0.0, transcript_turns=0,
        )
        assert is_zero_output_timeout(result) is True

    def test_transcript_turns_nonzero_beats_legacy_zero_defaults(self):
        """timed_out=True, transcript_turns=5, turns=0, cost_usd=0.0 → False.

        transcript_turns authoritative: work was done even though legacy
        fields show zero (reify-4415 case: 43 assistant turns, 0 JSON output).
        """
        result = AgentResult(
            success=False, output='', timed_out=True,
            turns=0, cost_usd=0.0, transcript_turns=5,
        )
        assert is_zero_output_timeout(result) is False

    def test_transcript_turns_none_legacy_fallback_zero(self):
        """timed_out=True, transcript_turns=None, turns=0, cost_usd=0.0 → True (legacy fallback)."""
        result = AgentResult(
            success=False, output='', timed_out=True,
            turns=0, cost_usd=0.0, transcript_turns=None,
        )
        assert is_zero_output_timeout(result) is True

    def test_transcript_turns_none_legacy_fallback_nonzero_turns(self):
        """timed_out=True, transcript_turns=None, turns=3 → False (legacy: turns>0)."""
        result = AgentResult(
            success=False, output='', timed_out=True,
            turns=3, cost_usd=0.0, transcript_turns=None,
        )
        assert is_zero_output_timeout(result) is False

    def test_transcript_turns_none_legacy_fallback_nonzero_cost(self):
        """timed_out=True, transcript_turns=None, cost_usd=0.01 → False (legacy: cost>0)."""
        result = AgentResult(
            success=False, output='', timed_out=True,
            turns=0, cost_usd=0.01, transcript_turns=None,
        )
        assert is_zero_output_timeout(result) is False

    def test_not_timed_out_transcript_zero(self):
        """timed_out=False, transcript_turns=0 → False (not a timeout at all)."""
        result = AgentResult(
            success=True, output='done', timed_out=False,
            turns=0, cost_usd=0.0, transcript_turns=0,
        )
        assert is_zero_output_timeout(result) is False


class TestIsTimedOutWithProgress:
    """Tests for is_timed_out_with_progress() and mutual-exclusivity invariant.

    Mutual-exclusivity invariant: when timed_out=True and transcript_turns is
    not None, exactly one of {is_zero_output_timeout, is_timed_out_with_progress}
    is True.
    """

    def test_timed_out_with_nonzero_turns_is_true(self):
        """timed_out=True, transcript_turns=5 → True."""
        result = AgentResult(
            success=False, output='', timed_out=True, transcript_turns=5,
        )
        assert is_timed_out_with_progress(result) is True

    def test_timed_out_with_zero_turns_is_false(self):
        """timed_out=True, transcript_turns=0 → False (no progress)."""
        result = AgentResult(
            success=False, output='', timed_out=True, transcript_turns=0,
        )
        assert is_timed_out_with_progress(result) is False

    def test_timed_out_with_none_turns_is_false(self):
        """timed_out=True, transcript_turns=None → False (transcript unknown)."""
        result = AgentResult(
            success=False, output='', timed_out=True, transcript_turns=None,
        )
        assert is_timed_out_with_progress(result) is False

    def test_not_timed_out_with_nonzero_turns_is_false(self):
        """timed_out=False, transcript_turns=5 → False (not a timeout)."""
        result = AgentResult(
            success=True, output='done', timed_out=False, transcript_turns=5,
        )
        assert is_timed_out_with_progress(result) is False

    def test_mutual_exclusivity_zero_turns(self):
        """timed_out=True, transcript_turns=0: exactly zero_output=True, progress=False."""
        result = AgentResult(
            success=False, output='', timed_out=True, transcript_turns=0,
        )
        zero = is_zero_output_timeout(result)
        progress = is_timed_out_with_progress(result)
        assert zero is True and progress is False
        assert zero != progress  # mutually exclusive

    def test_mutual_exclusivity_nonzero_turns(self):
        """timed_out=True, transcript_turns=5: exactly zero_output=False, progress=True."""
        result = AgentResult(
            success=False, output='', timed_out=True, transcript_turns=5,
        )
        zero = is_zero_output_timeout(result)
        progress = is_timed_out_with_progress(result)
        assert zero is False and progress is True
        assert zero != progress  # mutually exclusive


class TestModelIdFieldDefaults:
    def test_subprocess_result_defaults_model_id_none(self):
        r = SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=10)
        assert r.model_id is None

    def test_agent_result_defaults_model_id_none(self):
        r = AgentResult(success=True, output='ok')
        assert r.model_id is None


class TestParseClaudeOutputPropagatesModelId:
    """``model_id`` reaches AgentResult on EVERY ``parse_claude_output`` branch.

    The empty-output branch matters most: a cap-killed or timed-out run
    frequently lands there, and that is exactly the run whose served model a
    saturation analysis needs to attribute.
    """

    @pytest.mark.parametrize(
        'stdout,returncode,timed_out',
        [
            ('', -15, True),
            ('not valid json', 1, False),
            (CLAUDE_VALID_JSON_STDOUT, 0, False),
        ],
        ids=['empty_stdout', 'json_decode_error', 'normal_parse'],
    )
    def test_model_id_propagates(self, stdout, returncode, timed_out):
        sub = SubprocessResult(
            stdout=stdout, stderr='', returncode=returncode, duration_ms=100,
            timed_out=timed_out, model_id='claude-sonnet-5',
        )
        assert parse_claude_output(sub).model_id == 'claude-sonnet-5'

    @pytest.mark.parametrize(
        'stdout,returncode',
        [('', 1), ('not valid json', 1), (CLAUDE_VALID_JSON_STDOUT, 0)],
        ids=['empty_stdout', 'json_decode_error', 'normal_parse'],
    )
    def test_model_id_defaults_to_none(self, stdout, returncode):
        sub = SubprocessResult(stdout=stdout, stderr='', returncode=returncode, duration_ms=100)
        assert parse_claude_output(sub).model_id is None

    def test_model_id_is_not_the_caller_alias(self):
        """The exact served id is carried verbatim; it is never back-filled
        from the caller-supplied lineage alias the envelope knows nothing of."""
        sub = SubprocessResult(
            stdout=CLAUDE_VALID_JSON_STDOUT, stderr='', returncode=0, duration_ms=100,
            model_id='claude-opus-5',
        )
        agent = parse_claude_output(sub)
        assert agent.model_id == 'claude-opus-5'
        assert agent.model_id != 'opus'


class TestCgroupResourcesPropagate:
    """``cgroup_resources``, the attempt's C5 reading, reaches AgentResult on every branch."""

    def test_both_results_default_to_none(self):
        sub = SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=10)
        assert sub.cgroup_resources is None
        assert AgentResult(success=True, output='ok').cgroup_resources is None

    @pytest.mark.parametrize(
        'stdout,returncode',
        [('', 1), ('not valid json', 1), (CLAUDE_VALID_JSON_STDOUT, 0)],
        ids=['empty_stdout', 'json_decode_error', 'normal_parse'],
    )
    def test_the_reading_is_carried_by_identity(self, stdout, returncode):
        reading = AttemptResources(
            cgroup_capture=CgroupCapture.EXIT,
            cgroup_capture_reason='read agent-1 at exit',
            cpu_usec=1000,
        )
        sub = SubprocessResult(
            stdout=stdout, stderr='', returncode=returncode, duration_ms=100,
            cgroup_resources=reading,
        )
        assert parse_claude_output(sub).cgroup_resources is reading


# ── classify_cap_kill: was this run ended by a configured ceiling? (task 4826) ─


def _cap_result(**overrides: Any) -> AgentResult:
    fields: dict[str, Any] = {'success': False, 'output': ''}
    fields.update(overrides)
    return AgentResult(**fields)


class TestClassifyCapKill:
    """``classify_cap_kill(result, *, budget_usd, max_turns, backend)`` names
    which configured ceiling ended a run — ``'budget'`` | ``'turns'`` — or None.

    The CLI subtype is authoritative; the numeric comparison is only a
    fallback for a FAILED claude run whose subtype is inconclusive.
    """

    @pytest.mark.parametrize(
        'subtype,expected',
        [('error_max_budget_usd', CapReason.BUDGET), ('error_max_turns', CapReason.TURNS)],
    )
    def test_returns_the_cap_reason_vocabulary(self, subtype, expected):
        reason = classify_cap_kill(_cap_result(subtype=subtype), budget_usd=5.0, max_turns=50)
        assert reason is expected

    @pytest.mark.parametrize('backend', ['codex', 'gemini', 'pi'])
    def test_non_claude_failed_run_past_both_ceilings_is_not_a_cap_kill(self, backend):
        """codex/gemini/pi enforce neither ceiling, so no ceiling ended a run of
        theirs however far its (estimated) cost or turn count went past one."""
        result = _cap_result(subtype='', cost_usd=9.0, turns=80, agentic_turns=80)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50, backend=backend) is None

    def test_claude_is_the_default_backend(self):
        result = _cap_result(subtype='', cost_usd=9.0, turns=3)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == CapReason.BUDGET

    def test_budget_subtype_is_budget(self):
        result = _cap_result(subtype='error_max_budget_usd', cost_usd=5.01)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=100) == 'budget'

    def test_turns_subtype_is_turns(self):
        result = _cap_result(subtype='error_max_turns', turns=100)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=100) == 'turns'

    def test_budget_subtype_holds_with_no_ceilings_known(self):
        result = _cap_result(subtype='error_max_budget_usd')
        assert classify_cap_kill(result, budget_usd=None, max_turns=None) == 'budget'

    def test_turns_subtype_holds_with_no_ceilings_known(self):
        result = _cap_result(subtype='error_max_turns')
        assert classify_cap_kill(result, budget_usd=None, max_turns=None) == 'turns'

    def test_budget_subtype_outranks_contradicting_arithmetic(self):
        """Cost far under the budget and turns AT the turn ceiling: the
        subtype still says budget, and the subtype wins."""
        result = _cap_result(subtype='error_max_budget_usd', cost_usd=0.10, turns=50)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'budget'

    def test_turns_subtype_outranks_contradicting_arithmetic(self):
        """Cost OVER the budget, which the fallback would call 'budget': the
        subtype says turns, and the subtype wins."""
        result = _cap_result(subtype='error_max_turns', cost_usd=9.0, turns=3)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'turns'

    def test_turns_subtype_counts_even_when_schema_salvaged(self):
        """A schema-salvaged run is reported success=True, but the CLI still
        ended it at the turn ceiling — the subtype is not gated on success."""
        result = _cap_result(
            success=True, subtype='error_max_turns', schema_salvaged=True, turns=50,
        )
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'turns'

    def test_successful_run_at_both_ceilings_is_not_a_cap_kill(self):
        """The false-positive guard: a healthy run that spends its full budget
        and uses every turn finished on its own terms."""
        result = _cap_result(
            success=True, subtype='success', cost_usd=5.0, turns=50, agentic_turns=50,
        )
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) is None

    def test_successful_run_over_both_ceilings_is_not_a_cap_kill(self):
        result = _cap_result(
            success=True, subtype='success', cost_usd=7.5, turns=80, agentic_turns=80,
        )
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) is None

    def test_plain_failure_under_ceilings_is_not_a_cap_kill(self):
        result = _cap_result(subtype='error_during_execution', cost_usd=0.4, turns=3)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) is None

    def test_failed_run_over_budget_with_inconclusive_subtype_is_budget(self):
        result = _cap_result(subtype='error_during_execution', cost_usd=5.2, turns=3)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'budget'

    def test_failed_run_over_turns_with_inconclusive_subtype_is_turns(self):
        result = _cap_result(subtype='', cost_usd=0.4, agentic_turns=51)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'turns'

    def test_budget_wins_when_both_fallbacks_fire(self):
        """Documented precedence: when a failed run is over BOTH ceilings with
        an inconclusive subtype, the budget ceiling is reported."""
        result = _cap_result(subtype='error_during_execution', cost_usd=6.0, turns=60)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'budget'

    def test_exact_budget_equality_is_a_hit(self):
        result = _cap_result(subtype='error_during_execution', cost_usd=5.0, turns=3)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'budget'

    def test_exact_turns_equality_is_a_hit(self):
        result = _cap_result(subtype='error_during_execution', cost_usd=0.4, agentic_turns=50)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'turns'

    def test_none_budget_disables_the_budget_fallback(self):
        result = _cap_result(subtype='error_during_execution', cost_usd=1_000.0, turns=3)
        assert classify_cap_kill(result, budget_usd=None, max_turns=50) is None

    def test_none_budget_falls_through_to_the_turns_fallback(self):
        result = _cap_result(subtype='error_during_execution', cost_usd=1_000.0, agentic_turns=50)
        assert classify_cap_kill(result, budget_usd=None, max_turns=50) == 'turns'

    def test_none_max_turns_disables_the_turns_fallback(self):
        result = _cap_result(subtype='error_during_execution', cost_usd=0.4, agentic_turns=10_000)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=None) is None

    def test_both_ceilings_none_never_raises(self):
        result = _cap_result(
            subtype='error_during_execution', cost_usd=1_000.0, agentic_turns=10_000,
        )
        assert classify_cap_kill(result, budget_usd=None, max_turns=None) is None

    def test_many_tool_results_in_few_round_trips_is_not_a_turn_cap_kill(self):
        """num_turns counts tool results, so parallel tool calls push it past
        the cap while the round-trips the cap bounds stay well under it."""
        result = _cap_result(
            subtype='error_during_execution', cost_usd=0.4, turns=60, agentic_turns=20,
        )
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) is None

    def test_unknown_agentic_turns_is_not_a_turn_cap_kill(self):
        """An unreadable transcript leaves the round-trips unknown, and an
        unknown demand is no more a cap hit than an unknown ceiling is."""
        result = _cap_result(
            subtype='error_during_execution', cost_usd=0.4, turns=60, agentic_turns=None,
        )
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) is None

    def test_round_trips_at_the_cap_is_turns_whatever_num_turns_says(self):
        result = _cap_result(
            subtype='error_during_execution', cost_usd=0.4, turns=3, agentic_turns=50,
        )
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'turns'
