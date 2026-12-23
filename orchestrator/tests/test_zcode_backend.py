"""Tests for orchestrator.agents.zcode_backend, the ZCode harness arm's translation layer.

Fixtures follow the shapes measured in plans/zcode-harness-probe-2026-11.md.
"""

from __future__ import annotations

import dataclasses
import json
import logging
import os
import stat
import subprocess
import sys
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _fake_stdio_mcp_server import fake_server_entry
from _operator_home_fixture import OPERATOR_EMAIL, OPERATOR_IGNORED_FILE, write_operator_home
from _orch_helpers import build_usage_gate
from _plan_tools_mcp_fixture import plan_tools_mcp
from _zcode_fixture import (
    BASE_URL,
    measured_output,
    on_time_log_events,
    race_log_events,
    refused_stderr,
    write_zcode_log,
    zcode_log_event,
)
from shared.agent_failure import AgentFailureKind, classify_agent_failure
from shared.cli_invoke import AttemptFacts, RetryPolicy, Wait, decide, invoke_with_cap_retry
from shared.cli_result import AgentResult, CliSubtype, SubprocessResult, is_timed_out_with_progress
from shared.config_models import AccountConfig
from shared.invocation_outcome import classify_invocation
from shared.process_cost import ProcessCostBasis
from shared.testing_retry_clock import fake_retry_clock
from shared.usage_gate import AccountVerdict, Decision

from orchestrator.agents.mcp_prestart import RELAY_SCRIPT, McpServersNotReady, stdio_relays
from orchestrator.agents.zcode_backend import (
    ZCodeEndpoint,
    ZCodeEndpointMissing,
    ZCodeRunHome,
    mcp_not_ready_result,
    parse_zcode_output,
    required_mcp_servers,
    run_zcode_with_mcp,
    unregistered_mcp_servers,
    with_unregistered_mcp_servers,
    zcode_argv,
    zcode_cli_config,
    zcode_provider_config,
    zcode_run_home,
    zcode_spawn_env,
)

pytestmark = pytest.mark.medium

TOKEN = 'k-secret-value'
ENDPOINT = ZCodeEndpoint(base_url=BASE_URL, api_key=TOKEN)
ALWAYS_DISALLOWED = 'AskUserQuestion EnterPlanMode ExitPlanMode'
PROMPT_PREFIX_BYTES = len('--prompt=')


def _subprocess_result(
    stdout: str = '', stderr: str = '', returncode: int = 0, timed_out: bool = False,
) -> SubprocessResult:
    return SubprocessResult(
        stdout=stdout, stderr=stderr, returncode=returncode, duration_ms=1234,
        timed_out=timed_out,
    )


def _recording_cost_of():
    calls: list[tuple[int, int, int]] = []

    def cost_of(uncached_input: int, output: int, cached_input: int) -> float:
        calls.append((uncached_input, output, cached_input))
        return 0.001 * uncached_input + 0.01 * output + 0.0001 * cached_input

    return cost_of, calls


class TestZCodeEndpoint:

    def test_reads_the_endpoint_pair_into_a_frozen_value(self):
        endpoint = ZCodeEndpoint.from_env_overrides(
            {'ANTHROPIC_BASE_URL': BASE_URL, 'ANTHROPIC_AUTH_TOKEN': TOKEN, 'OTHER': 'x'},
        )
        assert endpoint == ZCodeEndpoint(base_url=BASE_URL, api_key=TOKEN)
        for field in dataclasses.fields(endpoint):
            with pytest.raises(dataclasses.FrozenInstanceError):
                setattr(endpoint, field.name, 'other')

    @pytest.mark.parametrize('token', [None, '', '   '])
    def test_a_missing_or_blank_key_is_refused_without_leaking_the_value(self, token):
        env = {'ANTHROPIC_BASE_URL': BASE_URL}
        if token is not None:
            env['ANTHROPIC_AUTH_TOKEN'] = token
        with pytest.raises(ZCodeEndpointMissing) as excinfo:
            ZCodeEndpoint.from_env_overrides(env)
        message = str(excinfo.value)
        assert 'ANTHROPIC_AUTH_TOKEN' in message
        assert 'ANTHROPIC_BASE_URL' not in message
        assert BASE_URL not in message

    def test_a_missing_base_url_is_refused_without_leaking_the_token(self):
        with pytest.raises(ZCodeEndpointMissing) as excinfo:
            ZCodeEndpoint.from_env_overrides({'ANTHROPIC_AUTH_TOKEN': TOKEN})
        message = str(excinfo.value)
        assert 'ANTHROPIC_BASE_URL' in message
        assert TOKEN not in message

    @pytest.mark.parametrize('env', [None, {}])
    def test_no_overrides_names_both_variables(self, env):
        with pytest.raises(ZCodeEndpointMissing) as excinfo:
            ZCodeEndpoint.from_env_overrides(env)
        message = str(excinfo.value)
        assert 'ANTHROPIC_BASE_URL' in message
        assert 'ANTHROPIC_AUTH_TOKEN' in message

    def test_the_refusal_is_a_value_error(self):
        assert issubclass(ZCodeEndpointMissing, ValueError)

    def test_the_key_stays_out_of_the_repr(self):
        assert TOKEN not in repr(ZCodeEndpoint(base_url=BASE_URL, api_key=TOKEN))


class TestZCodeProviderConfig:

    def test_one_anthropic_messages_rule_selected_as_the_default(self):
        doc = zcode_provider_config('glm-5.3', ENDPOINT)
        assert doc['schemaVersion'] == 1
        config = doc['config']
        [rule] = config['providerConfigRules']['providerRules']
        provider = rule['config']
        assert provider['group'] == 'standard-personal'
        assert provider['api'] == {'type': 'anthropic-messages', 'baseUrl': BASE_URL}
        assert provider['access'] == {'type': 'api-key', 'apiKey': TOKEN}
        assert provider['personalModelIds'] == ['glm-5.3']
        assert config['defaultModelSelection'] == {
            'providerId': rule['providerId'], 'modelId': 'glm-5.3',
        }
        assert config['modelConfigRules'] == {
            'providerModelRules': [], 'manualProviderModelRules': [],
        }

    def test_only_keys_the_strict_upstream_codec_accepts(self):
        doc = zcode_provider_config('glm-5.3', ENDPOINT)
        assert set(doc) == {'schemaVersion', 'config'}
        assert set(doc['config']) <= {
            'providerOrder', 'providerConfigRules', 'modelConfigRules', 'defaultModelSelection',
        }

    def test_the_document_is_json_serialisable(self):
        doc = zcode_provider_config('glm-5.3', ENDPOINT)
        assert json.loads(json.dumps(doc)) == doc


class TestZCodeCliConfig:

    @pytest.mark.parametrize('declared_type', [{}, {'type': 'stdio'}])
    def test_a_stdio_server_maps_to_an_enabled_user_scope_server(self, declared_type):
        mcp_config = {'mcpServers': {'plan-tools': {
            **declared_type, 'command': '/venv/bin/python', 'args': ['-m', 'plan_tools'],
            'env': {'PLAN_PATH': '/wt/.task/plan.json'},
        }}}
        doc = zcode_cli_config(mcp_config, relays=())
        assert doc['features'] == {'mcp': True}
        assert doc['mcp']['servers'] == {'plan-tools': {
            'type': 'stdio', 'command': '/venv/bin/python', 'args': ['-m', 'plan_tools'],
            'env': {'PLAN_PATH': '/wt/.task/plan.json'}, 'enabled': True,
            'protocolVersion': 'legacy',
        }}

    def test_a_relayed_server_is_written_as_its_relay_entry(self, tmp_path):
        mcp_config = {'mcpServers': {
            'plan-tools': {
                'command': '/venv/bin/python', 'args': ['-m', 'plan_tools'],
                'env': {'PLAN_PATH': '/wt/.task/plan.json'},
            },
            'other-stdio': {'command': 'srv', 'args': ['a']},
            'fused-memory': {'type': 'http', 'url': 'http://127.0.0.1:8002/mcp'},
        }}
        relays = stdio_relays(mcp_config, tmp_path)
        doc = zcode_cli_config(mcp_config, relays=relays)
        assert doc['mcp']['servers'] == {
            'plan-tools': {
                'type': 'stdio', 'command': sys.executable,
                'args': ['-I', str(RELAY_SCRIPT), str(tmp_path / '0.sock')],
                'env': {}, 'enabled': True, 'protocolVersion': 'legacy',
            },
            'other-stdio': {
                'type': 'stdio', 'command': 'srv', 'args': ['a'], 'env': {}, 'enabled': True,
                'protocolVersion': 'legacy',
            },
            'fused-memory': {
                'type': 'http', 'url': 'http://127.0.0.1:8002/mcp', 'enabled': True,
            },
        }

    def test_a_stdio_server_without_args_or_env_gets_empty_ones(self):
        doc = zcode_cli_config({'mcpServers': {'bare': {'command': 'srv'}}})
        assert doc['mcp']['servers']['bare'] == {
            'type': 'stdio', 'command': 'srv', 'args': [], 'env': {}, 'enabled': True,
            'protocolVersion': 'legacy',
        }

    def test_a_relayed_server_skips_zcode_s_discover_probe(self, tmp_path):
        mcp_config = {'mcpServers': {'plan-tools': {
            'type': 'stdio', 'command': '/venv/bin/python', 'args': ['-m', 'plan_tools'],
        }}}
        relays = stdio_relays(mcp_config, tmp_path)
        doc = zcode_cli_config(mcp_config, relays=relays)
        assert doc['mcp']['servers']['plan-tools']['protocolVersion'] == 'legacy'

    @pytest.mark.parametrize('transport', ['http', 'sse'])
    def test_a_url_server_keeps_its_transport_and_headers(self, transport):
        doc = zcode_cli_config({'mcpServers': {
            'remote': {'type': transport, 'url': 'http://127.0.0.1:8002/mcp',
                       'headers': {'X-Task': '5399'}},
            'plain': {'type': transport, 'url': 'http://127.0.0.1:8003/mcp'},
        }})
        assert doc['mcp']['servers'] == {
            'remote': {'type': transport, 'url': 'http://127.0.0.1:8002/mcp',
                       'headers': {'X-Task': '5399'}, 'enabled': True},
            'plain': {'type': transport, 'url': 'http://127.0.0.1:8003/mcp', 'enabled': True},
        }

    def test_a_url_server_without_a_type_is_http(self):
        doc = zcode_cli_config({'mcpServers': {'remote': {'url': 'http://h/mcp'}}})
        assert doc['mcp']['servers']['remote'] == {
            'type': 'http', 'url': 'http://h/mcp', 'enabled': True,
        }

    @pytest.mark.parametrize('mcp_config', [None, {}, {'mcpServers': {}}])
    def test_no_servers_turns_the_mcp_feature_off(self, mcp_config):
        doc = zcode_cli_config(mcp_config)
        assert doc['features'] == {'mcp': False}
        assert doc['mcp']['servers'] == {}

    def test_a_server_with_neither_command_nor_url_is_refused_by_name(self):
        with pytest.raises(ValueError, match='broken-server'):
            zcode_cli_config({'mcpServers': {'broken-server': {'args': ['x']}}})


def _home_at(path: Path) -> ZCodeRunHome:
    return ZCodeRunHome(
        root=path, provider_config_path=path / 'provider_config.json',
        operator_home=OPERATOR_HOME, workspace=path / 'workspace', relays=(),
        log_dir=path / '.zcode' / 'cli' / 'log',
    )


class TestZCodeArgv:

    def test_the_headless_argv_runs_in_the_home_s_workspace_without_the_interactive_tools(
        self, tmp_path,
    ):
        home = _home_at(tmp_path)
        argv = zcode_argv('do step-1', home, None)
        assert argv == [
            'zcode', '--prompt=do step-1', '--cwd', str(home.workspace), '--mode', 'yolo',
            '--output-format', 'json', '--no-color', '--disallowed-tools', ALWAYS_DISALLOWED,
        ]

    @pytest.mark.parametrize('prompt', ['- do step-1', '---\ntitle: x\n---\n', '--cwd=/', ''])
    def test_a_prompt_that_looks_like_an_option_stays_inline_in_one_token(self, tmp_path, prompt):
        home = _home_at(tmp_path)
        argv = zcode_argv(prompt, home, None)
        assert argv[1] == f'--prompt={prompt}'
        assert argv[2:4] == ['--cwd', str(home.workspace)]

    def test_plain_tool_names_are_appended_once(self, tmp_path):
        argv = zcode_argv('p', _home_at(tmp_path), [
            'Write', 'mcp__plan-tools__mark_step_done', 'Write', 'AskUserQuestion',
        ])
        assert argv[-2:] == [
            '--disallowed-tools',
            f'{ALWAYS_DISALLOWED} Write mcp__plan-tools__mark_step_done',
        ]

    @pytest.mark.parametrize('spec', ['Bash(git push:*)', 'mcp__x__*'])
    def test_a_pattern_spec_is_dropped_loudly_not_widened_to_the_whole_tool(
        self, tmp_path, caplog, spec,
    ):
        with caplog.at_level(logging.WARNING, logger='orchestrator.agents.zcode_backend'):
            argv = zcode_argv('p', _home_at(tmp_path), [spec, 'Write'])
        names = argv[argv.index('--disallowed-tools') + 1]
        assert names == f'{ALWAYS_DISALLOWED} Write'
        assert spec not in ' '.join(argv)
        assert 'Bash' not in names.split()
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert any(spec in r.getMessage() for r in warnings)

    def test_the_largest_single_argument_linux_accepts_passes(self, tmp_path):
        prompt = 'x' * (131071 - PROMPT_PREFIX_BYTES)
        assert zcode_argv(prompt, _home_at(tmp_path), None)[1] == f'--prompt={prompt}'

    @pytest.mark.parametrize('n_bytes', [
        131072 - PROMPT_PREFIX_BYTES, 131072, 131073, 200_000,
    ])
    def test_a_prompt_beyond_max_arg_strlen_is_refused_with_its_byte_count(
        self, tmp_path, n_bytes,
    ):
        with pytest.raises(ValueError, match=str(n_bytes)):
            zcode_argv('x' * n_bytes, _home_at(tmp_path), None)

    def test_the_refusal_counts_the_flag_prefix_in_the_argument_size(self, tmp_path):
        n_bytes = 131072 - PROMPT_PREFIX_BYTES
        with pytest.raises(ValueError, match='131072 bytes, but'):
            zcode_argv('x' * n_bytes, _home_at(tmp_path), None)

    def test_the_bound_counts_utf8_bytes_not_characters(self, tmp_path):
        prompt = 'é' * 70_000
        with pytest.raises(ValueError, match='140000'):
            zcode_argv(prompt, _home_at(tmp_path), None)


class TestParseZCodeOutput:

    def test_the_measured_success_json(self):
        cost_of, calls = _recording_cost_of()
        result = parse_zcode_output(
            _subprocess_result(stdout=json.dumps(measured_output())), cost_of=cost_of,
        )
        assert result.success is True
        assert result.subtype is CliSubtype.SUCCESS
        assert result.output == 'probe complete'
        assert result.session_id == 'sess-123'
        assert result.turns == 2
        assert result.input_tokens == 600
        assert result.cache_read_tokens == 300
        assert result.cache_create_tokens == 100
        assert result.output_tokens == 50
        assert result.duration_ms == 1234
        assert calls == [(600, 50, 400)]
        assert result.cost_usd == cost_of(600, 50, 400)
        assert result.cost_basis is ProcessCostBasis.USAGE_ESTIMATE
        assert result.timed_out is False

    def test_cached_tokens_above_input_clamp_the_uncached_input_to_zero(self, caplog):
        payload = measured_output()
        payload['usage'].update(inputTokens=200, cacheReadTokens=300, cacheWriteTokens=100)
        cost_of, calls = _recording_cost_of()
        with caplog.at_level(logging.WARNING, logger='orchestrator.agents.zcode_backend'):
            result = parse_zcode_output(
                _subprocess_result(stdout=json.dumps(payload)), cost_of=cost_of,
            )
        assert result.input_tokens == 0
        assert calls == [(0, 50, 400)]
        assert any(r.levelno == logging.WARNING for r in caplog.records)

    def test_an_error_exit_reports_stderr_not_stdout(self):
        cost_of, _ = _recording_cost_of()
        result = parse_zcode_output(
            _subprocess_result(stdout='partial reply text', stderr='Error: boom', returncode=1),
            cost_of=cost_of,
        )
        assert result.success is False
        assert result.subtype is CliSubtype.ERROR
        assert 'boom' in result.output
        assert 'partial reply text' not in result.output
        assert result.stderr == 'Error: boom'

    def test_an_error_exit_carries_the_provider_response_status(self):
        cost_of, _ = _recording_cost_of()
        result = parse_zcode_output(
            _subprocess_result(stdout='', stderr=refused_stderr(429), returncode=1),
            cost_of=cost_of,
        )
        assert result.success is False
        assert result.api_error_status == 429

    def test_the_last_response_status_in_stderr_wins(self):
        cost_of, _ = _recording_cost_of()
        result = parse_zcode_output(
            _subprocess_result(
                stdout='', stderr=refused_stderr(503) + refused_stderr(429), returncode=1,
            ),
            cost_of=cost_of,
        )
        assert result.api_error_status == 429

    def test_an_error_exit_without_a_response_status_carries_none(self):
        cost_of, _ = _recording_cost_of()
        result = parse_zcode_output(
            _subprocess_result(stdout='', stderr='Error: boom', returncode=1),
            cost_of=cost_of,
        )
        assert result.api_error_status is None

    def test_a_timed_out_run_carries_the_provider_response_status(self):
        cost_of, _ = _recording_cost_of()
        result = parse_zcode_output(
            _subprocess_result(stderr=refused_stderr(529), returncode=-9, timed_out=True),
            cost_of=cost_of,
        )
        assert result.success is False
        assert result.subtype is CliSubtype.ERROR
        assert result.api_error_status == 529

    def test_empty_stdout_is_an_empty_output_failure(self):
        cost_of, _ = _recording_cost_of()
        result = parse_zcode_output(_subprocess_result(stdout='  \n'), cost_of=cost_of)
        assert result.success is False
        assert result.subtype is CliSubtype.ERROR_EMPTY_OUTPUT

    def test_non_json_stdout_on_a_clean_exit_is_a_failure(self):
        cost_of, _ = _recording_cost_of()
        result = parse_zcode_output(_subprocess_result(stdout='not json'), cost_of=cost_of)
        assert result.success is False
        assert result.subtype is CliSubtype.ERROR

    @pytest.mark.parametrize('timed_out', [False, True])
    @pytest.mark.parametrize(('stdout', 'stderr', 'returncode'), [
        (json.dumps(measured_output()), '', 0),
        ('partial', 'Error: boom', 1),
        ('', '', 0),
        ('not json', '', 0),
        ('', 'Process killed after 1s timeout (SIGTERM+SIGKILL)', 1),
    ])
    def test_timed_out_is_propagated_on_every_path(self, stdout, stderr, returncode, timed_out):
        cost_of, _ = _recording_cost_of()
        result = parse_zcode_output(
            _subprocess_result(stdout=stdout, stderr=stderr, returncode=returncode,
                               timed_out=timed_out),
            cost_of=cost_of,
        )
        assert result.timed_out is timed_out
        if timed_out:
            assert result.success is False

    def test_a_killed_run_reports_its_turn_count_as_unknown(self):
        cost_of, _ = _recording_cost_of()
        result = parse_zcode_output(
            _subprocess_result(stderr='Process killed after 1s timeout (SIGTERM+SIGKILL)',
                               returncode=1, timed_out=True),
            cost_of=cost_of,
        )
        assert result.transcript_turns is None
        assert result.turns == 0
        assert is_timed_out_with_progress(result) is False

    # -- provider_retry_at: the retry-after of the refusal's own dump (task 14767) --

    NOW = datetime(2026, 11, 13, 18, 18, tzinfo=UTC)

    def _refused(self, stderr: str, **kwargs) -> AgentResult:
        return parse_zcode_output(
            _subprocess_result(stdout='', stderr=stderr, returncode=1),
            cost_of=_recording_cost_of()[0], **kwargs,
        )

    def test_a_refusal_carries_its_retry_after_from_the_completion_time(self):
        result = self._refused(refused_stderr(429), now=self.NOW)
        assert result.provider_retry_at == self.NOW + timedelta(seconds=9827)

    def test_a_dump_without_a_retry_after_carries_none(self):
        result = self._refused(refused_stderr(429, retry_after=None), now=self.NOW)
        assert result.provider_retry_at is None

    def test_an_earlier_dump_s_retry_after_is_never_lent_to_the_last(self):
        stderr = refused_stderr(503, retry_after='60') + refused_stderr(429, retry_after=None)
        assert self._refused(stderr, now=self.NOW).provider_retry_at is None

    def test_the_last_dump_s_retry_after_is_read(self):
        stderr = refused_stderr(503, retry_after=None) + refused_stderr(429)
        result = self._refused(stderr, now=self.NOW)
        assert result.provider_retry_at == self.NOW + timedelta(seconds=9827)

    def test_an_http_date_retry_after_is_not_read(self):
        stderr = refused_stderr(429, retry_after='Wed, 21 Dec 2026 07:00:00 GMT')
        assert self._refused(stderr, now=self.NOW).provider_retry_at is None

    def test_a_timed_out_run_carries_the_retry_after(self):
        result = parse_zcode_output(
            _subprocess_result(stderr=refused_stderr(429), returncode=-9, timed_out=True),
            cost_of=_recording_cost_of()[0], now=self.NOW,
        )
        assert result.provider_retry_at == self.NOW + timedelta(seconds=9827)

    def test_a_successful_run_carries_none(self):
        result = parse_zcode_output(
            _subprocess_result(stdout=json.dumps(measured_output())),
            cost_of=_recording_cost_of()[0], now=self.NOW,
        )
        assert result.provider_retry_at is None

    @pytest.mark.parametrize('retry_after', ['400000000000', '99999999999999'])
    def test_a_retry_after_past_any_datetime_carries_none(self, retry_after):
        """An absurd header in untrusted stderr is an unknown reset, never a crash:
        the first overflows the datetime, the second the timedelta itself."""
        result = self._refused(refused_stderr(429, retry_after=retry_after), now=self.NOW)
        assert result.api_error_status == 429
        assert result.provider_retry_at is None

    def test_a_naive_now_is_refused_by_name(self):
        naive = self.NOW.replace(tzinfo=None)
        with pytest.raises(ValueError, match='tz-aware now'):
            self._refused(refused_stderr(429), now=naive)

    def test_without_now_the_retry_after_is_taken_from_the_wall_clock(self):
        before = datetime.now(UTC)
        result = self._refused(refused_stderr(429))
        after = datetime.now(UTC)
        assert result.provider_retry_at is not None
        window = timedelta(seconds=9827)
        assert before + window <= result.provider_retry_at <= after + window


class TestZCodeRejectionThroughCapRetry:

    @pytest.mark.asyncio
    @pytest.mark.parametrize('status', [401, 403])
    async def test_a_rejected_zcode_key_leaves_the_claude_pool_alone(self, status):
        rejected = parse_zcode_output(
            _subprocess_result(stdout='', stderr=refused_stderr(status), returncode=1),
            cost_of=_recording_cost_of()[0],
        )
        gate = build_usage_gate(
            [
                AccountConfig(name='max-a', oauth_token_env='CLAUDE_OAUTH_A'),
                AccountConfig(name='max-b', oauth_token_env='CLAUDE_OAUTH_B'),
            ],
            ['tok-a', 'tok-b'],
        )
        dispatches: list[dict] = []

        async def invoke_fn(**kwargs):
            dispatches.append(kwargs)
            return rejected

        got = await invoke_with_cap_retry(
            gate, 'zcode-auth', invoke_fn=invoke_fn, backend='zcode',
            park_on_frozen_pool=False, prompt='hi',
        )

        assert len(dispatches) == 1
        assert got is rejected
        assert got.api_error_status == status
        assert gate.auth_failed_account_names == ()
        assert gate.active_account_name == 'max-a'

    @pytest.mark.defect('followup:14766:bfae64840cf7e511')
    @pytest.mark.asyncio
    async def test_a_plan_refusal_is_waited_out_and_redispatched(self):
        """A Z.ai 429 is the plan's cap: the loop waits it out and redispatches
        instead of returning the refusal, and the Claude pool stays untouched."""
        got, answered, dispatches, fake, gate = await _refused_then_answered(refused_stderr(429))

        assert len(dispatches) == 2
        assert got is answered
        assert len(fake.sleeps) == 1
        assert gate.active_account_name == 'max-a'
        assert gate.is_paused is False
        assert gate.auth_failed_account_names == ()

    def test_the_wait_lasts_the_providers_retry_after(self):
        """A refusal parsed at zcode's completion and observed at that same
        moment waits exactly its retry-after (decide's row for a non-pool cap)."""
        refused = parse_zcode_output(
            _subprocess_result(stdout='', stderr=refused_stderr(429), returncode=1),
            cost_of=_recording_cost_of()[0], now=_COMPLETION,
        )
        outcome = classify_invocation(refused, strict_confirm=False, backend='zcode')
        step = decide(
            Decision(outcome, AccountVerdict.NOT_ACCOUNT, '', None),
            AttemptFacts(
                result=refused, backend='zcode', leases_account=False, armed=False,
                cli_rejections_used=0, cap_hits=0, elapsed_secs=0.0, observed_at=_COMPLETION,
            ),
            RetryPolicy(
                resume_on_cap_hit=False, cap_wait_sanity_secs=None, max_cap_retries=None,
                num_accounts=2,
            ),
        )

        assert isinstance(step, Wait)
        assert step.seconds == 9827


_COMPLETION = datetime(2026, 11, 13, 18, 18, tzinfo=UTC)


async def _refused_then_answered(stderr: str):
    """Run invoke_with_cap_retry for zcode against a two-account Claude gate,
    with a first dispatch the provider refused (*stderr*) and an answered second.

    Returns (got, answered, dispatches, fake clock, gate).
    """
    refused = parse_zcode_output(
        _subprocess_result(stdout='', stderr=stderr, returncode=1),
        cost_of=_recording_cost_of()[0],
    )
    answered = parse_zcode_output(
        _subprocess_result(stdout=json.dumps(measured_output())),
        cost_of=_recording_cost_of()[0],
    )
    gate = build_usage_gate(
        [
            AccountConfig(name='max-a', oauth_token_env='CLAUDE_OAUTH_A'),
            AccountConfig(name='max-b', oauth_token_env='CLAUDE_OAUTH_B'),
        ],
        ['tok-a', 'tok-b'],
    )
    dispatches: list[dict] = []

    async def invoke_fn(**kwargs):
        dispatches.append(kwargs)
        return refused if len(dispatches) == 1 else answered

    fake, clock = fake_retry_clock()
    got = await invoke_with_cap_retry(
        gate, 'zcode-cap', invoke_fn=invoke_fn, backend='zcode',
        park_on_frozen_pool=False, prompt='hi', clock=clock,
    )
    return got, answered, dispatches, fake, gate


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.stat().st_mode)


OPERATOR_HOME = Path('/home/operator')
WORKTREE = Path('/srv/worktree')


def _run_home(
    system_prompt: str = 'SYS PROMPT', operator_home: Path = OPERATOR_HOME,
    worktree: Path = WORKTREE,
):
    return zcode_run_home(
        system_prompt=system_prompt, model='glm-5.3', endpoint=ENDPOINT,
        mcp_config=plan_tools_mcp(), operator_home=operator_home, worktree=worktree,
    )


class TestZCodeRunHome:

    def test_the_home_holds_the_provider_mcp_and_instruction_files(self, tmp_path):
        with _run_home() as home:
            assert home.root.is_dir()
            assert _mode(home.root) == 0o700
            assert home.root.is_relative_to(Path(tempfile.gettempdir()))
            assert not home.root.is_relative_to(tmp_path)
            assert home.provider_config_path == home.root / '.zcode' / 'v2' / 'provider_config.json'
            assert json.loads(home.provider_config_path.read_text()) == zcode_provider_config(
                'glm-5.3', ENDPOINT,
            )
            assert _mode(home.provider_config_path) == 0o600
            cli_config = home.root / '.zcode' / 'cli' / 'config.json'
            assert json.loads(cli_config.read_text()) == zcode_cli_config(
                plan_tools_mcp(), relays=home.relays,
            )
            assert (home.root / '.zcode' / 'AGENTS.md').read_text() == 'SYS PROMPT'
            assert (home.root / 'tmp').is_dir()

    def test_the_home_relays_its_per_invocation_servers_over_sockets_inside_it(self, tmp_path):
        mcp_config = {'mcpServers': {
            'plan-tools': fake_server_entry('plan-tools', tmp_path),
            'fused-memory': {'type': 'http', 'url': 'http://127.0.0.1:8002/mcp'},
        }}
        with zcode_run_home(
            system_prompt='SYS', model='glm-5.3', endpoint=ENDPOINT, mcp_config=mcp_config,
            operator_home=OPERATOR_HOME, worktree=WORKTREE,
        ) as home:
            socket_dir = home.root / 'mcp'
            assert home.relays == stdio_relays(mcp_config, socket_dir)
            assert [relay.name for relay in home.relays] == ['plan-tools']
            assert all(relay.socket_path.parent == socket_dir for relay in home.relays)
            assert _mode(socket_dir) == 0o700
            servers = json.loads(
                (home.root / '.zcode' / 'cli' / 'config.json').read_text(),
            )['mcp']['servers']
            [relay] = home.relays
            assert servers['plan-tools']['args'] == relay.relay_entry()['args']
            assert servers['plan-tools']['protocolVersion'] == 'legacy'
            assert servers['fused-memory']['url'] == 'http://127.0.0.1:8002/mcp'
            assert 'protocolVersion' not in servers['fused-memory']

    def test_the_home_holds_zcode_s_log_dir(self):
        with _run_home() as home:
            assert home.log_dir == home.root / '.zcode' / 'cli' / 'log'

    def test_the_home_carries_the_operator_home(self, tmp_path):
        with _run_home(operator_home=tmp_path / 'op') as home:
            assert home.operator_home == tmp_path / 'op'

    def test_each_invocation_gets_a_fresh_home(self):
        with _run_home() as first, _run_home() as second:
            assert first.root != second.root

    def test_the_home_value_is_frozen(self):
        with _run_home() as home:
            for field in dataclasses.fields(ZCodeRunHome):
                with pytest.raises(dataclasses.FrozenInstanceError):
                    setattr(home, field.name, Path('/elsewhere'))

    def test_the_home_is_removed_after_the_block(self):
        with _run_home() as home:
            root = home.root
        assert not root.exists()

    def test_the_home_is_removed_when_the_block_raises(self):
        with pytest.raises(RuntimeError, match='body failed'), _run_home() as home:
            root = home.root
            raise RuntimeError('body failed')
        assert not root.exists()

    def test_zcode_runs_in_a_link_to_the_worktree_inside_the_home(self, tmp_path):
        wt = tmp_path / 'wt'
        wt.mkdir()
        with _run_home(worktree=wt) as home:
            assert home.workspace.parent == home.root
            assert home.workspace.is_symlink()
            assert home.workspace.resolve() == wt.resolve()

    def test_the_home_holds_an_empty_env_file(self):
        with _run_home() as home:
            sentinel = home.root / '.env'
            assert sentinel.is_file()
            assert not sentinel.is_symlink()
            assert sentinel.read_text() == ''

    def test_removing_the_home_leaves_the_worktree_in_place(self, tmp_path):
        wt = tmp_path / 'wt'
        wt.mkdir()
        (wt / 'kept.txt').write_text('kept\n')
        with _run_home(worktree=wt) as home:
            root = home.root
        assert not root.exists()
        assert (wt / 'kept.txt').read_text() == 'kept\n'


class TestZCodeSpawnEnv:

    def test_the_child_env_points_zcode_at_the_run_home_and_drops_every_secret(self):
        base_env = {
            'PATH': '/usr/local/bin:/usr/bin',
            'ZAI_API_KEY': 'zai-secret',
            'ANTHROPIC_AUTH_TOKEN': TOKEN,
            'ANTHROPIC_BASE_URL': BASE_URL,
            'SOME_TOKEN': 'some-secret',
            'CLAUDE_CODE_OAUTH_TOKEN': 'claude-secret',
            'HOME': '/home/operator',
        }
        with _run_home() as home:
            env = zcode_spawn_env(base_env, home)
            assert env['HOME'] == str(home.root)
            assert env['USERPROFILE'] == str(home.root)
            assert env['ZCODE_DATA_BASE_DIR'] == str(home.root)
            assert env['ZCODE_PERSONAL_PROVIDER_CONFIG_FILE'] == str(home.provider_config_path)
            assert env['ZCODE_LOG_DIR'] == str(home.log_dir)
            assert env['TMPDIR'] == str(home.root / 'tmp')
        assert env['PATH'] == '/usr/local/bin:/usr/bin'
        for name in ('ZAI_API_KEY', 'ANTHROPIC_AUTH_TOKEN', 'ANTHROPIC_BASE_URL', 'SOME_TOKEN',
                     'CLAUDE_CODE_OAUTH_TOKEN'):
            assert name not in env
        assert TOKEN not in env.values()

    def test_the_operator_tool_homes_default_under_the_operator_home(self):
        with _run_home() as home:
            env = zcode_spawn_env({'PATH': '/usr/bin', 'HOME': '/home/operator'}, home)
            assert env['HOME'] == str(home.root)
        assert env['XDG_CONFIG_HOME'] == '/home/operator/.config'
        assert env['XDG_CACHE_HOME'] == '/home/operator/.cache'
        assert env['XDG_DATA_HOME'] == '/home/operator/.local/share'
        assert env['XDG_STATE_HOME'] == '/home/operator/.local/state'
        assert env['CARGO_HOME'] == '/home/operator/.cargo'
        assert env['RUSTUP_HOME'] == '/home/operator/.rustup'

    def test_an_inherited_tool_home_wins_verbatim(self):
        base_env = {'HOME': '/home/operator', 'CARGO_HOME': '/opt/cargo',
                    'XDG_CACHE_HOME': '/var/cache/op'}
        with _run_home() as home:
            env = zcode_spawn_env(base_env, home)
        assert env['CARGO_HOME'] == '/opt/cargo'
        assert env['XDG_CACHE_HOME'] == '/var/cache/op'
        assert env['RUSTUP_HOME'] == '/home/operator/.rustup'

    def test_a_blank_inherited_tool_home_falls_back_to_the_operator_default(self):
        base_env = {'HOME': '/home/operator', 'CARGO_HOME': '', 'XDG_CONFIG_HOME': ''}
        with _run_home() as home:
            env = zcode_spawn_env(base_env, home)
        assert env['CARGO_HOME'] == '/home/operator/.cargo'
        assert env['XDG_CONFIG_HOME'] == '/home/operator/.config'


def _git(repo: Path, env: dict[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ['git', *args], cwd=repo, env=env, capture_output=True, text=True, check=False,
    )


def _repo(root: Path) -> Path:
    root.mkdir()
    subprocess.run(['git', 'init', '-q', str(root)], check=True, env={
        'PATH': os.environ['PATH'], 'HOME': str(root), 'GIT_CONFIG_NOSYSTEM': '1',
    })
    (root / 'kept.txt').write_text('kept\n')
    (root / OPERATOR_IGNORED_FILE).write_text('dropped\n')
    return root


def _operator_env(operator_home: Path) -> dict[str, str]:
    return {'PATH': os.environ['PATH'], 'HOME': str(operator_home), 'GIT_CONFIG_NOSYSTEM': '1'}


class TestZCodeSpawnEnvGit:

    @pytest.mark.parametrize('home_name', ['operator', 'op#1;x', 'op"q\\z'])
    def test_git_sees_the_operator_identity_and_excludes(self, tmp_path, home_name):
        op = write_operator_home(tmp_path / home_name)
        repo = _repo(tmp_path / 'repo')
        with _run_home(operator_home=op) as home:
            env = zcode_spawn_env(_operator_env(op), home)
            ident = _git(repo, env, 'var', 'GIT_AUTHOR_IDENT')
            staged = _git(repo, env, 'add', '-A', '--dry-run')
        assert ident.returncode == 0, ident.stderr
        assert OPERATOR_EMAIL in ident.stdout
        assert staged.returncode == 0, staged.stderr
        assert 'kept.txt' in staged.stdout
        assert OPERATOR_IGNORED_FILE not in staged.stdout

    def test_an_operator_home_without_a_gitconfig_is_not_an_error(self, tmp_path):
        op = write_operator_home(tmp_path / 'operator', with_gitconfig=False)
        repo = _repo(tmp_path / 'repo')
        with _run_home(operator_home=op) as home:
            status = _git(repo, zcode_spawn_env(_operator_env(op), home), 'status')
        assert status.returncode == 0, status.stderr


class TestRequiredMcpServers:

    def test_the_configured_per_invocation_servers_whatever_their_transport(self, tmp_path):
        mcp_config = {'mcpServers': {
            'plan-tools': fake_server_entry('plan-tools', tmp_path),
            'verdict-tools': {'type': 'http', 'url': 'http://127.0.0.1:9000/mcp'},
            'fused-memory': {'type': 'http', 'url': 'http://127.0.0.1:8002/mcp'},
        }}
        assert required_mcp_servers(mcp_config) == frozenset({'plan-tools', 'verdict-tools'})

    @pytest.mark.parametrize('mcp_config', [None, {}, {'mcpServers': {}}])
    def test_no_servers_require_nothing(self, mcp_config):
        assert required_mcp_servers(mcp_config) == frozenset()


PLAN_TOOLS = frozenset({'plan-tools'})
BOTH = frozenset({'plan-tools', 'verdict-tools'})


class TestUnregisteredMcpServers:

    def test_the_measured_startup_window_miss_is_unregistered(self, tmp_path):
        write_zcode_log(tmp_path, race_log_events())
        assert unregistered_mcp_servers(tmp_path, PLAN_TOOLS, run_succeeded=True) == PLAN_TOOLS

    def test_a_server_connected_before_the_first_registration_is_registered(self, tmp_path):
        write_zcode_log(tmp_path, on_time_log_events('plan-tools'))
        assert unregistered_mcp_servers(tmp_path, PLAN_TOOLS, run_succeeded=True) == frozenset()

    def test_only_the_server_that_missed_the_snapshot_is_returned(self, tmp_path):
        write_zcode_log(tmp_path, [
            *on_time_log_events('plan-tools'),
            zcode_log_event('mcp.server.connected', mcpServerName='verdict-tools'),
        ])
        assert unregistered_mcp_servers(tmp_path, BOTH, run_succeeded=True) == frozenset(
            {'verdict-tools'},
        )

    def test_no_registration_event_flags_every_server_of_a_successful_run(self, tmp_path):
        write_zcode_log(tmp_path, [zcode_log_event('mcp.server.connected', mcpServerName='plan-tools')])
        assert unregistered_mcp_servers(tmp_path, BOTH, run_succeeded=True) == BOTH

    def test_no_registration_event_flags_nothing_on_a_failed_run(self, tmp_path):
        write_zcode_log(tmp_path, [zcode_log_event('mcp.server.connect.started', mcpServerName='plan-tools')])
        assert unregistered_mcp_servers(tmp_path, BOTH, run_succeeded=False) == frozenset()

    @pytest.mark.parametrize(('run_succeeded', 'expected'), [(True, BOTH), (False, frozenset())])
    def test_a_missing_log_dir_reads_as_no_registration_event(self, tmp_path, run_succeeded, expected):
        missing = tmp_path / 'never-written'
        assert unregistered_mcp_servers(missing, BOTH, run_succeeded=run_succeeded) == expected

    def test_a_run_spanning_midnight_is_read_across_both_files_in_name_order(self, tmp_path):
        write_zcode_log(
            tmp_path, [zcode_log_event('mcp.server.connected', mcpServerName='plan-tools')],
            date='2026-12-20',
        )
        write_zcode_log(
            tmp_path, [zcode_log_event('mcp.tools.registered', registeredToolCount=3)],
            date='2026-12-21',
        )
        assert unregistered_mcp_servers(tmp_path, PLAN_TOOLS, run_succeeded=True) == frozenset()

    def test_blank_non_json_and_non_object_lines_are_skipped(self, tmp_path):
        write_zcode_log(tmp_path, [
            '', 'not json {', '[1, 2]', '"a string"',
            *on_time_log_events('plan-tools'),
        ])
        assert unregistered_mcp_servers(tmp_path, PLAN_TOOLS, run_succeeded=True) == frozenset()

    def test_nothing_required_reads_nothing(self, tmp_path):
        write_zcode_log(tmp_path, race_log_events())
        assert unregistered_mcp_servers(tmp_path, frozenset(), run_succeeded=True) == frozenset()
        assert unregistered_mcp_servers(
            tmp_path / 'absent', frozenset(), run_succeeded=True,
        ) == frozenset()


def _measured_success():
    return parse_zcode_output(
        _subprocess_result(stdout=json.dumps(measured_output())),
        cost_of=lambda uncached, output, cached: 0.4,
    )


class TestWithUnregisteredMcpServers:

    def test_no_servers_leave_the_result_unchanged(self):
        result = _measured_success()
        assert with_unregistered_mcp_servers(result, frozenset()) is result

    def test_a_missing_server_fails_the_run_and_keeps_its_usage(self):
        result = _measured_success()
        stamped = with_unregistered_mcp_servers(result, BOTH)
        assert stamped.success is False
        assert stamped.subtype is CliSubtype.ERROR
        assert stamped.unregistered_mcp_servers == BOTH
        assert stamped.cost_usd == result.cost_usd == 0.4
        assert stamped.turns == result.turns == 2
        assert stamped.input_tokens == result.input_tokens
        assert stamped.output_tokens == result.output_tokens
        first_line = stamped.output.splitlines()[0]
        assert "['plan-tools', 'verdict-tools']" in first_line
        assert 'snapshot' in first_line
        assert result.output in stamped.output

    def test_the_stamped_run_classifies_as_an_unregistered_mcp_server(self):
        stamped = with_unregistered_mcp_servers(_measured_success(), PLAN_TOOLS)
        assert classify_agent_failure(stamped).kind is AgentFailureKind.MCP_SERVER_UNREGISTERED


class TestMcpNotReadyResult:

    def test_a_server_that_never_became_ready_is_a_zero_cost_failure_naming_it(self):
        error = McpServersNotReady({
            'plan-tools': 'closed its stdout before answering a ping (exit rc=3); stderr: boom',
            'verdict-tools': 'no reply to a ping within 60 s',
        })
        result = mcp_not_ready_result(error, duration_ms=4321)
        assert result.success is False
        assert result.cost_usd == 0.0
        assert result.turns == 0
        assert result.duration_ms == 4321
        assert result.cost_basis is ProcessCostBasis.USAGE_ESTIMATE
        assert result.unregistered_mcp_servers == error.servers
        assert 'boom' in result.output
        assert 'no reply to a ping within 60 s' in result.output
        assert 'boom' in result.stderr
        assert classify_agent_failure(result).kind is AgentFailureKind.MCP_SERVER_UNREGISTERED


ZCODE_ARGV = ['zcode', '--prompt=x']


def _recording_run():
    timeouts: list[float] = []

    async def run(cmd: list[str], env: dict[str, str], timeout: float) -> SubprocessResult:
        timeouts.append(timeout)
        return _subprocess_result(stdout=json.dumps(measured_output()))

    return run, timeouts


def _home_relaying(tmp_path: Path, entry: dict):
    # The prestarted server runs in the home's workspace link, so it must name a real dir.
    worktree = tmp_path / 'worktree'
    worktree.mkdir()
    return zcode_run_home(
        system_prompt='SYS', model='glm-5.3', endpoint=ENDPOINT,
        mcp_config={'mcpServers': {'plan-tools': entry}},
        operator_home=OPERATOR_HOME, worktree=worktree,
    )


@pytest.mark.asyncio
class TestRunZCodeWithMcp:
    """The prestart's wall time is charged to zcode's bound, read off an injected clock."""

    async def test_the_prestart_wait_is_charged_to_zcode_s_bound(self, tmp_path, fake_clock):
        entry = fake_server_entry('plan-tools', tmp_path)
        run, timeouts = _recording_run()

        def wrap(argv, env):
            if argv != ZCODE_ARGV:
                fake_clock.advance(7.0)
            return list(argv), dict(env)

        with _home_relaying(tmp_path, entry) as home:
            await run_zcode_with_mcp(
                home, ZCODE_ARGV, dict(os.environ), mcp_config={'mcpServers': {'plan-tools': entry}},
                wrap=wrap, run=run, cost_of=lambda *_: 0.0, timeout_seconds=30.0,
                clock=fake_clock,
            )
        assert timeouts == [23.0]

    async def test_with_nothing_to_prestart_zcode_gets_the_whole_bound(self, tmp_path, fake_clock):
        run, timeouts = _recording_run()

        def wrap(argv, env):
            fake_clock.advance(7.0)
            return list(argv), dict(env)

        await run_zcode_with_mcp(
            _home_at(tmp_path), ZCODE_ARGV, dict(os.environ), mcp_config=None,
            wrap=wrap, run=run, cost_of=lambda *_: 0.0, timeout_seconds=30.0,
            clock=fake_clock,
        )
        assert timeouts == [30.0]

    async def test_a_server_that_never_became_ready_reports_the_prestart_s_duration(
        self, tmp_path, fake_clock,
    ):
        entry = {'command': sys.executable, 'args': ['-c', 'import sys; sys.exit(3)']}
        run, timeouts = _recording_run()

        def wrap(argv, env):
            if argv != ZCODE_ARGV:
                fake_clock.advance(4.5)
            return list(argv), dict(env)

        with _home_relaying(tmp_path, entry) as home:
            result = await run_zcode_with_mcp(
                home, ZCODE_ARGV, dict(os.environ), mcp_config={'mcpServers': {'plan-tools': entry}},
                wrap=wrap, run=run, cost_of=lambda *_: 0.0, timeout_seconds=30.0,
                clock=fake_clock,
            )
        assert result.duration_ms == 4500
        assert result.success is False
        assert timeouts == []
