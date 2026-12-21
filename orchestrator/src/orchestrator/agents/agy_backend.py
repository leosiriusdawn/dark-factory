"""The Antigravity CLI (``agy``) as an agent backend: the sign-in, run home, child env and argv of one headless agy run.

The ``gemini`` backend value drives agy, Google's coding CLI, on the Antigravity plan's OAuth
sign-in, never a metered API key. The measured evidence behind every shape here is
plans/antigravity-harness-probe-2026-12.md.
"""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from shared.cli_result import AgentResult, CliSubtype, SubprocessResult
from shared.process_cost import ProcessCostBasis

from orchestrator.agents.agent_run_home import (
    private_run_home,
    redirected_home_env,
    write_owner_only_json,
)
from orchestrator.operator_config_home import operator_config_dir

PROBE_NOTE = 'plans/antigravity-harness-probe-2026-12.md'
SIGNIN_HOME_ENV = 'ORCH_ANTIGRAVITY_HOME'
SIGNIN_HOME_DIRNAME = 'antigravity'
SIGNIN_MARKER_RELPATH = '.gemini/antigravity-unified-session'
UNIFIED_TOKEN_RELPATH = '.gemini/antigravity-cli/antigravity-oauth-token-unified'
LEGACY_TOKEN_RELPATH = '.gemini/antigravity-cli/antigravity-oauth-token'
MCP_CONFIG_RELPATH = '.gemini/config/mcp_config.json'
INSTRUCTIONS_RELPATH = '.gemini/GEMINI.md'
WORKSPACE_MCP_RELPATH = '.agents/mcp_config.json'
AGY_EFFORTS = ('none', 'low', 'medium', 'high', 'xhigh', 'max')
# agy dials only an explicit bus address. With none it falls back to /run/user/<uid>/bus whether XDG_RUNTIME_DIR is set or unset;
# only an XDG_RUNTIME_DIR naming an empty dir stopped the dial, which probe note (a2) rejects as a barrier.
UNREACHABLE_SESSION_BUS = 'unix:path=/nonexistent'
# No API key, project or alternate agy home reaches the child: the arm runs on the plan sign-in only.
SCRUBBED_ENV_PREFIXES = ('GEMINI_', 'GOOGLE_', 'AGY_')
USAGE_READ_TIMEOUT_SECS = 60
# agy ends a turn at its own --print-timeout and shuts down within 30 s (changelog); the watchdog is a backstop.
AGY_SHUTDOWN_GRACE_SECS = 60
# The `agy usage` group whose buckets meter the Gemini models (probe note (g)).
GEMINI_QUOTA_GROUP = 'Gemini Models'
# agy's own quota texts, from its changelog and binary; no real refusal was reached (probe note (g)).
# They decide a refusal only when no usable `agy usage` read exists (_quota_refusal).
QUOTA_MARKERS = (
    '5-hour usage limit reached',
    'exhausted your quota',
    'NON_RETRYABLE_QUOTA_EXCEEDED',
    'RESOURCE_EXHAUSTED',
)
SUCCESS_STATUS = 'SUCCESS'
PRINT_TIMEOUT_REASON = 'print_timeout'

CostOf = Callable[[int, int, int], float]


class AgySigninMissing(ValueError):
    """The operator-provisioned Antigravity sign-in file the arm copies into each run home is absent."""


@dataclass(frozen=True)
class AgySignin:
    """agy's sign-in in *home*: the unified token while the marker exists, else the legacy one (probe note (a2))."""

    home: Path
    unified: bool

    @classmethod
    def in_home(cls, home: Path) -> AgySignin:
        """The layout agy would read in *home* now; like agy, it only checks that the marker exists."""
        return cls(home=home, unified=(home / SIGNIN_MARKER_RELPATH).exists())

    @property
    def token_relpath(self) -> str:
        return UNIFIED_TOKEN_RELPATH if self.unified else LEGACY_TOKEN_RELPATH

    @property
    def token(self) -> Path:
        return self.home / self.token_relpath


def agy_signin(env: Mapping[str, str]) -> AgySignin | None:
    """The provisioned sign-in: under $ORCH_ANTIGRAVITY_HOME, else <operator config dir>/antigravity; None when neither is known."""
    override = (env.get(SIGNIN_HOME_ENV) or '').strip()
    if override:
        return AgySignin.in_home(Path(override))
    config_dir = operator_config_dir(env)
    if config_dir is None:
        return None
    return AgySignin.in_home(config_dir / SIGNIN_HOME_DIRNAME)


def agy_signin_present(env: Mapping[str, str]) -> bool:
    """Whether agy would find a sign-in file in the provisioned home now; read at each call, so provisioning needs no restart."""
    signin = agy_signin(env)
    return signin is not None and signin.token.is_file()


@dataclass(frozen=True)
class AgyRunHome:
    root: Path
    operator_home: Path


@contextmanager
def agy_run_home(
    *,
    system_prompt: str,
    mcp_config: Mapping[str, Any] | None,
    signin: AgySignin | None,
    operator_home: Path,
) -> Iterator[AgyRunHome]:
    """A private HOME for one agy run, holding a 0600 copy of the sign-in, the run's MCP servers and its system prompt; removed on exit.

    The copy sits at the provisioned token's own relpath, beside the marker when the sign-in is
    unified, so agy reads it by the same rule as in the provisioned home. It is never written
    back: agy refreshes an expired access token from the unchanged refresh token (probe note (a)).
    """
    provisioned = _known_signin(signin)
    token = _signin_bytes(provisioned)
    mcp_document = agy_mcp_document(mcp_config)
    with private_run_home(backend='agy', operator_home=operator_home) as root:
        _write_owner_only_bytes(root / provisioned.token_relpath, token)
        if provisioned.unified:
            _write_owner_only_bytes(root / SIGNIN_MARKER_RELPATH, b'')
        write_owner_only_json(root / MCP_CONFIG_RELPATH, mcp_document)
        (root / INSTRUCTIONS_RELPATH).write_text(system_prompt)
        yield AgyRunHome(root=root, operator_home=operator_home)


def _known_signin(signin: AgySignin | None) -> AgySignin:
    if signin is None:
        raise AgySigninMissing(
            f'the gemini backend has no Antigravity sign-in path: neither {SIGNIN_HOME_ENV} nor '
            'an operator config dir (XDG_CONFIG_HOME or HOME) is set',
        )
    return signin


def _signin_bytes(signin: AgySignin) -> bytes:
    try:
        return signin.token.read_bytes()
    except FileNotFoundError:
        raise AgySigninMissing(
            f'the gemini backend signs in to the Antigravity plan from {signin.token}, which does '
            f'not exist; provision it with `agy login` as OPERATIONS.md describes ({PROBE_NOTE})',
        ) from None


def _write_owner_only_bytes(path: Path, data: bytes) -> None:
    """Created 0600 before any byte lands, so the sign-in is never readable by others."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'wb') as handle:
        handle.write(data)


def agy_mcp_document(mcp_config: Mapping[str, Any] | None) -> dict[str, Any]:
    return {'mcpServers': {
        name: _agy_mcp_server(name, server)
        for name, server in (mcp_config or {}).get('mcpServers', {}).items()
    }}


def _agy_mcp_server(name: str, server: Mapping[str, Any]) -> dict[str, Any]:
    transport = server.get('type')
    if server.get('command') and transport in (None, 'stdio'):
        return {
            'command': str(server['command']),
            'args': [str(arg) for arg in server.get('args') or []],
            'env': {str(key): str(value) for key, value in (server.get('env') or {}).items()},
        }
    if server.get('url') and transport in (None, 'http', 'sse'):
        headers = {'headers': dict(server['headers'])} if 'headers' in server else {}
        return {'url': server['url'], **headers}
    raise ValueError(
        f'MCP server {name!r} has neither a stdio command nor an http/sse url for agy to carry',
    )


def agy_spawn_env(base_env: Mapping[str, str], home: AgyRunHome) -> dict[str, str]:
    """The child env: HOME at the run home, secrets and every GEMINI_/GOOGLE_/AGY_ variable removed, the session bus pinned unreachable.

    An unreachable bus keeps agy off the desktop keyring, into which it would otherwise copy the
    sign-in and so sign in every agy on the host.
    """
    redirected = redirected_home_env(base_env, root=home.root, operator_home=home.operator_home)
    scrubbed = {
        name: value for name, value in redirected.items()
        if not name.startswith(SCRUBBED_ENV_PREFIXES)
    }
    return {**scrubbed, 'DBUS_SESSION_BUS_ADDRESS': UNREACHABLE_SESSION_BUS}


def agy_argv(model: str, effort: str | None, timeout_seconds: float) -> list[str]:
    """One stream-json turn read from stdin, ended by agy's own --print-timeout."""
    if effort and effort not in AGY_EFFORTS:
        raise ValueError(
            f'the gemini backend cannot pass effort {effort!r} to agy, which accepts only '
            f'{"|".join(AGY_EFFORTS)}',
        )
    return [
        'agy', '--input-format', 'stream-json', '--output-format', 'stream-json',
        '--model', model, '--dangerously-skip-permissions', '--no-server',
        '--print-timeout', f'{max(1, int(timeout_seconds))}s',
        *(['--effort', effort] if effort else []),
    ]


def agy_stdin(prompt: str) -> str:
    """The prompt as agy's one stream-json user event, so no argv length limit applies."""
    return json.dumps({'event': 'user', 'message': {'role': 'user', 'content': prompt}}) + '\n'


def refuse_workspace_mcp(worktree: Path) -> None:
    """Refuse a worktree whose .agents/mcp_config.json agy would load, the one MCP source a redirected HOME does not exclude."""
    workspace_config = worktree / WORKSPACE_MCP_RELPATH
    if workspace_config.exists():
        raise ValueError(
            f'the gemini backend refuses a worktree carrying {workspace_config}: agy adds its MCP '
            f"servers to the run, so the run would not hold only the eval's servers ({PROBE_NOTE} (d))",
        )


def agy_usage_argv() -> list[str]:
    """The quota read: no model call (probe note (g))."""
    return ['agy', 'usage', '--output-format', 'json']


@dataclass(frozen=True)
class AgyBucket:
    group: str
    id: str
    window: str
    remaining_fraction: float | None
    reset_time: str | None

    @property
    def resets_at(self) -> datetime | None:
        """``reset_time`` as a UTC-aware datetime; None when it is absent, unparseable or naive.

        A naive time names no zone, so it is unknown, never guessed. Only the ISO form with an
        offset has been seen (probe note (g) names the field, not its format).
        """
        if self.reset_time is None:
            return None
        try:
            moment = datetime.fromisoformat(self.reset_time)
        except ValueError:
            return None
        if moment.tzinfo is None or moment.utcoffset() is None:
            return None
        return moment.astimezone(UTC)


@dataclass(frozen=True)
class AgyQuota:
    buckets: tuple[AgyBucket, ...] = field(default=())

    def exhausted_buckets(self) -> tuple[AgyBucket, ...]:
        """The Gemini buckets at no remaining quota; a bucket agy reports no fraction for is not one."""
        return tuple(
            bucket for bucket in self.buckets
            if bucket.group.casefold() == GEMINI_QUOTA_GROUP.casefold()
            and bucket.remaining_fraction is not None and bucket.remaining_fraction <= 0
        )

    def exhausted_until(self) -> datetime | None:
        """The time by which every exhausted Gemini bucket with a known reset has reset: the
        latest such reset; None when none names one.

        Waiting until the latest known reset is never premature, since the plan refuses until then.
        """
        resets = [at for bucket in self.exhausted_buckets() if (at := bucket.resets_at) is not None]
        return max(resets, default=None)


def parse_agy_usage(stdout: str) -> AgyQuota | None:
    """The buckets of one `agy usage --output-format json` document; None when it is unusable."""
    try:
        document = json.loads(stdout)
    except json.JSONDecodeError:
        return None
    groups = _usage_groups(document)
    if groups is None:
        return None
    return AgyQuota(buckets=tuple(
        AgyBucket(
            group=str(group.get('name') or ''),
            id=str(bucket.get('id') or ''),
            window=str(bucket.get('window') or ''),
            remaining_fraction=_fraction(bucket.get('remaining_fraction')),
            reset_time=str(bucket['reset_time']) if bucket.get('reset_time') else None,
        )
        for group in groups if isinstance(group, dict)
        for bucket in group.get('buckets') or [] if isinstance(bucket, dict)
    ))


def _usage_groups(document: Any) -> list[Any] | None:
    """The groups list at command.data.groups (probe note (g)), at data.groups, or at the top level."""
    for path in (('command', 'data'), ('data',), ()):
        node = document
        for key in path:
            node = node.get(key) if isinstance(node, dict) else None
        groups = node.get('groups') if isinstance(node, dict) else None
        if isinstance(groups, list):
            return groups
    return None


def _fraction(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return float(value)


@dataclass(frozen=True)
class _Usage:
    input: int = 0
    output: int = 0
    cache_read: int = 0

    @classmethod
    def of(cls, usage: Any) -> _Usage:
        """agy's input_tokens exclude cache reads and its output_tokens include thinking (probe note (c))."""
        usage = usage if isinstance(usage, dict) else {}
        return cls(
            input=int(usage.get('input_tokens') or 0),
            output=int(usage.get('output_tokens') or 0),
            cache_read=int(usage.get('cache_read_tokens') or 0),
        )

    def __add__(self, other: _Usage) -> _Usage:
        return _Usage(
            input=self.input + other.input,
            output=self.output + other.output,
            cache_read=self.cache_read + other.cache_read,
        )


@dataclass(frozen=True)
class _ResultEvent:
    """agy's result event, read once (probe note (c))."""

    status: str | None
    response: str
    error: str
    finished_reason: str | None
    usage: _Usage

    @classmethod
    def of(cls, payload: Mapping[str, Any]) -> _ResultEvent:
        return cls(
            status=_text_or_none(payload.get('status')),
            response=str(payload.get('response') or ''),
            error=str(payload.get('error') or '').strip(),
            finished_reason=_text_or_none(payload.get('finished_reason')),
            usage=_Usage.of(payload.get('usage')),
        )


def _text_or_none(value: Any) -> str | None:
    return str(value) if value not in (None, '') else None


@dataclass
class _Stream:
    conversation_id: str = ''
    model: str | None = None
    answered: dict[Any, _Usage] = field(default_factory=dict)
    result: _ResultEvent | None = None


def _read_stream(stdout: str) -> _Stream:
    """The init, answered steps and last result of agy's NDJSON; a line that is not an event is skipped.

    An event names its kind in ``event``, and its payload sits under that kind's key or, failing that,
    at the event's top level.
    """
    stream = _Stream()
    for line in stdout.splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(event, dict):
            continue
        kind = event.get('event') or event.get('type')
        nested = event.get(kind) if isinstance(kind, str) else None
        payload = nested if isinstance(nested, dict) else event
        stream.conversation_id = str(
            event.get('conversation_id') or payload.get('conversation_id') or stream.conversation_id,
        )
        if kind == 'init':
            stream.model = str(payload.get('model') or '') or stream.model
        elif kind == 'step_update' and _is_answered(payload):
            key = payload.get('step_index', len(stream.answered))
            stream.answered[key] = _Usage.of(payload.get('usage'))
        elif kind == 'result':
            stream.result = _ResultEvent.of(payload)
    return stream


def _is_answered(step: Mapping[str, Any]) -> bool:
    return (
        str(step.get('state') or '').upper() == 'DONE'
        and step.get('step_type') == 'agent_response'
    )


@dataclass(frozen=True)
class AgyRun:
    """One agy subprocess and its stream-json output, read once by ``read_agy_run``."""

    process: SubprocessResult
    conversation_id: str
    model: str | None
    answered_steps: int
    step_usage: _Usage
    result: _ResultEvent | None

    @property
    def empty(self) -> bool:
        return not self.process.stdout.strip()

    @property
    def timed_out(self) -> bool:
        """The runner's watchdog fired or agy's own --print-timeout ended the turn."""
        return self.process.timed_out or (
            self.result is not None and self.result.finished_reason == PRINT_TIMEOUT_REASON
        )

    @property
    def succeeded(self) -> bool:
        return (
            not self.empty and not self.timed_out and self.process.returncode == 0
            and self.result is not None and self.result.status == SUCCESS_STATUS
        )

    @property
    def needs_quota_read(self) -> bool:
        """A failure that is not a timeout: only such a run can be a plan-quota refusal."""
        return not self.succeeded and not self.timed_out

    @property
    def usage(self) -> _Usage:
        """The result's usage, else the sum over the answered steps (a watchdog kill has no result)."""
        return self.result.usage if self.result is not None else self.step_usage


def read_agy_run(process: SubprocessResult) -> AgyRun:
    stream = _read_stream(process.stdout)
    return AgyRun(
        process=process,
        conversation_id=stream.conversation_id,
        model=stream.model,
        answered_steps=len(stream.answered),
        step_usage=sum(stream.answered.values(), _Usage()),
        result=stream.result,
    )


def agy_agent_result(run: AgyRun, *, cost_of: CostOf, quota: AgyQuota | None) -> AgentResult:
    """One agy run as an AgentResult; *cost_of* prices (uncached input, output, cached input) tokens in dollars.

    *quota* is the run home's `agy usage` read after a failure, or None when there was none or it
    was unusable. See ``_quota_refusal`` for when a failure reads as a RESOURCE_EXHAUSTED 429.
    """
    usage = run.usage
    success = run.succeeded
    refusal = None if success else _quota_refusal(run, quota)
    # A usable read alone decides a refusal, so its reset is the refusal's; a marker-only
    # refusal (no read) names no time.
    retry_at = quota.exhausted_until() if refusal and quota is not None else None
    if success:
        output = run.result.response if run.result is not None else ''
    else:
        detail = 'agy produced no output' if run.empty else _failure_detail(run)
        output = f'{refusal}\n{detail}' if refusal else detail
    return AgentResult(
        success=success,
        output=output,
        cost_usd=cost_of(usage.input, usage.output, usage.cache_read),
        cost_basis=ProcessCostBasis.USAGE_ESTIMATE,
        duration_ms=run.process.duration_ms,
        turns=run.answered_steps,
        transcript_turns=run.answered_steps,
        session_id=run.conversation_id,
        model_id=run.model,
        subtype=_subtype(success, run.empty),
        stderr=run.process.stderr,
        timed_out=run.timed_out,
        api_error_status=429 if refusal else None,
        provider_retry_at=retry_at,
        input_tokens=usage.input,
        output_tokens=usage.output,
        cache_read_tokens=usage.cache_read,
        cache_create_tokens=0,
    )


def _subtype(success: bool, empty: bool) -> CliSubtype:
    if success:
        return CliSubtype.SUCCESS
    return CliSubtype.ERROR_EMPTY_OUTPUT if empty else CliSubtype.ERROR


def _exit_line(process: SubprocessResult) -> str:
    return f'agy exited rc={process.returncode}' + (' (timed out)' if process.timed_out else '')


def _failure_detail(run: AgyRun) -> str:
    final = run.result
    if final is None:
        return f'{_exit_line(run.process)} without a result event'
    head = f'{_exit_line(run.process)}, status {final.status!r}' + (
        f', finished {final.finished_reason}' if final.finished_reason else ''
    )
    return f'{head}: {final.error}' if final.error else head


def _quota_refusal(run: AgyRun, quota: AgyQuota | None) -> str | None:
    """The leading RESOURCE_EXHAUSTED line of a plan-quota refusal, or None.

    A usable quota read decides alone: an exhausted Gemini bucket is a refusal and headroom is
    not, whatever text the run printed. agy's quota texts are searched only when there is no
    usable read, and then only in the result's error and agy's stderr, never in the agent's
    streamed text, which can quote a marker from the code it reads.
    """
    if quota is not None:
        exhausted = quota.exhausted_buckets()
        if not exhausted:
            return None
        buckets = ', '.join(
            f'{bucket.id} at 0, resets {bucket.reset_time or "unknown"}' for bucket in exhausted
        )
        return f'RESOURCE_EXHAUSTED: the Antigravity plan refused ({buckets})'
    error = run.result.error if run.result is not None else ''
    error_text = f'{error}\n{run.process.stderr}'.casefold()
    marker = next((m for m in QUOTA_MARKERS if m.casefold() in error_text), None)
    if marker is not None:
        return f'RESOURCE_EXHAUSTED: the Antigravity plan refused (agy reported {marker!r})'
    return None
