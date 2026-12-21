"""The ZCode CLI as an agent backend: the documents, argv and result parsing of one headless ``zcode --prompt`` run.

The measured evidence behind every shape here is plans/zcode-harness-probe-2026-11.md.
"""

from __future__ import annotations

import dataclasses
import json
import logging
import re
import time
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from shared.cli_result import AgentResult, CliSubtype, SubprocessResult, is_aware
from shared.process_cost import ProcessCostBasis

from orchestrator.agents.agent_run_home import (
    private_run_home,
    redirected_home_env,
    write_owner_only_json,
)
from orchestrator.agents.mcp_prestart import (
    McpServersNotReady,
    StdioRelay,
    Wrap,
    per_invocation_mcp_servers,
    prestarted_stdio_servers,
    stdio_relays,
)
from orchestrator.mcp_connect_limit import DEFAULT_MCP_CONNECT_LIMIT_MS

logger = logging.getLogger(__name__)

BASE_URL_VAR = 'ANTHROPIC_BASE_URL'
AUTH_TOKEN_VAR = 'ANTHROPIC_AUTH_TOKEN'
PROVIDER_ID = 'dark-factory'
INTERACTIVE_TOOLS = ('AskUserQuestion', 'EnterPlanMode', 'ExitPlanMode')
MAX_ARG_STRLEN = 131072
PROMPT_FLAG = '--prompt'

_PLAIN_TOOL_NAME = re.compile(r'[A-Za-z0-9_-]+')
_RESPONSE_STATUS = re.compile(r'\bresponseStatus:\s*(\d{3})\b')
# A delta-seconds ``retry-after`` header line of a provider error dump; an
# HTTP-date value is deliberately not matched (only the measured form is read).
_RETRY_AFTER = re.compile(
    r"""['"]?retry-after['"]?\s*:\s*['"]?(\d+)['"]?\s*(?:,|$)""", re.IGNORECASE | re.MULTILINE,
)

# ZCode's own log vocabulary (zai-org/ZCode a9fe401e adapters/src/mcp), parsed at this boundary.
LOG_GLOB = 'zcode-*.jsonl'
LOG_SERVER_CONNECTED = 'mcp.server.connected'
LOG_TOOLS_REGISTERED = 'mcp.tools.registered'
LOG_SERVER_NAME = 'mcpServerName'
MCP_STARTUP_WINDOW_DOC = 'plans/zcode-harness-probe-2026-11.md §"MCP startup window"'
# ZCode's per-server protocolVersion for every stdio entry; why: MCP_STARTUP_WINDOW_DOC.
STDIO_PROTOCOL_VERSION = 'legacy'

CostOf = Callable[[int, int, int], float]
#: (cmd, env, timeout_seconds) -> the finished zcode process.
RunZCode = Callable[[list[str], dict[str, str], float], Awaitable[SubprocessResult]]


class ZCodeEndpointMissing(ValueError):
    """The env overrides lack a half of the endpoint pair ZCode reaches its model through."""


@dataclass(frozen=True)
class ZCodeEndpoint:
    base_url: str
    api_key: str = field(repr=False)

    @classmethod
    def from_env_overrides(cls, env_overrides: Mapping[str, str] | None) -> ZCodeEndpoint:
        overrides = env_overrides or {}
        missing = [
            name for name in (BASE_URL_VAR, AUTH_TOKEN_VAR)
            if not (overrides.get(name) or '').strip()
        ]
        if missing:
            raise ZCodeEndpointMissing(
                f'the zcode backend needs {" and ".join(missing)} in env_overrides: '
                'ZCode reaches its model only through that endpoint pair',
            )
        return cls(base_url=overrides[BASE_URL_VAR], api_key=overrides[AUTH_TOKEN_VAR])


def zcode_provider_config(model: str, endpoint: ZCodeEndpoint) -> dict[str, Any]:
    rule = {
        'providerId': PROVIDER_ID,
        'providerName': 'Dark Factory',
        'config': {
            'group': 'standard-personal',
            'access': {'type': 'api-key', 'apiKey': endpoint.api_key},
            'api': {'type': 'anthropic-messages', 'baseUrl': endpoint.base_url},
            'personalModelIds': [model],
        },
    }
    return {
        'schemaVersion': 1,
        'config': {
            'providerConfigRules': {'providerRules': [rule]},
            'modelConfigRules': {'providerModelRules': [], 'manualProviderModelRules': []},
            'defaultModelSelection': {'providerId': PROVIDER_ID, 'modelId': model},
        },
    }


def zcode_cli_config(
    mcp_config: Mapping[str, Any] | None, relays: Iterable[StdioRelay] = (),
) -> dict[str, Any]:
    """ZCode's user-scope cli config; a server with a relay is written as its relay entry.

    See plans/zcode-harness-probe-2026-11.md §"MCP startup window".
    """
    relay_entries = {relay.name: relay.relay_entry() for relay in relays}
    configured: Mapping[str, Mapping[str, Any]] = (mcp_config or {}).get('mcpServers', {})
    servers = {
        name: _zcode_mcp_server(name, relay_entries.get(name, server))
        for name, server in configured.items()
    }
    return {'features': {'mcp': bool(servers)}, 'mcp': {'servers': servers}}


def _zcode_mcp_server(name: str, server: Mapping[str, Any]) -> dict[str, Any]:
    transport = server.get('type')
    if server.get('command') and transport in (None, 'stdio'):
        return {
            'type': 'stdio',
            'command': server['command'],
            'args': [str(arg) for arg in server.get('args') or []],
            'env': {str(key): str(value) for key, value in (server.get('env') or {}).items()},
            'enabled': True,
            'protocolVersion': STDIO_PROTOCOL_VERSION,
        }
    if server.get('url') and transport in (None, 'http', 'sse'):
        headers = {'headers': dict(server['headers'])} if 'headers' in server else {}
        return {'type': transport or 'http', 'url': server['url'], **headers, 'enabled': True}
    raise ValueError(
        f'MCP server {name!r} has neither a stdio command nor an http/sse url for zcode to carry',
    )


@dataclass(frozen=True)
class ZCodeRunHome:
    root: Path
    provider_config_path: Path
    operator_home: Path
    workspace: Path
    relays: tuple[StdioRelay, ...]
    log_dir: Path


@contextmanager
def zcode_run_home(
    *,
    system_prompt: str,
    model: str,
    endpoint: ZCodeEndpoint,
    mcp_config: Mapping[str, Any] | None,
    operator_home: Path,
    worktree: Path,
) -> Iterator[ZCodeRunHome]:
    """A private home for one invocation, holding the only copy of the endpoint key and the link to *worktree* ZCode runs in; removed on exit."""
    with private_run_home(backend='zcode', operator_home=operator_home) as root:
        zcode_dir = root / '.zcode'
        provider_config_path = zcode_dir / 'v2' / 'provider_config.json'
        write_owner_only_json(provider_config_path, zcode_provider_config(model, endpoint))
        socket_dir = root / 'mcp'
        relays = stdio_relays(mcp_config, socket_dir)
        socket_dir.mkdir(mode=0o700)
        cli_config_path = zcode_dir / 'cli' / 'config.json'
        cli_config_path.parent.mkdir(parents=True)
        cli_config_path.write_text(json.dumps(zcode_cli_config(mcp_config, relays)))
        (zcode_dir / 'AGENTS.md').write_text(system_prompt)
        workspace = _fenced_workspace(root, worktree)
        yield ZCodeRunHome(
            root=root, provider_config_path=provider_config_path, operator_home=operator_home,
            workspace=workspace, relays=relays, log_dir=zcode_dir / 'cli' / 'log',
        )


def _fenced_workspace(root: Path, worktree: Path) -> Path:
    """See plans/zcode-harness-probe-2026-11.md §"Dotenv walk"."""
    (root / '.env').touch(exist_ok=False)
    workspace = root / 'workspace'
    workspace.symlink_to(worktree.resolve(), target_is_directory=True)
    return workspace


def zcode_spawn_env(base_env: Mapping[str, str], home: ZCodeRunHome) -> dict[str, str]:
    return {
        **redirected_home_env(base_env, root=home.root, operator_home=home.operator_home),
        'ZCODE_DATA_BASE_DIR': str(home.root),
        'ZCODE_PERSONAL_PROVIDER_CONFIG_FILE': str(home.provider_config_path),
        # zai-org/ZCode a9fe401e adapters/src/logging/index.ts reads it: the log
        # lands where unregistered_mcp_servers reads it, whatever ZCode's default.
        'ZCODE_LOG_DIR': str(home.log_dir),
    }


def zcode_argv(
    prompt: str, home: ZCodeRunHome, disallowed_tools: Iterable[str] | None,
) -> list[str]:
    return [
        'zcode', _prompt_argument(prompt), '--cwd', str(home.workspace), '--mode', 'yolo',
        '--output-format', 'json', '--no-color',
        '--disallowed-tools', ' '.join(_disallowed_tool_names(disallowed_tools)),
    ]


def _prompt_argument(prompt: str) -> str:
    """Inline, because strict parseArgs refuses a separate value that starts with '-'."""
    argument = f'{PROMPT_FLAG}={prompt}'
    size = len(argument.encode())
    if size >= MAX_ARG_STRLEN:
        raise ValueError(
            f'the zcode prompt is {len(prompt.encode())} bytes, so its {PROMPT_FLAG}= argument '
            f'is {size} bytes, but zcode takes the prompt only as that one argument and Linux '
            f'execve refuses an argument of {MAX_ARG_STRLEN} bytes or more, counting its '
            'terminating NUL (MAX_ARG_STRLEN)',
        )
    return argument


def _disallowed_tool_names(specs: Iterable[str] | None) -> list[str]:
    names: list[str] = list(INTERACTIVE_TOOLS)
    dropped: list[str] = []
    for spec in specs or ():
        if not _PLAIN_TOOL_NAME.fullmatch(spec):
            dropped.append(spec)
        elif spec not in names:
            names.append(spec)
    if dropped:
        logger.warning(
            'zcode backend: dropped disallowed tool spec(s) %s: --disallowed-tools removes '
            'whole tools, so a pattern or wildcard would remove more than it names',
            ', '.join(dropped),
        )
    return names


def parse_zcode_output(
    result: SubprocessResult, *, cost_of: CostOf, now: datetime | None = None,
) -> AgentResult:
    """*cost_of* prices (uncached input, output, cached input) tokens in dollars.

    *now* is zcode's completion, which a refusal's retry-after counts from; None
    reads ``datetime.now(UTC)`` here, because run_zcode_with_mcp parses straight
    after the process returns. A naive *now* raises ValueError: the retry-after
    taken from it is ``AgentResult.provider_retry_at``, which must be tz-aware.
    """
    if now is None:
        now = datetime.now(UTC)
    elif not is_aware(now):
        raise ValueError(f'parse_zcode_output needs a tz-aware now, got naive {now!r}')
    if result.returncode != 0 or result.timed_out:
        return _failure(
            result, '\n'.join(filter(None, [_exit_line(result), result.stderr.strip()])), now=now,
        )
    if not result.stdout.strip():
        return _failure(
            result, 'Agent produced no output', subtype=CliSubtype.ERROR_EMPTY_OUTPUT, now=now,
        )
    payload = _json_object(result.stdout)
    if payload is None:
        return _failure(result, f'{_exit_line(result)} without a JSON result object', now=now)
    return _success(result, payload, cost_of)


def _exit_line(result: SubprocessResult) -> str:
    return f'zcode exited rc={result.returncode}' + (' (timed out)' if result.timed_out else '')


def _json_object(stdout: str) -> dict[str, Any] | None:
    try:
        payload = json.loads(stdout)
    except json.JSONDecodeError:
        return None
    return payload if isinstance(payload, dict) else None


def _failure(
    result: SubprocessResult, output: str, subtype: CliSubtype = CliSubtype.ERROR,
    *, now: datetime,
) -> AgentResult:
    status, retry_after_secs = _last_error_dump(result.stderr)
    return AgentResult(
        success=False,
        output=output,
        subtype=subtype,
        cost_basis=ProcessCostBasis.USAGE_ESTIMATE,
        duration_ms=result.duration_ms,
        stderr=result.stderr,
        timed_out=result.timed_out,
        api_error_status=status,
        provider_retry_at=_retry_at(now, retry_after_secs),
    )


def _last_error_dump(stderr: str) -> tuple[int | None, int | None]:
    """The provider's HTTP status and delta-seconds ``retry-after`` of the LAST
    error dump in *stderr*: (None, None) when it holds no dump.

    A dump's headers print before its ``responseStatus`` (the measured dump is
    in plans/zcode-harness-probe-2026-11.md), so the last dump spans from the
    previous status to the last one, and an earlier dump's header is never
    lent to it. The retry-after is None when that dump names no delta-seconds
    one: an unknown reset is never fabricated.
    """
    statuses = list(_RESPONSE_STATUS.finditer(stderr))
    if not statuses:
        return None, None
    last = statuses[-1]
    start = statuses[-2].end() if len(statuses) > 1 else 0
    headers = _RETRY_AFTER.findall(stderr, start, last.start())
    return int(last.group(1)), (int(headers[-1]) if headers else None)


def _retry_at(now: datetime, retry_after_secs: int | None) -> datetime | None:
    """*now* plus the provider's retry-after; None when it named none, or named
    one past what a datetime can hold (an unknown reset, never a crash on
    untrusted stderr)."""
    if retry_after_secs is None:
        return None
    try:
        return now + timedelta(seconds=retry_after_secs)
    except OverflowError:
        logger.warning(
            'zcode retry-after %d s overflows a datetime from %s; its reset is unknown',
            retry_after_secs, now,
        )
        return None


def _success(result: SubprocessResult, payload: dict[str, Any], cost_of: CostOf) -> AgentResult:
    usage = payload.get('usage') or {}
    cache_read = int(usage.get('cacheReadTokens') or 0)
    cache_write = int(usage.get('cacheWriteTokens') or 0)
    input_tokens = int(usage.get('inputTokens') or 0)
    output_tokens = int(usage.get('outputTokens') or 0)
    cached = cache_read + cache_write
    uncached = input_tokens - cached
    if uncached < 0:
        logger.warning(
            'zcode reported cache read+write tokens %d above inputTokens %d, which should '
            'include them; counting the non-cached input as 0',
            cached, input_tokens,
        )
        uncached = 0
    return AgentResult(
        success=True,
        output=str(payload.get('response') or ''),
        cost_usd=cost_of(uncached, output_tokens, cached),
        cost_basis=ProcessCostBasis.USAGE_ESTIMATE,
        duration_ms=result.duration_ms,
        turns=int(usage.get('modelRequestCount') or 0),
        session_id=str(payload.get('sessionId') or ''),
        subtype=CliSubtype.SUCCESS,
        stderr=result.stderr,
        timed_out=result.timed_out,
        input_tokens=uncached,
        output_tokens=output_tokens,
        cache_read_tokens=cache_read,
        cache_create_tokens=cache_write,
    )


def required_mcp_servers(mcp_config: Mapping[str, Any] | None) -> frozenset[str]:
    """The configured per-invocation servers, whose tools are the role's contract, whatever their transport."""
    return frozenset((mcp_config or {}).get('mcpServers', {})) & per_invocation_mcp_servers()


def unregistered_mcp_servers(
    log_dir: Path, required: frozenset[str], *, run_succeeded: bool,
) -> frozenset[str]:
    """The *required* servers ZCode's log shows missing its startup tool snapshot.

    A server registered only if ``mcp.server.connected`` names it before the
    first ``mcp.tools.registered``. With no registration event at all, a
    successful run flags every required server (the log vocabulary may have
    drifted) and a failed run flags none (it keeps its own cause). See
    MCP_STARTUP_WINDOW_DOC.
    """
    if not required:
        return frozenset()
    connected: set[str] = set()
    for event in _log_events(log_dir):
        name = event.get('event')
        if name == LOG_TOOLS_REGISTERED:
            return required - connected
        if name == LOG_SERVER_CONNECTED:
            context = event.get('context')
            if isinstance(context, dict) and isinstance(context.get(LOG_SERVER_NAME), str):
                connected.add(context[LOG_SERVER_NAME])
    return required if run_succeeded else frozenset()


def _log_events(log_dir: Path) -> Iterator[dict[str, Any]]:
    """Every JSON object in *log_dir*'s ZCode logs, in file-name then line order."""
    if not log_dir.is_dir():
        return
    for path in sorted(log_dir.glob(LOG_GLOB)):
        for line in path.read_text(errors='replace').splitlines():
            if not line.strip():
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(event, dict):
                yield event


def with_unregistered_mcp_servers(result: AgentResult, servers: frozenset[str]) -> AgentResult:
    """*result* failed and stamped with *servers*, keeping its usage: the model did run, without their tools."""
    if not servers:
        return result
    line = (
        f'MCP server(s) {sorted(servers)} missed ZCode\'s startup tool snapshot, so their '
        f'tools never reached the model (see {MCP_STARTUP_WINDOW_DOC})'
    )
    return dataclasses.replace(
        result,
        success=False,
        subtype=CliSubtype.ERROR,
        unregistered_mcp_servers=servers,
        output='\n'.join(filter(None, [line, result.output])),
    )


def mcp_not_ready_result(error: McpServersNotReady, duration_ms: int) -> AgentResult:
    """The result of a run never launched because a prestarted server never answered."""
    detail = str(error)
    return AgentResult(
        success=False,
        output=detail,
        subtype=CliSubtype.ERROR,
        cost_basis=ProcessCostBasis.USAGE_ESTIMATE,
        duration_ms=duration_ms,
        stderr=detail,
        unregistered_mcp_servers=error.servers,
    )


async def run_zcode_with_mcp(
    home: ZCodeRunHome,
    argv: list[str],
    spawn_env: Mapping[str, str],
    *,
    mcp_config: Mapping[str, Any] | None,
    wrap: Wrap,
    run: RunZCode,
    cost_of: CostOf,
    timeout_seconds: float,
    clock: Callable[[], float] = time.monotonic,
) -> AgentResult:
    """Prestart *home*'s relayed servers, run zcode under *wrap*, and fail a run whose servers never registered.

    A prestart wait counts against *timeout_seconds*; with nothing to prestart,
    zcode gets the whole bound. The log is read while *home* still exists.
    See MCP_STARTUP_WINDOW_DOC.
    """
    started = clock()
    try:
        async with prestarted_stdio_servers(
            home.relays, wrap=wrap, cwd=home.workspace, env=spawn_env,
            ready_timeout_secs=min(DEFAULT_MCP_CONNECT_LIMIT_MS / 1000, timeout_seconds),
        ):
            cmd, env = wrap(argv, spawn_env)
            remaining = (
                max(timeout_seconds - (clock() - started), 0.0) if home.relays
                else timeout_seconds
            )
            parsed = parse_zcode_output(await run(cmd, env, remaining), cost_of=cost_of)
            unregistered = unregistered_mcp_servers(
                home.log_dir, required_mcp_servers(mcp_config), run_succeeded=parsed.success,
            )
    except McpServersNotReady as exc:
        logger.warning('zcode backend: not launching zcode: %s', exc)
        return mcp_not_ready_result(exc, duration_ms=int((clock() - started) * 1000))
    return with_unregistered_mcp_servers(parsed, unregistered)
