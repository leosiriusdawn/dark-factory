"""The Antigravity CLI (``agy``) as an agent backend: the sign-in, run home, child env and argv of one headless agy run.

The ``gemini`` backend value drives agy, Google's coding CLI, on the Antigravity plan's OAuth
sign-in, never a metered API key. The measured evidence behind every shape here is
plans/antigravity-harness-probe-2026-12.md.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from orchestrator.agents.agent_run_home import (
    private_run_home,
    redirected_home_env,
    write_owner_only_json,
)
from orchestrator.operator_config_home import operator_config_dir

PROBE_NOTE = 'plans/antigravity-harness-probe-2026-12.md'
SIGNIN_HOME_ENV = 'ORCH_ANTIGRAVITY_HOME'
SIGNIN_HOME_DIRNAME = 'antigravity'
SIGNIN_TOKEN_RELPATH = '.gemini/antigravity-cli/antigravity-oauth-token'
MCP_CONFIG_RELPATH = '.gemini/config/mcp_config.json'
INSTRUCTIONS_RELPATH = '.gemini/GEMINI.md'
WORKSPACE_MCP_RELPATH = '.agents/mcp_config.json'
AGY_EFFORTS = ('none', 'low', 'medium', 'high', 'xhigh', 'max')
# D-Bus lets agy copy the token into the desktop keyring, signing in every agy on the host (probe note (a)).
SCRUBBED_ENV_NAMES = frozenset({'DBUS_SESSION_BUS_ADDRESS'})
# No API key, project or alternate agy home reaches the child: the arm runs on the plan sign-in only.
SCRUBBED_ENV_PREFIXES = ('GEMINI_', 'GOOGLE_', 'AGY_')


class AgySigninMissing(ValueError):
    """The operator-provisioned Antigravity sign-in file the arm copies into each run home is absent."""


def agy_signin_token_path(env: Mapping[str, str]) -> Path | None:
    """The provisioned sign-in: under $ORCH_ANTIGRAVITY_HOME, else <operator config dir>/antigravity; None when neither is known."""
    override = (env.get(SIGNIN_HOME_ENV) or '').strip()
    if override:
        return Path(override) / SIGNIN_TOKEN_RELPATH
    config_dir = operator_config_dir(env)
    if config_dir is None:
        return None
    return config_dir / SIGNIN_HOME_DIRNAME / SIGNIN_TOKEN_RELPATH


@dataclass(frozen=True)
class AgyRunHome:
    root: Path
    operator_home: Path


@contextmanager
def agy_run_home(
    *,
    system_prompt: str,
    mcp_config: Mapping[str, Any] | None,
    signin_token: Path | None,
    operator_home: Path,
) -> Iterator[AgyRunHome]:
    """A private HOME for one agy run, holding a 0600 copy of the sign-in, the run's MCP servers and its system prompt; removed on exit.

    The copy is never written back: agy refreshes an expired access token from the unchanged
    refresh token (probe note (a)).
    """
    token = _signin_bytes(signin_token)
    mcp_document = agy_mcp_document(mcp_config)
    with private_run_home(backend='agy', operator_home=operator_home) as root:
        _write_owner_only_bytes(root / SIGNIN_TOKEN_RELPATH, token)
        write_owner_only_json(root / MCP_CONFIG_RELPATH, mcp_document)
        (root / INSTRUCTIONS_RELPATH).write_text(system_prompt)
        yield AgyRunHome(root=root, operator_home=operator_home)


def _signin_bytes(signin_token: Path | None) -> bytes:
    if signin_token is None:
        raise AgySigninMissing(
            f'the gemini backend has no Antigravity sign-in path: neither {SIGNIN_HOME_ENV} nor '
            'an operator config dir (XDG_CONFIG_HOME or HOME) is set',
        )
    try:
        return signin_token.read_bytes()
    except FileNotFoundError:
        raise AgySigninMissing(
            f'the gemini backend signs in to the Antigravity plan from {signin_token}, which does '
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
    """The child env: HOME at the run home, secrets, D-Bus and every GEMINI_/GOOGLE_/AGY_ variable removed."""
    redirected = redirected_home_env(base_env, root=home.root, operator_home=home.operator_home)
    return {
        name: value for name, value in redirected.items()
        if name not in SCRUBBED_ENV_NAMES and not name.startswith(SCRUBBED_ENV_PREFIXES)
    }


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
