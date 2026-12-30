"""Render a call site's captured dispatch kwargs through the real ``invoke_agent``.

A role-level tool policy only binds if its call site forwards it, and the
uncalled built-ins are denied inside ``invoke_agent`` itself (task 14135), so
tests assert on the argv ``invoke_agent`` hands its runner for the captured
``invoke_with_cap_retry`` / ``invoke_agent`` kwargs, not on the role attribute
alone. The spawn env is rendered the same way, so a call site's env_overrides
are checked after the layers ``invoke_agent``'s unsandboxed claude path adds
over them (``apply_mcp_startup_env``, the bash-cwd reset, the
``agent_subprocess_env`` merge); ``invoke_agent_env`` names the layers it does
not render.
"""

from __future__ import annotations

import json
import tempfile
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from shared.cli_result import SubprocessResult

from orchestrator.agents.invoke import invoke_agent

# An INDEPENDENT literal of the six built-ins invoke_agent denies for every
# spawn, deliberately not imported from shared/src/shared/uncalled_builtins.py:
# asserting an argv against the production constant would stay green if that
# constant were emptied (see
# shared/tests/test_build_claude_argv.py::_CLI_2_1_283_INIT_INVENTORY).
UNCALLED_BUILTINS = frozenset({
    'Agent', 'ListAgents', 'ReportFindings', 'ScheduleWakeup', 'Skill', 'Workflow',
})

# The kwargs that shape the Claude argv's flags; invoke_agent_argv forwards these only.
_ARGV_SHAPING_KEYS = (
    'model', 'max_turns', 'max_budget_usd', 'system_prompt', 'allowed_tools',
    'disallowed_tools', 'mcp_config', 'output_schema', 'permission_mode', 'effort',
    'resume_session_id', 'session_id', 'strict_mcp_config', 'setting_sources',
)


def _parseable_success() -> SubprocessResult:
    """A SubprocessResult ``parse_claude_output`` reads as a successful run."""
    return SubprocessResult(
        stdout=json.dumps({
            'result': 'ok', 'is_error': False, 'subtype': 'success',
            'cost_usd': 0.01, 'duration_ms': 1, 'num_turns': 1,
            'session_id': 'dispatch-argv',
        }),
        stderr='', returncode=0, duration_ms=1, timed_out=False,
    )


async def invoke_agent_argv(
    dispatch_kwargs: Mapping[str, Any], *, cwd: Path | None = None,
) -> list[str]:
    """The Claude argv the real ``invoke_agent`` spawns for *dispatch_kwargs*.

    Only the argv-shaping keys (``_ARGV_SHAPING_KEYS``) are forwarded, with the
    prompt and cwd. Everything else is dropped on purpose:
    ``sandbox_modules`` / ``sandbox_extras`` / ``canon_root`` because the
    sandbox wraps the argv inside the runner and never changes the Claude argv
    (``test_invoke_argv_parity.py`` proves both paths byte-identical);
    ``claude_md_in_system_prompt``, ``config_dir``, ``env_overrides``,
    ``spawn_env`` and ``required_mcp_servers`` because they shape the env, the
    system prompt or the transcript watch, not a tool flag (``invoke_agent_env``
    forwards ``env_overrides``); and the cap-retry
    keys (``usage_gate``, ``label``, ``invoke_fn``, ``rebuild_prompt``,
    ``work_class``, ...) because they never reach ``invoke_agent``.

    ``max_budget_usd`` falls back to 1.0 when absent or falsy: the argv builder
    raises ``InvocationBudgetBelowFloor`` below
    ``shared.claude_argv.INVOCATION_COST_FLOOR_USD``, so a mock config's tiny
    budget must not reach it.
    """
    argv, _ = await _render_spawn(dispatch_kwargs, _ARGV_SHAPING_KEYS, cwd=cwd)
    return argv


async def invoke_agent_env(
    dispatch_kwargs: Mapping[str, Any], *, cwd: Path | None = None,
) -> dict[str, str]:
    """The env the real ``invoke_agent`` hands its runner for *dispatch_kwargs*.

    Forwards what ``invoke_agent_argv`` does, with the same fallbacks, plus
    ``env_overrides``, so the env is the unsandboxed claude path's. The layers
    the other dropped keys add are NOT rendered, and a clobber by one of them
    stays invisible here: ``claude_md_in_system_prompt`` (the CLAUDE.md
    disable var), ``config_dir`` (``CLAUDE_CONFIG_DIR``), ``spawn_env``
    (``CLAUDE_SPAWN_*``), ``oauth_token`` (the credential var), and
    ``sandbox_modules`` / ``sandbox_extras`` / ``canon_root`` (the sandbox
    git-config layer and the whole sandboxed sub-path).
    """
    _, env = await _render_spawn(dispatch_kwargs, (*_ARGV_SHAPING_KEYS, 'env_overrides'), cwd=cwd)
    return env


async def _render_spawn(
    dispatch_kwargs: Mapping[str, Any], forwarded_keys: Sequence[str], *, cwd: Path | None,
) -> tuple[list[str], dict[str, str]]:
    spawned: list[tuple[list[str], dict[str, str]]] = []

    async def recording_runner(cmd, cwd, env, **kwargs) -> SubprocessResult:
        del cwd, kwargs  # only the argv and env are recorded
        spawned.append((list(cmd), dict(env)))
        return _parseable_success()

    forwarded = {k: dispatch_kwargs[k] for k in forwarded_keys if k in dispatch_kwargs}
    forwarded['max_budget_usd'] = dispatch_kwargs.get('max_budget_usd') or 1.0
    forwarded['model'] = dispatch_kwargs.get('model') or 'opus'
    forwarded['max_turns'] = dispatch_kwargs.get('max_turns') or 1
    forwarded['system_prompt'] = dispatch_kwargs.get('system_prompt') or ''
    forwarded['strict_mcp_config'] = bool(dispatch_kwargs.get('strict_mcp_config', False))
    prompt = dispatch_kwargs.get('prompt') or 'probe'
    if not isinstance(prompt, str):
        prompt = 'probe'
    with tempfile.TemporaryDirectory(prefix='dispatch-argv-') as scratch:
        run_cwd = dispatch_kwargs.get('cwd') or cwd or Path(scratch)
        await invoke_agent(
            prompt=prompt, cwd=Path(run_cwd), backend='claude',
            runner=recording_runner, **forwarded,
        )
    assert len(spawned) == 1, f'invoke_agent spawned {len(spawned)} times'
    return spawned[0]


def flag_values(argv: list[str], flag: str) -> list[str]:
    """Every token after *flag* up to the next ``--`` flag; empty when *flag* is absent."""
    if flag not in argv:
        return []
    values = []
    for token in argv[argv.index(flag) + 1:]:
        if token.startswith('--'):
            break
        values.append(token)
    return values


def assert_uncalled_builtins_denied(argv: list[str], who: str) -> None:
    """*argv* denies all six uncalled built-ins, and Skill only together with Workflow."""
    denied = flag_values(argv, '--disallowed-tools')
    missing = sorted(UNCALLED_BUILTINS - set(denied))
    assert not missing, (
        f'{who}: --disallowed-tools lacks {missing!r}; got {denied!r}. No dispatched '
        'role calls these built-ins, so each one only adds its description to every '
        "session's prompt."
    )
    assert ('Skill' in denied) == ('Workflow' in denied), (
        f'{who}: Skill and Workflow must be denied together; got {denied!r}. With '
        "Skill denied alone, Workflow's tool description inlines a ~17,400-char "
        'reference.'
    )
