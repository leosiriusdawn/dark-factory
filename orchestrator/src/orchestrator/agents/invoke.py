"""Multi-backend agent invocation: the Claude Code, Codex, Antigravity (agy), pi, ZCode and MiMo Code CLIs.

Backend ``gemini`` drives Google's Gemini models through the Antigravity CLI, ``agy``.

Claude-specific invocation is delegated to ``shared.cli_invoke`` so that
other subsystems (e.g. fused-memory reconciliation) can reuse it without
depending on the orchestrator package. The cap-retry loop also lives in
``shared.cli_invoke``; orchestrator callers pass ``invoke_fn=invoke_agent``
to route through the multi-backend dispatcher below.
"""

from __future__ import annotations

import json
import logging
import os
import re
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

from shared.agent_pytest_recording import with_agent_pytest_recording
from shared.backends import AGENT_CLI_BACKENDS, Backend
from shared.claude_md_system_prompt import claude_md_dispatch
from shared.cli_invoke import (
    AgentResult,
    ArgvWrapper,
    CliRunner,
    SubprocessResult,
    TranscriptWatch,
    apply_spawn_env,
    build_claude_argv,
    invoke_claude_agent,
    parse_claude_output,
    require_non_blank_prompt,
    run_cli_subprocess,
)
from shared.cli_result import CliSubtype
from shared.process_cost import ProcessCostBasis
from shared.secret_env import agent_subprocess_env
from shared.sysprompt_digest import sysprompt_sha
from shared.uncalled_builtins import UNCALLED_BUILTIN_TOOLS

from orchestrator.agent_cgroups import placement_kwargs
from orchestrator.agents.agent_run_home import require_operator_home
from orchestrator.agents.agy_backend import (
    AGY_SHUTDOWN_GRACE_SECS,
    USAGE_READ_TIMEOUT_SECS,
    agy_agent_result,
    agy_argv,
    agy_run_home,
    agy_signin,
    agy_spawn_env,
    agy_stdin,
    agy_usage_argv,
    parse_agy_usage,
    read_agy_run,
    refuse_workspace_mcp,
)
from orchestrator.agents.codex_login import (
    CodexAuth,
    chatgpt_login_present,
    codex_child_credentials,
    codex_home,
)
from orchestrator.agents.codex_sandbox_env import codex_read_only_cell, codex_sandbox_env
from orchestrator.agents.mimo_backend import (
    SESSION_READ_TIMEOUT_SECS,
    MimoEndpoint,
    mimo_config_document,
    mimo_permission_rules,
    mimo_run_argv,
    mimo_run_home,
    mimo_spawn_env,
    parse_mimo_sessions,
    read_mimo_sessions,
)
from orchestrator.agents.sandbox_git_config import sandbox_git_config_env
from orchestrator.agents.token_pricing import FALLBACK_PRICE, TokenUsage, price_tokens
from orchestrator.agents.zcode_backend import (
    ZCodeEndpoint,
    run_zcode_with_mcp,
    zcode_argv,
    zcode_run_home,
    zcode_spawn_env,
)

# MCP startup-timeout injection (bounded drop-on-fail for all projects)
from orchestrator.mcp_connect_limit import apply_mcp_startup_env

if TYPE_CHECKING:
    from shared.cgroup_placement import CgroupPlacement
    from shared.sandbox.backends import ResolvedBackend

logger = logging.getLogger(__name__)


WALL_CLOCK_ONLY_BACKENDS: frozenset[Backend] = AGENT_CLI_BACKENDS - {Backend.CLAUDE}
"""The agent CLIs that enforce neither max_turns nor max_budget_usd, so timeout_seconds is their only ceiling.

Every agent CLI but claude's, so a new one is handed a wall clock until it is shown to need none.
"""

WALL_CLOCK_WIND_DOWN_SECS: float = max(
    AGY_SHUTDOWN_GRACE_SECS + USAGE_READ_TIMEOUT_SECS, 2 * SESSION_READ_TIMEOUT_SECS,
) + 60
"""How long past timeout_seconds a wall-clock-only backend may take to return what it spent.

agy's shutdown grace and quota read, or mimo's session list and one export,
plus a minute for the runner's SIGTERM-then-SIGKILL. A caller bounding such
a call with its own clock adds this, so the backend's watchdog fires first.
"""


def _estimate_cost(
    model: str,
    input_tokens: int,
    output_tokens: int,
    prices: dict[str, Any] | None = None,
    *,
    cached_input_tokens: int = 0,
) -> float:
    """Estimate USD cost for *model* from token counts (backends without
    native cost reporting: codex, gemini (agy), pi, zcode, mimo).

    *prices*, when provided, is a config-shaped map (e.g. ``config.prices``,
    or a plain dict of dicts) consulted first. When None, resolves to the
    packaged ``default_price_table()`` (lazy import — this low-level module
    does not depend on orchestrator.config at module-load time). A model
    absent from the resolved table falls back to FALLBACK_PRICE, with a WARNING.

    *input_tokens* INCLUDES *cached_input_tokens*; that cached share is priced
    at cached_input_per_1m, or at input_per_1m when the entry has none.
    """
    if prices is None:
        from orchestrator.config import default_price_table
        prices = default_price_table()
    entry = prices.get(model)
    if entry is None:
        logger.warning(
            'No configured price for model %r; falling back to $%.2f/1M input, '
            '$%.2f/1M output (add it to config.prices to silence)',
            model, FALLBACK_PRICE['input_per_1m'], FALLBACK_PRICE['output_per_1m'],
        )
        entry = FALLBACK_PRICE
    usage = TokenUsage(
        input_tokens=input_tokens - cached_input_tokens,
        output_tokens=output_tokens,
        cache_read_tokens=cached_input_tokens,
    )
    return price_tokens(entry, usage).cost_usd


def _deny_uncalled_builtins(disallowed_tools: list[str] | None, backend: str) -> list[str]:
    """*disallowed_tools* in order, then each uncalled built-in it lacks.

    On the claude backend a list holding '*' is returned unchanged: there the
    wildcard already denies every built-in (alone it empties the registry; with
    an output schema ``shared.claude_argv.build_claude_argv`` renders
    ``--tools ''``). No other backend reads '*' as a deny of each built-in (zcode
    and mimo drop it as an inexpressible spec, codex reads it only as read-only
    confinement), so there the six are appended to a '*' list too.
    """
    tools = list(disallowed_tools or ())
    if backend == 'claude' and '*' in tools:
        return tools
    return [*tools, *(tool for tool in UNCALLED_BUILTIN_TOOLS if tool not in tools)]


async def invoke_agent(
    prompt: str,
    system_prompt: str,
    cwd: Path,
    model: str = 'opus',
    max_turns: int = 50,
    max_budget_usd: float = 5.0,
    prices: dict[str, Any] | None = None,
    allowed_tools: list[str] | None = None,
    disallowed_tools: list[str] | None = None,
    mcp_config: dict | None = None,
    output_schema: dict | None = None,
    permission_mode: str = 'bypassPermissions',
    sandbox_modules: list[str] | None = None,
    sandbox_extras: list[str] | None = None,
    effort: str | None = None,
    backend: str = 'claude',
    oauth_token: str | None = None,
    resume_session_id: str | None = None,
    session_id: str | None = None,
    timeout_seconds: float | None = None,
    config_dir: Path | None = None,
    env_overrides: dict[str, str] | None = None,
    spawn_env: dict[str, str] | None = None,
    startup_grace_secs: float = 120.0,
    working_idle_secs: float | None = None,
    absolute_cap_secs: float | None = None,
    strict_mcp_config: bool = False,
    resume_prior_total_cost_usd: float | None = None,
    *,
    setting_sources: list[str] | None = None,
    claude_md_in_system_prompt: bool = False,
    pytest_record_dir: Path | None = None,
    server_error_startup_grace_secs: float | None = None,
    required_mcp_servers: frozenset[str] = frozenset(),
    runner: CliRunner = run_cli_subprocess,
    canon_root: str = '',
    codex_auth: CodexAuth = CodexAuth.ANY,
    placement: CgroupPlacement | None = None,
) -> AgentResult:
    """Invoke an agent via CLI and return structured result.

    Dispatches to the appropriate backend (claude, codex, gemini through agy, pi,
    zcode, mimo).
    *strict_mcp_config* (claude backend ONLY): when True, ``--strict-mcp-config``
    is emitted alongside ``--mcp-config`` so the invocation is scoped to only
    the servers in *mcp_config*, ignoring the ambient project ``.mcp.json``
    merge (the recon-watch isolation pattern; task 2796, THREAD 2). The
    codex/gemini/pi backends ignore it — ``--strict-mcp-config`` is claude-only.
    *setting_sources* (claude backend ONLY) names the settings files the CLI
    reads; ``[]`` reads none, so no ambient permission allow rule reaches the
    call. It is forwarded to ``shared.cli_invoke.build_claude_argv``, which
    validates it; the other backends ignore it.
    *claude_md_in_system_prompt* (claude backend ONLY): when True, the system
    prompt carries *cwd*'s CLAUDE.md and ``~/.claude/CLAUDE.md`` and the CLI's
    own CLAUDE.md load is switched off (``shared.claude_md_system_prompt``);
    the other backends ignore it.
    *oauth_token*, when set, overrides the Claude CLI's default credentials
    via the ``CLAUDE_CODE_OAUTH_TOKEN`` env var (multi-account failover).
    *resume_session_id*, when set, resumes an existing Claude session.
    *resume_prior_total_cost_usd* (claude backend only) is the CLI's last
    reported ``total_cost_usd`` for the session being resumed, so the resumed
    process is charged only its own spend (see ``shared.process_cost``);
    ignored without *resume_session_id*.
    *session_id*, when set and *resume_session_id* is not, pre-allocates the
    session UUID via ``--session-id``.
    *timeout_seconds*, when set, kills the subprocess after this many seconds.
    *env_overrides*, when set, are merged into the subprocess environment.
    *spawn_env*, when set (claude backend only), carries ``CLAUDE_SPAWN_*``
    spawn-identity vars (role/project/task/parent) for the SessionStart hook;
    any inherited ``CLAUDE_SPAWN_SESSION_ID``/``CLAUDE_SPAWN_LAUNCHER_PID``
    is scrubbed at the same time (see shared.cli_invoke._invoke_claude).
    *working_idle_secs* / *absolute_cap_secs*, when BOTH set (claude backend
    only), extend the working-regime watchdog past *timeout_seconds* while
    the transcript keeps advancing. Default ``None`` for both → no extension.
    *server_error_startup_grace_secs* (claude backend only) extends the
    pre-turn-1 bound for a proven-started session; see
    ``shared.cli_invoke.TranscriptWatch``.
    *required_mcp_servers* (claude backend only) are the MCP servers whose
    connect failure, reported in the transcript, ends the run early with
    ``AgentResult.failed_mcp_servers`` set; the other backends ignore it.
    *prices*, when set (codex/gemini/zcode/mimo backends only — claude reports native
    cost), is forwarded to the parser's cost estimator in place of the
    packaged default price table; see ``_estimate_cost``.
    The codex backend maps *allowed_tools* / *disallowed_tools* onto its
    sandbox (see ``codex_exec_argv``).
    *codex_auth* (codex backend ONLY): ``CodexAuth.CHATGPT_LOGIN`` removes the
    API-key variables from the child and refuses to spawn without the ChatGPT
    login (``agents/codex_login.py``); the default ``ANY`` keeps them.
    *runner* spawns every backend's CLI; tests inject one in place of
    ``run_cli_subprocess``.
    *pytest_record_dir*, when set, makes every pytest session the agent runs
    record into that dir (``shared.agent_pytest_recording``), whatever the
    backend: each spawn's final env goes through
    ``with_agent_pytest_recording``.
    *canon_root*, when set, is the canonical build path a sandboxed session
    sees its worktree at (``build_canon.root``, PRD C8); an unsandboxed
    launch ignores it.
    *placement* (claude backend ONLY) puts the spawn in its own cgroup and
    returns its reading on ``AgentResult.cgroup_resources``; the other
    backends ignore it, so their rows' resource columns stay null.
    Every backend that takes *disallowed_tools* (all but gemini, which is
    never passed it) receives it with the uncalled built-ins
    (``shared/src/shared/uncalled_builtins.py::UNCALLED_BUILTIN_TOOLS``)
    appended once here, so no caller has to list them; see
    ``_deny_uncalled_builtins`` for the claude-only '*' passthrough.
    """
    if pytest_record_dir is not None:
        runner = _recording_runner(runner, pytest_record_dir)
    disallowed_tools = _deny_uncalled_builtins(disallowed_tools, backend)
    if backend == 'claude':
        return await _invoke_claude_with_sandbox(
            prompt=prompt, system_prompt=system_prompt, cwd=cwd, model=model,
            max_turns=max_turns, max_budget_usd=max_budget_usd,
            allowed_tools=allowed_tools, disallowed_tools=disallowed_tools,
            mcp_config=mcp_config, output_schema=output_schema,
            permission_mode=permission_mode, sandbox_modules=sandbox_modules,
            sandbox_extras=sandbox_extras,
            effort=effort, oauth_token=oauth_token,
            resume_session_id=resume_session_id,
            session_id=session_id,
            timeout_seconds=timeout_seconds,
            config_dir=config_dir,
            env_overrides=env_overrides,
            spawn_env=spawn_env,
            startup_grace_secs=startup_grace_secs,
            working_idle_secs=working_idle_secs,
            absolute_cap_secs=absolute_cap_secs,
            strict_mcp_config=strict_mcp_config,
            resume_prior_total_cost_usd=resume_prior_total_cost_usd,
            setting_sources=setting_sources,
            claude_md_in_system_prompt=claude_md_in_system_prompt,
            server_error_startup_grace_secs=server_error_startup_grace_secs,
            required_mcp_servers=required_mcp_servers,
            runner=runner,
            canon_root=canon_root,
            placement=placement,
        )
    elif backend == 'codex':
        return await _invoke_codex(
            prompt=prompt, system_prompt=system_prompt, cwd=cwd, model=model,
            max_budget_usd=max_budget_usd, mcp_config=mcp_config,
            sandbox_modules=sandbox_modules, sandbox_extras=sandbox_extras,
            effort=effort,
            timeout_seconds=timeout_seconds, prices=prices,
            max_turns=max_turns,
            allowed_tools=allowed_tools, disallowed_tools=disallowed_tools,
            runner=runner,
            canon_root=canon_root,
            codex_auth=codex_auth,
        )
    elif backend == 'gemini':
        return await _invoke_agy(
            prompt=prompt, system_prompt=system_prompt, cwd=cwd, model=model,
            max_turns=max_turns, max_budget_usd=max_budget_usd,
            allowed_tools=allowed_tools, disallowed_tools=disallowed_tools,
            mcp_config=mcp_config, sandbox_modules=sandbox_modules,
            sandbox_extras=sandbox_extras, effort=effort,
            timeout_seconds=timeout_seconds, prices=prices,
            runner=runner,
            canon_root=canon_root,
        )
    elif backend == 'pi':
        return await _invoke_pi(
            prompt=prompt, system_prompt=system_prompt, cwd=cwd, model=model,
            max_budget_usd=max_budget_usd, allowed_tools=allowed_tools,
            disallowed_tools=disallowed_tools, mcp_config=mcp_config,
            sandbox_modules=sandbox_modules, sandbox_extras=sandbox_extras,
            effort=effort,
            oauth_token=oauth_token, resume_session_id=resume_session_id,
            session_id=session_id, timeout_seconds=timeout_seconds,
            env_overrides=env_overrides, prices=prices,
            runner=runner,
            canon_root=canon_root,
        )
    elif backend == 'zcode':
        return await _invoke_zcode(
            prompt=prompt, system_prompt=system_prompt, cwd=cwd, model=model,
            max_turns=max_turns, max_budget_usd=max_budget_usd,
            allowed_tools=allowed_tools, disallowed_tools=disallowed_tools,
            mcp_config=mcp_config, sandbox_modules=sandbox_modules,
            sandbox_extras=sandbox_extras, effort=effort,
            timeout_seconds=timeout_seconds, env_overrides=env_overrides, prices=prices,
            runner=runner,
            canon_root=canon_root,
        )
    elif backend == 'mimo':
        return await _invoke_mimo(
            prompt=prompt, system_prompt=system_prompt, cwd=cwd, model=model,
            max_turns=max_turns, max_budget_usd=max_budget_usd,
            allowed_tools=allowed_tools, disallowed_tools=disallowed_tools,
            mcp_config=mcp_config, sandbox_modules=sandbox_modules,
            sandbox_extras=sandbox_extras, effort=effort,
            timeout_seconds=timeout_seconds, env_overrides=env_overrides, prices=prices,
            runner=runner,
            canon_root=canon_root,
        )
    else:
        raise ValueError(f'Unknown backend: {backend!r}')


def _recording_runner(runner: CliRunner, record_dir: Path) -> CliRunner:
    async def run(
        cmd: list[str],
        cwd: Path,
        env: dict[str, str],
        *,
        backend: str,
        model: str,
        timeout_seconds: float | None = None,
        stdin_data: bytes | None = None,
        wrap_argv: ArgvWrapper | None = None,
        transcript: TranscriptWatch | None = None,
        placement: CgroupPlacement | None = None,
    ) -> SubprocessResult:
        return await runner(
            cmd, cwd, with_agent_pytest_recording(env, record_dir),
            backend=backend, model=model, timeout_seconds=timeout_seconds,
            stdin_data=stdin_data, wrap_argv=wrap_argv, transcript=transcript,
            **placement_kwargs(placement),
        )

    return run


def _sandbox_wrap(
    cwd: Path,
    sandbox_modules: list[str] | None,
    sandbox_extras: list[str] | None,
    *,
    canon_root: str,
    backend: ResolvedBackend | None = None,
) -> ArgvWrapper | None:
    """The argv wrap a requested sandbox applies, or None when none is requested.

    A *backend* the caller already resolved is applied as given (see
    ``sandbox_dispatch.wrap_command``); None resolves it at wrap time.
    """
    if sandbox_modules is None:
        return None
    from orchestrator.agents.sandbox_dispatch import wrap_command

    def wrap(cmd: list[str]) -> list[str]:
        if backend is None:
            return wrap_command(cmd, cwd, sandbox_modules, writable_extras=sandbox_extras, canon_root=canon_root)
        return wrap_command(
            cmd, cwd, sandbox_modules, writable_extras=sandbox_extras, canon_root=canon_root, backend=backend,
        )
    return wrap


def _sandbox_env(env: Mapping[str, str], sandbox_modules: list[str] | None) -> dict[str, str]:
    """A copy of *env*, with rerere turned off when a sandbox is requested."""
    if sandbox_modules is None:
        return dict(env)
    return {**env, **sandbox_git_config_env(env)}


def _sandbox_spawn(
    cmd: list[str],
    env: Mapping[str, str],
    cwd: Path,
    sandbox_modules: list[str] | None,
    sandbox_extras: list[str] | None,
    *,
    canon_root: str,
    backend: ResolvedBackend | None = None,
) -> tuple[list[str], dict[str, str]]:
    """The argv and env every backend spawns: a requested sandbox wraps *cmd* and turns rerere off."""
    wrap = _sandbox_wrap(cwd, sandbox_modules, sandbox_extras, canon_root=canon_root, backend=backend)
    return (wrap(cmd) if wrap is not None else cmd), _sandbox_env(env, sandbox_modules)


# ---------------------------------------------------------------------------
# Claude backend — thin wrapper adding sandbox support over shared.cli_invoke
# ---------------------------------------------------------------------------

# The Claude CLI reads this as a request to return the Bash shell, silently,
# to the session's launch directory after every Bash call, so a `cd` does not
# outlive its command and relative Grep/Glob paths stay anchored to the
# dispatch root.  Only an explicit '0' in env_overrides (e.g. via
# config.role_env_overrides) opts out: env_overrides are layered over the
# orchestrator's own os.environ, so an ambient value there is overwritten.
# Pinned by orchestrator/tests/test_invoke_bash_cwd_reset.py.
BASH_CWD_RESET_ENV_VAR = 'CLAUDE_BASH_MAINTAIN_PROJECT_WORKING_DIR'


def apply_bash_cwd_reset_env(env_overrides: dict[str, str] | None) -> dict[str, str]:
    """Return a copy of *env_overrides* with the Bash cwd reset on by default."""
    merged: dict[str, str] = dict(env_overrides or {})
    merged.setdefault(BASH_CWD_RESET_ENV_VAR, '1')
    return merged


async def _invoke_claude_with_sandbox(
    prompt: str,
    system_prompt: str,
    cwd: Path,
    model: str,
    max_turns: int,
    max_budget_usd: float,
    allowed_tools: list[str] | None,
    disallowed_tools: list[str] | None,
    mcp_config: dict | None,
    output_schema: dict | None,
    permission_mode: str,
    sandbox_modules: list[str] | None,
    effort: str | None,
    sandbox_extras: list[str] | None = None,
    oauth_token: str | None = None,
    resume_session_id: str | None = None,
    session_id: str | None = None,
    timeout_seconds: float | None = None,
    config_dir: Path | None = None,
    env_overrides: dict[str, str] | None = None,
    spawn_env: dict[str, str] | None = None,
    startup_grace_secs: float = 120.0,
    working_idle_secs: float | None = None,
    absolute_cap_secs: float | None = None,
    strict_mcp_config: bool = False,
    resume_prior_total_cost_usd: float | None = None,
    *,
    setting_sources: list[str] | None = None,
    claude_md_in_system_prompt: bool = False,
    server_error_startup_grace_secs: float | None = None,
    required_mcp_servers: frozenset[str] = frozenset(),
    runner: CliRunner,
    canon_root: str = '',
    placement: CgroupPlacement | None = None,
) -> AgentResult:
    """Invoke Claude Code CLI with optional bwrap sandboxing.

    Delegates to shared.cli_invoke for the core invocation; adds
    orchestrator-specific sandbox wrapping. *strict_mcp_config* and
    *setting_sources* thread through to ``build_claude_argv`` (both the
    sandboxed and non-sandbox sub-paths), emitting ``--strict-mcp-config``
    alongside ``--mcp-config`` (task 2796) and ``--setting-sources``.
    """
    # Inject per-session CLI env defaults into every claude agent's subprocess
    # env.  MCP_TIMEOUT: a slow, hung, or incompatible stdio MCP is dropped
    # within a bounded time and the agent still reaches turn 1 (bounded
    # drop-on-fail; reify esc-4415-232).  BASH_CWD_RESET_ENV_VAR: the Bash cwd
    # reset described at its definition above.  Both sub-paths below consume
    # env_overrides, so this single transform is project-agnostic and cannot
    # miss a dispatch site.  setdefault lets explicit caller values win.
    # claude_md_in_system_prompt: see shared/src/shared/claude_md_system_prompt.py.
    env_overrides = apply_bash_cwd_reset_env(apply_mcp_startup_env(env_overrides))
    placement_kw = placement_kwargs(placement)
    if claude_md_in_system_prompt:
        system_prompt, env_overrides = await claude_md_dispatch(
            system_prompt, env_overrides, session_dir=cwd,
        )

    # For sandboxed invocations we build the command ourselves and hand the
    # runner the sandbox wrap to apply before spawn.
    if sandbox_modules is not None:
        from orchestrator.agents.sandbox_dispatch import resolve_active_backend
        active = resolve_active_backend()
        if active != 'none':
            # Same lockstep obligation as the argv build below, applied to the
            # precondition (task 3143): this path never calls
            # shared.cli_invoke._invoke_claude, so that function's guard does
            # not cover it and a blank prompt would reach the CLI as an opaque
            # argument error (esc-3118-1).  Placed BEFORE build_claude_argv so
            # no system-prompt / mcp-config temp file is created for an
            # invocation that can never produce a useful run.
            require_non_blank_prompt(prompt, context='_invoke_claude_with_sandbox')

            # Build command via the shared single source of truth (task 2465
            # dedup) so this sandboxed path stays in lockstep with the
            # non-sandbox path in shared.cli_invoke._invoke_claude — including
            # the schema + '*' deny → `--tools ''` registry-filter substitution.
            cmd, temp_files = build_claude_argv(
                model=model,
                max_budget_usd=max_budget_usd,
                system_prompt=system_prompt,
                max_turns=max_turns,
                permission_mode=permission_mode,
                allowed_tools=allowed_tools,
                disallowed_tools=disallowed_tools,
                mcp_config=mcp_config,
                output_schema=output_schema,
                effort=effort,
                resume_session_id=resume_session_id,
                session_id=session_id,
                strict_mcp_config=strict_mcp_config,
                setting_sources=setting_sources,
            )

            # User prompt piped via stdin to avoid ARG_MAX
            stdin_data = prompt.encode()

            env = agent_subprocess_env(os.environ)
            if env_overrides:
                env.update(env_overrides)
            if oauth_token:
                env['CLAUDE_CODE_OAUTH_TOKEN'] = oauth_token
            if config_dir:
                env['CLAUDE_CONFIG_DIR'] = str(config_dir)
            # Mirrors shared.cli_invoke._invoke_claude's non-sandbox
            # injection (task 2512 dedup) -- see apply_spawn_env's docstring
            # for the full rationale on the CLAUDE_SPAWN_SESSION_ID/
            # LAUNCHER_PID scrub.
            apply_spawn_env(env, spawn_env)

            try:
                result = await runner(
                    cmd, cwd, _sandbox_env(env, sandbox_modules),
                    backend='claude',
                    model=model,
                    timeout_seconds=timeout_seconds,
                    stdin_data=stdin_data,
                    wrap_argv=_sandbox_wrap(cwd, sandbox_modules, sandbox_extras, canon_root=canon_root),
                    transcript=TranscriptWatch(
                        session_id=(resume_session_id or session_id),
                        config_dir=config_dir,
                        startup_grace_secs=startup_grace_secs,
                        working_idle_secs=working_idle_secs,
                        absolute_cap_secs=absolute_cap_secs,
                        server_error_startup_grace_secs=server_error_startup_grace_secs,
                        required_mcp_servers=required_mcp_servers,
                    ),
                    **placement_kw,
                )
                agent_result = parse_claude_output(
                    result,
                    resumed=bool(resume_session_id),
                    prior_total_cost_usd=resume_prior_total_cost_usd,
                )
                agent_result.sysprompt_sha = sysprompt_sha(system_prompt)
                return agent_result
            finally:
                for path in temp_files:
                    Path(path).unlink(missing_ok=True)

        env_overrides = {
            **env_overrides, **sandbox_git_config_env({**os.environ, **env_overrides}),
        }

    # No sandbox or bwrap unavailable — use shared invocation
    return await invoke_claude_agent(
        prompt=prompt, system_prompt=system_prompt, cwd=cwd, model=model,
        max_turns=max_turns, max_budget_usd=max_budget_usd,
        allowed_tools=allowed_tools, disallowed_tools=disallowed_tools,
        mcp_config=mcp_config, output_schema=output_schema,
        permission_mode=permission_mode, effort=effort,
        oauth_token=oauth_token, resume_session_id=resume_session_id,
        session_id=session_id,
        timeout_seconds=timeout_seconds, config_dir=config_dir,
        env_overrides=env_overrides,
        spawn_env=spawn_env,
        startup_grace_secs=startup_grace_secs,
        working_idle_secs=working_idle_secs,
        absolute_cap_secs=absolute_cap_secs,
        strict_mcp_config=strict_mcp_config,
        resume_prior_total_cost_usd=resume_prior_total_cost_usd,
        setting_sources=setting_sources,
        server_error_startup_grace_secs=server_error_startup_grace_secs,
        required_mcp_servers=required_mcp_servers,
        runner=runner,
        **placement_kw,
    )


# ---------------------------------------------------------------------------
# Codex backend
# ---------------------------------------------------------------------------

_CODEX_WRITE_TOOLS = frozenset({'Edit', 'Write'})


def _codex_cannot_write(
    allowed_tools: list[str] | None,
    disallowed_tools: list[str] | None,
) -> bool:
    """Whether a role's tool lists deny it every write: Edit/Write or '*' denied, or an allowlist naming neither."""
    allowed = set(allowed_tools or ())
    disallowed = set(disallowed_tools or ())
    return (
        '*' in disallowed
        or bool(_CODEX_WRITE_TOOLS & disallowed)
        or (bool(allowed) and not _CODEX_WRITE_TOOLS & allowed)
    )


class _CodexConfinement(NamedTuple):
    sandbox_mode: str | None
    """The ``-s`` value codex runs, or None for its bypass flag."""
    read_only_cell: bool
    """Whether the outer cell must make the child read-only."""


def _codex_confinement(
    allowed_tools: list[str] | None,
    disallowed_tools: list[str] | None,
    *,
    outer_sandbox: ResolvedBackend,
) -> _CodexConfinement:
    """`codex exec` offers no per-tool lever, only its sandbox axis, so a role's tool lists collapse onto it.

    Under an outer sandbox every role runs codex's bypass, because codex's own
    sandbox cannot nest there, and a role that cannot write gets a read-only
    cell instead (``plans/os-sandbox-codex-home-writer-audit.md`` §Read-only
    roles in a cell). Unwrapped, such a role runs 'read-only' and every other
    one the bypass. Both the argv and the cell read this one decision.
    """
    cannot_write = _codex_cannot_write(allowed_tools, disallowed_tools)
    if outer_sandbox != 'none':
        return _CodexConfinement(sandbox_mode=None, read_only_cell=cannot_write)
    return _CodexConfinement(sandbox_mode='read-only' if cannot_write else None, read_only_cell=False)


_CODEX_HONOURED_TOOLS = _CODEX_WRITE_TOOLS | {'Read', 'Glob', 'Grep'}

# Every uncalled Claude built-in is one codex lacks, so invoke_agent's deny of it already holds on codex.
_CODEX_ABSENT_BUILTINS = frozenset(UNCALLED_BUILTIN_TOOLS)


def _codex_inexpressible_tool_specs(
    allowed_tools: list[str] | None,
    disallowed_tools: list[str] | None,
) -> list[str]:
    """The specs codex's sandbox axis cannot honour: all but Edit/Write (which pick the mode), Read/Glob/Grep (which read-only permits) and a deny of a built-in codex lacks."""
    lost_allows = [spec for spec in allowed_tools or () if spec not in _CODEX_HONOURED_TOOLS]
    lost_denies = [
        spec for spec in disallowed_tools or ()
        if spec not in _CODEX_HONOURED_TOOLS and spec not in _CODEX_ABSENT_BUILTINS
    ]
    return [*lost_allows, *lost_denies]


_TOML_BARE_KEY = re.compile(r'[A-Za-z0-9_-]+')


def _codex_mcp_override_args(mcp_config: dict | None) -> list[str]:
    """MCP servers as per-invocation ``-c mcp_servers.<name>.<key>=<toml>`` argv overrides.

    codex's ``-c`` splitter keeps a quoted segment's quotes in the server name,
    so each name must be a bare TOML key; any other name raises ValueError.
    codex reads each server's ``command`` (the executable alone), an ``args``
    list and an optional ``env`` inline table, all JSON-encoded, which is valid
    TOML for strings, string arrays and quoted inline-table keys. Each server's
    tools are pre-approved: an unwrapped read-only child (``-s read-only``)
    runs with approval policy ``never``, which fails every unapproved MCP
    call, and the bypass flag ignores the setting.
    """
    overrides: list[str] = []
    for name, cfg in (mcp_config or {}).get('mcpServers', {}).items():
        if not _TOML_BARE_KEY.fullmatch(name):
            raise ValueError(f'codex MCP server name {name!r} is not a bare TOML key')
        table = f'mcp_servers.{name}'
        overrides.append(f'{table}.command={json.dumps(cfg.get("command", ""))}')
        overrides.append(f'{table}.args={json.dumps([str(a) for a in cfg.get("args", [])])}')
        env_vars = cfg.get('env', {})
        if env_vars:
            inline = ', '.join(f'{json.dumps(str(k))} = {json.dumps(str(v))}' for k, v in env_vars.items())
            overrides.append(f'{table}.env={{{inline}}}')
        overrides.append(f'{table}.default_tools_approval_mode="approve"')
    return [arg for override in overrides for arg in ('-c', override)]


def codex_exec_argv(
    model: str,
    *,
    effort: str | None = None,
    mcp_config: dict | None = None,
    allowed_tools: list[str] | None = None,
    disallowed_tools: list[str] | None = None,
    outer_sandbox: ResolvedBackend = 'none',
) -> list[str]:
    """The ``codex exec`` argv for one invocation, before any sandbox wrap; it ends in ``-``, so the prompt goes on stdin.

    The tool lists and *outer_sandbox*, the backend that will wrap this argv,
    pick the confinement (see ``_codex_confinement``), and every spec that
    axis cannot honour is logged as dropped. MCP servers ride
    as ``-c`` overrides (see ``_codex_mcp_override_args``), which raises
    ValueError for a server name codex cannot carry.
    """
    dropped_specs = _codex_inexpressible_tool_specs(allowed_tools, disallowed_tools)
    if dropped_specs:
        logger.warning(
            'codex backend: dropped tool spec(s) not expressible on codex\'s '
            'sandbox axis (no per-tool allowlist): %s',
            ', '.join(dropped_specs),
        )
    sandbox_mode = _codex_confinement(allowed_tools, disallowed_tools, outer_sandbox=outer_sandbox).sandbox_mode
    confinement = (
        ['-s', sandbox_mode] if sandbox_mode
        else ['--dangerously-bypass-approvals-and-sandbox']
    )
    argv = ['codex', 'exec', '-m', model, '--json', *confinement]
    if effort:
        argv.extend(['-c', f'model_reasoning_effort={effort}'])
    argv.extend(_codex_mcp_override_args(mcp_config))
    argv.append('-')
    return argv


async def _invoke_codex(
    prompt: str,
    system_prompt: str,
    cwd: Path,
    model: str,
    max_budget_usd: float,
    mcp_config: dict | None,
    sandbox_modules: list[str] | None,
    effort: str | None,
    sandbox_extras: list[str] | None = None,
    timeout_seconds: float | None = None,
    prices: dict[str, Any] | None = None,
    max_turns: int | None = None,
    allowed_tools: list[str] | None = None,
    disallowed_tools: list[str] | None = None,
    *,
    runner: CliRunner,
    canon_root: str = '',
    codex_auth: CodexAuth = CodexAuth.ANY,
) -> AgentResult:
    """Invoke OpenAI Codex CLI.

    The backend is resolved once, and both the confinement and the wrap read
    that one value. Under an OS sandbox every role runs codex's bypass, and a
    role that cannot write gets a cell with no tree grant
    (``codex_sandbox_env.py::codex_read_only_cell``); with no wrap, such a
    role runs ``-s read-only``. Rationale:
    ``plans/os-sandbox-codex-home-writer-audit.md`` §Read-only roles in a cell.

    No instruction file (AGENTS.md) is ever written into the worktree —
    system_prompt and prompt are folded together and delivered entirely via
    stdin (cmd arg '-' tells codex exec to read instructions from stdin;
    verified codex-cli 0.143.0 `codex exec --help`). This mirrors the
    claude backend's stdin piping (used there to avoid ARG_MAX) and is
    strictly stronger than relocating/excluding the file: with no file on
    disk at all, no staging command run against this worktree — including
    the single-implementer-commit path's `git add -A -- . :!.claude`
    (git_ops.py:5320) — can ever pick it up. MCP servers likewise arrive as
    ``-c`` overrides (see ``codex_exec_argv``), so nothing at all is
    written into *cwd*. CODEX_HOME is deliberately left alone: a temp home
    silently drops the ChatGPT login for OPENAI_API_KEY. A sandboxed run
    relocates only codex's sqlite state and temp files, into the worktree's
    ``.task`` dir, because those DBs live in the codex-home root that no
    enumerated grant can cover (``plans/os-sandbox-codex-home-writer-audit.md``).

    *codex_auth* picks the credential variables the child keeps
    (``agents/codex_login.py``). Under ``CHATGPT_LOGIN`` the child keeps none,
    and without the ChatGPT login in codex's home nothing is spawned: an
    API-key login there would otherwise still bill the key.

    *max_turns* and *max_budget_usd* are accepted for dispatcher-signature
    uniformity/observability only: codex-cli (verified 0.143.0, full `codex
    exec --help`) has NO native --max-turns flag and NO budget flag, so
    neither cap is natively enforceable here. The wall-clock watchdog
    (*timeout_seconds*, enforced by the runner's flat timeout,
    ``transcript=None``) is the sole ceiling on a codex invocation — parity
    with the pi backend (PRD open-Q3). Do not read cap enforcement into the
    mere presence of these params.
    """
    # debug (not info): this fires on every codex invocation, and codex is a
    # per-task-workflow backend that can be invoked many times — an
    # unconditional INFO line here would be hot-path log noise rather than
    # an event worth recording each time.
    logger.debug(
        'codex backend: requested max_turns=%r max_budget_usd=%r are NOT '
        'natively enforced by codex-cli (no --max-turns/budget flag); only '
        'the wall-clock watchdog (timeout_seconds=%r) is enforced',
        max_turns, max_budget_usd, timeout_seconds,
    )
    if codex_auth is CodexAuth.CHATGPT_LOGIN and not chatgpt_login_present(os.environ):
        return AgentResult(
            success=False,
            output=(
                f'codex ChatGPT login absent at {codex_home(os.environ) / "auth.json"}; '
                'an eval codex child runs on no other credential'
            ),
            subtype=CliSubtype.ERROR_CHATGPT_LOGIN_ABSENT,
            timed_out=False,
        )
    outer: ResolvedBackend = 'none'
    if sandbox_modules is not None:
        from orchestrator.agents.sandbox_dispatch import resolve_active_backend
        outer = resolve_active_backend()
    cmd = codex_exec_argv(
        model, effort=effort, mcp_config=mcp_config,
        allowed_tools=allowed_tools, disallowed_tools=disallowed_tools, outer_sandbox=outer,
    )
    codex_input = f'{system_prompt}\n\n{prompt}'.encode()

    cell_modules: list[str] | None
    if _codex_confinement(allowed_tools, disallowed_tools, outer_sandbox=outer).read_only_cell:
        cell_modules, cell_extras = codex_read_only_cell(sandbox_extras, cwd)
    else:
        cell_modules, cell_extras = sandbox_modules, sandbox_extras
    cmd, env = _sandbox_spawn(
        cmd, agent_subprocess_env(os.environ, credentials=codex_child_credentials(codex_auth)),
        cwd, cell_modules, cell_extras, canon_root=canon_root, backend=outer,
    )
    if sandbox_modules is not None:
        env.update(codex_sandbox_env(cwd))

    result = await runner(
        cmd, cwd, env, backend='codex', model=model, timeout_seconds=timeout_seconds,
        stdin_data=codex_input, transcript=None,
    )
    return _parse_codex_output(result, model, prices)


def _codex_exit_line(result: SubprocessResult) -> str:
    return f'codex exited rc={result.returncode}' + (' (timed out)' if result.timed_out else '')


def _parse_codex_output(
    result: SubprocessResult,
    model: str,
    prices: dict[str, Any] | None = None,
) -> AgentResult:
    """Parse Codex JSONL output into AgentResult.

    Codex outputs multiple JSON lines (JSONL): thread.started, messages,
    thread.completed, etc. We find the completion event for results.

    timed_out is propagated directly from result.timed_out on every return path.
    *prices*, when provided, is forwarded to _estimate_cost (see there for the
    resolution order when None). codex exits 0 on ``turn.failed``, so
    returncode alone is not a failure signal. A failed run's output is only
    codex-authored text — its error events, or a synthetic exit line when it
    died without one (timeout, crash) — so a reply that discusses caps is
    never read as one by classify_invocation. A clean exit that yields no
    agent_message is a failure too (subtype ``error_no_agent_message``), whose
    output is codex-authored text, never the raw JSONL.

    codex's input_tokens INCLUDES its cached_input_tokens; the result's
    input_tokens excludes them, the AgentResult convention every backend shares.
    """
    if not result.stdout.strip():
        return AgentResult(
            success=False,
            output='Agent produced no output',
            subtype='error_empty_output',
            stderr=result.stderr,
            timed_out=result.timed_out,
        )

    # Parse JSONL — collect all events
    events = []
    for line in result.stdout.strip().split('\n'):
        line = line.strip()
        if not line:
            continue
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError:
            continue

    # If no events parsed, try as single JSON
    if not events:
        try:
            events = [json.loads(result.stdout)]
        except json.JSONDecodeError:
            return AgentResult(
                success=result.returncode == 0,
                output=result.stdout if result.returncode == 0 else _codex_exit_line(result),
                subtype='text_output',
                stderr=result.stderr,
                timed_out=result.timed_out,
            )

    # Codex JSONL events handled below (others, e.g. turn.started, are ignored):
    #   {"type":"thread.started","thread_id":"..."}
    #   {"type":"item.completed","item":{"type":"agent_message","text":"..."}}
    #   {"type":"item.completed","item":{"type":"error","message":"..."}}  non-fatal warning
    #   {"type":"turn.completed","usage":{"input_tokens":N,"cached_input_tokens":N,
    #       "cache_write_input_tokens":N,"output_tokens":N}}  cached is INSIDE input
    #   {"type":"error","message":"..."}                  fatal; paired with turn.failed
    #   {"type":"turn.failed","error":{"message":"..."}}  fatal
    agent_parts: list[str] = []
    error_parts: list[str] = []
    total_input_tokens = 0
    total_cached_input_tokens = 0
    total_cache_write_tokens = 0
    total_output_tokens = 0
    session_id = ''
    is_error = False
    num_turns = 0

    for event in events:
        event_type = event.get('type', '')
        error_text: str | None = None

        if event_type == 'thread.started':
            session_id = event.get('thread_id', session_id)

        elif event_type == 'item.completed':
            item = event.get('item', {})
            if item.get('type') == 'agent_message':
                text = item.get('text', '')
                if text:
                    agent_parts.append(text)
            elif item.get('type') == 'command_execution':
                # Track command executions for debugging
                pass
            elif item.get('type') == 'error':
                error_text = item.get('message', 'Unknown error')

        elif event_type == 'turn.completed':
            num_turns += 1
            usage = event.get('usage') or {}
            total_input_tokens += usage.get('input_tokens') or 0
            total_cached_input_tokens += usage.get('cached_input_tokens') or 0
            total_cache_write_tokens += usage.get('cache_write_input_tokens') or 0
            total_output_tokens += usage.get('output_tokens') or 0

        elif event_type == 'error':
            is_error = True
            error_text = event.get('message', 'Unknown error')

        elif event_type == 'turn.failed':
            is_error = True
            error_text = (event.get('error') or {}).get('message', 'Unknown error')

        # The measured cap arrives as an `error` AND a `turn.failed` with one text.
        if error_text is not None and error_text not in error_parts:
            error_parts.append(error_text)

    if is_error:
        output_text = '\n'.join(error_parts)
        subtype = 'error'
        success = False
    elif result.returncode != 0 or result.timed_out:
        if agent_parts:
            logger.info(
                'codex %s; its partial reply is withheld from output: %.500s',
                _codex_exit_line(result), '\n'.join(agent_parts),
            )
        output_text = '\n'.join([_codex_exit_line(result), *error_parts])
        success = result.returncode == 0
        subtype = 'success' if success else 'error'
    elif not agent_parts:
        logger.warning(
            'codex exited cleanly with no agent_message among %d parsed events; raw stream head: %.500s',
            len(events), result.stdout,
        )
        output_text = '\n'.join([f'codex produced no agent_message ({len(events)} events parsed)', *error_parts])
        subtype = 'error_no_agent_message'
        success = False
    else:
        output_text = '\n'.join(agent_parts + error_parts)
        subtype = 'success'
        success = True

    uncached_input_tokens = total_input_tokens - total_cached_input_tokens
    if uncached_input_tokens < 0:
        logger.warning(
            'codex reported cached_input_tokens=%d above input_tokens=%d, which should '
            'include them; counting the non-cached input as 0',
            total_cached_input_tokens, total_input_tokens,
        )
        uncached_input_tokens = 0
    cost = _estimate_cost(
        model, uncached_input_tokens + total_cached_input_tokens, total_output_tokens, prices,
        cached_input_tokens=total_cached_input_tokens,
    )

    return AgentResult(
        success=success,
        output=output_text,
        cost_usd=cost,
        cost_basis=ProcessCostBasis.USAGE_ESTIMATE,
        duration_ms=result.duration_ms,
        turns=num_turns,
        session_id=session_id,
        subtype=subtype,
        stderr=result.stderr,
        timed_out=result.timed_out,
        input_tokens=uncached_input_tokens,
        output_tokens=total_output_tokens,
        cache_read_tokens=total_cached_input_tokens,
        cache_create_tokens=total_cache_write_tokens,
    )




# ---------------------------------------------------------------------------
# Pi backend (@earendil-works/pi-coding-agent) — wired from the T2 empirical
# spike, plans/pi-spike-findings.md. See that doc for the observed evidence
# behind every divergence from the codex/gemini shape below.
# ---------------------------------------------------------------------------

# plans/pi-spike-findings.md "Auth"; any other provider key reaches pi only through env_overrides.
PI_CREDENTIAL_VARS = frozenset({'ANTHROPIC_API_KEY', 'OPENAI_API_KEY', 'GEMINI_API_KEY'})

_PI_BUILTIN_TOOL_MAP: dict[str, str] = {
    'Read': 'read',
    'Write': 'write',
    'Edit': 'edit',
    'Bash': 'bash',
    'Glob': 'glob',
    'Grep': 'grep',
}


def _pi_tool_name(spec: str) -> str | None:
    """Map a Claude-style tool spec to pi's direct-tool name (spike Q3).

    Concrete MCP tools (``mcp__<server>__<tool>``) map to
    ``<server '-'->'_'>_<tool>`` — server-key hyphens become underscores,
    the tool name is used verbatim. This is pi-mcp-adapter's default
    ``toolPrefix: "server"`` formula (``formatToolName``/``getServerPrefix``),
    live-confirmed by the spike (``spike-demo`` + ``echo_it`` ->
    ``spike_demo_echo_it``).

    A wildcard MCP spec (``mcp__<server>__*``) is not expressible as a
    single direct-tool name — it returns None; callers must drop it from
    ``--tools``/``--exclude-tools`` and log a warning (no silent cap).

    Built-in Claude tool names, optionally carrying a ``(...)`` argument
    suffix (e.g. ``Bash(git:*)`` -> ``Bash``), map to pi's lowercase
    built-in names; an unrecognized built-in falls through to
    ``spec.lower()``.
    """
    if spec.startswith('mcp__'):
        remainder = spec[len('mcp__'):]
        server, _, tool = remainder.partition('__')
        if not tool or '*' in tool:
            return None
        return f"{server.replace('-', '_')}_{tool}"
    base = spec.split('(', 1)[0]
    return _PI_BUILTIN_TOOL_MAP.get(base, base.lower())


_PI_THINKING_LEVELS = {'off', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max'}


def _pi_thinking(effort: str | None) -> str | None:
    """Map a Claude-style effort level to pi's ``--thinking`` level.

    pi's thinking vocabulary (off/minimal/low/medium/high/xhigh/max) is a
    superset of the Claude effort levels used elsewhere in this codebase
    (low/medium/high/max — see ``EffortConfig`` in config.py), so a
    recognized effort passes through unchanged. An unset/empty effort
    returns None (caller omits ``--thinking`` entirely); an unrecognized
    non-empty effort string falls back to pi's 'high' level rather than
    being silently dropped.
    """
    if not effort:
        return None
    return effort if effort in _PI_THINKING_LEVELS else 'high'


def _parse_pi_output(
    result: SubprocessResult,
    model: str,
    prices: dict[str, Any] | None = None,
) -> AgentResult:
    """Parse pi's `--mode json` JSONL stream into AgentResult.

    Line-parses each JSONL event (skipping blank/unparseable lines, like
    _parse_codex_output). ``session_id`` comes from the first `session`
    event's `id`. Prefers the single `agent_end` event's `messages` list
    (spike-recommended, authoritative); falls back to accumulating over
    `turn_end` events when no `agent_end` was seen. `turns` counts
    `turn_end` events. `message_update`/`tool_execution_update` (streaming
    deltas) are ignored. cost_usd/token totals sum pi's NATIVE per-message
    `usage` over assistant-role messages. output = the joined
    content[type=="text"].text of the *terminal* (last) assistant message.

    timed_out/duration_ms are propagated from *result* unchanged, exactly
    like _parse_codex_output.
    """
    if not result.stdout.strip():
        return AgentResult(
            success=False,
            output='Agent produced no output',
            subtype='error_empty_output',
            stderr=result.stderr,
            timed_out=result.timed_out,
        )

    events = []
    for line in result.stdout.strip().split('\n'):
        line = line.strip()
        if not line:
            continue
        try:
            events.append(json.loads(line))
        except json.JSONDecodeError:
            continue

    session_id = ''
    turns = 0
    agent_end_messages: list[Any] | None = None
    turn_end_messages: list[Any] = []

    for event in events:
        event_type = event.get('type', '')

        if event_type == 'session':
            session_id = event.get('id', session_id)

        elif event_type == 'turn_end':
            turns += 1
            message = event.get('message')
            if isinstance(message, dict):
                turn_end_messages.append(message)

        elif event_type == 'agent_end':
            messages = event.get('messages')
            if isinstance(messages, list):
                agent_end_messages = messages

        # message_update / tool_execution_update (streaming deltas) and any
        # other event types are intentionally ignored.

    source_messages = agent_end_messages if agent_end_messages is not None else turn_end_messages
    assistant_messages = [
        m for m in source_messages
        if isinstance(m, dict) and m.get('role') == 'assistant'
    ]

    total_input_tokens = 0
    total_output_tokens = 0
    native_cost = 0.0
    for message in assistant_messages:
        usage = message.get('usage') or {}
        total_input_tokens += usage.get('input') or 0
        total_output_tokens += usage.get('output') or 0
        cost = usage.get('cost') or {}
        native_cost += cost.get('total') or 0.0

    # spike Q2: pi reports native per-message USD cost, unlike codex/gemini
    # (tokens-only). Use it directly; fall back to the config price table
    # (_estimate_cost, task 2459) only for the exotic custom-provider/
    # base-url case where pi has no price data of its own (native cost
    # absent or reported as exactly 0.0).
    cost_usd = native_cost if native_cost else _estimate_cost(
        model, total_input_tokens, total_output_tokens, prices,
    )
    cost_basis = ProcessCostBasis.REPORTED if native_cost else ProcessCostBasis.USAGE_ESTIMATE

    terminal = assistant_messages[-1] if assistant_messages else None
    if terminal is not None:
        content = terminal.get('content') or []
        output_text = '\n'.join(
            part.get('text', '') for part in content
            if isinstance(part, dict) and part.get('type') == 'text'
        )
    else:
        output_text = ''

    # spike Q1 (LOAD-BEARING): pi's `--mode json -p` exits 0 even on a hard
    # API failure (401/400/out-of-quota) — the failure lives IN the stream
    # as the terminal assistant message's stopReason=='error'/errorMessage,
    # not the process exit code. Contrast _parse_codex_output, which leans
    # on returncode==0 alone. Do NOT derive success from returncode alone.
    error_message = terminal.get('errorMessage') if terminal is not None else None
    is_error = (
        terminal is None
        or terminal.get('stopReason') == 'error'
        or bool(error_message)
    )
    success = result.returncode == 0 and not is_error

    if success:
        return AgentResult(
            success=True,
            output=output_text,
            cost_usd=cost_usd,
            cost_basis=cost_basis,
            duration_ms=result.duration_ms,
            turns=turns,
            session_id=session_id,
            subtype='success',
            stderr=result.stderr,
            timed_out=result.timed_out,
            input_tokens=total_input_tokens,
            output_tokens=total_output_tokens,
        )

    return AgentResult(
        success=False,
        output=error_message or output_text or 'pi agent reported an error',
        cost_usd=cost_usd,
        cost_basis=cost_basis,
        duration_ms=result.duration_ms,
        turns=turns,
        session_id=session_id,
        subtype='error',
        stderr=result.stderr,
        timed_out=result.timed_out,
        input_tokens=total_input_tokens,
        output_tokens=total_output_tokens,
    )


def _warn_if_argv_near_arg_max(cmd: list[str]) -> None:
    """Log a warning when *cmd*'s total size approaches the OS exec() argv
    ceiling (``ARG_MAX``).

    ``_invoke_pi`` writes the (usually larger) system prompt to a file and
    passes ``--system-prompt @<path>`` precisely to keep it off argv — see
    there — but the spike template carries the user *prompt* as a plain
    positional argv element, and the spike doc does not document a
    stdin/file form for it. A sufficiently large prompt can still overflow
    ``ARG_MAX`` and fail ``exec()`` with ``E2BIG``, a failure mode invisible
    in unit tests (which use tiny fixture strings). This does not prevent
    that failure; it makes an approaching ceiling observable via a log line
    instead of a bare, cryptic subprocess-exec error.
    """
    try:
        arg_max = os.sysconf('SC_ARG_MAX')
    except (ValueError, OSError, AttributeError):
        arg_max = 2 * 1024 * 1024  # conservative fallback (Linux default is 2MB)
    # +1 per argument approximates the NUL terminator each C-string argv
    # entry carries — a rough but serviceable proxy for the real exec() cost.
    total_bytes = sum(len(arg.encode('utf-8')) + 1 for arg in cmd)
    # ARG_MAX is shared between argv and envp on Linux, so budget only a
    # quarter of it to argv as a conservative safety margin.
    threshold = arg_max // 4
    if total_bytes > threshold:
        logger.warning(
            'pi backend: argv is %d bytes, approaching the OS ARG_MAX (%d '
            'bytes) — a large prompt risks exec() failing with E2BIG',
            total_bytes, arg_max,
        )


async def _invoke_pi(
    prompt: str,
    system_prompt: str,
    cwd: Path,
    model: str,
    max_budget_usd: float,
    allowed_tools: list[str] | None,
    disallowed_tools: list[str] | None,
    mcp_config: dict | None,
    sandbox_modules: list[str] | None,
    effort: str | None,
    sandbox_extras: list[str] | None = None,
    oauth_token: str | None = None,
    resume_session_id: str | None = None,
    session_id: str | None = None,
    timeout_seconds: float | None = None,
    env_overrides: dict[str, str] | None = None,
    prices: dict[str, Any] | None = None,
    *,
    runner: CliRunner,
    canon_root: str = '',
) -> AgentResult:
    """Invoke the pi coding agent CLI (@earendil-works/pi-coding-agent).

    Mirrors _invoke_codex's shape; every divergence is wired STRICTLY from
    the T2 empirical spike (plans/pi-spike-findings.md) — see that doc and
    the _parse_pi_output/_pi_tool_name docstrings above for the observed
    evidence behind each choice.
    """
    temp_files: list[Path] = []
    mcp_backup: tuple[Path, Path] | None = None
    try:
        # --session-dir: a git-excluded per-task dir (.gitignore already
        # excludes .task/ wholesale) as the durable JSONL liveness/telemetry
        # surface (spike Q5). pi writes no instruction file into the
        # worktree at all, so the codex AGENTS.md-in-diff hazard (T3)
        # simply does not apply here.
        session_dir = cwd / '.task' / 'pi-sessions'
        session_dir.mkdir(parents=True, exist_ok=True)

        # Large system prompts (architect/deep-reviewer roles especially),
        # combined with a large user prompt, risk exceeding the OS ARG_MAX
        # and failing exec() with E2BIG if embedded directly on argv — a
        # failure invisible in unit tests, which use tiny fixture strings.
        # pi's `--system-prompt` accepts `<text-or-@file>` (spike template,
        # plans/pi-spike-findings.md:201), so write it to a file under the
        # same git-excluded --session-dir used above and pass `@<path>`
        # instead of the raw text — this keeps the (usually larger) system
        # prompt off argv entirely. See _warn_if_argv_near_arg_max below for
        # the remaining (spike-undocumented) user-prompt argv risk.
        system_prompt_path = session_dir / 'system-prompt.txt'
        _write_temp_instruction_file(system_prompt_path, system_prompt)
        temp_files.append(system_prompt_path)

        cmd = [
            'pi', '--model', model, '--mode', 'json', '-p',
            '--session-dir', str(session_dir),
            '--system-prompt', f'@{system_prompt_path}',
            # Don't auto-discover the repo's AGENTS.md/CLAUDE.md — the
            # system prompt above is the sole instruction source, mirroring
            # how codex/gemini are driven (no double-instruction surface).
            '--no-context-files',
        ]

        if resume_session_id:
            cmd.extend(['--session', resume_session_id])
        elif session_id:
            cmd.extend(['--session-id', session_id])

        thinking_level = _pi_thinking(effort)
        if thinking_level:
            cmd.extend(['--thinking', thinking_level])

        allowed_specs = allowed_tools or []
        tool_names = [_pi_tool_name(t) for t in allowed_specs]
        dropped_specs = [spec for spec, name in zip(allowed_specs, tool_names, strict=True) if not name]
        tools_csv = ','.join(name for name in tool_names if name)
        if tools_csv:
            cmd.extend(['--tools', tools_csv])

        disallowed_specs = disallowed_tools or []
        exclude_names = [_pi_tool_name(t) for t in disallowed_specs]
        dropped_specs += [spec for spec, name in zip(disallowed_specs, exclude_names, strict=True) if not name]
        exclude_csv = ','.join(name for name in exclude_names if name)
        if exclude_csv:
            cmd.extend(['--exclude-tools', exclude_csv])

        if dropped_specs:
            # spike Q3: a wildcard mcp__server__* spec isn't expressible as
            # a single pi direct-tool name — drop it from
            # --tools/--exclude-tools but never silently: log exactly which
            # spec(s) were lost (no silent cap, matches the repo's
            # no-silent-truncation ethos).
            logger.warning(
                f'pi backend: dropped tool spec(s) not expressible as a pi '
                f'direct-tool name (wildcards are unmappable): {", ".join(dropped_specs)}'
            )

        if mcp_config:
            # pi (per the spike) reads MCP servers from .mcp.json in its
            # cwd — no non-cwd config-path flag was observed in the spike
            # (see _write_pi_mcp_config). Back up any pre-existing
            # .mcp.json (e.g. the repo's own committed one) and restore it
            # in `finally` so this run's config never clobbers or leaks
            # into the worktree.
            mcp_json_path = cwd / '.mcp.json'
            if mcp_json_path.exists():
                backup_path = cwd / '.mcp.json.pi-invoke-backup'
                mcp_json_path.replace(backup_path)
                mcp_backup = (mcp_json_path, backup_path)
            else:
                temp_files.append(mcp_json_path)
            _write_pi_mcp_config(mcp_json_path, mcp_config)
            _warn_if_pi_mcp_cache_unwarmed(mcp_config.get('mcpServers', {}).keys())

        cmd.append(prompt)

        env = agent_subprocess_env(os.environ, credentials=PI_CREDENTIAL_VARS)
        if oauth_token:
            # An inherited ANTHROPIC_API_KEY would shadow the OAuth token pi
            # is asked to use (mirrors _invoke_claude_with_sandbox's
            # credential precedence). Without oauth_token it stays, as pi's
            # non-OAuth Anthropic auth path.
            env.pop('ANTHROPIC_API_KEY', None)
            env['ANTHROPIC_OAUTH_TOKEN'] = oauth_token
        if env_overrides:
            env.update(env_overrides)

        cmd, env = _sandbox_spawn(cmd, env, cwd, sandbox_modules, sandbox_extras, canon_root=canon_root)
        _warn_if_argv_near_arg_max(cmd)

        result = await runner(
            cmd, cwd, env, backend='pi', model=model, timeout_seconds=timeout_seconds,
            transcript=None,
        )
        return _parse_pi_output(result, model, prices)

    finally:
        if mcp_backup is not None:
            target, backup = mcp_backup
            target.unlink(missing_ok=True)
            backup.replace(target)
        for f in temp_files:
            f.unlink(missing_ok=True)


def _write_pi_mcp_config(config_path: Path, mcp_config: dict | None) -> None:
    """Write pi's MCP server config in .mcp.json shape, injecting
    ``"directTools": true`` on every server (spike Q3 — required so each
    MCP tool is individually allowlistable via --tools/--exclude-tools;
    without it, pi-mcp-adapter exposes only the proxy `mcp` tool). A
    None/empty *mcp_config* writes an empty-servers config rather than
    raising.

    ⚠ CRITICAL GOTCHA (spike Q3, not handled by this function): direct-tools
    registration also needs a pre-built metadata cache
    (``~/.pi/agent/mcp-cache.json``). Until that cache is populated for a
    given server, pi-mcp-adapter exposes only the proxy `mcp` tool and the
    ``directTools``-generated ``--tools``/``--exclude-tools`` names for that
    server don't resolve — the call silently falls back to proxy (or fails
    the allowlist) even though this file is correctly shaped. The cache is
    populated by one real adapter *connection* (e.g. a proxy
    ``mcp({search})`` call, or the adapter connecting on first use) —
    running `pi-mcp-adapter init` alone does not reliably warm it for a
    project-local server. Callers relying on a fresh server's direct-tool
    names should ensure the cache has been warmed at least once first.
    """
    servers = (mcp_config or {}).get('mcpServers', {})
    out_servers = {name: {**cfg, 'directTools': True} for name, cfg in servers.items()}
    config_path.write_text(json.dumps({'mcpServers': out_servers}, indent=2))


def _pi_mcp_cache_path() -> Path:
    """Location of pi-mcp-adapter's direct-tools metadata cache (spike Q3
    CRITICAL GOTCHA — see ``_write_pi_mcp_config``'s docstring). Factored
    out to a function so tests can patch it to a tmp_path instead of
    touching the real ``~/.pi`` directory.
    """
    return Path.home() / '.pi' / 'agent' / 'mcp-cache.json'


def _warn_if_pi_mcp_cache_unwarmed(server_names: Iterable[str]) -> None:
    """Emit a warning when direct-tool MCP names are requested for servers
    but pi-mcp-adapter's metadata cache hasn't been warmed yet (spike Q3
    CRITICAL GOTCHA): until a real connection populates
    ``~/.pi/agent/mcp-cache.json``, direct-tools names silently fall back
    to the proxy `mcp` tool (or fail the --tools allowlist) even though
    the on-disk config _write_pi_mcp_config produced is correctly shaped.

    The cache's per-server internal schema isn't documented by the spike,
    so this checks only for the cache file's *existence* — a coarser but
    spike-grounded signal — rather than guessing its shape; a missing file
    means no server's direct-tool names can have resolved yet, so the
    silent proxy-tool fallback stays observable instead of surfacing later
    as mysterious 'tool not available' behavior.
    """
    names = sorted(set(server_names))
    if not names:
        return
    cache_path = _pi_mcp_cache_path()
    if not cache_path.exists():
        logger.warning(
            'pi backend: MCP direct-tools cache not found at %s — direct-tool '
            'names for server(s) %s may not resolve yet (pi-mcp-adapter falls '
            'back to the proxy `mcp` tool until warmed by one real connection; '
            'see _write_pi_mcp_config)',
            cache_path, ', '.join(names),
        )


# ---------------------------------------------------------------------------
# ZCode backend — its translation layer is orchestrator.agents.zcode_backend
# ---------------------------------------------------------------------------

async def _invoke_zcode(
    prompt: str,
    system_prompt: str,
    cwd: Path,
    model: str,
    max_turns: int,
    max_budget_usd: float,
    allowed_tools: list[str] | None,
    disallowed_tools: list[str] | None,
    mcp_config: dict | None,
    sandbox_modules: list[str] | None,
    sandbox_extras: list[str] | None,
    effort: str | None,
    timeout_seconds: float | None,
    env_overrides: dict[str, str] | None,
    prices: dict[str, Any] | None,
    *,
    runner: CliRunner,
    canon_root: str = '',
) -> AgentResult:
    """Invoke the ZCode CLI in a private run home; the wall clock is its only bound."""
    endpoint = ZCodeEndpoint.from_env_overrides(env_overrides)
    if timeout_seconds is None:
        raise ValueError(
            'the zcode backend needs timeout_seconds: ZCode has no turn or cost bound, so the '
            'wall-clock watchdog is its only ceiling (plans/zcode-harness-probe-2026-11.md)',
        )
    logger.debug(
        'zcode backend: max_turns=%r max_budget_usd=%r effort=%r allowed_tools=%r are not '
        'enforced or expressible by zcode; only the wall clock (timeout_seconds=%r) bounds it',
        max_turns, max_budget_usd, effort, allowed_tools, timeout_seconds,
    )
    base_env = {**os.environ, **(env_overrides or {})}
    operator_home = require_operator_home(base_env, backend='zcode')
    with zcode_run_home(
        system_prompt=system_prompt, model=model, endpoint=endpoint, mcp_config=mcp_config,
        operator_home=operator_home, worktree=cwd,
    ) as home:
        extras = [*(sandbox_extras or []), str(home.root)]
        return await run_zcode_with_mcp(
            home, zcode_argv(prompt, home, disallowed_tools), zcode_spawn_env(base_env, home),
            mcp_config=mcp_config,
            wrap=lambda argv, env: _sandbox_spawn(
                argv, env, cwd, sandbox_modules, extras, canon_root=canon_root,
            ),
            run=lambda cmd, env, timeout: runner(
                cmd, cwd, env, backend='zcode', model=model, timeout_seconds=timeout,
                transcript=None,
            ),
            cost_of=lambda uncached, output, cached: _estimate_cost(
                model, uncached + cached, output, prices, cached_input_tokens=cached,
            ),
            timeout_seconds=timeout_seconds,
        )


# ---------------------------------------------------------------------------
# MiMo Code backend — its translation layer is orchestrator.agents.mimo_backend
# ---------------------------------------------------------------------------

async def _invoke_mimo(
    prompt: str,
    system_prompt: str,
    cwd: Path,
    model: str,
    max_turns: int,
    max_budget_usd: float,
    allowed_tools: list[str] | None,
    disallowed_tools: list[str] | None,
    mcp_config: dict | None,
    sandbox_modules: list[str] | None,
    sandbox_extras: list[str] | None,
    effort: str | None,
    timeout_seconds: float | None,
    env_overrides: dict[str, str] | None,
    prices: dict[str, Any] | None,
    *,
    runner: CliRunner,
    canon_root: str = '',
) -> AgentResult:
    """Run one ``mimo run`` in a private MIMOCODE_HOME, then read its usage from that home's session store."""
    endpoint = MimoEndpoint.from_env_overrides(env_overrides)
    if timeout_seconds is None:
        raise ValueError(
            "the mimo backend needs timeout_seconds: its step cap relies on the endpoint "
            "honouring tool_choice 'none' and it retries 429/404 without limit, so the "
            'wall-clock watchdog is its only hard ceiling (plans/mimo-code-harness-probe-2026-11.md)',
        )
    logger.debug(
        'mimo backend: max_budget_usd=%r allowed_tools=%r are not enforced by mimo',
        max_budget_usd, allowed_tools,
    )
    base_env = {**os.environ, **(env_overrides or {})}
    operator_home = require_operator_home(base_env, backend='mimo')
    document = mimo_config_document(
        model=model, endpoint=endpoint, mcp_config=mcp_config,
        permission=mimo_permission_rules(disallowed_tools), max_turns=max_turns,
    )
    with mimo_run_home(
        system_prompt=system_prompt, config_document=document, operator_home=operator_home,
    ) as home:
        env = mimo_spawn_env(base_env, home)
        extras = [*(sandbox_extras or []), str(home.root)]

        async def spawn(argv: list[str], timeout: float, stdin: bytes = b'') -> SubprocessResult:
            cmd, wrapped_env = _sandbox_spawn(argv, env, cwd, sandbox_modules, extras, canon_root=canon_root)
            return await runner(
                cmd, cwd, wrapped_env, backend='mimo', model=model, timeout_seconds=timeout,
                stdin_data=stdin, transcript=None,
            )

        run = await spawn(mimo_run_argv(model, cwd, effort), timeout_seconds, prompt.encode())
        exports = await read_mimo_sessions(spawn)
    return parse_mimo_sessions(
        exports, run, max_turns=max_turns,
        cost_of=lambda uncached, output, cached: _estimate_cost(
            model, uncached + cached, output, prices, cached_input_tokens=cached,
        ),
    )


# ---------------------------------------------------------------------------
# Gemini backend — Google's Antigravity CLI (agy); its translation layer is
# orchestrator.agents.agy_backend
# ---------------------------------------------------------------------------

async def _invoke_agy(
    prompt: str,
    system_prompt: str,
    cwd: Path,
    model: str,
    max_turns: int,
    max_budget_usd: float,
    allowed_tools: list[str] | None,
    disallowed_tools: list[str] | None,
    mcp_config: dict | None,
    sandbox_modules: list[str] | None,
    sandbox_extras: list[str] | None,
    effort: str | None,
    timeout_seconds: float | None,
    prices: dict[str, Any] | None,
    *,
    runner: CliRunner,
    canon_root: str = '',
) -> AgentResult:
    """Run one agy turn in a private run home on the Antigravity plan sign-in; after a failure, read the plan's quota in that home."""
    if timeout_seconds is None:
        raise ValueError(
            'the gemini backend needs timeout_seconds: agy has no turn or cost bound, so its '
            '--print-timeout and the wall-clock watchdog behind it are its only ceiling '
            '(plans/antigravity-harness-probe-2026-12.md)',
        )
    logger.debug(
        'gemini backend: max_turns=%r max_budget_usd=%r allowed_tools=%r disallowed_tools=%r '
        'are not enforced by agy; only the wall clock (timeout_seconds=%r) bounds it',
        max_turns, max_budget_usd, allowed_tools, disallowed_tools, timeout_seconds,
    )
    base_env = dict(os.environ)
    operator_home = require_operator_home(base_env, backend='gemini')
    refuse_workspace_mcp(cwd)

    def cost_of(uncached: int, output: int, cached: int) -> float:
        return _estimate_cost(model, uncached + cached, output, prices, cached_input_tokens=cached)

    with agy_run_home(
        system_prompt=system_prompt, mcp_config=mcp_config,
        signin=agy_signin(base_env), operator_home=operator_home,
    ) as home:
        env = agy_spawn_env(base_env, home)
        extras = [*(sandbox_extras or []), str(home.root)]

        async def spawn(argv: list[str], timeout: float, stdin: bytes) -> SubprocessResult:
            cmd, wrapped_env = _sandbox_spawn(argv, env, cwd, sandbox_modules, extras, canon_root=canon_root)
            return await runner(
                cmd, cwd, wrapped_env, backend='gemini', model=model, timeout_seconds=timeout,
                stdin_data=stdin, transcript=None,
            )

        run = read_agy_run(await spawn(
            agy_argv(model, effort, timeout_seconds), timeout_seconds + AGY_SHUTDOWN_GRACE_SECS,
            agy_stdin(prompt).encode(),
        ))
        if not run.needs_quota_read:
            return agy_agent_result(run, cost_of=cost_of, quota=None)
        usage = await spawn(agy_usage_argv(), USAGE_READ_TIMEOUT_SECS, b'')
    quota = parse_agy_usage(usage.stdout) if usage.returncode == 0 else None
    if quota is None:
        logger.warning(
            'gemini backend: the quota read after a failed agy run is unusable (rc=%d), so a '
            'plan-quota refusal is told only by its text: %.200r',
            usage.returncode, usage.stdout or usage.stderr,
        )
    return agy_agent_result(run, cost_of=cost_of, quota=quota)


def _write_temp_instruction_file(path: Path, content: str) -> None:
    """Write a temporary instruction file (AGENTS.md, GEMINI.md, etc.)."""
    path.write_text(content)
