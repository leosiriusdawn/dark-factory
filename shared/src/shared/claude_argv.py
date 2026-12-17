"""Assemble a Claude CLI spawn's argv and the env it carries: the binary, the flags, the spawn-identity vars and the blank-prompt guard."""

from __future__ import annotations

import json
import logging
import os
import shutil
from pathlib import Path
from typing import Any, Final

from shared.claude_executable import ClaudeLaunchSurface, claude_executable, override_var
from shared.spawn_temp_files import MCP_CONFIG_TEMP_NAME, SYSPROMPT_TEMP_NAME
from shared.sysprompt_digest import SYSPROMPT_ENCODING

logger = logging.getLogger(__name__)

__all__ = [
    'INVOCATION_COST_FLOOR_USD',
    'InvocationBudgetBelowFloor',
    'apply_spawn_env',
    'build_claude_argv',
    'claude_binary_spec',
    'no_mcp_servers_config',
    'require_budget_at_floor',
    'require_non_blank_prompt',
    'resolve_claude_binary',
]


def claude_binary_spec() -> str:
    """Return the fleet's Claude CLI binary spec: the ``CLAUDE_BINARY`` override, else ``'claude'``.

    The fleet surface of ``shared/src/shared/claude_executable.py::claude_executable``
    over ``os.environ``; an empty ``CLAUDE_BINARY`` counts as unset there, so
    ``CLAUDE_BINARY=`` in a systemd unit or a shell profile degrades to the
    default instead of producing an unspawnable argv[0].

    The spec may be a bare name (resolved against PATH) or an absolute path.
    Setting it to an absolute path is the remediation for the 2026-08-13→08-18
    incident, in which the bare name ``claude`` failed to resolve off an
    unpinned inherited systemd PATH and silently degraded every curator
    decision for 80+ hours.

    Never raises.
    """
    return claude_executable(ClaudeLaunchSurface.FLEET, os.environ)


def resolve_claude_binary() -> str | None:
    """Resolve :func:`claude_binary_spec` to an absolute path, or ``None``.

    ``None`` means the spec names nothing executable on the current PATH —
    precisely the 2026-08-13→08-18 condition, where a bare ``claude`` resolved
    off an unpinned inherited systemd PATH. Returning the resolution instead of
    deferring it to ``exec`` is what lets callers report the failure by name
    (see ``build_claude_argv``'s warning and
    ``TaskCurator.startup_self_check``) rather than surfacing a bare
    ``FileNotFoundError`` from deep inside a spawn.

    Never raises: several callers only assemble an argv and never spawn, so a
    raising resolver would break them on any host without the CLI installed.
    """
    return shutil.which(claude_binary_spec())


# ─────────────────────────────────────────────────────────────────────────────
# Pure-classifier tool scoping: ``'*'`` + ``--json-schema`` → ``--tools ''``
# ─────────────────────────────────────────────────────────────────────────────
# ``--json-schema`` output rides on a synthetic ``StructuredOutput`` tool, which
# a ``'*'`` deny would also block (CLI 2.1.168).  So when a caller passes
# ``disallowed_tools=['*']`` WITH an ``output_schema``, ``build_claude_argv``
# drops the ``'*'`` and emits ``--tools ''`` instead.  That is the CLI's
# registry filter: it leaves only ``StructuredOutput`` in the registry
# (measured on CLI 2.1.283 from the ``system/init`` inventory).  Without a
# schema, the bare ``'*'`` deny already empties the registry and is kept as-is.
#
# Do not replace this with an enumerated deny list.  The live registry is
# account-dependent and churns, so a list cannot be complete, and ToolSearch
# will load and run any deferred tool the list misses (it ran CronList under
# the old one).
#
# SCOPE: ``--tools`` does NOT filter MCP tools.  An account-scoped claude.ai
# connector stayed reachable even at an empty neutral cwd.  A wildcard-deny
# caller must ALSO pass ``mcp_config=no_mcp_servers_config()`` with
# ``strict_mcp_config=True``.
#
# Two checks guard this.  The live inventory test is
# shared/tests/test_wildcard_deny_live_inventory.py (``-m integration``).  If a
# CLI change ever denies the schema tool itself, ``parse_claude_output``
# reports ``schema_tool_denied``.
#
# StructuredOutput survives a non-empty ``--tools`` list too, which is what a
# caller's ``available_tools`` emits (measured CLI 2.1.287, task 4344).  The
# tool's wire name is ``shared.transcript.SCHEMA_OUTPUT_TOOL``.


def no_mcp_servers_config() -> dict[str, Any]:
    """Build a FRESH scoping ``mcp_config`` carrying ZERO MCP servers.

    For callers that pass ``disallowed_tools=['*']`` and must keep MCP tools
    unreachable even when an ``output_schema`` turns the wildcard into
    ``--tools ''`` (which does not filter MCP; see above).  Paired with
    ``strict_mcp_config=True`` this emits ``--mcp-config <file>
    --strict-mcp-config``, scoping the invocation to the file's server set —
    i.e. nothing — instead of ambient-merging the ``.mcp.json`` at the
    caller's ``cwd``.

    MUST STAY TRUTHY.  ``--strict-mcp-config`` is emitted only inside the
    ``if mcp_config:`` block of ``build_claude_argv``, so "simplifying" the
    return value to a bare ``{}`` would skip both flags and silently reinstate
    ambient MCP access while still reading as correct at every call site.

    A FACTORY, deliberately, not a module-level constant: a shared dict hands
    every caller the same mutable object, so a single in-place
    ``cfg['mcpServers']['some-server'] = ...`` would silently widen MCP access
    for every other consumer — under ``bypassPermissions`` — with nothing but a
    comment forbidding it and no test able to catch it.  Each call returns a
    fresh, unaliased dict, so no caller can reach shared state.
    """
    return {'mcpServers': {}}


def require_non_blank_prompt(
    prompt: str | None, *, context: str, detail: str = ''
) -> None:
    """Raise ``ValueError`` when *prompt* is None, empty, or whitespace-only.

    The other half of the esc-3118-1 fix: make the "prompt never reached the
    CLI" failure impossible to cause from OUR side.

    The claude backend is 100% stdin-dependent.  ``build_claude_argv`` emits
    ``cmd = [<resolved claude binary>, '--print', '--output-format', 'json']`` and NEVER
    appends a positional prompt or a ``-`` stdin marker (unlike the codex
    backend in ``orchestrator/agents/invoke.py``, which passes its own input
    argument).  The prompt is delivered solely on stdin — ``stdin_data =
    prompt.encode()``, pre-materialized into an unlinked temp file and handed
    to the child as an already-open fd (task 3147; see
    ``shared/src/shared/cli_invoke.py::_materialize_stdin``)
    — and a blank one is delivered just as happily as a real one.  The CLI
    then exits on argument validation with an opaque
    "Input must be provided either through stdin or as a prompt argument"
    error, zero-cost and zero-turn, with no indication that WE sent nothing.

    That argv shape is why this guard is load-bearing and why the delivery
    mechanism may never move to argv: with no positional prompt and no ``-``
    marker, the CLI cannot distinguish "empty input" from "no input", so both
    a blank prompt and (before 3147) an undelivered one produced the identical
    opaque error.  Pinned by ``test_argv_never_carries_the_user_prompt``.

    Called at every boundary that can originate an invocation, so the failure
    surfaces at the caller that built the blank prompt — with *context* naming
    it — instead of as an unattributable CLI error many layers away.

    THE SINGLE raise site for "blank prompt" across both claude spawn paths
    (``shared/src/shared/cli_invoke.py`` and
    ``orchestrator/src/orchestrator/agents/invoke.py::_invoke_claude_with_sandbox``),
    deliberately: a caller that wants to defensively handle "I built a blank
    prompt" catches ONE exception type, and it does not vary with an
    unrelated flag.  The resume branch of
    ``shared/src/shared/cli_invoke.py::invoke_with_cap_retry`` — which
    previously raised its own hand-rolled ``TypeError`` for the same caller
    bug — delegates here and
    passes its resume-specific rationale as *detail* rather than forking the
    type.  *detail*, when given, is appended to the standard message.

    None is accepted and rejected loudly (not an ``AttributeError``): an
    explicitly-passed ``prompt=None`` is precisely the shape this guard exists
    to catch.
    """
    if prompt is None or not prompt.strip():
        message = (
            f'{context}: prompt must be a non-empty, non-whitespace string. '
            f'The claude CLI receives the prompt ONLY via stdin (the argv carries '
            f'no positional prompt), so a blank prompt is piped silently and the '
            f'CLI rejects the invocation before any model turn with an opaque '
            f'argument error (esc-3118-1). Got {prompt!r}.'
        )
        if detail:
            message = f'{message}  {detail}'
        raise ValueError(message)


#: The lowest ``max_budget_usd`` any Claude CLI invocation may carry.  Basis:
#: plans/review-all-s20-cli-invocation-and-usage-gate-prd.md, D14.  The
#: usage-gate probe builds its own argv and is exempt by construction.
INVOCATION_COST_FLOOR_USD: Final[float] = 0.25


class InvocationBudgetBelowFloor(ValueError):
    """A Claude CLI invocation was given a budget below ``INVOCATION_COST_FLOOR_USD``.

    ``model`` is the one model the refused budget was for, or ``None`` when
    the check covered no single model.
    """

    def __init__(
        self,
        budget_usd: float,
        model: str | None = None,
        floor_usd: float = INVOCATION_COST_FLOOR_USD,
    ) -> None:
        self.floor_usd = floor_usd
        self.budget_usd = budget_usd
        self.model = model
        for_model = '' if model is None else f' for model {model!r}'
        super().__init__(
            f'max_budget_usd={budget_usd}{for_model} is below the invocation cost '
            f'floor of {floor_usd} USD (INVOCATION_COST_FLOOR_USD): the claude CLI would end '
            f'such a call with error_max_budget_usd before it did useful work'
        )


def require_budget_at_floor(budget_usd: float, *, model: str | None = None) -> None:
    """Raise ``InvocationBudgetBelowFloor`` unless *budget_usd* is at least the floor.

    The floor invariant's one definition: every enforcement point calls this
    rather than comparing against the constant.  NaN is refused too.

    The floor does not depend on the model.  Pass *model* only when the budget
    is for exactly one model's invocation, so that the refusal can name it.
    Leave it ``None`` when the budget funds no single model, for example a CLI
    option, a multi-model probe or a remaining lifetime budget.
    """
    if not (budget_usd >= INVOCATION_COST_FLOOR_USD):
        raise InvocationBudgetBelowFloor(budget_usd, model)


def build_claude_argv(
    *,
    model: str,
    max_budget_usd: float,
    system_prompt: str,
    max_turns: int,
    permission_mode: str,
    allowed_tools: list[str] | None,
    disallowed_tools: list[str] | None,
    mcp_config: dict | None,
    output_schema: dict | None,
    effort: str | None,
    resume_session_id: str | None,
    session_id: str | None,
    strict_mcp_config: bool = False,
    available_tools: list[str] | None = None,
    setting_sources: list[str] | None = None,
) -> tuple[list[str], list[str]]:
    """Assemble the Claude CLI argv — the single source of truth shared by the
    non-sandbox (``shared/src/shared/cli_invoke.py::_invoke_claude``) and
    sandbox
    (``orchestrator/src/orchestrator/agents/invoke.py::_invoke_claude_with_sandbox``)
    invocation paths (task 2465 dedup).

    Builds the argv up to (but NOT including) any sandbox wrap, creating the
    on-disk system-prompt / mcp-config temp files it references along the way.

    ``strict_mcp_config`` (default ``False``): when ``True`` AND an
    ``mcp_config`` is supplied, ``--strict-mcp-config`` is appended right after
    the ``--mcp-config <path>`` pair. This scopes the invocation to ONLY the
    servers in the ``--mcp-config`` file, ignoring the ambient project
    ``.mcp.json`` merge — the recon-watch isolation pattern. It is the
    supervised auto-watcher rotation's guard against its capped ``escalation``
    connection (identical server name + URL as the interactive header-less
    block) bleeding into a concurrent interactive session under the non-strict
    ambient merge (task 2796, THREAD 2). The flag is emitted ONLY inside the
    ``if mcp_config:`` block, so ``strict_mcp_config=True`` with no
    ``mcp_config`` is a no-op (``--strict-mcp-config`` is meaningless with no
    ``--mcp-config``). The default ``False`` keeps every existing caller's argv
    byte-identical.

    ``available_tools`` (default ``None``, which emits nothing): the CLI's
    built-in tool REGISTRY filter, emitted as ``--tools <a,b,c>`` (``[]`` gives
    ``--tools ''``).  It decides which built-in tools exist, a different axis
    from ``allowed_tools`` (permission allow rules) and ``disallowed_tools``
    (deny rules).  Entries must be bare tool names; a permission-rule spec such
    as ``'Bash(git log:*)'`` belongs in ``allowed_tools``.  It cannot be
    combined with a ``'*'`` deny, which also sets the registry and would win.
    Like ``--tools ''``, it does NOT filter MCP, so a caller must also pass
    ``mcp_config=no_mcp_servers_config()`` with ``strict_mcp_config=True``.
    Both refusals raise ``ValueError`` before any temp file exists.

    ``setting_sources`` (default ``None``, which emits nothing and leaves the
    CLI reading every settings file): the settings files the CLI reads, emitted
    as ``--setting-sources <a,b>`` from ``'user'``, ``'project'`` and
    ``'local'``.  ``[]`` gives ``--setting-sources ''``, which reads none of
    them, so no ambient permission allow rule reaches the call.  Managed
    (policy) settings are not a source and still apply.  An unknown entry
    raises ``ValueError`` before any temp file exists.

    Returns ``(cmd, temp_files)``: ``cmd`` is the assembled argv list;
    ``temp_files`` lists the temp file paths created.  It is never empty — the
    sysprompt path is always present, on the resume path too (task 3983) —
    plus the mcp-config path when an ``mcp_config`` is supplied.  The caller
    owns cleanup of a successful return, typically via
    ``finally: for p in temp_files: Path(p).unlink(missing_ok=True)``.
    Files a killed caller never unlinked are reclaimed by
    ``shared/src/shared/spawn_temp_files.py::sweep_orphaned_spawn_temp_files``.

    On exception (e.g. a non-serializable ``mcp_config``), any temp files
    already created during this call are unlinked before the exception
    propagates — callers never need to clean up after a raised call.

    A ``max_budget_usd`` below ``INVOCATION_COST_FLOOR_USD`` raises
    ``InvocationBudgetBelowFloor`` before anything is built.
    """
    require_budget_at_floor(max_budget_usd, model=model)
    _check_available_tools(available_tools, disallowed_tools)
    _check_setting_sources(setting_sources)
    # argv[0] is RESOLVED here rather than left for the kernel to look up
    # against whatever PATH the spawning process inherited. This one site
    # covers BOTH spawn paths — the non-sandbox invocation in
    # shared/src/shared/cli_invoke.py::_invoke_claude, and the orchestrator's
    # sandboxed one, which reaches this same helper via
    # orchestrator/src/orchestrator/agents/invoke.py::_invoke_claude_with_sandbox.
    #
    # Fail-open: an unresolvable spec falls back to itself, so a caller that
    # only assembles an argv (several test suites, the startup probe) keeps
    # working on a host with no CLI installed. The WARNING is the diagnostic
    # that was missing on 2026-08-13→08-18, when a bare `claude` failed to
    # resolve off an unpinned systemd PATH and the curator degraded silently
    # for 80+ hours.
    _spec = claude_binary_spec()
    _resolved = resolve_claude_binary()
    if _resolved is None:
        logger.warning(
            'claude binary %r does not resolve on PATH — spawning it will fail. '
            'Set %s to an absolute path, or pin Environment=PATH= in the unit. '
            'PATH=%s',
            _spec, override_var(ClaudeLaunchSurface.FLEET), os.environ.get('PATH'),
        )
    cmd = [_resolved or _spec, '--print', '--output-format', 'json']

    cmd.extend(['--model', model])
    cmd.extend(['--max-budget-usd', str(max_budget_usd)])

    temp_files: list[str] = []

    # Everything below may create on-disk temp files before raising (e.g. a
    # non-serializable mcp_config blowing up json.dump after the sysprompt
    # file already exists). Track each temp file in `temp_files` the instant
    # it's created — before writing to it — so any exception can be traced
    # back to a clean unlink of everything created so far, leaving no
    # orphaned temp files for the caller to worry about.
    try:
        # Write system prompt to temp file to avoid ARG_MAX on large payloads.
        #
        # UNCONDITIONAL — including on resume (task 3983).  This used to live in
        # the `else` below, on the belief that --system-prompt-file and --resume
        # were incompatible.  They are NOT: probed on CLI 2.1.226, the pair is
        # accepted and fails only on a nonexistent session id, i.e. past argument
        # validation.  CLI CHANGELOG 2.0.64 — "Fixed --system-prompt being ignored
        # when using --continue or --resume flags" — makes re-passing the intended
        # usage.  The system prompt is a process-invocation parameter that is never
        # persisted with the session, so omitting it on resume dropped the role
        # charter entirely and the agent silently ran under the stock Claude Code
        # prompt.
        #
        # REPLACE, not append: roles are RESTRICTIVE charters, and
        # --append-system-prompt-file would layer them over the stock
        # general-purpose identity that produced the role-disowning behaviour in
        # the first place.  Replace also keeps fresh and resumed argv
        # byte-identical.  Re-passing is a prompt-cache HIT; omitting it was a
        # total cache MISS — this is cheaper than the status quo, not costlier.
        #
        # A resumed session gets the CURRENT role prompt, not a byte-replay of the
        # original.  That is the intended semantics: no role prompt is templated
        # with per-invocation task context (that lives in the USER prompt), though
        # a few are built from live inputs that can shift between invocations —
        # recon Stage 2 branches on `project_id`, reviewer/curator prompts are
        # model-keyed artifacts, Stage 1/3 introspect live FastMCP signatures, and
        # recon-verify is tool-list templated.
        fd, sysprompt_path = SYSPROMPT_TEMP_NAME.mkstemp()
        temp_files.append(sysprompt_path)
        with open(fd, 'w', encoding=SYSPROMPT_ENCODING) as f:
            f.write(system_prompt)
        cmd.extend(['--system-prompt-file', sysprompt_path])

        if resume_session_id:
            # Resume an existing session.
            cmd.extend(['--resume', resume_session_id])
        elif session_id:
            # Pre-allocate the session UUID so future --resume can find it.
            # Unlike --system-prompt-file, --session-id IS genuinely exclusive
            # with --resume, verbatim from the CLI: "--session-id can only be
            # used with --continue or --resume if --fork-session is also
            # specified."  So it stays in the branch while the system prompt
            # does not.
            cmd.extend(['--session-id', session_id])

        cmd.extend(['--permission-mode', permission_mode])
        cmd.extend(['--max-turns', str(max_turns)])
        if setting_sources is not None:
            cmd.extend(['--setting-sources', ','.join(setting_sources)])

        if effort:
            cmd.extend(['--effort', effort])

        if allowed_tools:
            cmd.extend(['--allowed-tools', *allowed_tools])
        if output_schema and disallowed_tools and '*' in disallowed_tools:
            # The '*' would also deny the schema's StructuredOutput tool; the
            # registry filter keeps only that tool.  See SCHEMA_OUTPUT_TOOL.
            cmd.extend(['--tools', ''])
            disallowed_tools = [t for t in disallowed_tools if t != '*']
        if available_tools is not None:
            cmd.extend(['--tools', ','.join(available_tools)])
        if disallowed_tools:
            cmd.extend(['--disallowed-tools', *disallowed_tools])

        if mcp_config:
            fd, mcp_config_path = MCP_CONFIG_TEMP_NAME.mkstemp()
            temp_files.append(mcp_config_path)
            with open(fd, 'w') as f:
                json.dump(mcp_config, f)
            cmd.extend(['--mcp-config', mcp_config_path])
            if strict_mcp_config:
                # Scope the invocation to ONLY the --mcp-config servers,
                # ignoring the ambient .mcp.json merge (recon-watch isolation
                # pattern). Emitted here, inside `if mcp_config:`, so it is a
                # no-op with no --mcp-config to strict-scope. See the docstring.
                cmd.append('--strict-mcp-config')

        if output_schema:
            cmd.extend(['--json-schema', json.dumps(output_schema)])
    except Exception:
        for path in temp_files:
            Path(path).unlink(missing_ok=True)
        raise

    return cmd, temp_files


def _check_available_tools(
    available_tools: list[str] | None, disallowed_tools: list[str] | None,
) -> None:
    """Refuse an ``available_tools`` registry the CLI would not honour as given."""
    if available_tools is None:
        return
    if disallowed_tools and '*' in disallowed_tools:
        raise ValueError(
            "available_tools and disallowed_tools=['*'] both set the built-in "
            "tool registry, and the '*' deny would win over the list; pass one"
        )
    for entry in available_tools:
        if not entry.isidentifier():
            raise ValueError(
                f'available_tools entry {entry!r} is not a bare tool name; '
                "permission-rule specs such as 'Bash(git log:*)' go in allowed_tools"
            )


_SETTING_SOURCES = frozenset({'user', 'project', 'local'})


def _check_setting_sources(setting_sources: list[str] | None) -> None:
    """Refuse a ``setting_sources`` entry that is not one of the CLI's file sources."""
    for entry in setting_sources or ():
        if entry not in _SETTING_SOURCES:
            raise ValueError(
                f'setting_sources entry {entry!r} is not one of {sorted(_SETTING_SOURCES)}'
            )


def apply_spawn_env(env: dict[str, str], spawn_env: dict[str, str] | None) -> None:
    """Merge spawn-identity vars into a subprocess env dict, in place.

    The single source of truth for the ``CLAUDE_SPAWN_*`` injection shared by
    the non-sandbox (``shared/src/shared/cli_invoke.py::_invoke_claude``) and
    sandbox
    (``orchestrator/src/orchestrator/agents/invoke.py::_invoke_claude_with_sandbox``) invocation
    paths (task 2512 dedup — mirrors the ``build_claude_argv`` split above).

    When *spawn_env* is set, its truthy-valued keys (``CLAUDE_SPAWN_ROLE`` /
    ``PROJECT`` / ``TASK_ID`` / ``PARENT_ID``) are merged into *env*; empty
    values are skipped so a blank never clobbers an inherited
    ``CLAUDE_SPAWN_*`` value. Any ``CLAUDE_SPAWN_SESSION_ID`` /
    ``CLAUDE_SPAWN_LAUNCHER_PID`` this process itself inherited (e.g. if the
    orchestrator was itself fleet-spawned) is then scrubbed from *env* —
    ``session_hooks.hook_session_slug`` prefers an inherited
    ``CLAUDE_SPAWN_SESSION_ID`` outright over reconstructing a slug from
    role/project/task_id, the exact branch ``Workflow._build_spawn_env``'s
    ``CLAUDE_SPAWN_PARENT_ID`` reconstruction assumes; leaving an inherited
    value in place would collapse every spawned agent onto ONE registry
    record instead of each getting its own.

    A no-op (including the scrub) when *spawn_env* is falsy, so callers can
    invoke this unconditionally after building the base env.
    """
    if not spawn_env:
        return
    env.update({k: v for k, v in spawn_env.items() if v})
    env.pop('CLAUDE_SPAWN_SESSION_ID', None)
    env.pop('CLAUDE_SPAWN_LAUNCHER_PID', None)
