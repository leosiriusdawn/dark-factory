"""The Claude CLI runner: build one claude invocation, spawn it, and supervise the child until it exits."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import shutil
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any, Protocol

from shared.agentic_turns import count_agentic_turns, describe_uncountable_record
from shared.cgroup_placement import AttemptResources, CgroupPlacement, SpawnPlacement
from shared.claude_argv import (
    apply_spawn_env,
    build_claude_argv,
    require_non_blank_prompt,
)
from shared.claude_endpoint import ClaudeEndpoint
from shared.cli_result import (
    AgentResult,
    SubprocessResult,
    parse_claude_output,
)
from shared.mcp_connect_status import FailedMcpServer, mcp_connect_report
from shared.proc_group import (
    LeaderPidfd,
    open_leader_pidfd,
    sigterm_process_group,
    snapshot_process_group,
    spawn_group_leader,
    terminate_process_group,
)
from shared.secret_env import (
    AGENT_CREDENTIAL_VAR,
    AGENT_ENDPOINT_VARS,
    ENDPOINT_BASE_URL_VAR,
    agent_subprocess_env,
    is_secret_env_name,
)
from shared.sysprompt_digest import sysprompt_sha
from shared.transcript import (
    assistant_turn_count,
    count_transcript_turns,
    detect_ended_awaiting_background,
    detect_transcript_model_id,
    note_unreadable_transcript,
    read_transcript_records,
    startup_complete_for_session,
)
from shared.vllm_bridge_route import bridge_upstream
from shared.watchdog_bounds import (
    KillRegime,
    WatchdogKill,
    render_kill_stderr,
    require_non_negative_bound,
    require_startup_extension_covers_grace,
)

# VllmBridge depends on aiohttp, which is not installed in every consumer
# environment (e.g. dashboard's venv).  Tolerate ImportError so that callers
# that never set ANTHROPIC_BASE_URL can still import shared.claude_runner.
try:
    from shared.vllm_bridge import VllmBridge as _VllmBridgeRuntime
except ImportError:  # pragma: no cover - exercised only when aiohttp absent
    _VllmBridgeRuntime = None

if TYPE_CHECKING:
    from shared.vllm_bridge import VllmBridge
else:
    # Re-expose the runtime binding under the public name so callers (and test
    # patchers) can refer to ``shared.claude_runner.VllmBridge``.  This is the
    # Optional form: ``None`` when aiohttp isn't installed.
    VllmBridge = _VllmBridgeRuntime

logger = logging.getLogger(__name__)

__all__ = [
    'ArgvWrapper',
    'CliRunner',
    'TranscriptWatch',
    'invoke_claude_agent',
    'run_cli_subprocess',
]

# Poll interval for the two-regime liveness watchdog in run_cli_subprocess.
# Each tick reads the on-disk transcript to check for assistant turns; the
# actual sleep per tick is min(_WATCHDOG_POLL_SECS, time_to_grace, time_to_ceiling)
# so grace and ceiling are never overshot by a full poll interval.
_WATCHDOG_POLL_SECS = 5.0
# Minimum poll duration — prevents the poll from degenerating to 0.0 when both
# time_to_grace and time_to_ceiling have already elapsed (would otherwise cause an
# asyncio.wait(timeout=0) tight-spin hammering count_transcript_turns).
# Task 3925 did NOT retire this floor — it changed the shape of the failure the
# floor prevents.  The transcript reads now run in the default executor
# (asyncio.to_thread), so a degenerate 0.0 poll no longer blocks the event loop
# inline; instead it floods that executor with queued whole-file transcript
# parses.  That is arguably worse: the pool is process-wide and shared by every
# concurrent agent, so one spinning watchdog starves every other role's offload
# (and the loop still burns a full core scheduling the hops).  Keep the floor.
_WATCHDOG_MIN_POLL_SECS = 0.01
# Coarse poll cadence for the WORKING-regime progress extension (task 2360).
# Once seen_turn latches AND working_idle_secs/absolute_cap_secs are both set,
# the watchdog keeps polling count_transcript_turns — but at this much coarser
# cadence than _WATCHDOG_POLL_SECS, since a healthy working session can run for
# 20-40 minutes and there is no need to hammer the transcript file every 5s.
# Still floored by _WATCHDOG_MIN_POLL_SECS and clamped by time-to-idle-kill /
# time-to-absolute-cap so a kill boundary is never overshot by a full poll.
_WATCHDOG_WORKING_POLL_SECS = 60.0
# How long the MCP watch (task 14083) stays armed with no settling record from
# this process.  While armed it reads the whole transcript every
# _WATCHDOG_POLL_SECS, and keeps the working-regime poll at that cadence too,
# so a process that never settles (no delta, no timestamps, or a CLI stuck
# retrying API errors before its first turn) would otherwise pay two whole-file
# reads every 5 s for its whole run.  The connect outcome is known within the
# CLI's MCP_TIMEOUT (30 s default) plus its write delay, so a window well past
# that buys nothing further.
_MCP_CONNECT_WATCH_SECS = 120.0
# The unreadable-transcript storm escape (task 4003) has no constant of its own:
# it fires on wall-clock, at the caller's `startup_grace_secs`, which is already
# defined as "how long before we may conclude something is wrong".  A poll-count
# threshold would mean two unrelated durations in the two regimes above (5s vs
# 60s per poll) and, in the startup regime, would fire ~15s after spawn — inside
# the MCP-init window a healthy stage routinely spends before the CLI writes its
# first record.  See `note_unreadable_transcript`.
# Saturation alarm for the off-loop transcript reads (task 3925).  A read that
# takes this long is not "a big transcript" — a 1.0-1.3 MB parse is ~10-30ms —
# it means the shared default ThreadPoolExecutor is backed up, which delays the
# watchdog's kill decisions by however long the pool made the read wait.
# Deliberately a FLAT threshold rather than "longer than the poll interval":
# the working-regime poll is 60s, so a poll-relative yardstick would mask a 5s
# read that already indicates a badly saturated executor.
_WATCHDOG_SLOW_READ_WARN_SECS = 1.0


def _agentic_turns_or_warn(
    records: list[dict], *, since: datetime, session_id: str | None
) -> int | None:
    """``count_agentic_turns`` over *records*, logging a WARNING when it is unknown.

    Every consumer drops an unknown count silently (the cap-kill turn fallback
    and turn-cap saturation both skip it), so a CLI record-format change that
    leaves every count unknown is loud only here.
    """
    agentic_turns = count_agentic_turns(records, since=since)
    if agentic_turns is None:
        logger.warning(
            f'agentic_turns unknown for session {session_id}: '
            f'{describe_uncountable_record(records)}'
        )
    return agentic_turns


ArgvWrapper = Callable[[list[str]], list[str]]


@dataclass(frozen=True)
class TranscriptWatch:
    """The claude session transcript ``run_cli_subprocess`` watches for liveness.

    Passing one selects the claude timeout handling: a SIGTERM-flush capture
    and a transcript re-read. ``None`` selects the flat kill of the process
    group that every other backend gets. So ``TranscriptWatch()``, with no
    session to read, is how a caller asks for the claude kill on its own.

    ``server_error_startup_grace_secs`` is opt-in: set above
    ``startup_grace_secs``, it replaces that as the pre-turn-1 bound once the
    transcript proves startup completed (C5); None, or a value equal to the
    grace, keeps today's behaviour.

    ``required_mcp_servers`` are the servers whose connect failure, reported
    in THIS process's transcript, ends the run (``MCP_CONNECT_FAILED``);
    empty turns the MCP watch off.
    """

    session_id: str | None = None
    config_dir: Path | None = None
    startup_grace_secs: float = 120.0
    working_idle_secs: float | None = None
    absolute_cap_secs: float | None = None
    server_error_startup_grace_secs: float | None = None
    required_mcp_servers: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        require_non_negative_bound('TranscriptWatch.startup_grace_secs', self.startup_grace_secs)
        require_non_negative_bound('TranscriptWatch.working_idle_secs', self.working_idle_secs)
        require_non_negative_bound('TranscriptWatch.absolute_cap_secs', self.absolute_cap_secs)
        require_non_negative_bound(
            'TranscriptWatch.server_error_startup_grace_secs', self.server_error_startup_grace_secs
        )
        require_startup_extension_covers_grace(
            'TranscriptWatch',
            startup_grace_secs=self.startup_grace_secs,
            server_error_startup_grace_secs=self.server_error_startup_grace_secs,
        )

    @property
    def effective_startup_extension_secs(self) -> float | None:
        """The extension a proven start gets, or None when it would not move the kill later.

        An extension equal to the grace is off, as the orchestrator's
        ``timeouts.server_error_startup_grace_secs`` documents: the kill keeps
        its time and its ``startup_grace`` name, and no predicate read is paid.
        """
        extension = self.server_error_startup_grace_secs
        return extension if extension is not None and extension > self.startup_grace_secs else None

    def startup_bound(self, *, startup_complete: bool | None) -> tuple[KillRegime, float]:
        """The pre-turn-1 kill bound in force, given the startup-completion verdict."""
        extension = self.effective_startup_extension_secs
        if startup_complete is True and extension is not None:
            return KillRegime.SERVER_ERROR_STARTUP_GRACE, extension
        return KillRegime.STARTUP_GRACE, self.startup_grace_secs


class CliRunner(Protocol):
    """The spawn seam: ``run_cli_subprocess``, or a test double with its signature."""

    async def __call__(
        self,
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
    ) -> SubprocessResult: ...


def _require_endpoint_is_sole_route(oauth_token: str | None, env_overrides: dict[str, str] | None) -> None:
    """Refuse a second route alongside an explicit endpoint: one child, one endpoint, one credential."""
    if oauth_token:
        raise ValueError('an endpoint carries its own credential; oauth_token cannot be combined with it')
    clashing = sorted(
        name for name in env_overrides or {} if name in AGENT_ENDPOINT_VARS or is_secret_env_name(name)
    )
    if clashing:
        raise ValueError(f'an endpoint cannot be combined with env_overrides setting {", ".join(clashing)}')


async def _invoke_claude(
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
    effort: str | None,
    oauth_token: str | None = None,
    timeout_seconds: float | None = None,
    resume_session_id: str | None = None,
    session_id: str | None = None,
    config_dir: Path | None = None,
    env_overrides: dict[str, str] | None = None,
    spawn_env: dict[str, str] | None = None,
    startup_grace_secs: float = 120.0,
    sandbox_wrap: ArgvWrapper | None = None,
    working_idle_secs: float | None = None,
    absolute_cap_secs: float | None = None,
    strict_mcp_config: bool = False,
    available_tools: list[str] | None = None,
    setting_sources: list[str] | None = None,
    resume_prior_total_cost_usd: float | None = None,
    *,
    endpoint: ClaudeEndpoint | None = None,
    server_error_startup_grace_secs: float | None = None,
    required_mcp_servers: frozenset[str] = frozenset(),
    placement: CgroupPlacement | None = None,
    runner: CliRunner,
) -> AgentResult:
    """Invoke Claude Code CLI."""
    # BEFORE build_claude_argv, which writes system-prompt / mcp-config temp
    # files: a blank prompt can never produce a useful run, so failing here
    # leaves nothing to clean up and never spawns a subprocess.
    require_non_blank_prompt(prompt, context='_invoke_claude')
    if endpoint is not None:
        _require_endpoint_is_sole_route(oauth_token, env_overrides)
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
        available_tools=available_tools,
        setting_sources=setting_sources,
    )

    # User prompt goes over stdin, never argv, to avoid ARG_MAX on large
    # payloads (and to keep it out of `ps` output and systemd scope names).
    # run_cli_subprocess pre-materializes these bytes into an unlinked temp file
    # BEFORE spawning, rather than writing them to a pipe afterwards, so a
    # stalled event loop cannot make the child miss its ~3s stdin deadline
    # (task 3147 — see _materialize_stdin).
    stdin_data = prompt.encode()

    # Which inherited variables the child may see: shared.secret_env.
    env = agent_subprocess_env(os.environ)
    # Merge caller-supplied overrides (e.g. ANTHROPIC_BASE_URL for vLLM)
    if env_overrides:
        env.update(env_overrides)
    # Merge spawn-identity vars (CLAUDE_SPAWN_ROLE/PROJECT/TASK_ID/PARENT_ID) for
    # the SessionStart hook, and scrub any inherited CLAUDE_SPAWN_SESSION_ID/
    # LAUNCHER_PID. Applied after env_overrides so per-agent spawn identity
    # always wins. See apply_spawn_env's docstring for the full rationale
    # (shared with the sandbox path in orchestrator.agents.invoke).
    apply_spawn_env(env, spawn_env)
    # Multi-account failover: inject per-invocation OAuth token
    if oauth_token:
        env[AGENT_CREDENTIAL_VAR] = oauth_token
    if endpoint is not None:
        env.pop(AGENT_CREDENTIAL_VAR, None)
        env.update(endpoint.env())
    # Per-task config dir: session and transcript isolation
    if config_dir:
        env['CLAUDE_CONFIG_DIR'] = str(config_dir)

    # Start a per-invocation vLLM bridge for an ANTHROPIC_BASE_URL in
    # env_overrides, unless the overrides turn it off, so that Claude CLI talks
    # to the local bridge (which translates vLLM tool_use format) rather than
    # the upstream endpoint directly: shared/src/shared/vllm_bridge_route.py::bridge_upstream.
    # NOTE: sentinel must be declared BEFORE the try block so the finally clause
    # has the variable in scope.  Instantiation and start() happen INSIDE the try
    # so that if start() raises mid-init (e.g. AppRunner setup succeeds but
    # TCPSite.start() fails), the finally clause still calls stop() to release
    # any partially-initialised AppRunner resources.
    bridge: VllmBridge | None = None
    try:
        upstream = bridge_upstream(env_overrides)
        if upstream is not None:
            BridgeCls = VllmBridge
            if BridgeCls is None:
                raise RuntimeError(
                    'ANTHROPIC_BASE_URL is set but aiohttp is not installed; '
                    'install dark-factory-shared with the vllm extras to use VllmBridge.'
                )
            bridge = BridgeCls(upstream_url=upstream)
            await bridge.start()
            env[ENDPOINT_BASE_URL_VAR] = bridge.url

        # The runner applies the caller-supplied sandbox wrap (e.g. Landlock or
        # bwrap confinement) once, before spawning, after the temp files above
        # exist, so the wrapped command can reference those file paths.
        result = await runner(
            cmd,
            cwd,
            env,
            backend='claude',
            model=model,
            timeout_seconds=timeout_seconds,
            stdin_data=stdin_data,
            wrap_argv=sandbox_wrap,
            transcript=TranscriptWatch(
                session_id=(resume_session_id or session_id),
                config_dir=config_dir,
                startup_grace_secs=startup_grace_secs,
                working_idle_secs=working_idle_secs,
                absolute_cap_secs=absolute_cap_secs,
                server_error_startup_grace_secs=server_error_startup_grace_secs,
                required_mcp_servers=required_mcp_servers,
            ),
            placement=placement,
        )
        agent_result = parse_claude_output(
            result,
            resumed=bool(resume_session_id),
            prior_total_cost_usd=resume_prior_total_cost_usd,
        )
        agent_result.sysprompt_sha = sysprompt_sha(system_prompt)
        if bridge is not None:
            return replace(agent_result, bridge_settings=bridge.settings)
        return agent_result
    finally:
        for path in temp_files:
            Path(path).unlink(missing_ok=True)
        if bridge is not None:
            await bridge.stop()


def _cpu_govern_prefix(env: dict[str, str]) -> list[str]:
    """Return a cgroup-governance prefix list if DF_AGENT_CPU_GOVERN is set to an executable.

    Pops ``DF_AGENT_CPU_GOVERN`` from *env* (mutates the dict in place) so the
    variable does not leak into the child process environment and a nested
    invocation cannot double-wrap in a second cgroup scope.

    Returns ``[<path>, '--role', 'task', '--']`` when the popped value is a
    non-empty string AND ``shutil.which(<value>)`` confirms it is executable,
    else ``[]``.

    The value is the absolute path to reify's ``cpu-governed-exec.sh`` script.
    ``'--role' 'task' '--'`` is the dark-factory-side CLI contract for
    agent-launch invocations (merge-verify uses ``--role merge`` via a
    separate DF-3 path in ``verify.py``).

    Fail-safe: absent key, empty string, or non-executable/missing path all
    return ``[]`` so no spawn ever fails due to a bad or missing govern script.

    ``cpu-governed-exec.sh`` execs in place on both its governed
    (``exec systemd-run --user --scope``) and fail-open (``exec nice/exec cmd``)
    paths, so ``start_new_session=True`` / ``pgid=proc.pid`` and the
    process-group kill logic in ``run_cli_subprocess`` are unaffected.  Cargo and
    rustc children inherit the cgroup scope via fork, which is the intended
    effect for DF-1.

    TIMING (task 3147): the wrapper performs TWO blocking ``systemd-run --user
    --scope`` D-Bus round-trips — a probe plus the real exec — before the CLI
    itself execs.  That measurably WIDENS the window between spawn and the
    child's first read of stdin.  It was investigated as a suspect for the
    esc-3118-1 starvation race and REFUTED as the cause (it is inert in the
    live deployment: ``cpu_governance.exec_path`` is unset, so
    ``resolved_exec_path()`` returns None and this function emits nothing); the
    cause was the parent writing the prompt to a pipe AFTER ``execve``.  It is
    harmless now that the payload is pre-materialized before spawn — and that
    is exactly why the delivery must not be "optimized" back to a lazily-written
    pipe: this wrapper would widen the window that fix closed.  Pinned by
    ``TestStdinStarvationRace::test_stdin_survives_govern_and_nice_wrapper_chain``.
    """
    raw = env.pop('DF_AGENT_CPU_GOVERN', None)
    if not raw:
        return []
    # Belt-and-suspenders executability check: DF_AGENT_CPU_GOVERN is always
    # populated from CpuGovernConfig.resolved_exec_path(), which already
    # validated the path with os.access(path, os.X_OK).  shutil.which() is a
    # second layer of defence for the edge case where the path was constructed
    # outside that gate (e.g. injected directly in tests or a future caller).
    # The two predicates differ subtly (os.access honours real-UID/ACL
    # semantics; shutil.which uses the effective UID) — this is intentional
    # belt-and-suspenders redundancy, not an attempt at equivalence.  Both
    # always fail-open: a rejected path returns [] and never breaks the spawn.
    if not shutil.which(raw):
        return []
    return [raw, '--role', 'task', '--']


def _cpu_priority_prefix(env: dict[str, str]) -> list[str]:
    """Return a ``nice`` prefix list if DF_AGENT_CPU_NICE is set to a valid value.

    Pops ``DF_AGENT_CPU_NICE`` from *env* (mutates the dict in place) so the
    variable does not leak into the child process environment and a hypothetical
    nested invocation cannot double-renice.

    Returns ``['nice', '-n', str(n)]`` when the popped value parses as an int in
    the privilege-free de-prioritizing range 1..19 AND ``nice`` is on PATH, else
    ``[]``.

    Fail-safe: absent key, empty string, zero, negative, out-of-range (>19),
    malformed value, or absent ``nice`` coreutil all return ``[]`` so no spawn
    ever fails due to a bad DF_AGENT_CPU_NICE value or a missing binary.

    The ``nice`` coreutil execvp's into the target binary in the same PID, so
    ``start_new_session=True`` / ``pgid=proc.pid`` and the process-group kill
    logic in run_cli_subprocess are unaffected.  cargo/rustc inherit the niceness
    via fork, which is the intended effect.
    """
    raw = env.pop('DF_AGENT_CPU_NICE', None)
    if not raw:
        return []
    try:
        n = int(raw)
    except ValueError:
        return []
    if not (1 <= n <= 19):
        return []
    if not shutil.which('nice'):
        return []
    return ['nice', '-n', str(n)]


def _materialize_stdin(stdin_data: bytes) -> IO[bytes]:
    """Write *stdin_data* into an unlinked temp file and return it positioned at 0.

    THE INVARIANT: the payload is resident in the kernel BEFORE ``execve``, so
    the child's very first ``read(0)`` succeeds no matter how long — or how
    badly — the parent's event loop is stalled.

    This closes the race confirmed under task 3147 (esc-3118-1, and the
    esc-3072-1 / 3111-1 / 3112-1 / 3113-1 burst that landed within 7 seconds of
    it).  The previous shape spawned with ``stdin=PIPE`` and then handed the
    bytes to ``communicate(input=...)``, i.e. the payload was written to the
    child's pipe BY THE EVENT LOOP, after the child had already exec'd and
    started counting.  The claude CLI gives up on an empty stdin after ~3s
    ('no stdin data received in 3s') and — because its argv carries neither a
    positional prompt nor a ``-`` stdin marker (see ``build_claude_argv``) — it
    cannot tell "input is coming" from "there is no input", so it exits on
    ARGUMENT VALIDATION pre-first-turn: ``turns=0``, ``cost_usd=0.0``,
    ``timed_out=False``, empty stdout.  Any loop stall >= that deadline in the
    window between exec and the write was silently, unrecoverably fatal, and
    the orchestrator runs one event loop across up to 48 concurrent agents.

    ``tempfile.TemporaryFile()`` is unlinked at creation (Linux ``O_TMPFILE``),
    so the payload never appears in the filesystem namespace, needs no
    ``temp_files`` bookkeeping or ``finally`` unlink, and its inode is
    reclaimed when the last fd closes even if the process is killed mid-spawn.
    A pre-filled ``os.pipe()`` was measured to close the race too but is
    capacity-bounded (65536 bytes by default, 1 MiB ceiling via
    ``/proc/sys/fs/pipe-max-size``): writing a larger payload would block the
    parent BEFORE spawn with no reader attached — a deadlock strictly worse
    than the bug.  Briefing prompts routinely exceed 64 KiB.

    Raises rather than falling back to ``stdin=PIPE``.  A silent fallback would
    reintroduce this exact race in precisely the degraded conditions (disk
    pressure, exhausted fds) where the loop is most likely to be stalled, and
    would do so invisibly — see the ``no-silent-fail-soft`` design invariant.
    On failure the file is closed before re-raising so no fd is leaked.

    THE RETURNED FD IS READ-ONLY.  ``tempfile.TemporaryFile()`` opens ``'w+b'``
    (``O_RDWR``), and fd 0 is inherited by the child's WHOLE subtree — bwrap,
    the systemd-run scope, ``nice``, the CLI, and every tool the agent itself
    spawns.  The shape this replaced handed the child the read end of a pipe,
    so a writable stdin would have been a silent widening of what that subtree
    can do to its own input.  The payload is therefore re-opened ``O_RDONLY``
    through ``/proc/self/fd/N`` — same still-unlinked inode, no filesystem
    name, fresh description already at offset 0 — and the read-write handle is
    closed.

    That narrowing is deliberately BEST-EFFORT and logs when it is skipped,
    which is not the same fail-soft the paragraph above forbids: the
    race-closing invariant (payload resident in the kernel before ``execve``)
    holds identically either way, so a host without ``/proc`` degrades to
    today's read-write fd rather than losing every spawn.  A ``stdin=PIPE``
    fallback would instead give up the invariant itself, which is why that one
    raises.
    """
  # SIM115: a context manager is exactly wrong here — the fd must
    # OUTLIVE this call.  It is handed to create_subprocess_exec so the child
    # can dup it, and the caller closes the parent's handle immediately after
    # spawn (that close is what delivers EOF to the child).
    f = tempfile.TemporaryFile()  # noqa: SIM115
    try:
        f.write(stdin_data)
        f.flush()
        f.seek(0)  # only load-bearing on the read-write fallback arm below
    except BaseException:
        f.close()
        raise

    try:
        ro = open(f'/proc/self/fd/{f.fileno()}', 'rb')  # noqa: SIM115 — see above
    except OSError as e:
        logger.warning(
            f'stdin payload could not be narrowed to a read-only fd ({e}); '
            f'handing the child the read-write handle instead. The task-3147 '
            f'pre-materialization invariant is unaffected.'
        )
        return f
    f.close()
    return ro


def _warn_if_transcript_read_slow(read_secs: float, site: str, model: str) -> None:
    """Make executor saturation on the off-loop transcript reads observable (task 3925).

    The watchdog is a LIVENESS mechanism, and since its transcript reads moved to
    ``asyncio.to_thread`` its cadence depends on the shared default executor's
    availability (see the EXECUTOR DEPENDENCY note in ``run_cli_subprocess``).  A
    queued read delays the wedge / idle / absolute-cap kill decision by however
    long the pool makes it wait.  That degradation is otherwise invisible; log it.
    """
    if read_secs >= _WATCHDOG_SLOW_READ_WARN_SECS:
        logger.warning(
            f'Off-loop transcript read took {read_secs:.1f}s at the {site} '
            f'(warn threshold={_WATCHDOG_SLOW_READ_WARN_SECS}s, model={model}) — the shared '
            f'default ThreadPoolExecutor is likely saturated, delaying watchdog kill '
            f'decisions by that much.'
        )


class _WatchdogKilled(TimeoutError):
    """Carries the kill decision from the poll loop's raise site to the ``except TimeoutError`` handler."""

    def __init__(self, kill: WatchdogKill) -> None:
        super().__init__(kill.regime.value)
        self.kill = kill


async def _cancel_and_reap(task: asyncio.Task[Any]) -> None:
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError, Exception):
        await task


async def _kill_group_on_flat_timeout(
    proc: asyncio.subprocess.Process,
    pgid: int,
    kill: WatchdogKill,
    start_ms: int,
    leader_pidfd: LeaderPidfd | None,
) -> SubprocessResult:
    await terminate_process_group(proc, pgid, leader_pidfd=leader_pidfd)
    return SubprocessResult(
        stdout='',
        stderr=render_kill_stderr(kill, sigkilled=True),
        returncode=1,
        duration_ms=int(time.monotonic() * 1000) - start_ms,
        timed_out=True,
    )


_CANCEL_KILL_GRACE_SECS = 5.0


async def _terminate_cancelled_group(
    proc: asyncio.subprocess.Process, leader_pidfd: LeaderPidfd | None = None
) -> None:
    logger.warning(f'Subprocess cancelled — terminating process group for pid {proc.pid}')
    await terminate_process_group(
        proc, proc.pid, grace_secs=_CANCEL_KILL_GRACE_SECS, leader_pidfd=leader_pidfd
    )


async def _read_startup_complete(config_dir: Path, session_id: str, model: str) -> bool | None:
    """``startup_complete_for_session``, read OFF-LOOP per ``run_cli_subprocess``'s task-3925 INVARIANT block."""
    read_started = time.monotonic()
    verdict = await asyncio.to_thread(startup_complete_for_session, config_dir, session_id)
    _warn_if_transcript_read_slow(
        time.monotonic() - read_started, 'startup-completion predicate', model
    )
    return verdict


# The cgroup join's one home (PRD plans/per-consumer-resource-recording-prd.md
# D9).  The /bin/sh writes its own pid into the child's cgroup.procs, then
# execs the rest of the argv.  It is OUTERMOST so the pid joins before govern,
# nice and the sandbox wrap apply (inside a Landlock sandbox a cgroupfs write
# is refused).  exec keeps the pid, so the process-group leader and the pgid
# kill logic are unchanged, and keeps fd 0, the task-3147 pre-materialized
# stdin.  A failed write is silent and still execs, because a placement never
# stops a spawn: the reading reports a child nobody joined (no CPU usage).
_CGROUP_PROCS = 'cgroup.procs'
_JOIN_SCRIPT = '{ printf "%s\\n" "$$" >"$0"; } 2>/dev/null; exec "$@"'


def _cgroup_join_prefix(cgroup_dir: Path) -> list[str]:
    """The argv prefix that joins the spawned process to *cgroup_dir*, then execs."""
    return ['/bin/sh', '-c', _JOIN_SCRIPT, str(cgroup_dir / _CGROUP_PROCS)]


@dataclass(frozen=True)
class _Unplaced:
    """``before_spawn`` gave no usable placement; *reason* says why."""

    reason: str


async def _begin_placement(placement: CgroupPlacement) -> SpawnPlacement | _Unplaced:
    """Run ``before_spawn`` off-loop; a raise or a non-placement becomes ``_Unplaced``.

    A cancel landing while ``before_spawn`` runs waits for the thread, and a
    child it made is still read once before the cancel propagates.
    """
    begun = asyncio.ensure_future(asyncio.to_thread(placement.before_spawn))
    try:
        placed = await asyncio.shield(begun)
    except asyncio.CancelledError:
        with contextlib.suppress(Exception):
            made = await begun
            if isinstance(made, SpawnPlacement):
                await _end_placement(placement, made)
        raise
    except Exception as exc:
        reason = f'before_spawn raised {type(exc).__name__}: {exc}'
        logger.warning(f'cgroup placement unavailable, spawning unjoined: {reason}')
        return _Unplaced(reason)
    if not isinstance(placed, SpawnPlacement):
        reason = f'before_spawn returned {placed!r}, not a SpawnPlacement'
        logger.warning(f'cgroup placement unavailable, spawning unjoined: {reason}')
        return _Unplaced(reason)
    return placed


async def _end_placement(
    placement: CgroupPlacement, placed: SpawnPlacement | _Unplaced
) -> AttemptResources:
    """Run ``after_attempt`` off-loop once for a placed attempt; never raises."""
    if isinstance(placed, _Unplaced):
        return AttemptResources.unavailable(placed.reason)
    try:
        reading = await asyncio.to_thread(placement.after_attempt, placed)
    except Exception as exc:
        reason = f'after_attempt raised {type(exc).__name__}: {exc}'
        logger.warning(f'cgroup reading unavailable for {placed.cgroup_dir}: {reason}')
        return AttemptResources.unavailable(reason)
    if not isinstance(reading, AttemptResources):
        reason = f'after_attempt returned {reading!r}, not an AttemptResources'
        logger.warning(f'cgroup reading unavailable for {placed.cgroup_dir}: {reason}')
        return AttemptResources.unavailable(reason)
    return reading


async def run_cli_subprocess(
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
    """Run one agent CLI in its own process group and return what it produced.

    A negative *timeout_seconds* raises ValueError before anything is
    spawned, as a negative ``TranscriptWatch`` bound does at construction.

    *wrap_argv*, when set, is applied to *cmd* once before the spawn, so a
    raising wrap spawns nothing (a *placement*'s ``before_spawn`` has already
    run by then, and its child is still read once).  *env* is copied, never
    mutated.

    *stdin_data*, when set, is delivered on the process's stdin.  This avoids
    passing large payloads as command-line arguments (which hit ARG_MAX).  It
    is NOT written through a pipe by the event loop: it is pre-materialized
    into an unlinked temp file handed to the child as an already-open fd, so
    the payload is readable before ``execve`` and cannot be lost to an
    event-loop stall (task 3147 — see ``_materialize_stdin``).  ``None`` leaves
    stdin inherited from the parent.

    *transcript* ``None`` means no transcript reads: *timeout_seconds* is a
    flat ceiling, and a timeout kills the whole process group.  A
    ``TranscriptWatch`` turns on the two-regime liveness watchdog.  Its
    *working_idle_secs* / *absolute_cap_secs*, when BOTH set, extend the
    WORKING regime past *timeout_seconds* while the transcript keeps
    advancing.  Its *server_error_startup_grace_secs*, when set, extends the
    STARTUP regime past *startup_grace_secs* for a session whose transcript
    proves startup completed.  Its *required_mcp_servers*, when non-empty, arm
    an MCP watch that ends the run as soon as this process's transcript
    reports one of them failed to connect (``mcp_connect_report``), whatever
    the turn count, until this process's delta or first turn settles it, or
    ``_MCP_CONNECT_WATCH_SECS`` pass without either.

    *placement*, when set, puts this one spawn in a child cgroup of its own.
    ``before_spawn`` names the child (off-loop); the spawned argv is prefixed
    with the join (outermost, ahead of govern, nice and *wrap_argv*), and the
    placement's env is merged into the child's.  ``after_attempt`` reads the
    child once (off-loop) on every exit path, cancellation included, and the
    reading is returned on ``SubprocessResult.cgroup_resources``.  A placement
    never stops a spawn: a raise from either method, or a join that cannot
    write, becomes an ``unavailable`` reading.  ``None`` leaves the spawn
    exactly as without one and ``cgroup_resources`` None.
    """
    require_non_negative_bound('timeout_seconds', timeout_seconds)
    spawn_kwargs: dict[str, Any] = {
        'backend': backend,
        'model': model,
        'timeout_seconds': timeout_seconds,
        'stdin_data': stdin_data,
        'wrap_argv': wrap_argv,
        'transcript': transcript,
    }
    if placement is None:
        return await _run_spawn(cmd, cwd, env, **spawn_kwargs)
    placed = await _begin_placement(placement)
    try:
        if isinstance(placed, SpawnPlacement):
            result = await _run_spawn(
                cmd, cwd, env, **spawn_kwargs,
                outer_prefix=_cgroup_join_prefix(placed.cgroup_dir),
                extra_env=placed.env,
            )
        else:
            result = await _run_spawn(cmd, cwd, env, **spawn_kwargs)
    finally:
        resources = await _end_placement(placement, placed)
    return replace(result, cgroup_resources=resources)


async def _run_spawn(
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
    outer_prefix: Sequence[str] = (),
    extra_env: Mapping[str, str] | None = None,
) -> SubprocessResult:
    """``run_cli_subprocess``'s spawn and supervision, below any placement.

    *outer_prefix* goes ahead of every other prefix of the spawned argv, and
    *extra_env* is merged into the child's env; both come from the placement
    layer in ``run_cli_subprocess``, whose docstring states the contract.
    """
    argv = wrap_argv(cmd) if wrap_argv is not None else cmd
    watch = transcript if transcript is not None else TranscriptWatch()
    session_id = watch.session_id
    config_dir = watch.config_dir
    startup_grace_secs = watch.startup_grace_secs
    working_idle_secs = watch.working_idle_secs
    absolute_cap_secs = watch.absolute_cap_secs

    logger.info(f'Invoking agent: backend={backend} model={model} cwd={cwd}')
    logger.info(f'Command: {" ".join(argv[:15])}...')

    start_ms = int(time.monotonic() * 1000)

    # Compose the spawn prefix (govern OUTERMOST, then nice, then cmd):
    #   _cpu_govern_prefix  — places the agent and its inherited cargo/rustc/test
    #     subtree into a reify cpu.weight-weighted cgroup scope via
    #     cpu-governed-exec.sh (reify-owned).  Pops DF_AGENT_CPU_GOVERN so it
    #     does not leak to the child and cannot re-wrap.  cpu-governed-exec.sh
    #     execs in place, so start_new_session/pgid kill logic below is unaffected.
    #   _cpu_priority_prefix — prepends `nice -n N` to de-prioritize the agent.
    #     Pops DF_AGENT_CPU_NICE.  nice also execvp's in place.
    # Govern is outermost so the cgroup scope wraps nice wraps the Claude CLI
    # (PRD C-G1).
    # The cgroup join (outer_prefix) goes ahead of all of them: see
    # _cgroup_join_prefix.
    spawn_env = {**env, **(extra_env or {})}
    spawn_cmd = [
        *outer_prefix,
        *_cpu_govern_prefix(spawn_env),
        *_cpu_priority_prefix(spawn_env),
        *argv,
    ]

    # Pre-materialize the prompt BEFORE the child exists (task 3147).  The
    # bytes must be in the kernel before execve, or a stalled event loop can
    # miss the CLI's ~3s stdin deadline and lose the run — see
    # _materialize_stdin's docstring for the confirmed failure mode.
    # stdin_data is None must still yield stdin=None (inherited).
    stdin_file = _materialize_stdin(stdin_data) if stdin_data is not None else None
    spawned_at = datetime.now(UTC)
    try:
        proc = await spawn_group_leader(
            *spawn_cmd,
            kill_group=_terminate_cancelled_group,
            cwd=str(cwd),
            env=spawn_env,
            stdin=stdin_file,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
    finally:
        # Close the parent's handle as soon as the child has its own dup — this
        # is what guarantees the child sees EOF at the end of the payload.  In
        # a `finally` so a raising create_subprocess_exec cannot leak the fd.
        if stdin_file is not None:
            stdin_file.close()
    # Capture pgid at spawn (pgid == pid under start_new_session).  Never
    # refresh via os.getpgid() later — the PID may be reused post-reap.
    pgid = proc.pid
    # Held until every kill below has finished: it names the group itself, so
    # a kill still reaches the group after a wrapper leader (bwrap) is reaped.
    leader_pidfd_scope = contextlib.ExitStack()
    leader_pidfd = leader_pidfd_scope.enter_context(open_leader_pidfd(proc))

    comm_task: asyncio.Task[tuple[bytes, bytes]] | None = None
    watchdog_start = time.monotonic()
    try:
        try:
            # ── Two-regime liveness watchdog ────────────────────────────────
            # STARTUP regime (pre-turn-1): kill once startup_grace_secs has
            # passed on an explicit 0-turn read — the transcript exists (the
            # CLI reached session init) but holds no assistant record yet.  A
            # wrapper still building from source or resolving uv writes no
            # transcript, so count_transcript_turns returns None and this kill
            # can never fire: such a wedge runs to the per-role ceiling, and
            # note_unreadable_transcript logs it once past the grace.  Ruling:
            # docs/startup-completion-artifact-matrix.md §1 F2 (task 5287).
            # C5 extension: when the grace passes on a 0-turn read and the
            # transcript holds any record, the bound moves to
            # server_error_startup_grace_secs (plans/server-side-api-error-handling-prd.md
            # §C5; docs/startup-completion-artifact-matrix.md §7).
            # WORKING regime (≥1 turn seen): liveness proven; only the absolute
            # ceiling (timeout_seconds) triggers a kill.
            #
            # Conservative degrade: kill fires ONLY on an explicit observed
            # live_turns == 0 (a successful read returning 0).  A None /
            # unreadable transcript never triggers the fast kill — the watchdog
            # cannot prove a wedge and degrades through to the ceiling.
            #
            # asyncio.wait({comm_task}, timeout=poll) does NOT raise on a task
            # exception — it returns the task in `done`; comm_task.result()
            # re-raises.  Existing tests that mock communicate(side_effect=
            # TimeoutError) land in `done` on the first poll, result() re-raises,
            # and the unchanged except-TimeoutError kill block runs as today.
            seen_turn = False  # latched True once ≥1 assistant turn observed
            live_turns: int | None = None  # last non-None turn count read
            # WORKING-regime progress extension (task 2360): last observed
            # turn count and the monotonic time it was observed increasing.
            # Both are set together, the moment seen_turn first latches, and
            # updated together whenever a later poll observes MORE turns.
            last_progress_turns: int | None = None
            last_progress_monotonic: float | None = None
            # Once-per-crossing latch for the unreadable-transcript storm escape
            # (task 4003).  `note_unreadable_transcript` is stateless and fires on
            # EVERY call past the grace bound, so the latch is what keeps a wedged
            # invocation — which polls its transcript for the whole of a long run —
            # to a single WARNING.  Cleared by any successful read, so a transcript
            # that goes unreadable again later is a new crossing and fires again.
            # Local, not a module global: two concurrent invocations in one process
            # must not silence each other.
            unreadable_escape_fired = False
            # The pre-turn-1 bound in force; the C5 extension may replace it once.
            startup_regime, startup_bound_secs = watch.startup_bound(startup_complete=None)
            # The MCP watch (task 14083): armed until this process's own
            # deferred_tools_delta or first assistant turn settles its connect
            # outcome, or _MCP_CONNECT_WATCH_SECS pass without either;
            # independent of seen_turn, because a resumed session's earlier
            # turns latch that on the first read.
            mcp_watching = bool(watch.required_mcp_servers and config_dir and session_id)
            mcp_failure: tuple[FailedMcpServer, ...] = ()

            # No `input=`: stdin was pre-materialized as a real fd before spawn
            # (task 3147), so communicate() performs reads only.  That also keeps
            # the SECOND communicate() inside the SIGTERM grace window below
            # valid, since there is no PIPE for it to try to re-write.
            comm_task = asyncio.ensure_future(proc.communicate())

            # ── INVARIANT (task 3925): every transcript read below is OFF-LOOP ─
            # THE authoritative statement of this invariant.  The six call
            # sites below point back here with one-liners instead of restating
            # it; keep it that way — duplicated prose drifts independently.
            #
            # WHAT.  All six transcript reads in run_cli_subprocess (the two
            # watchdog polls in this loop, the MCP-watch read after them, the
            # startup-completion read at its
            # startup-kill site, the one-shot re-read in the except-TimeoutError
            # handler, and the normal-exit read after it) go through
            # `await asyncio.to_thread(...)`.
            #
            # WHY.  Each is a blocking whole-file read — glob + open +
            # json.loads per line, 1.0-1.3 MB for a mature session — and the
            # orchestrator runs EVERY role of EVERY concurrent task on ONE event
            # loop (orchestrator/src/orchestrator/cli.py, `asyncio.run(_main())`),
            # so an inline read stalls every other agent's I/O for its whole
            # duration.  Sibling offloads of the same shape: `run_substrate_recheck`
            # and `write_heartbeat` in orchestrator/src/orchestrator/harness.py.
            # The deliberate COUNTER-example is the `archive_task_transcripts`
            # hook in workflow.py's `_invoke` finally, kept synchronous on
            # purpose: it is a WRITE whose in-flight transcripts a cancellation
            # point would lose.  These six are side-effect-free READS, so that
            # argument does not transfer.
            #
            # EXECUTOR DEPENDENCY.  to_thread dispatches to the loop's DEFAULT
            # executor — one process-wide ThreadPoolExecutor
            # (max_workers = min(32, cpu_count + 4)) shared with every other
            # offload in the process.  Watchdog poll cadence, and hence how
            # promptly a wedge / idle / absolute-cap kill DECISION is taken, now
            # depends on executor availability: worst-case added latency per poll
            # is the executor QUEUE DEPTH, not the read itself.  Two things bound
            # that.  (1) The direction is fail-SAFE: saturation DELAYS a kill and
            # can never manufacture a spurious one — the completion re-check
            # after each in-loop read below closes the one window where a slow
            # read could have turned a finished run into a reported timeout.  (2) It
            # is observable rather than silent: every in-loop read is timed and
            # logged at warning past _WATCHDOG_SLOW_READ_WARN_SECS.  A dedicated
            # ThreadPoolExecutor for transcript reads was considered and NOT
            # adopted: a small private pool trades contention with unrelated
            # offloads for contention among these six reads (the normal-exit one
            # is paid by every completing agent) and adds a process-global pool
            # with no shutdown path.  Revisit if that warning ever fires.
            while True:
                elapsed = time.monotonic() - watchdog_start
                # Extension engages once liveness is proven (seen_turn) AND the
                # caller opted in (both params set).  Monotonic: seen_turn only
                # ever goes False→True, so this can only turn on, never off.
                extension_engaged = (
                    seen_turn and working_idle_secs is not None and absolute_cap_secs is not None
                )
                # How long until the next mandatory check-point?
                #
                # time_to_grace: collapse to inf once the startup-grace kill can
                # no longer fire — avoids a 0.0-poll tight-spin after grace expires.
                # The kill is permanently non-actionable when:
                #   • seen_turn: ≥1 assistant turn seen → working regime, never kills
                #   • elapsed >= startup_bound_secs: the bound in force already
                #     passed; the kill check at the bottom of the loop fires on the
                #     first read that returns live_turns==0, no early wake-up needed
                #   • not (config_dir and session_id): transcript cannot be read →
                #     live_turns stays None → startup-kill requires live_turns==0 →
                #     can never trigger
                _grace_spent = (
                    seen_turn or elapsed >= startup_bound_secs or not (config_dir and session_id)
                )
                time_to_grace = (
                    float('inf') if _grace_spent else max(0.0, startup_bound_secs - elapsed)
                )
                if extension_engaged:
                    # extension_engaged's own definition requires both params to
                    # be set (see derivation above/below) — narrow for the type
                    # checker, which cannot infer that from the bool flag alone.
                    assert working_idle_secs is not None and absolute_cap_secs is not None
                    # idle_bound: the per-role ceiling is the FLOOR of the idle
                    # window (B6 long-tool-call safety) — never smaller than
                    # today's ceiling.
                    idle_bound = (
                        max(working_idle_secs, timeout_seconds)
                        if timeout_seconds is not None
                        else working_idle_secs
                    )
                    time_to_idle_kill = (
                        max(0.0, idle_bound - (time.monotonic() - last_progress_monotonic))
                        if last_progress_monotonic is not None
                        else idle_bound
                    )
                    time_to_abs_cap = max(0.0, absolute_cap_secs - elapsed)
                    working_poll = (
                        _WATCHDOG_POLL_SECS if mcp_watching else _WATCHDOG_WORKING_POLL_SECS
                    )
                    poll = max(
                        min(working_poll, time_to_idle_kill, time_to_abs_cap),
                        _WATCHDOG_MIN_POLL_SECS,
                    )
                else:
                    time_to_ceiling = (
                        max(0.0, timeout_seconds - elapsed)
                        if timeout_seconds is not None
                        else float('inf')
                    )
                    # Floor at _WATCHDOG_MIN_POLL_SECS so the poll never degenerates
                    # to 0.0 (which would make asyncio.wait return immediately and
                    # tight-spin, hammering count_transcript_turns and starving the
                    # event loop).
                    poll = max(
                        min(_WATCHDOG_POLL_SECS, time_to_grace, time_to_ceiling),
                        _WATCHDOG_MIN_POLL_SECS,
                    )

                done, _ = await asyncio.wait({comm_task}, timeout=poll)

                if comm_task in done:
                    # Process exited (or communicate raised) — retrieve result.
                    # result() re-raises any exception the coroutine completed with
                    # (e.g. TimeoutError from mocked communicate in existing tests).
                    stdout, stderr = comm_task.result()
                    break  # normal exit → skip the kill block

                # Comm task still pending — check liveness.
                # Short-circuit once seen_turn is latched True: the startup-kill
                # guard requires `not seen_turn`, so live_turns is never consulted
                # again in the working regime.  Skip the on-disk read to avoid
                # redundant FS I/O for the (potentially 20-40 min) post-turn-1
                # lifetime of a healthy long-running agent — UNLESS the progress
                # extension is engaged, in which case the read is the extension's
                # own (coarse-cadence) liveness signal.
                # The post-kill transcript_turns re-read in the except block is
                # unaffected — it is a separate, one-shot read outside this loop.
                if not seen_turn and config_dir and session_id:
                    # OFF-LOOP — see the task-3925 INVARIANT block above this loop.
                    _read_started = time.monotonic()
                    n = await asyncio.to_thread(count_transcript_turns, config_dir, session_id)
                    _warn_if_transcript_read_slow(
                        time.monotonic() - _read_started, 'startup-regime poll', model
                    )
                    if n is None:
                        if not unreadable_escape_fired:
                            unreadable_escape_fired = note_unreadable_transcript(
                                time.monotonic() - watchdog_start,
                                grace_secs=startup_grace_secs,
                                config_dir=config_dir,
                                session_id=session_id,
                                label=model,
                            )
                    else:
                        unreadable_escape_fired = False
                        live_turns = n
                        if n >= 1:
                            seen_turn = True
                            last_progress_turns = n
                            last_progress_monotonic = time.monotonic()
                elif extension_engaged and config_dir and session_id:
                    # OFF-LOOP — see the task-3925 INVARIANT block above this loop.
                    # Site-specific: this is the higher-frequency read in
                    # production — workflow.py passes BOTH extension params for
                    # every role, so extension_engaged latches for every agent and
                    # this fires every _WATCHDOG_WORKING_POLL_SECS for the whole
                    # (routinely 20-40 min) working lifetime.  The two branches
                    # stay separate on purpose: a merged read would also fire on
                    # iterations where neither branch applies.
                    _read_started = time.monotonic()
                    n = await asyncio.to_thread(count_transcript_turns, config_dir, session_id)
                    _warn_if_transcript_read_slow(
                        time.monotonic() - _read_started, 'working-regime extension poll', model
                    )
                    if n is None:
                        if not unreadable_escape_fired:
                            unreadable_escape_fired = note_unreadable_transcript(
                                time.monotonic() - watchdog_start,
                                grace_secs=startup_grace_secs,
                                config_dir=config_dir,
                                session_id=session_id,
                                label=model,
                            )
                    else:
                        unreadable_escape_fired = False
                        if last_progress_turns is None or n > last_progress_turns:
                            last_progress_turns = n
                            last_progress_monotonic = time.monotonic()

                if mcp_watching:
                    # mcp_watching is only armed with both set.
                    assert config_dir is not None and session_id is not None
                    # OFF-LOOP — see the task-3925 INVARIANT block above this loop.
                    _read_started = time.monotonic()
                    records = await asyncio.to_thread(read_transcript_records, config_dir, session_id)
                    report = mcp_connect_report(
                        records or [], required=watch.required_mcp_servers, since=spawned_at
                    )
                    _warn_if_transcript_read_slow(
                        time.monotonic() - _read_started, 'mcp-connect watch', model
                    )
                    if report.failed_required:
                        mcp_failure = report.failed_required
                    elif report.settled:
                        mcp_watching = False
                    elif time.monotonic() - watchdog_start >= _MCP_CONNECT_WATCH_SECS:
                        mcp_watching = False
                        logger.warning(
                            'MCP watch disarmed after %.1fs: session %s wrote no record '
                            'settling its connect outcome (required: %s); model=%s',
                            time.monotonic() - watchdog_start,
                            session_id,
                            ', '.join(sorted(watch.required_mcp_servers)),
                            model,
                        )

                # ── Completion re-check (task 3925) ─────────────────────────
                # The reads above are `await`s — a yield point that did NOT
                # exist while they were synchronous.  comm_task can therefore now
                # transition to done WHILE a read is in flight (and a read can be
                # slow — see the EXECUTOR DEPENDENCY note above).  Falling through
                # to the kill checks below would then cancel an already-finished
                # task and raise TimeoutError, reporting timed_out=True and
                # DISCARDING the captured stdout/result envelope for a run that
                # actually succeeded — on exactly the boundary production runs hit
                # most often.  Handle it the same way as the `comm_task in done`
                # branch above: take the result and leave the loop.  result()
                # re-raises a communicate() exception exactly as it does there, so
                # the mocked-TimeoutError tests keep routing through the unchanged
                # kill block.  No-op when neither read ran: with no await in
                # between, comm_task cannot have completed since asyncio.wait
                # returned it as pending.
                if comm_task.done():
                    stdout, stderr = comm_task.result()
                    break

                elapsed = time.monotonic() - watchdog_start
                if mcp_failure:
                    # Checked before the startup-grace kill: a required server
                    # that failed to connect is the more specific cause.
                    logger.warning(
                        'Required MCP server(s) failed to connect after %.1fs: %s: '
                        'model=%s — cancelling comm_task and killing',
                        elapsed,
                        ', '.join(f'{s.name} ({s.error_code})' for s in mcp_failure),
                        model,
                    )
                    await _cancel_and_reap(comm_task)
                    raise _WatchdogKilled(
                        WatchdogKill(
                            KillRegime.MCP_CONNECT_FAILED,
                            None,
                            elapsed,
                            failed_mcp_servers=mcp_failure,
                        )
                    )
                # Re-derive fresh (not the top-of-loop value) so a seen_turn
                # transition earlier in THIS iteration is reflected immediately.
                extension_engaged = (
                    seen_turn and working_idle_secs is not None and absolute_cap_secs is not None
                )

                # Startup-regime kill: explicit 0-turn read AND grace expired —
                # a run whose transcript materialised but shows no assistant
                # turn.  A no-transcript (build/uv) wedge never reaches it.
                # NEVER kill on None (unreadable transcript) — conservative degrade.
                # That degrade is now LOGGED (note_unreadable_transcript, above)
                # once the SAME startup_grace_secs bound this kill starts from has
                # passed: a role configured WITH config_dir and session_id is
                # supposed to HAVE a transcript, so one still unreadable at the
                # point we would have killed on an explicit 0 is a defect, not
                # patience.  The comment alone was not enough — it was correct
                # and present the whole time recon's per-run CLAUDE_CONFIG_DIR sat
                # outside the sandbox writable set (2026-07-18 -> 2026-08-11, task
                # 4003), during which this branch degraded to inert on every poll
                # of every stage and said nothing.  The kill decision is unchanged;
                # only its silence is.
                if not seen_turn and live_turns == 0 and elapsed >= startup_bound_secs:
                    if (
                        startup_regime is KillRegime.STARTUP_GRACE
                        and watch.effective_startup_extension_secs is not None
                    ):
                        # live_turns == 0 came from a read, which needs both.
                        assert config_dir is not None and session_id is not None
                        verdict = await _read_startup_complete(config_dir, session_id, model)
                        # Completion re-check (task 3925), as after the poll reads.
                        if comm_task.done():
                            stdout, stderr = comm_task.result()
                            break
                        # The read took time; decide and attribute on the real elapsed.
                        elapsed = time.monotonic() - watchdog_start
                        startup_regime, startup_bound_secs = watch.startup_bound(
                            startup_complete=verdict
                        )
                    if elapsed >= startup_bound_secs:
                        logger.warning(
                            f'Startup wedge detected after {elapsed:.1f}s '
                            f'({startup_regime.value} bound={startup_bound_secs}s, turns=0): '
                            f'model={model} — cancelling comm_task and killing'
                        )
                        await _cancel_and_reap(comm_task)
                        raise _WatchdogKilled(
                            WatchdogKill(startup_regime, startup_bound_secs, elapsed)
                        )

                if extension_engaged:
                    # extension_engaged ⟹ seen_turn ⟹ last_progress_turns/
                    # last_progress_monotonic were set atomically with seen_turn
                    # (above) and are never reset to None; working_idle_secs/
                    # absolute_cap_secs are part of extension_engaged's own
                    # definition — narrow all three for the type checker.
                    assert (
                        working_idle_secs is not None
                        and absolute_cap_secs is not None
                        and last_progress_monotonic is not None
                    )
                    idle_bound = (
                        max(working_idle_secs, timeout_seconds)
                        if timeout_seconds is not None
                        else working_idle_secs
                    )
                    idle_elapsed = time.monotonic() - last_progress_monotonic
                    if idle_elapsed >= idle_bound:
                        logger.warning(
                            f'Working-regime idle bound reached after {idle_elapsed:.1f}s '
                            f'with no new transcript turn (idle_bound={idle_bound}s, '
                            f'last progress at {last_progress_turns} turns): '
                            f'model={model} — cancelling comm_task and killing'
                        )
                        await _cancel_and_reap(comm_task)
                        raise _WatchdogKilled(
                            WatchdogKill(
                                KillRegime.WORKING_IDLE, idle_bound, elapsed, idle_secs=idle_elapsed
                            )
                        )

                    if elapsed >= absolute_cap_secs:
                        logger.warning(
                            f'Working-regime absolute cap reached after {elapsed:.1f}s '
                            f'(cap={absolute_cap_secs}s): model={model} — killing'
                        )
                        await _cancel_and_reap(comm_task)
                        raise _WatchdogKilled(
                            WatchdogKill(KillRegime.ABSOLUTE_CAP, absolute_cap_secs, elapsed)
                        )
                else:
                    # Absolute-ceiling kill — today's exact behavior.  Fires
                    # only when the extension is not engaged: either param is
                    # None, OR seen_turn hasn't latched, OR (transitively) the
                    # transcript never proved readable (B7 conservative degrade).
                    if timeout_seconds is not None and elapsed >= timeout_seconds:
                        logger.warning(
                            f'Absolute ceiling reached after {elapsed:.1f}s '
                            f'(ceiling={timeout_seconds}s): model={model} — killing'
                        )
                        await _cancel_and_reap(comm_task)
                        raise _WatchdogKilled(
                            WatchdogKill(KillRegime.ROLE_CEILING, timeout_seconds, elapsed)
                        )

        except TimeoutError as exc:
            if isinstance(exc, _WatchdogKilled):
                kill = exc.kill
            else:
                # Only a mocked communicate() raises bare: keep its meaning (the role ceiling).
                kill = WatchdogKill(
                    KillRegime.ROLE_CEILING, timeout_seconds, time.monotonic() - watchdog_start
                )
            if transcript is None:
                return await _kill_group_on_flat_timeout(proc, pgid, kill, start_ms, leader_pidfd)
            # Snapshot the process group FIRST — before the SIGTERM — while the
            # wedged children are still alive and their /proc entries readable.
            # This is the sole place where pgid is in scope and the group is
            # guaranteed live; after the kill the snapshot would be empty/stale.
            proc_tree = snapshot_process_group(pgid)
            # Graceful shutdown: SIGTERM first, then SIGKILL after grace period.
            # SIGTERM lets the Claude CLI flush its final JSON output to stdout
            # (including session_id and token counts) before exiting.  It goes
            # to the whole group, so a wrapper leader that dies on TERM without
            # forwarding it (bwrap) does not keep it from the CLI.
            _SIGTERM_GRACE_SECS = 5
            sigterm_process_group(proc, pgid, leader_pidfd=leader_pidfd)
            try:
                stdout, stderr = await asyncio.wait_for(
                    proc.communicate(),
                    timeout=_SIGTERM_GRACE_SECS,
                )
            except TimeoutError:
                # The pipes are still held after the grace period — kill the
                # entire process group (bash → cargo → rustc grandchildren included).
                await terminate_process_group(
                    proc, pgid, grace_secs=_SIGTERM_GRACE_SECS, leader_pidfd=leader_pidfd
                )
                stdout_text = ''
                stderr_text = render_kill_stderr(kill, sigkilled=True)
                logger.warning(
                    f'{stderr_text}: model={model} pgid={pgid} — no stdout produced before kill'
                )
            else:
                stdout_text = stdout.decode() if stdout else ''
                stderr_text = stderr.decode()[-2000:] if stderr else ''
                if stdout_text:
                    logger.info(
                        f'Agent produced {len(stdout_text)} bytes after SIGTERM '
                        f'(first 500): {stdout_text[:500]}'
                    )
                stderr_text = render_kill_stderr(kill, sigkilled=False, cli_stderr=stderr_text)
                # The pipes closed, but a member that ignored TERM without
                # holding them may still run: finish it.
                await terminate_process_group(
                    proc, pgid, grace_secs=_SIGTERM_GRACE_SECS, leader_pidfd=leader_pidfd
                )
            duration_ms = int(time.monotonic() * 1000) - start_ms
            # OFF-LOOP — see the task-3925 INVARIANT block above the poll loop.
            # Site-specific cancellation note: a CancelledError from this
            # to_thread propagates out of the inner try/except into the outer
            # `except asyncio.CancelledError:` below, which cancels comm_task and
            # reaps the process group — the same treatment a cancel landing
            # anywhere else in the outer try receives.  No new leak path.
            # ONE read feeds every stamped signal, as on the normal-exit path.
            killed_records = (
                await asyncio.to_thread(read_transcript_records, config_dir, session_id)
                if (config_dir and session_id)
                else None
            )
            return SubprocessResult(
                stdout=stdout_text,
                stderr=stderr_text,
                returncode=proc.returncode if proc.returncode is not None else 1,
                duration_ms=duration_ms,
                timed_out=kill.regime.is_time_bound,
                failed_mcp_servers=kill.failed_mcp_servers,
                proc_tree=proc_tree,
                transcript_turns=(
                    None if killed_records is None else assistant_turn_count(killed_records)
                ),
                model_id=(
                    None if killed_records is None else detect_transcript_model_id(killed_records)
                ),
                agentic_turns=(
                    None
                    if killed_records is None
                    else _agentic_turns_or_warn(
                        killed_records, since=spawned_at, session_id=session_id
                    )
                ),
            )
    except asyncio.CancelledError:
        # Orchestrator shutdown path: the awaiting task was cancelled. Kill the
        # entire process group (not just the direct child) so cargo/rustc
        # grandchildren are also reaped.
        # Also cancel comm_task (initialised to None above) so the communicate
        # coroutine is not left dangling after the process group is killed.
        if comm_task is not None and not comm_task.done():
            await _cancel_and_reap(comm_task)
        await _terminate_cancelled_group(proc, leader_pidfd=leader_pidfd)
        raise
    finally:
        leader_pidfd_scope.close()

    duration_ms = int(time.monotonic() * 1000) - start_ms

    stderr_text = stderr.decode()[-2000:] if stderr else ''
    if stderr_text:
        logger.info(f'Agent stderr (last 1000): {stderr_text[-1000:]}')
    logger.info(f'Agent exit code: {proc.returncode}')
    stdout_text_for_log = stdout.decode()
    if proc.returncode != 0 and transcript is not None:
        # On a claude failure, dump the full stdout so downstream debugging
        # can see the actual messages array (tool_use blocks, error details)
        # instead of only the truncated result envelope.  Other backends keep
        # the 500-byte excerpt: codex's --json stdout is a whole event stream.
        logger.info(
            f'Agent stdout length: {len(stdout)} bytes (full, returncode={proc.returncode}):\n{stdout_text_for_log}'
        )
    else:
        logger.info(
            f'Agent stdout length: {len(stdout)} bytes, first 500: {stdout_text_for_log[:500]}'
        )

    # Re-read the on-disk transcript ONCE on the normal-exit path and derive
    # every signal below from the same parsed records — no double file I/O
    # (task 2761 amendment):
    #   • transcript_turns — the assistant-turn count surfaced in
    #     classify_agent_failure's diagnostic_detail.  Previously stamped only on
    #     the timeout path, so a normal-exit ENDED_AWAITING_BACKGROUND
    #     classification lost the turn-count signal (carried None); deriving it
    #     from the records we already parse here restores it at zero extra I/O.
    #   • ended_awaiting_background — a run that exited subtype=success but whose
    #     transcript tail launched a still-pending background task (a confirmed
    #     background launch; see detect_ended_awaiting_background for the
    #     contract) silently abandoned the work.  Symmetric to the timeout path's
    #     transcript re-read above; parse_claude_output owns the actual
    #     success→failure downgrade.
    #   • model_id — the exact CLI-served model id, which the caller's alias
    #     cannot tell apart across versions.
    #   • agentic_turns — the round-trips this process made, the quantity
    #     --max-turns bounds (see shared.agentic_turns).
    # All fail safe when the transcript can't be located (records None →
    # transcript_turns None, ended_awaiting_background False, model_id None,
    # agentic_turns None).
    # OFF-LOOP — see the task-3925 INVARIANT block above the poll loop, which is
    # the one place that counts the reads.  This is the largest of them: it
    # parses the FULL record list, and every successful run pays it.
    # Site-specific cancellation note: unlike the others this read sits
    # OUTSIDE both try blocks, so a CancelledError here is NOT caught by the
    # `except asyncio.CancelledError:` handler above and propagates directly.
    # That is safe and needs no asyncio.shield: comm_task has already completed
    # (proc.communicate() returned), so the child has exited and been reaped —
    # there is no process group left to orphan.  The only loss is the
    # transcript-derived enrichment above on a run that is being torn down
    # anyway.
    transcript_records = (
        await asyncio.to_thread(read_transcript_records, config_dir, session_id)
        if (config_dir and session_id)
        else None
    )
    if transcript_records is None:
        transcript_turns = None
        ended_awaiting_background = False
        model_id = None
        agentic_turns = None
    else:
        transcript_turns = assistant_turn_count(transcript_records)
        ended_awaiting_background = detect_ended_awaiting_background(transcript_records)
        model_id = detect_transcript_model_id(transcript_records)
        agentic_turns = _agentic_turns_or_warn(
            transcript_records, since=spawned_at, session_id=session_id
        )

    return SubprocessResult(
        stdout=stdout.decode(),
        stderr=stderr_text,
        returncode=proc.returncode if proc.returncode is not None else 1,
        duration_ms=duration_ms,
        transcript_turns=transcript_turns,
        ended_awaiting_background=ended_awaiting_background,
        model_id=model_id,
        agentic_turns=agentic_turns,
    )


async def invoke_claude_agent(
    prompt: str,
    system_prompt: str,
    cwd: Path,
    model: str = 'opus',
    max_turns: int = 50,
    max_budget_usd: float = 5.0,
    allowed_tools: list[str] | None = None,
    disallowed_tools: list[str] | None = None,
    mcp_config: dict | None = None,
    output_schema: dict | None = None,
    permission_mode: str = 'bypassPermissions',
    effort: str | None = None,
    oauth_token: str | None = None,
    timeout_seconds: float | None = None,
    resume_session_id: str | None = None,
    session_id: str | None = None,
    config_dir: Path | None = None,
    env_overrides: dict[str, str] | None = None,
    spawn_env: dict[str, str] | None = None,
    startup_grace_secs: float = 120.0,
    sandbox_wrap: ArgvWrapper | None = None,
    working_idle_secs: float | None = None,
    absolute_cap_secs: float | None = None,
    strict_mcp_config: bool = False,
    available_tools: list[str] | None = None,
    setting_sources: list[str] | None = None,
    resume_prior_total_cost_usd: float | None = None,
    *,
    endpoint: ClaudeEndpoint | None = None,
    server_error_startup_grace_secs: float | None = None,
    required_mcp_servers: frozenset[str] = frozenset(),
    placement: CgroupPlacement | None = None,
    runner: CliRunner = run_cli_subprocess,
) -> AgentResult:
    """Invoke Claude Code CLI and return structured result.

    *strict_mcp_config*, when True (and an *mcp_config* is set), emits
    ``--strict-mcp-config`` so the invocation is scoped to only *mcp_config*'s
    servers, ignoring the ambient ``.mcp.json`` merge (task 2796, THREAD 2);
    forwarded verbatim to ``build_claude_argv``. Default ``False`` keeps every
    existing caller byte-identical.

    *available_tools*, when not None, is the CLI's built-in tool REGISTRY
    filter (``--tools``): which built-in tools exist at all.  That is a
    different axis from *allowed_tools* (permission allow rules) and
    *disallowed_tools* (deny rules).  Like ``--tools ''`` it does NOT filter
    MCP, so a caller must also pass ``mcp_config=no_mcp_servers_config()``
    with ``strict_mcp_config=True``.  Forwarded verbatim to
    ``build_claude_argv``, which validates it.

    *setting_sources*, when not None, names the settings files the CLI reads
    (``--setting-sources``); ``[]`` reads none, so no ambient permission allow
    rule reaches the call.  Forwarded verbatim to ``build_claude_argv``, which
    validates it.

    *oauth_token*, when set, overrides the Claude CLI's default credentials
    via the ``CLAUDE_CODE_OAUTH_TOKEN`` env var (multi-account failover).

    *resume_session_id*, when set, resumes an existing session via
    ``--resume <id>`` instead of starting a new one.  The system prompt is
    re-passed on resume via ``--system-prompt-file``: it is a
    process-invocation parameter that the session does not carry, so a resumed
    invocation that omits it runs under the stock Claude Code prompt with no
    role charter.  A resumed session therefore gets the CURRENT role prompt —
    see ``build_claude_argv`` for the full rationale and the probed CLI
    behaviour.

    *resume_prior_total_cost_usd* is the ``reported_total_cost_usd`` of the
    result being resumed, so the resumed process is charged only its own
    spend (see ``shared.process_cost``).  Ignored unless *resume_session_id*
    is set.

    *session_id*, when set and *resume_session_id* is not, pre-allocates the
    session UUID via ``--session-id <id>`` so callers can resume the same
    session later (orchestrator crash-recovery sidecar).  Mutually exclusive
    with *resume_session_id* — when both are set, *resume_session_id* wins.

    *env_overrides*, when set, are merged into the subprocess environment.
    Used to point Claude Code at an endpoint via ``ANTHROPIC_BASE_URL``, which
    routes the child through a ``VllmBridge`` unless the overrides turn it off
    (``shared/src/shared/vllm_bridge_route.py::bridge_upstream``).

    *endpoint*, when set, sends the child straight to that Anthropic-protocol
    endpoint (e.g. ``shared.cli_proxy.proxy_endpoint``), with no bridge and
    with the endpoint's client key as its only credential: an inherited
    ``CLAUDE_CODE_OAUTH_TOKEN`` is dropped.  It cannot be combined with
    *oauth_token*, nor with endpoint or credential variables in
    *env_overrides*.

    *spawn_env*, when set, carries ``CLAUDE_SPAWN_*`` spawn-identity vars
    (role/project/task/parent) for the SessionStart hook.  Merged into the
    subprocess environment AFTER *env_overrides* so per-agent spawn identity
    always wins over any inherited ``CLAUDE_SPAWN_*`` value; keys with an
    empty/falsy value are skipped so a blank never clobbers an inherited one.
    Also scrubs any ``CLAUDE_SPAWN_SESSION_ID``/``CLAUDE_SPAWN_LAUNCHER_PID``
    this process itself inherited (e.g. if the orchestrator was itself
    fleet-spawned) — ``session_hooks.hook_session_slug`` prefers an inherited
    ``CLAUDE_SPAWN_SESSION_ID`` outright over reconstructing from
    role/project/task_id, so leaving it in place would collapse every
    spawned agent onto ONE registry record instead of each getting its own.

    *sandbox_wrap*, when set, is handed to *runner* as its ``wrap_argv``, which
    applies it to the built claude argv immediately before the subprocess is
    spawned.  The callable receives the full cmd list
    (e.g. ``['claude', '--print', ...]``) and returns a replacement list (e.g.
    ``['python', '/path/to/landlock_exec.py', '--', 'claude', '--print', ...]``).
    Keeps ``shared`` policy-agnostic: callers supply the confinement closure;
    the subprocess sees the wrapped argv.  Default ``None`` → no wrap (today's
    behavior).

    *working_idle_secs* / *absolute_cap_secs*, when BOTH set, extend the
    working-regime watchdog past *timeout_seconds* while the transcript keeps
    advancing: the subprocess is killed only after no new transcript turn for
    ``max(working_idle_secs, timeout_seconds)``, or at *absolute_cap_secs*,
    whichever comes first.  Default ``None`` for both → no extension,
    *timeout_seconds* stays the hard wall (today's exact behavior).

    *server_error_startup_grace_secs*, when set, lets a session whose
    transcript proves startup completed outlive *startup_grace_secs* up to
    this bound (C5); ``None`` leaves today's behaviour.

    *required_mcp_servers* go on the ``TranscriptWatch``: a connect failure of
    one of them, reported in this process's transcript, ends the run early
    with ``AgentResult.failed_mcp_servers`` set.

    *placement*, when set, is handed to *runner*, which puts the spawned CLI in
    the placement's child cgroup and returns its reading on
    ``AgentResult.cgroup_resources`` (see ``run_cli_subprocess``).

    *runner* spawns the CLI; tests inject one in place of
    ``run_cli_subprocess``.
    """
    return await _invoke_claude(
        prompt=prompt,
        system_prompt=system_prompt,
        cwd=cwd,
        model=model,
        max_turns=max_turns,
        max_budget_usd=max_budget_usd,
        allowed_tools=allowed_tools,
        disallowed_tools=disallowed_tools,
        mcp_config=mcp_config,
        output_schema=output_schema,
        permission_mode=permission_mode,
        effort=effort,
        oauth_token=oauth_token,
        timeout_seconds=timeout_seconds,
        resume_session_id=resume_session_id,
        session_id=session_id,
        config_dir=config_dir,
        env_overrides=env_overrides,
        spawn_env=spawn_env,
        startup_grace_secs=startup_grace_secs,
        sandbox_wrap=sandbox_wrap,
        working_idle_secs=working_idle_secs,
        absolute_cap_secs=absolute_cap_secs,
        strict_mcp_config=strict_mcp_config,
        available_tools=available_tools,
        setting_sources=setting_sources,
        resume_prior_total_cost_usd=resume_prior_total_cost_usd,
        endpoint=endpoint,
        server_error_startup_grace_secs=server_error_startup_grace_secs,
        required_mcp_servers=required_mcp_servers,
        placement=placement,
        runner=runner,
    )
