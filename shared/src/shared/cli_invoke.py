"""Shared Claude CLI invocation with cap-retry and structured output parsing."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import shutil
import tempfile
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any, Protocol

from shared.account_state import ACCOUNT_POOL_BACKENDS, PoolFrozen
from shared.agentic_turns import count_agentic_turns, describe_uncountable_record
from shared.claude_endpoint import ClaudeEndpoint
from shared.cli_result import (
    CliSubtype,
    cli_input_rejection_cause,
    resume_rejection_cause,
)
from shared.cost_store import CapReason
from shared.invocation_outcome import (
    AuthFailed,
    CapHit,
    CliLocalError,
    InvocationOutcome,
    ModelNotFound,
    ServerError,
    ZeroOutputWedge,
    classify_invocation,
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
from shared.process_cost import next_resume_prior
from shared.secret_env import (
    AGENT_CREDENTIAL_VAR,
    AGENT_ENDPOINT_VARS,
    ENDPOINT_BASE_URL_VAR,
    agent_subprocess_env,
    is_secret_env_name,
)
from shared.sysprompt_digest import sysprompt_sha
from shared.transcript import SCHEMA_OUTPUT_TOOL, assistant_turn_count
from shared.usage_gate import AccountVerdict, Decision, UsageGate
from shared.vllm_bridge_route import bridge_upstream
from shared.wait_ledger import SpanKind, waiting
from shared.watchdog_bounds import (
    KillRegime,
    WatchdogKill,
    render_kill_stderr,
    require_non_negative_bound,
    require_startup_extension_covers_grace,
)

# VllmBridge depends on aiohttp, which is not installed in every consumer
# environment (e.g. dashboard's venv).  Tolerate ImportError so that callers
# that never set ANTHROPIC_BASE_URL can still import shared.cli_invoke.
try:
    from shared.vllm_bridge import VllmBridge as _VllmBridgeRuntime
except ImportError:  # pragma: no cover - exercised only when aiohttp absent
    _VllmBridgeRuntime = None

if TYPE_CHECKING:
    from shared.account_reserve import WorkClassSource
    from shared.config_dir import TaskConfigDir
    from shared.cost_store import CostStore
    from shared.vllm_bridge import VllmBridge
else:
    # Re-expose the runtime binding under the public name so callers (and test
    # patchers) can refer to ``shared.cli_invoke.VllmBridge``.  This is the
    # Optional form: ``None`` when aiohttp isn't installed.
    VllmBridge = _VllmBridgeRuntime

# ── Transitional re-exports (S20 β, γ and δ, D8) ────────────────────────────
# These names moved to shared.cli_result, shared.agent_failure,
# shared.transcript and shared.claude_argv (S20 δ).  This block
# keeps each old import path resolving to the identical object while its
# importers are repointed.  shared/tests/test_cli_invoke_layering.py governs
# it: the block's name set, identity, and the shrinking importer allow-list.
# ο3 (task 9898) deletes it.
from shared.agent_failure import AgentFailureClass as AgentFailureClass
from shared.agent_failure import AgentFailureKind as AgentFailureKind
from shared.agent_failure import build_failure_message as build_failure_message
from shared.agent_failure import classify_agent_failure as classify_agent_failure
from shared.claude_argv import apply_spawn_env as apply_spawn_env
from shared.claude_argv import build_claude_argv as build_claude_argv
from shared.claude_argv import claude_binary_spec as claude_binary_spec
from shared.claude_argv import no_mcp_servers_config as no_mcp_servers_config
from shared.claude_argv import require_non_blank_prompt as require_non_blank_prompt
from shared.claude_argv import resolve_claude_binary as resolve_claude_binary
from shared.cli_result import AgentResult as AgentResult
from shared.cli_result import SubprocessResult as SubprocessResult
from shared.cli_result import classify_cap_kill as classify_cap_kill
from shared.cli_result import is_cli_invocation_rejected as is_cli_invocation_rejected
from shared.cli_result import is_resume_rejected as is_resume_rejected
from shared.cli_result import is_server_error_status as is_server_error_status
from shared.cli_result import is_timed_out_with_progress as is_timed_out_with_progress
from shared.cli_result import is_zero_output_timeout as is_zero_output_timeout
from shared.cli_result import parse_claude_cli_output as parse_claude_cli_output
from shared.cli_result import parse_claude_output as parse_claude_output
from shared.transcript import TranscriptEvidence as TranscriptEvidence
from shared.transcript import count_transcript_turns as count_transcript_turns
from shared.transcript import detect_ended_awaiting_background as detect_ended_awaiting_background
from shared.transcript import detect_resumable_progress as detect_resumable_progress
from shared.transcript import detect_transcript_model_id as detect_transcript_model_id
from shared.transcript import (
    ended_awaiting_background_for_session as ended_awaiting_background_for_session,
)
from shared.transcript import note_unreadable_transcript as note_unreadable_transcript
from shared.transcript import read_transcript_records as read_transcript_records
from shared.transcript import resumable_progress_for_session as resumable_progress_for_session
from shared.transcript import startup_complete_for_session as startup_complete_for_session
from shared.transcript import transcript_evidence as transcript_evidence
from shared.transcript import transcript_evidence_for_session as transcript_evidence_for_session
from shared.transcript import transcript_exists as transcript_exists
from shared.transcript import transcript_model_id_for_session as transcript_model_id_for_session

BUDGET_EXHAUSTED_SUBTYPE = CliSubtype.ERROR_MAX_BUDGET_USD
_SCHEMA_OUTPUT_TOOL = SCHEMA_OUTPUT_TOOL
# ── End of transitional re-exports ──────────────────────────────────────────

logger = logging.getLogger(__name__)

_CAP_HIT_COOLDOWN_SECS = 5.0
_MAX_CAP_COOLDOWN_SECS = 300.0


def _spends_leased_account(backend: str, invoke_kwargs: Mapping[str, Any]) -> bool:
    """Whether this invocation authenticates with the leased pool account, so its caps and 401/403s are that account's.

    A claude invocation sent to an explicit endpoint (``endpoint=``, or an
    AGENT_ENDPOINT_VARS key in ``env_overrides``) presents that endpoint's
    credential, not the leased account's. pi is never route-checked: it
    presents the leased token as ANTHROPIC_OAUTH_TOKEN and is not known to
    honour the endpoint variables, so its verdicts stay the account's.
    """
    if backend != 'claude':
        return backend in ACCOUNT_POOL_BACKENDS
    return invoke_kwargs.get('endpoint') is None and AGENT_ENDPOINT_VARS.isdisjoint(
        invoke_kwargs.get('env_overrides') or {},
    )


@dataclass
class _UnleasedSlot:
    """The slot an invocation that spends no pool account runs in.

    It leases nothing and presents no token, so the pool has nothing to learn
    from it: no verdict settles a pool account, and no failure is a pool
    account's cap. Its account name is empty, as on the ungated path: no pool
    account was spent, and the invocation's backend says whose credential was.
    Its spend is still the run's, so entering checks the gate's session budget
    and ``confirm`` adds its cost to the gate's tally. Like ``InvokeSlot`` it
    carries one verdict: once ``confirm`` or ``report`` has run, a later
    ``confirm`` adds nothing, so a completion arm may confirm unconditionally.
    """

    gate: UsageGate = field(repr=False)
    account_name: str = ''
    token: None = None
    lease: None = None
    _settled: bool = field(default=False, init=False, repr=False)

    @classmethod
    def within_session_budget(cls, gate: UsageGate) -> contextlib.nullcontext[_UnleasedSlot]:
        gate.check_session_budget()
        return contextlib.nullcontext(cls(gate))

    def confirm(self, cost_usd: float = 0.0) -> None:
        if self._settled:
            return
        self._settled = True
        self.gate.on_agent_complete(cost_usd)

    def report(self, outcome: InvocationOutcome) -> None:
        self._settled = True

    def detect_cap_hit(self, stderr: str, output: str, backend: str = 'claude') -> bool:
        return False


# Bounded retry budget for a pre-turn CLI rejection (task 3143 / esc-3118-1):
# the CLI exited on argument validation before contacting the API, so nothing
# was billed and no work was lost — a free retry.  ONE is deliberate: any
# SECOND consecutive rejection is deterministic (a genuinely blank prompt, a
# broken argv, a wrapper that never pipes stdin) and must reach a human via the
# normal steward/escalation path instead of looping.
#
# NOTE (task 3147): this was originally written when a single rejection was
# thought to be MOST likely a transient race delivering the prompt to the
# child's stdin.  That race was subsequently confirmed by reproduction AND
# structurally closed on BOTH runners — the payload is now pre-materialized
# into an fd before execve (see _materialize_stdin), so a stalled event loop
# can no longer starve the child.  A rejection reaching here is therefore now
# much more likely to be the DETERMINISTIC kind.  The retry is retained as a
# backstop for those genuinely deterministic causes, which 3147 does not make
# impossible — it is no longer the race mitigation it was written to be.
_MAX_CLI_INPUT_REJECTED_RETRIES = 1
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
DEFAULT_CAP_WAIT_SANITY_SECS = 14 * 86400  # 14 days: outer sanity bound for patient cap waits
_CAP_WAIT_LOG_INTERVAL_SECS = 600.0  # emit at most one cap_wait log per ~10 min

CAP_HIT_RESUME_PROMPT = (
    'Your previous run was interrupted by a usage limit. '
    'Continue where you left off and complete your task.'
)
# Prompt sent to a session that the orchestrator is resuming after a crash.
# Kept separate from its siblings because the cause differs (orchestrator
# restart, not a usage-cap interrupt or a watchdog kill) and the agent message
# should stay a short crash-recovery continuation prompt rather than mentioning usage limits.
CRASH_RECOVERY_RESUME_PROMPT = (
    'You were interrupted by an orchestrator restart. '
    'Re-check your working context (plan.json if present) and current '
    'git/worktree state, then continue where you left off. '
    'Any escalation you filed before the restart may have been auto-dismissed '
    'as stale — re-raise it if it is still relevant.'
)
# Prompt sent to a session the orchestrator resumes after its own watchdog
# killed it mid-progress (the workflow's is_timed_out_with_progress path).
# Kept separate from CRASH_RECOVERY_RESUME_PROMPT because no restart happened.
PROGRESS_TIMEOUT_RESUME_PROMPT = (
    'Your previous run was stopped at an orchestrator time limit while you '
    'were still making progress: it reached the wall-clock cap for a single '
    'invocation, or went too long without a new turn (a long-running '
    'foreground command can cause this). '
    'This was not an orchestrator restart, so no escalation you filed was '
    'auto-dismissed; do not re-raise one. '
    'Your branch may have been rebased onto main since you stopped, with any '
    'uncommitted work first saved as a WIP commit, so check git status and '
    'git log, then continue where you left off.'
)

# The NON_CAP_CLI_ERROR_MARKERS table and its _is_non_cap_cli_error scanner
# that used to live here have moved to shared.invocation_outcome (task
# W4-beta single-source collapse); this module now consumes the verdict
# indirectly via classify_invocation's CliLocalError variant.

# A caller's prompt source, awaited with no arguments for the prompt to send
# NOW.  It returns None to decline: the work the prompt asks for is no longer
# needed.  See invoke_with_cap_retry's *rebuild_prompt*.
PromptBuilder = Callable[[], Awaitable[str | None]]


__all__ = [
    'BUDGET_EXHAUSTED_SUBTYPE',  # transitional alias; ο3 (task 9898) deletes it
    'CAP_HIT_RESUME_PROMPT',
    'CRASH_RECOVERY_RESUME_PROMPT',
    'PROGRESS_TIMEOUT_RESUME_PROMPT',
    'AllAccountsCappedException',
    'PromptBuilder',
    'invoke_claude_agent',
    'invoke_with_cap_retry',
]


class AllAccountsCappedException(Exception):
    """Raised when an invocation's cap patience runs out.

    Three bounds share this exception, all raised through one log-and-raise
    choke point inside ``invoke_with_cap_retry``:
    - the wall-clock ``cap_wait_sanity_secs`` deadline (default 14 days)
      reached in the cap-retry loop,
    - the same deadline spent parked in the gate on a pool with no admissible
      account, chained ``from`` the gate's ``PoolFrozen``, and
    - the count-based ``max_cap_retries`` bound, when the caller opts in.

    Attributes:
    - ``retries``: number of consecutive cap hits before giving up
    - ``elapsed_secs``: wall-clock seconds elapsed since the call started
    - ``label``: caller label from invoke_with_cap_retry (e.g. "Task 7 [impl]")
    - ``pool_frozen``: the gate's ``PoolFrozen`` when the deadline was spent
      parked, else ``None``.  It says which accounts were capped and which
      AUTH_FAILED, and the message is built from it, because a pool frozen on
      rejected credentials is not a cap and will not clear at a reset; nor is
      a caller refused the allowance reserve (``pool_frozen.reserved_account``
      set), whose message names the reserve and its release time instead.
    """

    def __init__(
        self,
        retries: int,
        elapsed_secs: float,
        label: str,
        *,
        pool_frozen: PoolFrozen | None = None,
    ) -> None:
        self.retries = retries
        self.elapsed_secs = elapsed_secs
        self.label = label
        self.pool_frozen = pool_frozen
        spent = f'after {retries} retries ({elapsed_secs:.1f}s elapsed)'
        if pool_frozen is None:
            message = f'{label}: all accounts capped {spent}'
        elif pool_frozen.reserved_account is not None:
            message = f'{label}: {pool_frozen} (patience spent waiting {spent})'
        else:
            message = f'{label}: cap-wait deadline spent parked {spent} — {pool_frozen}'
        super().__init__(message)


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


def _should_retry_cli_input_rejected(result: AgentResult, retries_used: int) -> bool:
    """The SINGLE definition of the pre-turn-rejection retry policy.

    Called by both ``invoke_with_cap_retry`` dispatch sites — the gated
    ``while True`` loop and the ``usage_gate is None`` fast path — so the
    ceiling can never drift between them.
    """
    return is_cli_invocation_rejected(result) and retries_used < _MAX_CLI_INPUT_REJECTED_RETRIES


def _backend_window_wait_secs(resets_at: datetime | None, hits: int, now: datetime) -> float:
    """Seconds to wait out a non-pool backend's cap window: the cooldown
    doubling per consecutive hit, or until *resets_at* when that is later. The
    floor holds when a named reset has already passed, so a backend that keeps
    naming it is never redispatched back to back."""
    backoff = min(_CAP_HIT_COOLDOWN_SECS * 2 ** (hits - 1), _MAX_CAP_COOLDOWN_SECS)
    if resets_at is None:
        return backoff
    return max(backoff, (resets_at - now).total_seconds())


def _reset_for_fresh_retry(invoke_kwargs: dict[str, Any], original_prompt: str) -> None:
    """Switch the retry loop to a fresh (non-resume) invocation.

    Drops the resume session and its prior total, restores the real task
    prompt, and regenerates a pre-allocated session_id *when one was set* — the
    prior failed attempt may have already committed that UUID to disk, and
    reusing it on a fresh `--session-id` makes the CLI exit instantly with
    'Session ID … is already in use' (the 2026-05-26 reify-3604 wedge).
    Callers that pass no session_id keep none.
    """
    invoke_kwargs.pop('resume_session_id', None)
    invoke_kwargs.pop('resume_prior_total_cost_usd', None)
    invoke_kwargs['prompt'] = original_prompt
    if invoke_kwargs.get('session_id'):
        invoke_kwargs['session_id'] = str(uuid.uuid4())


def _dispatched_session_id(invoke_kwargs: Mapping[str, Any]) -> str | None:
    """The session the next attempt runs, or None when it carries no id.

    Mirrors ``build_claude_argv``: ``--resume <resume_session_id>`` wins over
    ``--session-id <session_id>``.
    """
    return invoke_kwargs.get('resume_session_id') or invoke_kwargs.get('session_id') or None


def _announce_session_start(
    on_session_start: Callable[[str], None] | None, invoke_kwargs: Mapping[str, Any],
) -> None:
    session_id = _dispatched_session_id(invoke_kwargs)
    if on_session_start is not None and session_id is not None:
        on_session_start(session_id)


async def _consult_prompt_builder(
    build_prompt: PromptBuilder, invoke_kwargs: dict[str, Any], label: str,
) -> bool:
    """Ask the caller's builder for the prompt of the re-dispatch about to run.

    Returns False when the builder declines (None).  Otherwise a FRESH
    re-dispatch sends the built string, while a resumed one discards it and
    keeps its continuation prompt.  A builder that raises or builds a blank
    prompt is logged, and the re-dispatch keeps the prompt already in place:
    for a fresh one, the original that ``_reset_for_fresh_retry`` restored.
    """
    try:
        built = await build_prompt()
        if built is None:
            logger.warning(
                f'{label}: prompt builder declined the retry — work no longer '
                f'needed; returning the last attempt unretried',
            )
            return False
        if not invoke_kwargs.get('resume_session_id'):
            require_non_blank_prompt(built, context=f'{label} prompt builder')
            invoke_kwargs['prompt'] = built
    except Exception:
        logger.warning(
            f'{label}: prompt builder failed — re-dispatching without a rebuilt prompt',
            exc_info=True,
        )
    return True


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
    ) -> SubprocessResult: ...


@dataclass(frozen=True, kw_only=True)
class _DispatchedAttempt:
    """What one dispatched attempt's invocations row records about it.

    Each dispatched attempt gets one frozen record and exactly one row, and
    the row describes that attempt alone, so no field can outlive its attempt:
    even the ceilings it is classified against are the ones it ran under.
    """

    started_at: str
    completed_at: str
    account_name: str
    budget_usd: float | None
    max_turns: int | None
    account_capped: bool = False
    resumed: bool = False
    sysprompt_sha: str | None = None


async def _save_attempt_row(
    cost_store: CostStore,
    *,
    result: AgentResult,
    attempt: _DispatchedAttempt,
    run_id: str,
    task_id: str,
    project_id: str,
    model: str,
    role: str,
    backend: str,
) -> None:
    """Write *attempt*'s invocations row; a store failure is logged, never raised."""
    # 'account' outranks a ceiling reason: a usage cap ends the run before any
    # configured ceiling could have been reached.  `model` stays
    # the caller's lineage alias so existing GROUP BY model consumers
    # (dashboard/src/dashboard/data/model_role.py, orchestrator digest) are
    # unaffected; the exact served version goes in `model_id` beside it.
    ceiling_reason = classify_cap_kill(
        result, budget_usd=attempt.budget_usd, max_turns=attempt.max_turns, backend=backend,
    )
    capped_reason = CapReason.ACCOUNT if attempt.account_capped else ceiling_reason
    try:
        await cost_store.save_invocation(
            run_id=run_id,
            task_id=task_id or None,
            project_id=project_id,
            account_name=attempt.account_name,
            model=model,
            role=role,
            cost_usd=result.cost_usd,
            input_tokens=result.input_tokens,
            output_tokens=result.output_tokens,
            cache_read_tokens=result.cache_read_tokens,
            cache_create_tokens=result.cache_create_tokens,
            duration_ms=result.duration_ms,
            capped=capped_reason is not None,
            capped_reason=capped_reason,
            model_id=result.model_id,
            started_at=attempt.started_at,
            completed_at=attempt.completed_at,
            resumed=attempt.resumed,
            session_id=result.session_id,
            sysprompt_sha=attempt.sysprompt_sha,
        )
    except Exception:
        logger.warning('Failed to save invocation cost', exc_info=True)


# ── The retry decision table (S20 C7) ───────────────────────────────────────
#
# invoke_with_cap_retry is an executor over `decide`: each attempt's one
# Decision (from the slot's observe, or the ungated classification), the facts
# the executor measured about the attempt, and the caller's policy map to ONE
# Step. decide is pure: it reads no clock and touches no gate, so every row is
# testable as a table (shared/tests/test_cap_retry_decision_table.py).


@dataclass(frozen=True)
class RetryClock:
    """The two clocks the retry loop reads: ``monotonic`` for patience, ``sleep`` for waits.

    :meth:`system` looks both up when it is called, so a test that patches
    ``asyncio.sleep`` or ``time.monotonic`` is still honoured by a default clock.
    """

    monotonic: Callable[[], float]
    sleep: Callable[[float], Awaitable[None]]

    @classmethod
    def system(cls) -> RetryClock:
        return cls(monotonic=time.monotonic, sleep=asyncio.sleep)


@dataclass(frozen=True, kw_only=True)
class RetryPolicy:
    """The caller's retry policy, fixed for one ``invoke_with_cap_retry`` call."""

    resume_on_cap_hit: bool
    cap_wait_sanity_secs: float | None
    max_cap_retries: int | None
    num_accounts: int


@dataclass(frozen=True, kw_only=True)
class AttemptFacts:
    """What the executor measured about one dispatched attempt.

    ``leases_account`` is ``_spends_leased_account``'s verdict for the call;
    ``armed`` is whether this attempt ran a resume; ``cap_hits`` counts the cap
    hits before it; ``elapsed_secs`` is measured from call start and
    ``observed_at`` is the wall-clock time a backend's reset is compared with.
    """

    result: AgentResult
    backend: str
    gated: bool
    leases_account: bool
    armed: bool
    cli_rejections_used: int
    cap_hits: int
    elapsed_secs: float
    observed_at: datetime


class FreshReason(StrEnum):
    """Why a retry starts fresh; the executor's side effects key on it."""

    AUTH_FAILOVER = 'auth_failover'
    CLI_REJECTION = 'cli_rejection'
    WEDGED_RESUME = 'wedged_resume'
    RESUME_REJECTED = 'resume_rejected'


class Then(StrEnum):
    """What a cap wait re-dispatches once it is over."""

    FRESH = 'fresh'
    RESUME_IF_ELIGIBLE = 'resume_if_eligible'


@dataclass(frozen=True)
class Return:
    """Return this attempt's result to the caller."""


@dataclass(frozen=True)
class RetryFresh:
    """Re-dispatch now, fresh, for *reason*."""

    reason: FreshReason


@dataclass(frozen=True)
class Wait:
    """Wait *seconds* out, carry *cap_hits* forward, then re-dispatch per *then*."""

    seconds: float
    then: Then
    cap_hits: int


@dataclass(frozen=True)
class GiveUp:
    """The caller's cap patience is spent; *why* names the bound."""

    why: str
    cap_hits: int
    elapsed_secs: float


Step = Return | RetryFresh | Wait | GiveUp


def _pool_cooldown_secs(hits: int, num_accounts: int) -> float:
    """The pool cooldown after *hits* consecutive cap hits: doubles per full cycle, capped.

    The doublings are clamped well past the cap, so a huge hit count cannot
    overflow the float conversion.
    """
    full_cycles = min((hits - 1) // max(num_accounts, 1), 32)
    return min(_CAP_HIT_COOLDOWN_SECS * 2**full_cycles, _MAX_CAP_COOLDOWN_SECS)


def _patience_spent(hits: int, elapsed: float, policy: RetryPolicy) -> str | None:
    """The spent bound, named, or None: the count bound first, then the wall clock."""
    if policy.max_cap_retries is not None and hits >= policy.max_cap_retries:
        return f'max cap-retries bound ({policy.max_cap_retries}) reached after {hits} retries'
    if policy.cap_wait_sanity_secs is not None and elapsed > policy.cap_wait_sanity_secs:
        return (
            f'cap-wait sanity bound exceeded after {elapsed:.1f}s '
            f'({hits} retries, {policy.num_accounts} account(s))'
        )
    return None


def _wait_or_give_up(seconds: float, then: Then, hits: int, attempt: AttemptFacts, policy: RetryPolicy) -> Step:
    why = _patience_spent(hits, attempt.elapsed_secs, policy)
    if why is not None:
        return GiveUp(why=why, cap_hits=hits, elapsed_secs=attempt.elapsed_secs)
    return Wait(seconds=seconds, then=then, cap_hits=hits)


def decide(decision: Decision, attempt: AttemptFacts, policy: RetryPolicy) -> Step:
    """The one Step for one attempt; the first matching row wins (S20 C7)."""
    outcome, verdict, result = decision.outcome, decision.verdict, attempt.result
    # M: a required MCP server failed to connect; the caller owns resuming the session.
    if result.failed_mcp_servers:
        return Return()
    # 0: a 401/403 on a call that spent no pool account rejects another credential.
    if isinstance(outcome, AuthFailed) and not attempt.leases_account:
        return Return()
    # 1: the leased account's credential was rejected; fail over.
    if verdict is AccountVerdict.AUTH_FAILED:
        return RetryFresh(FreshReason.AUTH_FAILOVER)
    # 2: a missing model fails the same way on every account.
    if isinstance(outcome, ModelNotFound):
        return Return()
    # 3: the CLI rejected the call before any model turn; one free fresh retry.
    if (
        is_cli_invocation_rejected(result)
        and attempt.cli_rejections_used < _MAX_CLI_INPUT_REJECTED_RETRIES
    ):
        return RetryFresh(FreshReason.CLI_REJECTION)
    # 4: a resume that wedged with no output; re-resuming it repeats the hang.
    if isinstance(outcome, ZeroOutputWedge) and attempt.armed:
        return RetryFresh(FreshReason.WEDGED_RESUME)
    # 5: a backend's own cap on a call that spends no pool account; wait its window.
    if attempt.gated and isinstance(outcome, CapHit) and not attempt.leases_account:
        hits = attempt.cap_hits + 1
        seconds = _backend_window_wait_secs(outcome.resets_at, hits, attempt.observed_at)
        return _wait_or_give_up(seconds, Then.FRESH, hits, attempt, policy)
    # 6: the leased account is capped; cool down, then resume if eligible.
    if verdict is AccountVerdict.CAPPED:
        hits = attempt.cap_hits + 1
        seconds = _pool_cooldown_secs(hits, policy.num_accounts)
        return _wait_or_give_up(seconds, Then.RESUME_IF_ELIGIBLE, hits, attempt, policy)
    # 7: a provider 5xx is not account-scoped; failing over adds load.
    if isinstance(outcome, ServerError):
        return Return()
    # 8: a resume that timed out having made progress; the caller re-resumes it.
    if attempt.armed and is_timed_out_with_progress(result):
        return Return()
    # 9: the CLI refused the armed resume before any model turn; nothing to keep.
    if attempt.armed and is_resume_rejected(result):
        return RetryFresh(FreshReason.RESUME_REJECTED)
    # 10: served, an unattributed cap, a near-cap failure, anything else.
    return Return()


async def invoke_with_cap_retry(
    usage_gate: UsageGate | None,
    label: str,
    *,
    config_dir: TaskConfigDir | None = None,
    cost_store: CostStore | None = None,
    run_id: str = '',
    task_id: str = '',
    project_id: str = '',
    role: str = '',
    cap_wait_sanity_secs: float | None = DEFAULT_CAP_WAIT_SANITY_SECS,
    max_cap_retries: int | None = None,
    rebuild_prompt: PromptBuilder | None = None,
    resume_delivers_prompt: bool = False,
    resume_prompt: str | None = None,
    resume_on_cap_hit: bool = True,
    invoke_fn: Callable[..., Awaitable[AgentResult]] | None = None,
    backend: str = 'claude',
    park_on_frozen_pool: bool = True,
    work_class: WorkClassSource | None = None,
    on_session_start: Callable[[str], None] | None = None,
    **invoke_kwargs,
) -> AgentResult:
    """Invoke an agent, retrying on usage-cap hits with account failover.

    Uses exponential backoff: the first pass through all accounts uses the
    base cooldown (5 s).  After each full cycle through every account, the
    cooldown doubles, capped at ``_MAX_CAP_COOLDOWN_SECS`` (300 s).

    On cap hit, if the capped invocation produced a ``session_id``, the
    retry resumes that session via ``--resume`` instead of starting fresh,
    unless the caller passes ``resume_on_cap_hit=False``.
    This preserves all agent progress (tool calls, reasoning) across
    account switches.  Only a resume the CLI rejected before any model turn
    (``is_resume_rejected``) falls back to a fresh invocation with the
    original (or rebuilt) prompt; any other resumed non-success is returned
    like a fresh invocation's result (task 5579).

    Resume eligibility is a TWO-PART rule, and both parts require a
    *config_dir* (without one there is no correct place to glob for the
    transcript, so nothing can be proven and the resume proceeds unchecked):

    1. REACHABLE — a Claude CLI session is a local JSONL file at
       ``<config_dir>/projects/*/<session_id>.jsonl`` and ``--resume`` replays
       it, so a session whose transcript is gone resumes into an effectively
       empty one (``transcript_exists``).
    2. NON-EMPTY — the transcript must record work to CONTINUE: at least one
       assistant tool call, or more than one assistant turn
       (``resumable_progress_for_session``).  Otherwise
       ``CAP_HIT_RESUME_PROMPT`` ("continue where you left off") would point
       at nowhere.

    Failing either part retries FRESH, which sends the real task prompt.
    Both guards fire only on affirmative proof; every ambiguous or unreadable
    transcript resumes, because a wrong downgrade discards real agent work.
    The specific reason is named in the cap-hit warning (``resume_or_fresh``).

    *cap_wait_sanity_secs* is the outer wall-clock bound for cap patience,
    measured from call start.  It bounds the cap-retry loop and, through the
    time left on it, the gate's park on a pool with no admissible account.
    Once it is spent ``AllAccountsCappedException`` is raised so the caller
    can escalate.  Defaults to 14 days (``DEFAULT_CAP_WAIT_SANITY_SECS``).
    Pass ``None`` to wait indefinitely.  A caller that must not wait that
    long passes its own bound, and names and justifies it beside the call.
    A caller-side ``asyncio.wait_for`` is no substitute, because it cannot
    tell a frozen pool from a slow agent.

    *max_cap_retries* is an optional count-based sibling of
    *cap_wait_sanity_secs*: when the number of consecutive cap hits reaches
    this value, ``AllAccountsCappedException`` is raised (same exception as
    the time-based bound) before the next cooldown sleep.  Defaults to
    ``None``, which preserves the existing patient, count-unbounded wait —
    only *cap_wait_sanity_secs* bounds the retry loop.

    *park_on_frozen_pool* governs the gate's own park when NO account is
    admissible (every one capped or AUTH_FAILED, or a scoped model exhausted
    everywhere).  ``True`` (the default) parks within *cap_wait_sanity_secs*;
    a park that spends it raises ``AllAccountsCappedException`` chained
    ``from`` the gate's ``usage_gate.PoolFrozen`` and carrying it as
    ``pool_frozen``: the snapshot of which accounts were capped and which
    auth-failed.  ``False`` refuses
    to park and lets ``PoolFrozen`` propagate unconverted, for a caller that
    must defer rather than wait and must tell a cap from rejected
    credentials, which will not clear at a reset (task 6042).

    An invocation that spends no pool account (``_spends_leased_account``)
    takes no pool slot: it never parks on, leases from or waits behind the
    pool, and is dispatched with ``oauth_token=None``. Its own backend's cap
    window is still waited out within *cap_wait_sanity_secs*. It still counts
    toward and is stopped by ``usage_cap.session_budget_usd``: the gate's
    budget check runs before each of its dispatches, and its confirmed cost
    joins the gate's tally.

    *work_class* is the caller's class for the allowance reserve
    (plans/allowance-reserve-by-account-prd.md §6.1): a ``WorkClass`` or a
    function returning one, forwarded to ``usage_gate.invoke_slot`` only when
    given, so a gate or double that knows nothing of it is called as before.
    ``None`` is background work, recorded as unclassified. A wait on the
    reserve happens inside the gate's park, so it counts nothing toward
    *max_cap_retries*, and a spent park allowance names the reserve and its
    release time rather than a cap.

    Only FAILED results are offered to the cap detector.
    ``UsageGate.detect_cap_hit`` classifies a synthetic ``success=False``
    result, so a successful reply that merely QUOTES a banner would read as a
    cap and bench a healthy account (task 6042).  A genuine cap under
    ``--output-format json`` always arrives with ``is_error`` true at exit 1
    (measured, task 6213), so it fails here; the one exception is a salvaged
    structured payload, which is finished work and is returned.  A successful
    run's near-cap annotation is therefore not recorded (task 7334).

    *rebuild_prompt*, when provided, is a ``PromptBuilder`` awaited with no
    arguments immediately before EVERY re-dispatch — whatever triggered it
    (cap hit, auth failure, wedge, failed resume, pre-turn CLI rejection) —
    and never before the first dispatch, which sends ``prompt`` as the caller
    built it, before any slot wait.  It runs after the cooldown and inside
    the next acquired slot, so what it builds reflects the caller's state at
    dispatch time, not at the start of a long cap wait, and its cost is paid
    while holding that slot.  A FRESH re-dispatch sends the built string; a
    resumed one keeps ``CAP_HIT_RESUME_PROMPT``, so there the builder runs
    only for its decline answer and its string is discarded — a builder
    should decide whether to decline before it builds.  Returning ``None``
    cancels the retry: no further dispatch is made and the last attempt's
    result is returned with ``retry_aborted=True`` and ``success=False``.  A
    builder that raises or builds a blank prompt is logged and the retry
    proceeds on the original prompt rather than aborting the loop.  Defaults
    to ``None``: fresh retries replay the original prompt unchanged.

    *resume_delivers_prompt*, when ``True``, delivers the caller's real
    ``prompt`` on a caller-initiated resume (``resume_session_id`` pre-set
    before the first invocation) instead of overwriting it with
    ``CRASH_RECOVERY_RESUME_PROMPT``.  This is for a *live continuation*,
    where the resumed session must receive NEW content it has not seen yet
    (e.g. the steward's per-escalation continuation prompt).  Defaults to
    ``False``, which preserves the crash-recovery contract used by
    ``workflow._invoke``: a crash-recovered session already holds the full
    task context, so the short crash-recovery continuation prompt is sufficient
    and the real prompt is kept only as ``original_prompt`` for fresh-fallback.

    *resume_prompt* is the continuation a caller-initiated resume's first
    dispatch sends in place of ``prompt``; ``None`` (the default) means
    ``CRASH_RECOVERY_RESUME_PROMPT``.  It is consulted only when
    ``resume_session_id`` is preset, ``prompt`` is still kept as
    ``original_prompt`` for fresh-fallback, and it is mutually exclusive with
    *resume_delivers_prompt* (passing both raises ``ValueError``).

    *resume_on_cap_hit*, when ``True`` (the default), applies the two-part
    resume rule above.  ``False`` makes every cap-hit re-dispatch fresh, for
    a stateless caller whose retry would preserve nothing worth keeping.  It
    governs only the loop's own cap-hit re-arm: the first dispatch still
    honours a preset ``resume_session_id`` (crash recovery); every cap-hit
    re-dispatch is fresh.

    *on_session_start*, when given, is called synchronously immediately
    before EVERY dispatched attempt, with the session that attempt runs
    (``resume_session_id``, else ``session_id``, as read at dispatch).  It is
    never called while the call waits in the gate, and it is skipped for an
    attempt that carries no session id.  An exception from it propagates, and
    that attempt is not dispatched.

    *label* identifies the caller in log messages (e.g. "Review checkpoint
    [<review_id>]", "Task 7 [implementer]").

    When *cost_store* is provided, every dispatched attempt, including a
    superseded one and one followed by a raise, is recorded as its own row via
    ``save_invocation()`` only.  Account events belong to the gate, which
    writes them to its own cost store, so give the gate the same store
    (``shared/src/shared/usage_gate.py::UsageGate._write_cost_event``).

    All keyword arguments are forwarded to ``invoke_claude_agent()``.  When a
    custom *invoke_fn* is supplied, it additionally receives *backend*
    (multi-backend reconnect, PRD harness-backend-reconnect-pi T1) — the
    default ``invoke_claude_agent`` path never does, since it has no
    ``backend`` parameter.

    A pre-turn CLI REJECTION (``is_cli_invocation_rejected``: the prompt never
    reached the child's stdin, so the CLI exited on argument validation before
    contacting the API) is retried FRESH at most
    ``_MAX_CLI_INPUT_REJECTED_RETRIES`` (1) time — nothing was billed and no
    transcript exists, so the retry is free and loses nothing.  The branch sits
    ABOVE the heuristic cap safety-net deliberately: the CLI's stdin wait is
    only 3s, so a fast-exit rejection falls inside that net's sub-5s window and
    would otherwise be converted into a synthetic cap hit, churning the whole
    account pool for a local argument error the API never saw.  Once the budget
    is spent the failed result is returned unchanged for normal steward
    handling — a second consecutive rejection is deterministic, not a glitch.

    A result carrying ``failed_mcp_servers`` (the watchdog ended the run on a
    required MCP server's connect failure) is returned after its one dispatch,
    ahead of every classifier branch: the caller resumes that session itself.
    """
    model = invoke_kwargs.get('model', 'opus')
    original_prompt = invoke_kwargs.get('prompt', '')
    # Caller-initiated resume contract: when the caller pre-sets resume_session_id
    # (e.g. orchestrator crash recovery), they pass the real task prompt as `prompt`
    # so that `original_prompt` captures it for fresh-fallback restoration.  We
    # immediately overwrite `invoke_kwargs['prompt']` with the continuation named by
    # `resume_prompt` (CRASH_RECOVERY_RESUME_PROMPT when None) so the first
    # subprocess invocation uses the short continuation string.  The
    # resume-rejection branch (below) then correctly restores `original_prompt`
    # (the real task prompt) for any subsequent fresh invocation.
    # `resume_delivers_prompt` opts a live-continuation caller (the steward) out of
    # this swap: its resumed session must receive the real prompt, not a short
    # continuation prompt.
    if resume_delivers_prompt and resume_prompt is not None:
        raise ValueError(
            f'{label}: resume_delivers_prompt and resume_prompt are mutually '
            "exclusive: resume_delivers_prompt sends the caller's prompt, "
            'resume_prompt names a continuation in its place'
        )
    if resume_prompt is not None:
        require_non_blank_prompt(resume_prompt, context=f'{label} resume_prompt')
    if invoke_kwargs.get('resume_session_id'):
        # ONE exception type for "blank prompt" (task 3143 amendment): this
        # branch used to raise its own hand-rolled TypeError, so the SAME
        # caller bug surfaced as TypeError or ValueError depending on an
        # unrelated flag — a caller defending against it had to catch both.
        # Delegating also fixes the None shape: `original_prompt` is
        # `invoke_kwargs.get('prompt', '')`, so an explicitly-passed
        # `prompt=None` used to die on `None.strip()` with an incidental
        # AttributeError instead of this deliberate, well-messaged raise —
        # precisely the shape the guard exists to catch loudly.  The
        # resume-specific rationale rides along as `detail` so nothing is lost.
        require_non_blank_prompt(
            original_prompt,
            context=f'{label} (resume_session_id set)',
            detail=(
                'On a resume invocation the prompt is the real task context '
                'kept for fresh-fallback recovery if the resume fails; passing '
                'an empty or missing prompt silently corrupts that fallback.'
            ),
        )
        if not resume_delivers_prompt:
            invoke_kwargs['prompt'] = (
                CRASH_RECOVERY_RESUME_PROMPT if resume_prompt is None else resume_prompt
            )
    else:
        # Non-resume invocation: the prompt IS the whole request, so a blank one
        # is always a caller bug.  Raised here — before any invoke_slot is
        # acquired — so a blank prompt never consumes an account slot, never
        # burns a dispatch, and never reaches the CLI as an opaque argument
        # error (esc-3118-1).  Same guard, same exception type as the resume
        # branch above; only the context/detail differ, since that branch
        # legitimately overwrites `prompt` with a short continuation string.
        require_non_blank_prompt(invoke_kwargs.get('prompt'), context=f'{label}')
    consecutive_cap_hits = 0
    cli_input_rejected_retries = 0
    num_accounts = max(usage_gate.account_count, 1) if usage_gate else 1
    retry_start = time.monotonic()
    cap_wait_deadline = None if cap_wait_sanity_secs is None else retry_start + cap_wait_sanity_secs
    last_cap_wait_log_at: float | None = None

    def _cap_patience_spent(
        why: str, hits: int, elapsed: float, *, pool_frozen: PoolFrozen | None = None,
    ) -> AllAccountsCappedException:
        """Log why this call's cap patience ran out; return the exception saying so."""
        logger.error(f'{label}: {why}')
        return AllAccountsCappedException(
            retries=hits, elapsed_secs=elapsed, label=label, pool_frozen=pool_frozen,
        )

    def _check_cap_wait(now: float, elapsed: float, cooldown: float, hits: int) -> None:
        """Guard and throttled log for cap-wait iterations.

        Raises AllAccountsCappedException once cap_wait_sanity_secs, measured
        from call start, is spent, or when the count-based max_cap_retries
        bound is reached.
        Emits a structured 'cap_wait' JSON log at most once per _CAP_WAIT_LOG_INTERVAL_SECS.
        Closes over: cap_wait_sanity_secs, max_cap_retries, label, num_accounts,
        usage_gate, last_cap_wait_log_at (nonlocal write).
        """
        nonlocal last_cap_wait_log_at
        if max_cap_retries is not None and hits >= max_cap_retries:
            raise _cap_patience_spent(
                f'max cap-retries bound ({max_cap_retries}) reached after {hits} retries',
                hits, elapsed,
            )
        if cap_wait_sanity_secs is not None and elapsed > cap_wait_sanity_secs:
            raise _cap_patience_spent(
                f'cap-wait sanity bound exceeded after {elapsed:.1f}s '
                f'({hits} retries, {num_accounts} account(s))',
                hits, elapsed,
            )
        if (
            last_cap_wait_log_at is None
            or now - last_cap_wait_log_at >= _CAP_WAIT_LOG_INTERVAL_SECS
        ):
            logger.warning(
                json.dumps(
                    {
                        'event': 'cap_wait',
                        'label': label,
                        'elapsed_s': round(elapsed, 1),
                        'soonest_open_at': (
                            usage_gate.soonest_resets_at.isoformat()
                            if usage_gate and usage_gate.soonest_resets_at
                            else None
                        ),
                        'next_probe_in_s': round(cooldown, 1),
                    },
                    default=str,
                )
            )
            last_cap_wait_log_at = now

    account_name = ''
    # Loop-local, stamped onto the RETURNED result at the single exit below
    # (task 3578).  Must live out here rather than on any individual result:
    # the retry loop rebinds `result` on every pass, so a count written to the
    # failed resume's result object is discarded along with it.
    resume_fallbacks = 0
    # The ids those fallbacks dropped, in order — same lifetime and same
    # reasoning as the counter above.  Kept alongside rather than derived at
    # the exit: by then _reset_for_fresh_retry has already regenerated the
    # pre-allocated session_id, so the lost id is unrecoverable from the
    # returned result.
    resume_fallback_session_ids: list[str] = []
    # The session the cap branch last re-armed a resume of, until that resume
    # is dispatched; and the dispatched ones, in order.  Same lifetime and
    # reasoning as the fallback ids above.  Appended at dispatch, not at
    # re-arm, so a re-arm the prompt builder aborts is never recorded.
    cap_rearmed_session_id: str | None = None
    cap_hit_resume_session_ids: list[str] = []
    # Re-dispatches consult the caller's builder; the first dispatch does not.
    dispatches = 0
    retry_aborted = False
    # True from a dispatch until its row is written: before a cap cooldown,
    # before the next dispatch, or in the `finally` that every exit, raising
    # or not, passes through.
    row_owed = False

    def _record_dispatch(started_at: str, dispatched: AgentResult) -> _DispatchedAttempt:
        """The attempt dispatched at *started_at*; its row is owed from now.

        The backend's own ``sysprompt_sha`` names the bytes it wrote, after any
        composition such as ``claude_md_in_system_prompt``; the caller's
        prompt is digested only for a backend that does not stamp one.
        """
        nonlocal row_owed
        row_owed = True
        return _DispatchedAttempt(
            started_at=started_at,
            completed_at=datetime.now(UTC).isoformat(),
            account_name=account_name,
            budget_usd=invoke_kwargs.get('max_budget_usd'),
            max_turns=invoke_kwargs.get('max_turns'),
            resumed=bool(invoke_kwargs.get('resume_session_id')),
            sysprompt_sha=dispatched.sysprompt_sha or (
                sysprompt_sha(sp) if isinstance(sp := invoke_kwargs.get('system_prompt'), str)
                else None
            ),
        )

    async def _write_owed_row() -> None:
        """Write the last dispatched attempt's row, once."""
        nonlocal row_owed
        if not row_owed:
            return
        row_owed = False
        if cost_store:
            await _save_attempt_row(
                cost_store,
                result=result,
                attempt=attempt,
                run_id=run_id,
                task_id=task_id,
                project_id=project_id,
                model=model,
                role=role,
                backend=backend,
            )

    async def _cool_down(secs: float) -> None:
        """Wait out a cap, a limit wait, with the capped attempt's spend already in the store."""
        await _write_owed_row()
        with waiting(SpanKind.LIMIT_WAIT):
            await asyncio.sleep(secs)

    # Default to Claude-specific invocation when no invoke_fn was provided
    invoke: Callable[..., Awaitable[AgentResult]] = invoke_fn or invoke_claude_agent

    # Multi-backend reconnect (PRD T1, harness-backend-reconnect-pi): forward
    # `backend` into the dispatched call ONLY when a custom invoke_fn (the
    # multi-backend invoke_agent) is supplied. The default invoke_claude_agent
    # path (fused-memory recon/curator, cli_stage_runner.py) has NO `backend`
    # parameter and must NEVER receive the kwarg (Invariant 3, PRD Appendix A).
    if invoke_fn is not None:
        # setdefault (not `=`) is purely defensive: `backend` is a
        # keyword-only parameter of this function, so a caller can never
        # smuggle a pre-existing `backend` key into invoke_kwargs — there is
        # no live override path today. Kept as setdefault so a future
        # invoke_kwargs source that does pre-populate `backend` isn't
        # silently clobbered.
        invoke_kwargs.setdefault('backend', backend)

    # Fast path: no usage gate → no cap retry (there is no account pool to fail
    # over to), but the pre-turn-rejection retry below still applies: it is not
    # an account failure, and this path is taken by the gate-less fused-memory
    # callers (reconciliation, judge, curator) that would otherwise keep eating
    # the failure silently.  Bounded by the SAME
    # _should_retry_cli_input_rejected policy the gated loop uses, so the
    # ceiling can never drift between the two dispatch sites.
    #
    # NOTE: if `resume_session_id` was set by the caller (crash-recovery path),
    # this fast path will attempt the resume but cannot fall back to a fresh
    # invocation on a rejected resume — the resume-rejection branch in the
    # while-loop below only runs when usage_gate is provided.  In practice the
    # orchestrator always supplies a gate, but callers without one should be
    # aware that a rejected resume returns the failure result directly.
    # A pre-turn REJECTION is the one exception, and it is not really an
    # exception to that rule: the CLI exited before contacting the API, so
    # there is no session to preserve and _reset_for_fresh_retry's switch to a
    # fresh invocation discards nothing.
    try:
        if not usage_gate:
            while True:
                if (
                    dispatches
                    and rebuild_prompt is not None
                    and not await _consult_prompt_builder(rebuild_prompt, invoke_kwargs, label)
                ):
                    retry_aborted = True
                    break
                if config_dir:
                    config_dir.recreate_if_missing()
                await _write_owed_row()
                _announce_session_start(on_session_start, invoke_kwargs)
                started_at = datetime.now(UTC).isoformat()
                result = await invoke(
                    **invoke_kwargs,
                    config_dir=config_dir.path if config_dir else None,
                )
                dispatches += 1
                attempt = _record_dispatch(started_at, result)
                if not _should_retry_cli_input_rejected(result, cli_input_rejected_retries):
                    break
                cli_input_rejected_retries += 1
                logger.warning(
                    f'{label}: CLI rejected the invocation before any model turn '
                    f'(no prompt reached the CLI) — retrying fresh '
                    f'({cli_input_rejected_retries}/{_MAX_CLI_INPUT_REJECTED_RETRIES}). '
                    f'Cause: {cli_input_rejection_cause(result.stderr)}',
                )
                _reset_for_fresh_retry(invoke_kwargs, original_prompt)
        else:
            spends_leased_account = _spends_leased_account(backend, invoke_kwargs)
            while True:
                # An exit stack rather than `async with invoke_slot(...) as slot`, so
                # the handler below covers slot ENTRY only and the body keeps its
                # indentation and its break/continue release semantics.
                async with contextlib.AsyncExitStack() as slot_exit:
                    park_allowance = (
                        None if cap_wait_deadline is None
                        else max(0.0, cap_wait_deadline - time.monotonic())
                    )
                    slot_kwargs = {} if work_class is None else {'work_class': work_class}
                    try:
                        slot = await slot_exit.enter_async_context(
                            usage_gate.invoke_slot(
                                model=model,
                                backend=backend,
                                leases_account=spends_leased_account,
                                park=park_on_frozen_pool,
                                max_wait_secs=park_allowance,
                                **slot_kwargs,
                            )
                            if spends_leased_account
                            else _UnleasedSlot.within_session_budget(usage_gate),
                        )
                    except PoolFrozen as frozen:
                        if not park_on_frozen_pool:
                            raise
                        elapsed = time.monotonic() - retry_start
                        why = (
                            f'patience spent after {elapsed:.1f}s parked: {frozen}'
                            if frozen.reserved_account is not None
                            else f'cap-wait sanity bound ({cap_wait_sanity_secs}s) spent parked '
                            f'after {elapsed:.1f}s: {frozen}'
                        )
                        raise _cap_patience_spent(
                            why, consecutive_cap_hits, elapsed, pool_frozen=frozen,
                        ) from frozen
                    # Consulted inside the acquired slot, after any cooldown or
                    # park, and before attribution: a declined retry keeps the
                    # last attempt's account and leaves the unsettled slot for
                    # __aexit__ to release.
                    if (
                        dispatches
                        and rebuild_prompt is not None
                        and not await _consult_prompt_builder(rebuild_prompt, invoke_kwargs, label)
                    ):
                        retry_aborted = True
                        break
                    # slot.account_name is derived from slot.lease — the SAME
                    # account slot.token came from (task W4-δ, PRD §7.4). This
                    # is what makes the attribution below (and this attempt's
                    # invocations row) name the account actually invoked, not a
                    # differently-phased one (finding 3 / boundary test B5).
                    account_name = slot.account_name

                    if config_dir:
                        config_dir.recreate_if_missing()

                    await _write_owed_row()
                    logger.info(f'{label}: dispatching on account {account_name!r}')
                    _announce_session_start(on_session_start, invoke_kwargs)
                    started_at = datetime.now(UTC).isoformat()
                    result = await invoke(
                        **invoke_kwargs,
                        oauth_token=slot.token,
                        config_dir=config_dir.path if config_dir else None,
                    )
                    dispatches += 1
                    attempt = _record_dispatch(started_at, result)
                    if (
                        attempt.resumed
                        and cap_rearmed_session_id is not None
                        and invoke_kwargs.get('resume_session_id') == cap_rearmed_session_id
                    ):
                        cap_hit_resume_session_ids.append(cap_rearmed_session_id)
                        cap_rearmed_session_id = None

                    # A required MCP server failed to connect and the watchdog
                    # ended the run (task 14083).  Fast, zero-cost and turn-less,
                    # it would read as a heuristic cap or a zero-output wedge
                    # below; nothing about the account failed, and the caller
                    # owns the recovery (a resume of this same session).
                    if result.failed_mcp_servers:
                        logger.warning(
                            f'{label}: required MCP server(s) failed to connect '
                            f'({", ".join(s.name for s in result.failed_mcp_servers)}) '
                            f'on account {account_name} — returning to the caller, '
                            f'which owns the resume',
                        )
                        slot.confirm(result.cost_usd)
                        break

                    outcome = classify_invocation(result, strict_confirm=True, backend=backend)

                    # Auth-failure routing (401/403): distinct from cap hits.
                    # Mark the account auth_failed and fail over; don't count
                    # toward consecutive_cap_hits so the cooldown doesn't compound.
                    # The narrow {401, 403} is load-bearing: 429 carries a real
                    # cap-message body ("You're out of extra usage · resets ...")
                    # that the cap-hit detector below already recognises, but if
                    # we route 429 here the slot.detect_cap_hit() call never runs,
                    # AllAccountsCappedException never fires, and the curator
                    # worker's cap-defer machinery silently never engages.
                    # classify_invocation mirrors this exact narrowing: AuthFailed
                    # is only returned for {401, 403} (see invocation_outcome.py).
                    # slot.report(outcome) applies the AUTH_FAILED transition and
                    # settles the slot atomically (task W4-ε) — always failover
                    # unconditionally; an unresolvable token means the account
                    # vanished/refreshed, so failing over is safe and
                    # self-terminating (no separate unattributed fall-through).
                    # A 401/403 is the account's only when the invocation spent it
                    # (see _spends_leased_account); otherwise it rejects another
                    # credential and is returned terminally, like ModelNotFound.
                    if isinstance(outcome, AuthFailed):
                        if not spends_leased_account:
                            logger.warning(
                                f'{label}: {backend} rejected a credential other than the leased '
                                f"account's (HTTP {result.api_error_status}) — not a Claude account "
                                f'auth failure; terminal, account {account_name} left in service',
                            )
                            slot.confirm(result.cost_usd)
                            break
                        slot.report(outcome)
                        _reset_for_fresh_retry(invoke_kwargs, original_prompt)
                        logger.warning(
                            f'{label}: account {account_name} auth-failed '
                            f'(HTTP {result.api_error_status}) — failing over',
                        )
                        continue

                    # Model-not-found is TERMINAL: the requested model doesn't exist /
                    # isn't available to any account, so cross-account failover can
                    # only repeat the same zero-cost, near-instant failure on every
                    # other account.  Without this branch, the result falls through to
                    # the heuristic cap-hit safety net below (zero-cost/near-instant/
                    # ≤1-turn) which misclassifies it as a cap hit — cycling the
                    # entire pool through compounding cooldowns until
                    # AllAccountsCappedException fires (the "TRANSIENT → whole-pool
                    # churn" bug this branch exists to prevent).  slot.confirm settles
                    # the slot as a normal (zero-cost) completion — no account is
                    # marked capped/auth_failed — and the failed result is returned to
                    # the caller directly for genuine terminal handling.
                    if isinstance(outcome, ModelNotFound):
                        logger.warning(
                            f'{label}: model not found/available on account '
                            f'{account_name} ({outcome.reason}) — terminal, no '
                            f'cross-account failover',
                        )
                        slot.confirm(result.cost_usd)
                        break

                    # Pre-turn CLI REJECTION (task 3143 / esc-3118-1): the prompt
                    # never reached the child's stdin, so the CLI exited on
                    # argument validation BEFORE contacting the API.  The agent was
                    # never asked anything, nothing was billed and no transcript
                    # exists — so this is a free retry, not an agent failure.
                    # Since task 3147 the TRANSIENT cause (a stalled event loop
                    # missing the child's stdin deadline) is structurally closed on
                    # both runners, so what reaches here should now be the
                    # deterministic family — for which the single retry is a
                    # backstop that buys one more attempt before escalating, not a
                    # fix.  See _MAX_CLI_INPUT_REJECTED_RETRIES.
                    #
                    # POSITIONING is load-bearing in two directions:
                    # - ABOVE the heuristic cap safety-net below: the CLI's stdin
                    #   wait is only 3s, so a fast-exit rejection lands inside that
                    #   net's `duration_ms < 5000` window.  Reaching it would
                    #   convert a local argument error into a SYNTHETIC CapHit and
                    #   churn the whole account pool through compounding cooldowns.
                    #   (The CliLocalError escape added with CLI_INPUT_REQUIRED_MARKERS
                    #   also covers this — defence in depth, not redundancy: this
                    #   branch retries, that escape merely declines to cap.)
                    # - BELOW the ModelNotFound/AuthFailed branches: those are
                    #   account- or model-scoped verdicts that must keep their own
                    #   terminal/failover handling.
                    #
                    # Retried FRESH, never resumed: no session was ever created, so
                    # there is nothing to resume, and reusing the prior attempt's
                    # pre-allocated session_id would hit the reify-3604 'Session ID
                    # ... is already in use' wedge.  _reset_for_fresh_retry
                    # regenerates it.
                    #
                    # slot.confirm settles the slot as a normal zero-cost
                    # completion (mirroring the ModelNotFound branch's shape): no
                    # account is marked capped or auth_failed, because nothing about
                    # the ACCOUNT failed.
                    if _should_retry_cli_input_rejected(result, cli_input_rejected_retries):
                        cli_input_rejected_retries += 1
                        slot.confirm(result.cost_usd)
                        logger.warning(
                            f'{label}: CLI rejected the invocation before any model turn '
                            f'(no prompt reached the CLI) on account {account_name} — '
                            f'retrying fresh '
                            f'({cli_input_rejected_retries}/{_MAX_CLI_INPUT_REJECTED_RETRIES}). '
                            f'Cause: {cli_input_rejection_cause(result.stderr)}',
                        )
                        _reset_for_fresh_retry(invoke_kwargs, original_prompt)
                        continue

                    # Wedge guard: a full-timeout CLI call (timed_out=True with zero
                    # turns and zero cost) means the subprocess never executed any
                    # agentic work.  Its provider-side session is orphaned; re-resuming
                    # it just perpetuates the same hang (observed:
                    # esc-task-curator-3/-5/-6, session
                    # c5d446f5-6339-4291-81d6-1d26b5e2f199, 2026-05-27).  Without this
                    # guard, the cap-hit branch below would re-set
                    # invoke_kwargs['resume_session_id'] = result.session_id from the
                    # wedge's session_id, perpetuating the wedge across every retry.
                    # Analogous to the fused_memory/reconciliation/agent_loop.py:368
                    # "clear stale session id" defence, applied at the cap-retry layer.
                    #
                    # NOTE — cap-as-wedge edge case: if a genuine rate-cap manifests as
                    # a full-timeout zero-output result (no stderr cap-pattern, but the
                    # account is capped), this branch fires before detect_cap_hit and
                    # retries fresh without incrementing consecutive_cap_hits or applying
                    # exponential cooldown.  This is intentional: the fresh retry against
                    # the still-capped account will produce a fast (sub-5 s) zero-cost
                    # response whose cap-pattern IS detectable, so cap accounting resumes
                    # on the very next iteration.  At most one extra full-timeout
                    # (~configured_timeout_ms) is incurred before the cap is re-detected.
                    if isinstance(outcome, ZeroOutputWedge) and invoke_kwargs.get('resume_session_id'):
                        logger.warning(
                            f'{label}: zero-output timed-out invocation '
                            f'(duration_ms={result.duration_ms}) — clearing wedged '
                            f'resume_session_id={invoke_kwargs["resume_session_id"]} '
                            f'before retry',
                        )
                        _reset_for_fresh_retry(invoke_kwargs, original_prompt)
                        continue  # __aexit__ releases probe slot

                    if isinstance(outcome, CapHit) and not spends_leased_account:
                        slot.confirm(result.cost_usd)
                        attempt = replace(attempt, account_capped=True)
                        consecutive_cap_hits += 1
                        wait = _backend_window_wait_secs(
                            outcome.resets_at, consecutive_cap_hits, datetime.now(UTC),
                        )
                        _reset_for_fresh_retry(invoke_kwargs, original_prompt)
                        logger.warning(
                            f'{label}: {backend} cap hit ({outcome.reason}; resets_at='
                            f"{outcome.resets_at}) is not the leased Claude account's cap — "
                            f'sleeping {wait:.0f}s then retrying fresh on account {account_name}',
                        )
                        now = time.monotonic()
                        _check_cap_wait(now, now - retry_start, wait, consecutive_cap_hits)
                        await _cool_down(wait)
                        continue

                    if (
                        spends_leased_account
                        and not result.success
                        and slot.detect_cap_hit(result.stderr, result.output, backend=backend)
                    ):
                        attempt = replace(attempt, account_capped=True)
                        consecutive_cap_hits += 1
                        full_cycles = (consecutive_cap_hits - 1) // num_accounts
                        cooldown = min(
                            _CAP_HIT_COOLDOWN_SECS * (2**full_cycles),
                            _MAX_CAP_COOLDOWN_SECS,
                        )

                        acct_name = usage_gate.active_account_name

                        # ------------------------------------------------------------------
                        # MEASURED 2026-08-01 (task 3454, claude CLI 2.1.220), and
                        # RE-MEASURED to a verdict 2026-08-05 (task 3484, CLI
                        # 2.1.222).
                        #
                        # MECHANISM (confirmed empirically, and it reframes the
                        # question).  Claude CLI sessions are LOCAL JSONL transcripts
                        # at <config_dir>/projects/<cwd-slug>/<session_id>.jsonl — not
                        # server-side, account-scoped objects.  `--resume` replays that
                        # local file.  So what governs a cross-account resume is
                        # TRANSCRIPT REACHABILITY, not OAuth identity.  Observed: a
                        # session started on one account wrote
                        # .../projects/-tmp/<sid>.jsonl (slug from cwd=/tmp) under the
                        # EFFECTIVE config dir — the ambient CLAUDE_CONFIG_DIR, since
                        # invoke_claude_agent inherits os.environ when config_dir is
                        # None — and NOT under ~/.claude.  A resume issued on a
                        # DIFFERENT account appended its turn to that same file
                        # (12 -> 20 records), i.e. the resume attached locally across
                        # the account switch.
                        #
                        # The retry loop below keeps that reachable on purpose: it
                        # reuses ONE TaskConfigDir across rotations, passing the same
                        # config_dir.path every attempt, and only the per-call
                        # CLAUDE_CODE_OAUTH_TOKEN changes.  The guard below ENFORCES
                        # that invariant instead of assuming it.
                        #
                        # VERDICT (2026-08-05, task 3484): a cross-account resume
                        # DOES PRESERVE conversation context.  Measured
                        # 20:04:11–20:05:15Z on claude CLI 2.1.222 with accounts
                        # CLAUDE_OAUTH_TOKEN_F (r1 — starts the session) ->
                        # CLAUDE_OAUTH_TOKEN_C (r2 — issues the --resume), both
                        # probed healthy 6 minutes earlier.  3 valid runs, 0 void,
                        # 3 distinct r1 sessions:
                        #   6a259899-315b-4cd3-94cd-8448c982daaf
                        #   75f9c167-7e91-4743-995e-5d943fac2326
                        #   362bb71e-0489-4f61-b930-0cf772982d04
                        # In every one: transcript present after r1 (11 records);
                        # r2 succeeded on the OTHER account (subtype='success',
                        # empty stderr) and answered "ZEPPELIN" — the codeword
                        # planted in r1; and the same-account control PASSED in the
                        # same pytest process, so the harness was sound while the
                        # cross-account result was taken.  The transcripts confirm
                        # the mechanism above carried it: r2 appended to r1's own
                        # local file (11 -> 19 records), r2's turn and its answer
                        # among the appended records.
                        # Full record, with the verbatim per-run evidence and the
                        # pre-1 gate: plans/cross-account-resume-measurement.md.
                        #
                        # CONSEQUENCE: the resume below is doing what it intends,
                        # and the reachability guard that follows is load-bearing
                        # for the OTHER failure mode — a transcript that is GONE,
                        # not an account that changed.
                        #
                        # SCOPE of the claim: this is a property of the CURRENT
                        # mechanism (local transcript + --resume) on CLI 2.1.222,
                        # not a guarantee from the API.  If a future CLI moves
                        # sessions server-side and scopes them per account, the
                        # answer can change with it.  The regression guard is
                        # tests/test_cli_invoke_integration.py::TestCrossAccountResume
                        # — re-run it after a CLI upgrade that touches session
                        # handling (needs `-m integration`, which pyproject
                        # deselects by default, and two simultaneously-uncapped
                        # accounts aimed at via CROSS_ACCOUNT_RESUME_TOKENS).
                        #
                        # THE 2026-08-01 ROUND (task 3454), kept because it is why
                        # the skip guard exists.  Same-account control PASSED
                        # (CLAUDE_OAUTH_TOKEN_B, r1
                        # sid=8e4d1819-db90-4b69-8f42-f8ef09facd52, 12 records,
                        # codeword recalled).  The single cross-account attempt
                        # (A=CLAUDE_OAUTH_TOKEN_B, B=CLAUDE_OAUTH_TOKEN_C, r1
                        # sid=eeec059e-be5d-413d-bae7-15274dd758c3, transcript
                        # PRESENT after r1, 12 records) did NOT recall the codeword
                        # — but it was VOID, not negative: r2's transcript turn is
                        # literally "You've hit your weekly limit · resets Aug 5,
                        # 11am", i.e. account B was CAPPED and no model turn ever
                        # ran.  It read as context loss only because the test
                        # module's skip guard matched "you've hit your usage" while
                        # the real text is "you've hit your weekly limit".  Task
                        # 3483 closed that gap — the corpus now lives single-homed
                        # in tests/_capacity_skip.py, pinned against this exact
                        # string and cross-checked against
                        # invocation_outcome.classify_invocation so the two cannot
                        # drift apart again.  A capped account SKIPS, and task 3484
                        # added a second void class (verdict='void_error') so a
                        # budget abort or API error cannot masquerade as context
                        # loss either.
                        # ------------------------------------------------------------------
                        # Resume the capped session on the next account if possible.
                        #
                        # A session is resumable only if its transcript is actually
                        # REACHABLE: Claude CLI sessions are local JSONL files at
                        # <config_dir>/projects/*/<session_id>.jsonl (see
                        # shared.transcript.transcript_path), and --resume replays that file.
                        # Resuming a session whose transcript is gone (cleaned-up
                        # TaskConfigDir, a different config dir, a swept temp dir)
                        # starts an effectively EMPTY session, and the agent then
                        # restarts on CAP_HIT_RESUME_PROMPT with no context to
                        # continue from — silent context loss.  Mirrors the
                        # orchestrator's own resume-eligibility guard
                        # (harness.py, 'no_transcript').
                        #
                        # ...but reachability is NECESSARY, not SUFFICIENT (task
                        # 4274).  A session capped before it made any tool call has
                        # a perfectly reachable transcript holding only a statement
                        # of intent, and resuming it injects CAP_HIT_RESUME_PROMPT
                        # ("continue where you left off") pointing at nowhere — a
                        # continuity claim the transcript does not support, and a
                        # retry spent re-deriving context that never existed.
                        #
                        # That failure mode was NAMED by legibility census
                        # 2026-08-16 §1.2 (session 4396db7a), but 4274 does NOT
                        # close that finding and must not be read as closing it.
                        # The census specimen was an Agent-tool SUB-AGENT kill: its
                        # parent's transcript — the only one reachable here — carries
                        # the Task/Agent tool_use that spawned it, so the guard below
                        # returns True on it by construction (see
                        # detect_resumable_progress's SCOPE note for the
                        # measurement).  Census §4 explicitly declined to file a task
                        # for 1.2 and left the remedy with task 2561's runner-side
                        # persistence protocol.  What 4274 covers is the adjacent
                        # class: a TOP-LEVEL session capped before its first tool
                        # call.  So
                        # eligibility asks TWO questions: can I reach the transcript,
                        # AND does it record work to continue
                        # (resumable_progress_for_session)?  That second guard only
                        # ever downgrades resume -> fresh and a wrong downgrade
                        # DISCARDS REAL WORK, so it fires only on affirmatively
                        # proven emptiness; every ambiguity resumes.
                        #
                        # config_dir is None -> resume as today: without a concrete
                        # directory there is no correct place to glob (the process
                        # default ~/.claude would be wrong for any caller under an
                        # isolated CLAUDE_CONFIG_DIR), so both vetoes are scoped to
                        # "we have a directory and can PROVE the transcript is not
                        # in it / carries nothing".
                        #
                        # resume_or_fresh carries the REASON, not just the verdict:
                        # it is interpolated into both cap-hit warnings below, so a
                        # fresh retry that dropped context is distinguishable in the
                        # logs from one that never had a session to keep.  The
                        # 'resuming'/'fresh' prefix stays first so existing log
                        # greps keep matching.
                        if not result.session_id:
                            _reset_for_fresh_retry(invoke_kwargs, original_prompt)
                            resume_or_fresh = 'fresh (no session_id)'
                        elif not resume_on_cap_hit:
                            _reset_for_fresh_retry(invoke_kwargs, original_prompt)
                            resume_or_fresh = 'fresh (caller opted out of cap-hit resume)'
                        elif config_dir is not None and not transcript_exists(
                            config_dir.path, result.session_id
                        ):
                            logger.warning(
                                f'{label}: capped session {result.session_id} has no transcript '
                                f'under {config_dir.path} — retrying FRESH instead of resuming '
                                f'into an empty session (context from this attempt is lost)',
                            )
                            _reset_for_fresh_retry(invoke_kwargs, original_prompt)
                            resume_or_fresh = 'fresh (transcript unreachable)'
                        elif config_dir is not None and not resumable_progress_for_session(
                            config_dir.path, result.session_id
                        ):
                            logger.warning(
                                f'{label}: capped session {result.session_id} recorded no work '
                                f'to continue (no tool calls, at most one assistant turn) — '
                                f'retrying FRESH instead of resuming, because '
                                f'CAP_HIT_RESUME_PROMPT would tell the agent to continue from '
                                f'nowhere',
                            )
                            _reset_for_fresh_retry(invoke_kwargs, original_prompt)
                            resume_or_fresh = 'fresh (no resumable progress)'
                        else:
                            prior = next_resume_prior(
                                armed_session_id=invoke_kwargs.get('resume_session_id'),
                                armed_prior_usd=invoke_kwargs.get('resume_prior_total_cost_usd'),
                                result_session_id=result.session_id,
                                result_reported_total_usd=result.reported_total_cost_usd,
                            )
                            if prior is None:
                                invoke_kwargs.pop('resume_prior_total_cost_usd', None)
                            else:
                                invoke_kwargs['resume_prior_total_cost_usd'] = prior
                            invoke_kwargs['resume_session_id'] = result.session_id
                            cap_rearmed_session_id = result.session_id
                            invoke_kwargs['prompt'] = CAP_HIT_RESUME_PROMPT
                            # Distinguish a VERIFIED resume from an unverified one:
                            # with no config_dir the transcript was never checked,
                            # so claiming 'transcript present' would be a false
                            # statement in the log.
                            resume_or_fresh = (
                                'resuming (transcript unchecked — no config dir)'
                                if config_dir is None
                                else 'resuming (transcript present)'
                            )

                        if acct_name:
                            logger.warning(
                                f'{label}: cap hit ({consecutive_cap_hits} consecutive), '
                                f'sleeping {cooldown:.0f}s then {resume_or_fresh} on account {acct_name}',
                            )
                        else:
                            logger.warning(
                                f'{label}: cap hit on all accounts ({consecutive_cap_hits} consecutive), '
                                f'sleeping {cooldown:.0f}s then waiting for reset ({resume_or_fresh})',
                            )

                        # Guard + periodic log: raise on 14-day sanity bound, emit throttled JSON.
                        now = time.monotonic()
                        elapsed = now - retry_start
                        _check_cap_wait(now, elapsed, cooldown, consecutive_cap_hits)

                        await _cool_down(cooldown)
                        continue

                    # Heuristic safety net: a zero-cost, near-instant, ≤1-turn result
                    # that wasn't caught by pattern matching is almost certainly a cap
                    # hit with an unrecognised message format.  Treat it as a cap hit so
                    # the retry loop can wait / fail over instead of silently returning a
                    # useless "success" to the caller.
                    if (
                        spends_leased_account
                        and not result.success  # is_error=true → success=False after fix 2
                        and result.cost_usd == 0
                        and result.turns <= 1
                        and result.duration_ms < 5000
                    ):
                        if isinstance(outcome, (CliLocalError, ServerError)):
                            # Two different causes, one mechanism: a zero-cost instant
                            # exit that we can POSITIVELY attribute to something other
                            # than a cap must not be counted as a cap.
                            #
                            # CliLocalError — a recognised local CLI/usage error (e.g.
                            # --session-id collision) exits zero-cost and instantly, but
                            # it is NOT a usage cap.  Counting it as a cap loops forever
                            # (reify-3604).  Falls through: on a resume, the
                            # resume-rejection branch (is_resume_rejected) retries
                            # fresh only when RESUME_REJECTED_MARKERS proves the CLI
                            # refused the session; any other CliLocalError is returned
                            # for normal verify/steward handling.
                            #
                            # ServerError — a fast 5xx (e.g. 529 Overloaded) has exactly
                            # the same zero-cost / <=1-turn / sub-5s shape, so without
                            # this escape the net marks a perfectly HEALTHY account
                            # CAPPED and fails over pointlessly (2026-07-29 incident).
                            # This escape is what prevents that.  It does NOT reach
                            # the resume-rejection branch: the terminal ServerError
                            # branch immediately below exits the loop first.
                            if isinstance(outcome, ServerError):
                                logger.warning(
                                    f'{label}: zero-cost instant exit is a server-side API '
                                    f'error (HTTP {outcome.status}), not a cap — not '
                                    f'counting as cap hit, not mutating account state',
                                )
                            else:
                                logger.warning(
                                    f'{label}: zero-cost instant exit is a CLI error, not a cap '
                                    f'(stderr={result.stderr[:160]!r}) — not counting as cap hit',
                                )
                        else:
                            logger.warning(
                                f'{label}: suspicious zero-cost instant exit (turns={result.turns}, '
                                f'duration={result.duration_ms}ms) — treating as cap hit. '
                                f'Output: {result.output[:200]!r}',
                            )
                            # attributed must be captured BEFORE slot.report(): report()
                            # bumps the account's generation, which would make the lease
                            # read as stale even for the very account it just mutated.
                            # slot.lease is None when the token was never resolved to an
                            # account (mirrors InvokeSlot.report()'s own guard at the
                            # lease_is_current call site) — treat that as unattributed
                            # rather than passing None into lease_is_current.
                            attributed = slot.lease is not None and usage_gate.lease_is_current(
                                slot.lease
                            )
                            synthetic = CapHit(
                                resets_at=None,
                                reason=f'Heuristic cap: zero-cost instant exit — {result.output[:120]}',
                            )
                            slot.report(synthetic)
                            attempt = replace(attempt, account_capped=True)
                            if not attributed:
                                logger.warning(
                                    f'{label}: heuristic cap suspected but no account could be marked '
                                    f'(token unresolved) — treating as normal failure',
                                )
                            else:
                                consecutive_cap_hits += 1
                                full_cycles = (consecutive_cap_hits - 1) // num_accounts
                                cooldown = min(
                                    _CAP_HIT_COOLDOWN_SECS * (2**full_cycles),
                                    _MAX_CAP_COOLDOWN_SECS,
                                )
                                # Cannot resume a session that never ran
                                _reset_for_fresh_retry(invoke_kwargs, original_prompt)
                                acct_name = usage_gate.active_account_name
                                logger.warning(
                                    f'{label}: sleeping {cooldown:.0f}s then retrying fresh on {acct_name or "next account"}',
                                )

                                # Guard + periodic log: raise on 14-day sanity bound, emit throttled JSON.
                                now = time.monotonic()
                                elapsed = now - retry_start
                                _check_cap_wait(now, elapsed, cooldown, consecutive_cap_hits)

                                await _cool_down(cooldown)
                                continue

                    # Server-side API error is TERMINAL for this loop (task 3314,
                    # PRD decision 4).  Server errors are NOT account-scoped — the
                    # 2026-07-29 incident data showed the FRESHEST account carrying
                    # the HIGHEST failure rate — so cross-account failover only
                    # multiplies load on an already-degraded provider without ever
                    # finding a healthy account.  The failed result goes straight
                    # back to the caller, and the workflow/scheduler (PRD tasks
                    # γ/β) owns the requeue, with pacing.
                    #
                    # `slot.confirm` (mirroring the ModelNotFound terminal branch
                    # above) settles the slot as a normal completion WITHOUT any
                    # cap/auth transition: "no account mutation" means no phase
                    # change, not an unsettled slot.
                    #
                    # Placement is load-bearing in three directions:
                    # - AFTER slot.detect_cap_hit, so the loop's control flow
                    #   mirrors the sum type's CapHit > ServerError precedence
                    #   exactly and a 429/cap-body result keeps today's cap-and-
                    #   failover path byte-for-byte.
                    # - AFTER the heuristic net, which keeps that net's ServerError
                    #   escape live as defence-in-depth (it, not this break, is
                    #   what stops a fast 529 from marking a healthy account
                    #   CAPPED).
                    # - BEFORE the resume-rejection branch below
                    #   (is_resume_rejected), so a 5xx on a resume can never be
                    #   restarted on a new slot — an implicit failover the PRD
                    #   forbids.  That branch also declines any result without the
                    #   rejection marker (task 5579), so this ordering is defence
                    #   in depth.
                    #
                    # Note: because ServerError now outranks ZeroOutputWedge, the
                    # wedge resume-guard above no longer fires for a timed-out 5xx.
                    # This branch exits the loop instead, so the orphaned provider
                    # session is still never re-resumed (PRD decision 2's intent) —
                    # which is why is_zero_output_timeout itself stays deliberately
                    # shape-based and untouched.
                    #
                    # RESIDUAL GAP (deliberately not closed here): the result this
                    # branch returns still satisfies is_zero_output_timeout(), so
                    # workflow.py's zero-output hang circuit breaker — which keys on
                    # that predicate — still counts a 5xx-caused timeout toward
                    # consecutive_zero_output and can block the task as an
                    # infra_issue.  Making that consumer cause-aware is PRD task γ's
                    # job, not this loop's; the hazard is closed at the cap-retry
                    # layer only.
                    if isinstance(outcome, ServerError):
                        logger.warning(
                            f'{label}: server-side API error (HTTP {outcome.status}) on '
                            f'account {account_name} — not account-scoped, no '
                            f'cross-account failover; returning result to caller for '
                            f'transient requeue',
                        )
                        slot.confirm(result.cost_usd)
                        break

                    # Progress-timeout guard (reify-4827, task 2360 fix #2): a
                    # RESUMED invocation that hit the working-regime ceiling but
                    # made real agentic progress (transcript_turns > 0) is
                    # returned to the caller: the workflow gamma branch
                    # (is_timed_out_with_progress) owns re-resuming this session
                    # with its own continuation prompt.  Since task 5579 the
                    # resume-rejection branch below (is_resume_rejected) declines
                    # every timed-out result too, so this guard is defence in
                    # depth plus a log line naming the γ hand-off, not the only
                    # thing stopping a discard.  Mutually exclusive with the
                    # ZeroOutputWedge guard above (transcript_turns 0 vs >0), so
                    # zero-output wedges are unaffected and still take that
                    # guard's fresh-fallback path.
                    if invoke_kwargs.get('resume_session_id') and is_timed_out_with_progress(result):
                        logger.warning(
                            f'{label}: resumed invocation timed out WITH progress '
                            f'(transcript_turns={result.transcript_turns}, '
                            f'duration_ms={result.duration_ms}) — returning to '
                            f'caller for γ re-resume instead of discarding into '
                            f'a fresh retry',
                        )
                        slot.confirm(result.cost_usd)
                        break

                    # The resume-rejection branch: the CLI refused the armed
                    # session before any model turn (is_resume_rejected), so
                    # there is nothing to keep and the loop retries fresh.  Any
                    # other resumed non-success did work and is returned below
                    # like a fresh invocation's result (task 5579): treating it
                    # as a rejection discarded completed runs.  Deliberately NOT
                    # folded in with the cap-hit 'fresh (transcript unreachable)'
                    # path above: that one is already visible as a cap_hit event.
                    #
                    # NOTE the armed id here is not necessarily the CALLER's:
                    # after a cap hit this loop re-arms a resume of its own
                    # (result.session_id), and that re-armed resume can land in
                    # this branch too.  Record WHICH session each fallback lost
                    # so the consumer can name it instead of guessing from a
                    # pre-allocated id the fresh retry has already replaced.
                    if invoke_kwargs.get('resume_session_id') and is_resume_rejected(result):
                        resume_fallbacks += 1
                        resume_fallback_session_ids.append(
                            str(invoke_kwargs['resume_session_id']),
                        )
                        logger.warning(
                            f'{label}: resume rejected by the CLI before any model turn '
                            f'(session_id={invoke_kwargs["resume_session_id"]}) — retrying fresh. '
                            f'Cause: {resume_rejection_cause(result.stderr)}',
                        )
                        _reset_for_fresh_retry(invoke_kwargs, original_prompt)
                        continue  # __aexit__ releases probe slot

                    if invoke_kwargs.get('resume_session_id') and not result.success:
                        logger.warning(
                            f'{label}: resumed session {invoke_kwargs["resume_session_id"]} ended '
                            f'non-success without a resume rejection (turns={result.turns}, '
                            f'cost_usd={result.cost_usd}, subtype={result.subtype!r}, '
                            f'ended_awaiting_background={result.ended_awaiting_background}) '
                            f'— returned to the caller; no fresh retry',
                        )
                    slot.confirm(result.cost_usd)
                    break
    finally:
        if retry_aborted:
            result.retry_aborted = True
            result.success = False
        await _write_owed_row()

    result.account_name = account_name
    result.resume_fallbacks = resume_fallbacks
    result.resume_fallback_session_ids = tuple(resume_fallback_session_ids)
    result.resumed = attempt.resumed
    result.sysprompt_sha = attempt.sysprompt_sha
    result.cap_hit_resume_session_ids = tuple(cap_hit_resume_session_ids)
    return result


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
) -> SubprocessResult:
    """Run one agent CLI in its own process group and return what it produced.

    A negative *timeout_seconds* raises ValueError before anything is
    spawned, as a negative ``TranscriptWatch`` bound does at construction.

    *wrap_argv*, when set, is applied to *cmd* once, before anything else
    happens, so a raising wrap spawns nothing.  *env* is copied, never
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
    """
    require_non_negative_bound('timeout_seconds', timeout_seconds)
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
    spawn_env = dict(env)
    spawn_cmd = _cpu_govern_prefix(spawn_env) + _cpu_priority_prefix(spawn_env) + argv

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
        runner=runner,
    )
