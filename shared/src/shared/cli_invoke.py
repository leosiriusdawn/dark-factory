"""Shared Claude CLI invocation with cap-retry and structured output parsing.

Leo's rule (2026-12-20): an invocation never ends on a cap. When the Claude
account pool or a backend's own subscription plan (Z.ai Coding Plan, the
ChatGPT login for codex, Antigravity, pi, MiMo) is capped,
``invoke_with_cap_retry`` waits and retries, with or without a usage gate; the
gate adds account failover and park. The only cap exit is
``AllAccountsCappedException`` once the caller's patience bound is spent; a
caller that narrows the default patience (``DEFAULT_CAP_WAIT_SANITY_SECS``),
passes ``max_cap_retries`` or ``park_on_frozen_pool=False`` states beside the
call a reason that is not cap-related. A call that bypasses this function
waits for nothing. A cap is recognised only if
``shared/src/shared/invocation_outcome.py::classify_invocation`` classifies it
as ``CapHit``.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import logging
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import TYPE_CHECKING, Any, NamedTuple

from shared.account_state import ACCOUNT_POOL_BACKENDS, PoolFrozen
from shared.api_health import ApiHealthReporter
from shared.claude_runner import invoke_claude_agent
from shared.cli_result import (
    CliSubtype,
    cli_input_rejection_cause,
    resume_rejection_cause,
)
from shared.cost_store import CapReason
from shared.invocation_outcome import (
    AuthFailed,
    CapHit,
    InvocationOutcome,
    ModelNotFound,
    ServerError,
    ZeroOutputWedge,
    classify_invocation,
)
from shared.process_cost import next_resume_prior
from shared.secret_env import AGENT_ENDPOINT_VARS
from shared.sysprompt_digest import sysprompt_sha
from shared.transcript import SCHEMA_OUTPUT_TOOL
from shared.usage_gate import AccountVerdict, Decision, UsageGate
from shared.wait_ledger import SpanKind, waiting

if TYPE_CHECKING:
    from shared.account_reserve import WorkClassSource
    from shared.cgroup_placement import CgroupPlacement
    from shared.config_dir import TaskConfigDir
    from shared.cost_store import CostStore

# ── Transitional re-exports (S20 β, γ, δ and θ, D8) ─────────────────────────
# These names moved to shared.cli_result, shared.agent_failure,
# shared.transcript, shared.claude_argv (S20 δ) and shared.claude_runner
# (S20 θ; invoke_claude_agent is bound above as the loop's default
# dispatcher, not re-exported).  This block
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
from shared.claude_runner import ArgvWrapper as ArgvWrapper
from shared.claude_runner import CliRunner as CliRunner
from shared.claude_runner import TranscriptWatch as TranscriptWatch
from shared.claude_runner import run_cli_subprocess as run_cli_subprocess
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
# The cooldown doublings are clamped here, well past _MAX_CAP_COOLDOWN_SECS,
# so a huge hit count cannot overflow the float conversion of 2**n.
_MAX_COOLDOWN_DOUBLINGS = 32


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
# into an fd before execve (see
# shared/src/shared/claude_runner.py::_materialize_stdin), so a stalled event loop
# can no longer starve the child.  A rejection reaching here is therefore now
# much more likely to be the DETERMINISTIC kind.  The retry is retained as a
# backstop for those genuinely deterministic causes, which 3147 does not make
# impossible — it is no longer the race mitigation it was written to be.
_MAX_CLI_INPUT_REJECTED_RETRIES = 1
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
# needed.  See invoke_with_cap_retry's *build_prompt*.
PromptBuilder = Callable[[], Awaitable[str | None]]

# Takes an attempt's result and whether the caller gets it (see *on_attempt_decided*).
AttemptDecidedListener = Callable[[AgentResult, bool], Awaitable[None]]


__all__ = [
    'BUDGET_EXHAUSTED_SUBTYPE',  # transitional alias; ο3 (task 9898) deletes it
    'CAP_HIT_RESUME_PROMPT',
    'CRASH_RECOVERY_RESUME_PROMPT',
    'PROGRESS_TIMEOUT_RESUME_PROMPT',
    'AllAccountsCappedException',
    'PromptBuilder',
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


def _backend_window_wait_secs(resets_at: datetime | None, hits: int, now: datetime) -> float:
    """Seconds to wait out a non-pool backend's cap window: the cooldown
    doubling per consecutive hit, or until *resets_at* when that is later. The
    floor holds when a named reset has already passed, so a backend that keeps
    naming it is never redispatched back to back. The doublings stop at
    ``_MAX_COOLDOWN_DOUBLINGS``."""
    backoff = min(
        _CAP_HIT_COOLDOWN_SECS * 2 ** min(hits - 1, _MAX_COOLDOWN_DOUBLINGS), _MAX_CAP_COOLDOWN_SECS,
    )
    if resets_at is None:
        return backoff
    return max(backoff, (resets_at - now).total_seconds())


def _reset_for_fresh_retry(invoke_kwargs: dict[str, Any]) -> None:
    """Switch the retry loop to a fresh (non-resume) invocation.

    Drops the resume session and its prior total (a fresh dispatch then sends
    the loop's one fresh prompt), and regenerates a pre-allocated session_id
    *when one was set* — the
    prior failed attempt may have already committed that UUID to disk, and
    reusing it on a fresh `--session-id` makes the CLI exit instantly with
    'Session ID … is already in use' (the 2026-05-26 reify-3604 wedge).
    Callers that pass no session_id keep none.
    """
    invoke_kwargs.pop('resume_session_id', None)
    invoke_kwargs.pop('resume_prior_total_cost_usd', None)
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


class _BuilderAnswer(NamedTuple):
    """What the caller's builder said before a re-dispatch."""

    declined: bool
    # The new fresh prompt, or None to keep the last good one.
    prompt: str | None = None


async def _consult_prompt_builder(build_prompt: PromptBuilder, label: str) -> _BuilderAnswer:
    """Ask the caller's builder for the prompt of the re-dispatch about to run.

    A decline (None) is answered as ``declined``.  A builder that raises or
    builds a blank prompt is logged and answered with no prompt, so the
    re-dispatch keeps the last good fresh prompt.
    """
    try:
        built = await build_prompt()
        if built is None:
            logger.warning(
                f'{label}: prompt builder declined the retry — work no longer '
                f'needed; returning the last attempt unretried',
            )
            return _BuilderAnswer(declined=True)
        require_non_blank_prompt(built, context=f'{label} prompt builder')
    except Exception:
        logger.warning(
            f'{label}: prompt builder failed — re-dispatching on the last good prompt',
            exc_info=True,
        )
        return _BuilderAnswer(declined=False)
    return _BuilderAnswer(declined=False, prompt=built)


async def _build_first_prompt(build_prompt: PromptBuilder, label: str) -> str:
    """The first dispatch's prompt, built by a builder-only caller in the slot.

    There is no earlier prompt to fall back on, so a decline or a blank build
    raises ``ValueError`` and a builder exception propagates.
    """
    built = await build_prompt()
    if built is None:
        raise ValueError(
            f'{label}: the prompt builder declined the first dispatch; a prompt '
            f'builder may decline only a retry — check for work before invoking'
        )
    require_non_blank_prompt(built, context=f'{label} prompt builder')
    return built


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


class ReturnReason(StrEnum):
    """Which row of ``decide`` returned the attempt; the executor's log note keys on it."""

    MCP_CONNECT_FAILED = 'mcp_connect_failed'
    FOREIGN_CREDENTIAL_REJECTED = 'foreign_credential_rejected'
    MODEL_NOT_FOUND = 'model_not_found'
    SERVER_ERROR = 'server_error'
    TIMED_OUT_WITH_PROGRESS = 'timed_out_with_progress'
    CLI_REJECTION_SPENT = 'cli_rejection_spent'
    RESUME_FAILED = 'resume_failed'
    FINISHED = 'finished'


class Then(StrEnum):
    """What a cap wait re-dispatches once it is over."""

    FRESH = 'fresh'
    RESUME_IF_ELIGIBLE = 'resume_if_eligible'


@dataclass(frozen=True)
class Return:
    """Return this attempt's result to the caller, for *reason*."""

    reason: ReturnReason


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


# The verdicts whose next dispatch re-leases through the gate, so a cap
# behind them fails over rather than waiting out its banner's reset (row 6).
_POOL_FAILOVER_VERDICTS = frozenset({AccountVerdict.CAPPED, AccountVerdict.UNATTRIBUTED_CAP})


def _pool_cooldown_secs(hits: int, num_accounts: int) -> float:
    """The pool cooldown after *hits* consecutive cap hits: doubles per full cycle, capped.

    The doublings stop at ``_MAX_COOLDOWN_DOUBLINGS``.
    """
    full_cycles = min((hits - 1) // max(num_accounts, 1), _MAX_COOLDOWN_DOUBLINGS)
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
        return Return(ReturnReason.MCP_CONNECT_FAILED)
    # 0: a 401/403 on a call that spent no pool account rejects another credential.
    if isinstance(outcome, AuthFailed) and not attempt.leases_account:
        return Return(ReturnReason.FOREIGN_CREDENTIAL_REJECTED)
    # 1: the leased account's credential was rejected; fail over.
    if verdict is AccountVerdict.AUTH_FAILED:
        return RetryFresh(FreshReason.AUTH_FAILOVER)
    # 2: a missing model fails the same way on every account.
    if isinstance(outcome, ModelNotFound):
        return Return(ReturnReason.MODEL_NOT_FOUND)
    # 3: the CLI rejected the call before any model turn; one free fresh retry.
    if (
        is_cli_invocation_rejected(result)
        and attempt.cli_rejections_used < _MAX_CLI_INPUT_REJECTED_RETRIES
    ):
        return RetryFresh(FreshReason.CLI_REJECTION)
    # 4: a resume that wedged with no output; re-resuming it repeats the hang.
    if isinstance(outcome, ZeroOutputWedge) and attempt.armed:
        return RetryFresh(FreshReason.WEDGED_RESUME)
    # 5: a cap no pool account can fail over (ungated, or an account-less
    # slot): nothing but the cap's own reset makes the next dispatch succeed,
    # so wait that window, then resume if eligible on a pool backend, else
    # retry fresh. A cap never ends the call.
    if isinstance(outcome, CapHit) and verdict not in _POOL_FAILOVER_VERDICTS:
        hits = attempt.cap_hits + 1
        seconds = _backend_window_wait_secs(outcome.resets_at, hits, attempt.observed_at)
        then = Then.RESUME_IF_ELIGIBLE if attempt.leases_account else Then.FRESH
        return _wait_or_give_up(seconds, then, hits, attempt, policy)
    # 6: a gated slot's cap: its account is capped, or the cap is attributed to
    # no account (a lease the pool no longer holds). Either way the next
    # dispatch re-leases through the gate, which can fail over to a healthy
    # account and parks a fully capped pool itself, so cool down a pool cycle,
    # never the banner's reset, then resume if eligible.
    if verdict in _POOL_FAILOVER_VERDICTS:
        hits = attempt.cap_hits + 1
        seconds = _pool_cooldown_secs(hits, policy.num_accounts)
        return _wait_or_give_up(seconds, Then.RESUME_IF_ELIGIBLE, hits, attempt, policy)
    # 7: a provider 5xx is not account-scoped; failing over adds load.
    if isinstance(outcome, ServerError):
        return Return(ReturnReason.SERVER_ERROR)
    # 8: a resume that timed out having made progress; the caller re-resumes it.
    if attempt.armed and is_timed_out_with_progress(result):
        return Return(ReturnReason.TIMED_OUT_WITH_PROGRESS)
    # 9: the CLI refused the armed resume before any model turn; nothing to keep.
    if attempt.armed and is_resume_rejected(result):
        return RetryFresh(FreshReason.RESUME_REJECTED)
    # 10: returned; the reason says which kind of ending it was.
    if is_cli_invocation_rejected(result):
        return Return(ReturnReason.CLI_REJECTION_SPENT)
    if attempt.armed and not result.success:
        return Return(ReturnReason.RESUME_FAILED)
    return Return(ReturnReason.FINISHED)


def _ungated_decision(result: AgentResult, backend: str) -> Decision:
    """One attempt with no gate, classified once: no account was spent, so NOT_ACCOUNT."""
    outcome = classify_invocation(result, strict_confirm=True, backend=backend)
    return Decision(outcome, AccountVerdict.NOT_ACCOUNT, '', None)


def _capped_reason(
    decision: Decision,
    result: AgentResult,
    *,
    budget_usd: float | None,
    max_turns: int | None,
    backend: str,
) -> CapReason | None:
    """What ended one attempt, for its invocations row.

    ``'account'`` for any usage cap — attributed (CAPPED), unattributed, a
    non-pool backend's own window, or an ungated one — since a cap ends the
    run before any configured ceiling could; otherwise the ceiling
    ``classify_cap_kill`` names, or None.
    """
    if isinstance(decision.outcome, CapHit) or decision.verdict is AccountVerdict.CAPPED:
        return CapReason.ACCOUNT
    return classify_cap_kill(result, budget_usd=budget_usd, max_turns=max_turns, backend=backend)


def _attempt_sysprompt_sha(result: AgentResult, invoke_kwargs: Mapping[str, Any]) -> str | None:
    """The system prompt digest an attempt ran under.

    The backend's own ``sysprompt_sha`` names the bytes it wrote, after any
    composition such as ``claude_md_in_system_prompt``; the caller's prompt is
    digested only for a backend that does not stamp one.
    """
    if result.sysprompt_sha:
        return result.sysprompt_sha
    system_prompt = invoke_kwargs.get('system_prompt')
    return sysprompt_sha(system_prompt) if isinstance(system_prompt, str) else None


def _cap_resume_plan(
    result: AgentResult, config_dir: TaskConfigDir | None, resume_on_cap_hit: bool,
) -> tuple[bool, str]:
    """Whether a capped attempt's session is resumed on re-dispatch, and why.

    The two-part rule in ``invoke_with_cap_retry``'s docstring: the session
    must be REACHABLE (its transcript exists under *config_dir*) and
    NON-EMPTY (it records work to continue). Both vetoes need a *config_dir*
    and fire only on affirmative proof; without one the resume is unchecked.
    The reason keeps its 'resuming'/'fresh' prefix first for log greps.
    """
    if not result.session_id:
        return False, 'fresh (no session_id)'
    if not resume_on_cap_hit:
        return False, 'fresh (caller opted out of cap-hit resume)'
    if config_dir is None:
        return True, 'resuming (transcript unchecked — no config dir)'
    if not transcript_exists(config_dir.path, result.session_id):
        return False, 'fresh (transcript unreachable)'
    if not resumable_progress_for_session(config_dir.path, result.session_id):
        return False, 'fresh (no resumable progress)'
    return True, 'resuming (transcript present)'


def _return_note(reason: ReturnReason, decision: Decision, attempt: AttemptFacts) -> str | None:
    """The log note for a returned attempt, worded from decide's *reason*; None when it needs none."""
    outcome, result = decision.outcome, attempt.result
    match reason:
        case ReturnReason.MCP_CONNECT_FAILED:
            names = ', '.join(s.name for s in result.failed_mcp_servers)
            return f'required MCP server(s) failed to connect ({names}) — the caller owns the resume'
        case ReturnReason.FOREIGN_CREDENTIAL_REJECTED:
            return (
                f'{attempt.backend} rejected a credential other than the leased account '
                f'(HTTP {result.api_error_status}) — terminal, no account touched'
            )
        case ReturnReason.MODEL_NOT_FOUND:
            return f'model not found/available ({outcome!r}) — terminal, no failover'
        case ReturnReason.SERVER_ERROR:
            return (
                f'server-side API error ({outcome!r}) — not account-scoped, no '
                f'failover; returned for transient requeue'
            )
        case ReturnReason.TIMED_OUT_WITH_PROGRESS:
            return (
                f'resumed invocation timed out WITH progress (transcript_turns='
                f'{result.transcript_turns}) — returned for the caller to re-resume'
            )
        case ReturnReason.CLI_REJECTION_SPENT:
            return (
                f'CLI rejected the invocation before any model turn again, its '
                f'{_MAX_CLI_INPUT_REJECTED_RETRIES} fresh retry spent — returned. '
                f'Cause: {cli_input_rejection_cause(result.stderr)}'
            )
        case ReturnReason.RESUME_FAILED:
            return (
                f'resumed session ended non-success without a resume rejection '
                f'(turns={result.turns}, cost_usd={result.cost_usd}, subtype={result.subtype!r}) '
                f'— returned to the caller; no fresh retry'
            )
        case ReturnReason.FINISHED:
            return None


async def _write_attempt_row(
    cost_store: CostStore,
    *,
    result: AgentResult,
    capped_reason: CapReason | None,
    invocation_id: str,
    attempt: int,
    returned: bool,
    account_name: str,
    started_at: str,
    completed_at: str,
    resumed: bool,
    sysprompt_sha: str | None,
    run_id: str,
    task_id: str,
    project_id: str,
    model: str,
    role: str,
) -> None:
    """Write one attempt's invocations row; a store failure is logged, never raised.

    ``model`` stays the caller's lineage alias so ``GROUP BY model`` consumers
    are unaffected; the served version goes in ``model_id`` beside it.
    """
    try:
        await cost_store.save_invocation(
            run_id=run_id,
            task_id=task_id or None,
            project_id=project_id,
            account_name=account_name,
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
            started_at=started_at,
            completed_at=completed_at,
            resumed=resumed,
            session_id=result.session_id,
            sysprompt_sha=sysprompt_sha,
            invocation_id=invocation_id,
            attempt=attempt,
            returned=returned,
            resources=result.cgroup_resources,
            attempt_request_id=(
                None if result.remote_attempt is None else result.remote_attempt.request_id
            ),
        )
    except Exception:
        logger.warning('Failed to save invocation cost', exc_info=True)


async def _mark_attempt_returned(cost_store: CostStore, invocation_id: str, attempt: int) -> None:
    """Mark a written attempt as its call's returned one; a store failure is logged, never raised."""
    try:
        await cost_store.mark_attempt_returned(invocation_id=invocation_id, attempt=attempt)
    except Exception:
        logger.warning('Failed to mark the returned invocation attempt', exc_info=True)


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
    build_prompt: PromptBuilder | None = None,
    resume_delivers_prompt: bool = False,
    resume_prompt: str | None = None,
    resume_on_cap_hit: bool = True,
    invoke_fn: Callable[..., Awaitable[AgentResult]] | None = None,
    backend: str = 'claude',
    park_on_frozen_pool: bool = True,
    work_class: WorkClassSource | None = None,
    on_session_start: Callable[[str], None] | None = None,
    clock: RetryClock | None = None,
    placement: CgroupPlacement | None = None,
    api_health: ApiHealthReporter | None = None,
    on_attempt_decided: AttemptDecidedListener | None = None,
    **invoke_kwargs,
) -> AgentResult:
    """Invoke an agent, retrying on usage-cap hits with account failover.

    The loop is an executor over :func:`decide` (S20 C7). Each dispatched
    attempt is classified ONCE, by the gate slot's ``observe``, which applies
    at most one account transition and returns a ``Decision``; ``decide``
    maps that Decision, the attempt's facts and the caller's policy to one
    Step (return, retry fresh, wait, or give up), and the executor carries
    it out. In particular a near-cap failure is the attempt's own failure
    and is returned (D5), while a cap no pool account can fail over (an
    ungated call or an account-less slot) is waited out at its own window,
    and a cap whose token resolves to no account cools down a pool cycle
    like a capped account's, since the next lease can fail over; either way
    its row records ``capped_reason='account'`` (the module docstring's rule).
    Nothing but the classifier decides what a cap is: there is no zero-cost
    instant-exit heuristic (D3).

    Uses exponential backoff: the first pass through all accounts uses the
    base cooldown (5 s).  After each full cycle through every account, the
    cooldown doubles, capped at ``_MAX_CAP_COOLDOWN_SECS`` (300 s).

    On cap hit, if the capped invocation produced a ``session_id``, the
    retry resumes that session via ``--resume`` instead of starting fresh,
    unless the caller passes ``resume_on_cap_hit=False``.
    This preserves all agent progress (tool calls, reasoning) across
    account switches.  Only a resume the CLI rejected before any model turn
    (``is_resume_rejected``) falls back to a fresh invocation with the
    fresh prompt (rebuilt when there is a builder); any other resumed non-success is returned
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
    runs in the gate's ACCOUNT-LESS slot (``invoke_slot(leases_account=False)``):
    it never parks on, leases from or waits behind the pool, is dispatched
    with ``oauth_token=None``, and its verdicts are never an account's. Its
    own backend's cap window is still waited out within
    *cap_wait_sanity_secs*. It still counts toward and is stopped by
    ``usage_cap.session_budget_usd``: the gate's budget check runs before
    each of its dispatches, and its cost joins the gate's tally.

    With no *usage_gate* (the gate-less fused-memory callers: reconciliation,
    judge, curator) the same executor runs with no slot: each attempt is
    dispatched with no ``oauth_token``, classified once here
    (``strict_confirm=True``) and given the verdict ``NOT_ACCOUNT``. There is
    no pool to fail over to, but a cap is still waited out at its own window
    (until the ``resets_at`` it names, else the doubling backoff), then
    resumed when eligible, within the same patience bounds (the module
    docstring's rule). An auth failure and a near-cap failure are returned.
    The pre-turn-rejection retry, the wedged-resume and rejected-resume fresh
    retries and the per-attempt rows apply exactly as on the gated path.

    *work_class* is the caller's class for the allowance reserve
    (plans/allowance-reserve-by-account-prd.md §6.1): a ``WorkClass`` or a
    function returning one, forwarded to ``usage_gate.invoke_slot`` only when
    given, so a gate or double that knows nothing of it is called as before.
    ``None`` is background work, recorded as unclassified. A wait on the
    reserve happens inside the gate's park, so it counts nothing toward
    *max_cap_retries*, and a spent park allowance names the reserve and its
    release time rather than a cap.

    *placement*, when given, is forwarded to every dispatched attempt, and
    the runner makes one child cgroup per spawn
    (``shared/src/shared/cgroup_placement.py``, PRD C5). Each attempt's
    reading (``AgentResult.cgroup_resources``) lands on that attempt's own
    invocations row. A custom *invoke_fn* receives it only when given.
    ``None`` leaves the nine resource columns NULL.

    The slot classifies with ``strict_confirm=True`` (S20 C1), under which a
    successful result is never a cap, so a reply that merely QUOTES a banner
    is returned as the reply it is (task 6042).  A genuine cap under
    ``--output-format json`` always arrives with ``is_error`` true at exit 1
    (measured, task 6213); the one exception is a salvaged structured
    payload, which is finished work and is returned.  Every attempt's cost
    joins the gate's session tally, whatever its verdict.

    The loop has ONE fresh prompt: what a dispatch that resumes nothing
    sends.  A caller ``prompt``, when given, is the first dispatch's fresh
    prompt, checked for blankness before any slot wait (esc-3118-1).  Without
    one, *build_prompt* builds it.  Every re-dispatch re-consults the
    builder, and only the builder ever replaces the fresh prompt.

    *build_prompt*, when provided, is a ``PromptBuilder`` awaited with no
    arguments inside the acquired slot (ungated: at the same point, just
    before the dispatch), after any cooldown or park, so what it builds
    reflects the caller's state at dispatch time, not at the start of a long
    wait, and its cost is paid while holding that slot.  It is awaited before
    EVERY re-dispatch — whatever triggered it (cap hit, auth failure, wedge,
    failed resume, pre-turn CLI rejection) — and before the first dispatch
    too when the caller passes no ``prompt``.  On that first dispatch a
    ``None`` or blank build raises ``ValueError`` and a builder exception
    propagates: no dispatch is made, no attempt row is written and the slot
    is released un-observed.  On a re-dispatch, a good build becomes the
    fresh prompt; a FRESH re-dispatch sends it, a resumed one sends its
    continuation, so there the builder runs mainly for its decline answer — a
    builder should decide whether to decline before it builds.  Returning
    ``None`` cancels the retry: no further dispatch is made and the last
    attempt's result is returned with ``retry_aborted=True`` and
    ``success=False``.  A re-dispatch builder that raises or builds a blank
    prompt is logged and the retry proceeds on the last good fresh prompt
    rather than aborting the loop.  Defaults to ``None``: fresh retries
    replay the caller's ``prompt`` unchanged.

    *resume_delivers_prompt*, when ``True``, delivers the fresh prompt (the
    caller's ``prompt``, else the builder's first build) on a
    caller-initiated resume (``resume_session_id`` pre-set before the first
    invocation) instead of ``CRASH_RECOVERY_RESUME_PROMPT``.  This is for a *live continuation*,
    where the resumed session must receive NEW content it has not seen yet
    (e.g. the steward's per-escalation continuation prompt).  Defaults to
    ``False``, which preserves the crash-recovery contract used by
    ``workflow._invoke``: a crash-recovered session already holds the full
    task context, so the short crash-recovery continuation prompt is sufficient
    and the fresh prompt is sent only by a fresh fallback.

    *resume_prompt* is the continuation a caller-initiated resume's first
    dispatch sends in place of the fresh prompt; ``None`` (the default) means
    ``CRASH_RECOVERY_RESUME_PROMPT``.  It is consulted only when
    ``resume_session_id`` is preset, the fresh prompt still briefs any fresh
    fallback, and it is mutually exclusive with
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

    *on_attempt_decided*, when given, is awaited once for every attempt that
    ended with a result, with that result, which names its account, and
    whether the caller will get it.
    It comes right after the attempt's own row and before any wait, retry,
    return or raise, so a discarded attempt can be wound up before the next
    one starts. An ``Exception`` from it is logged and changes nothing. An
    attempt reported as discarded can still be returned, when the caller's
    prompt builder then declines the retry.

    *label* identifies the caller in log messages (e.g. "Review checkpoint
    [<review_id>]", "Task 7 [implementer]").

    When *cost_store* is provided, every dispatched attempt is recorded as its
    own row via ``save_invocation()`` only, written when its Step is decided
    and before any wait.  The rows of one call share one ``invocation_id``,
    number their ``attempt`` from 1, and only the attempt whose result is
    returned carries ``returned=True``: when the caller's prompt builder
    declines a retry, the last attempt, whose result is returned, is marked
    returned then; a call that ends by raising has no returned row
    (shared/src/shared/invocation_attempts.py).  An attempt whose gate
    handler raises still gets its row before the exception leaves.  Account events belong to the gate, which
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
    transcript exists, so the retry is free and loses nothing.  Once the budget
    is spent the failed result is returned unchanged for normal steward
    handling — a second consecutive rejection is deterministic, not a glitch.

    A result carrying ``failed_mcp_servers`` (the watchdog ended the run on a
    required MCP server's connect failure) is returned after its one dispatch,
    ahead of every other row of the decision table: the caller resumes that
    session itself.

    *clock* supplies the loop's ``monotonic`` and ``sleep`` (``RetryClock``);
    ``None`` is the system clock, looked up per call.

    *api_health*, when given, is the provider-health breaker's reporter
    (``shared/src/shared/api_health.py::ApiHealthReporter``; PRD
    ``plans/server-side-api-error-handling-prd.md`` C4/C1, "Phase 3 adds:
    report to ApiHealthGate").  EVERY dispatched attempt's classified outcome
    (``Decision.outcome``) is reported, not only the returned one, because
    C4's rate denominator is completed invocations.  The report carries
    *task_id* (``''`` becomes ``None``, so a task-less caller never fakes
    failure breadth), the attempt's account and *role*.  An attempt whose
    gate handler raised, or a retry the prompt builder declined, was never
    classified and is not reported.  A reporter that raises is logged at
    WARNING and never fails the invocation.
    """
    model = invoke_kwargs.get('model', 'opus')
    # The loop's ONE fresh prompt (task 6657): what a dispatch that resumes
    # nothing sends.  Seeded from the caller's `prompt` when one is given;
    # a builder-only caller (no `prompt`) has it built inside the first slot.
    # Only the builder replaces it afterwards.  A resumed dispatch sends its
    # armed `continuation` instead: the continuation named by `resume_prompt`
    # (CRASH_RECOVERY_RESUME_PROMPT when None) for a caller-initiated resume,
    # CAP_HIT_RESUME_PROMPT once the cap branch re-arms one.
    # `resume_delivers_prompt` opts a live-continuation caller (the steward)
    # out of the crash-recovery continuation: its resumed session must receive
    # the fresh prompt.
    if resume_delivers_prompt and resume_prompt is not None:
        raise ValueError(
            f'{label}: resume_delivers_prompt and resume_prompt are mutually '
            "exclusive: resume_delivers_prompt sends the caller's prompt, "
            'resume_prompt names a continuation in its place'
        )
    if resume_prompt is not None:
        require_non_blank_prompt(resume_prompt, context=f'{label} resume_prompt')
    fresh_prompt: str | None = None
    builds_first_prompt = 'prompt' not in invoke_kwargs and build_prompt is not None
    if builds_first_prompt:
        # Checked inside the first slot instead: there is no string to check
        # here without building twice (_build_first_prompt).
        pass
    elif invoke_kwargs.get('resume_session_id'):
        # ONE exception type for "blank prompt" (task 3143 amendment): this
        # branch used to raise its own hand-rolled TypeError, so the SAME
        # caller bug surfaced as TypeError or ValueError depending on an
        # unrelated flag — a caller defending against it had to catch both.
        # Delegating also fixes the None shape: an explicitly-passed
        # `prompt=None` used to die on `None.strip()` with an incidental
        # AttributeError instead of this deliberate, well-messaged raise —
        # precisely the shape the guard exists to catch loudly.  The
        # resume-specific rationale rides along as `detail` so nothing is lost.
        require_non_blank_prompt(
            invoke_kwargs.get('prompt'),
            context=f'{label} (resume_session_id set)',
            detail=(
                'On a resume invocation the prompt is the real task context '
                'kept for fresh-fallback recovery if the resume fails; passing '
                'an empty or missing prompt silently corrupts that fallback.'
            ),
        )
        fresh_prompt = invoke_kwargs['prompt']
    else:
        # Non-resume invocation: the prompt IS the whole request, so a blank one
        # is always a caller bug.  Raised here — before any invoke_slot is
        # acquired — so a blank prompt never consumes an account slot, never
        # burns a dispatch, and never reaches the CLI as an opaque argument
        # error (esc-3118-1).  Same guard, same exception type as the resume
        # branch above; only the context/detail differ.
        require_non_blank_prompt(invoke_kwargs.get('prompt'), context=f'{label}')
        fresh_prompt = invoke_kwargs['prompt']
    continuation: str | None = None
    if invoke_kwargs.get('resume_session_id') and not resume_delivers_prompt:
        continuation = CRASH_RECOVERY_RESUME_PROMPT if resume_prompt is None else resume_prompt
    clock = clock or RetryClock.system()
    consecutive_cap_hits = 0
    cli_input_rejected_retries = 0
    num_accounts = max(usage_gate.account_count, 1) if usage_gate else 1
    policy = RetryPolicy(
        resume_on_cap_hit=resume_on_cap_hit,
        cap_wait_sanity_secs=cap_wait_sanity_secs,
        max_cap_retries=max_cap_retries,
        num_accounts=num_accounts,
    )
    # One id links every attempt's invocations row for this call (S20 D6).
    invocation_id = uuid.uuid4().hex
    retry_start = clock.monotonic()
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

    def _log_cap_wait(now: float, elapsed: float, cooldown: float) -> None:
        """A structured 'cap_wait' JSON log, at most once per _CAP_WAIT_LOG_INTERVAL_SECS."""
        nonlocal last_cap_wait_log_at
        if (
            last_cap_wait_log_at is not None
            and now - last_cap_wait_log_at < _CAP_WAIT_LOG_INTERVAL_SECS
        ):
            return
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
    # Attempts dispatched so far.  Every re-dispatch consults the caller's
    # builder; the first does only when the builder supplies its prompt.
    dispatches = 0
    retry_aborted = False
    # The last dispatched attempt's own facts, stamped onto the returned result.
    last_resumed = False
    last_sysprompt_sha: str | None = None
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

    # One executor for gated and ungated calls (S20 C7). Ungated, there is no
    # pool to fail over to: the attempt is classified here and its verdict is
    # NOT_ACCOUNT, so the pool rows (1, 6) cannot match, while decide's row 5
    # still waits a cap out at its own window (Leo's rule 2026-12-20).
    leases_account = _spends_leased_account(backend, invoke_kwargs)
    slot_kwargs = {} if work_class is None else {'work_class': work_class}
    placement_kwargs: dict[str, Any] = {} if placement is None else {'placement': placement}
    while True:
        # An exit stack rather than `async with invoke_slot(...) as slot`,
        # so the handler below covers slot ENTRY only.
        async with contextlib.AsyncExitStack() as slot_exit:
            try:
                slot = None if usage_gate is None else await slot_exit.enter_async_context(
                    usage_gate.invoke_slot(
                        model=model,
                        backend=backend,
                        leases_account=leases_account,
                        park=park_on_frozen_pool,
                        max_wait_secs=(
                            None if cap_wait_deadline is None
                            else max(0.0, cap_wait_deadline - clock.monotonic())
                        ),
                        **slot_kwargs,
                    ),
                )
            except PoolFrozen as frozen:
                if not park_on_frozen_pool:
                    raise
                elapsed = clock.monotonic() - retry_start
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
            # park: a declined retry, or a first build that raises, leaves
            # the slot un-observed, so __aexit__ releases its claim and
            # accumulates nothing.
            if build_prompt is not None:
                if dispatches:
                    answer = await _consult_prompt_builder(build_prompt, label)
                    if answer.declined:
                        retry_aborted = True
                        break
                    if answer.prompt is not None:
                        fresh_prompt = answer.prompt
                elif builds_first_prompt:
                    fresh_prompt = await _build_first_prompt(build_prompt, label)
            invoke_kwargs['prompt'] = (
                continuation
                if invoke_kwargs.get('resume_session_id') and continuation is not None
                else fresh_prompt
            )
            # slot.account_name derives from slot.lease, the SAME
            # account slot.token came from (task W4-δ, PRD §7.4). An
            # ungated dispatch presents no token at all.
            account_name = '' if slot is None else slot.account_name
            token_kwargs: dict[str, Any] = {} if slot is None else {'oauth_token': slot.token}
            if config_dir:
                config_dir.recreate_if_missing()
            logger.info(f'{label}: dispatching on account {account_name!r}')
            _announce_session_start(on_session_start, invoke_kwargs)
            armed_session_id = invoke_kwargs.get('resume_session_id')
            started_at = datetime.now(UTC).isoformat()
            result = await invoke(
                **invoke_kwargs,
                **token_kwargs,
                **placement_kwargs,
                config_dir=config_dir.path if config_dir else None,
            )
            completed = datetime.now(UTC)
            completed_at = completed.isoformat()
            dispatches += 1
            result.account_name = account_name
            last_resumed = bool(armed_session_id)
            last_sysprompt_sha = _attempt_sysprompt_sha(result, invoke_kwargs)
            if (
                cap_rearmed_session_id is not None
                and armed_session_id == cap_rearmed_session_id
            ):
                cap_hit_resume_session_ids.append(cap_rearmed_session_id)
                cap_rearmed_session_id = None
            # This attempt's row writer: only capped_reason and returned are
            # left to the outcome.
            write_row = functools.partial(
                _write_attempt_row,
                result=result,
                invocation_id=invocation_id,
                attempt=dispatches,
                account_name=account_name,
                started_at=started_at,
                completed_at=completed_at,
                resumed=last_resumed,
                sysprompt_sha=last_sysprompt_sha,
                run_id=run_id,
                task_id=task_id,
                project_id=project_id,
                model=model,
                role=role,
            )
            try:
                decision = (
                    _ungated_decision(result, backend) if slot is None
                    else slot.observe(result)
                )
            except BaseException:
                # A gate handler raised: the attempt was still dispatched and
                # billed, so its row is written before the exception leaves.
                if cost_store:
                    await write_row(
                        cost_store,
                        capped_reason=classify_cap_kill(
                            result,
                            budget_usd=invoke_kwargs.get('max_budget_usd'),
                            max_turns=invoke_kwargs.get('max_turns'),
                            backend=backend,
                        ),
                        returned=False,
                    )
                raise

        await _report_attempt_outcome(
            api_health,
            decision.outcome,
            task_id=task_id or None,
            account=account_name,
            role=role,
            label=label,
        )
        now = clock.monotonic()
        facts = AttemptFacts(
            result=result,
            backend=backend,
            leases_account=leases_account,
            armed=last_resumed,
            cli_rejections_used=cli_input_rejected_retries,
            cap_hits=consecutive_cap_hits,
            elapsed_secs=now - retry_start,
            observed_at=completed,
        )
        step = decide(decision, facts, policy)
        # This attempt's row is written NOW, before any wait, so a
        # capped attempt's spend is in the store during its cooldown.
        if cost_store:
            await write_row(
                cost_store,
                capped_reason=_capped_reason(
                    decision, result,
                    budget_usd=invoke_kwargs.get('max_budget_usd'),
                    max_turns=invoke_kwargs.get('max_turns'),
                    backend=backend,
                ),
                returned=isinstance(step, Return),
            )
        await _report_attempt_decided(
            on_attempt_decided, result, returned=isinstance(step, Return), label=label,
        )

        if isinstance(step, Return):
            note = _return_note(step.reason, decision, facts)
            if note is not None:
                logger.warning(f'{label}: on account {account_name!r}: {note}')
            break
        if isinstance(step, GiveUp):
            raise _cap_patience_spent(step.why, step.cap_hits, step.elapsed_secs)
        if isinstance(step, RetryFresh):
            if step.reason is FreshReason.AUTH_FAILOVER:
                logger.warning(
                    f'{label}: account {account_name} auth-failed '
                    f'(HTTP {result.api_error_status}) — failing over',
                )
            elif step.reason is FreshReason.CLI_REJECTION:
                cli_input_rejected_retries += 1
                logger.warning(
                    f'{label}: CLI rejected the invocation before any model turn '
                    f'(no prompt reached the CLI) on account {account_name} — '
                    f'retrying fresh '
                    f'({cli_input_rejected_retries}/{_MAX_CLI_INPUT_REJECTED_RETRIES}). '
                    f'Cause: {cli_input_rejection_cause(result.stderr)}',
                )
            elif step.reason is FreshReason.WEDGED_RESUME:
                logger.warning(
                    f'{label}: zero-output timed-out invocation '
                    f'(duration_ms={result.duration_ms}) — clearing wedged '
                    f'resume_session_id={armed_session_id} before retry',
                )
            else:
                resume_fallbacks += 1
                resume_fallback_session_ids.append(str(armed_session_id))
                logger.warning(
                    f'{label}: resume rejected by the CLI before any model turn '
                    f'(session_id={armed_session_id}) — retrying fresh. '
                    f'Cause: {resume_rejection_cause(result.stderr)}',
                )
            _reset_for_fresh_retry(invoke_kwargs)
            continue

        # Wait: a cap. Carry the hit count, arm the re-dispatch, sleep.
        consecutive_cap_hits = step.cap_hits
        if step.then is Then.FRESH:
            _reset_for_fresh_retry(invoke_kwargs)
            outcome = decision.outcome
            resets_at = outcome.resets_at if isinstance(outcome, CapHit) else None
            logger.warning(
                f'{label}: cap hit no pool account can fail over (backend={backend}, '
                f'resets_at={resets_at}) — sleeping {step.seconds:.0f}s then retrying fresh',
            )
        else:
            # Cross-account resume is measured safe: plans/cross-account-resume-measurement.md.
            resume, resume_or_fresh = _cap_resume_plan(
                result, config_dir, resume_on_cap_hit,
            )
            if resume:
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
                continuation = CAP_HIT_RESUME_PROMPT
            else:
                _reset_for_fresh_retry(invoke_kwargs)
            acct_name = usage_gate.active_account_name if usage_gate else None
            if acct_name:
                logger.warning(
                    f'{label}: cap hit ({consecutive_cap_hits} consecutive), '
                    f'sleeping {step.seconds:.0f}s then {resume_or_fresh} on account {acct_name}',
                )
            else:
                logger.warning(
                    f'{label}: cap hit on all accounts ({consecutive_cap_hits} consecutive), '
                    f'sleeping {step.seconds:.0f}s then waiting for reset ({resume_or_fresh})',
                )
        _log_cap_wait(now, facts.elapsed_secs, step.seconds)
        with waiting(SpanKind.LIMIT_WAIT):
            await clock.sleep(step.seconds)
    if retry_aborted:
        result.retry_aborted = True
        result.success = False
        # The caller gets the last attempt's result after all: its row,
        # written returned=False when the retry was decided, is the returned one.
        if cost_store:
            await _mark_attempt_returned(cost_store, invocation_id, dispatches)

    result.resume_fallbacks = resume_fallbacks
    result.resume_fallback_session_ids = tuple(resume_fallback_session_ids)
    result.resumed = last_resumed
    result.sysprompt_sha = last_sysprompt_sha
    result.cap_hit_resume_session_ids = tuple(cap_hit_resume_session_ids)
    return result


async def _report_attempt_decided(
    listener: AttemptDecidedListener | None,
    result: AgentResult,
    *,
    returned: bool,
    label: str,
) -> None:
    """Tell *listener* what became of one attempt; its ``Exception`` is logged, never raised."""
    if listener is None:
        return
    try:
        await listener(result, returned)
    except Exception as exc:
        logger.warning(
            f'{label}: telling the caller what became of an attempt failed — '
            f'the invocation is unaffected: {exc!r}', exc_info=True,
        )


async def _report_attempt_outcome(
    api_health: ApiHealthReporter | None,
    outcome: InvocationOutcome,
    *,
    task_id: str | None,
    account: str,
    role: str,
    label: str,
) -> None:
    """Report one classified attempt to the provider-health breaker, if wired.

    The breaker is fleet-wide and the executor is every invocation's choke
    point, so a reporter bug must never fail an invocation: any ``Exception``
    is logged at WARNING, naming *label*, and swallowed.  Cancellation
    (``CancelledError``, a ``BaseException``) still propagates.
    """
    if api_health is None:
        return
    try:
        await api_health.report(outcome, task_id=task_id, account=account, role=role)
    except Exception as exc:
        logger.warning(
            f'{label}: reporting {outcome!r} to the provider-health gate failed — '
            f'the invocation is unaffected: {exc!r}'
        )
