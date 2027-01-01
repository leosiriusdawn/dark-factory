"""The CLI result leaf: what one Claude CLI run said, and what it means (S20 C4).

``AgentResult`` is the parsed result of one CLI invocation and ``CliSubtype``
is the vocabulary of its ``subtype``.  ``parse_claude_output`` turns a
finished process (``SubprocessResult``) into an ``AgentResult``, and the
predicates read one: ``is_zero_output_timeout``, ``is_timed_out_with_progress``,
``is_server_error_status``, ``is_cli_invocation_rejected``,
``is_resume_rejected`` and ``classify_cap_kill``.

A leaf: it imports only ``shared.process_cost``, ``shared.vllm_bridge_route``,
``shared.cost_store``, ``shared.mcp_connect_status`` and the standard library, so ``shared.invocation_outcome``
and ``shared.agent_failure`` can build on it without importing
``shared.cli_invoke`` (``shared/tests/test_cli_invoke_layering.py``).
"""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, TypeGuard

from shared.cgroup_placement import AttemptResources
from shared.cost_store import CapReason
from shared.mcp_connect_status import FailedMcpServer
from shared.process_cost import ProcessCostBasis, derive_process_cost

# The wire name of the synthetic tool ``--json-schema`` output rides on; its
# home is ``shared.transcript``.  ``parse_claude_output`` reads it to spot a
# denied schema tool.
from shared.transcript import SCHEMA_OUTPUT_TOOL
from shared.vllm_bridge_route import BridgeSettings

__all__ = [
    'AgentResult',
    'CliSubtype',
    'classify_cap_kill',
    'is_aware',
    'is_cli_invocation_rejected',
    'is_server_error_status',
    'is_timed_out_with_progress',
    'is_zero_output_timeout',
]

logger = logging.getLogger(__name__)


class CliSubtype(StrEnum):
    """Every ``AgentResult.subtype`` spelling this repo knows (S20 C4).

    The first three are the claude CLI's own ``result.subtype`` wire values,
    measured.  The rest are minted by this repo, mostly by
    ``parse_claude_output`` when the CLI gave it no JSON envelope to read.

    A member is a ``str``: it compares and hashes like its value, and
    ``str()``, ``format()``, ``json`` and sqlite all yield the bare value.
    ``repr()`` does too, so every ``subtype={result.subtype!r}`` an operator
    reads renders as it did when the subtype was a plain str.

    ``AgentResult.subtype`` is a member, or the raw str the CLI sent when it
    is a spelling nobody has measured yet (``parse``), or ``''``.
    """

    # The claude CLI's result.subtype wire values.
    SUCCESS = 'success'
    ERROR_MAX_TURNS = 'error_max_turns'
    ERROR_MAX_BUDGET_USD = 'error_max_budget_usd'
    # Minted by this repo.
    ERROR = 'error'
    ERROR_EMPTY_OUTPUT = 'error_empty_output'
    ERROR_CLI_INPUT_REJECTED = 'error_cli_input_rejected'
    ERROR_TIMEOUT_KILLED_WITH_PROGRESS = 'error_timeout_killed_with_progress'
    TEXT_OUTPUT = 'text_output'
    # Minted by non-claude backends when the session store has no usable session.
    ERROR_NO_SESSION = 'error_no_session'
    ERROR_NO_ROOT_SESSION = 'error_no_root_session'
    # Minted by a backend restricted to one login: it refused to spawn because
    # that login is absent.
    ERROR_CHATGPT_LOGIN_ABSENT = 'error_chatgpt_login_absent'

    def __repr__(self) -> str:
        return repr(self.value)

    @property
    def minted(self) -> bool:
        """True when this repo mints the spelling; False for a CLI wire value."""
        return self not in _WIRE_SUBTYPES

    @classmethod
    def parse(cls, raw: object) -> CliSubtype | str:
        """The member spelled *raw*; else *raw* itself when it is a str; else ``''``.

        An unknown str survives unchanged, so a subtype the CLI starts sending
        tomorrow still reaches every diagnostic verbatim.
        """
        if not isinstance(raw, str):
            return ''
        try:
            return cls(raw)
        except ValueError:
            return raw


_WIRE_SUBTYPES = frozenset({
    CliSubtype.SUCCESS,
    CliSubtype.ERROR_MAX_TURNS,
    CliSubtype.ERROR_MAX_BUDGET_USD,
})


# The CLI rejected the invocation because no prompt ever reached it
# (esc-3118-1, 2026-07-28 ~16:31Z).  The claude backend is 100%
# stdin-dependent — ``build_claude_argv`` emits no positional prompt and no
# ``-`` stdin marker — so when the prompt never lands on the child's stdin the
# CLI exits on ARGUMENT VALIDATION, *before contacting the API*.  A cap message
# therefore can never coexist with this text.  Matched case-insensitively.
# Shared by ``is_cli_invocation_rejected`` and ``parse_claude_output``'s
# subtype minting below, and spliced into
# ``shared.invocation_outcome.NON_CAP_CLI_ERROR_MARKERS``.
CLI_INPUT_REQUIRED_MARKERS = [
    'input must be provided either through stdin or as a prompt argument',
]

# An unresolvable `--resume` (task 3578). Like the --session-id collision in
# ``shared.invocation_outcome.NON_CAP_CLI_ERROR_MARKERS``, the CLI resolves the
# session id against the on-disk transcript store and exits BEFORE contacting
# the API, so a usage cap can never be the cause.  Without this positive
# non-cap attribution the zero-cost/instant heuristic in invoke_with_cap_retry
# reports a SYNTHETIC cap hit and churns a HEALTHY account through compounding
# cooldowns for a local error the API never saw.  Shared with
# ``is_resume_rejected`` below (task 5579), the gate on invoke_with_cap_retry's
# fresh retry of a resume, so the string that rules out a cap and the string
# that licenses discarding the session are one definition.
#
# A genuine rejection exits in about 1s, inside the net's 5000 ms window, so
# this marker both prevents a synthetic cap and licenses the fresh retry
# (task 5579). Third instance of this class, after reify-3604 (--session-id
# collision) and the 2026-07-29 ServerError escape.
#
# Text and its STDERR placement MEASURED against Claude Code CLI 2.1.236 on
# 2026-08-19, not guessed: the CLI prints
# `No conversation found with session ID: <uuid>` on stderr and exits 1.
# classify scans `combined = f'{stderr}\n{output}'`, so stderr is seen.
# Re-measured on CLI 2.1.314 on 2026-10-31: identical text, stderr, exit 1,
# empty stdout
# (shared/src/shared/testing_resume_rejection.py::measured_resume_rejection).
RESUME_REJECTED_MARKERS = [
    'no conversation found with session id',
]


def is_aware(moment: datetime | None) -> bool:
    """Whether *moment* is a tz-aware datetime: the invariant of
    ``AgentResult.provider_retry_at``, and the only reset the retry loop can
    subtract its aware clock from (a naive one raises TypeError mid-wait)."""
    return moment is not None and moment.tzinfo is not None and moment.utcoffset() is not None


@dataclass(frozen=True)
class RemoteAttempt:
    """Which journaled attempt, on which other machine, produced a result."""

    request_id: str
    host: str


@dataclass
class AgentResult:
    """Structured result from a CLI agent invocation.

    Fields:
    - ``success``: whether the agent completed without error
    - ``output``: the primary text response from the agent
    - ``cost_usd``: what THIS CLI process cost in USD (0.0 if not reported by
      the provider).  For a resumed Claude session it is derived by
      ``shared.process_cost.derive_process_cost`` and is never the session's
      running total; ``cost_basis`` says how it was obtained
    - ``duration_ms``: wall-clock time in milliseconds
    - ``turns``: the CLI's ``num_turns``, not the ``--max-turns`` quantity; see
      ``agentic_turns`` (0 if not tracked)
    - ``session_id``: provider session identifier for resumption
    - ``structured_output``: parsed JSON output if an output schema was requested
    - ``subtype``: the result subtype: a ``CliSubtype`` member, else the raw
      str the CLI sent when no member spells it, else ``''``
    - ``stderr``: captured stderr from the CLI process
    - ``account_name``: the OAuth account used for this invocation
    - ``timed_out``: True when the subprocess was killed by a wall-clock timeout
    - ``schema_salvaged``: True when the CLI reported is_error=True but a valid
      ``structured_output`` was present, so the call is treated as success. The
      salvage branch fires whenever a dict structured payload accompanies an
      is_error result — which makes a *surfaced* ``error_max_turns`` failure
      itself proof that no *dict* payload was attached (a non-dict
      ``structured_output`` is a payload that IS present yet still is not
      salvaged — see
      ``test_is_error_with_non_dict_structured_output_not_salvaged`` — whereas
      a dict payload would already have flipped the result to success before a
      caller ever saw the failure). Measured by
      ``fused-memory/scripts/probe_schema_max_turns.py``, whose docstring
      records the runs and the CLI versions they used: ``error_max_turns``
      almost never carries a completed JSON schema
      tool-use turn — the model spent its turns on prose and never invoked
      the schema tool — so at that boundary salvage is rarely a backstop and
      usually has nothing to recover. Re-run the probe to re-check this claim
      if CLI turn-budget behavior changes.
    - ``schema_tool_denied``: True when the CLI reported is_error=True with NO
      structured payload AND a ``StructuredOutput`` permission denial — i.e. the
      schema tool itself was blocked.  This is a systemic config break (the
      ``--tools ''`` substitution no longer permits the schema tool), NOT a
      flaky candidate.  ``success`` stays False (NOT salvaged); callers should
      raise a loud, un-suppressed escalation so the substitution gets fixed.
    - ``ended_awaiting_background``: True when the run ended its turn while a
      background task it started was still pending — a confirmed background
      launch (see ``detect_ended_awaiting_background`` for the contract), never
      subsequently REAPED, where a reap
      is a ``BashOutput``/``KillShell``/``KillBash`` poll-or-kill, a tool_use
      of any kind whose input references the launch's id / output-file path as
      recorded in its tool_result (task 3639), OR a delivered task-notification
      naming the launch (task 5986; see
      ``detect_ended_awaiting_background`` for the full contract).  The headless
      one-shot ``claude --print`` session exits subtype=success and silently
      abandons the pending work (Reify-5164 RCA).  ``parse_claude_output``
      downgrades ``success`` to False when this is set on an otherwise-successful
      run, so existing non-success handling retries/resumes.  Stamped by
      ``run_cli_subprocess`` on the normal-exit path from the parsed transcript
      records (via ``detect_ended_awaiting_background``; the
      ``ended_awaiting_background_for_session`` seam is the equivalent
      standalone helper).
    - ``proc_tree``: human-readable snapshot of the subprocess process group
      captured by ``snapshot_process_group(pgid)`` at the top of the
      ``TimeoutError`` handler in ``run_cli_subprocess`` — i.e. while the wedged
      children are still alive and their ``/proc`` entries are readable.
      Empty string when the invocation did not time out.  Surfaced, head-capped,
      in ``classify_agent_failure``'s ``diagnostic_detail``, and persisted by
      ``orchestrator/src/orchestrator/workflow.py::TaskWorkflow._capture_zero_output_evidence``
      to the path
      ``orchestrator/src/orchestrator/artifacts.py::TaskArtifacts.zero_output_evidence_path``
      derives, under the task's TASK root (task 1739).
    - ``resume_fallbacks``: how many times THIS invocation armed ``--resume``
      and fell back to a fresh session because the CLI REJECTED the resume
      before any model turn (``is_resume_rejected``; tasks 3578, 5579).
      Stamped by ``invoke_with_cap_retry`` at its single return point from a
      loop-local counter — the retry loop rebinds ``result`` on every pass, so
      a count stamped onto a discarded attempt would be lost by construction.
      ``shared`` has no event store, so this field is the carrier the
      orchestrator reads to emit ``session_resume_failed`` (``stage='cli'``)
      for a resume the CLI rejected.  Counts fallbacks TAKEN, not resumes
      armed — a resume that survived leaves it 0, and so does a resumed run
      that did work and then ended non-success: that run is returned, not
      retried.

      READ THE PREDICATE EXACTLY: it counts every rejected resume this loop
      made, which includes a resume **the loop itself re-armed** after a cap
      hit (the cap branch sets
      ``invoke_kwargs['resume_session_id'] = result.session_id``).  A caller
      that never passed ``resume_session_id`` can therefore still come back
      with a non-zero count, so a consumer asking "did the resume *I* adopted
      survive?" must corroborate against its OWN armed session id rather than
      treat this counter as that answer.
    - ``resume_fallback_session_ids``: the session ids those fallbacks actually
      dropped, oldest first, one per increment of ``resume_fallbacks``.  The
      count alone cannot name them: ``_reset_for_fresh_retry`` regenerates the
      pre-allocated ``session_id`` and a cap re-arm replaces the armed id with
      ``result.session_id``, so neither the caller's id nor the final
      ``result.session_id`` is reliably the session that was lost.  A tuple
      (not a list) so the default is a safe immutable dataclass default.
    - ``stop_reason``: the CLI result JSON's ``stop_reason`` (None when absent
      or not a string); ``'refusal'`` marks an API-side usage-policy refusal.
    - ``retry_aborted``: True when the caller's prompt builder declined a retry
      ``invoke_with_cap_retry`` was about to make, so this is the last
      attempt's result returned unretried.  Never a success: every attempt
      that triggers a retry was already judged unusable.
    - ``bridge_settings``: the vLLM bridge's settings when this invocation went through
      it (stamped by ``_invoke_claude``); None when the CLI reached its
      endpoint directly.
    """

    success: bool
    output: str
    cost_usd: float = 0.0
    duration_ms: int = 0
    turns: int = 0
    session_id: str = ''
    structured_output: Any = None
    subtype: CliSubtype | str = ''
    stderr: str = ''
    account_name: str = ''
    input_tokens: int | None = None
    output_tokens: int | None = None
    cache_read_tokens: int | None = None
    cache_create_tokens: int | None = None
    timed_out: bool = False
    schema_salvaged: bool = False
    schema_tool_denied: bool = False
    ended_awaiting_background: bool = False
    api_error_status: int | None = None
    api_error: str | None = None
    """The CLI result JSON's ``api_error`` verbatim when it is a str, else None.
    ``'usage_limit_reached'`` marks an account usage cap, which
    ``shared/src/shared/invocation_outcome.py::classify_invocation`` reads; it
    carries no reset time."""
    provider_retry_at: datetime | None = None
    """When the provider said its refusal lifts, UTC-aware (``is_aware``): an HTTP retry-after
    taken against the run's completion, or a plan bucket's named reset. None
    when it named none. A CapHit from
    ``shared/src/shared/invocation_outcome.py::classify_invocation`` takes it
    as ``resets_at``."""
    proc_tree: str = ''
    resume_fallbacks: int = 0
    resume_fallback_session_ids: tuple[str, ...] = ()
    stop_reason: str | None = None
    retry_aborted: bool = False
    transcript_turns: int | None = None
    """Number of assistant turns counted from a record of the session that
    outlives the process: the claude CLI's on-disk JSONL transcript, or a
    backend's own session store.  None when the backend keeps no such record
    or it could not be read or located, which means unknown, never zero.  On
    the claude path it is stamped on both the SIGTERM/SIGKILL timeout path
    and the normal-exit path, each time derived from that path's single
    transcript read alongside its other signals."""
    model_id: str | None = None
    """The exact model id the CLI actually served (e.g. ``claude-opus-5``),
    read from the on-disk transcript via ``detect_transcript_model_id``; None
    when the transcript could not be read or carries no real id.  Deliberately
    distinct from the caller-supplied lineage alias (``opus``/``sonnet``) that
    callers record as ``model`` — that alias names the routing choice, this
    names the version that answered."""
    agentic_turns: int | None = None
    """The model round-trips this process made, the quantity ``--max-turns``
    bounds; None when unknown. Definition:
    ``shared/src/shared/agentic_turns.py::count_agentic_turns``."""
    cost_basis: ProcessCostBasis = ProcessCostBasis.REPORTED
    """How ``cost_usd`` was obtained: the CLI's own figure, the delta over the
    resumed session's prior total, or the priced usage block."""
    reported_total_cost_usd: float | None = None
    """The CLI's ``total_cost_usd`` verbatim, None when absent or malformed.  A
    caller passes it back as ``resume_prior_total_cost_usd`` when it next
    resumes this ``session_id``."""
    cost_delta_clamped: bool = False
    """True when a prior total was supplied for this resume and the delta over
    it was rejected as implausible, so ``cost_usd`` fell back."""
    unregistered_mcp_servers: frozenset[str] = frozenset()
    """Per-invocation MCP servers the caller required that never registered.
    Three sources stamp it: the session transcript for the Claude CLI;
    ZCode's run-home log for the zcode backend
    (``orchestrator/src/orchestrator/agents/zcode_backend.py::unregistered_mcp_servers``);
    and, with no log at all because zcode was never launched, a prestarted
    server that never answered its readiness ping
    (``orchestrator/src/orchestrator/agents/zcode_backend.py::mcp_not_ready_result``).
    Empty means none missing or not checked."""
    failed_mcp_servers: tuple[FailedMcpServer, ...] = ()
    """The required MCP servers this process's transcript reported failed to
    connect. Set only when the watchdog ended the run for that reason
    (``MCP_CONNECT_FAILED``), and such a run is never a success. Distinct from
    ``unregistered_mcp_servers``, which the orchestrator stamps once its
    recovery gives up."""
    bridge_settings: BridgeSettings | None = None
    resumed: bool = False
    """True when the returned attempt was dispatched with ``--resume``.  A
    backend stamps it from the argv it spawned, via ``parse_claude_output``;
    ``invoke_with_cap_retry`` re-stamps it at its single exit from the
    dispatched attempt's own ``resume_session_id``, which is authoritative."""
    sysprompt_sha: str | None = None
    """``shared.sysprompt_digest.sysprompt_sha`` of the system-prompt bytes the
    returned attempt sent; None when it carried none.  A backend stamps it from
    the prompt it hands ``build_claude_argv``, after any composition such as
    ``claude_md_in_system_prompt``; ``invoke_with_cap_retry`` carries it to its
    single exit, digesting the caller's prompt only when no backend stamped."""
    permission_denied_tools: tuple[str, ...] = ()
    """The ``tool_name`` of each CLI ``permission_denials`` entry, in CLI order,
    on every dict-JSON result whatever its verdict: an agent reaching for tools
    its envelope forbids is the direct signature of a missing charter."""
    cap_hit_resume_session_ids: tuple[str, ...] = ()
    """One entry per DISPATCHED ``--resume`` that ``invoke_with_cap_retry``
    itself armed after a cap hit, oldest first; a re-armed resume the loop
    never dispatched is absent.  ``shared`` has no event store, so this is the
    carrier the orchestrator reads to emit ``cap_hit_resume``.  Stamped only
    by ``invoke_with_cap_retry``, at its single exit."""
    cgroup_resources: AttemptResources | None = None
    """This attempt's C5 cgroup reading; None when no placement was attempted."""
    remote_attempt: RemoteAttempt | None = None
    """The attempt on another machine that produced this result; None for a run
    on this machine. Only the orchestrator's dispatcher sets it, from its own
    journal; a worker never does."""


@dataclass(frozen=True)
class SubprocessResult:
    stdout: str
    stderr: str
    returncode: int
    duration_ms: int
    timed_out: bool = False
    proc_tree: str = ''
    transcript_turns: int | None = None
    ended_awaiting_background: bool = False
    """True when the normal-exit transcript ended its turn with a still-pending
    background task (a confirmed background launch; see
    ``detect_ended_awaiting_background`` for the contract); carried into
    AgentResult and used by
    parse_claude_output to downgrade success→failure.  Never set on the
    timeout path (a timed-out run is already non-success)."""
    model_id: str | None = None
    """The exact CLI-served model id read from the transcript on BOTH the
    normal-exit and timeout paths, or None when unavailable; carried verbatim
    into ``AgentResult.model_id``.  Distinct from the caller's lineage alias
    passed in as ``run_cli_subprocess``'s ``model``."""
    agentic_turns: int | None = None
    """The model round-trips this process made, the quantity ``--max-turns``
    bounds; None when unknown. Definition:
    ``shared/src/shared/agentic_turns.py::count_agentic_turns``."""
    failed_mcp_servers: tuple[FailedMcpServer, ...] = ()
    """The required MCP servers this process's transcript reported failed to
    connect. Only an ``MCP_CONNECT_FAILED`` watchdog kill sets it
    (``shared/src/shared/watchdog_bounds.py::KillRegime``)."""
    cgroup_resources: AttemptResources | None = None
    """This attempt's C5 cgroup reading; None when no placement was attempted."""


def is_zero_output_timeout(result: AgentResult) -> bool:
    """Return True when *result* is a fresh-invocation zero-output CLI wedge.

    Classification is transcript-authoritative when ``transcript_turns`` is
    available (i.e. not None):

    - ``transcript_turns == 0`` → True  (no real work; genuine pre-turn wedge)
    - ``transcript_turns > 0``  → False (work was done; reify-4415 case)

    When ``transcript_turns is None`` (transcript not read or not available),
    falls back to the legacy heuristic: ``turns == 0 and cost_usd == 0.0``.
    An unreadable transcript NEVER upgrades a wedge to "progress" — the None
    case always degrades to today's conservative behavior (PRD decision #3).

    The predicate is the single canonical definition shared by:

    - The RESUME-variant wedge guard in ``invoke_with_cap_retry`` (~line 644,
      task 1532): clears the wedged ``resume_session_id`` so the cap-retry
      loop does not re-resume an orphaned provider session.

    - The FRESH-invocation circuit breaker in ``workflow._execute_iterations``
      (task 1739): fast-fails to BLOCKED after
      ``config.max_consecutive_zero_output_timeouts`` consecutive such results
      instead of burning the full ``max_execute_iterations`` budget (~3.3h).

    Root causes:
    - reify-4429 (2026-06-11): 10/10 implementer iterations hung pre-first-turn
      with no recoverable session state → zero_output_timeout True (correct).
    - reify-4415: 43 assistant turns over 1198s, killed mid-work → zero turns
      and cost in JSON output → previously mis-classified as wedge (now fixed
      when transcript_turns is stamped by run_cli_subprocess).
    """
    if not result.timed_out:
        return False
    if result.transcript_turns is not None:
        return result.transcript_turns == 0
    # Legacy fallback: transcript not available — use JSON-output fields.
    # Log so that 'transcript not located for a possibly-productive run' is
    # diagnosable rather than silently degrading to the conservative wedge path.
    logger.debug(
        'is_zero_output_timeout: timed_out=True but transcript_turns=None '
        '(transcript could not be located for session %r) — '
        'falling back to legacy turns==0 and cost_usd==0.0 heuristic',
        result.session_id,
    )
    return result.turns == 0 and result.cost_usd == 0.0


def is_timed_out_with_progress(result: AgentResult) -> bool:
    """Return True when *result* is a timed-out run that did real agentic work.

    Specifically: ``timed_out=True`` and ``transcript_turns > 0``.  This is the
    complement of ``is_zero_output_timeout`` when ``transcript_turns is not
    None``.

    Mutual-exclusivity invariant: when ``result.timed_out`` is True and
    ``result.transcript_turns is not None``, exactly one of
    {``is_zero_output_timeout``, ``is_timed_out_with_progress``} returns True.

    Callers:
    - ``steward._is_empty_output``: guards against misclassifying a productive
      SIGTERM-killed run (subtype=error_empty_output) as "no real work done".
    - ``workflow._capture_zero_output_evidence``: enriches the evidence JSON.
    - task γ: decides whether to resume a killed productive run.
    """
    return result.timed_out and (result.transcript_turns or 0) > 0


def _stderr_carries_any(stderr: str, markers: Sequence[str]) -> bool:
    """Case-insensitive scan of *stderr* for any of the lower-case *markers*."""
    if not stderr:
        return False
    stderr_lower = stderr.lower()
    return any(marker in stderr_lower for marker in markers)


def _stderr_has_cli_input_required(stderr: str) -> bool:
    """Case-insensitive scan of *stderr* for the CLI's input-required error.

    The single place the marker table is consulted, shared by
    ``is_cli_invocation_rejected`` (which takes an ``AgentResult``) and
    ``parse_claude_output`` (which only has a ``SubprocessResult``), so the
    subtype and the predicate can never disagree about what the marker is.
    """
    return _stderr_carries_any(stderr, CLI_INPUT_REQUIRED_MARKERS)


def _stderr_cause_line(stderr: str, markers: Sequence[str]) -> str:
    """Extract the operator-facing CAUSE line for a pre-turn CLI rejection.

    The CLI's own stderr is the ONLY evidence of what actually happened, so
    this returns REAL OBSERVED TEXT or an explicit absence marker — never an
    invented explanation.  Preference order:

    1. the first stderr line carrying one of the lower-case *markers* (the
       CLI's verbatim error);
    2. the LAST non-empty stderr line (defensive: a caller stamped the subtype
       by hand, or the CLI's wording drifted off the marker table — either way
       the tail is the closest thing to a real cause we observed);
    3. ``'<no stderr captured>'`` when stderr is empty — an explicit statement
       that nothing was observed, which is the honest degradation.  Fabricating
       a plausible-sounding cause here would be exactly the laundering this
       task exists to remove.
    """
    lines = [line.strip() for line in (stderr or '').splitlines()]
    non_empty = [line for line in lines if line]
    for line in non_empty:
        if _stderr_carries_any(line, markers):
            return line
    if non_empty:
        return non_empty[-1]
    return '<no stderr captured>'


def cli_input_rejection_cause(stderr: str) -> str:
    """The cause line of an input-required rejection (``CLI_INPUT_REQUIRED_MARKERS``)."""
    return _stderr_cause_line(stderr, CLI_INPUT_REQUIRED_MARKERS)


def resume_rejection_cause(stderr: str) -> str:
    """The cause line of a rejected ``--resume`` (``RESUME_REJECTED_MARKERS``)."""
    return _stderr_cause_line(stderr, RESUME_REJECTED_MARKERS)


def _is_pre_turn_failure(result: AgentResult) -> bool:
    """A failed, un-killed run that took no model turn and billed nothing.

    The shared precondition of every pre-turn rejection predicate; each adds
    only the stderr evidence naming WHICH rejection it was.
    """
    return (
        not result.success
        and not result.timed_out
        and result.turns == 0
        and result.cost_usd == 0.0
    )


def is_cli_invocation_rejected(result: AgentResult) -> bool:
    """Return True when the CLI rejected the invocation BEFORE any model turn.

    The signature is a pre-first-turn *transport* rejection: ``success=False``,
    ``timed_out=False``, ``turns == 0``, ``cost_usd == 0.0``, and a stderr
    carrying one of ``CLI_INPUT_REQUIRED_MARKERS``.  The agent was never asked
    anything — nothing was billed and no work was done — so the run is a free
    retry candidate rather than an agent failure.

    Observed payload (esc-3118-1, 2026-07-28 ~16:31Z)::

        Warning: no stdin data received in 3s, proceeding without it. ...
        Error: Input must be provided either through stdin or as a prompt
        argument when using --print

    with ``turns=0``, ``cost_usd=0.0``, ``duration_ms=17331``,
    ``timed_out=False``, and empty stdout.

    CAUSE CONFIRMED AND FIXED (task 3147) — do not re-investigate.  The
    observed payload above was reproduced against the real CLI (v2.1.226) and
    against ``run_cli_subprocess`` itself: the spawn path passed a bare
    ``stdin=PIPE`` and left the prompt to be written by the EVENT LOOP after
    ``execve``, so any loop stall past the CLI's ~3s stdin deadline lost the
    run.  (The otherwise-puzzling multi-second ``duration_ms`` on a run that
    never reached a turn is the CLI's teardown, which runs long AFTER it has
    already given up on stdin.)  The fix pre-materializes the payload into an
    fd before spawn on BOTH runners — see ``_materialize_stdin``.  What can
    still legitimately arrive here is the deterministic family: a blank
    prompt, a broken argv, or a wrapper that never pipes stdin.

    Deliberately contrasted with ``is_zero_output_timeout``: that predicate is
    keyed to the TIMEOUT family (it returns False immediately unless
    ``result.timed_out``), so it always misses this failure — which is exactly
    why no timeout-keyed consumer (the resume wedge guard, the workflow
    circuit breaker) ever caught the observed incident.  A killed run is not a
    pre-turn rejection: when ``timed_out`` is set the timeout predicates stay
    authoritative and this one returns False even if the marker text is
    present on stderr.

    EVIDENCE (either suffices, both mean the same thing):

    - ``result.subtype == 'error_cli_input_rejected'`` — the subtype
      ``parse_claude_output`` mints for exactly this shape, so a result that
      has already been adjudicated stays adjudicated;
    - the stderr marker scan — catches a rejection that ``parse_claude_output``
      could not label, e.g. one that happened to emit some stdout and so never
      entered the empty-stdout branch where the subtype is minted.

    Accepting BOTH is what keeps this predicate (the retry policy) and
    ``classify_agent_failure``'s CLI_INPUT_REJECTED rule (the taxonomy) from
    disagreeing about what happened: that rule consults this predicate, and
    this predicate accepts that rule's subtype, so neither can claim a result
    the other rejects.  See ``TestPredicateAndClassifierAgree``.

    ONE deliberate asymmetry remains, pinned there too: a hand-stamped subtype
    on a run that observably BILLED (turns/cost above zero — unreachable from
    ``parse_claude_output``, which mints that subtype only when stdout is
    empty and therefore turns/cost were never parsed) is still classified
    CLI_INPUT_REJECTED but is NOT retried.  This predicate gates an ACTION
    with a cost, so on contradictory evidence it declines; stricter on the
    acting side is the safe direction.
    """
    if not _is_pre_turn_failure(result):
        return False
    return (
        result.subtype == CliSubtype.ERROR_CLI_INPUT_REJECTED
        or _stderr_has_cli_input_required(result.stderr)
    )


def is_resume_rejected(result: AgentResult) -> bool:
    """Return True when the CLI rejected an armed ``--resume`` before any model turn.

    The signature is the CLI's own "no conversation found" statement on
    stderr (``RESUME_REJECTED_MARKERS``; the measured payload is
    ``shared/src/shared/testing_resume_rejection.py::measured_resume_rejection``)
    on a run that was not a success, did not time out, and took no turn and
    billed nothing.  Any evidence of work vetoes the marker: this gates
    discarding the session, so on contradictory evidence it declines, as
    ``is_cli_invocation_rejected`` does.
    ``transcript_turns`` is deliberately not consulted: on a resume it counts
    the PRIOR turns of the transcript being resumed, not this process's work.
    """
    if not _is_pre_turn_failure(result):
        return False
    return _stderr_carries_any(result.stderr, RESUME_REJECTED_MARKERS)


def is_server_error_status(status: int | None) -> TypeGuard[int]:
    """Return True when *status* is a server-side HTTP error (5xx).

    PRD contract C1 (plans/server-side-api-error-handling-prd.md): a 5xx —
    including 529 "Overloaded" — is a PROVIDER-side failure.  It is not
    account-scoped and not caused by anything local, so it must be routed to
    the transient-requeue lane rather than to cap/auth accounting.

    This is the single canonical definition (INV-5) shared by:

    - The ``ServerError`` tier in ``shared.invocation_outcome.
      classify_invocation`` (ranked below CapHit/NearCap, above
      ZeroOutputWedge).
    - ``classify_agent_failure``'s 5xx rule, which emits the verbatim
      ``agent API error: HTTP <status>`` marker.
    - The orchestrator's requeue routing, e.g. ``requeue_ledger.py`` and
      ``workflow.py``.

    Every one of those callers must call THIS function rather than inline a
    ``500 <= n <= 599`` check, so the band has exactly one definition.

    ``None`` means "no structured status was reported" and is False — the
    absence of evidence is never evidence of a server error.

    4xx statuses deliberately fall OUTSIDE this band so the existing routing is
    untouched: 401/403 stay with ``AuthFailed``, 404 with ``ModelNotFound``,
    and 429 keeps its cap carve-out.

    Typed as a ``TypeGuard`` (a plain ``bool`` at runtime) so a True result
    also narrows ``int | None`` to ``int`` for the caller — the same narrowing
    the inline ``== 404`` / ``in (401, 403)`` status checks in
    ``classify_invocation`` already give, which is what lets the ``ServerError``
    tier pass ``result.api_error_status`` straight to ``ServerError(status=...)``.
    """
    return status is not None and 500 <= status <= 599


def _ceiling_reported_by_subtype(result: AgentResult) -> CapReason | None:
    """The configured ceiling that *result*'s CLI subtype says ended the run, or None."""
    if result.subtype == CliSubtype.ERROR_MAX_BUDGET_USD:
        return CapReason.BUDGET
    if result.subtype == CliSubtype.ERROR_MAX_TURNS:
        return CapReason.TURNS
    return None


def classify_cap_kill(
    result: AgentResult,
    *,
    budget_usd: float | None,
    max_turns: int | None,
    backend: str = 'claude',
) -> CapReason | None:
    """Return which configured ceiling ended *result* — ``CapReason.BUDGET``
    or ``CapReason.TURNS`` — or None when no ceiling did.

    Answers only "which configured ceiling ended the run?", whereas
    :func:`classify_agent_failure` answers "why did this fail?" and ranks
    ``TIMED_OUT`` and ``ENDED_AWAITING_BACKGROUND`` above its ``BUDGET`` and
    ``MAX_TURNS`` kinds.  ``CapReason.ACCOUNT`` is
    not this function's business: an account usage cap is not a configured
    ceiling.

    The CLI subtype is authoritative and is checked first, ungated on
    ``success`` (a schema-salvaged run is reported successful yet was still
    ended at the turn ceiling).  The numeric comparison of ``cost_usd`` with
    *budget_usd* and of ``agentic_turns`` (the quantity ``--max-turns``
    bounds, never the CLI's ``turns``) with *max_turns* is only a fallback for
    a FAILED run whose subtype is inconclusive: a healthy run that spends its
    whole budget or uses its last turn finished on its own terms.  When both
    fallbacks fire, budget is reported.  A None ceiling or an unknown
    ``agentic_turns`` disables its fallback, and so does any
    *backend* other than ``'claude'``: the others enforce neither ceiling
    natively (see ``orchestrator/src/orchestrator/agents/invoke.py``), so no
    ceiling can have ended their runs.  Total — never raises.
    """
    ceiling = _ceiling_reported_by_subtype(result)
    if ceiling is not None:
        return ceiling
    if result.success or backend != 'claude':
        return None
    if budget_usd is not None and result.cost_usd >= budget_usd:
        return CapReason.BUDGET
    if (
        max_turns is not None
        and result.agentic_turns is not None
        and result.agentic_turns >= max_turns
    ):
        return CapReason.TURNS
    return None


def _to_token_count(v: int | None) -> int | None:
    """Normalise a raw token count from a provider response to ``Optional[int]``.

    ``None`` means the provider did not report a value.  Both ``0`` and
    ``None`` are normalised to ``None`` because zero tokens are impossible in
    practice — if a field is zero it means the provider omitted it.

    This convention prevents silent cost under-reporting caused by treating an
    absent field as ``0`` when summing token counts.

    Usage guidance: use this helper when you need ``Optional[int]`` semantics
    (e.g. accumulating across multiple turns where absence must be distinguished
    from zero).  At arithmetic sites that immediately discard ``None`` via
    ``or 0``, prefer ``value.get('field') or 0`` directly — the roundtrip
    through this helper adds no value there.
    """
    return v or None


def _content_block_text(block: object) -> str | None:
    if isinstance(block, str):
        return block
    if isinstance(block, dict) and block.get('type') == 'text':
        text = block.get('text')
        return text if isinstance(text, str) else None
    return None


def _assistant_message_text(messages: object) -> str:
    """Join the text blocks of a CLI result's assistant *messages* with newlines.

    Skips any message, content or block that is not of the expected shape.
    """
    if not isinstance(messages, list):
        return ''
    parts: list[str] = []
    for msg in messages:
        if not isinstance(msg, dict) or msg.get('type') != 'assistant':
            continue
        content = msg.get('content')
        if isinstance(content, list):
            parts.extend(text for text in map(_content_block_text, content) if text is not None)
    return '\n'.join(parts)


def _denied_tool_names(raw: object) -> tuple[str, ...]:
    """The str ``tool_name`` of each dict entry of a ``permission_denials`` list."""
    if not isinstance(raw, list):
        return ()
    return tuple(
        name for d in raw if isinstance(d, dict) and isinstance(name := d.get('tool_name'), str)
    )


def parse_claude_output(
    result: SubprocessResult,
    *,
    resumed: bool = False,
    prior_total_cost_usd: float | None = None,
) -> AgentResult:
    """Parse Claude Code JSON output into AgentResult.

    timed_out, transcript_turns, model_id, agentic_turns and cgroup_resources
    are propagated directly from result on every return path.  So is failed_mcp_servers, and
    a run carrying it is never a success, whatever its output says.

    *resumed* and *prior_total_cost_usd* must come from the argv the caller
    actually spawned: a resumed process reports its session's running total,
    and ``shared.process_cost.derive_process_cost`` turns that into this
    process's cost.  *resumed* is also stamped on the result on every return
    path.  Both call sites (``_invoke_claude`` and the orchestrator's
    sandboxed sub-path) pass them.
    """
    if not result.stdout.strip():
        # Distinct subtype (task 2360 fix #3): a wall-clock timeout that DID
        # make real agentic progress (transcript_turns>0) is not the same
        # failure as a genuine pre-turn wedge (transcript_turns==0/None) —
        # conflating them under 'error_empty_output' fabricates "no real work
        # done" for a productive run (reify-4827). Mirrors
        # is_timed_out_with_progress's condition inline since that predicate
        # takes an AgentResult, not this SubprocessResult.
        #
        # Third arm (task 3143 / esc-3118-1): a NOT-timed-out fast exit whose
        # stderr carries the CLI's input-required error is a pre-turn
        # invocation REJECTION — the prompt never reached the child's stdin, so
        # the CLI exited on argument validation before contacting the API.
        # Extends the same argument: conflating a rejection ("we never asked
        # the agent anything") with an empty output ("we asked and got
        # nothing") fabricates a false narrative and makes the fixed summary
        # 'agent returned empty output' actively misdescribe the cause.
        empty_output_subtype = (
            CliSubtype.ERROR_TIMEOUT_KILLED_WITH_PROGRESS
            if result.timed_out and (result.transcript_turns or 0) > 0
            else CliSubtype.ERROR_CLI_INPUT_REJECTED
            if not result.timed_out and _stderr_has_cli_input_required(result.stderr)
            else CliSubtype.ERROR_EMPTY_OUTPUT
        )
        return AgentResult(
            success=False,
            failed_mcp_servers=result.failed_mcp_servers,
            output='Agent produced no output',
            subtype=empty_output_subtype,
            stderr=result.stderr,
            timed_out=result.timed_out,
            duration_ms=result.duration_ms,
            proc_tree=result.proc_tree,
            transcript_turns=result.transcript_turns,
            ended_awaiting_background=result.ended_awaiting_background,
            model_id=result.model_id,
            agentic_turns=result.agentic_turns,
            resumed=resumed,
            cgroup_resources=result.cgroup_resources,
        )

    try:
        data = json.loads(result.stdout)
    except json.JSONDecodeError:
        data = None
    if not isinstance(data, dict):
        return AgentResult(
            success=result.returncode == 0 and not result.failed_mcp_servers,
            failed_mcp_servers=result.failed_mcp_servers,
            output=result.stdout,
            subtype=CliSubtype.TEXT_OUTPUT,
            stderr=result.stderr,
            timed_out=result.timed_out,
            proc_tree=result.proc_tree,
            transcript_turns=result.transcript_turns,
            ended_awaiting_background=result.ended_awaiting_background,
            model_id=result.model_id,
            agentic_turns=result.agentic_turns,
            resumed=resumed,
            cgroup_resources=result.cgroup_resources,
        )

    process_cost = derive_process_cost(
        data,
        resumed=resumed,
        prior_total_usd=prior_total_cost_usd,
        served_model_id=result.model_id,
    )
    duration = data.get('duration_ms', 0)
    turns = data.get('num_turns', 0)
    session_id = data.get('session_id', '')
    subtype = CliSubtype.parse(data.get('subtype', ''))
    structured = data.get('structured_output')
    raw_status = data.get('api_error_status')
    api_error_status = (
        raw_status if isinstance(raw_status, int) and not isinstance(raw_status, bool) else None
    )
    raw_api_error = data.get('api_error')
    api_error = raw_api_error if isinstance(raw_api_error, str) else None
    raw_stop_reason = data.get('stop_reason')
    stop_reason = raw_stop_reason if isinstance(raw_stop_reason, str) else None

    raw_usage = data.get('usage')
    usage = raw_usage if isinstance(raw_usage, dict) else {}
    input_tokens = _to_token_count(usage.get('input_tokens'))
    output_tokens = _to_token_count(usage.get('output_tokens'))
    cache_read_tokens = _to_token_count(usage.get('cache_read_input_tokens'))
    cache_create_tokens = _to_token_count(usage.get('cache_creation_input_tokens'))

    raw_result = data.get('result')
    output_text = raw_result if isinstance(raw_result, str) else ''
    if not output_text:
        output_text = _assistant_message_text(data.get('messages'))

    # The CLI may report subtype='success' even when is_error is true (e.g.
    # usage cap hit).  Trust is_error as an authoritative override.
    is_error = data.get('is_error', False)
    is_success = (subtype is CliSubtype.SUCCESS or result.returncode == 0) and not is_error

    # Ended-awaiting-background downgrade (task 2761): the run exited
    # subtype=success but its transcript tail launched a background task that
    # was never reaped — the headless one-shot session
    # abandoned still-pending work (Reify-5164 RCA).  Flip an otherwise-success
    # verdict to failure so existing non-success handling retries/resumes rather
    # than proceeding on a half-done tree.  Guarded on ``is_success`` so it is an
    # idempotent no-op on an already-failing result (the flag still propagates
    # below for classification).
    if result.ended_awaiting_background and is_success:
        is_success = False

    # Schema salvage: when the CLI reports is_error=True but the schema tool
    # already produced a valid structured payload (common with error_max_turns
    # + --json-schema), trust the payload and report success. The raw error
    # text stays in ``output`` for diagnostics.
    schema_salvaged = False
    if is_error and isinstance(structured, dict):
        is_success = True
        schema_salvaged = True

    # A required MCP server failed to connect and the watchdog ended the run
    # (task 14083): applied after the downgrade and the salvage above, so a
    # salvaged payload cannot rescue a session that ran without its tools.
    if result.failed_mcp_servers:
        is_success = False

    # Schema-tool-denied detection (CLI 2.1.168 regression guard): is_error with
    # NO structured payload AND a ``StructuredOutput`` permission denial means the
    # synthetic schema tool itself was blocked — a systemic config break, not a
    # flaky candidate.  We deliberately do NOT salvage to success: ``success``
    # stays False and ``schema_tool_denied`` is flagged so callers raise a loud,
    # un-suppressed escalation to get build_claude_argv's tool scoping fixed.  Priority is
    # "get it fixed"; silent recovery is exactly the trap that hid the outage.
    denied = _denied_tool_names(data.get('permission_denials'))
    schema_tool_denied = (
        not is_success and not isinstance(structured, dict) and SCHEMA_OUTPUT_TOOL in denied
    )

    return AgentResult(
        success=is_success,
        failed_mcp_servers=result.failed_mcp_servers,
        output=output_text,
        cost_usd=process_cost.cost_usd,
        duration_ms=duration,
        turns=turns,
        session_id=session_id,
        structured_output=structured,
        subtype=subtype,
        stderr=result.stderr,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cache_read_tokens=cache_read_tokens,
        cache_create_tokens=cache_create_tokens,
        timed_out=result.timed_out,
        schema_salvaged=schema_salvaged,
        schema_tool_denied=schema_tool_denied,
        permission_denied_tools=denied,
        ended_awaiting_background=result.ended_awaiting_background,
        api_error_status=api_error_status,
        api_error=api_error,
        stop_reason=stop_reason,
        proc_tree=result.proc_tree,
        transcript_turns=result.transcript_turns,
        model_id=result.model_id,
        agentic_turns=result.agentic_turns,
        resumed=resumed,
        cgroup_resources=result.cgroup_resources,
        cost_basis=process_cost.basis,
        reported_total_cost_usd=process_cost.reported_total_usd,
        cost_delta_clamped=process_cost.delta_clamped,
    )


def parse_claude_cli_output(*, stdout: str, stderr: str, returncode: int) -> AgentResult:
    """Parse one finished, non-resumed ``claude --print --output-format json`` run.

    The one reader of the CLI result for callers that ran the CLI themselves
    rather than through ``shared.cli_invoke`` (``shared.usage_gate.UsageGate._run_probe``). Never
    raises, whatever *stdout* holds.
    """
    return parse_claude_output(
        SubprocessResult(stdout=stdout, stderr=stderr, returncode=returncode, duration_ms=0)
    )
