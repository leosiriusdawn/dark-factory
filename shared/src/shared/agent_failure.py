"""The failure projection: why an agent run failed, for the steward and escalations.

``classify_agent_failure`` projects an ``AgentResult`` onto an
``AgentFailureKind`` with an operator-facing summary and a diagnostic dump;
``build_failure_message`` renders it.  It sits above both
``shared.invocation_outcome`` (whose ``classify_invocation`` verdict it
ranks) and ``shared.cli_result``, and below ``shared.cli_invoke``, which is
why it is its own module: in ``cli_result`` it would re-close the
cli_result -> invocation_outcome -> cli_result cycle
(``shared/tests/test_cli_invoke_layering.py``).
"""

from __future__ import annotations

import enum
from dataclasses import dataclass

from shared.cli_result import (
    AgentResult,
    CliSubtype,
    classify_cap_kill,
    cli_input_rejection_cause,
    is_cli_invocation_rejected,
    is_server_error_status,
    is_timed_out_with_progress,
)
from shared.cost_store import CapReason
from shared.invocation_outcome import OK, AuthFailed, ModelNotFound, classify_invocation

__all__ = [
    'AgentFailureClass',
    'AgentFailureKind',
    'build_failure_message',
    'classify_agent_failure',
]


class AgentFailureKind(enum.StrEnum):
    """Classification of an AgentResult.  SUCCESS is the non-failure case."""

    SUCCESS = 'success'
    ENDED_AWAITING_BACKGROUND = 'ended_awaiting_background'
    MAX_TURNS = 'max_turns'
    BUDGET = 'budget'
    EMPTY_OUTPUT = 'empty_output'
    CLI_INPUT_REJECTED = 'cli_input_rejected'
    API_ERROR = 'api_error'
    MODEL_NOT_FOUND = 'model_not_found'
    TIMED_OUT = 'timed_out'
    STRUCTURAL = 'structural'
    API_REFUSAL = 'api_refusal'
    MCP_SERVER_UNREGISTERED = 'mcp_server_unregistered'
    UNKNOWN = 'unknown'


_REFUSAL_STOP_REASON = 'refusal'

_DIAGNOSTIC_PROC_TREE_CHARS = 4000


@dataclass
class AgentFailureClass:
    """Operator-facing classification of a failed (or succeeded-via-salvage) agent run.

    - ``kind``: machine-readable classification; drives retry/escalation policy.
    - ``summary``: one-line description suitable for escalation summaries.
    - ``diagnostic_detail``: multi-line dump of every diagnostic signal
      available on the underlying ``AgentResult``, for escalation detail
      fields.  Never silently drops signals, even when ``kind == UNKNOWN``.
    """

    kind: AgentFailureKind
    summary: str
    diagnostic_detail: str


def classify_agent_failure(result: AgentResult) -> AgentFailureClass:
    """Classify an ``AgentResult`` for the steward / escalation layer.

    The decision rules fire in order — the first match wins:

    1. ``classify_invocation(result, strict_confirm=True)`` is ``OK``
       (mirrors ``result.success``) → ``SUCCESS``.
    2. ``result.unregistered_mcp_servers`` is non-empty →
       ``MCP_SERVER_UNREGISTERED``: a required per-invocation MCP server never
       registered, so the session lacked its contract tools from turn one. The
       missing server explains every later symptom of the run, so it outranks
       them all.
    3. ``result.ended_awaiting_background`` → ``ENDED_AWAITING_BACKGROUND``
       (the run ended its turn while a background task it started was still
       pending; ``parse_claude_output`` already downgraded ``success`` to
       False, so this sits below the OK check — it can never
       shadow a genuine success — and above the timeout rule, which it cannot
       shadow either since the two flags are mutually exclusive by
       construction: the timeout path never sets this flag).
    4. ``is_server_error_status(result.api_error_status)`` → ``API_ERROR``
       (task 3314, plans/server-side-api-error-handling-prd.md). Placed
       ABOVE the timeout rule: a watchdog SIGTERM kill flushes the CLI's
       result JSON with ``api_error_status`` set (2026-07-29 incident), so
       ranking ``timed_out`` first discarded the 5xx evidence and misfiled a
       provider outage as a zero-output wedge — and the
       ``agent API error: HTTP <status>`` marker the scheduler's transient
       requeue lane keys on was never produced. The summary's prefix is that
       verbatim marker; a free-form kill-context suffix is appended only when
       ``result.timed_out``, so the non-timed-out summary is unchanged.
       This rule outranks rule 5 ONLY: it yields to rule 5's productive-kill
       branch and to rules 6 and 7, which sit below rule 5 in source order
       but ABOVE this rule in precedence (each says why), so it behaves as
       rule "4.5".
    5. ``result.timed_out`` → ``TIMED_OUT`` (summary distinguishes a
       PRODUCTIVE kill — ``transcript_turns > 0`` — from a no-progress wedge;
       see ``is_timed_out_with_progress``/reify-4827). A productive kill
       keeps this kind even when a 5xx status rode along (rule 4 defers to
       it): the wall-clock ceiling, not the provider, is what ended a run
       that did real agentic work, and downstream consumers key on
       ``TIMED_OUT`` for that (``dry_run_unblock``'s infra-failure kinds,
       the scheduler's genuine — not transient — requeue lane).
    6. the CLI subtype names a configured ceiling (``classify_cap_kill``
       with no ceilings configured, which reads the subtype alone):
       ``CapReason.TURNS`` (``CliSubtype.ERROR_MAX_TURNS``) → ``MAX_TURNS``
       (high ``turns`` + non-zero ``output_tokens`` but empty ``output``), or
       ``CapReason.BUDGET`` (``CliSubtype.ERROR_MAX_BUDGET_USD``, the CLI's
       own ``--max-budget-usd`` ceiling) → ``BUDGET``. BUDGET ranks above
       rules 7 and 8 because a budget abort proves the API accepted the
       request, so the model resolved and the account was live.
       Rule 4 defers to this because the ceiling, not the provider, ended a
       run the API had accepted, so either kind survives an incidental 5xx
       — which keeps saturation detectable (workflow
       ``_stamp_single_session_saturated``).
    7. the outcome is ``ModelNotFound`` → ``MODEL_NOT_FOUND`` (TERMINAL —
       no cross-account retry; placed ABOVE the ``api_error_status`` rule
       below because a 404 also sets ``api_error_status`` and would
       otherwise be mis-tagged as transient ``API_ERROR``. Rule 4 defers to
       this for the same reason: a ModelNotFound marker alongside a 5xx
       status is terminal for ``invoke_with_cap_retry``, so emitting the
       transient marker for it would tell the scheduler to requeue a run
       the retry loop already gave up on — and the deferral matches
       ``classify_invocation``'s ModelNotFound > ServerError ranking, INV-5).
    8. ``result.api_error_status`` set, OR the outcome is ``AuthFailed`` →
       ``API_ERROR`` (status code in the summary; a pool backend's 401/403
       are failed over by ``invoke_with_cap_retry``'s ``AuthFailed`` branch;
       any other backend's is returned terminally; other 4xx/429 are
       not transient — see
       ``orchestrator/src/orchestrator/requeue_ledger.py::transient_api_error_status``).
       ``AuthFailed`` ({401, 403}) is a
       strict subset of "api_error_status is not None", so the ``OR`` never
       changes the verdict — it keeps this rule visibly tied to the
       InvocationOutcome contract without narrowing API_ERROR away from
       429, which InvocationOutcome does not model. Since rule 4 landed, only
       NON-5xx statuses ever reach here (a 5xx is claimed above), so this
       rule now covers 4xx/429 exclusively — its verdict for those is
       unchanged.
    9. ``result.subtype == 'error_cli_input_rejected'`` OR
       ``is_cli_invocation_rejected(result)`` → ``CLI_INPUT_REJECTED``
       (task 3143 / esc-3118-1): the CLI rejected the
       invocation on ARGUMENT VALIDATION before any model turn, because no
       prompt ever reached it.  The predicate disjunct keeps this rule and
       the retry policy in ``invoke_with_cap_retry`` from telling an operator
       two different stories about one run — the subtype is minted only
       inside ``parse_claude_output``'s empty-stdout branch, so a rejection
       that emitted some stdout carries no subtype yet still satisfies the
       predicate.  Precedence is unchanged by the disjunct: the predicate
       requires ``not timed_out``, so rule 5 still claims every killed run,
       and rules 4/7/8 still claim a run carrying a server error, a
       ModelNotFound marker or an ``api_error_status``.  Placed immediately ABOVE rule 10 because a
       rejection is a strict, MORE SPECIFIC subset of "empty stdout": both
       arrive with empty output, but only this one means the agent was never
       asked anything.  Ranked below it, the generic rule would claim every
       such run first and launder a transport rejection into the transient
       agent-failure bucket, replacing the only evidence there is (the CLI's
       own stderr line) with the fixed, actively-wrong string 'agent returned
       empty output'.  The summary embeds that stderr line verbatim.
    10. ``result.subtype == 'error_empty_output'`` → ``EMPTY_OUTPUT``
       (may be transient).
    11. ``result.schema_salvaged`` → ``STRUCTURAL`` (schema-salvage: the
       subtype looked like an error but a valid structured output was
       recovered; callers usually treat as success).
    12. ``result.stop_reason == 'refusal'`` → ``API_REFUSAL`` (task 6022): the
       API's usage-policy safeguards refused the call, and the refused session
       cannot be continued.  It sits last so that it only reclassifies results
       that were ``UNKNOWN``, which means no existing kind, and no
       orchestrator routing keyed on one, moves.
    13. otherwise → ``UNKNOWN``.

    ``diagnostic_detail`` always includes: subtype, turns, cost_usd,
    duration_ms, timed_out, transcript_turns, api_error_status, output
    length, last 500 chars of stdout output, and last 500 chars of stderr;
    and proc_tree (head-capped) when the run was killed.
    """
    outcome = classify_invocation(result, strict_confirm=True)
    ceiling = classify_cap_kill(result, budget_usd=None, max_turns=None)

    tail_out = result.output[-500:] if result.output else ''
    tail_err = result.stderr[-500:] if result.stderr else ''
    diagnostic_detail = (
        f'subtype={result.subtype!r}\n'
        f'turns={result.turns}\n'
        f'cost_usd={result.cost_usd}\n'
        f'duration_ms={result.duration_ms}\n'
        f'timed_out={result.timed_out}\n'
        f'transcript_turns={result.transcript_turns}\n'
        f'api_error_status={result.api_error_status}\n'
        f'len(output)={len(result.output)}\n'
        f'output (last 500 chars):\n{tail_out}\n'
        f'stderr (last 500 chars):\n{tail_err}'
    )
    unregistered = sorted(result.unregistered_mcp_servers)
    if unregistered:
        diagnostic_detail += f'\nunregistered_mcp_servers={unregistered}'
    if result.proc_tree:
        diagnostic_detail += f'\nproc_tree:\n{result.proc_tree[:_DIAGNOSTIC_PROC_TREE_CHARS]}'
        dropped = len(result.proc_tree) - _DIAGNOSTIC_PROC_TREE_CHARS
        if dropped > 0:
            diagnostic_detail += f'\n… [proc_tree truncated: {dropped} more chars]'

    if isinstance(outcome, OK):
        return AgentFailureClass(
            kind=AgentFailureKind.SUCCESS,
            summary='agent succeeded',
            diagnostic_detail=diagnostic_detail,
        )
    if unregistered:
        return AgentFailureClass(
            kind=AgentFailureKind.MCP_SERVER_UNREGISTERED,
            summary=(
                f'required MCP server(s) {unregistered} never registered in the session '
                '(CLI connect failure); its contract tools were unavailable'
            ),
            diagnostic_detail=diagnostic_detail,
        )
    if result.ended_awaiting_background:
        return AgentFailureClass(
            kind=AgentFailureKind.ENDED_AWAITING_BACKGROUND,
            summary=(
                'agent ended its turn awaiting a still-pending backgrounded '
                'task (work abandoned mid-turn)'
            ),
            diagnostic_detail=diagnostic_detail,
        )
    # Server-side (5xx) API failure — ranked ABOVE the timeout rule below.
    # A watchdog SIGTERM kill flushes the CLI's result JSON on the way out, so
    # a timed-out result can still carry hard 5xx evidence; ranking timed_out
    # first threw that evidence away and reported a provider outage as a local
    # zero-output wedge (2026-07-29 incident). Reads is_server_error_status
    # rather than an inline range check so the 5xx band has exactly one
    # definition (INV-5) shared with invocation_outcome's ServerError tier.
    #
    # The `agent API error: HTTP <status>` PREFIX is a cross-module contract:
    # orchestrator requeue_ledger.py's _API_ERROR_REASON_RE searches block_reason
    # for it and reads the status out to route the transient requeue lane, so
    # it must stay verbatim and leading. The kill-context SUFFIX is free-form
    # operator forensics (PRD open question 5) and is emitted only on the
    # timed-out path, which keeps the non-timed-out summary byte-identical to
    # what callers already assert on.
    #
    # The guards confine this rule to outranking the timeout rule: each yields
    # to a rule that sits below it in source order but above it in
    # precedence, and the docstring entry for that rule says why. The
    # progress guard is a deliberate, benign divergence from
    # classify_invocation, which still returns ServerError for a productive
    # kill: in invoke_with_cap_retry the ServerError branch and the
    # progress-timeout guard below it both confirm the slot and break, so
    # the retry loop's behaviour is identical either way.
    if (
        is_server_error_status(result.api_error_status)
        and not is_timed_out_with_progress(result)
        and ceiling is None
        and not isinstance(outcome, ModelNotFound)
    ):
        summary = f'agent API error: HTTP {result.api_error_status}'
        if result.timed_out:
            # Guarded above, so transcript_turns is 0 or None here — never a
            # positive count. Only the 0 case can truthfully claim the kill
            # landed before the first token; None means the transcript was
            # never read, which is not evidence of either.
            elapsed_secs = result.duration_ms // 1000
            if result.transcript_turns == 0:
                summary += f' (killed at {elapsed_secs}s pre-first-token; transcript_turns=0)'
            else:
                summary += f' (killed at {elapsed_secs}s; transcript_turns=unknown)'
        return AgentFailureClass(
            kind=AgentFailureKind.API_ERROR,
            summary=summary,
            diagnostic_detail=diagnostic_detail,
        )
    if result.timed_out:
        # Truthful reporting (task 2360 fix #3): result.turns is always 0 on
        # the empty-stdout timeout path by construction (the CLI's JSON is
        # never parsed), so "(N turns)" was vacuous there — replace it with
        # the transcript-authoritative signal and a productive/wedge
        # distinction so a killed-but-productive run (reify-4827) is never
        # reported as indistinguishable from a genuine no-progress wedge.
        if result.transcript_turns is None:
            progress_desc = (
                'an unreadable transcript (turn count unknown — treated as a wedge, '
                'no progress proven)'
            )
        elif result.transcript_turns > 0:
            progress_desc = f'{result.transcript_turns} transcript turns (productive; not a wedge)'
        else:
            progress_desc = 'no transcript turns (wedge — no progress made)'
        return AgentFailureClass(
            kind=AgentFailureKind.TIMED_OUT,
            summary=(f'agent timed out after {result.duration_ms}ms with {progress_desc}'),
            diagnostic_detail=diagnostic_detail,
        )
    if ceiling is CapReason.TURNS:
        return AgentFailureClass(
            kind=AgentFailureKind.MAX_TURNS,
            summary=(
                f'agent hit max_turns ({result.turns} turns, output_tokens={result.output_tokens})'
            ),
            diagnostic_detail=diagnostic_detail,
        )
    if ceiling is CapReason.BUDGET:
        return AgentFailureClass(
            kind=AgentFailureKind.BUDGET,
            summary=(
                f'agent hit max_budget_usd (cost_usd={result.cost_usd}, {result.turns} turns)'
            ),
            diagnostic_detail=diagnostic_detail,
        )
    if isinstance(outcome, ModelNotFound):
        return AgentFailureClass(
            kind=AgentFailureKind.MODEL_NOT_FOUND,
            summary=(
                f'agent model not available / not found ({outcome.reason}) — '
                f'terminal, no cross-account retry'
            ),
            diagnostic_detail=diagnostic_detail,
        )
    if result.api_error_status is not None or isinstance(outcome, AuthFailed):
        return AgentFailureClass(
            kind=AgentFailureKind.API_ERROR,
            summary=f'agent API error: HTTP {result.api_error_status}',
            diagnostic_detail=diagnostic_detail,
        )
    # Pre-turn CLI rejection — ranked immediately ABOVE the generic
    # empty-output rule below.  A rejection is a strict subset of "empty
    # stdout" (both land here with no output), so ordering these the other way
    # round would have the generic rule claim every rejection first — exactly
    # the laundering task 3143 exists to remove: 'agent returned empty output'
    # asserts we asked the agent something and got nothing back, when in fact
    # the prompt never reached the CLI and no model turn ever ran.  The cause
    # is carried through verbatim from stderr (the only evidence there is)
    # rather than replaced by a fixed string.
    #
    # The `or is_cli_invocation_rejected(...)` disjunct is what keeps the
    # TAXONOMY (this rule) and the RETRY POLICY (that predicate) from
    # disagreeing about what happened: the subtype is minted only inside
    # parse_claude_output's empty-stdout branch, so a rejection that emitted
    # some stdout carries no subtype at all — it would be retried by
    # invoke_with_cap_retry and then reported downstream as EMPTY_OUTPUT,
    # i.e. the two layers telling an operator two different stories about one
    # run.  Consulting the predicate here closes that direction; the predicate
    # accepting this rule's subtype closes the other.
    if result.subtype == CliSubtype.ERROR_CLI_INPUT_REJECTED or is_cli_invocation_rejected(result):
        cause = cli_input_rejection_cause(result.stderr)
        return AgentFailureClass(
            kind=AgentFailureKind.CLI_INPUT_REJECTED,
            summary=(
                'CLI rejected the invocation before any model turn '
                f'(no prompt reached the CLI): {cause}'
            ),
            diagnostic_detail=diagnostic_detail,
        )
    if result.subtype == CliSubtype.ERROR_EMPTY_OUTPUT:
        return AgentFailureClass(
            kind=AgentFailureKind.EMPTY_OUTPUT,
            summary='agent returned empty output',
            diagnostic_detail=diagnostic_detail,
        )
    if result.schema_salvaged:
        return AgentFailureClass(
            kind=AgentFailureKind.STRUCTURAL,
            summary='agent succeeded via schema salvage',
            diagnostic_detail=diagnostic_detail,
        )
    if result.stop_reason == _REFUSAL_STOP_REASON:
        return AgentFailureClass(
            kind=AgentFailureKind.API_REFUSAL,
            summary=(
                "agent refused by the API's usage-policy safeguards "
                "(stop_reason='refusal'); the refused session cannot be continued"
            ),
            diagnostic_detail=diagnostic_detail,
        )
    return AgentFailureClass(
        kind=AgentFailureKind.UNKNOWN,
        summary=(f'agent failed: subtype={result.subtype!r} (no specific failure signal)'),
        diagnostic_detail=diagnostic_detail,
    )


def build_failure_message(label: str, result: AgentResult) -> str:
    """Format the canonical '{label} failed: {summary}\\n{diagnostic_detail}' message.

    Thin wrapper around classify_agent_failure that pins the message format
    used by RuntimeError-raising call sites in the reconciliation loop and
    the CLI judge, so the format evolves in one place as
    AgentFailureClass.diagnostic_detail grows.
    """
    cls = classify_agent_failure(result)
    return f'{label} failed: {cls.summary}\n{cls.diagnostic_detail}'
