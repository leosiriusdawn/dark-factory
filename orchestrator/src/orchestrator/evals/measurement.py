"""Classifies an LLM invocation as scored or unmeasured and names why, as typed values.

Why each cause is unmeasurable, the classifier's precedence and the persisted
record shape: docs/plan-scoring-and-judge.md, "Unmeasured cells: typed causes
(task 6734)".
"""

from __future__ import annotations

import dataclasses
import json
import logging
import math
from collections.abc import Awaitable, Callable, Iterable, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Generic, TypedDict, TypeVar

from shared.account_reserve import WorkClass, WorkKind
from shared.cli_invoke import AllAccountsCappedException, invoke_with_cap_retry
from shared.invocation_outcome import (
    OK,
    AuthFailed,
    CapHit,
    ModelNotFound,
    ServerError,
    ZeroOutputWedge,
    classify_invocation,
)

from orchestrator.zero_work_failure import is_zero_work_failure

if TYPE_CHECKING:
    from shared.cli_invoke import AgentResult
    from shared.usage_gate import UsageGate

    from orchestrator.workflow import FailedInvocation

logger = logging.getLogger(__name__)

T = TypeVar('T')

_REASON_CHARS = 80

_EVAL_HARNESS_PROJECT = 'dark_factory'
"""The eval harness is dark-factory's instrument, so its LLM calls are
dark-factory sessions whichever repository's fixture they grade. It names the
same project as dark-factory-orchestrator.yaml's ``fused_memory.project_id``,
derived from the operational project_root's basename:
orchestrator/tests/test_eval_spawn_identity.py::test_eval_calls_file_under_the_operational_project_id
checks it."""


class MeasurementStage(StrEnum):
    ARCHITECT = 'architect'
    JUDGE = 'judge'
    PAIRWISE_JUDGE = 'pairwise_judge'
    MATCHER = 'matcher'
    ASSESSOR = 'assessor'
    SYNTHESIZER = 'synthesizer'
    LABEL_PROPOSER = 'label_proposer'
    WORKFLOW = 'workflow'
    LANDED_TEST_ADAPTER = 'landed_test_adapter'
    LANDED_TEST_AUDITOR = 'landed_test_auditor'


def _eval_role(stage: MeasurementStage) -> str:
    return f'eval_{stage.value}'


def _eval_spawn_env(stage: MeasurementStage) -> dict[str, str]:
    return {
        'CLAUDE_SPAWN_ROLE': _eval_role(stage),
        'CLAUDE_SPAWN_PROJECT': _EVAL_HARNESS_PROJECT,
    }


class UnmeasuredCause(StrEnum):
    CAP_HIT = 'cap_hit'
    AUTH_FAILED = 'auth_failed'
    MODEL_NOT_FOUND = 'model_not_found'
    API_ERROR = 'api_error'
    SERVER_ERROR = 'server_error'
    WEDGE = 'wedge'
    LAUNCH_FAILED = 'launch_failed'
    TIMEOUT = 'timeout'
    CAP_EXHAUSTED = 'cap_exhausted'
    HARNESS_ERROR = 'harness_error'
    RAISED = 'raised'
    UNPARSEABLE = 'unparseable'
    LEGACY_UNCLASSIFIED = 'legacy_unclassified'
    MCP_UNREGISTERED = 'mcp_unregistered'


class UnmeasuredRecord(TypedDict):
    """The persisted, JSON-safe form of an :class:`Unmeasured`."""

    stage: str
    cause: str
    reason: str


def format_invocation_errors(
    records: Sequence[UnmeasuredRecord] | None,
) -> str | None:
    """*records* on one line as ``stage:cause: reason``, ``'; '``-joined; ``None`` if none."""
    if not records:
        return None
    return '; '.join(f"{r['stage']}:{r['cause']}: {r['reason']}" for r in records)


def _require_type(owner: str, field: str, value: object, expected: type) -> None:
    if not isinstance(value, expected):
        raise TypeError(
            f'{owner}.{field} must be a {expected.__name__}, got {value!r}'
        )


def _require_spend(owner: str, value: object) -> None:
    if (
        not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value < 0
    ):
        raise ValueError(
            f'{owner}.cost_usd must be a finite, non-negative number, got {value!r}'
        )


@dataclass(frozen=True)
class Unmeasured:
    """An invocation that produced no measurement: where, why, and what it spent."""

    stage: MeasurementStage
    cause: UnmeasuredCause
    reason: str
    cost_usd: float

    def __post_init__(self) -> None:
        _require_type('Unmeasured', 'stage', self.stage, MeasurementStage)
        _require_type('Unmeasured', 'cause', self.cause, UnmeasuredCause)
        _require_type('Unmeasured', 'reason', self.reason, str)
        _require_spend('Unmeasured', self.cost_usd)

    def to_record(self) -> UnmeasuredRecord:
        return {
            'stage': self.stage.value,
            'cause': self.cause.value,
            'reason': self.reason,
        }


def require_answer_iff_measured(
    owner: str, field: str, answer: object, unmeasured: Unmeasured | None,
) -> None:
    """A verdict either answered or says why it did not — never both, never neither."""
    if (answer is None) == (unmeasured is None):
        raise ValueError(
            f'{owner}.{field} must be None exactly when unmeasured is set; '
            f'got {field}={answer!r}, unmeasured={unmeasured!r}'
        )


@dataclass(frozen=True)
class Scored(Generic[T]):
    """An invocation that produced a measurement, and what it spent."""

    value: T
    cost_usd: float

    def __post_init__(self) -> None:
        _require_spend('Scored', self.cost_usd)


def clip_reason(text: str) -> str:
    """*text* on one line with whitespace collapsed, clipped to a short reason."""
    return ' '.join(text.split())[:_REASON_CHARS]


def exception_reason(exc: BaseException) -> str:
    return f'{type(exc).__name__}: {clip_reason(str(exc))}'


def coerce_cost_usd(value: object) -> float:
    """*value* as a finite, non-negative float; ``0.0`` for anything else.

    A non-finite or negative number also logs one WARNING. Gated on
    ``isinstance`` rather than ``float()``, because a bare ``MagicMock``'s
    ``float()`` is ``1.0``.
    """
    if not isinstance(value, (int, float)):
        return 0.0
    v = float(value)
    if not math.isfinite(v) or v < 0.0:
        logger.warning(
            f'cost_usd coercion received a non-finite or negative value '
            f'({v!r}) — degraded to 0.0 rather than poisoning a downstream '
            f'sum/mean or persisting invalid JSON.'
        )
        return 0.0
    return v


@dataclass
class SpendTally:
    """A running sum of the spend of every attempt a retry loop dispatches through ``counting``.

    A resumed attempt reports only its own delta, so the sum is the true total.
    """

    usd: float = 0.0

    def counting(self, invoke: Callable[..., Awaitable[AgentResult]]) -> Callable[..., Awaitable[AgentResult]]:
        """*invoke*, wrapped to add each attempt's ``coerce_cost_usd(cost_usd)`` to ``usd``."""
        async def _attempt(**dispatch: Any) -> AgentResult:
            result = await invoke(**dispatch)
            self.usd += coerce_cost_usd(result.cost_usd)
            return result

        return _attempt


def classify_unmeasured(
    result: AgentResult, *, stage: MeasurementStage, backend: str,
) -> Unmeasured | None:
    """Why *result* carries no answer from the model, or ``None`` if the model answered.

    Built on ``classify_invocation(strict_confirm=True)``. Precedence: CapHit,
    AuthFailed, ModelNotFound; an OK result is never a refusal; then a
    required per-invocation MCP server that never registered
    (``result.unregistered_mcp_servers``, as ``mcp_unregistered``: it explains
    every later symptom, mirroring
    ``shared/agent_failure.py::classify_agent_failure`` rule 2); then a
    body-less HTTP 429, ServerError, ZeroOutputWedge, then a child that exited
    before any model turn
    (``orchestrator/zero_work_failure.py::is_zero_work_failure``) as
    ``launch_failed``, its reason the last stderr line. Every other outcome is
    ``None``.
    """
    refusal = _transport_refusal(result, backend)
    if refusal is None:
        return None
    cause, reason = refusal
    return Unmeasured(
        stage, cause, reason, cost_usd=coerce_cost_usd(result.cost_usd),
    )


def workflow_invocation_errors(
    failures: Iterable[FailedInvocation],
) -> list[UnmeasuredRecord]:
    """One record per failed workflow invocation the transport layer refused, in
    dispatch order; an ordinary content failure yields none."""
    records: list[UnmeasuredRecord] = []
    for f in failures:
        u = classify_unmeasured(f.result, stage=MeasurementStage.WORKFLOW, backend=f.backend)
        if u is not None:
            records.append(
                dataclasses.replace(u, reason=clip_reason(f'{f.role}: {u.reason}')).to_record()
            )
    return records


def _transport_refusal(
    result: AgentResult, backend: str,
) -> tuple[UnmeasuredCause, str] | None:
    outcome = classify_invocation(result, strict_confirm=True, backend=backend)
    if isinstance(outcome, CapHit):
        return UnmeasuredCause.CAP_HIT, clip_reason(outcome.reason)
    if isinstance(outcome, AuthFailed):
        return UnmeasuredCause.AUTH_FAILED, f'HTTP {outcome.status}'
    if isinstance(outcome, ModelNotFound):
        return UnmeasuredCause.MODEL_NOT_FOUND, clip_reason(outcome.reason)
    if isinstance(outcome, OK):
        return None
    if result.unregistered_mcp_servers:
        return UnmeasuredCause.MCP_UNREGISTERED, clip_reason(
            f'MCP server(s) {sorted(result.unregistered_mcp_servers)} never registered',
        )
    if result.api_error_status == 429:
        return UnmeasuredCause.API_ERROR, 'HTTP 429'
    if isinstance(outcome, ServerError):
        return UnmeasuredCause.SERVER_ERROR, f'HTTP {outcome.status}'
    if isinstance(outcome, ZeroOutputWedge):
        return UnmeasuredCause.WEDGE, 'zero-output timeout (no transcript turns)'
    if is_zero_work_failure(result):
        return UnmeasuredCause.LAUNCH_FAILED, _launch_failure_reason(result.stderr)
    return None


def _launch_failure_reason(stderr: str) -> str:
    """The stderr line that names why the child died, or an honest absence.

    The first line mentioning ``error`` wins, because a crashing JS runtime
    prints the error, then stack frames, then its own version banner; failing
    that, the last non-empty line.
    """
    lines = [line.strip() for line in stderr.splitlines() if line.strip()]
    if not lines:
        return '<no stderr captured>'
    cause = next((line for line in lines if 'error' in line.lower()), lines[-1])
    return clip_reason(cause)


def json_answer(result: AgentResult) -> dict[str, Any]:
    """The JSON object *result* answered: ``structured_output``, else its output text.

    Raises ``ValueError`` (``json.JSONDecodeError`` included) when there is none,
    or ``TypeError`` when the output text is not a string.
    """
    payload = result.structured_output or json.loads(result.output)
    if not isinstance(payload, dict):
        raise ValueError(f'answer is not a JSON object but {type(payload).__name__}')
    return payload


async def measured_call(
    invoke: Callable[..., Awaitable[AgentResult]],
    parse: Callable[[AgentResult], T],
    *,
    stage: MeasurementStage,
    backend: str,
    usage_gate: UsageGate | None = None,
    label: str | None = None,
    **invoke_kwargs: Any,
) -> Scored[T] | Unmeasured:
    """Invoke, classify and parse one LLM call.

    ``Scored`` iff *parse* returned; otherwise ``Unmeasured`` naming why — a
    transport refusal, cap patience exhausted, or an answer *parse* rejected
    with ``ValueError``/``TypeError``/``KeyError``. Never fabricates a value.
    ``cost_usd`` is the spend summed over every attempt. With or without a
    *usage_gate* the call runs through ``invoke_with_cap_retry``, which waits
    out a cap (``shared/src/shared/cli_invoke.py``'s module docstring); a gate
    adds account failover, injecting each account's credentials into
    *invoke_kwargs*. A capped attempt is retried fresh, never resumed: every
    measured call is a stateless one-shot with no config dir, so a resume
    could send the cap-hit continuation to a session whose real prompt never
    ran. ``CAP_EXHAUSTED`` means the loop's patience bound was spent; a
    caller narrows it through *invoke_kwargs* (``max_cap_retries``,
    ``cap_wait_sanity_secs``). Any other exception propagates. Every
    call declares the fleet identity ``_eval_spawn_env`` builds for *stage*
    as ``spawn_env``, because the ``/tmp`` cwd the judges run in names no
    project; a caller passing its own ``spawn_env`` gets a ``TypeError``.
    """
    if 'spawn_env' in invoke_kwargs:
        raise TypeError(
            'measured_call declares the eval fleet identity itself; got a '
            f'caller spawn_env={invoke_kwargs["spawn_env"]!r}'
        )
    name = label or str(stage)
    spawn_env = _eval_spawn_env(stage)
    spent = 0.0

    async def _attempt(**dispatch: Any) -> AgentResult:
        nonlocal spent
        attempt = await invoke(**dispatch)
        spent += coerce_cost_usd(attempt.cost_usd)
        return attempt

    try:
        result = await invoke_with_cap_retry(
            usage_gate, name, invoke_fn=_attempt, backend=backend,
            spawn_env=spawn_env,
            work_class=WorkClass(
                kind=WorkKind.BACKGROUND, project_id=_EVAL_HARNESS_PROJECT,
                role=_eval_role(stage),
            ),
            resume_on_cap_hit=False,
            **invoke_kwargs,
        )
    except AllAccountsCappedException as e:
        logger.warning(f'{name}: unmeasured, cap patience exhausted: {e}')
        return Unmeasured(
            stage, UnmeasuredCause.CAP_EXHAUSTED, clip_reason(str(e)), cost_usd=spent,
        )

    refused = classify_unmeasured(result, stage=stage, backend=backend)
    if refused is not None:
        logger.warning(
            f'{name}: unmeasured, refused at the transport layer: '
            f'{refused.cause}: {refused.reason}'
        )
        return dataclasses.replace(refused, cost_usd=spent)
    try:
        value = parse(result)
    except (ValueError, TypeError, KeyError) as e:
        reason = exception_reason(e)
        logger.warning(f'{name}: unmeasured, unparseable answer: {reason}')
        return Unmeasured(stage, UnmeasuredCause.UNPARSEABLE, reason, cost_usd=spent)
    return Scored(value, cost_usd=spent)
