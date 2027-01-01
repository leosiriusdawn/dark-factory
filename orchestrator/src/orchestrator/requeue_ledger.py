"""The per-task requeue ledger: which lane a requeue takes, its record, the backoff a
transient one arms, the report a spent cap renders, and the counts the retry caps read.

``RequeueTally`` keeps the counts in the task row, in ``metadata.retry_ledger``, so they
survive an orchestrator restart. The per-attempt histories do not: they live on the
Scheduler (``orchestrator/src/orchestrator/scheduler.py::Scheduler.record_requeue``).
"""

from __future__ import annotations

import enum
import logging
import random
import re
from collections import Counter
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any

from shared.cli_result import is_server_error_status
from shared.task_metadata import RetryLedger
from shared.task_read import TaskFound, TaskRead

from orchestrator.requeue_cause import RequeueCause
from orchestrator.task_write import MetadataWriteFailed, TaskMetadataWriter
from orchestrator.triage_text import clip_passage, tail_passage

logger = logging.getLogger(__name__)

# LEGACY FALLBACK ONLY as of task 3315 (PRD contract C2).  The PRIMARY
# transient-routing signal is the STRUCTURED ``api_error_status`` field,
# threaded ``TerminalReport -> TaskReport -> Scheduler.record_requeue`` and
# checked first by ``transient_api_error_status`` (INV-1 "structured field
# over regex").  Every 5xx REQUEUED producer now sets that field: γ
# (execute), ι (debugfix), η (review) and θ (planning and simple_task, task
# 3322).  This regex is the defensive fallback for a reason that carries the
# marker without the field, and it is the one and only site that still
# parses the marker.
#
# The marker is composed by
# ``shared/src/shared/agent_failure.py::classify_agent_failure`` (its 5xx
# rule and its generic ``api_error_status`` rule) and, on the 5xx requeue
# paths, by
# ``orchestrator/src/orchestrator/workflow.py::TaskWorkflow._requeue_on_server_error``.
# A planning failure with a NON-5xx status still writes it into a block
# reason via ``_mark_blocked('Planning failed: ...')``.
_API_ERROR_REASON_RE = re.compile(r'agent API error: HTTP (\d{3})')


def transient_api_error_status(
    reason: str | None, *, api_error_status: int | None = None,
) -> int | None:
    """The 5xx status that makes a requeue transient, or None when it is not.

    Returns *api_error_status* when it is a 5xx, else the status of the
    ``"agent API error: HTTP <status>"`` marker in *reason* when that is a
    5xx, else None.

    FIELD-FIRST (task 3315, PRD contract C2 / INV-1 "structured field over
    regex"), but POSITIVE-ONLY: EITHER signal suffices and NEITHER can veto
    the other.  Two sources of 5xx evidence:

    1. *api_error_status* — the STRUCTURED status threaded
       ``TerminalReport -> TaskReport -> Scheduler.record_requeue`` from
       ``AgentResult.api_error_status``.  This is the primary signal and
       needs no cooperation from the prose of *reason*: a 5xx here is
       returned before *reason* is even looked at.
    2. The marker in *reason* — retained ONLY as a LEGACY FALLBACK, for a
       reason that carries the marker without the field.  This is the one
       and only site that still parses that marker.

    Source 1 is consulted first, but a ``None`` OR NON-5xx status means only
    "no evidence from the field", never an authoritative None, so it falls
    THROUGH to source 2.  Conflicting evidence (e.g. ``api_error_status=400``
    alongside a ``HTTP 503`` marker in *reason*) therefore returns the
    marker's 503; that disagreement is pinned both ways by
    ``test_non_5xx_field_does_not_veto_legacy_marker`` and
    ``test_5xx_field_wins_without_any_marker``.  The asymmetry is deliberate
    (PRD resolved decision 5): a reason that predates its producer setting
    the field must still route transient.  Producers derive both signals
    from the same ``AgentResult``, so in practice they cannot disagree.

    Both sources classify through
    ``shared/src/shared/cli_result.py::is_server_error_status``, the single
    canonical definition of the 5xx band (INV-5) — the band is
    deliberately NOT re-encoded here.  HTTP 4xx (client/auth errors) and
    non-API reasons return None and still count against ``requeue_cap``.

    Note: HTTP 429 (rate-limit / too-many-requests) is intentionally
    classified as non-transient.  Unlike a server-side 5xx overload that
    resolves on its own, a 429 signals a quota or rate-limiting configuration
    problem that benefits from human review.  To change this policy, also
    update the ``test_none_for_non_transient`` parametrize list and the
    PRD's resolved decision 1 (``plans/server-side-api-error-handling-prd.md``).
    """
    if is_server_error_status(api_error_status):
        return api_error_status
    if not reason:
        return None
    m = _API_ERROR_REASON_RE.search(reason)
    if m is None:
        return None
    marker_status = int(m.group(1))
    return marker_status if is_server_error_status(marker_status) else None


# Hard ceiling on the exponent used by `transient_requeue_cooldown` (task 3317
# amend).  `base * 2**(exp - 1)` is a Python int shift with an UNBOUNDED
# exponent, and `float * huge_int` raises `OverflowError: int too large to
# convert to float` past ~1024 bits.  `n` is the task's transient requeue
# count, bounded in practice by `transient_requeue_cap` — but that field is
# validated only `ge=1`, so an operator who raises it into the thousands would
# turn every transient arming into an exception raised out of
# `Scheduler.release`.  Clamping is SEMANTICS-PRESERVING: the envelope is
# already `min(cap_secs, ...)`, and reaching this ceiling would need
# `cap_secs > base_secs * 2**63` (~9.2e18x — a cooldown of ~292 billion years
# at base 1s), which no reachable config can express.
_MAX_BACKOFF_EXPONENT = 64


def transient_requeue_cooldown(
    n: int,
    *,
    base_secs: float,
    cap_secs: float,
    rng: Callable[[float, float], float] | None = None,
) -> tuple[float, float]:
    """Return ``(armed_secs, envelope_secs)`` for the *n*-th transient requeue.

    PRD ``plans/server-side-api-error-handling-prd.md`` contract C3 (task
    3317, resolved decision 7)::

        envelope(n) = min(cap_secs, base_secs * 2**(n - 1))
        armed       = U(envelope / 2, envelope)          # equal jitter

    With the shipped defaults (base 30.0 / cap 900.0) the envelope walks
    30 → 60 → 120 → 240 → 480 → 900 and then stays pinned at the cap.  This
    replaces the flat ``requeue_cooldown_secs`` for requeues classified
    transient by :func:`transient_api_error_status` ONLY; a genuine requeue
    keeps the flat cooldown.  Origin incident: the 2026-07-29 provider
    outage, where a flat 30s retry produced 67 starts in one half-hour
    bucket.

    The jitter is EQUAL jitter — the draw floor is ``envelope / 2``, never
    zero — so the arming schedule is monotone-nondecreasing in *n*
    regardless of how the draws land, while still decorrelating a fleet of
    tasks that all began retrying against the same provider at the same
    moment.  *n* is clamped to ``>= 1``, so a degenerate count can only
    degrade toward a full base cooldown, never toward a hot loop.

    Sibling implementation of the same idiom:
    :func:`orchestrator.fm_retry.fm_retry_backoffs`.  The two are
    deliberately NOT merged — this one is single-step and returns its
    envelope for observability (the scheduler stamps it into the state
    snapshot), that one builds a whole budget-spanning schedule and clamps
    its final sleep to the remaining window.

    Args:
        n: The task's transient requeue count at arming (post-increment,
            so the first transient requeue is ``n=1``).
        base_secs: First-step cooldown / exponential base.
        cap_secs: Per-step ceiling; also the answer when ``base > cap``.
        rng: Injectable ``(lo, hi) -> float`` draw, defaulting to
            ``random.uniform``.  Tests inject a boundary function
            (``lambda lo, hi: hi``) for exact assertions — the same seam
            ``fm_retry_backoffs`` exposes.

    Returns:
        ``(armed_secs, envelope_secs)`` — the jittered cooldown to arm, and
        the un-jittered envelope it was drawn from.
    """
    uniform = rng or random.uniform
    # Clamped at BOTH ends: `>= 1` so a degenerate count can only degrade
    # toward a full base cooldown, `<= _MAX_BACKOFF_EXPONENT` so an oversized
    # `transient_requeue_cap` cannot make the shift overflow float (see the
    # constant's comment).  Both bounds are semantics-preserving.
    exp = min(max(1, int(n)), _MAX_BACKOFF_EXPONENT)
    envelope = min(cap_secs, base_secs * (2 ** (exp - 1)))
    return uniform(envelope / 2, envelope), envelope


class RequeueLane(enum.StrEnum):
    """Which retry-cap counter a requeue fed, as ``Scheduler.record_requeue`` decided."""

    GENUINE = 'genuine'
    TRANSIENT = 'transient'
    NON_COUNTING = 'non_counting'


@dataclass(frozen=True)
class RequeueCounts:
    """How many of a task's requeues count toward each retry cap."""

    genuine: int = 0
    transient: int = 0

    @classmethod
    def from_metadata(cls, metadata: Mapping[str, Any] | None) -> RequeueCounts:
        ledger = RetryLedger.from_metadata(metadata)
        return cls(
            genuine=ledger.genuine_requeue_count, transient=ledger.transient_requeue_count,
        )

    def after(self, lane: RequeueLane) -> RequeueCounts:
        """The counts once a requeue has taken *lane*."""
        match lane:
            case RequeueLane.GENUINE:
                return replace(self, genuine=self.genuine + 1)
            case RequeueLane.TRANSIENT:
                return replace(self, transient=self.transient + 1)
            case RequeueLane.NON_COUNTING:
                return self

    def metadata_patch(self, metadata: Mapping[str, Any]) -> dict[str, Any]:
        """The merge write that puts these counts in *metadata*'s row; empty when it holds them.

        A merge write replaces ``retry_ledger`` whole, so the patch carries the
        stored ledger's other keys, which the workflow's anti-thrash guards own.
        """
        if RequeueCounts.from_metadata(metadata) == self:
            return {}
        stored = metadata.get('retry_ledger')
        return {
            'retry_ledger': {
                **(stored if isinstance(stored, dict) else {}),
                'genuine_requeue_count': self.genuine,
                'transient_requeue_count': self.transient,
            },
        }


class RequeueTally:
    """Each task's requeue counts, seeded from its row at dispatch and saved back to it.

    Once the process knows a task, its own count wins over the row's, so a save
    that did not land cannot bring the older stored count back.
    """

    def __init__(
        self,
        *,
        read_task: Callable[[str], Awaitable[TaskRead]],
        write_metadata: TaskMetadataWriter,
    ) -> None:
        self._read_task = read_task
        self._write_metadata = write_metadata
        self._counts: dict[str, RequeueCounts] = {}

    def of(self, task_id: str) -> RequeueCounts:
        return self._counts.get(task_id, RequeueCounts())

    def seed(self, task_id: str, metadata: Mapping[str, Any] | None) -> None:
        """Take the counts stored in *metadata* for a task the process does not know yet."""
        self._counts.setdefault(task_id, RequeueCounts.from_metadata(metadata))

    def count(self, task_id: str, lane: RequeueLane) -> RequeueCounts:
        """Count one requeue that took *lane*, and return the task's new counts."""
        counts = self.of(task_id).after(lane)
        self._counts[task_id] = counts
        return counts

    def reset(self, task_id: str) -> None:
        """Start the task from zero; kept as a count, so no later seed brings the old one back."""
        self._counts[task_id] = RequeueCounts()

    async def save(self, task_id: str) -> None:
        """Write the task's counts to its row, unless it already holds them.

        A failed read or write is logged and not raised: the next save writes
        the full totals.
        """
        read = await self._read_task(task_id)
        if not isinstance(read, TaskFound):
            logger.warning(
                'Task %s: requeue counts %s not saved, its row could not be read: %s',
                task_id, self.of(task_id), read,
            )
            return
        counts = self.of(task_id)
        patch = counts.metadata_patch(read.task.get('metadata') or {})
        if not patch:
            return
        try:
            await self._write_metadata(task_id, patch, metadata_mode='merge')
        except MetadataWriteFailed as exc:
            logger.warning('Task %s: requeue counts %s not saved: %s', task_id, counts, exc)


@dataclass(frozen=True)
class RequeueRecord:
    """A single REQUEUED outcome for a task, tracked for the retry cap.

    Instances accumulate in ``Scheduler._requeue_history`` until a DONE
    outcome clears them or the cap is hit and a cap-exhaust escalation is
    submitted.  Fields mirror the cap-exhaust report layout.  ``lane`` and
    ``server_error_status`` are stamped once by ``record_requeue``, so the
    cap-exhaust breakdown reads them rather than re-deriving them.
    """

    attempt: int
    phase: str
    reason: str
    detail: str
    run_id: str
    cost_usd: float
    timestamp: float
    requeue_cause: RequeueCause
    lane: RequeueLane
    server_error_status: int | None

    def __post_init__(self) -> None:
        if self.lane is RequeueLane.TRANSIENT and self.server_error_status is None:
            raise ValueError(
                f'RequeueRecord attempt {self.attempt}: lane TRANSIENT needs the '
                f'5xx server_error_status that routed it, got None',
            )
        if self.lane is RequeueLane.GENUINE and self.server_error_status is not None:
            raise ValueError(
                f'RequeueRecord attempt {self.attempt}: lane GENUINE cannot carry '
                f'server_error_status={self.server_error_status}, which routes TRANSIENT',
            )


@dataclass(frozen=True)
class ServerErrorRequeues:
    """The provider 5xx requeues in a cap-exhausted history (PRD task θ)."""

    status_counts: tuple[tuple[int, int], ...]
    last_error_detail: str

    @classmethod
    def from_history(cls, history: Sequence[RequeueRecord]) -> ServerErrorRequeues | None:
        transient = [r for r in history if r.lane is RequeueLane.TRANSIENT]
        if not transient:
            return None
        counts = Counter(
            r.server_error_status for r in transient if r.server_error_status is not None
        )
        return cls(tuple(counts.most_common()), transient[-1].detail)

    def distribution(self) -> str:
        """Most frequent first, e.g. ``'HTTP 529 x7, HTTP 503 x3'``."""
        return ', '.join(f'HTTP {status} x{count}' for status, count in self.status_counts)

    def event_statuses(self) -> dict[str, int]:
        return {str(status): count for status, count in self.status_counts}

    def last_error_tail(self) -> str:
        """The end of the last provider error on one line; a marker counts chars of that one-line rendering."""
        one_line =' '.join(self.last_error_detail.split())
        return tail_passage(one_line)


def render_retry_cap_report(
    *,
    task_id: str,
    run_id: str,
    cap: int,
    history: list[RequeueRecord],
    cost_usd: float,
    outage: ServerErrorRequeues | None,
    earlier_attempts: int,
) -> str:
    """Render the markdown report artifact for a retry-cap exhaustion event.

    Progressive-disclosure layout: header with totals, per-attempt timeline,
    then a documented SQL query for digging deeper into the event_store.
    *earlier_attempts* is how many requeues the cap counted before an
    orchestrator restart, which *history* cannot list.
    """
    exhausted_at = datetime.now(UTC).isoformat()
    lines = [
        f'# Retry Cap Exhausted: task {task_id}',
        '',
        f'- **Run ID:** {run_id}',
        f'- **Cap:** {cap}',
        f'- **Attempts recorded:** {len(history)}',
    ]
    if earlier_attempts > 0:
        lines.append(f'- **Counted before a restart, not listed:** {earlier_attempts}')
    lines.extend([
        f'- **Cost-to-date (this run):** ${cost_usd:.2f}',
        f'- **Exhausted at:** {exhausted_at}',
    ])
    if outage is not None:
        lines.append(f'- **Provider outage:** {outage.distribution()}')
    lines.extend(['', '## Timeline', ''])
    if not history:
        lines.append('_No attempts recorded._')
        lines.append('')
    for record in history:
        iso = datetime.fromtimestamp(record.timestamp, UTC).isoformat()
        status = (
            f' (HTTP {record.server_error_status})'
            if record.server_error_status is not None else ''
        )
        lines.extend([
            f'### Attempt {record.attempt} — phase={record.phase} at {iso}',
            '- **Outcome:** REQUEUED',
            f'- **Lane:** {record.lane.value}{status}',
            f'- **Block reason:** {record.reason}',
            f'- **Block detail:** {clip_passage(record.detail)}',
            f'- **Cost (this attempt):** ${record.cost_usd:.2f}',
            '',
        ])
    lines.extend([
        '## Dig deeper',
        '',
        f'Full phase/outcome stream for task `{task_id}` in run `{run_id}`:',
        '',
        '```sql',
        '-- Run from the project root:',
        'sqlite3 data/orchestrator/runs.db \\',
        "  \"SELECT timestamp, event_type, phase, role, data \\",
        "   FROM events \\",
        f"   WHERE task_id='{task_id}' AND run_id='{run_id}' \\",
        '   ORDER BY timestamp\"',
        '```',
        '',
    ])
    return '\n'.join(lines)
