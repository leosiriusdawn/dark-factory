"""The per-task and per-run result records of an orchestrator run, which the harness builds and run_store persists to runs.db."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from shared.quality_series.rows import CharterClass

from orchestrator.requeue_cause import RequeueCause
from orchestrator.workflow_types import WorkflowOutcome

if TYPE_CHECKING:
    from orchestrator.review_checkpoint import ReviewReport


@dataclass
class TaskReport:
    task_id: str
    title: str
    outcome: WorkflowOutcome
    cost_usd: float = 0.0
    duration_ms: int = 0
    agent_invocations: int = 0
    execute_iterations: int = 0
    verify_attempts: int = 0
    review_cycles: int = 0
    steward_cost_usd: float = 0.0
    steward_invocations: int = 0
    completed_at: str = ''
    # Block-context surfacing for the per-task retry cap.  Populated by
    # orchestrator/src/orchestrator/harness.py::Harness._run_slot
    # from the TerminalReport returned by workflow.run() (TR-1)
    # when the outcome is REQUEUED (harmless/empty on DONE paths).
    #
    # Task 3068 made block_reason/block_phase DURABLE: both are now emitted on
    # the EventType.task_completed payload AND persisted to runs.db's
    # task_results (via both save_task_result and save_run).  block_detail
    # remains purely in-memory — it carries unbounded raw agent/verify output,
    # so it stays out of the two operationally-queried, rotated stores.
    block_reason: str = ''
    block_detail: str = ''
    block_phase: str = ''
    # ``TerminalReport.block_category``: the escalation taxonomy of a
    # ``orchestrator/src/orchestrator/workflow.py::TaskWorkflow._mark_blocked``
    # exit, read by the trigger of
    # ``orchestrator/src/orchestrator/harness.py::Harness._maybe_auto_eval``.
    block_category: str = ''
    # Task 2988 (PRD ε / W3): whether a REQUEUED outcome counts against the
    # per-task requeue cap.  Mapped from ``TerminalReport.counts_against_
    # requeue_cap`` in _run_slot and passed to
    # ``scheduler.record_requeue(counts_against_cap=...)`` in
    # ``orchestrator/src/orchestrator/harness.py::Harness._apply_retry_cap``.
    # Defaults True so DONE paths and any report built without it keep the
    # pre-2988 counting behaviour.
    counts_against_requeue_cap: bool = True
    # Task 3315 (PRD contract C2): the STRUCTURED HTTP status of a
    # server-side API failure, mapped from ``TerminalReport.api_error_status``
    # in _run_slot and passed to
    # ``scheduler.record_requeue(api_error_status=...)`` in _apply_retry_cap,
    # where it is the PRIMARY transient-requeue routing signal (INV-1) —
    # the ``agent API error: HTTP <n>`` marker regex over block_reason
    # survives only as the legacy fallback.
    #
    # Like block_detail above, this is IN-MEMORY ONLY: it is neither
    # persisted by run_store.save_task_result nor emitted on the
    # EventType.task_completed payload.  The cap-exhaust forensics read
    # RequeueRecord.server_error_status, which record_requeue stamps in
    # memory; their durable trail is the HTTP-status distribution on the
    # retry_cap_exhausted event (task 3322).
    api_error_status: int | None = None
    # Task 6771: the structured cause of a REQUEUED outcome, mapped from
    # ``TerminalReport.requeue_cause`` in _run_slot and passed to
    # ``scheduler.record_requeue(requeue_cause=...)`` in _apply_retry_cap,
    # whence it reaches the retry_cap_exhausted escalation.  In-memory only,
    # like api_error_status.
    requeue_cause: RequeueCause = RequeueCause.UNCLASSIFIED
    # PRD plans/quality-dashboard-prd.md decision 9: the architect-stage block cause.
    charter_class: CharterClass | None = None
    # Mapped from TerminalReport.merge_sha in _run_slot; the review checkpoint's merge-window input.
    merge_sha: str | None = None

    @property
    def charter_class_value(self) -> str | None:
        """The stored and emitted form of :attr:`charter_class`: its value, or None."""
        return None if self.charter_class is None else self.charter_class.value


@dataclass
class HarnessReport:
    started_at: str = ''
    completed_at: str = ''
    total_tasks: int = 0
    completed: int = 0
    blocked: int = 0
    escalated: int = 0
    total_cost_usd: float = 0.0
    task_reports: list[TaskReport] = field(default_factory=list)
    paused_for_cap: bool = False
    cap_pause_duration_secs: float = 0.0
    review_checkpoints: int = 0
    review_checkpoints_skipped: int = 0
    review_findings: int = 0
    review_tasks_created: int = 0
    review_cost_usd: float = 0.0

    @property
    def reviews_attempted(self) -> int:
        return self.review_checkpoints + self.review_checkpoints_skipped

    def record_review(self, review: ReviewReport) -> None:
        if not review.ran:
            self.review_checkpoints_skipped += 1
            return
        self.review_checkpoints += 1
        self.review_findings += review.findings_count
        self.review_tasks_created += len(review.tasks_created)
        self.review_cost_usd += review.cost_usd

    def to_dict(self) -> dict:
        return {
            'started_at': self.started_at,
            'completed_at': self.completed_at,
            'total_tasks': self.total_tasks,
            'completed': self.completed,
            'blocked': self.blocked,
            'escalated': self.escalated,
            'total_cost_usd': self.total_cost_usd,
            'paused_for_cap': self.paused_for_cap,
            'cap_pause_duration_secs': self.cap_pause_duration_secs,
            'review_checkpoints': self.review_checkpoints,
            'review_checkpoints_skipped': self.review_checkpoints_skipped,
            'review_findings': self.review_findings,
            'review_tasks_created': self.review_tasks_created,
            'review_cost_usd': self.review_cost_usd,
            'task_reports': [
                {
                    'task_id': r.task_id,
                    'title': r.title,
                    'outcome': r.outcome.value,
                    'cost_usd': r.cost_usd,
                    'duration_ms': r.duration_ms,
                    'agent_invocations': r.agent_invocations,
                    'completed_at': r.completed_at,
                }
                for r in self.task_reports
            ],
        }

    def summary(self) -> str:
        lines = [
            f'Orchestrator run complete: {self.completed}/{self.total_tasks} tasks done',
            f'  Blocked: {self.blocked}',
            f'  Escalated: {self.escalated}',
            f'  Total cost: ${self.total_cost_usd:.2f}',
            f'  Duration: {self.started_at} → {self.completed_at}',
        ]
        if self.paused_for_cap:
            lines.append(f'  Cap pause: {self.cap_pause_duration_secs:.0f}s total')
        if self.reviews_attempted > 0:
            lines.append(
                f'  Review checkpoints: {self.review_checkpoints} ran, '
                f'{self.review_checkpoints_skipped} skipped '
                f'({self.review_findings} findings, '
                f'{self.review_tasks_created} tasks, '
                f'${self.review_cost_usd:.2f})'
            )
        lines.extend([
            '',
            'Per-task results:',
        ])
        for r in self.task_reports:
            lines.append(
                f'  {r.task_id}: {r.outcome.value} '
                f'(${r.cost_usd:.2f}, {r.agent_invocations} invocations)'
            )
        return '\n'.join(lines)
