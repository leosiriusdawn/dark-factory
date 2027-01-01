"""The Harness, reports and escalation queue a retry-cap test drives ``_apply_retry_cap`` with."""

from __future__ import annotations

from dataclasses import dataclass, field

from _orch_helpers import _init_harness_state_for_test

from orchestrator.config import OrchestratorConfig
from orchestrator.scheduler import Scheduler


@dataclass
class StubEscalationQueue:
    """Records submit() calls without touching the filesystem."""

    submitted: list = field(default_factory=list)
    _next_id: int = 0

    def make_id(self, task_id: str) -> str:
        self._next_id += 1
        return f'esc-{task_id}-{self._next_id}'

    def submit(self, escalation) -> str:
        self.submitted.append(escalation)
        return escalation.id


def build_report(outcome, *, cost_usd: float = 5.0, steward_cost_usd: float = 2.5):
    from orchestrator.run_reports import TaskReport

    return TaskReport(
        task_id='t1',
        title='T1',
        outcome=outcome,
        cost_usd=cost_usd,
        steward_cost_usd=steward_cost_usd,
        block_reason='architect returned empty output',
        block_detail='see iteration log',
        block_phase='plan',
    )


def build_529_report(
    outcome,
    *,
    cost_usd: float = 5.0,
    steward_cost_usd: float = 2.5,
    block_reason: str = 'Planning failed: agent API error: HTTP 529',
    block_phase: str = 'plan',
    api_error_status: int | None = None,
):
    """A 529-flavoured report.  Defaults carry the 5xx evidence in the LEGACY
    marker prose; ``test_retry_cap.py::_build_field_only_529_report`` flips it to
    the structured field instead.  Both shapes share this one construction site so
    the pair of tests that contrast them cannot drift apart."""
    from orchestrator.run_reports import TaskReport

    return TaskReport(
        task_id='t1',
        title='T1',
        outcome=outcome,
        cost_usd=cost_usd,
        steward_cost_usd=steward_cost_usd,
        block_reason=block_reason,
        block_detail='transient provider overload',
        block_phase=block_phase,
        api_error_status=api_error_status,
    )


def make_harness(config: OrchestratorConfig, *, scheduler: Scheduler | None = None):
    """Minimal Harness instance for calling _apply_retry_cap directly."""
    from orchestrator.harness import Harness

    harness = Harness.__new__(Harness)
    _init_harness_state_for_test(harness)  # task 1449: initialise digest counters
    harness.config = config
    harness.scheduler = Scheduler(config) if scheduler is None else scheduler
    harness._escalation_queue = None
    harness._run_id = 'run-test'
    return harness
