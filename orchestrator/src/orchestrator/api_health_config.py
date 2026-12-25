"""The ``api_health:`` config group (plans/server-side-api-error-handling-prd.md C4).

Knobs for the provider-degradation breaker
(``shared/src/shared/api_health.py::ApiHealthGate``) and the open-state
consumer rules built on it
(``orchestrator/src/orchestrator/api_health_policy.py::ApiHealthPolicy``).

The four trip thresholds default to shared.api_health's ``DEFAULT_*``
constants, their one home, so this block and the gate cannot drift.  Every
leaf is green tier: the policy reads the config at call time and pushes the
thresholds onto the live gate with ``ApiHealthGate.retune`` at each report.

PRD decision 11's ``park_stop_auto_resume`` and
``park_stop_resume_settle_secs`` were retired by task 4688 and are not built.
"""

from __future__ import annotations

from pydantic import BaseModel, Field
from shared.api_health import (
    DEFAULT_FAILURE_RATE_THRESHOLD,
    DEFAULT_MIN_DISTINCT_TASKS,
    DEFAULT_MIN_FAILURES,
    DEFAULT_WINDOW_SECS,
)

__all__ = ['ApiHealthConfig']


class ApiHealthConfig(BaseModel):
    """The ``api_health.*`` block: breaker thresholds, kill switch and escape clock."""

    enabled: bool = Field(
        default=True,
        description=(
            'Kill switch for the whole breaker. False stops reporting invocation '
            'outcomes to the gate and turns off every open-state effect: the '
            'dispatch throttle, the steward-spawn deferral and the watcher-rotation '
            'deferral.'
        ),
    )
    window_secs: float = Field(
        default=DEFAULT_WINDOW_SECS,
        gt=0,
        description='Width of the rolling window of invocation outcomes the gate trips on.',
    )
    min_failures: int = Field(
        default=DEFAULT_MIN_FAILURES,
        ge=1,
        description='Server-error (5xx) outcomes in the window needed to trip.',
    )
    min_distinct_tasks: int = Field(
        default=DEFAULT_MIN_DISTINCT_TASKS,
        ge=1,
        description=(
            'Distinct tasks among the failures needed to trip, so one sick task '
            'cannot throttle the fleet.'
        ),
    )
    failure_rate_threshold: float = Field(
        default=DEFAULT_FAILURE_RATE_THRESHOLD,
        gt=0,
        le=1,
        description='Share of completed invocations in the window that must be 5xx to trip.',
    )
    max_open_before_l2_hours: float = Field(
        default=2.0,
        gt=0,
        description=(
            'Hours the gate may stay degraded, counted from the original trip, '
            'before steward-spawn suppression ends (PRD decision 12, INV-4). Task '
            "3328's api_degraded L2 promotion reads the same clock."
        ),
    )
