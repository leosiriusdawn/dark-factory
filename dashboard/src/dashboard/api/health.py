"""The ``/healthz`` deep diagnostic: a bounded verdict over the dashboard's
databases and its MCP fan-out, deliberately wired to nothing that restarts
(``plans/dashboard-availability-prd.md`` task epsilon, Resolved-decision 1).
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from dashboard.config import DashboardConfig


class ProbeVerdict(StrEnum):
    OK = 'ok'
    FAILED = 'failed'
    TIMEOUT = 'timeout'
    ERROR = 'error'
    UNAVAILABLE = 'unavailable'
    PROBING = 'probing'
    DEADLINE_EXCEEDED = 'deadline_exceeded'

    @property
    def is_healthy(self) -> bool:
        """An absent DB (UNAVAILABLE) and a fan-out that has shown nothing yet
        (PROBING) are not claims of ill-health."""
        return self in _HEALTHY

    @property
    def is_deadline(self) -> bool:
        """Budget expiry ONLY: a probe that failed fast by raising is ERROR,
        and must not claim the handler blew its budget."""
        return self in _DEADLINE


_HEALTHY = frozenset({ProbeVerdict.OK, ProbeVerdict.UNAVAILABLE, ProbeVerdict.PROBING})
_DEADLINE = frozenset({ProbeVerdict.TIMEOUT, ProbeVerdict.DEADLINE_EXCEEDED})


@dataclass(frozen=True, slots=True, kw_only=True)
class HealthBudget:
    """The whole-check deadline and the per-probe timeouts that must fit in it."""

    total_seconds: float
    db_probe_seconds: float
    db_probe_count: int
    mcp_probe_seconds: float
    mcp_ok_grace_seconds: float
    mcp_outstanding_limit_seconds: float

    def __post_init__(self) -> None:
        for name in ('total_seconds', 'db_probe_seconds', 'mcp_probe_seconds'):
            value = getattr(self, name)
            if not value > 0:
                raise ValueError(f'HealthBudget.{name} must be > 0, got {name}={value!r}')
        for name in ('db_probe_count', 'mcp_ok_grace_seconds', 'mcp_outstanding_limit_seconds'):
            value = getattr(self, name)
            if not value >= 0:
                raise ValueError(f'HealthBudget.{name} must be >= 0, got {name}={value!r}')
        self.require_fits(self.db_probe_count)

    def require_fits(self, db_probes: int) -> None:
        """Refuse probe timeouts whose sum overruns the total."""
        needed = self.db_probe_seconds * db_probes + self.mcp_probe_seconds
        if needed > self.total_seconds:
            raise ValueError(
                f'HealthBudget probes overrun the total: '
                f'db_probe_seconds={self.db_probe_seconds!r} * '
                f'db_probe_count={db_probes!r} + '
                f'mcp_probe_seconds={self.mcp_probe_seconds!r} = {needed!r} > '
                f'total_seconds={self.total_seconds!r}'
            )


# The shipped budget.
# - total 3.0: strictly below the tightest real caller (`curl -sf --max-time 5`
#   in dark-factory-dashboard-watchdog.service), leaving ~2 s for connect and
#   serialisation; before a total existed a 503 was measured arriving at 50.6 s.
# - 0.9 * 3 + 0.2 = 2.9 leaves 0.1 s of slack, so the total stays a real
#   backstop for non-probe overhead.
# - grace 30.0: one observed fan-out completion answers for this long, which
#   absorbs the journal's routine ~2.0 s ReadTimeout/recovered cycles.
# - outstanding limit 20.0: a live probe younger than this reports 'probing';
#   it outlives one healthy cold task read (tasks.DEFAULT_WHOLE_OPERATION_BUDGET)
#   nearly three times over before it is called a wedge.
DEFAULT_HEALTH_BUDGET = HealthBudget(
    total_seconds=3.0,
    db_probe_seconds=0.9,
    db_probe_count=3,
    mcp_probe_seconds=0.2,
    mcp_ok_grace_seconds=30.0,
    mcp_outstanding_limit_seconds=20.0,
)


def db_targets(config: DashboardConfig) -> tuple[tuple[str, Path], ...]:
    """The (name, path) pairs /healthz probes."""
    return (
        ('reconciliation', config.reconciliation_db),
        ('write_journal', config.write_journal_db),
        ('runs', config.runs_db),
    )
