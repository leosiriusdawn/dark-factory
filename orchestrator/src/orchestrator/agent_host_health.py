"""The circuit breaker of one agent host: repeated infrastructure failures bench it until a recheck passes.

``HostHealth`` is what the journal keeps about a host, and ``HostHealth.after``
leads to the next one. Nothing here does any IO; ``agent_ledger.py`` makes it
durable, and refuses to lease a slot on a benched host.

Contract: ``plans/remote-agent-workers-prd.md`` §4.
"""

from __future__ import annotations

from datetime import datetime
from typing import Final, TypeAlias

from pydantic import AwareDatetime, Field

from orchestrator.agent_execution import ContractRecord, NonBlank

BENCH_AFTER_FAILURES: Final = 3


class HostFailed(ContractRecord):
    """An attempt failed because of the host or the way to it, not because of the agent."""

    reason: NonBlank


class HostSucceeded(ContractRecord):
    """An attempt got its result back from the host."""


class HostRechecked(ContractRecord):
    """The host was checked for this project; no refusals means that it passed."""

    refusals: tuple[NonBlank, ...]


class BenchEscalated(ContractRecord):
    escalation_id: NonBlank


HostObservation: TypeAlias = HostFailed | HostSucceeded | HostRechecked | BenchEscalated


class HostHealth(ContractRecord):
    host: NonBlank
    failures: int = Field(default=0, ge=0)
    """Infrastructure failures since the last success or passed recheck."""
    last_failure: NonBlank | None = None
    observed_at: AwareDatetime | None = None
    """None while nobody has observed the host."""
    benched_at: AwareDatetime | None = None
    escalation_id: NonBlank | None = None
    """The one escalation of the current bench."""

    @property
    def is_benched(self) -> bool:
        return self.benched_at is not None

    @property
    def needs_escalation(self) -> bool:
        return self.is_benched and self.escalation_id is None

    def after(self, observation: HostObservation, *, at: datetime, bench_after: int) -> HostHealth:
        """The health once *observation* is made; *bench_after* failures in a row bench the host."""
        match observation:
            case HostFailed(reason=reason):
                return self._failed(reason, at, bench_after)
            case HostRechecked(refusals=refusals) if refusals:
                return self._failed('; '.join(refusals), at, bench_after)
            case HostRechecked():
                return HostHealth(host=self.host, last_failure=self.last_failure, observed_at=at)
            case HostSucceeded():
                return self._with(failures=self.failures if self.is_benched else 0, observed_at=at)
            case BenchEscalated(escalation_id=escalation_id):
                if not self.is_benched:
                    raise ValueError(f'{self.host} is not benched, so {escalation_id} is not about its bench')
                return self._with(escalation_id=escalation_id)

    def _failed(self, reason: str, at: datetime, bench_after: int) -> HostHealth:
        failures = self.failures + 1
        benched_at = at if self.benched_at is None and failures >= bench_after else self.benched_at
        return self._with(failures=failures, last_failure=reason, observed_at=at, benched_at=benched_at)

    def _with(self, **changes: object) -> HostHealth:
        return HostHealth(**{**dict(self), **changes})
