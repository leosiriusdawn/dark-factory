"""What recovering a remote attempt needs from others: the worker, a person, and this workstation's publication.

``agent_recovery.py::AgentRecovery`` is given one of each.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from orchestrator.agent_attempt_state import AttemptRecord, Owner
from orchestrator.agent_collection import CollectedAttempt
from orchestrator.agent_host_health import HostHealth
from orchestrator.agent_protocol import RequestRef

__all__ = ['RecoveryEscalations', 'RecoveryTransport', 'ResultPublisher', 'Ruling']


class RecoveryTransport(Protocol):
    """How recovery talks to a worker (``agent_transport.py::AgentTransport``)."""

    async def retrieve(self, ref: RequestRef, *, by: Owner, reason: str) -> CollectedAttempt: ...

    async def reap(self, ref: RequestRef, *, discarded_by: str | None = None) -> None: ...


@dataclass(frozen=True)
class Ruling:
    """How an escalation was closed."""

    resolver: str
    text: str


class RecoveryEscalations(Protocol):
    """How a person learns of a held attempt or a benched host, and answers."""

    async def hand_over(self, record: AttemptRecord, detail: str) -> str | None:
        """File the one escalation of *record*'s hold and return its id; None when it could not be filed."""
        ...

    async def ruling_on(self, escalation_id: str) -> Ruling | None:
        """How it was closed, or None while it is open."""
        ...

    async def close(self, record: AttemptRecord, resolution: str) -> None:
        """Close what is open about *record*'s attempt, which has ended."""
        ...

    async def raise_bench(self, health: HostHealth) -> str | None: ...

    async def clear_bench(self, host: str) -> None: ...


class ResultPublisher(Protocol):
    async def publish(self, record: AttemptRecord, result: CollectedAttempt) -> None:
        """Bring *result* into this workstation and settle the attempt.

        It journals its plan, each step and the settlement as
        ``Owner.RECOVERY``, carries on from the journal when it is repeated,
        and holds the attempt itself when a step meets a conflict.
        """
        ...

    async def write_off(self, record: AttemptRecord, result: CollectedAttempt | None) -> None:
        """Record what an abandoned attempt spent, unless it was charged already.

        That is unknown without a *result*, or when the provider never returned one.
        """
        ...
