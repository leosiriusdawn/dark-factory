"""ApiHealthPolicy: what each consumer does while the provider is degraded.

Source contract: ``plans/server-side-api-error-handling-prd.md`` C4, decisions
10 (throttle, not halt) and 12 (steward suppression with an escape), task 3327.

``shared/src/shared/api_health.py::ApiHealthGate`` answers "is the provider
degraded?".  This module is the one home of the answers to "and what does each
consumer do about it?":

* the scheduler throttles dispatch to one in-flight probe
  (:meth:`ApiHealthPolicy.throttles_dispatch`);
* a workflow blocked on a 5xx defers its steward
  (:meth:`ApiHealthPolicy.suppresses_steward`,
  :meth:`ApiHealthPolicy.wait_until_steward_allowed`), until the gate closes or
  the escape clock ``api_health.max_open_before_l2_hours`` runs out.  A
  deferring task produces no evidence, so it is not the scheduler's probe
  (:meth:`ApiHealthPolicy.deferring_task_ids`).  It still holds its run slot,
  so the deferrals never hold the last slot of the general run-slot pool the
  harness attaches (:meth:`ApiHealthPolicy.attach_general_run_slots`);
* the harness defers a watcher rotation whose every actionable L1 is
  API-attributed (:meth:`ApiHealthPolicy.defers_watcher_rotation`);
* the injected ``on_report`` observer is handed a :class:`ProviderOutage`, or
  None, after every report; the harness files the ``api_degraded`` escalation
  lifecycle from it (``orchestrator/src/orchestrator/api_degraded.py``).

The ``enabled`` switch, the 5xx attribution and the escape clock each live
here once.  Config is read at call time through a provider, and the four trip
thresholds are pushed onto the live gate with ``ApiHealthGate.retune`` at each
report, so every ``api_health.*`` leaf is hot-reloadable for real.

Staleness is deliberately not consulted: ending a suppression on stale evidence
is the self-healing direction, because the next invocation re-feeds the gate.

Import note: ``orchestrator/src/orchestrator/digest.py`` imports
``orchestrator.workflow`` at module level, so ``workflow.py`` names this class
only under ``TYPE_CHECKING``.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from escalation.categories import EscalationCategory
from escalation.models import Escalation
from shared.api_health import ApiHealthGate, GateState, GateStats, Open, Probing
from shared.cli_result import is_server_error_status
from shared.invocation_outcome import InvocationOutcome

from orchestrator.api_health_config import ApiHealthConfig
from orchestrator.digest import escalation_cause
from orchestrator.requeue_cause import RequeueCause

if TYPE_CHECKING:
    from shared.cost_store import CostStore

__all__ = [
    'STEWARD_DEFERRAL_RECHECK_SECS',
    'ApiHealthPolicy',
    'OutageObserver',
    'ProviderOutage',
    'RecheckWait',
    'is_api_attributed',
    'wait_for_report',
]

logger = logging.getLogger(__name__)

STEWARD_DEFERRAL_RECHECK_SECS = 60.0
"""Longest a deferred steward waits between checks when no report arrives.

Waiters wake on every report, but a degraded gate throttles traffic, so a
hot-reloaded ``enabled`` or ``max_open_before_l2_hours`` edit must also be seen
without one.
"""

RecheckWait = Callable[[asyncio.Event, float], Awaitable[None]]
"""How a deferred steward waits: until the report event is set or the timeout passes."""


async def wait_for_report(reported: asyncio.Event, timeout: float) -> None:
    """Return once *reported* is set or *timeout* seconds have passed, whichever is first."""
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(reported.wait(), timeout=timeout)


@dataclass(frozen=True)
class ProviderOutage:
    """The degraded provider as of the report that just landed.

    Built only right after a report, so its evidence is never stale: the
    warning in ``shared/src/shared/api_health.py``'s module docstring about
    acting on time spent open does not apply to a decision taken on it.
    """

    since: datetime
    """The ORIGINAL trip instant, carried across probes."""

    stats: GateStats
    """The gate's evidence at its last transition."""

    escape_at: datetime
    """``since`` plus ``api_health.max_open_before_l2_hours``: when steward suppression ends."""

    escape_reached: bool
    """True once the escape clock has run out (decision 12)."""


OutageObserver = Callable[[ProviderOutage | None], None]
"""What the policy hands each report's outcome to: the outage, or None when there is none."""


def _ignore_outage(_outage: ProviderOutage | None) -> None:
    """The default observer: nothing consumes the outage."""


def is_api_attributed(esc: Escalation) -> bool:
    """True when *esc* is an L1 the provider outage caused.

    Reads structured fields, never prose (INV-1).  Two records are attributed:

    * a ``retry_cap_exhausted`` record whose tripping requeue was a provider
      5xx (its cause, ``orchestrator/src/orchestrator/digest.py::escalation_cause``);
    * the outage's own narrative record, category ``api_degraded``
      (``orchestrator/src/orchestrator/api_degraded.py``).
    """
    return (
        esc.category == EscalationCategory.API_DEGRADED
        or escalation_cause(esc) == RequeueCause.PROVIDER_SERVER_ERROR
    )


class ApiHealthPolicy:
    """The C4 open-state consumer rules over one live :class:`ApiHealthGate`.

    Satisfies ``shared.api_health.ApiHealthReporter``, so the invocation choke
    point reports through it and enablement and retuning apply to every report.
    """

    def __init__(
        self,
        gate: ApiHealthGate,
        config: Callable[[], ApiHealthConfig],
        *,
        wall_clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        recheck_wait: RecheckWait = wait_for_report,
        on_report: OutageObserver = _ignore_outage,
    ) -> None:
        self._gate = gate
        self._config = config
        # Must read the same clock as the gate's ``since`` stamps: the escape
        # compares the two.
        self._wall_clock = wall_clock
        # Set (and replaced) on every report, so a deferred steward re-checks
        # when evidence arrives rather than on a timer alone.
        self._reported = asyncio.Event()
        self._recheck_wait = recheck_wait
        self._on_report = on_report
        # Tasks whose block is waiting in wait_until_steward_allowed right now.
        self._deferring: set[str] = set()
        # The general run-slot pool's size, once the harness has built it.
        self._general_run_slots: int | None = None

    @property
    def gate(self) -> ApiHealthGate:
        """The live gate this policy reads and feeds."""
        return self._gate

    def attach_cost_store(
        self, cost_store: CostStore, *, project_id: str | None, run_id: str | None
    ) -> None:
        """Give the gate its ``api_error`` forensics store once the run's store opens."""
        self._gate.attach_cost_store(cost_store, project_id=project_id, run_id=run_id)

    def attach_general_run_slots(self, count: int) -> None:
        """Bound the steward deferrals by the general run-slot pool the harness built, of *count* slots.

        Until a pool is attached no deferral is admitted: with no pool known,
        none can be shown to leave a slot free, so a block starts its steward
        as it would with no policy.
        """
        if count < 0:
            raise ValueError(f'general run slots must be >= 0, got {count}')
        self._general_run_slots = count

    async def report(
        self,
        outcome: InvocationOutcome,
        *,
        task_id: str | None,
        account: str,
        role: str,
    ) -> GateState | None:
        """Feed one invocation outcome to the gate, under the call-time config.

        A no-op returning None when ``api_health.enabled`` is False: a disabled
        breaker gathers no evidence.  Otherwise the config's thresholds are
        pushed onto the live gate first, then the outcome is reported and every
        deferred steward is woken to re-check.

        Either way the ``on_report`` observer is then handed the current
        :class:`ProviderOutage`, None when disabled or Closed.  An observer that
        raises is logged and never fails the invocation that reported.
        """
        config = self._config()
        if not config.enabled:
            self._notify_observer()
            return None
        try:
            self._gate.retune(
                window_secs=config.window_secs,
                min_failures=config.min_failures,
                min_distinct_tasks=config.min_distinct_tasks,
                failure_rate_threshold=config.failure_rate_threshold,
            )
        except ValueError as exc:
            # Only a config that bypassed validation can land here; the gate
            # keeps its previous thresholds and this outcome still counts.
            logger.warning('api_health thresholds not applied to the live gate: %s', exc)
        state = await self._gate.report(outcome, task_id=task_id, account=account, role=role)
        reported, self._reported = self._reported, asyncio.Event()
        reported.set()
        self._notify_observer()
        return state

    def _notify_observer(self) -> None:
        try:
            self._on_report(self._current_outage())
        except Exception:
            logger.warning('api_health outage observer failed; the report stands', exc_info=True)

    def _current_outage(self) -> ProviderOutage | None:
        """The outage on the escape clock :meth:`suppresses_steward` reads, or None."""
        degraded = self._degraded_state()
        if degraded is None:
            return None
        state, escape_at = degraded
        return ProviderOutage(
            since=state.since,
            stats=state.stats,
            escape_at=escape_at,
            escape_reached=self._seconds_until(escape_at) <= 0,
        )

    def throttles_dispatch(self) -> bool:
        """True while dispatch is held to one in-flight probe (decision 10)."""
        return self._config().enabled and self._gate.is_degraded

    def suppresses_steward(self, api_error_status: int | None) -> bool:
        """True while a block attributed to *api_error_status* should not start a steward.

        Only a 5xx block is suppressed, only while the gate is degraded, and
        only until the escape: wall-clock time reaching the ORIGINAL trip
        instant plus ``api_health.max_open_before_l2_hours`` (decision 12,
        INV-4).  Task 3328's ``api_degraded`` L2 promotion reads the same clock.
        """
        if not is_server_error_status(api_error_status):
            return False
        remaining = self._seconds_to_escape()
        return remaining is not None and remaining > 0

    def deferring_task_ids(self) -> frozenset[str]:
        """The tasks whose steward start is deferred right now.

        None of them is the scheduler's probe: a deferring task makes no
        invocations, so it produces no evidence for the gate.
        """
        return frozenset(self._deferring)

    async def wait_until_steward_allowed(self, api_error_status: int | None, *, task_id: str) -> bool:
        """Defer *task_id*'s steward start while :meth:`suppresses_steward` holds.

        Returns True once it has deferred, and False when it returned without
        waiting.  It returns False when nothing is suppressed, when no general
        run-slot pool is attached, and when one fewer task than that pool has
        slots is already deferring.  A deferring workflow keeps its run slot,
        so a deferral never takes the last one, and a fleet blocked by the
        outage can still dispatch a probe.  The refused block's steward starts,
        and its invocations report to the gate.

        While deferring, *task_id* is listed in :meth:`deferring_task_ids`.  The
        wait wakes on every report and at the latest every
        :data:`STEWARD_DEFERRAL_RECHECK_SECS`, and never sleeps past the escape.
        """
        if not self.suppresses_steward(api_error_status):
            return False
        general_run_slots = self._general_run_slots
        if general_run_slots is None:
            logger.warning(
                'Task %s: steward starts despite the degraded provider: no general run-slot '
                'pool is attached to bound the deferrals',
                task_id,
            )
            return False
        if len(self._deferring) >= general_run_slots - 1:
            logger.warning(
                'Task %s: steward starts despite the degraded provider: %d of %d general '
                'run slots would be held by deferrals',
                task_id, len(self._deferring) + 1, general_run_slots,
            )
            return False
        logger.warning(
            'Task %s: steward spawn deferred: provider degraded (HTTP %s)', task_id, api_error_status,
        )
        self._deferring.add(task_id)
        try:
            while self.suppresses_steward(api_error_status):
                remaining = self._seconds_to_escape() or 0.0
                await self._recheck_wait(self._reported, min(remaining, STEWARD_DEFERRAL_RECHECK_SECS))
        finally:
            self._deferring.discard(task_id)
        return True

    def defers_watcher_rotation(self, actionable_l1s: Iterable[Escalation]) -> bool:
        """True while a watcher rotation would only re-handle the outage's own L1s.

        Deferred while the gate is degraded and EVERY actionable L1 is
        API-attributed (:func:`is_api_attributed`); one non-API L1 lets the
        rotation run.  No actionable L1 is nothing to defer.
        """
        if not self.throttles_dispatch():
            return False
        l1s = list(actionable_l1s)
        return bool(l1s) and all(is_api_attributed(esc) for esc in l1s)

    def _seconds_to_escape(self) -> float | None:
        """Seconds until the escape, or None when nothing is suppressed at all."""
        degraded = self._degraded_state()
        return None if degraded is None else self._seconds_until(degraded[1])

    def _degraded_state(self) -> tuple[Open | Probing, datetime] | None:
        """The enabled breaker's degraded gate state and its escape instant, or None.

        The escape is the ORIGINAL trip plus the call-time
        ``api_health.max_open_before_l2_hours``: the one escape clock.
        """
        config = self._config()
        state = self._gate.state()
        if not config.enabled or not isinstance(state, Open | Probing):
            return None
        return state, state.since + timedelta(hours=config.max_open_before_l2_hours)

    def _seconds_until(self, instant: datetime) -> float:
        return (instant - self._wall_clock()).total_seconds()
