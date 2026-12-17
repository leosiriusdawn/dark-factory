"""The degraded-streak escalation ladder, per key, for any monitor that supplies its text.

This is the one home of plans/canonical-build-path-shared-cache-prd.md
decision 18's ladder. Consecutive degraded observations of one key (a host)
form a streak. At L1_STREAK an L1 is filed under the key's sentinel, and it is
filed again every REFILE_EVERY further results once closed by hand. At
L2_STREAK a born-at-L2 replaces it, superseding the L1. A healthy observation
ends the streak and resolves everything the alarm filed under that sentinel,
together with any watcher wrapper of it. It is rebuilt from the task-verify lane
alarm as it stood before task 11488, which took that alarm to first-occurrence
reporting; the build-cache alarm (``build_cache_observer.py``) is its user.

The calls are synchronous queue I/O, so a caller on an event loop runs them in
a worker thread. The queue is bound late, an unbound alarm only counts, and a
queue failure is logged, never raised.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING

from escalation.categories import EscalationCategory, require_registered_category
from escalation.models import HARNESS_SENTINEL_ROLE_PREFIXES, Escalation

from orchestrator.born_at_l2 import BornAtL2Alarm, file_deduped_born_at_l2
from orchestrator.sentinel_alarm_wrappers import discharge_sentinel_wrappers
from orchestrator.sentinel_l1 import SentinelL1, file_sentinel_l1

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

    from orchestrator.event_store import EventStore

logger = logging.getLogger(__name__)

L1_STREAK = 2
REFILE_EVERY = 2
L2_STREAK = 10


@dataclass(frozen=True)
class Streak:
    """One key's consecutive degraded observations, with the most recent notes."""

    count: int = 0
    notes: tuple[str, ...] = ()

    def extended(self, note: str) -> Streak:
        return Streak(self.count + 1, (*self.notes, note)[-L2_STREAK:])

    def check_due(self) -> bool:
        threshold = L2_STREAK if self.count >= L2_STREAK else L1_STREAK
        return self.count >= threshold and (self.count - threshold) % REFILE_EVERY == 0


_Text = Callable[[str, Streak], str]


@dataclass(frozen=True)
class StreakAlarmKind:
    """What one monitor's alarm says and files as: each text is a function of the key and streak."""

    sentinel_prefix: str
    role: str
    category: EscalationCategory
    created_reason: str
    summary: _Text
    detail: _Text
    suggested_action: _Text
    resolution: _Text

    def __post_init__(self) -> None:
        require_registered_category(self.category)
        if not self.role.startswith(HARNESS_SENTINEL_ROLE_PREFIXES):
            raise ValueError(
                f'StreakAlarmKind {self.sentinel_prefix!r} has role={self.role!r}; its L2 is born '
                f'at level 2, so the role must start with one of {HARNESS_SENTINEL_ROLE_PREFIXES}',
            )


@dataclass(frozen=True)
class _Binding:
    queue: EscalationQueue
    event_store: EventStore | None
    filing_claimant_run_id: str | None


class StreakAlarm:
    """Per-key degraded streaks of one alarm kind, and the escalations they file and clear."""

    def __init__(self, kind: StreakAlarmKind) -> None:
        self._kind = kind
        self._streaks: dict[str, Streak] = {}
        # Keys whose sentinel is known clear since the last streak, so a run of
        # healthy results reads the queue once (also after a restart).
        self._checked: set[str] = set()
        self._binding: _Binding | None = None
        self._lock = threading.Lock()

    def sentinel(self, key: str) -> str:
        """The task id every record of *key*'s alarm is filed under."""
        return f'{self._kind.sentinel_prefix}{key}'

    def bind_queue(
        self, queue: EscalationQueue, *, event_store: EventStore | None, filing_claimant_run_id: str | None,
    ) -> None:
        self._binding = _Binding(queue, event_store, filing_claimant_run_id)

    def observe_degraded(self, key: str, note: str) -> None:
        """Extend *key*'s streak by *note*; file its alarm when a check is due. Never raises."""
        with self._lock:
            streak = self._streaks.get(key, Streak()).extended(note)
            self._streaks[key] = streak
            if streak.check_due():
                self._completed(key, lambda binding: self._ensure_filed(binding, key, streak))

    def observe_healthy(self, key: str) -> None:
        """End *key*'s streak and clear its alarm, once per streak. Never raises."""
        with self._lock:
            ended = self._streaks.pop(key, Streak())
            if ended.count < L1_STREAK and key in self._checked:
                return
            self._checked.discard(key)
            if self._completed(key, lambda binding: self._clear(binding, key, ended)):
                self._checked.add(key)

    def _completed(self, key: str, section: Callable[[_Binding], None]) -> bool:
        """Run *section* against the bound queue; whether it ran to completion."""
        binding = self._binding
        if binding is None:
            return False
        try:
            section(binding)
        except Exception:
            logger.warning(
                '%s alarm for %r (%s) could not reach the escalation queue',
                self._kind.role, key, self.sentinel(key), exc_info=True,
            )
            return False
        return True

    def _ensure_filed(self, binding: _Binding, key: str, streak: Streak) -> None:
        """Below L2_STREAK, an L1 unless any record is pending; from it, an L2 superseding the L1s."""
        pending = binding.queue.get_by_task(self.sentinel(key), status='pending')
        if streak.count >= L2_STREAK:
            self._ensure_l2(binding, key, streak, pending)
        elif not pending:
            file_sentinel_l1(binding.queue, SentinelL1(
                sentinel=self.sentinel(key),
                category=self._kind.category,
                summary=self._kind.summary(key, streak),
                detail=self._kind.detail(key, streak),
                suggested_action=self._kind.suggested_action(key, streak),
                agent_role=self._kind.role,
            ))

    def _ensure_l2(self, binding: _Binding, key: str, streak: Streak, pending: list[Escalation]) -> None:
        own = [record for record in pending if record.agent_role == self._kind.role]
        l2 = next((record for record in own if record.level == 2), None)
        if l2 is None:
            l2 = file_deduped_born_at_l2(
                binding.queue, self._l2_alarm(key, streak),
                summary=self._kind.summary(key, streak), detail=self._kind.detail(key, streak),
                event_store=binding.event_store, filing_claimant_run_id=binding.filing_claimant_run_id,
            )
        if l2 is None:
            return
        for record in own:
            if record.level == 1:
                binding.queue.resolve(
                    record.id,
                    f'superseded by {l2.id}: {key} degraded for {streak.count} consecutive results',
                    resolved_by=self._kind.role, resolution_class='benign',
                )

    def _l2_alarm(self, key: str, streak: Streak) -> BornAtL2Alarm:
        sentinel = self.sentinel(key)
        return BornAtL2Alarm(
            root_cause=sentinel,
            task_id=sentinel,
            role=self._kind.role,
            category=self._kind.category,
            suggested_action=self._kind.suggested_action(key, streak),
            created_reason=self._kind.created_reason,
        )

    def _clear(self, binding: _Binding, key: str, ended: Streak) -> None:
        """Resolve every pending record this alarm filed for *key*, then its watcher wrappers."""
        sentinel = self.sentinel(key)
        resolution = self._kind.resolution(key, ended)
        for record in binding.queue.get_by_task(sentinel, status='pending', agent_role=self._kind.role):
            binding.queue.resolve(
                record.id, resolution, resolved_by=self._kind.role, resolution_class='benign',
            )
        discharge_sentinel_wrappers(
            binding.queue, binding.queue.get_pending(),
            alarm_role=self._kind.role, sentinel=sentinel, resolution=resolution,
        )
