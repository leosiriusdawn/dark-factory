"""The in-memory register of task attempts and their states.

The one place that knows whether a holder is working, sealed or ended, as
plans/start-on-queued-work-prd.md section 5.2 defines them; the lock table
reads it through ``AttemptView``.  Merge requests move attempts:
:class:`MergeRequestAttempts` observes the in-flight merge registry for the
scheduler, which applies :func:`note_request_opened` and
:func:`note_request_closed`.

INV-15 (b), rebuilt (plans/start-on-queued-work-prd.md 5.8): at a restart
attempts are rebuilt, one per restored hold, from the rows those holds are
restored from (the journalled recovered merge requests and the rejoin stamps
in task metadata), before the hold's keys are counted.  The hold of a journalled recovered request gives a sealed
``RECOVERED_REQUEST`` attempt; a rejoin stamp gives a working
``REJOIN_STAMP`` attempt
(``recovered_merge_holds.py::RecoveredMergeHolds.restore`` and
``::RecoveredMergeHolds.restore_from_stamps``).  Every other attempt has
ended with the process.  Test: row 35,
``orchestrator/tests/test_recovered_merge_holds.py::TestRow35TwoRecoveredHoldersOfOneKey``.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

logger = logging.getLogger(__name__)


class AttemptState(StrEnum):
    WORKING = 'working'
    SEALED = 'sealed'
    ENDED = 'ended'


class AttemptOrigin(StrEnum):
    CLAIM = 'claim'
    RECOVERED_REQUEST = 'recovered_request'
    HAND_CARRY = 'hand_carry'
    REJOIN_STAMP = 'rejoin_stamp'
    """A hold a rejoin stamp owns: the task is owed a start, not a merge, so it works."""

    @property
    def initial_state(self) -> AttemptState:
        if self in _WORKING_ORIGINS:
            return AttemptState.WORKING
        return AttemptState.SEALED


_WORKING_ORIGINS: frozenset[AttemptOrigin] = frozenset({AttemptOrigin.CLAIM, AttemptOrigin.REJOIN_STAMP})


@dataclass(frozen=True, order=True)
class AttemptId:
    serial: int
    task_id: str


class RequestHolder(StrEnum):
    """Who holds a task's keys while its merge request is live (PRD section 5.2)."""

    WORKFLOW = 'workflow'
    RESTORED_HOLD = 'restored_hold'
    HAND_CARRY = 'hand_carry'
    NONE = 'none'


_ORIGIN_OF_HOLDER = {
    RequestHolder.RESTORED_HOLD: AttemptOrigin.RECOVERED_REQUEST,
    RequestHolder.HAND_CARRY: AttemptOrigin.HAND_CARRY,
}


class AttemptView(Protocol):
    def current(self, task_id: str) -> AttemptId | None: ...

    def state(self, attempt: AttemptId) -> AttemptState: ...


class AttemptRegister:
    def __init__(self) -> None:
        self._moment = 0
        self._states: dict[AttemptId, AttemptState] = {}
        self._current: dict[str, AttemptId] = {}
        self._sealed_before: set[AttemptId] = set()
        self._last_resubmission: dict[AttemptId, int] = {}
        self._changed = asyncio.Event()

    @property
    def moment(self) -> int:
        return self._moment

    def create(self, task_id: str, origin: AttemptOrigin) -> AttemptId:
        live = self._current.get(task_id)
        if live is not None:
            raise ValueError(f'task {task_id!r} already has a live attempt {live!r}')
        attempt = AttemptId(serial=self._bump(), task_id=task_id)
        self._states[attempt] = origin.initial_state
        self._current[task_id] = attempt
        if origin.initial_state is AttemptState.SEALED:
            self._sealed_before.add(attempt)
        return attempt

    def current(self, task_id: str) -> AttemptId | None:
        return self._current.get(task_id)

    def state(self, attempt: AttemptId) -> AttemptState:
        try:
            return self._states[attempt]
        except KeyError:
            raise KeyError(f'attempt {attempt!r} was never issued by this register') from None

    def seal(self, attempt: AttemptId) -> None:
        self._transition(attempt, AttemptState.SEALED)

    def work(self, attempt: AttemptId) -> None:
        self._transition(attempt, AttemptState.WORKING)

    def end(self, attempt: AttemptId) -> None:
        self._transition(attempt, AttemptState.ENDED)

    def resubmitted_since(self, attempt: AttemptId, moment: int) -> bool:
        self.state(attempt)
        return self._last_resubmission.get(attempt, -1) > moment

    async def wait_for_change(self, after: int) -> int:
        while self._moment <= after:
            changed = self._changed
            await changed.wait()
        return self._moment

    def _transition(self, attempt: AttemptId, target: AttemptState) -> None:
        state = self.state(attempt)
        if state is AttemptState.ENDED:
            raise ValueError(f'attempt {attempt!r} is {state.value}; it cannot become {target.value}')
        if state is target:
            return
        moment = self._bump()
        self._states[attempt] = target
        if target is AttemptState.SEALED:
            if attempt in self._sealed_before:
                self._last_resubmission[attempt] = moment
            self._sealed_before.add(attempt)
        elif target is AttemptState.ENDED:
            del self._current[attempt.task_id]

    def _bump(self) -> int:
        self._moment += 1
        changed, self._changed = self._changed, asyncio.Event()
        changed.set()
        return self._moment


def note_request_opened(register: AttemptRegister, task_id: str, holder: RequestHolder) -> None:
    """A live merge request for *task_id* seals its attempt, or creates a sealed one for a holder no workflow runs."""
    live = register.current(task_id)
    if live is not None:
        register.seal(live)
        return
    origin = _ORIGIN_OF_HOLDER.get(holder)
    if origin is not None:
        register.create(task_id, origin)
    elif holder is RequestHolder.WORKFLOW:
        logger.warning('Task %s opened a merge request from a workflow with no live attempt', task_id)


def note_request_closed(register: AttemptRegister, task_id: str, *, has_workflow: bool) -> None:
    """An answered merge request for *task_id* makes its sealed attempt work again, or ends it with no workflow to work."""
    live = register.current(task_id)
    if live is None:
        return
    if not has_workflow:
        register.end(live)
    elif register.state(live) is AttemptState.SEALED:
        register.work(live)


class MergeRequestListener(Protocol):
    def merge_request_opened(self, task_id: str) -> None: ...

    def merge_request_closed(self, task_id: str) -> None: ...


@dataclass(frozen=True)
class MergeRequestAttempts:
    """An in-flight merge registry observer that tells the scheduler current at call time (PRD 5.2)."""

    scheduler: Callable[[], MergeRequestListener]

    def entry_opened(self, task_id: str) -> None:
        self.scheduler().merge_request_opened(task_id)

    def entry_closed(self, task_id: str) -> None:
        self.scheduler().merge_request_closed(task_id)
