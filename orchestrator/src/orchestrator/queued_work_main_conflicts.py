"""Which pending tasks are offered only ordinary starts because their own
commits conflict with main alone (plans/start-on-queued-work-prd.md 5.4).

A start on queued work refused as ``replay_conflicts`` may have met a conflict
with the unlanded work it was built on, which another holder set may avoid, or
with main itself, which none avoids.  At the refusal the launch asks
:meth:`MainConflicts.note_replay_conflict`, which probes the branch's own
commits on main; ``main_replay_conflict.py::probe_main_replay`` says what that
replay carries.  A confirmed conflict is recorded durably and suppresses every
speculative start of the task (:meth:`MainConflicts.suppressing`); its
ordinary starts are untouched.

:meth:`MainConflicts.refresh` keeps each suppression honest at the scheduler's
read phase.  It lifts a suppression whose window has lapsed
(``early_start.main_conflict_retry_secs`` after the refusal that confirmed it),
re-checks the verdict's inputs at most once per ``early_start.settle_poll_secs``,
and re-probes only when one moved.  A re-probe that is clean or finds no branch
lifts it; one that still conflicts keeps the original window; an unknown keeps
the suppression until the next check.  A lift is reported to ``on_lift``, so
the scheduler forgets the refusals it remembered under the old inputs.  A lift
drops only the record of the verdict lifted: a verdict a concurrent refusal
confirmed meanwhile keeps its record and its suppression.

Each degradation of the durable store reaches its reader.  The
``early_start_main_conflict`` event says whether its verdict was ``recorded``,
since one kept in memory only is lost at a restart, and :attr:`MainConflicts.ledger_load`
says how this start loaded the ledger: not yet, failed (retried at the next
refresh), loaded with the branches whose record was unreadable, or no checkout.

INV-15 (a), restored (plans/start-on-queued-work-prd.md 5.5): the verdicts are
restored from the main-replay-conflict ledger
(``main_replay_conflict.py::MainReplayConflictLedger``), loaded at the first
refresh after a start, after the records of deleted branches are pruned.  A
root that is not a git checkout (no ``.git``) holds no ledger and loads empty,
without running git; that is logged once and read as
:attr:`LedgerLoadState.NO_CHECKOUT`.

INV-15 (c), dropped: each verdict's last-checked time is dropped at a restart,
so every suppressed task is re-checked at the first refresh after it (PRD 5.8,
restart row "Confirmed replay conflicts on main").  Owner: task 11063, the
scheduler's register of restart-surviving state, which lists each plan's
declared drops (PRD section 11, seam row for tasks 11062/11063).

The scheduler owns the only instance.  This module never imports the
scheduler, the harness or git_ops: the event sink and the lift callback are
injected, and so is the git runner, by default ``git_runner.py::spawn_git``.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from orchestrator.branch_stack import StackBaseLedger
from orchestrator.event_store import EventType
from orchestrator.git_runner import spawn_git
from orchestrator.main_replay_conflict import (
    MAX_PROBED_COMMITS,
    InputsCheck,
    MainReplayConflict,
    MainReplayConflictLedger,
    ProbeAnswer,
    ProbeClean,
    ProbeNoBranch,
    inputs_moved,
    probe_main_replay,
)
from orchestrator.ref_ledger import GitRunner

logger = logging.getLogger(__name__)

#: Writes one run event: ``(event_type, task_id, data)``.
EmitEvent = Callable[[EventType, str, dict[str, object]], object]


class LiftReason(StrEnum):
    RESOLVED = 'resolved'
    BRANCH_GONE = 'branch_gone'
    WINDOW_ELAPSED = 'window_elapsed'


class LedgerLoadState(StrEnum):
    NOT_YET = 'not_yet'
    FAILED = 'failed'
    LOADED = 'loaded'
    NO_CHECKOUT = 'no_checkout'


@dataclass(frozen=True)
class LedgerLoad:
    """How this start loaded the ledger.  *unreadable* names the branches whose
    record restored nothing because it did not read as a verdict; *detail*
    says why the last load FAILED."""

    state: LedgerLoadState
    unreadable: tuple[str, ...] = ()
    detail: str = ''


@dataclass(frozen=True)
class _Entry:
    verdict: MainReplayConflict
    #: Monotonic time of the last input check; None until the first one.
    last_checked: float | None = None


class MainConflicts:
    """The suppressed tasks, each with the verdict that confirmed it."""

    def __init__(
        self, *, repo_root: Path, branch_prefix: str, main_ref: str,
        emit: EmitEvent, on_lift: Callable[[str], object], run: GitRunner = spawn_git,
    ) -> None:
        self._repo_root = repo_root
        self._branch_prefix = branch_prefix
        self._main_ref = main_ref
        self._run = run
        self._emit = emit
        self._on_lift = on_lift
        self._ledger = MainReplayConflictLedger(repo_root, run)
        self._stack_bases = StackBaseLedger(repo_root, run)
        self._entries: dict[str, _Entry] = {}
        self._load = LedgerLoad(LedgerLoadState.NOT_YET)

    @property
    def ledger_load(self) -> LedgerLoad:
        return self._load

    def verdict(self, task_id: str) -> MainReplayConflict | None:
        """The verdict held for *task_id*, whether or not its window has lapsed."""
        entry = self._entries.get(task_id)
        return entry.verdict if entry is not None else None

    def suppressing(
        self, task_id: str, *, wall_now: float, retry_secs: float,
    ) -> MainReplayConflict | None:
        """The verdict that offers *task_id* only ordinary starts at *wall_now*, if any."""
        verdict = self.verdict(task_id)
        if verdict is None or wall_now >= verdict.confirmed_at + retry_secs:
            return None
        return verdict

    async def note_replay_conflict(
        self, task_id: str, *, wall_now: float, retry_secs: float,
    ) -> None:
        """*task_id*'s start was refused as replay_conflicts: suppress it if its own
        commits conflict with main alone.  Anything short of a verdict changes
        nothing.  Never raises."""
        try:
            probed = await self._probe(task_id, confirmed_at=wall_now)
            if not isinstance(probed, MainReplayConflict):
                logger.info(
                    'Task %s replay conflict is not confirmed on main alone: %s', task_id, probed,
                )
                return
            self._entries[task_id] = _Entry(probed)
            recorded = await self._record(task_id, probed)
            self._emit(EventType.early_start_main_conflict, task_id, {
                'tip': probed.tip, 'record_base': probed.record_base,
                'upstream': probed.upstream, 'main': probed.main, 'commit': probed.commit,
                'paths': list(probed.paths), 'retry_at': probed.confirmed_at + retry_secs,
                'recorded': recorded,
            })
        except Exception:
            logger.exception('Could not probe task %s on main alone', task_id)

    async def refresh(
        self, pending: Iterable[str], *,
        now: float, wall_now: float, poll_secs: float, retry_secs: float,
    ) -> None:
        """Lift, re-check or keep the suppression of each of *pending*.  *now* is
        the monotonic clock of the poll; *wall_now* the epoch clock of the
        window.  Never raises."""
        if self._load.state in (LedgerLoadState.NOT_YET, LedgerLoadState.FAILED):
            self._load = await self._load_ledger()
        for task_id in sorted(set(pending) & set(self._entries)):
            try:
                await self._refresh_one(
                    task_id, now=now, wall_now=wall_now, poll_secs=poll_secs,
                    retry_secs=retry_secs,
                )
            except Exception:
                logger.exception('Could not refresh task %s conflict with main alone', task_id)

    async def _load_ledger(self) -> LedgerLoad:
        if not (self._repo_root / '.git').exists():
            logger.info(
                '%s is not a git checkout, so no conflict with main alone is restored',
                self._repo_root,
            )
            return LedgerLoad(LedgerLoadState.NO_CHECKOUT)
        try:
            await self._ledger.prune_orphans()
            read = await self._ledger.read_all()
        except Exception as exc:
            logger.warning(
                'Could not load the main replay conflict ledger; retrying at the next refresh: %s',
                exc,
            )
            return LedgerLoad(LedgerLoadState.FAILED, detail=str(exc))
        for branch, verdict in read.verdicts.items():
            if branch.startswith(self._branch_prefix):
                self._entries.setdefault(branch.removeprefix(self._branch_prefix), _Entry(verdict))
        return LedgerLoad(LedgerLoadState.LOADED, unreadable=read.unreadable)

    async def _refresh_one(
        self, task_id: str, *, now: float, wall_now: float, poll_secs: float, retry_secs: float,
    ) -> None:
        entry = self._entries[task_id]
        verdict = entry.verdict
        if wall_now >= verdict.confirmed_at + retry_secs:
            await self._lift(task_id, verdict, LiftReason.WINDOW_ELAPSED)
            return
        if entry.last_checked is not None and now - entry.last_checked < poll_secs:
            return
        check = await inputs_moved(
            self._run, self._repo_root, verdict, ledger=self._stack_bases, main_ref=self._main_ref,
        )
        probed = (
            await self._probe(task_id, confirmed_at=verdict.confirmed_at)
            if check is InputsCheck.MOVED else None
        )
        current = self._entries.get(task_id)
        if current is None or current.verdict is not verdict:
            return
        if isinstance(probed, ProbeClean):
            await self._lift(task_id, verdict, LiftReason.RESOLVED)
        elif isinstance(probed, ProbeNoBranch):
            await self._lift(task_id, verdict, LiftReason.BRANCH_GONE)
        elif isinstance(probed, MainReplayConflict):
            self._entries[task_id] = _Entry(probed, now)
            await self._record(task_id, probed)
        else:
            self._entries[task_id] = _Entry(verdict, now)

    async def _probe(self, task_id: str, *, confirmed_at: float) -> ProbeAnswer:
        return await probe_main_replay(
            self._run, self._repo_root, branch=f'{self._branch_prefix}{task_id}',
            main_ref=self._main_ref, ledger=self._stack_bases,
            max_commits=MAX_PROBED_COMMITS, now=confirmed_at,
        )

    async def _record(self, task_id: str, verdict: MainReplayConflict) -> bool:
        recorded = await self._ledger.record(verdict)
        if not recorded:
            logger.warning(
                'Task %s conflict with main alone is kept in memory only, so a restart loses it',
                task_id,
            )
        return recorded

    async def _lift(self, task_id: str, verdict: MainReplayConflict, reason: LiftReason) -> None:
        self._entries.pop(task_id, None)
        await self._ledger.forget(verdict)
        if task_id in self._entries:
            logger.info(
                'Task %s was confirmed again to conflict with main alone while its %s lift ran',
                task_id, reason.value,
            )
            return
        logger.info('Task %s no longer conflicts with main alone: %s', task_id, reason.value)
        self._emit(EventType.early_start_main_conflict_lifted, task_id, {
            'reason': reason.value, 'tip': verdict.tip, 'main': verdict.main,
        })
        self._on_lift(task_id)
