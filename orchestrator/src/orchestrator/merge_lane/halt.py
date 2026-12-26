"""The merge lane's halt state: lane halts and their owners, the operator halt, and the restart drain's :class:`AdmissionHalt`.

``SpeculativeMergeWorker`` composes one :class:`HaltState`, handing it the
lane tuple, the callback that wakes its merger and its clock.  A lane halt
reports its :class:`HaltKind`, so a caller tells a sanctioned operator halt
(recorded as an :class:`OperatorHalt`) from an orphaned, ownerless one.  The
operator halt is kept in an :class:`OperatorHaltStore`, so a restarted lane
starts halted under the same record until ``unhalt_merge_queue`` lifts it.
"""
from __future__ import annotations

import asyncio
import dataclasses
import enum
import logging
import time
from collections.abc import Callable, Mapping
from typing import Protocol

logger = logging.getLogger('orchestrator.merge_lane')


@dataclasses.dataclass(frozen=True)
class AdmissionHalt:
    """The restart drain's admission halt: why, who holds it, and since when
    admission stopped, ``since_ts`` being kept across a re-halt while halted."""

    reason: str
    holder: str | None
    since_ts: float

    def to_wire(self) -> dict[str, str | float | None]:
        return {'reason': self.reason, 'holder': self.holder, 'since_ts': self.since_ts}


OPERATOR_TOOL_HOLDER = 'halt_merge_queue'
"""The holder the ``halt_merge_queue`` tool stamps on the operator halt it raises."""


class HaltKind(enum.StrEnum):
    """Why the merge lane is halted, as read by :attr:`HaltState.lane_halt_kind`."""

    ESCALATION = 'escalation'
    """An escalation id is registered as the lane halt's owner; resolving it
    lifts the halt.  The kind reads the owner POINTER only: if that record is
    no longer pending, or is missing, the halt is an orphan too, and
    ``unhalt_merge_queue`` lifts it."""

    OPERATOR = 'operator'
    """The operator halt is in force: ownerless by design and lifted by
    ``unhalt_merge_queue``.  The ``halt_merge_queue`` tool raises it (holder
    :data:`OPERATOR_TOOL_HOLDER`); so does the post-merge cross-check
    divergence hook (holder ``None``; its reason names the divergence, and it
    files its own escalation)."""

    UNOWNED = 'unowned'
    """A lane halt with neither an owning escalation nor an operator halt: the
    orphan anomaly."""


@dataclasses.dataclass(frozen=True)
class OperatorHalt:
    """The operator halt: why, who raised it, and since when, ``since_ts``
    being kept across a re-raise while it is in force (as :class:`AdmissionHalt`)."""

    reason: str
    holder: str | None
    since_ts: float

    def to_wire(self) -> dict[str, str | float | None]:
        return {'reason': self.reason, 'holder': self.holder, 'since_ts': self.since_ts}

    @classmethod
    def from_wire(cls, row: Mapping[str, object]) -> OperatorHalt:
        """The inverse of :meth:`to_wire`.

        Raises ValueError naming the first field that is missing or of the
        wrong type.
        """
        for field in ('reason', 'holder', 'since_ts'):
            if field not in row:
                raise ValueError(f'operator halt record has no {field!r} field')
        reason, holder, since_ts = row['reason'], row['holder'], row['since_ts']
        if not isinstance(reason, str):
            raise ValueError(f'operator halt field reason={reason!r} is not a str')
        if holder is not None and not isinstance(holder, str):
            raise ValueError(f'operator halt field holder={holder!r} is not a str or None')
        if isinstance(since_ts, bool) or not isinstance(since_ts, int | float):
            raise ValueError(f'operator halt field since_ts={since_ts!r} is not a number')
        return cls(reason, holder, float(since_ts))


class OperatorHaltStore(Protocol):
    """Where the operator halt is kept across a restart."""

    def load(self) -> OperatorHalt | None: ...

    def save(self, halt: OperatorHalt | None) -> None: ...


class _UnkeptOperatorHalt:
    """The store a lane without durable state gets: it keeps nothing."""

    def load(self) -> OperatorHalt | None:
        return None

    def save(self, halt: OperatorHalt | None) -> None:
        pass


UNKEPT_OPERATOR_HALT: OperatorHaltStore = _UnkeptOperatorHalt()


class HaltState:
    """Per-lane halt state and the operator halt.

    Each lane has an independent asyncio.Event (set = not halted; cleared =
    halted) and an optional owner esc_id.  The operator halt is one
    :class:`OperatorHalt` record, or ``None`` when not in force; *now* stamps
    its ``since_ts``, and *operator_halt_store* keeps it: a record it holds
    at construction is in force from the start, every lane halted and none
    owned.  Legacy all-lanes methods (halt_for_wip, unhalt_all_lanes, …) are
    preserved as backward-compatible shims.
    """

    def __init__(
        self,
        lanes: tuple[str, ...],
        *,
        on_resume: Callable[[], None],
        now: Callable[[], float] = time.time,
        operator_halt_store: OperatorHaltStore = UNKEPT_OPERATOR_HALT,
    ) -> None:
        self._lanes = lanes
        self._on_resume = on_resume
        self._now = now
        self._operator_halt_store = operator_halt_store
        self._lane_halt = {ln: asyncio.Event() for ln in lanes}
        for ln in lanes:
            self._lane_halt[ln].set()
        self._lane_halt_owner: dict[str, str | None] = {ln: None for ln in lanes}
        self._operator_halt: OperatorHalt | None = operator_halt_store.load()
        if self._operator_halt is not None:
            self._restore_operator_halt(self._operator_halt)

    def _restore_operator_halt(self, kept: OperatorHalt) -> None:
        logger.warning(
            'Merge queue operator halt restored across a restart: %s'
            ' (holder=%r, since_ts=%s)', kept.reason, kept.holder, kept.since_ts,
        )
        for lane in self._lanes:
            self._lane_halt[lane].clear()

    # ── per-lane public API ────────────────────────────────────────────────

    def halt_lane(self, lane: str, reason: str, *, owner_esc_id: str | None = None) -> None:
        """Halt a specific lane."""
        logger.warning('Merge queue lane %r halted: %s', lane, reason)
        self._lane_halt[lane].clear()
        if owner_esc_id is not None:
            self._lane_halt_owner[lane] = owner_esc_id

    def unhalt_lane(self, lane: str, reason: str | None = None) -> None:
        """Resume a specific lane."""
        logger.info(
            'Merge queue lane %r un-halted%s',
            lane,
            f' ({reason})' if reason else '',
        )
        self._lane_halt[lane].set()
        self._lane_halt_owner[lane] = None
        self._on_resume()

    def is_lane_halted(self, lane: str) -> bool:
        """True iff the given lane is currently halted."""
        return not self._lane_halt[lane].is_set()

    # ── per-lane owner API ─────────────────────────────────────────────────

    def set_lane_halt_owner(self, lane: str, esc_id: str) -> None:
        """Register the escalation that owns the halt on *lane*.

        Asserts no different owner is already set (mirrors ``set_halt_owner``
        single-owner invariant).
        """
        current = self._lane_halt_owner[lane]
        assert current is None or current == esc_id, (
            f'lane {lane!r} halt owner already set to {current!r}, '
            f'refusing to overwrite with {esc_id!r}'
        )
        self._lane_halt_owner[lane] = esc_id

    def lane_owned_by(self, esc_id: str) -> str | None:
        """Return the lane owned by *esc_id*, or None."""
        for lane, owner in self._lane_halt_owner.items():
            if owner == esc_id:
                return lane
        return None

    def unhalt_lanes_owned_by(self, esc_id: str, reason: str | None = None) -> list[str]:
        """Un-halt every lane owned by *esc_id*.  Returns list of lanes resumed."""
        resumed = []
        for lane in self._lanes:
            if self._lane_halt_owner.get(lane) == esc_id:
                # Call lane halt setter directly to avoid double-signal; signal once after.
                self._lane_halt[lane].set()
                self._lane_halt_owner[lane] = None
                logger.info('Merge queue lane %r un-halted (owner %r resolved)', lane, esc_id)
                resumed.append(lane)
        if resumed:
            self._on_resume()
        return resumed

    # ── legacy all-lanes shims (backward-compatible) ──────────────────────

    def halt_for_wip(self, reason: str) -> None:
        """Halt the merge queue due to a WIP conflict (all lanes)."""
        logger.warning('Merge queue halted for WIP: %s', reason)
        for lane in self._lanes:
            self._lane_halt[lane].clear()
            self._lane_halt_owner[lane] = None

    def operator_halt(self, reason: str, *, holder: str | None = None) -> None:
        """Operator-initiated halt: stop the merger AND abort the in-flight verify.

        Backs the ``halt_merge_queue`` escalation tool.  Unlike
        :meth:`halt_for_wip` (the automatic WIP-conflict halt, which intentionally
        lets the verifier keep draining the items behind it), this ALSO raises the
        dedicated operator-halt signal, read through :meth:`is_operator_halted`.
        The verifier's abort-poll loop and verifier-loop top check it: the
        in-flight verify is cancelled (killing its subprocess via the existing
        CancelledError seam) and its merge is re-queued so it re-verifies after
        un-halt — the waiter's future is left pending and per-task retry
        counters are untouched (a halt is not a failure).

        Halts every lane with no owner (like ``halt_for_wip``), so
        ``is_wip_halted`` reports True and ``halt_owner_esc_id`` is None; the
        existing ``unhalt_merge_queue`` / ``force_unhalt_merge_queue`` path
        (→ ``unhalt_all_lanes``, which clears that signal) cleanly reverses
        it without tripping the active-owner refusal.  Synchronous: the verify
        abort happens asynchronously in the verifier within one
        ``VERIFY_ABANDON_POLL_SECS`` interval.

        The halt is recorded as an :class:`OperatorHalt` naming *reason* and
        *holder*, and kept in the operator-halt store; a re-raise while one is
        in force takes the new reason and holder but keeps ``since_ts``.
        """
        logger.warning('Merge queue operator-halted: %s', reason)
        current = self._operator_halt
        if current is None:
            self._operator_halt = OperatorHalt(reason, holder, self._now())
        else:
            self._operator_halt = dataclasses.replace(current, reason=reason, holder=holder)
        self._operator_halt_store.save(self._operator_halt)
        for lane in self._lanes:
            self._lane_halt[lane].clear()
            self._lane_halt_owner[lane] = None

    def set_halt_owner(self, esc_id: str) -> None:
        """Register the escalation that owns the current halt.

        The workflow calls this right after submitting its halt-triggering
        escalation.  Sets the owner on all currently-halted lanes.
        Asserts no owner is already set — a double-register indicates a
        double-halt bug that should fail loudly.
        """
        current = self.halt_owner_esc_id
        assert current is None, (
            f'halt owner already set to {current!r}, '
            f'refusing to overwrite with {esc_id!r}'
        )
        halted = [ln for ln in self._lanes if not self._lane_halt[ln].is_set()]
        assert halted, (
            f'set_halt_owner({esc_id!r}) called when no lane is halted — '
            'halt must be active before registering an owner'
        )
        for lane in halted:
            self._lane_halt_owner[lane] = esc_id

    def is_halt_owner(self, esc_id: str) -> bool:
        """True iff esc_id owns any currently-halted lane."""
        for lane in self._lanes:
            if (not self._lane_halt[lane].is_set()
                    and self._lane_halt_owner.get(lane) == esc_id):
                return True
        return False

    def unhalt_all_lanes(self, reason: str | None = None) -> None:
        """Resume ALL lanes unconditionally, clearing every owner.

        This is the global 'resume-all' backstop — e.g. operator
        ``force_unhalt_merge_queue`` or a signal that all active halts should
        be cleared regardless of which escalation owned them.
        """
        logger.info(
            'Merge queue: all lanes un-halted%s',
            f' ({reason})' if reason else '',
        )
        for lane in self._lanes:
            self._lane_halt[lane].set()
            self._lane_halt_owner[lane] = None
        # Also clear any operator halt — this global resume-all backstop (reached
        # via unhalt_wip ← force_unhalt_merge_queue ← unhalt_merge_queue) is the
        # reversal path for operator_halt().
        self._operator_halt = None
        self._operator_halt_store.save(None)
        self._on_resume()

    def release_lanes_for_shutdown(self) -> None:
        """Make every lane runnable so a stopping merger never waits on a halt.

        Owners and the operator halt are left as they are, and the merger is
        not woken: shutdown has its own signal.
        """
        for lane in self._lanes:
            self._lane_halt[lane].set()

    @property
    def is_wip_halted(self) -> bool:
        """True iff at least one lane is halted."""
        return any(not self._lane_halt[ln].is_set() for ln in self._lanes)

    @property
    def is_operator_halted(self) -> bool:
        """True iff :meth:`operator_halt` is in force, the one halt that aborts a verify."""
        return self._operator_halt is not None

    @property
    def operator_halt_record(self) -> OperatorHalt | None:
        """The operator halt in force, or None."""
        return self._operator_halt

    @property
    def lane_halt_kind(self) -> HaltKind | None:
        """Why the lane is halted, or None when no lane is.

        ESCALATION when an escalation owns a halted lane, else OPERATOR when
        the operator halt is in force, else UNOWNED.  Precedence follows what
        lifts the halt: resolving an owner calls ``unhalt_wip``, which clears
        everything.
        """
        if not self.is_wip_halted:
            return None
        if self.halt_owner_esc_id is not None:
            return HaltKind.ESCALATION
        if self._operator_halt is not None:
            return HaltKind.OPERATOR
        return HaltKind.UNOWNED

    @property
    def halt_owner_esc_id(self) -> str | None:
        """Owner of any currently-halted lane, or None."""
        for lane in self._lanes:
            if not self._lane_halt[lane].is_set():
                owner = self._lane_halt_owner.get(lane)
                if owner is not None:
                    return owner
        return None
