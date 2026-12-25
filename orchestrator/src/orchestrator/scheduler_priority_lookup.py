"""What ``Scheduler.task_priority`` answers from between ticks.

The last-written base tiers and pin reach, read once at construction, and the
lookup's own pin map, kept apart from the tick's override snapshot.
"""
from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
from collections.abc import Callable, Mapping
from pathlib import Path

from shared.pin_vocab import OverrideSource
from shared.scheduler_overrides import OverrideRow, OverrideStore
from shared.scheduler_state import MalformedSnapshotError, SchedulerStateSnapshot

from orchestrator.pinned_tier import PinReach
from orchestrator.task_priority import PINNED, TaskPriority

logger = logging.getLogger(__name__)

PAUSED_PIN_REFRESH_SECS = 60.0


def stored_pin_order(order: int | None) -> int:
    """A stored pin's order: a pin with no stored order counts as 0."""
    return 0 if order is None else order


@dataclasses.dataclass(frozen=True)
class LastWritten:
    """The base tiers and pin reach the last-written scheduler_state.json recorded."""

    base_tiers: Mapping[str, str] = dataclasses.field(default_factory=dict)
    pin_reach: PinReach = dataclasses.field(default_factory=PinReach.empty)


def read_last_written(path: Path | None) -> LastWritten:
    """The base tiers and pin reach in the scheduler_state.json at *path*; empty when there are none. Never raises.

    The pin reach's own orders come from the snapshot's stored pins
    (``pin_queue``, each at its :func:`stored_pin_order`), so the restored
    reach tells an inherited pin from the task's own. A snapshot an older
    producer wrote has no ``base_tiers``: its ``effective_priorities`` minus
    the ``PINNED`` entries, which name no base tier, stand in.
    """
    if path is None:
        return LastWritten()
    try:
        snapshot = SchedulerStateSnapshot.from_json(json.loads(path.read_bytes()))
    except FileNotFoundError:
        return LastWritten()
    except (OSError, ValueError, MalformedSnapshotError) as exc:
        logger.warning('read_last_written: %s: %s; starting with no tiers and no pin reach', path, exc)
        return LastWritten()
    base_tiers = dict(snapshot.base_tiers) or {
        task_id: tier for task_id, tier in snapshot.effective_priorities.items() if tier != PINNED
    }
    return LastWritten(
        base_tiers=base_tiers,
        pin_reach=PinReach(
            orders=dict(snapshot.pin_orders),
            own={entry.task_id: stored_pin_order(entry.order) for entry in snapshot.pin_queue},
        ),
    )


@dataclasses.dataclass(frozen=True)
class PinsInForce:
    """Each pinned task's pin order, and which of those pins an owner other than the operator holds."""

    orders: Mapping[str, int]
    automatic: frozenset[str]

    @classmethod
    def from_rows(cls, rows: Mapping[str, OverrideRow]) -> PinsInForce:
        """The pins in *rows*, each at its :func:`stored_pin_order`."""
        pinned = {task_id: row for task_id, row in rows.items() if row.pinned}
        return cls(
            orders={task_id: stored_pin_order(row.pin_order) for task_id, row in pinned.items()},
            automatic=frozenset(
                task_id for task_id, row in pinned.items()
                if row.source is not OverrideSource.OPERATOR
            ),
        )


def combine_priority(
    task_id: str, base_tier: str | None, pins: PinsInForce | None, inherited: int | None = None,
) -> TaskPriority:
    """*task_id*'s priority from its base tier, the pins in force and the pin it inherits.

    *pins* ``None`` means pins unknown. *inherited* is the order *task_id*
    has from a pinned dependent (plans/priority-at-later-gates-prd.md D6);
    the smaller of it and the task's own pin order sets the order. Only the
    task's own pin makes ``pinned`` true, and ``automatic_pin`` is true only
    when the task's own automatic pin is what sets the order. The one place a
    base tier is combined with pins.
    """
    own = None if pins is None else pins.orders.get(task_id)
    orders = [order for order in (own, inherited) if order is not None]
    pinned = None if pins is None else own is not None
    if not orders:
        return TaskPriority(tier=base_tier, pinned=pinned, base_tier=base_tier)
    return TaskPriority(
        tier=PINNED, pinned=pinned, base_tier=base_tier, pin_order=min(orders),
        automatic_pin=(
            pins is not None and own is not None and task_id in pins.automatic
            and (inherited is None or own <= inherited)
        ),
    )


class LookupPins:
    """The lookup's own pins in force, ``None`` while unknown.

    *current_store* is asked for the override store at every read, so the
    scheduler's own attribute stays its one owner.
    """

    def __init__(
        self,
        current_store: Callable[[], OverrideStore | None],
        project_root: str,
        *,
        clock: Callable[[], float],
    ) -> None:
        self._current_store = current_store
        self._project_root = project_root
        self._clock = clock
        self._pins: PinsInForce | None = None
        self._read_at = clock()
        store = current_store()
        if store is not None:
            try:
                self._pins = PinsInForce.from_rows(store.get_overrides(project_root))
            except Exception:
                logger.warning(
                    'LookupPins: reading overrides for %s failed; pins unknown',
                    project_root, exc_info=True,
                )

    def adopt(self, rows: Mapping[str, OverrideRow]) -> None:
        if self._current_store() is not None:
            self._pins = PinsInForce.from_rows(rows)

    async def refresh_if_due(self) -> None:
        """Re-read the store off the event loop, at most once a :data:`PAUSED_PIN_REFRESH_SECS`. Never raises."""
        store = self._current_store()
        now = self._clock()
        if store is None or now - self._read_at < PAUSED_PIN_REFRESH_SECS:
            return
        self._read_at = now
        try:
            rows = await asyncio.to_thread(store.get_overrides, self._project_root)
        except Exception:
            logger.warning(
                'LookupPins: re-reading overrides for %s failed; keeping the last pins',
                self._project_root, exc_info=True,
            )
            return
        self._pins = PinsInForce.from_rows(rows)

    def priority(self, task_id: str, base_tier: str | None, inherited: int | None = None) -> TaskPriority:
        return combine_priority(task_id, base_tier, self._pins, inherited)
