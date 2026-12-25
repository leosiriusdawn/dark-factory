"""What Scheduler.task_priority answers from between ticks (task 9933)."""
from __future__ import annotations

import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from shared.pin_vocab import OverrideSource
from shared.scheduler_overrides import OverrideRow, OverrideStore
from shared.scheduler_state import PinQueueEntry, SchedulerStateSnapshot

from orchestrator.scheduler_priority_lookup import (
    PAUSED_PIN_REFRESH_SECS,
    LookupPins,
    PinsInForce,
    combine_priority,
    read_last_written,
)
from orchestrator.task_priority import PINNED, TaskPriority


def _no_store() -> OverrideStore | None:
    return None


def _row(
    *, pinned: bool, pin_order: int | None = None, source: OverrideSource = OverrideSource.OPERATOR,
) -> OverrideRow:
    return OverrideRow(
        boost_tier=None, pinned=pinned, pin_order=pin_order, reserve_now=False,
        ttl_until=None, source=source,
    )


def _operator_and_watchdog_pins(store: OverrideStore, project_root: str) -> None:
    store.set_override(project_root, 'P', pinned=True)
    store.create_watchdog_pin(
        project_root, 'W', ttl_until=datetime.now(UTC) + timedelta(days=1),
    )


class _CountingStore(OverrideStore):
    reads = 0

    def get_overrides(self, project_root: str) -> dict[str, OverrideRow]:
        self.reads += 1
        return super().get_overrides(project_root)


class _BrokenStore(OverrideStore):
    def get_overrides(self, project_root: str) -> dict[str, OverrideRow]:
        raise OSError('store unreachable')


def _warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.levelno == logging.WARNING]


class TestReadLastWritten:
    """The start-up read of scheduler_state.json: base tiers and the last tick's pin reach (PRD 6.2)."""

    def test_no_path_reads_nothing(self) -> None:
        last = read_last_written(None)
        assert last.base_tiers == {}
        assert last.pin_reach.orders == {}

    def test_a_missing_file_reads_nothing_silently(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        caplog.set_level(logging.WARNING)

        last = read_last_written(tmp_path / 'absent.json')

        assert last.base_tiers == {}
        assert last.pin_reach.orders == {}
        assert _warnings(caplog) == []

    @pytest.mark.parametrize('content', [
        b'not json {',
        b'{"effective_priorities": ["not", "a", "map"]}',
        b'{"effective_priorities": {"P": "\xff"}}',
        b'{"effective_priorities": ' + b'1' * 5000 + b'}',
        b'{"pin_orders": {"A": "two"}}',
    ])
    def test_an_unreadable_snapshot_reads_nothing_and_warns(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture, content: bytes,
    ) -> None:
        path = tmp_path / 'scheduler_state.json'
        path.write_bytes(content)
        caplog.set_level(logging.WARNING)

        last = read_last_written(path)

        assert last.base_tiers == {}
        assert last.pin_reach.orders == {}
        assert len(_warnings(caplog)) == 1

    def test_base_tiers_and_the_pin_reach_are_restored(self, tmp_path: Path) -> None:
        path = tmp_path / 'scheduler_state.json'
        path.write_text(json.dumps(SchedulerStateSnapshot(
            effective_priorities={'A': PINNED, 'B': PINNED, 'Q': 'low'},
            pin_orders={'A': 2, 'B': 2},
            base_tiers={'A': 'low', 'B': 'polish', 'Q': 'low'},
            pin_queue=(PinQueueEntry(task_id='B', order=2),),
        ).to_json()))

        last = read_last_written(path)

        assert last.base_tiers == {'A': 'low', 'B': 'polish', 'Q': 'low'}
        assert last.pin_reach.inherited('A') == 2
        assert last.pin_reach.inherited('B') is None
        assert last.pin_reach.inherited('Q') is None

    def test_a_stored_pin_with_no_order_counts_as_zero(self, tmp_path: Path) -> None:
        path = tmp_path / 'scheduler_state.json'
        path.write_text(json.dumps(SchedulerStateSnapshot(
            effective_priorities={'A': PINNED, 'B': PINNED},
            pin_orders={'A': 0, 'B': 0},
            base_tiers={'A': 'low', 'B': 'low'},
            pin_queue=(PinQueueEntry(task_id='B', order=None),),
        ).to_json()))

        last = read_last_written(path)

        assert last.pin_reach.inherited('B') is None
        assert last.pin_reach.inherited('A') == 0

    def test_an_older_snapshot_restores_base_tiers_from_effective_priorities(self, tmp_path: Path) -> None:
        path = tmp_path / 'scheduler_state.json'
        path.write_text(json.dumps(SchedulerStateSnapshot(
            effective_priorities={'P': PINNED, 'Q': 'low'},
        ).to_json()))

        last = read_last_written(path)

        assert last.base_tiers == {'Q': 'low'}
        assert last.pin_reach.orders == {}


class TestPinsInForce:

    def test_every_pinned_row_maps_to_its_order(self) -> None:
        rows = {
            'P': _row(pinned=True, pin_order=3),
            'Q': _row(pinned=True, pin_order=None),
            'U': _row(pinned=False, pin_order=None),
        }

        assert PinsInForce.from_rows(rows).orders == {'P': 3, 'Q': 0}

    def test_only_pinned_rows_an_automatic_owner_holds_are_automatic(self) -> None:
        rows = {
            'P': _row(pinned=True, pin_order=1),
            'W': _row(pinned=True, pin_order=2, source=OverrideSource.STARVATION_WATCHDOG),
            'M': _row(pinned=True, pin_order=0, source=OverrideSource.MAIN_HEALTH_FIX),
            'U': _row(pinned=False, source=OverrideSource.MAIN_HEALTH_FIX),
            'B': _row(pinned=False),
        }

        assert PinsInForce.from_rows(rows).automatic == frozenset({'W', 'M'})


class TestCombinePriority:
    """The one function that combines a base tier with pins."""

    def test_an_automatically_pinned_task_says_so(self) -> None:
        pins = PinsInForce(orders={'W': 3}, automatic=frozenset({'W'}))

        assert combine_priority('W', 'low', pins) == TaskPriority(
            tier=PINNED, pinned=True, base_tier='low', pin_order=3, automatic_pin=True,
        )

    def test_an_operator_pin_is_not_automatic(self) -> None:
        pins = PinsInForce(orders={'P': 3, 'W': 1}, automatic=frozenset({'W'}))

        assert combine_priority('P', 'low', pins) == TaskPriority(
            tier=PINNED, pinned=True, base_tier='low', pin_order=3, automatic_pin=False,
        )

    def test_an_unpinned_task_is_never_automatically_pinned(self) -> None:
        pins = PinsInForce(orders={}, automatic=frozenset({'W'}))

        assert combine_priority('W', 'low', pins).automatic_pin is False

    def test_a_task_with_a_pin_reads_pinned_with_its_order(self) -> None:
        pins = PinsInForce(orders={'P': 3}, automatic=frozenset())

        assert combine_priority('P', 'low', pins) == TaskPriority(
            tier=PINNED, pinned=True, base_tier='low', pin_order=3,
        )

    def test_a_task_without_a_pin_keeps_its_base_tier(self) -> None:
        pins = PinsInForce(orders={'P': 3}, automatic=frozenset())

        assert combine_priority('U', 'high', pins) == TaskPriority(
            tier='high', pinned=False, base_tier='high',
        )

    def test_unknown_pins_leave_pinned_unknown(self) -> None:
        assert combine_priority('U', 'high', None) == TaskPriority(
            tier='high', pinned=None, base_tier='high',
        )

    def test_an_inherited_pin_reads_pinned_with_its_order_but_not_own_pinned(self) -> None:
        pins = PinsInForce(orders={'B': 2}, automatic=frozenset())

        assert combine_priority('A', 'low', pins, inherited=2) == TaskPriority(
            tier=PINNED, pinned=False, base_tier='low', pin_order=2, automatic_pin=False,
        )

    def test_a_smaller_inherited_order_beats_the_tasks_own_pin(self) -> None:
        pins = PinsInForce(orders={'P': 5}, automatic=frozenset())

        assert combine_priority('P', 'low', pins, inherited=2) == TaskPriority(
            tier=PINNED, pinned=True, base_tier='low', pin_order=2,
        )

    def test_an_own_smaller_pin_beats_an_inherited_order(self) -> None:
        pins = PinsInForce(orders={'P': 1}, automatic=frozenset())

        assert combine_priority('P', 'low', pins, inherited=4).pin_order == 1

    def test_an_own_automatic_pin_stays_automatic_with_no_inherited_order(self) -> None:
        pins = PinsInForce(orders={'W': 7}, automatic=frozenset({'W'}))

        assert combine_priority('W', 'low', pins, inherited=None).automatic_pin is True

    def test_a_smaller_inherited_order_makes_an_automatic_pin_not_automatic(self) -> None:
        pins = PinsInForce(orders={'W': 7}, automatic=frozenset({'W'}))

        assert combine_priority('W', 'low', pins, inherited=3) == TaskPriority(
            tier=PINNED, pinned=True, base_tier='low', pin_order=3, automatic_pin=False,
        )

    def test_unknown_pins_with_an_inherited_order_read_pinned_with_pinned_unknown(self) -> None:
        assert combine_priority('A', 'low', None, inherited=2) == TaskPriority(
            tier=PINNED, pinned=None, base_tier='low', pin_order=2,
        )

    @pytest.mark.parametrize(('task_id', 'base', 'pins'), [
        ('W', 'low', PinsInForce(orders={'W': 3}, automatic=frozenset({'W'}))),
        ('P', 'low', PinsInForce(orders={'P': 3}, automatic=frozenset())),
        ('U', 'high', PinsInForce(orders={'P': 3}, automatic=frozenset())),
        ('U', 'high', None),
    ])
    def test_no_inherited_order_leaves_every_answer_unchanged(
        self, task_id: str, base: str, pins: PinsInForce | None,
    ) -> None:
        assert combine_priority(task_id, base, pins, inherited=None) == combine_priority(task_id, base, pins)

    def test_lookup_pins_answers_as_combine_priority_over_its_pin_map(self, tmp_path: Path) -> None:
        store = OverrideStore(tmp_path / 'overrides.db')
        pins = LookupPins(lambda: store, str(tmp_path), clock=lambda: 0.0)
        rows = {
            'P': _row(pinned=True, pin_order=2),
            'W': _row(pinned=True, pin_order=3, source=OverrideSource.STARVATION_WATCHDOG),
            'U': _row(pinned=False),
        }
        pins.adopt(rows)

        for task_id, base in (('P', 'low'), ('W', 'low'), ('U', 'high'), ('X', None)):
            assert pins.priority(task_id, base) == combine_priority(
                task_id, base, PinsInForce.from_rows(rows),
            )


class TestLookupPins:

    def test_without_a_store_the_pin_is_unknown(self) -> None:
        pins = LookupPins(_no_store, '/project', clock=lambda: 0.0)

        assert pins.priority('X', 'low') == TaskPriority(tier='low', pinned=None, base_tier='low')

    def test_without_a_store_adopting_rows_changes_nothing(self) -> None:
        pins = LookupPins(_no_store, '/project', clock=lambda: 0.0)

        pins.adopt({'X': _row(pinned=True, pin_order=1)})

        assert pins.priority('X', 'low').pinned is None

    @pytest.mark.asyncio
    async def test_a_store_wired_after_construction_is_the_one_read(self, tmp_path: Path) -> None:
        now = [0.0]
        wired: list[OverrideStore | None] = [None]
        pins = LookupPins(lambda: wired[0], str(tmp_path), clock=lambda: now[0])
        store = OverrideStore(tmp_path / 'overrides.db')
        store.set_override(str(tmp_path), 'P', pinned=True, pin_order=2)
        wired[0] = store

        now[0] = PAUSED_PIN_REFRESH_SECS
        await pins.refresh_if_due()

        assert pins.priority('P', 'low').pin_order == 2

    def test_an_adopted_pin_answers_pinned_with_its_order(self, tmp_path: Path) -> None:
        store = OverrideStore(tmp_path / 'overrides.db')
        pins = LookupPins(lambda: store, str(tmp_path), clock=lambda: 0.0)

        pins.adopt({'P': _row(pinned=True, pin_order=2), 'U': _row(pinned=False)})

        assert pins.priority('P', 'low') == TaskPriority(
            tier=PINNED, pinned=True, base_tier='low', pin_order=2,
        )
        assert pins.priority('U', 'high') == TaskPriority(
            tier='high', pinned=False, base_tier='high',
        )

    def test_a_failing_store_read_leaves_pins_unknown(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        caplog.set_level(logging.WARNING)

        store = _BrokenStore(tmp_path / 'overrides.db')
        pins = LookupPins(lambda: store, str(tmp_path), clock=lambda: 0.0)

        assert pins.priority('X', 'low').pinned is None
        assert len(_warnings(caplog)) == 1

    @pytest.mark.asyncio
    async def test_a_paused_refresh_reads_at_most_once_a_period(self, tmp_path: Path) -> None:
        now = [0.0]
        store = _CountingStore(tmp_path / 'overrides.db')
        pins = LookupPins(lambda: store, str(tmp_path), clock=lambda: now[0])
        store.set_override(str(tmp_path), 'P', pinned=True)

        now[0] = PAUSED_PIN_REFRESH_SECS - 1
        await pins.refresh_if_due()
        assert (store.reads, pins.priority('P', 'low').pinned) == (1, False)

        now[0] = PAUSED_PIN_REFRESH_SECS
        await pins.refresh_if_due()
        assert (store.reads, pins.priority('P', 'low').pinned) == (2, True)

    def test_a_watchdog_pin_read_at_construction_is_automatic(self, tmp_path: Path) -> None:
        store = OverrideStore(tmp_path / 'overrides.db')
        _operator_and_watchdog_pins(store, str(tmp_path))

        pins = LookupPins(lambda: store, str(tmp_path), clock=lambda: 0.0)

        assert (pins.priority('P', 'low').automatic_pin, pins.priority('W', 'low').automatic_pin) == (
            False, True,
        )

    def test_an_adopted_watchdog_pin_is_automatic(self, tmp_path: Path) -> None:
        store = OverrideStore(tmp_path / 'overrides.db')
        pins = LookupPins(lambda: store, str(tmp_path), clock=lambda: 0.0)
        _operator_and_watchdog_pins(store, str(tmp_path))

        pins.adopt(store.get_overrides(str(tmp_path)))

        assert (pins.priority('P', 'low').automatic_pin, pins.priority('W', 'low').automatic_pin) == (
            False, True,
        )

    @pytest.mark.asyncio
    async def test_a_refreshed_watchdog_pin_is_automatic(self, tmp_path: Path) -> None:
        now = [0.0]
        store = OverrideStore(tmp_path / 'overrides.db')
        pins = LookupPins(lambda: store, str(tmp_path), clock=lambda: now[0])
        _operator_and_watchdog_pins(store, str(tmp_path))

        now[0] = PAUSED_PIN_REFRESH_SECS
        await pins.refresh_if_due()

        assert (pins.priority('P', 'low').automatic_pin, pins.priority('W', 'low').automatic_pin) == (
            False, True,
        )
