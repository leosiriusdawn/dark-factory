"""The merge lane's restart-durable state (task 11061; PRD ``plans/merge-pool-batches-prd.md`` L12, row κ).

``orchestrator.merge_lane.durable_state`` is driven only through its public
surface.  A restart is a second :class:`LaneDurableState` over the same
directory, and every clock is injected through ``now=`` as an aware UTC
datetime, so no test here depends on the wall clock.
"""
from __future__ import annotations

import json
import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from orchestrator.merge_lane.durable_state import (
    MERGE_QUEUE_RESIDENCY_BOUND,
    RECENT_VERIFY_MAX_AGE,
    BudgetKind,
    LaneDurableState,
)
from orchestrator.merge_lane.halt import OperatorHalt

_T0 = datetime(2026, 12, 1, tzinfo=UTC)


class _Clock:
    """A settable clock: ``now`` is what the state reads, ``at`` moves it."""

    def __init__(self, start: datetime = _T0) -> None:
        self.current = start

    def at(self, instant: datetime) -> None:
        self.current = instant

    def now(self) -> datetime:
        return self.current


def _at(instant: datetime) -> Callable[[], datetime]:
    return lambda: instant


class TestBudgetCounters:
    def test_one_kind_reads_and_writes_like_a_mapping(self, tmp_path: Path) -> None:
        timeouts = LaneDurableState(tmp_path, now=_at(_T0)).counters(BudgetKind.VERIFY_TIMEOUT)
        timeouts['591'] = 1
        timeouts['592'] = 2
        assert timeouts['591'] == 1
        assert timeouts.get('593', 0) == 0
        assert '592' in timeouts
        assert sorted(timeouts) == ['591', '592']
        assert len(timeouts) == 2
        assert timeouts.pop('591') == 1
        assert '591' not in timeouts

    def test_two_kinds_hold_the_same_subject_independently(self, tmp_path: Path) -> None:
        state = LaneDurableState(tmp_path, now=_at(_T0))
        timeouts = state.counters(BudgetKind.VERIFY_TIMEOUT)
        full_disk = state.counters(BudgetKind.VERIFY_FULL_DISK)
        timeouts['591'] = 3
        full_disk['591'] = 1
        assert timeouts['591'] == 3
        assert full_disk['591'] == 1
        del full_disk['591']
        assert timeouts['591'] == 3
        assert list(full_disk) == []

    def test_a_restart_reads_every_kinds_counts(self, tmp_path: Path) -> None:
        first = LaneDurableState(tmp_path, now=_at(_T0))
        for count, kind in enumerate(BudgetKind, start=1):
            first.counters(kind)['subject-a'] = count

        restarted = LaneDurableState(tmp_path, now=_at(_T0 + timedelta(hours=1)))

        for count, kind in enumerate(BudgetKind, start=1):
            assert dict(restarted.counters(kind)) == {'subject-a': count}

    def test_a_removal_is_durable_across_a_restart(self, tmp_path: Path) -> None:
        first = LaneDurableState(tmp_path, now=_at(_T0)).counters(BudgetKind.CONFLICT_BOUNCE)
        first['task/591'] = 2
        first['task/592'] = 1
        first.pop('task/591')
        second = LaneDurableState(tmp_path, now=_at(_T0)).counters(BudgetKind.CONFLICT_BOUNCE)
        del second['task/592']

        third = LaneDurableState(tmp_path, now=_at(_T0)).counters(BudgetKind.CONFLICT_BOUNCE)

        assert dict(third) == {}

    def test_rows_of_retired_kinds_are_read_by_no_budget(self, tmp_path: Path) -> None:
        """A sidecar an older lane wrote keeps its live counts; the retired rows are inert."""
        LaneDurableState(tmp_path, now=_at(_T0)).counters(BudgetKind.CONFLICT_BOUNCE)['task/591'] = 1
        sidecar = tmp_path / 'lane_state.json'
        stored = json.loads(sidecar.read_text(encoding='utf-8'))
        [live_row] = stored.values()
        written_at = live_row['updated_at']
        stored[json.dumps(['chain_generation', 'task/591'])] = {
            'value': {'kind': 'chain_generation', 'subject': 'task/591', 'count': 2},
            'updated_at': written_at,
        }
        stored['probe_history'] = {
            'value': {'outcomes': [{'passed': True, 'at': written_at}], 'round': 0},
            'updated_at': written_at,
        }
        sidecar.write_text(json.dumps(stored), encoding='utf-8')

        restarted = LaneDurableState(tmp_path, now=_at(_T0))

        assert {kind: dict(restarted.counters(kind)) for kind in BudgetKind} == {
            kind: {'task/591': 1} if kind is BudgetKind.CONFLICT_BOUNCE else {}
            for kind in BudgetKind
        }
        restarted.counters(BudgetKind.VERIFY_TIMEOUT)['591'] = 3
        reloaded = LaneDurableState(tmp_path, now=_at(_T0))
        assert dict(reloaded.counters(BudgetKind.VERIFY_TIMEOUT)) == {'591': 3}

    def test_a_row_untouched_past_the_residency_bound_reads_as_absent(
        self, tmp_path: Path,
    ) -> None:
        clock = _Clock()
        bounces = LaneDurableState(tmp_path, now=clock.now).counters(BudgetKind.CONFLICT_BOUNCE)
        bounces['task/old'] = 1
        clock.at(_T0 + timedelta(days=1))
        bounces['task/new'] = 1

        clock.at(_T0 + MERGE_QUEUE_RESIDENCY_BOUND + timedelta(seconds=1))
        restarted = LaneDurableState(tmp_path, now=clock.now).counters(BudgetKind.CONFLICT_BOUNCE)

        assert 'task/old' not in bounces
        assert dict(restarted) == {'task/new': 1}

    def test_rewriting_a_counter_refreshes_its_age(self, tmp_path: Path) -> None:
        clock = _Clock()
        retries = LaneDurableState(tmp_path, now=clock.now).counters(BudgetKind.LANDING_RETRY)
        retries['req-1'] = 1
        clock.at(_T0 + timedelta(days=5))
        retries['req-1'] = 2

        clock.at(_T0 + timedelta(days=8))
        restarted = LaneDurableState(tmp_path, now=clock.now).counters(BudgetKind.LANDING_RETRY)

        assert restarted['req-1'] == 2

    @pytest.mark.parametrize('bad', [-1, True])
    def test_a_count_that_is_not_a_non_negative_int_is_refused(
        self, tmp_path: Path, bad: int,
    ) -> None:
        timeouts = LaneDurableState(tmp_path, now=_at(_T0)).counters(BudgetKind.VERIFY_TIMEOUT)

        with pytest.raises(ValueError) as raised:
            timeouts['591'] = bad

        message = str(raised.value)
        assert BudgetKind.VERIFY_TIMEOUT.value in message
        assert '591' in message
        assert repr(bad) in message
        assert '591' not in timeouts

    def test_without_a_directory_counts_live_in_memory_and_write_no_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.chdir(tmp_path)
        state = LaneDurableState(None, now=_at(_T0))
        state.counters(BudgetKind.VERIFY_FULL_DISK)['591'] = 1
        state.probe_history(window=3).record(True)
        state.operator_halt.save(OperatorHalt('maint', None, 1.0))

        assert state.counters(BudgetKind.VERIFY_FULL_DISK)['591'] == 1
        assert list(tmp_path.iterdir()) == []


class TestProbeHistory:
    def test_the_fail_rate_is_none_until_an_outcome_is_recorded(self, tmp_path: Path) -> None:
        history = LaneDurableState(tmp_path, now=_at(_T0)).probe_history(window=20)
        assert history.fail_rate() is None
        for passed in [True, True, False, True, False]:
            history.record(passed)
        assert history.fail_rate() == pytest.approx(2 / 5)

    def test_the_window_keeps_the_newest_outcomes(self, tmp_path: Path) -> None:
        history = LaneDurableState(tmp_path, now=_at(_T0)).probe_history(window=3)
        assert history.window == 3
        for _ in range(3):
            history.record(False)
        assert history.fail_rate() == 1.0
        for _ in range(3):
            history.record(True)
        assert history.fail_rate() == 0.0
        history.record(False)
        assert history.to_wire()['outcomes'] == [True, True, False]

    def test_the_probe_round_and_the_outcomes_survive_a_restart(self, tmp_path: Path) -> None:
        history = LaneDurableState(tmp_path, now=_at(_T0)).probe_history(window=20)
        assert [history.take_round() for _ in range(3)] == [0, 1, 2]
        history.record(False)
        history.record(True)

        restarted = LaneDurableState(
            tmp_path, now=_at(_T0 + timedelta(hours=1)),
        ).probe_history(window=20)

        assert restarted.probe_round == 3
        assert restarted.take_round() == 3
        assert restarted.to_wire()['outcomes'] == [False, True]

    def test_outcomes_older_than_the_max_age_are_not_loaded(self, tmp_path: Path) -> None:
        clock = _Clock()
        history = LaneDurableState(tmp_path, now=clock.now).probe_history(window=20)
        history.record(False)
        clock.at(_T0 + timedelta(hours=2))
        history.record(True)
        clock.at(_T0 + timedelta(hours=4))
        history.record(False)

        restart_at = _T0 + RECENT_VERIFY_MAX_AGE + timedelta(minutes=1)
        restarted = LaneDurableState(tmp_path, now=_at(restart_at)).probe_history(window=20)

        assert restarted.to_wire()['outcomes'] == [True, False]

    def test_a_restart_loads_only_the_newest_window_of_outcomes(self, tmp_path: Path) -> None:
        history = LaneDurableState(tmp_path, now=_at(_T0)).probe_history(window=20)
        for passed in [False, False, True]:
            history.record(passed)

        restarted = LaneDurableState(tmp_path, now=_at(_T0)).probe_history(window=2)

        assert restarted.to_wire()['outcomes'] == [False, True]

    @pytest.mark.parametrize('outcomes', [5, True], ids=['an-int', 'a-bool'])
    def test_stored_outcomes_that_are_not_a_list_load_as_an_empty_window(
        self, tmp_path: Path, outcomes: object,
    ) -> None:
        history = LaneDurableState(tmp_path, now=_at(_T0)).probe_history(window=20)
        history.record(False)
        history.take_round()
        sidecar = tmp_path / 'lane_state.json'
        stored = json.loads(sidecar.read_text(encoding='utf-8'))
        stored['probe_history']['value']['outcomes'] = outcomes
        sidecar.write_text(json.dumps(stored), encoding='utf-8')

        restarted = LaneDurableState(tmp_path, now=_at(_T0)).probe_history(window=20)

        assert restarted.to_wire() == {'outcomes': [], 'fail_rate': None, 'probe_round': 1}

    def test_its_wire_shape(self, tmp_path: Path) -> None:
        history = LaneDurableState(tmp_path, now=_at(_T0)).probe_history(window=20)
        assert history.to_wire() == {'outcomes': [], 'fail_rate': None, 'probe_round': 0}
        history.record(True)
        history.record(False)
        history.take_round()
        assert history.to_wire() == {
            'outcomes': [True, False], 'fail_rate': 0.5, 'probe_round': 1,
        }


class TestPersistedOperatorHalt:
    def test_a_saved_halt_loads_after_a_restart(self, tmp_path: Path) -> None:
        record = OperatorHalt('maintenance window', 'halt_merge_queue', 1767225600.5)
        LaneDurableState(tmp_path, now=_at(_T0)).operator_halt.save(record)

        restarted = LaneDurableState(tmp_path, now=_at(_T0 + timedelta(hours=1)))

        assert restarted.operator_halt.load() == record

    def test_saving_none_clears_it_durably(self, tmp_path: Path) -> None:
        state = LaneDurableState(tmp_path, now=_at(_T0))
        state.operator_halt.save(None)
        state.operator_halt.save(OperatorHalt('maint', None, 5.0))
        state.operator_halt.save(None)

        assert LaneDurableState(tmp_path, now=_at(_T0)).operator_halt.load() is None

    def test_it_has_no_age_bound(self, tmp_path: Path) -> None:
        record = OperatorHalt('maint', 'halt_merge_queue', 7.0)
        LaneDurableState(tmp_path, now=_at(_T0)).operator_halt.save(record)

        later = LaneDurableState(tmp_path, now=_at(_T0 + timedelta(days=30)))

        assert later.operator_halt.load() == record

    @pytest.mark.parametrize(
        ('field', 'corrupt'),
        [
            ('reason', lambda row: row.pop('reason')),
            ('holder', lambda row: row.update(holder=42)),
            ('since_ts', lambda row: row.update(since_ts='yesterday')),
        ],
    )
    def test_a_malformed_stored_record_loads_as_none_with_a_warning(
        self,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
        field: str,
        corrupt: Callable[[dict[str, object]], object],
    ) -> None:
        LaneDurableState(tmp_path, now=_at(_T0)).operator_halt.save(
            OperatorHalt('maint', 'halt_merge_queue', 7.0),
        )
        sidecar = tmp_path / 'operator_halt.json'
        stored = json.loads(sidecar.read_text(encoding='utf-8'))
        for row in stored.values():
            corrupt(row['value'])
        sidecar.write_text(json.dumps(stored), encoding='utf-8')

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            loaded = LaneDurableState(tmp_path, now=_at(_T0)).operator_halt.load()

        assert loaded is None
        warnings = [
            r for r in caplog.records
            if r.name == 'orchestrator.merge_lane' and r.levelno == logging.WARNING
        ]
        assert any(field in r.getMessage() for r in warnings)
