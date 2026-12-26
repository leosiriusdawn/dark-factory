"""The task-role selector's history dimension: hot test files and fresh modules, read from runs.db (task 8396)."""
from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from orchestrator.event_store import EventStore, EventType
from orchestrator.flake_ledger import (
    FlakeCallSite,
    FlakeSuppression,
    FlakeVerdict,
    record_flake_occurrence,
)
from orchestrator.task_selector_history import fresh_modules, hot_test_files
from orchestrator.verify_evidence import UnitOutcome, UnitTier, VerifyUnit, module_leg_name

pytestmark = pytest.mark.medium

_SINCE = datetime(2026, 12, 1, tzinfo=UTC)
_FILES = {
    'tests/test_a.py': 'orchestrator/tests/test_a.py',
    'tests/test_b.py': 'orchestrator/tests/test_b.py',
    'tests/test_c.py': 'shared/tests/test_c.py',
}


def _resolve(test_id: str) -> str | None:
    return _FILES.get(test_id.partition('::')[0])


@pytest.fixture
def runs(tmp_path: Path) -> Path:
    return tmp_path / 'data' / 'orchestrator' / 'runs.db'


def _flake(runs: Path, test_id: str, verdict: FlakeVerdict, at: datetime) -> None:
    record_flake_occurrence(
        runs, 'fixture',
        FlakeSuppression(
            verdict=verdict, test_ids=(test_id,), observed_at=at.isoformat(), call_site=FlakeCallSite.merge_gate,
            runner='local', psi_cpu_some10=None,
            unconfirmable_reason='could not re-run' if verdict is FlakeVerdict.unconfirmable else None,
        ),
        merge_sha='m' * 40, task_id='8396',
    )


def _corrupt(runs: Path) -> Path:
    runs.parent.mkdir(parents=True, exist_ok=True)
    runs.write_bytes(b'not a sqlite database, just some bytes' * 100)
    return runs


class TestHotTestFiles:
    def test_a_file_that_failed_in_isolation_in_the_window_is_hot(self, runs):
        _flake(runs, 'tests/test_a.py::test_one', FlakeVerdict.fails_in_isolation, _SINCE + timedelta(days=1))

        assert hot_test_files(runs, since=_SINCE, resolve=_resolve) == {'orchestrator/tests/test_a.py'}

    def test_the_window_includes_its_start(self, runs):
        _flake(runs, 'tests/test_a.py::test_one', FlakeVerdict.fails_in_isolation, _SINCE)

        assert hot_test_files(runs, since=_SINCE, resolve=_resolve) == {'orchestrator/tests/test_a.py'}

    def test_a_file_that_only_passed_in_isolation_is_not_hot(self, runs):
        _flake(runs, 'tests/test_a.py::test_one', FlakeVerdict.passes_in_isolation, _SINCE + timedelta(days=1))
        _flake(runs, 'tests/test_a.py::test_two', FlakeVerdict.passes_in_isolation, _SINCE + timedelta(days=2))

        assert hot_test_files(runs, since=_SINCE, resolve=_resolve) == frozenset()

    def test_one_failure_among_isolation_passes_makes_a_file_hot(self, runs):
        _flake(runs, 'tests/test_a.py::test_one', FlakeVerdict.passes_in_isolation, _SINCE + timedelta(days=1))
        _flake(runs, 'tests/test_a.py::test_two', FlakeVerdict.fails_in_isolation, _SINCE + timedelta(days=2))

        assert hot_test_files(runs, since=_SINCE, resolve=_resolve) == {'orchestrator/tests/test_a.py'}

    def test_unconfirmable_rows_are_ignored(self, runs):
        _flake(runs, 'tests/test_a.py::test_one', FlakeVerdict.unconfirmable, _SINCE + timedelta(days=1))

        assert hot_test_files(runs, since=_SINCE, resolve=_resolve) == frozenset()

    def test_rows_before_the_window_are_ignored(self, runs):
        _flake(runs, 'tests/test_a.py::test_one', FlakeVerdict.fails_in_isolation, _SINCE - timedelta(seconds=1))

        assert hot_test_files(runs, since=_SINCE, resolve=_resolve) == frozenset()

    def test_an_id_that_resolves_to_no_file_is_dropped(self, runs):
        _flake(runs, 'tests/test_gone.py::test_one', FlakeVerdict.fails_in_isolation, _SINCE + timedelta(days=1))
        _flake(runs, 'tests/test_c.py::test_one', FlakeVerdict.fails_in_isolation, _SINCE + timedelta(days=1))

        assert hot_test_files(runs, since=_SINCE, resolve=_resolve) == {'shared/tests/test_c.py'}

    def test_the_ids_of_one_file_collapse_to_its_path(self, runs):
        for index, test in enumerate(('test_one', 'test_two', 'TestGroup::test_three[p]')):
            _flake(runs, f'tests/test_b.py::{test}', FlakeVerdict.fails_in_isolation, _SINCE + timedelta(hours=index))

        assert hot_test_files(runs, since=_SINCE, resolve=_resolve) == {'orchestrator/tests/test_b.py'}

    def test_a_missing_runs_db_is_no_history_and_is_not_created(self, runs):
        assert hot_test_files(runs, since=_SINCE, resolve=_resolve) is None
        assert not runs.exists()

    def test_an_unreadable_runs_db_is_no_history_and_names_the_db(self, runs, caplog):
        _corrupt(runs)

        with caplog.at_level(logging.WARNING):
            assert hot_test_files(runs, since=_SINCE, resolve=_resolve) is None

        assert str(runs) in caplog.text


def _unit(module: str, outcome: UnitOutcome, leg: str = 'test') -> dict:
    return VerifyUnit(unit=module_leg_name(module, leg), tier=UnitTier.MODULE, key=None, outcome=outcome).to_dict()


def _merge_verify(store: EventStore, *units: dict, passed: bool = True) -> None:
    store.emit(EventType.merge_verify, task_id='8396', data={'passed': passed, 'merge_sha': 'm' * 40, 'units': list(units)})


def _last_stamp(store: EventStore) -> datetime:
    rows = store.fetch_events_since(EventType.merge_verify, datetime(2000, 1, 1, tzinfo=UTC), fire_safe=False)
    return datetime.fromisoformat(rows[-1]['timestamp'])


class TestFreshModules:
    @pytest.fixture
    def store(self, runs) -> EventStore:
        return EventStore(runs, run_id='history-fixture')

    def test_a_module_whose_test_leg_ran_green_in_a_passed_merge_verify_is_fresh(self, runs, store):
        _merge_verify(store, _unit('orchestrator', UnitOutcome.RAN_GREEN), _unit('shared', UnitOutcome.RAN_GREEN))

        assert fresh_modules(runs, since=_last_stamp(store)) == {'orchestrator', 'shared'}

    def test_a_module_with_a_slash_in_its_prefix_is_named_whole(self, runs, store):
        _merge_verify(store, _unit('tests/scripts', UnitOutcome.RAN_GREEN))

        assert fresh_modules(runs, since=_last_stamp(store)) == {'tests/scripts'}

    @pytest.mark.parametrize('outcome', [UnitOutcome.CACHE_HIT, UnitOutcome.WOULD_HIT, UnitOutcome.RAN_RED])
    def test_a_test_leg_that_did_not_run_green_is_not_fresh(self, runs, store, outcome):
        _merge_verify(store, _unit('orchestrator', outcome))

        assert fresh_modules(runs, since=_last_stamp(store)) == frozenset()

    @pytest.mark.parametrize('leg', ['lint', 'type'])
    def test_another_leg_running_green_is_not_fresh(self, runs, store, leg):
        _merge_verify(store, _unit('orchestrator', UnitOutcome.RAN_GREEN, leg))

        assert fresh_modules(runs, since=_last_stamp(store)) == frozenset()

    def test_a_failed_merge_verify_does_not_count(self, runs, store):
        _merge_verify(store, _unit('orchestrator', UnitOutcome.RAN_GREEN), passed=False)

        assert fresh_modules(runs, since=_last_stamp(store)) == frozenset()

    def test_a_merge_verify_before_the_window_does_not_count(self, runs, store):
        _merge_verify(store, _unit('orchestrator', UnitOutcome.RAN_GREEN))
        since = _last_stamp(store) + timedelta(microseconds=1)
        _merge_verify(store, _unit('shared', UnitOutcome.RAN_GREEN))

        assert fresh_modules(runs, since=since) == {'shared'}

    def test_a_merge_verify_without_units_counts_nothing(self, runs, store):
        store.emit(EventType.merge_verify, task_id='8396', data={'passed': True, 'units': None})

        assert fresh_modules(runs, since=_last_stamp(store)) == frozenset()

    def test_a_missing_runs_db_is_no_history_and_is_not_created(self, runs):
        assert fresh_modules(runs, since=_SINCE) is None
        assert not runs.exists()

    def test_an_unreadable_runs_db_is_no_history_and_names_the_db(self, runs, caplog):
        _corrupt(runs)

        with caplog.at_level(logging.WARNING):
            assert fresh_modules(runs, since=_SINCE) is None

        assert str(runs) in caplog.text
