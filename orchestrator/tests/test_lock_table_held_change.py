"""ModuleLockTable's on_held_change observer: told a task's held keys after every write to them.

The scheduler's resume-record hook rides on this (plans/resume-interrupted-tasks-prd.md
section 7, invariant 1), so the observer is called after a write that leaves the
keys unchanged too, and never for a call that writes nothing.
"""

from __future__ import annotations

from orchestrator.config import OrchestratorConfig
from orchestrator.lock_table import ModuleLockTable


class _Recorder:
    def __init__(self) -> None:
        self.calls: list[tuple[str, frozenset[str]]] = []

    def __call__(self, task_id: str, keys: frozenset[str]) -> None:
        self.calls.append((task_id, keys))


def _observed() -> tuple[ModuleLockTable, _Recorder]:
    recorder = _Recorder()
    table = ModuleLockTable(
        OrchestratorConfig(max_per_module=1, lock_depth=12), on_held_change=recorder,
    )
    return table, recorder


def _holding(task_id: str, keys: list[str]) -> tuple[ModuleLockTable, _Recorder]:
    table, recorder = _observed()
    assert table.try_acquire(task_id, keys)
    recorder.calls.clear()
    return table, recorder


class TestTryAcquire:
    def test_an_admitted_acquire_reports_the_union_of_held_and_requested(self) -> None:
        table, recorder = _holding('t1', ['a.py'])

        assert table.try_acquire('t1', ['b.py'])

        assert recorder.calls == [('t1', frozenset({'a.py', 'b.py'}))]

    def test_a_refused_acquire_reports_nothing(self) -> None:
        table, recorder = _holding('t1', ['a.py'])

        assert not table.try_acquire('t2', ['a.py'])

        assert recorder.calls == []

    def test_an_acquire_of_keys_already_held_still_reports_them(self) -> None:
        table, recorder = _holding('t1', ['a.py', 'b.py'])

        assert table.try_acquire('t1', ['a.py'])

        assert recorder.calls == [('t1', frozenset({'a.py', 'b.py'}))]


class TestTryAcquireAdditional:
    def test_a_widen_reports_the_widened_set(self) -> None:
        table, recorder = _holding('t1', ['a.py'])

        assert table.try_acquire_additional('t1', ['b.py'])

        assert recorder.calls == [('t1', frozenset({'a.py', 'b.py'}))]

    def test_a_widen_with_no_new_keys_reports_nothing(self) -> None:
        table, recorder = _holding('t1', ['a.py'])

        assert table.try_acquire_additional('t1', ['a.py'])

        assert recorder.calls == []

    def test_a_refused_widen_reports_nothing(self) -> None:
        table, recorder = _holding('t1', ['a.py'])
        assert table.try_acquire('t2', ['b.py'])
        recorder.calls.clear()

        assert not table.try_acquire_additional('t1', ['b.py'])

        assert recorder.calls == []


class TestReleaseSubset:
    def test_a_narrowing_reports_the_narrowed_set(self) -> None:
        table, recorder = _holding('t1', ['a.py', 'b.py'])

        assert table.release_subset('t1', ['a.py']) == ['a.py']

        assert recorder.calls == [('t1', frozenset({'b.py'}))]

    def test_a_narrowing_that_empties_the_entry_reports_no_keys(self) -> None:
        table, recorder = _holding('t1', ['a.py'])

        assert table.release_subset('t1', ['a.py']) == ['a.py']

        assert recorder.calls == [('t1', frozenset())]
        assert not table.is_held('t1')

    def test_a_narrowing_that_drops_nothing_reports_nothing(self) -> None:
        table, recorder = _holding('t1', ['a.py'])

        assert table.release_subset('t1', ['z.py']) == []
        assert table.release_subset('t2', ['a.py']) == []

        assert recorder.calls == []


class TestWithdrawAcquire:
    def test_a_withdraw_reports_the_kept_keys(self) -> None:
        table, recorder = _holding('t1', ['a.py', 'b.py'])

        assert table.withdraw_acquire('t1', keep=['a.py']) == ['b.py']

        assert recorder.calls == [('t1', frozenset({'a.py'}))]

    def test_a_withdraw_keeping_nothing_reports_no_keys(self) -> None:
        table, recorder = _holding('t1', ['a.py'])

        assert table.withdraw_acquire('t1') == ['a.py']

        assert recorder.calls == [('t1', frozenset())]
        assert not table.is_held('t1')


class TestRelease:
    def test_a_release_reports_no_keys(self) -> None:
        table, recorder = _holding('t1', ['a.py', 'b.py'])

        assert table.release('t1') == ['a.py', 'b.py']

        assert recorder.calls == [('t1', frozenset())]

    def test_a_keyless_gate_holder_release_reports_no_keys(self) -> None:
        table, recorder = _holding('t1', [])
        assert table.is_held('t1')

        assert table.release('t1') == []

        assert recorder.calls == [('t1', frozenset())]
        assert not table.is_held('t1')

    def test_a_release_of_a_task_holding_nothing_reports_nothing(self) -> None:
        table, recorder = _holding('t1', ['a.py'])

        assert table.release('t2') == []

        assert recorder.calls == []


class TestAcquireUncontested:
    def test_reports_once_through_its_widen_with_the_free_keys_added(self) -> None:
        table, recorder = _holding('t1', ['a.py'])
        assert table.try_acquire('t2', ['c.py'])
        recorder.calls.clear()

        acquisition = table.acquire_uncontested('t1', ['b.py', 'c.py'])

        assert acquisition.acquired == ('b.py',)
        assert recorder.calls == [('t1', frozenset({'a.py', 'b.py'}))]


def test_a_table_built_without_an_observer_behaves_as_before() -> None:
    table = ModuleLockTable(OrchestratorConfig(max_per_module=1, lock_depth=12))

    assert table.try_acquire('t1', ['a.py'])
    assert table.try_acquire_additional('t1', ['b.py'])
    assert table.release_subset('t1', ['a.py']) == ['a.py']
    assert table.withdraw_acquire('t1', keep=['b.py']) == []
    assert table.release('t1') == ['b.py']
    assert not table.is_held('t1')
