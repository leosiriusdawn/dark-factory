"""ModuleLockTable: an acquire adds to what the task holds, and a task is never refused on a key it already holds (plans/one-merge-request-per-task-prd.md D19)."""

from __future__ import annotations

from orchestrator.config import OrchestratorConfig
from orchestrator.lock_table import ModuleLockTable

_PINNER = 'pinner'


def _lt(max_per_module: int = 1) -> ModuleLockTable:
    return ModuleLockTable(OrchestratorConfig(max_per_module=max_per_module, lock_depth=12))


def _holding(keys: list[str], *, max_per_module: int = 1) -> ModuleLockTable:
    table = _lt(max_per_module)
    assert table.try_acquire('t1', keys)
    return table


class TestTryAcquireIsAUnion:
    def test_new_keys_are_added_to_the_held_ones(self) -> None:
        table = _holding(['a.py'])

        assert table.try_acquire('t1', ['a.py', 'b.py'])

        assert table.held_modules('t1') == {'a.py', 'b.py'}

    def test_a_request_naming_only_new_keys_keeps_the_held_ones(self) -> None:
        table = _holding(['a.py'])

        assert table.try_acquire('t1', ['b.py'])

        assert table.held_modules('t1') == {'a.py', 'b.py'}


class TestAReservationOnAHeldKeyDoesNotRefuseItsHolder:
    def _parked_on(self, key: str) -> ModuleLockTable:
        table = _holding(['a.py'])
        installed, _shadowed = table.install_parks(_PINNER, [key], 'high')
        assert installed == [key]
        return table

    def test_the_gates_admit_the_holder(self) -> None:
        table = self._parked_on('a.py')

        assert table.admits('t1', ['a.py', 'b.py'])
        assert table.try_acquire('t1', ['a.py', 'b.py'])
        assert table.held_modules('t1') == {'a.py', 'b.py'}

    def test_the_views_name_nothing_on_the_held_key(self) -> None:
        table = self._parked_on('a.py')

        assert table.blockers('t1', ['a.py', 'b.py']) == []
        assert table.park_owners_blocking('t1', ['a.py', 'b.py']) == []
        assert table.blocking_holders(['a.py', 'b.py'], exclude_task='t1') == {}

    def test_a_reservation_on_a_new_key_still_refuses(self) -> None:
        table = self._parked_on('c.py')

        assert not table.admits('t1', ['a.py', 'c.py'])
        assert not table.try_acquire('t1', ['a.py', 'c.py'])
        assert table.held_modules('t1') == {'a.py'}
        assert [blocker.owner for blocker in table.blockers('t1', ['a.py', 'c.py'])] == [_PINNER]
        assert table.park_owners_blocking('t1', ['a.py', 'c.py']) == [_PINNER]


class TestASharedKeyIsNotRefusedToOneOfItsHolders:
    def test_a_co_held_key_under_a_limit_above_one(self) -> None:
        table = _holding(['a.py'], max_per_module=2)
        assert table.try_acquire('t2', ['a.py'])

        assert table.admits('t1', ['a.py', 'b.py'])
        assert table.try_acquire('t1', ['a.py', 'b.py'])
        assert table.held_modules('t1') == {'a.py', 'b.py'}
        assert table.held_modules('t2') == {'a.py'}


class TestWithdrawAcquireKeepsWhatItIsTold:
    def test_keep_leaves_exactly_those_keys(self) -> None:
        table = _holding(['a.py', 'b.py'])

        withdrawn = table.withdraw_acquire('t1', keep={'a.py'})

        assert withdrawn == ['b.py']
        assert table.held_modules('t1') == {'a.py'}
        assert table.is_held('t1')

    def test_no_keep_drops_the_entry(self) -> None:
        table = _holding(['a.py', 'b.py'])

        table.withdraw_acquire('t1')

        assert not table.is_held('t1')
        assert table.held_modules('t1') == frozenset()
