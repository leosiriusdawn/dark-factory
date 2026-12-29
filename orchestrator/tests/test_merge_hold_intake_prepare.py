"""MergeHoldIntake's degraded paths, over fakes of the Protocols it is built on (task 10214).

Each path here decides whether a hold is taken, leaks, or refuses a merge:
a task that cannot be read, a branch whose diff cannot be read, an empty key
set, a raise while preparing, a dispatch between prepare and take, and a raise
after the take. ``test_merge_hold_intake.py`` drives the happy paths end to end.
"""

from __future__ import annotations

import inspect
from collections.abc import Coroutine, Iterable
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

import pytest
from shared.task_read import TaskAbsent, TaskFound, TaskRead, TaskReadFailed

from orchestrator.merge_hold_intake import MergeHoldIntake, PreparedMergeHold

pytestmark = pytest.mark.asyncio

_TID = '40'
# A QueuedBranch stand-in: prepare reads only its full_name.
_BRANCH: Any = SimpleNamespace(full_name=f'task/{_TID}')


@dataclass
class _Tasks:
    read: TaskRead | Exception = field(default_factory=lambda: TaskFound({'metadata': {}}))
    held: frozenset[str] = frozenset()
    reads: list[str] = field(default_factory=list)

    async def read_task(self, task_id: str, /) -> TaskRead:
        self.reads.append(task_id)
        if isinstance(self.read, Exception):
            raise self.read
        return self.read

    def held_lock_keys(self, tid: str, /) -> frozenset[str]:
        return self.held

    async def flush_state_snapshot(self) -> None:
        return None


@dataclass
class _BranchFiles:
    changed: list[str] = field(default_factory=list)
    error: Exception | None = None

    async def get_branch_changed_files(self, ref: str, /) -> tuple[list[str], Exception | None]:
        return list(self.changed), self.error


@dataclass
class _Holds:
    may_take: bool = True
    derived_from: list[list[str]] = field(default_factory=list)
    taken: list[tuple[str, list[str]]] = field(default_factory=list)
    released: list[tuple[str, str]] = field(default_factory=list)

    def keys_for(self, task_id: str, files: list[str], /) -> list[str]:
        self.derived_from.append(list(files))
        return [f'key:{name}' for name in files]

    def may_take_for_merge(self, task_id: str, /) -> bool:
        return self.may_take

    def take_for_merge(self, request: Any, keys: list[str], /) -> Any:
        self.taken.append((request.request_id, list(keys)))
        return SimpleNamespace(contested=())

    def release(self, task_id: str, request_id: str, /) -> None:
        self.released.append((task_id, request_id))


@dataclass
class _Owner:
    error: Exception | None = None
    adopted: list[str] = field(default_factory=list)

    def adopt(self, requests: Iterable[Any], *, schedule: Any) -> None:
        if self.error is not None:
            raise self.error
        self.adopted.extend(request.request_id for request in requests)


@dataclass
class _Schedule:
    error: Exception | None = None
    coros: list[Coroutine[Any, Any, Any]] = field(default_factory=list)

    def __call__(self, coro: Coroutine[Any, Any, Any], *, label: str) -> None:
        self.coros.append(coro)
        if self.error is not None:
            raise self.error

    def close_all(self) -> None:
        for coro in self.coros:
            coro.close()


@dataclass
class _Rig:
    tasks: _Tasks = field(default_factory=_Tasks)
    branch_files: _BranchFiles = field(default_factory=_BranchFiles)
    holds: _Holds = field(default_factory=_Holds)
    owner: _Owner = field(default_factory=_Owner)
    schedule: _Schedule = field(default_factory=_Schedule)

    def intake(self) -> MergeHoldIntake:
        return MergeHoldIntake(
            tasks=self.tasks, branch_files=self.branch_files, holds=self.holds,
            owner=self.owner, schedule=self.schedule,
        )

    async def prepare(self, task_id: str = _TID) -> PreparedMergeHold | None:
        return await self.intake().prepare(task_id, _BRANCH)


def _request(request_id: str = 'mr-1') -> Any:
    return SimpleNamespace(task_id=_TID, request_id=request_id)


def _declaring(*files: object) -> TaskFound:
    return TaskFound({'metadata': {'files': list(files)}})


class TestPrepare:
    async def test_declared_and_changed_files_are_derived_together_once_each(self) -> None:
        rig = _Rig(_Tasks(_declaring('a.py', 7, 'b.py')), _BranchFiles(['b.py', 'c.py']))

        prepared = await rig.prepare()

        assert prepared is not None
        assert rig.holds.derived_from == [['a.py', 'b.py', 'c.py']]
        assert prepared.keys == ('key:a.py', 'key:b.py', 'key:c.py')

    async def test_a_plain_string_declaration_is_held_as_one_file(self) -> None:
        rig = _Rig(_Tasks(TaskFound({'metadata': {'files': 'a.py'}})), _BranchFiles(['c.py']))

        prepared = await rig.prepare()

        assert prepared is not None
        assert rig.holds.derived_from == [['a.py', 'c.py']]

    async def test_an_unreadable_task_holds_its_changed_files_only(self) -> None:
        rig = _Rig(_Tasks(TaskReadFailed('store down')), _BranchFiles(['b.py']))

        prepared = await rig.prepare()

        assert prepared is not None
        assert rig.holds.derived_from == [['b.py']]

    async def test_an_unreadable_branch_diff_holds_the_declared_files_only(self) -> None:
        rig = _Rig(_Tasks(_declaring('a.py')), _BranchFiles(['b.py'], RuntimeError('no ref')))

        prepared = await rig.prepare()

        assert prepared is not None
        assert rig.holds.derived_from == [['a.py']]

    async def test_no_keys_is_no_hold(self) -> None:
        rig = _Rig(_Tasks(_declaring()), _BranchFiles([]))

        assert await rig.prepare() is None

    async def test_a_task_the_store_does_not_have_is_no_hold(self) -> None:
        rig = _Rig(_Tasks(TaskAbsent()), _BranchFiles(['b.py']))

        assert await rig.prepare() is None
        assert rig.holds.derived_from == []

    async def test_a_branch_that_is_not_a_task_is_not_read(self) -> None:
        rig = _Rig()

        assert await rig.prepare('feature-x') is None
        assert rig.tasks.reads == []

    async def test_a_task_a_workflow_or_stamp_holds_is_no_hold(self) -> None:
        rig = _Rig(_Tasks(_declaring('a.py')), holds=_Holds(may_take=False))

        assert await rig.prepare() is None

    async def test_a_raise_while_preparing_is_no_hold_never_a_refusal(self) -> None:
        rig = _Rig(_Tasks(RuntimeError('read exploded')))

        assert await rig.prepare() is None


class TestTake:
    async def test_a_take_adopts_the_request_and_schedules_one_flush(self) -> None:
        rig = _Rig(_Tasks(_declaring('a.py'), held=frozenset({'key:a.py'})))
        prepared = await rig.prepare()
        assert prepared is not None

        receipt = prepared.take(_request())
        rig.schedule.close_all()

        assert receipt is not None and receipt.held == ('key:a.py',)
        assert rig.holds.taken == [('mr-1', ['key:a.py'])]
        assert rig.owner.adopted == ['mr-1']
        assert len(rig.schedule.coros) == 1

    async def test_a_dispatch_between_prepare_and_take_takes_and_adopts_nothing(self) -> None:
        rig = _Rig(_Tasks(_declaring('a.py')))
        prepared = await rig.prepare()
        assert prepared is not None
        rig.holds.may_take = False

        assert prepared.take(_request()) is None
        assert rig.holds.taken == []
        assert rig.owner.adopted == []
        assert rig.schedule.coros == []

    async def test_an_adopt_that_raises_gives_the_hold_back(self) -> None:
        rig = _Rig(_Tasks(_declaring('a.py')), owner=_Owner(RuntimeError('adopt exploded')))
        prepared = await rig.prepare()
        assert prepared is not None

        with pytest.raises(RuntimeError, match='adopt exploded'):
            prepared.take(_request())

        assert rig.holds.taken == [('mr-1', ['key:a.py'])]
        assert rig.holds.released == [(_TID, 'mr-1')]
        assert rig.schedule.coros == []

    async def test_a_flush_that_cannot_be_scheduled_keeps_the_hold_and_closes_its_coroutine(
        self,
    ) -> None:
        rig = _Rig(_Tasks(_declaring('a.py')), schedule=_Schedule(RuntimeError('loop closed')))
        prepared = await rig.prepare()
        assert prepared is not None

        receipt = prepared.take(_request())

        assert receipt is not None
        assert rig.holds.released == []
        assert rig.owner.adopted == ['mr-1']
        [flush] = rig.schedule.coros
        assert inspect.getcoroutinestate(flush) == inspect.CORO_CLOSED

    async def test_abandon_gives_the_hold_back(self) -> None:
        rig = _Rig(_Tasks(_declaring('a.py')))
        prepared = await rig.prepare()
        assert prepared is not None

        prepared.abandon(_request())

        assert rig.holds.released == [(_TID, 'mr-1')]
