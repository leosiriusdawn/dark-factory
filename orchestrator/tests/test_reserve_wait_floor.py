"""The reserve-wait floor: the latest instant an allowance-reserve wait excused a held task (task 13343)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from shared.account_reserve import ReserveRefusal, ReserveWait, WorkClass, WorkKind

from orchestrator.reserve_wait_floor import (
    ReserveExcuse,
    ReserveWaitFloor,
    reserve_waits_by_task,
)

_T0 = datetime(2026, 12, 11, 3, 0, tzinfo=UTC)
_PROJECT = 'dark_factory'


def _at(secs: float) -> datetime:
    return _T0 + timedelta(seconds=secs)


def _task(task_id: str | None, *, project_id: str | None = _PROJECT) -> WorkClass:
    return WorkClass(
        kind=WorkKind.TASK, project_id=project_id, tier='low', task_id=task_id, role='implementer'
    )


def _refused(release_secs: float) -> ReserveRefusal:
    return ReserveRefusal('max-h', _at(release_secs))


class TestReserveWaitsByTask:
    def test_task_callers_of_the_project_are_keyed_by_task_id(self) -> None:
        waits = [
            ReserveWait(caller=_task('7'), refused=_refused(100)),
            ReserveWait(caller=_task('9'), refused=_refused(200)),
        ]

        assert reserve_waits_by_task(waits, _PROJECT) == {
            '7': _refused(100),
            '9': _refused(200),
        }

    def test_other_callers_are_skipped(self) -> None:
        waits = [
            ReserveWait(caller=WorkClass(kind=WorkKind.BACKGROUND), refused=_refused(100)),
            ReserveWait(
                caller=WorkClass(kind=WorkKind.ESSENTIAL, project_id=_PROJECT, task_id='7'),
                refused=_refused(100),
            ),
            ReserveWait(caller=_task('8', project_id='reify'), refused=_refused(100)),
            ReserveWait(caller=_task(None), refused=_refused(100)),
        ]

        assert reserve_waits_by_task(waits, _PROJECT) == {}

    def test_two_waits_of_one_task_keep_the_later_release(self) -> None:
        waits = [
            ReserveWait(caller=_task('7'), refused=_refused(300)),
            ReserveWait(caller=_task('7'), refused=_refused(100)),
        ]

        assert reserve_waits_by_task(waits, _PROJECT) == {'7': _refused(300)}


class TestReserveWaitFloor:
    def test_a_wait_under_a_future_release_is_excused_until_now(self) -> None:
        floor = ReserveWaitFloor()

        excuses = floor.observe({'7': _refused(1000)}, held={'7'}, now=_at(10))

        assert excuses == {'7': ReserveExcuse(refused=_refused(1000), excused_until=_at(10))}

    def test_a_wait_under_a_past_release_is_excused_until_the_release(self) -> None:
        floor = ReserveWaitFloor()

        excuses = floor.observe({'7': _refused(5)}, held={'7'}, now=_at(10))

        assert excuses == {'7': ReserveExcuse(refused=_refused(5), excused_until=_at(5))}

    def test_after_the_wait_ends_the_remembered_instant_stays(self) -> None:
        floor = ReserveWaitFloor()
        floor.observe({'7': _refused(1000)}, held={'7'}, now=_at(10))

        excuses = floor.observe({}, held={'7'}, now=_at(20))

        assert excuses == {'7': ReserveExcuse(refused=None, excused_until=_at(10))}

    def test_the_excused_instant_never_moves_back(self) -> None:
        floor = ReserveWaitFloor()
        floor.observe({'7': _refused(1000)}, held={'7'}, now=_at(50))

        excuses = floor.observe({'7': _refused(20)}, held={'7'}, now=_at(60))

        assert excuses == {'7': ReserveExcuse(refused=_refused(20), excused_until=_at(50))}

    def test_a_waiting_task_that_is_not_held_gets_no_entry(self) -> None:
        floor = ReserveWaitFloor()

        assert floor.observe({'7': _refused(1000)}, held={'8'}, now=_at(10)) == {}

    def test_a_held_task_never_seen_waiting_gets_no_entry(self) -> None:
        floor = ReserveWaitFloor()
        floor.observe({'7': _refused(1000)}, held={'7', '8'}, now=_at(10))

        assert '8' not in floor.observe({}, held={'7', '8'}, now=_at(20))

    def test_a_task_no_longer_held_is_forgotten(self) -> None:
        floor = ReserveWaitFloor()
        floor.observe({'7': _refused(1000)}, held={'7'}, now=_at(10))
        floor.observe({}, held=set(), now=_at(20))

        assert floor.observe({}, held={'7'}, now=_at(30)) == {}
