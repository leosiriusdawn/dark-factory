"""The known-red leak tracker: leak rows for the book's episodes and the search for each one's causing landing.

plans/rotating-merge-test-schedule-prd.md §6.3, §6.8 and §7 rows 29 to 37. Driven only through the book's public
calls and ``KnownRedLeakTracker.run_pass``; read through ``state.read_leaks`` and the merge_schedule_leak rows.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import sqlite3
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from _known_red_fakes import BookScene, ByShaRunner, GatedRunner, evidence, file_check, make_book
from _orch_helpers import MERGE_GATE_BARRIER_TIMEOUT, wait_responsive
from shared.run_events import EventType

from orchestrator.event_store import EventStore
from orchestrator.merge_known_red_config import MergeKnownRedConfig
from orchestrator.merge_lane.causing_landing import Candidate
from orchestrator.merge_lane.known_red import ArmSource, ClearReason
from orchestrator.merge_lane.known_red_arm import ControlRunner
from orchestrator.merge_lane.known_red_brief import compose_brief
from orchestrator.merge_lane.known_red_leaks import KnownRedLeakTracker, bind_search
from orchestrator.merge_lane.root_control import FileCheck
from orchestrator.merge_test_schedule.leaks import DetectedBy, LeakClass, LeakRow
from orchestrator.merge_test_schedule.model import Mode
from orchestrator.merge_test_schedule.state import (
    ScheduleStore,
    left_out_at,
    read_leaks,
    record_move,
)
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig

pytestmark = pytest.mark.asyncio

F, G = 'pkg/tests/test_probe.py', 'pkg/tests/test_other.py'
T, U = file_check('t'), file_check('u')
W = file_check('w', G)
L = 'a' * 40
SHAS = tuple(str(n) * 40 for n in range(1, 6))
R = SHAS[-1]
CAUSE = SHAS[2]
OPAQUE: Any = None
EVENT_KEYS = {
    'transition', 'episode_id', 'file', 'leak_class', 'cause_sha', 'cause_task_id', 'detected_by',
    'members_exposed', 'last_green_sha', 'first_red_sha',
}


def lane(left_out: bool | None = True) -> tuple[Candidate, ...]:
    return tuple(
        Candidate(sha=sha, task_id=str(101 + n), via_lane=True, file_left_out=left_out) for n, sha in enumerate(SHAS)
    )


def red_from(position: int, *checks: FileCheck) -> dict[str, frozenset[str]]:
    return {sha: frozenset(check.test_id for check in checks) for sha in SHAS[position - 1:]}


@dataclass
class Port:
    """The candidates port: *answer* for every file, or each sha's left-out read from the real store."""

    answer: tuple[Candidate, ...] | None = field(default_factory=lane)
    through_store: bool = False
    calls: list[tuple[str, str, str]] = field(default_factory=list)

    async def __call__(
        self, store: ScheduleStore, *, last_green_sha: str, first_red_sha: str, file: str,
    ) -> tuple[Candidate, ...] | None:
        self.calls.append((last_green_sha, first_red_sha, file))
        if self.answer is None or not self.through_store:
            return self.answer
        return tuple(
            Candidate(sha=c.sha, task_id=c.task_id, via_lane=c.via_lane, file_left_out=left_out_at(store, c.sha, file))
            for c in self.answer
        )


@dataclass
class Rig:
    tmp_path: Path
    runner: ControlRunner
    port: Port
    store: ScheduleStore
    scene: BookScene = field(init=False)
    tracker: KnownRedLeakTracker = field(init=False)

    def new_tracker(
        self, runner: ControlRunner | None = None, event_store: EventStore | None = None,
    ) -> KnownRedLeakTracker:
        self.tracker = KnownRedLeakTracker(
            book=lambda: self.scene.book,
            settings=lambda: MergeKnownRedConfig(**self.scene.settings),
            store=self.store,
            event_store=self.scene.event_store if event_store is None else event_store,
            candidates=self.port,
            search=bind_search(OPAQUE, OPAQUE, {}, run=runner or self.runner),
            last_green=self._no_last_green,
            clock=lambda: self.scene.clock(),
        )
        return self.tracker

    @staticmethod
    async def _no_last_green(file: str) -> str | None:
        return None

    async def restart(self, runner: ControlRunner | None = None, event_store: EventStore | None = None) -> None:
        """A fresh tracker over a reopened book, as a restart builds them."""
        self.scene.listener = self.new_tracker(runner, event_store)
        await self.scene.reopen()

    async def arm(
        self, *checks: FileCheck, sha: str = R, last_green: str | None = L, source: ArmSource = ArmSource.ROOT_CONTROL,
    ):
        return await self.scene.book.arm(
            checks, first_red_sha=sha, source=source, evidence=evidence(checks, sha), last_green_sha=last_green,
        )

    async def leaks(self) -> dict[tuple[str, str], LeakRow]:
        rows = await read_leaks(self.store)
        assert isinstance(rows, tuple), rows
        return {(row.episode_id, row.file): row for row in rows}

    def events(self, transition: str | None = None) -> list[dict[str, Any]]:
        with sqlite3.connect(self.scene.db) as conn:
            rows = conn.execute(
                "SELECT data FROM events WHERE event_type = 'merge_schedule_leak' ORDER BY id",
            ).fetchall()
        conn.close()
        decoded = [json.loads(data) for (data,) in rows]
        return [data for data in decoded if transition is None or data['transition'] == transition]

    async def move(self, tip: str, run_key: str | None, *, members: int = 1, moved_from: str | None = None) -> None:
        await record_move(
            self.store, OPAQUE, tip, members=members, run_key=run_key or f'k-{tip[:4]}', mode=Mode.LOG,
            selection=None, now=self.scene.clock(), config=MergeTestScheduleConfig(), moved_from=moved_from,
        )


async def rig_of(
    tmp_path: Path, runner: ControlRunner | None = None, port: Port | None = None, *, observe: bool = True,
    **settings: Any,
) -> Rig:
    """A book in mode on (unless *settings* say otherwise) and a tracker over it; *observe* makes the tracker
    the book's observer, as the harness does."""
    rig = Rig(tmp_path, runner or ByShaRunner(), port or Port(), ScheduleStore(tmp_path / 'schedule.db'))
    rig.scene = await make_book(tmp_path, composer=compose_brief, **{'mode': 'on', **settings})
    if observe:
        await rig.restart()
    else:
        rig.new_tracker()
    return rig


def calls_of(runner: ByShaRunner) -> int:
    return len(runner.calls)


async def test_arming_opens_one_pending_row_per_episode_file(tmp_path):
    rig = await rig_of(tmp_path, search=False)
    (t, w) = await rig.arm(T, W)

    await rig.tracker.run_pass()

    leaks = await rig.leaks()
    assert set(leaks) == {(t.episode_id, F), (t.episode_id, G)}
    assert t.episode_id == w.episode_id
    assert all(row.leak_class is LeakClass.PENDING for row in leaks.values())
    assert all((row.detected_by, row.first_red_sha) == (DetectedBy.ROOT_CONTROL, R) for row in leaks.values())
    opened = rig.events('opened')
    assert len(opened) == 2
    assert all(set(data) == EVENT_KEYS for data in opened)

    await rig.tracker.run_pass()

    assert len(rig.events()) == 2
    assert await rig.leaks() == leaks


@pytest.mark.parametrize('source', list(ArmSource))
async def test_each_arm_source_is_spelled_as_the_row_s_detected_by(tmp_path, source):
    rig = await rig_of(tmp_path, search=False)
    (t,) = await rig.arm(T, source=source)

    await rig.tracker.run_pass()

    assert (await rig.leaks())[(t.episode_id, F)].detected_by is DetectedBy[source.name]


async def test_scenario_29_nothing_armed_writes_no_leak_row(tmp_path):
    runner = ByShaRunner()
    rig = await rig_of(tmp_path, runner)

    await rig.tracker.run_pass()

    assert await rig.leaks() == {}
    assert rig.events() == []
    assert runner.calls == []


async def test_scenario_36_the_causing_landing_is_named_and_both_entries_share_one_episode_and_one_fix_task(tmp_path):
    runner = ByShaRunner(red_from(3, T, W))
    rig = await rig_of(tmp_path, runner)
    (t,) = await rig.arm(T)
    (w,) = await rig.arm(W)
    assert t.episode_id != w.episode_id

    await rig.tracker.run_pass()
    first_search = calls_of(runner)
    await rig.tracker.run_pass()

    assert first_search <= 4
    assert calls_of(runner) - first_search <= 4
    leaks = await rig.leaks()
    assert {(row.leak_class, row.cause_sha, row.cause_task_id) for row in leaks.values()} == {
        (LeakClass.SCHEDULE, CAUSE, '103'),
    }
    classified = [(data['episode_id'], data['file']) for data in rig.events('classified')]
    assert classified == [(t.episode_id, F), (w.episode_id, G), (t.episode_id, G)]
    assert len({entry.episode_id for entry in rig.scene.book.open()}) == 1
    assert {episode for episode, _ in leaks} == {t.episode_id}

    await rig.scene.book.tick(rig.scene.clock.advance(seconds=1))

    (brk,) = rig.scene.filer.breaks
    assert brk.cause_hint == CAUSE
    assert CAUSE in brk.reason and 'task 103' in brk.reason
    assert f'{F}: leak class SCHEDULE' in brk.reason and f'{G}: leak class SCHEDULE' in brk.reason


async def test_scenario_36_an_already_filed_episode_shares_its_fix_task_through_the_cause_hint(tmp_path):
    rig = await rig_of(tmp_path, ByShaRunner(red_from(3, T, W)))
    (t,) = await rig.arm(T)
    (w,) = await rig.arm(W)

    await rig.tracker.run_pass()
    await rig.scene.book.tick(rig.scene.clock.advance(seconds=1))
    await rig.tracker.run_pass()
    await rig.scene.book.tick(rig.scene.clock.advance(seconds=1))

    first, second = rig.scene.filer.breaks
    assert first.signature == second.signature
    assert first.cause_hint == CAUSE
    assert {entry.episode_id for entry in rig.scene.book.open()} == {t.episode_id, w.episode_id}


async def test_scenario_30_armed_then_passes_without_a_fix_is_unsettled_and_closes(tmp_path):
    rig = await rig_of(tmp_path, ByShaRunner())
    await rig.move(R, 'k-r')
    moved = 'f' * 40
    await rig.move(moved, 'k-m', members=2)
    (t,) = await rig.arm(T)

    await rig.tracker.run_pass()

    row = (await rig.leaks())[(t.episode_id, F)]
    assert (row.leak_class, row.cause_sha) == (LeakClass.UNSETTLED, None)

    await rig.scene.book.note_moved(moved, reported_files={F}, still_failing=())
    await rig.tracker.run_pass()

    closed = (await rig.leaks())[(t.episode_id, F)]
    assert not closed.is_open
    assert closed.leak_class is LeakClass.UNSETTLED
    (event,) = rig.events('closed')
    assert event['members_exposed'] == 2


async def test_scenario_30_a_left_end_that_fails_is_environment(tmp_path):
    rig = await rig_of(tmp_path, ByShaRunner({L: {T.test_id}, **red_from(1, T)}))
    (t,) = await rig.arm(T)

    await rig.tracker.run_pass()

    assert (await rig.leaks())[(t.episode_id, F)].leak_class is LeakClass.ENVIRONMENT


@pytest.mark.parametrize('case', ['a', 'b', 'c'])
async def test_scenario_37_a_b_c_environment_direct_commit_and_record_only_are_never_schedule(tmp_path, case):
    red = {L: {T.test_id}, **red_from(1, T)} if case == 'a' else red_from(3, T)
    candidates = lane(left_out=True)
    if case == 'b':
        candidates = (*candidates[:2], Candidate(sha=CAUSE, task_id=None, via_lane=False, file_left_out=None),
                      *candidates[3:])
    port = Port(answer=candidates, through_store=case == 'c')
    rig = await rig_of(tmp_path, ByShaRunner(red), port)
    if case == 'c':
        for sha in SHAS:
            await rig.move(sha, None)
    (t,) = await rig.arm(T)
    rig.scene.ancestry.known[(R, 'd' * 40)] = True

    await rig.tracker.run_pass()

    expected = {'a': LeakClass.ENVIRONMENT, 'b': LeakClass.DIRECT_COMMIT, 'c': LeakClass.RAN_AND_PASSED}[case]
    assert (await rig.leaks())[(t.episode_id, F)].leak_class is expected
    assert T in rig.scene.book.cover_for('d' * 40, member_task_ids=()).checks


async def test_scenario_35_a_the_fix_landing_closes_the_row_with_the_requests_exposed(tmp_path):
    rig = await rig_of(tmp_path, ByShaRunner(red_from(3, T)))
    await rig.move(CAUSE, 'k-cause', members=2)
    (t,) = await rig.arm(T)
    await rig.tracker.run_pass()
    assert (await rig.leaks())[(t.episode_id, F)].move_seq is not None
    for n, members in enumerate((1, 3)):
        await rig.move(f'{n + 6}' * 40, f'k-{n}', members=members)
    fix = 'e' * 40
    await rig.move(fix, 'k-fix', members=1, moved_from='d' * 40)

    cleared = await rig.scene.book.note_moved(fix, reported_files={F}, still_failing=())
    await rig.tracker.run_pass()

    assert [entry.check for entry in cleared] == [T]
    closed = (await rig.leaks())[(t.episode_id, F)]
    assert closed.members_exposed == 5
    assert closed.leak_class is LeakClass.SCHEDULE
    assert rig.scene.observer.cleared[-1][1:] == (ClearReason.PASSED_AT_LANDING, fix)


async def test_scenario_31_a_a_search_interrupted_by_a_restart_runs_again_and_files_once(tmp_path):
    gated = GatedRunner()
    rig = await rig_of(tmp_path, gated)
    await rig.arm(T)
    interrupted = asyncio.create_task(rig.tracker.run_pass())
    await wait_responsive(
        gated.entered.wait(), timeout=MERGE_GATE_BARRIER_TIMEOUT, label='search reaches the gated control run'
    )
    interrupted.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await interrupted

    runner = ByShaRunner(red_from(3, T))
    await rig.restart(runner)
    await rig.tracker.run_pass()

    assert runner.calls
    assert rig.scene.book.searches_pending() == ()
    await rig.scene.book.tick(rig.scene.clock.advance(seconds=1))
    await rig.scene.book.tick(rig.scene.clock.advance(seconds=1))
    assert len(rig.scene.filer.breaks) == 1


@pytest.mark.parametrize('settings', [{'mode': 'log'}, {'search': False}])
async def test_no_search_unless_mode_on_and_search_true(tmp_path, settings):
    runner = ByShaRunner(red_from(3, T))
    rig = await rig_of(tmp_path, runner, **settings)
    (t,) = await rig.arm(T)

    await rig.tracker.run_pass()

    assert runner.calls == []
    assert (await rig.leaks())[(t.episode_id, F)].leak_class is LeakClass.PENDING


async def test_a_row_is_opened_for_an_entry_armed_before_the_tracker_existed(tmp_path):
    rig = await rig_of(tmp_path, observe=False, search=False)
    (t,) = await rig.arm(T)

    await rig.restart()
    await rig.tracker.run_pass()

    assert set(await rig.leaks()) == {(t.episode_id, F)}


async def test_a_clear_lost_to_a_restart_still_closes_its_row(tmp_path):
    rig = await rig_of(tmp_path, search=False)
    (t, _) = await rig.arm(T, U)
    await rig.tracker.run_pass()
    await rig.scene.book.clear(T, reason=ClearReason.OPERATOR, by='leo', note='env')
    await rig.scene.book.clear(U, reason=ClearReason.OPERATOR, by='leo', note='env')

    await rig.restart()
    await rig.tracker.run_pass()

    row = (await rig.leaks())[(t.episode_id, F)]
    assert not row.is_open
    assert row.members_exposed is None
    assert len(rig.events('closed')) == 1


async def test_a_file_with_a_check_still_open_keeps_its_row_open(tmp_path):
    rig = await rig_of(tmp_path, search=False)
    (t, _) = await rig.arm(T, U)
    await rig.tracker.run_pass()

    await rig.scene.book.note_moved('f' * 40, reported_files={F}, still_failing={U})
    await rig.tracker.run_pass()

    assert (await rig.leaks())[(t.episode_id, F)].is_open


class GatedEvents(EventStore):
    """An event store whose first emission of a closed leak row sets :attr:`entered`, then waits on :attr:`release`."""

    def __init__(self, db: Path) -> None:
        super().__init__(db, run_id='known-red-gated')
        self.entered = threading.Event()
        self.release = threading.Event()

    def emit(
        self,
        event_type: EventType,
        *,
        task_id: str | None = None,
        phase: str | None = None,
        role: str | None = None,
        data: dict | None = None,
        cost_usd: float | None = None,
        duration_ms: int | None = None,
    ) -> int | None:
        if data is not None and data.get('transition') == 'closed' and not self.entered.is_set():
            self.entered.set()
            self.release.wait(MERGE_GATE_BARRIER_TIMEOUT)
        return super().emit(
            event_type, task_id=task_id, phase=phase, role=role, data=data, cost_usd=cost_usd, duration_ms=duration_ms,
        )


@pytest.mark.defect('review:12440:b48bb55c1375')
async def test_an_episode_armed_during_a_pass_is_searched_by_a_later_pass_not_marked_done_unsearched(tmp_path):
    runner = ByShaRunner(red_from(3, T, W))
    rig = await rig_of(tmp_path, runner)
    gate = GatedEvents(rig.scene.db)
    await rig.restart(event_store=gate)
    await rig.arm(T)
    await rig.tracker.run_pass()
    assert rig.scene.book.searches_pending() == ()

    await rig.scene.book.note_moved('f' * 40, reported_files={F}, still_failing=())
    gated_pass = asyncio.create_task(rig.tracker.run_pass())
    try:
        assert await wait_responsive(
            asyncio.to_thread(gate.entered.wait, MERGE_GATE_BARRIER_TIMEOUT),
            timeout=MERGE_GATE_BARRIER_TIMEOUT, label='the pass emits the closed row',
        ), 'the pass never emitted the closed row, so it was never held mid-pass'
        assert not gated_pass.done()
        before = calls_of(runner)
        (w,) = await rig.arm(W)
    finally:
        gate.release.set()
    await wait_responsive(gated_pass, timeout=MERGE_GATE_BARRIER_TIMEOUT, label='the gated pass ends')

    assert w.episode_id in rig.scene.book.searches_pending()
    assert calls_of(runner) == before

    await rig.tracker.run_pass()

    assert calls_of(runner) > before
    assert rig.scene.book.searches_pending() == ()
    assert (await rig.leaks())[(w.episode_id, G)].leak_class is not LeakClass.PENDING


class FailingPort(Port):
    """A candidates port whose every read fails, as a broken repository read does."""

    async def __call__(
        self, store: ScheduleStore, *, last_green_sha: str, first_red_sha: str, file: str,
    ) -> tuple[Candidate, ...] | None:
        raise RuntimeError('the candidates read failed')


async def test_a_failing_pass_raises_to_the_service_that_runs_it_and_its_episode_stays_pending(tmp_path):
    rig = await rig_of(tmp_path, ByShaRunner(red_from(3, T)), FailingPort())
    (t,) = await rig.arm(T)

    with pytest.raises(RuntimeError, match='the candidates read failed'):
        await rig.tracker.run_pass()

    assert rig.scene.book.searches_pending() == (t.episode_id,)
    assert (await rig.leaks())[(t.episode_id, F)].leak_class is LeakClass.PENDING
