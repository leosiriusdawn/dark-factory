"""The known-red leak tracker's rig: a book in mode on, a tracker over it, and a candidates port.

Shared by test_known_red_leaks.py and test_merge_evidence_readout.py (plans/rotating-merge-test-schedule-prd.md
§7 rows 29 to 37).
"""
from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from _known_red_fakes import BookScene, ByShaRunner, evidence, file_check, make_book

from orchestrator.event_store import EventStore
from orchestrator.merge_known_red_config import MergeKnownRedConfig
from orchestrator.merge_lane.causing_landing import Candidate
from orchestrator.merge_lane.known_red import ArmSource
from orchestrator.merge_lane.known_red_arm import ControlRunner
from orchestrator.merge_lane.known_red_brief import compose_brief
from orchestrator.merge_lane.known_red_leaks import KnownRedLeakTracker, bind_search
from orchestrator.merge_lane.root_control import FileCheck
from orchestrator.merge_test_schedule.leaks import LeakRow
from orchestrator.merge_test_schedule.model import Mode
from orchestrator.merge_test_schedule.state import (
    ScheduleStore,
    left_out_at,
    read_leaks,
    record_move,
)
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig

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
