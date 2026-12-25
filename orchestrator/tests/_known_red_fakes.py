"""Fakes for the known-red book's ports, and a book over a real KnownRedStore and EventStore.

``make_book`` is the one way a test builds a book: every collaborator but the two sqlite
stores is a recording fake the returned :class:`BookScene` exposes.
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from escalation.models import Escalation
from shared.merge_evidence import Check, CheckKind

from orchestrator.event_store import EventStore
from orchestrator.main_health_fix_owner import FixOwner, MainBreak
from orchestrator.merge_known_red_config import MergeKnownRedConfig
from orchestrator.merge_lane.culprit_scan import CheckStatus, TreeProblem, TreeRun
from orchestrator.merge_lane.known_red import (
    ArmEvidence,
    BookLoad,
    BookRow,
    BriefComposer,
    ClearReason,
    KnownRed,
    KnownRedBook,
    KnownRedObserver,
    KnownRedTables,
    plain_brief,
)
from orchestrator.merge_lane.known_red_store import KnownRedStore
from orchestrator.merge_lane.root_control import FileCheck

START = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
ROOT = 'r' * 40
OLDER = 'o' * 40
OTHER = 'x' * 40


def file_check(name: str, file: str = 'pkg/tests/test_probe.py') -> FileCheck:
    """``test_<name>`` of *file*, its id module-relative to ``pkg``."""
    relative = file.split('/', 1)[1] if file.startswith('pkg/') else file
    return FileCheck(Check(CheckKind.TEST, None, f'{relative}::test_{name}'), file)


def failed_run(failing: Sequence[FileCheck], passing: Sequence[FileCheck] = ()) -> TreeRun:
    """A root control in which *failing* failed both runs and *passing* passed."""
    statuses = {check.run_check: CheckStatus.FAIL for check in failing}
    statuses.update({check.run_check: CheckStatus.PASS for check in passing})
    confirm = {check.run_check: CheckStatus.FAIL for check in failing}
    return TreeRun(tree='root', statuses=statuses, confirm=confirm, failure=None, secs=1.0, problem=None)


def evidence(checks: Sequence[FileCheck], sha: str = ROOT) -> ArmEvidence:
    """The control evidence that *checks* failed twice on *sha*."""
    return ArmEvidence.of_control(failed_run(checks), checks, sha)


class GatedRunner:
    """A ControlRunner that sets :attr:`entered`, waits on :attr:`release`, then fails every check twice (or has *problem*)."""

    def __init__(self, problem: TreeProblem | None = None) -> None:
        self.release = asyncio.Event()
        self.entered = asyncio.Event()
        self.calls: list[tuple[str, tuple[FileCheck, ...], float]] = []
        self.problem = problem

    async def __call__(
        self, git_ops: Any, config: Any, module_configs: Any, sha: str, checks: Any, *, budget_secs: float,
    ) -> TreeRun:
        self.calls.append((sha, tuple(checks), budget_secs))
        self.entered.set()
        await self.release.wait()
        if self.problem is not None:
            return TreeRun(tree='root', statuses={}, confirm={}, failure=None, secs=9.0, problem=self.problem)
        statuses = {check.run_check: CheckStatus.FAIL for check in checks}
        return TreeRun(tree='root', statuses=statuses, confirm=statuses, failure=None, secs=2.0, problem=None)


class ByCheckRunner:
    """A ControlRunner that fails the checks named in *failing* twice and passes the rest, or has *problem*.

    *failing* holds module-relative test ids. :attr:`calls` records ``(sha, checks, budget_secs)``.
    """

    def __init__(self, failing: Collection[str] = (), problem: TreeProblem | None = None) -> None:
        self.failing = frozenset(failing)
        self.problem = problem
        self.calls: list[tuple[str, tuple[FileCheck, ...], float]] = []

    async def __call__(
        self, git_ops: Any, config: Any, module_configs: Any, sha: str, checks: Any, *, budget_secs: float,
    ) -> TreeRun:
        listed = tuple(checks)
        self.calls.append((sha, listed, budget_secs))
        if self.problem is not None:
            return TreeRun(tree='root', statuses={}, confirm={}, failure=None, secs=9.0, problem=self.problem)
        failing = [check for check in listed if check.test_id in self.failing]
        passing = [check for check in listed if check.test_id not in self.failing]
        return failed_run(failing, passing)


class ByShaRunner:
    """A ControlRunner whose answer depends on the commit it runs.

    Each mapping is keyed by sha and holds module-relative test ids: *red_at* fail twice, *flaky_at* fail then
    pass, *absent_at* are not in the tree; every other check passes. A sha in *problem_at* has that problem and
    one in *raise_at* raises it. :attr:`calls` records ``(sha, checks, budget_secs)``.
    """

    def __init__(
        self,
        red_at: Mapping[str, Collection[str]] | None = None,
        *,
        problem_at: Mapping[str, TreeProblem] | None = None,
        flaky_at: Mapping[str, Collection[str]] | None = None,
        absent_at: Mapping[str, Collection[str]] | None = None,
        raise_at: Mapping[str, BaseException] | None = None,
    ) -> None:
        self.red_at = dict(red_at or {})
        self.problem_at = dict(problem_at or {})
        self.flaky_at = dict(flaky_at or {})
        self.absent_at = dict(absent_at or {})
        self.raise_at = dict(raise_at or {})
        self.calls: list[tuple[str, tuple[FileCheck, ...], float]] = []

    @property
    def shas(self) -> list[str]:
        return [sha for sha, _, _ in self.calls]

    def _statuses(self, sha: str, check: FileCheck) -> tuple[CheckStatus, CheckStatus | None]:
        if check.test_id in self.red_at.get(sha, ()):
            return CheckStatus.FAIL, CheckStatus.FAIL
        if check.test_id in self.flaky_at.get(sha, ()):
            return CheckStatus.FAIL, CheckStatus.PASS
        if check.test_id in self.absent_at.get(sha, ()):
            return CheckStatus.ABSENT, None
        return CheckStatus.PASS, None

    async def __call__(
        self, git_ops: Any, config: Any, module_configs: Any, sha: str, checks: Any, *, budget_secs: float,
    ) -> TreeRun:
        listed = tuple(checks)
        self.calls.append((sha, listed, budget_secs))
        if sha in self.raise_at:
            raise self.raise_at[sha]
        if sha in self.problem_at:
            return TreeRun(tree='root', statuses={}, confirm={}, failure=None, secs=9.0, problem=self.problem_at[sha])
        statuses: dict[Check, CheckStatus] = {}
        confirm: dict[Check, CheckStatus] = {}
        for check in listed:
            first, second = self._statuses(sha, check)
            statuses[check.run_check] = first
            if second is not None:
                confirm[check.run_check] = second
        return TreeRun(tree='root', statuses=statuses, confirm=confirm, failure=None, secs=1.0, problem=None)


class FakeFiler:
    """Records each MainBreak; files task ``'1001'``, ``'1002'``, … in order."""

    def __init__(self) -> None:
        self.breaks: list[MainBreak] = []
        self._next = 1000

    async def ensure(self, brk: MainBreak, *, project_root: str) -> FixOwner:
        self.breaks.append(brk)
        self._next += 1
        return FixOwner(brk.signature, task_id=str(self._next), filed=True)


class FakeOwnerStatus:
    """Answers each task id's status from :attr:`statuses`; an unknown id reads ``'pending'``."""

    def __init__(self) -> None:
        self.statuses: dict[str, str | None] = {}

    async def __call__(self, task_id: str) -> str | None:
        return self.statuses.get(task_id, 'pending')


class FakeEscalations:
    """The slice of ``escalation/queue.py::EscalationQueue`` the book and sentinel_l1 call."""

    def __init__(self) -> None:
        self.filed: list[Escalation] = []
        self.status: dict[str, str] = {}
        #: The task id of each get_by_task lookup, in order.
        self.lookups: list[str] = []
        #: Submits that raise before the next one files.
        self.failing_submits = 0

    def make_id(self, key: str) -> str:
        return f'esc-{key}-{len(self.filed) + 1}'

    def submit(self, escalation: Escalation) -> str:
        if self.failing_submits:
            self.failing_submits -= 1
            raise ConnectionError('escalation queue unavailable')
        self.filed.append(escalation)
        self.status[escalation.id] = 'pending'
        return escalation.id

    def get_by_task(
        self, task_id: str, status: str | None = None, level: int | None = None, agent_role: str | None = None,
    ) -> list[Escalation]:
        self.lookups.append(task_id)
        return [
            esc for esc in self.filed
            if esc.task_id == task_id
            and (status is None or self.status[esc.id] == status)
            and (level is None or esc.level == level)
            and (agent_role is None or esc.agent_role == agent_role)
        ]

    def has_open_l1(self, task_id: str, **_: Any) -> bool:
        return bool(self.get_by_task(task_id, status='pending', level=1))

    def get_pending(self) -> list[Escalation]:
        return [esc for esc in self.filed if self.status[esc.id] == 'pending']

    def resolve(self, escalation_id: str, resolution: str, dismiss: bool = False, **_: Any) -> None:
        self.status[escalation_id] = 'resolved'

    def of_category(self, category: str) -> list[Escalation]:
        return [esc for esc in self.filed if esc.category == category]


class GatedLoadTables:
    """*store* whose load, once :attr:`gated`, sets :attr:`loaded` after its read and waits on :attr:`release`.

    The wait is in the load's own thread, so the event loop runs on while the book holds a stale read.
    """

    def __init__(self, store: KnownRedStore) -> None:
        self.store = store
        self.gated = False
        self.loaded = threading.Event()
        self.release = threading.Event()

    def load(self, *, armed_since: datetime | None = None, keep: Collection[int] = ()) -> BookLoad:
        loaded = self.store.load(armed_since=armed_since, keep=keep)
        if self.gated:
            self.loaded.set()
            self.release.wait()
        return loaded

    def insert_open(self, entry: KnownRed, **kwargs: Any) -> BookRow | None:
        return self.store.insert_open(entry, **kwargs)

    def update_open(self, entry_id: int, changes: Mapping[str, Any]) -> bool:
        return self.store.update_open(entry_id, changes)

    def bump_release(self, request_id: str) -> int:
        return self.store.bump_release(request_id)

    def clear_open(self, file: str, **kwargs: Any) -> tuple[BookRow, ...]:
        return self.store.clear_open(file, **kwargs)


@dataclass
class FakeAncestry:
    """``is_ancestor(ancestor, descendant)``: True for a commit itself, else :attr:`known`, else None."""

    known: dict[tuple[str, str], bool] = field(default_factory=dict)

    def __call__(self, ancestor: str, descendant: str) -> bool | None:
        if ancestor == descendant:
            return True
        return self.known.get((ancestor, descendant))


@dataclass
class RecordingObserver:
    armed: list[tuple[KnownRed, ...]] = field(default_factory=list)
    cleared: list[tuple[tuple[KnownRed, ...], ClearReason, str | None]] = field(default_factory=list)

    def on_armed(self, entries: tuple[KnownRed, ...]) -> None:
        self.armed.append(entries)

    def on_cleared(self, entries: tuple[KnownRed, ...], reason: ClearReason, moved_sha: str | None) -> None:
        self.cleared.append((entries, reason, moved_sha))


@dataclass(frozen=True)
class FanOutObserver:
    """Tells every one of *observers*, in order."""

    observers: tuple[KnownRedObserver, ...]

    def on_armed(self, entries: tuple[KnownRed, ...]) -> None:
        for observer in self.observers:
            observer.on_armed(entries)

    def on_cleared(self, entries: tuple[KnownRed, ...], reason: ClearReason, moved_sha: str | None) -> None:
        for observer in self.observers:
            observer.on_cleared(entries, reason, moved_sha)


@dataclass
class Clock:
    now: datetime = START

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **delta: float) -> datetime:
        self.now = self.now + timedelta(**delta)
        return self.now


@dataclass
class BookScene:
    """A book and every fake it was built over."""

    db: Path
    store: KnownRedStore
    event_store: EventStore
    filer: FakeFiler
    owners: FakeOwnerStatus
    escalations: FakeEscalations
    ancestry: FakeAncestry
    observer: RecordingObserver
    clock: Clock
    settings: dict[str, Any]
    #: Told beside :attr:`observer`, e.g. a leak tracker under test.
    listener: KnownRedObserver | None = None
    composer: BriefComposer = plain_brief
    #: Set by reopen, which make_book calls before handing the scene out.
    book: KnownRedBook = field(init=False)

    async def reopen(self, tables: KnownRedTables | None = None) -> KnownRedBook:
        """A fresh book over the same stores and fakes (or over *tables*), as a restart builds one."""
        self.book = await _open(self, self.store if tables is None else tables)
        return self.book

    def events(self, transition: str | None = None) -> list[tuple[str | None, dict[str, Any]]]:
        """``(task_id, data)`` of each ``main_known_red`` row, oldest first."""
        with sqlite3.connect(self.db) as conn:
            rows = conn.execute(
                "SELECT task_id, data FROM events WHERE event_type = 'main_known_red' ORDER BY id",
            ).fetchall()
        decoded = [(task_id, json.loads(data)) for task_id, data in rows]
        return [row for row in decoded if transition is None or row[1]['transition'] == transition]


async def _open(scene: BookScene, tables: KnownRedTables) -> KnownRedBook:
    return await KnownRedBook.load(
        tables=tables,
        event_store=scene.event_store,
        settings=lambda: MergeKnownRedConfig(**scene.settings),
        escalation_queue=scene.escalations,
        filer=scene.filer,
        owner_status=scene.owners,
        project_root=str(scene.db.parent),
        is_ancestor=scene.ancestry,
        observer=scene.observer if scene.listener is None else FanOutObserver((scene.observer, scene.listener)),
        composer=scene.composer,
        clock=scene.clock,
    )


async def make_book(
    tmp_path: Path,
    *,
    tables_db: Path | None = None,
    observer: KnownRedObserver | None = None,
    composer: BriefComposer = plain_brief,
    **settings: Any,
) -> BookScene:
    """A book over ``<tmp_path>/runs.db``, its settings *settings* over the config defaults.

    *tables_db* puts the book's tables in another file than the events, for a broken store. *observer* is
    told of arms and clears beside the scene's RecordingObserver, and *composer* writes the fix-task brief.
    """
    db = tmp_path / 'runs.db'
    scene = BookScene(
        db=db,
        store=KnownRedStore(db if tables_db is None else tables_db),
        event_store=EventStore(db, run_id='known-red-test'),
        filer=FakeFiler(),
        owners=FakeOwnerStatus(),
        escalations=FakeEscalations(),
        ancestry=FakeAncestry(),
        observer=RecordingObserver(),
        clock=Clock(),
        settings=dict(settings),
        listener=observer,
        composer=composer,
    )
    await scene.reopen()
    return scene


def mapping_of(entries: tuple[KnownRed, ...]) -> Mapping[str, KnownRed]:
    """*entries* by module-relative test id."""
    return {entry.check.test_id: entry for entry in entries}
