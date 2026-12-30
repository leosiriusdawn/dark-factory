"""The known-red book: the one record of "this test fails on main, since this commit, owned by this fix task".

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 (invariants K1, K2, K7, K9, K10). The book
depends on the :class:`KnownRedTables` protocol it declares here; the sqlite tables are
``merge_lane/known_red_store.py::KnownRedStore``, which the harness and the CLI construct.
"""
from __future__ import annotations

import asyncio
import dataclasses
import logging
import uuid
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any, Protocol

from escalation.categories import EscalationCategory
from escalation.models import Escalation
from shared.task_statuses import OwnerLiveness, owner_liveness

from orchestrator.event_store import EventStore, EventType
from orchestrator.main_health_fix_owner import FixOwner, MainBreak
from orchestrator.merge_known_red_config import MergeKnownRedConfig
from orchestrator.merge_lane.culprit_scan import TreeRun
from orchestrator.merge_lane.root_control import FileCheck, failed_twice
from orchestrator.sentinel_l1 import SentinelL1, file_sentinel_l1, resolve_sentinel_l1

logger = logging.getLogger(__name__)


class ArmSource(StrEnum):
    """What proved an entry's two failures on one main commit; each value is its member name."""

    ROOT_CONTROL = 'ROOT_CONTROL'
    SCAN = 'SCAN'
    PROBE = 'PROBE'
    AUDIT = 'AUDIT'


class ClearReason(StrEnum):
    """Why an entry closed; each value is its member name."""

    PASSED_AT_LANDING = 'PASSED_AT_LANDING'
    ABSENT_AT_LANDING = 'ABSENT_AT_LANDING'
    OPERATOR = 'OPERATOR'


@dataclass(frozen=True)
class KnownRed:
    """One open check failing on main (PRD §6.7, fields verbatim)."""

    check: FileCheck
    collects: bool            # False = the file does not collect; recorded and owned, never covered
    episode_id: str           # checks of one file open at the same time; and entries one landing caused
    first_red_sha: str        # oldest main commit on which the check failed twice
    last_green_sha: str | None
    armed_by: ArmSource
    armed_at: datetime
    fix_task_id: str | None
    passed_over: int
    expired_at: datetime | None


@dataclass(frozen=True)
class Cover:
    """What one dispatch may subtract; given to the local runner, shipped to a remote."""

    root_sha: str
    checks: tuple[FileCheck, ...]


@dataclass(frozen=True)
class MainRedRelease:
    """A red verify whose failing checks all fail on main: the request is released, not blamed."""

    checks: tuple[FileCheck, ...]
    first_red_sha: str


class KnownRedViolation(ValueError):
    """An invariant of the book refused a change; the message names the invariant and the values."""

    def __init__(self, invariant: str, detail: str) -> None:
        super().__init__(f'{invariant}: {detail}')
        self.invariant = invariant


class KnownRedLoadError(Exception):
    """The book's tables could not be read or hold a row that is not a known-red entry."""


class KnownRedWriteError(Exception):
    """The book's tables refused a write: the database cannot be opened or written."""


@dataclass(frozen=True)
class BookRow:
    """One row of ``main_known_red``: the entry and the book's own bookkeeping beside it."""

    entry_id: int
    entry: KnownRed
    search_done_at: datetime | None = None
    brief_note: str | None = None
    replacements: int = 0
    cleared_at: datetime | None = None
    cleared_reason: ClearReason | None = None
    cleared_by: str | None = None
    cleared_note: str | None = None
    cause_hint: str | None = None

    @property
    def is_open(self) -> bool:
        return self.cleared_at is None


@dataclass(frozen=True)
class BookLoad:
    """Every row the tables hold and the persisted release count of each request."""

    rows: tuple[BookRow, ...]
    releases: Mapping[str, int]


class KnownRedTables(Protocol):
    """The persistence the book writes through; every call is blocking and the book offloads it."""

    def load(self, *, armed_since: datetime | None = None, keep: Collection[int] = ()) -> BookLoad:
        """The rows and every release count; raises KnownRedLoadError when the tables cannot be read.

        With *armed_since* None every row; otherwise the open rows, the rows armed after
        *armed_since*, and the rows *keep* names, whatever their state.
        """
        ...

    def insert_open(
        self,
        entry: KnownRed,
        *,
        search_done_at: datetime | None = None,
        brief_note: str | None = None,
        replacements: int = 0,
        cause_hint: str | None = None,
    ) -> BookRow | None:
        """A new open row for *entry*; None when its check already has an open row.

        Every write raises KnownRedWriteError when the tables refuse it.
        """
        ...

    def update_open(self, entry_id: int, changes: Mapping[str, Any]) -> bool:
        """Apply *changes* to an open row; False when the row is cleared or absent."""
        ...

    def bump_release(self, request_id: str) -> int:
        """Count one more release of *request_id* and return the persisted total."""
        ...

    def clear_open(
        self, file: str, *, test_id: str | None = None, reason: ClearReason, by: str, note: str | None, at: datetime,
    ) -> tuple[BookRow, ...]:
        """Close every open row of *file* (or only *test_id*'s) and return them as cleared."""
        ...


# ---------------------------------------------------------------------------
# Evidence and ports
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ArmEvidence:
    """The checks proven to fail twice on main commit *sha* (K1); the caller builds it from its own runs."""

    sha: str
    failed_twice: frozenset[FileCheck]

    @classmethod
    def of_control(cls, run: TreeRun, checks: Collection[FileCheck], sha: str) -> ArmEvidence:
        """The evidence of a root control *run* of *checks* on *sha*."""
        return cls(sha=sha, failed_twice=failed_twice(run, checks))


class FixTaskFiler(Protocol):
    """Adopts or files the fix task of one break; ``main_health_fix_owner.py::MainFixTaskFiler`` is one."""

    async def ensure(self, brk: MainBreak, *, project_root: str) -> FixOwner: ...


#: A task id's live status, None when it cannot be read.
OwnerStatus = Callable[[str], Awaitable[str | None]]


class TaskReader(Protocol):
    """``chronic_flake.py::SchedulerChronicFlakeTaskClient``'s one read: ``(task, error)``, never raising."""

    async def get_task(self, task_id: str) -> tuple[dict | None, Exception | None]: ...


def task_owner_status(client: TaskReader) -> OwnerStatus:
    """The production :data:`OwnerStatus`: *client*'s live read of a task's status, None when unread."""

    async def status(task_id: str) -> str | None:
        task, _error = await client.get_task(task_id)
        raw = None if task is None else task.get('status')
        return raw if isinstance(raw, str) and raw else None

    return status

#: ``is_ancestor(ancestor, descendant)``: True or False, None when it cannot be told.
Ancestry = Callable[[str, str], bool | None]


def unknown_ancestry(ancestor: str, descendant: str) -> bool | None:
    """An :data:`Ancestry` that can never tell, so nothing is covered; leaf B3 supplies the git-backed one."""
    return None

#: The fix task's brief from an episode's entries and the search's note.
BriefComposer = Callable[[Sequence[KnownRed], str | None], str]


class KnownRedObserver(Protocol):
    """Told of each persisted arm and clear, under the book's lock: it must not block or call the book."""

    def on_armed(self, entries: tuple[KnownRed, ...]) -> None: ...

    def on_cleared(self, entries: tuple[KnownRed, ...], reason: ClearReason, moved_sha: str | None) -> None:
        """*moved_sha* is the move of main that cleared *entries*; None for a clear that was no move."""
        ...


class NullObserver:
    """The default observer: hears everything, does nothing."""

    def on_armed(self, entries: tuple[KnownRed, ...]) -> None:
        return None

    def on_cleared(self, entries: tuple[KnownRed, ...], reason: ClearReason, moved_sha: str | None) -> None:
        return None


def plain_brief(entries: Sequence[KnownRed], note: str | None) -> str:
    """A plain fix-task brief: each check, the first-red and last-green commits, and how it was armed."""
    lines = [f'{len(entries)} test check(s) fail on main and are recorded in the known-red book:']
    lines.extend(
        f'- {entry.check.file}: {entry.check.test_id} (armed by {entry.armed_by.value} at '
        f'{entry.armed_at.isoformat()})'
        for entry in sorted(entries, key=lambda e: e.check.test_id)
    )
    first = entries[0] if entries else None
    if first is not None:
        lines.append(f'First failed twice on main commit {first.first_red_sha}.')
        lines.append(f'Last green main commit: {first.last_green_sha or "unknown"}.')
    if note:
        lines.append(note)
    return '\n'.join(lines)


# ---------------------------------------------------------------------------
# The main_known_red event
# ---------------------------------------------------------------------------


class Transition(StrEnum):
    ARMED = 'armed'
    EXTENDED = 'extended'
    OWNER_FILED = 'owner_filed'
    CLEARED = 'cleared'
    EXPIRED = 'expired'
    OWNER_REPLACED = 'owner_replaced'
    STORM = 'storm'


#: At most this many test ids are written on one main_known_red row; the rest are counted.
TEST_IDS_CAP = 20

#: ``by`` of a clear the lane made at a move of main.
LANE = 'lane'

#: The trailing window the storm guard counts root-control arms over.
STORM_WINDOW = timedelta(hours=24)

#: The ``agent_role`` of every escalation the book files.
ROLE = 'orchestrator-known-red'
STORM_SENTINEL = '__known_red_storm__'
UNLOADABLE_SENTINEL = '__known_red_book_unloadable__'
EXPIRED_SENTINEL_PREFIX = '__known_red_expired__'

#: The MainBreak category of every fix task the book files; its signature is the episode's.
FIX_CATEGORY = 'known_red'


def known_red_event_data(
    transition: Transition,
    entries: Sequence[KnownRed] = (),
    *,
    source: ArmSource | None = None,
    reason: ClearReason | None = None,
    by: str | None = None,
    moved_sha: str | None = None,
    replacements: int = 0,
    armed_files_24h: int = 0,
) -> dict[str, Any]:
    """One ``main_known_red`` row's data for *entries* of one (episode, file); exactly the fixed keys."""
    first = entries[0] if entries else None
    test_ids = sorted(entry.check.test_id for entry in entries)
    return {
        'transition': transition.value,
        'episode_id': None if first is None else first.episode_id,
        'file': None if first is None else first.check.file,
        'module': None if first is None else first.check.module,
        'test_ids': test_ids[:TEST_IDS_CAP],
        'test_ids_overflow': max(0, len(test_ids) - TEST_IDS_CAP),
        'first_red_sha': None if first is None else first.first_red_sha,
        'last_green_sha': None if first is None else first.last_green_sha,
        'source': None if source is None else source.value,
        'reason': None if reason is None else reason.value,
        'by': by,
        'moved_sha': moved_sha,
        'fix_task_id': None if first is None else first.fix_task_id,
        'passed_over': max((entry.passed_over for entry in entries), default=0),
        'collects': True if first is None else first.collects,
        'replacements': replacements,
        'armed_files_24h': armed_files_24h,
    }


def group_by_episode_file(entries: Iterable[KnownRed]) -> list[tuple[KnownRed, ...]]:
    """*entries* grouped by (episode, file), in first-seen order: one event row each."""
    grouped: dict[tuple[str, str], list[KnownRed]] = {}
    for entry in entries:
        grouped.setdefault((entry.episode_id, entry.check.file), []).append(entry)
    return [tuple(group) for group in grouped.values()]


def status_entries(entries: Iterable[KnownRed], now: datetime) -> list[dict[str, Any]]:
    """One item per open (episode, file): the status block's and ``orchestrator known-red list``'s rows."""
    return [
        {
            'episode_id': group[0].episode_id,
            'file': group[0].check.file,
            'test_ids': sorted(entry.check.test_id for entry in group),
            'first_red_sha': group[0].first_red_sha,
            'age_secs': int((now - min(entry.armed_at for entry in group)).total_seconds()),
            'fix_task_id': group[0].fix_task_id,
            'passed_over': max(entry.passed_over for entry in group),
        }
        for group in group_by_episode_file(entries)
    ]


def _require_k1(checks: Sequence[FileCheck], first_red_sha: str, evidence: ArmEvidence) -> None:
    if evidence.sha != first_red_sha:
        raise KnownRedViolation(
            'K1', f'evidence is of commit {evidence.sha}, the entries would be armed on {first_red_sha}',
        )
    unproven = [check.test_id for check in checks if check not in evidence.failed_twice]
    if unproven:
        raise KnownRedViolation('K1', f'{unproven} did not fail twice on {first_red_sha}')


def _utc_now() -> datetime:
    return datetime.now(UTC)


# ---------------------------------------------------------------------------
# The book
# ---------------------------------------------------------------------------


class KnownRedBook:
    """The open known-red entries of one project, persisted through :class:`KnownRedTables`.

    Every public writer and :meth:`tick` hold one lock, so the in-memory rows always equal the
    persisted ones: a lane write never lands between a tick's read of the tables and its use of them.
    A write the tables refuse leaves the book as it was and makes it read not ok (K9) until a tick
    loads the tables again.
    """

    def __init__(
        self,
        *,
        tables: KnownRedTables,
        event_store: EventStore | None,
        settings: Callable[[], MergeKnownRedConfig],
        escalation_queue: Any,
        filer: FixTaskFiler | None,
        owner_status: OwnerStatus | None,
        project_root: str,
        is_ancestor: Ancestry,
        observer: KnownRedObserver,
        composer: BriefComposer,
        clock: Callable[[], datetime],
        loaded: BookLoad,
        load_error: str | None = None,
    ) -> None:
        self._tables = tables
        self._event_store = event_store
        self._settings = settings
        self._escalations = escalation_queue
        self._filer = filer
        self._owner_status = owner_status
        self._project_root = project_root
        self._is_ancestor = is_ancestor
        self._observer = observer
        self._composer = composer
        self._clock = clock
        self._rows: dict[int, BookRow] = {row.entry_id: row for row in loaded.rows}
        self._releases: dict[str, int] = dict(loaded.releases)
        self._load_error = load_error
        self._lock = asyncio.Lock()
        # Unknown after a load, so the first calm tick resolves any storm L1 a previous run left open.
        self._storm_l1_may_be_open = True

    @classmethod
    async def load(
        cls,
        *,
        tables: KnownRedTables,
        event_store: EventStore | None,
        settings: Callable[[], MergeKnownRedConfig],
        escalation_queue: Any,
        filer: FixTaskFiler | None,
        owner_status: OwnerStatus | None,
        project_root: str,
        is_ancestor: Ancestry,
        observer: KnownRedObserver | None = None,
        composer: BriefComposer = plain_brief,
        clock: Callable[[], datetime] = _utc_now,
    ) -> KnownRedBook:
        """The book restored from *tables* (K10).

        Named ``load``, not ``open``: :meth:`open` is the PRD's list of open entries.
        """
        load_error: str | None = None
        try:
            loaded = await asyncio.to_thread(tables.load, armed_since=clock() - STORM_WINDOW)
        except KnownRedLoadError as exc:
            # K9: an unreadable book starts empty, says so, and the lane behaves as today.
            loaded, load_error = BookLoad(rows=(), releases={}), str(exc)
        book = cls(
            tables=tables, event_store=event_store, settings=settings, escalation_queue=escalation_queue,
            filer=filer, owner_status=owner_status, project_root=project_root, is_ancestor=is_ancestor,
            observer=observer or NullObserver(), composer=composer, clock=clock, loaded=loaded,
            load_error=load_error,
        )
        if load_error is not None:
            await book._alarm_unloadable(load_error)
        return book

    # -- reading ------------------------------------------------------------

    def _open_rows(self) -> list[BookRow]:
        return [row for _, row in sorted(self._rows.items()) if row.is_open]

    def _open_row_of(self, check: FileCheck) -> BookRow | None:
        return next((row for row in self._open_rows() if row.entry.check == check), None)

    def _episode_rows(self, episode_id: str) -> list[BookRow]:
        return [row for row in self._open_rows() if row.entry.episode_id == episode_id]

    @property
    def settings(self) -> MergeKnownRedConfig:
        """The live ``merge_known_red`` settings, read at each call."""
        return self._settings()

    def open(self) -> tuple[KnownRed, ...]:
        """Every open entry, in arming order."""
        return tuple(row.entry for row in self._open_rows())

    def _behind(self, entry: KnownRed, root_sha: str) -> bool | None:
        return self._is_ancestor(entry.first_red_sha, root_sha)

    def _covers(self, entry: KnownRed, root_sha: str, member_task_ids: Collection[str]) -> bool:
        if not entry.collects or entry.fix_task_id in member_task_ids:
            return False
        return self._behind(entry, root_sha) is True

    def _in_storm_window(self, entry: KnownRed, now: datetime) -> bool:
        return entry.armed_by is ArmSource.ROOT_CONTROL and entry.armed_at > now - STORM_WINDOW

    def cover_for(self, root_sha: str, *, member_task_ids: Collection[str]) -> Cover:
        """What a dispatch on *root_sha* may subtract (K2): never an entry a member of its tree owns.

        While the storm guard is on, no root-control entry armed inside its window is covered.
        """
        now = self._clock()
        storming = self.storming(now)
        checks = sorted(
            (
                entry.check for entry in self.open()
                if self._covers(entry, root_sha, member_task_ids)
                and not (storming and self._in_storm_window(entry, now))
            ),
            key=lambda check: (check.file, check.test_id),
        )
        return Cover(root_sha=root_sha, checks=tuple(checks))

    def _storm_files(self, now: datetime) -> frozenset[str]:
        """Distinct files the root control armed in the trailing window, cleared rows included."""
        return frozenset(row.entry.check.file for row in self._rows.values() if self._in_storm_window(row.entry, now))

    def storming_now(self) -> bool:
        """:meth:`storming` at the book's own clock."""
        return self.storming(self._clock())

    def storming(self, now: datetime) -> bool:
        """True while more than ``arm_storm_files`` files were armed by the control in 24 hours (D8, INV-4)."""
        return len(self._storm_files(now)) > self._settings().arm_storm_files

    def status(self, now: datetime) -> dict[str, Any]:
        """The ``known_red`` block of the merge-halt status and the lane snapshot."""
        return {
            'mode': self._settings().mode.value,
            'ok': self._load_error is None,
            'reason': self._load_error,
            'storm': self.storming(now),
            'entries': status_entries(self.open(), now),
        }

    def owned_by(self, task_ids: Collection[str]) -> frozenset[FileCheck]:
        """The open entries whose fix task is one of *task_ids*."""
        return frozenset(
            entry.check for entry in self.open() if entry.fix_task_id is not None and entry.fix_task_id in task_ids
        )

    def must_run_files(self, root_sha: str) -> frozenset[str]:
        """The files of open entries that may be red at *root_sha*; an unknown ancestry counts."""
        return frozenset(entry.check.file for entry in self.open() if self._behind(entry, root_sha) is not False)

    def still_covers(self, cover: Cover) -> bool:
        """False once any entry *cover* lists has cleared."""
        open_checks = {entry.check for entry in self.open()}
        return all(check in open_checks for check in cover.checks)

    # -- writing ------------------------------------------------------------

    def _put(self, row: BookRow) -> None:
        self._rows[row.entry_id] = row

    async def _emit(self, transition: Transition, entries: Sequence[KnownRed], **extra: Any) -> None:
        if self._event_store is None:
            return
        data = known_red_event_data(transition, entries, **extra)
        await asyncio.to_thread(
            self._event_store.emit, EventType.main_known_red, task_id=data['fix_task_id'], data=data,
        )

    async def _write_failed(self, exc: KnownRedWriteError) -> None:
        logger.warning('known-red: the tables refused a write; the book reads not ok: %s', exc)
        if self._load_error is None:
            self._load_error = str(exc)
            await self._alarm_unloadable(str(exc))

    async def _update(self, row: BookRow, changes: Mapping[str, Any], updated: BookRow) -> bool:
        try:
            applied = await asyncio.to_thread(self._tables.update_open, row.entry_id, changes)
        except KnownRedWriteError as exc:
            await self._write_failed(exc)
            return False
        if applied:
            self._put(updated)
        return applied

    async def _move_back(self, row: BookRow, first_red_sha: str) -> None:
        entry = row.entry
        if first_red_sha == entry.first_red_sha or self._is_ancestor(first_red_sha, entry.first_red_sha) is not True:
            return
        moved = dataclasses.replace(row, entry=dataclasses.replace(entry, first_red_sha=first_red_sha))
        await self._update(row, {'first_red_sha': first_red_sha}, moved)

    async def _insert(self, entry: KnownRed) -> KnownRed | None:
        try:
            written = await asyncio.to_thread(self._tables.insert_open, entry)
        except KnownRedWriteError as exc:
            await self._write_failed(exc)
            return None
        if written is None:
            # The book holds no open row of the check (arm skips those), so the tables hold one it
            # could not load: K9 leaves the check unarmed, its red on the ordinary path.
            logger.warning(
                'known-red: %s has an open row the book did not load (%s); not armed',
                entry.check.test_id, self._load_error or 'written outside the book',
            )
            return None
        self._put(written)
        return written.entry

    async def arm(
        self,
        checks: Sequence[FileCheck],
        *,
        first_red_sha: str,
        source: ArmSource,
        evidence: ArmEvidence,
        collects: bool = True,
        fix_task_id: str | None = None,
        last_green_sha: str | None = None,
    ) -> tuple[KnownRed, ...]:
        """Record *checks* as failing on main since *first_red_sha*; the entries this call opened.

        K1: every check must be in *evidence*, proven on *first_red_sha* itself. An open
        check is not armed again; an older *first_red_sha* moves its first red back.
        """
        unique = tuple(dict.fromkeys(checks))
        _require_k1(unique, first_red_sha, evidence)
        async with self._lock:
            return await self._arm(
                unique, first_red_sha=first_red_sha, source=source, collects=collects, fix_task_id=fix_task_id,
                last_green_sha=last_green_sha,
            )

    async def _arm(
        self,
        unique: Sequence[FileCheck],
        *,
        first_red_sha: str,
        source: ArmSource,
        collects: bool,
        fix_task_id: str | None,
        last_green_sha: str | None,
    ) -> tuple[KnownRed, ...]:
        now = self._clock()
        from_control = source is ArmSource.ROOT_CONTROL
        if from_control and self.storming(now):
            return ()
        prior = {row.entry.check.file: row.entry for row in self._open_rows()}
        fresh_episode = uuid.uuid4().hex
        opened: list[KnownRed] = []
        for check in unique:
            row = self._open_row_of(check)
            if row is not None:
                await self._move_back(row, first_red_sha)
                continue
            same_file = prior.get(check.file)
            entry = KnownRed(
                check=check, collects=collects,
                episode_id=fresh_episode if same_file is None else same_file.episode_id,
                first_red_sha=first_red_sha, last_green_sha=last_green_sha, armed_by=source, armed_at=now,
                fix_task_id=fix_task_id or (None if same_file is None else same_file.fix_task_id),
                passed_over=0, expired_at=None,
            )
            written = await self._insert(entry)
            if written is not None:
                opened.append(written)
        await self._announce_armed(opened, prior, source)
        if from_control and self.storming(now):
            await self._start_storm(now)
        if not self._settings().search:
            for episode_id in dict.fromkeys(entry.episode_id for entry in opened):
                await self._file_episode(episode_id)
        return tuple(opened)

    async def _announce_armed(
        self, opened: Sequence[KnownRed], prior: Mapping[str, KnownRed], source: ArmSource,
    ) -> None:
        for group in group_by_episode_file(opened):
            transition = Transition.EXTENDED if group[0].check.file in prior else Transition.ARMED
            await self._emit(transition, group, source=source)
        if opened:
            self._observer.on_armed(tuple(opened))

    async def _clear_rows(
        self,
        rows: Sequence[BookRow],
        *,
        reason: ClearReason,
        by: str,
        note: str | None,
        moved_sha: str | None,
    ) -> tuple[KnownRed, ...]:
        now = self._clock()
        changes = {'cleared_at': now, 'cleared_reason': reason, 'cleared_by': by, 'cleared_note': note}
        cleared: list[KnownRed] = []
        for row in rows:
            closed = dataclasses.replace(row, cleared_at=now, cleared_reason=reason, cleared_by=by, cleared_note=note)
            if await self._update(row, changes, closed):
                cleared.append(row.entry)
            # Otherwise it was cleared elsewhere (the operator CLI): the next tick's re-read announces it.
        for group in group_by_episode_file(cleared):
            await self._emit(Transition.CLEARED, group, reason=reason, by=by, moved_sha=moved_sha)
        if cleared:
            self._observer.on_cleared(tuple(cleared), reason, moved_sha)
        return tuple(cleared)

    async def note_moved(
        self,
        moved_sha: str,
        *,
        reported_files: Collection[str],
        still_failing: Collection[FileCheck],
        absent_files: Collection[str] = (),
    ) -> tuple[KnownRed, ...]:
        """Clear by evidence of a move of main (K7); the entries cleared.

        *reported_files* are the files the move's verify did not exclude and whose module
        test leg wrote a report; *still_failing* are the checks among its failing ids. An
        entry that does not collect clears at any move reporting its file. An entry of one
        of *absent_files*, gone from *moved_sha*'s tree, clears as ABSENT_AT_LANDING.
        """
        async with self._lock:
            targets = [
                row for row in self._open_rows()
                if row.entry.check.file in reported_files
                and (not row.entry.collects or row.entry.check not in still_failing)
            ]
            gone = [row for row in targets if row.entry.check.file in absent_files]
            passed = [row for row in targets if row.entry.check.file not in absent_files]
            absent = await self._clear_rows(
                gone, reason=ClearReason.ABSENT_AT_LANDING, by=LANE, note=None, moved_sha=moved_sha,
            )
            return absent + await self._clear_rows(
                passed, reason=ClearReason.PASSED_AT_LANDING, by=LANE, note=None, moved_sha=moved_sha,
            )

    async def clear(self, check: FileCheck, *, reason: ClearReason, by: str, note: str | None = None) -> None:
        """Clear *check*'s open entry; an operator clear needs a reason text."""
        if reason is ClearReason.OPERATOR and not (note and note.strip()):
            raise KnownRedViolation('operator-clear', f'clearing {check.test_id} by {by!r} needs a reason text')
        async with self._lock:
            row = self._open_row_of(check)
            if row is not None:
                await self._clear_rows([row], reason=reason, by=by, note=note, moved_sha=None)

    async def note_release(self, request_id: str) -> int:
        """Count one more release of *request_id*; the persisted total, or the book's own when the write fails."""
        async with self._lock:
            try:
                total = await asyncio.to_thread(self._tables.bump_release, request_id)
            except KnownRedWriteError as exc:
                await self._write_failed(exc)
                total = self._releases.get(request_id, 0) + 1
            self._releases[request_id] = total
            return total

    def searches_pending(self) -> tuple[str, ...]:
        """The open episodes whose search has not ended, in arming order; an episode is done once any row is."""
        rows = self._rows_by(lambda row: row.entry.episode_id)
        return tuple(
            episode_id for episode_id, episode in rows.items()
            if not any(row.search_done_at is not None for row in episode)
        )

    async def note_search_done(
        self, episode_id: str, brief_note: str | None = None, *, cause_hint: str | None = None,
    ) -> None:
        """The search for *episode_id*'s cause ended; its fix task is due, with *brief_note* in the brief.

        A *cause_hint*, the causing landing's sha, keys the fix task in place of the episode id.
        """
        async with self._lock:
            now = self._clock()
            changes = {'search_done_at': now, 'brief_note': brief_note, 'cause_hint': cause_hint}
            for row in self._episode_rows(episode_id):
                updated = dataclasses.replace(row, search_done_at=now, brief_note=brief_note, cause_hint=cause_hint)
                await self._update(row, changes, updated)

    async def join_episodes(self, keep: str, absorbed: str) -> bool:
        """Move *absorbed*'s entries into *keep*; False when either is absent or already has a fix task.

        Each entry keeps its own search note, and the fix task's brief carries every distinct note of the episode.
        """
        async with self._lock:
            return await self._join_episodes(keep, absorbed)

    async def _join_episodes(self, keep: str, absorbed: str) -> bool:
        kept_rows, absorbed_rows = self._episode_rows(keep), self._episode_rows(absorbed)
        if keep == absorbed or not kept_rows or not absorbed_rows:
            return False
        if any(row.entry.fix_task_id for row in (*kept_rows, *absorbed_rows)):
            return False
        for row in absorbed_rows:
            joined = dataclasses.replace(row, entry=dataclasses.replace(row.entry, episode_id=keep))
            await self._update(row, {'episode_id': keep}, joined)
        return True

    # -- escalations ---------------------------------------------------------

    async def _file_l1(self, l1: SentinelL1) -> None:
        await asyncio.to_thread(file_sentinel_l1, self._escalations, l1)

    async def _resolve_l1(self, sentinel: str, resolution: str) -> None:
        await asyncio.to_thread(resolve_sentinel_l1, self._escalations, sentinel, resolution, agent_role=ROLE)

    async def _alarm_unloadable(self, reason: str) -> None:
        logger.warning('known-red: the book cannot read or write its tables: %s', reason)
        await self._file_l1(SentinelL1(
            sentinel=UNLOADABLE_SENTINEL,
            category=EscalationCategory.KNOWN_RED_BOOK_UNLOADABLE.value,
            summary='The known-red book cannot read or write its tables',
            detail=f'Reading or writing main_known_red in runs.db failed: {reason}\n'
            'The lane treats every red on main as a first sighting until the tables read again.',
            suggested_action='Repair or move aside the corrupt runs.db rows; the next tick reloads them.',
            agent_role=ROLE,
        ))

    async def _start_storm(self, now: datetime) -> None:
        self._storm_l1_may_be_open = True
        files = len(self._storm_files(now))
        logger.warning('known-red: storm guard on, %d files armed by the control in 24 h', files)
        await self._emit(Transition.STORM, (), armed_files_24h=files)
        await self._file_l1(SentinelL1(
            sentinel=STORM_SENTINEL,
            category=EscalationCategory.KNOWN_RED_STORM.value,
            summary=f'Known-red storm guard: {files} files armed by the root control in 24 h',
            detail=f'More than {self._settings().arm_storm_files} test files were armed from root controls in '
            'the trailing 24 hours. The book stops arming from the control and covers none of those entries; '
            'their reds take the ordinary path. A broken environment on the dispatching host reads this way.',
            suggested_action='Check the verify host environment; the guard lifts by itself once the window passes.',
            agent_role=ROLE,
        ))

    async def _alarm_expired(self, episode_id: str, entries: Sequence[KnownRed]) -> bool:
        """File the episode's one L2; True once it is filed or already open, False when filing failed."""
        try:
            await self._file_expired_l2(episode_id, entries)
        except Exception:
            logger.exception('known-red: filing the expiry L2 of episode %s failed; the next tick retries', episode_id)
            return False
        return True

    async def _file_expired_l2(self, episode_id: str, entries: Sequence[KnownRed]) -> None:
        queue = self._escalations
        sentinel = f'{EXPIRED_SENTINEL_PREFIX}{episode_id}'
        if queue is None or await asyncio.to_thread(queue.get_by_task, sentinel, status='pending', level=2):
            return
        fix_task_id = entries[0].fix_task_id
        status = await self._owner_status(fix_task_id) if fix_task_id and self._owner_status else None
        checks = ', '.join(sorted(entry.check.test_id for entry in entries))
        esc = Escalation(
            id=queue.make_id(sentinel),
            task_id=sentinel,
            agent_role=ROLE,
            severity='blocking',
            level=2,
            category=EscalationCategory.KNOWN_RED_EXPIRED.value,
            summary=f'Known red on main past {self._settings().max_red_hours:g} h: {entries[0].check.file}',
            detail=f'Episode {episode_id}: {checks} have failed on main since {entries[0].first_red_sha}.\n'
            f'Fix task: {fix_task_id or "none"}, status {status or "unknown"}.',
            suggested_action='Drive the fix task to land, or clear the entries with orchestrator known-red clear.',
        )
        await asyncio.to_thread(queue.submit, esc)

    # -- owners --------------------------------------------------------------

    async def _ensure_owner(self, episode_id: str, rows: Sequence[BookRow]) -> str | None:
        if self._filer is None:
            return None
        entries = [row.entry for row in rows]
        cause_hint = next((row.cause_hint for row in rows if row.cause_hint), episode_id)
        notes = dict.fromkeys(row.brief_note for row in rows if row.brief_note)
        brk = MainBreak(
            category=FIX_CATEGORY, cause_hint=cause_hint, reason=self._composer(entries, '\n\n'.join(notes) or None),
        )
        owner = await self._filer.ensure(brk, project_root=self._project_root)
        return owner.task_id

    async def _set_owner(self, rows: Sequence[BookRow], task_id: str, replacements: int) -> tuple[KnownRed, ...]:
        owned: list[KnownRed] = []
        for row in rows:
            entry = dataclasses.replace(row.entry, fix_task_id=task_id)
            if await self._update(
                row, {'fix_task_id': task_id, 'replacements': replacements},
                dataclasses.replace(row, entry=entry, replacements=replacements),
            ):
                owned.append(entry)
        return tuple(owned)

    async def _file_episode(self, episode_id: str) -> None:
        rows = self._episode_rows(episode_id)
        if not rows or any(row.entry.fix_task_id for row in rows):
            return
        task_id = await self._ensure_owner(episode_id, rows)
        if task_id is None:
            return
        owned = await self._set_owner(rows, task_id, max(row.replacements for row in rows))
        for group in group_by_episode_file(owned):
            await self._emit(Transition.OWNER_FILED, group)

    async def _replace_owner(self, task_id: str, rows: Sequence[BookRow]) -> None:
        status = await self._owner_status(task_id) if self._owner_status else None
        # None is an unread status, not a gone owner.
        if status is None or owner_liveness(status) not in (OwnerLiveness.CLOSED, OwnerLiveness.DONE):
            return
        replacement = await self._ensure_owner(rows[0].entry.episode_id, rows)
        if replacement is None or replacement == task_id:
            return
        replacements = max(row.replacements for row in rows) + 1
        owned = await self._set_owner(rows, replacement, replacements)
        for group in group_by_episode_file(owned):
            await self._emit(Transition.OWNER_REPLACED, group, replacements=replacements)

    def _rows_by(self, key: Callable[[BookRow], str | None]) -> dict[str, list[BookRow]]:
        grouped: dict[str, list[BookRow]] = {}
        for row in self._open_rows():
            value = key(row)
            if value is not None:
                grouped.setdefault(value, []).append(row)
        return grouped

    # -- the tick ------------------------------------------------------------

    async def _reread(self, now: datetime) -> None:
        """Take the tables' rows as the truth, announcing a clear made outside the book (the CLI).

        Only the rows the book uses are read: the open ones, those inside the storm window, and
        the ones it holds open, so a clear made outside is seen whenever the row was armed.
        """
        held_open = [row.entry_id for row in self._open_rows()]
        try:
            loaded = await asyncio.to_thread(self._tables.load, armed_since=now - STORM_WINDOW, keep=held_open)
        except KnownRedLoadError as exc:
            if self._load_error is None:
                self._load_error = str(exc)
                await self._alarm_unloadable(str(exc))
            return
        before = self._rows
        self._rows = {row.entry_id: row for row in loaded.rows}
        self._releases = dict(loaded.releases)
        if self._load_error is not None:
            self._load_error = None
            await self._resolve_l1(UNLOADABLE_SENTINEL, 'the known-red book loaded again')
        outside = [
            row for row in loaded.rows
            if not row.is_open and row.entry_id in before and before[row.entry_id].is_open
        ]
        await self._announce_outside_clears(outside)

    async def _announce_outside_clears(self, rows: Sequence[BookRow]) -> None:
        """Tell the observer of clears another writer made; that writer wrote their event rows (the CLI does)."""
        by_reason: dict[ClearReason, list[KnownRed]] = {}
        for row in rows:
            by_reason.setdefault(row.cleared_reason or ClearReason.OPERATOR, []).append(row.entry)
        for reason, entries in by_reason.items():
            self._observer.on_cleared(tuple(entries), reason, None)

    async def _expire(self, now: datetime) -> None:
        """Expire each entry past ``max_red_hours``: its episode's L2 is filed first, then expired_at persists.

        A failed filing leaves expired_at unset, so the next tick files again; the L2's dedupe keeps it one.
        """
        limit = timedelta(hours=self._settings().max_red_hours)
        for episode_id, rows in self._rows_by(lambda row: row.entry.episode_id).items():
            due = [row for row in rows if row.entry.expired_at is None and now - row.entry.armed_at >= limit]
            if due and await self._alarm_expired(episode_id, [row.entry for row in due]):
                await self._mark_expired(due, now)

    async def _mark_expired(self, rows: Sequence[BookRow], now: datetime) -> None:
        expired: list[KnownRed] = []
        for row in rows:
            entry = dataclasses.replace(row.entry, expired_at=now)
            if await self._update(row, {'expired_at': now}, dataclasses.replace(row, entry=entry)):
                expired.append(entry)
        for group in group_by_episode_file(expired):
            await self._emit(Transition.EXPIRED, group)

    def _due(self, rows: Sequence[BookRow], now: datetime, settings: MergeKnownRedConfig) -> bool:
        if not settings.search or any(row.search_done_at is not None for row in rows):
            return True
        oldest = min(row.entry.armed_at for row in rows)
        return now - oldest >= timedelta(seconds=settings.fix_filing_wait_secs)

    async def _file_due(self, now: datetime) -> None:
        settings = self._settings()
        for episode_id, rows in self._rows_by(lambda row: row.entry.episode_id).items():
            if not any(row.entry.fix_task_id for row in rows) and self._due(rows, now, settings):
                await self._file_episode(episode_id)

    async def tick(self, now: datetime) -> None:
        """Re-read the tables, expire, replace gone owners, file what is due, and lift a spent storm."""
        async with self._lock:
            await self._reread(now)
            await self._expire(now)
            for task_id, rows in self._rows_by(lambda row: row.entry.fix_task_id).items():
                await self._replace_owner(task_id, rows)
            await self._file_due(now)
            await self._lift_storm(now)

    async def _lift_storm(self, now: datetime) -> None:
        """Resolve the storm L1 once the guard is off: after a storm, or once after a load."""
        if self._storm_l1_may_be_open and not self.storming(now):
            await self._resolve_l1(STORM_SENTINEL, 'fewer files armed by the root control in the last 24 h')
            self._storm_l1_may_be_open = False
