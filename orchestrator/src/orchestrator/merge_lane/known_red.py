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
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Protocol

from orchestrator.event_store import EventStore, EventType
from orchestrator.main_health_fix_owner import FixOwner, MainBreak
from orchestrator.merge_known_red_config import MergeKnownRedConfig
from orchestrator.merge_lane.culprit_scan import TreeRun
from orchestrator.merge_lane.root_control import FileCheck, failed_twice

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

    def load(self) -> BookLoad:
        """Every row and release count; raises KnownRedLoadError when the tables cannot be read."""
        ...

    def insert_open(
        self,
        entry: KnownRed,
        *,
        search_done_at: datetime | None = None,
        brief_note: str | None = None,
        replacements: int = 0,
    ) -> BookRow | None:
        """A new open row for *entry*; None when its check already has an open row."""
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

#: ``is_ancestor(ancestor, descendant)``: True or False, None when it cannot be told.
Ancestry = Callable[[str, str], bool | None]

#: The fix task's brief from an episode's entries and the search's note.
BriefComposer = Callable[[Sequence[KnownRed], str | None], str]


class KnownRedObserver(Protocol):
    """Told of each persisted arm and clear."""

    def on_armed(self, entries: tuple[KnownRed, ...]) -> None: ...

    def on_cleared(self, entries: tuple[KnownRed, ...], reason: ClearReason) -> None: ...


class NullObserver:
    """The default observer: hears everything, does nothing."""

    def on_armed(self, entries: tuple[KnownRed, ...]) -> None:
        return None

    def on_cleared(self, entries: tuple[KnownRed, ...], reason: ClearReason) -> None:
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


def _groups(entries: Iterable[KnownRed]) -> list[tuple[KnownRed, ...]]:
    """*entries* grouped by (episode, file), in first-seen order: one event row each."""
    grouped: dict[tuple[str, str], list[KnownRed]] = {}
    for entry in entries:
        grouped.setdefault((entry.episode_id, entry.check.file), []).append(entry)
    return [tuple(group) for group in grouped.values()]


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
    """The open known-red entries of one project, persisted through :class:`KnownRedTables`."""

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
        loaded = await asyncio.to_thread(tables.load)
        return cls(
            tables=tables, event_store=event_store, settings=settings, escalation_queue=escalation_queue,
            filer=filer, owner_status=owner_status, project_root=project_root, is_ancestor=is_ancestor,
            observer=observer or NullObserver(), composer=composer, clock=clock, loaded=loaded,
        )

    # -- reading ------------------------------------------------------------

    def _open_rows(self) -> list[BookRow]:
        return [row for _, row in sorted(self._rows.items()) if row.is_open]

    def _open_row_of(self, check: FileCheck) -> BookRow | None:
        return next((row for row in self._open_rows() if row.entry.check == check), None)

    def _episode_rows(self, episode_id: str) -> list[BookRow]:
        return [row for row in self._open_rows() if row.entry.episode_id == episode_id]

    def open(self) -> tuple[KnownRed, ...]:
        """Every open entry, in arming order."""
        return tuple(row.entry for row in self._open_rows())

    def _behind(self, entry: KnownRed, root_sha: str) -> bool | None:
        return self._is_ancestor(entry.first_red_sha, root_sha)

    def _covers(self, entry: KnownRed, root_sha: str, member_task_ids: Collection[str]) -> bool:
        if not entry.collects or entry.fix_task_id in member_task_ids:
            return False
        return self._behind(entry, root_sha) is True

    def cover_for(self, root_sha: str, *, member_task_ids: Collection[str]) -> Cover:
        """What a dispatch on *root_sha* may subtract (K2): never an entry a member of its tree owns."""
        checks = sorted(
            (entry.check for entry in self.open() if self._covers(entry, root_sha, member_task_ids)),
            key=lambda check: (check.file, check.test_id),
        )
        return Cover(root_sha=root_sha, checks=tuple(checks))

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

    async def _update(self, row: BookRow, changes: Mapping[str, Any], updated: BookRow) -> bool:
        applied = await asyncio.to_thread(self._tables.update_open, row.entry_id, changes)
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
        written = await asyncio.to_thread(self._tables.insert_open, entry)
        if written is None:
            logger.warning('known-red: %s already has an open row; not arming it twice', entry.check.test_id)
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
        now = self._clock()
        prior = {row.entry.check.file: row.entry.episode_id for row in self._open_rows()}
        fresh_episode = uuid.uuid4().hex
        opened: list[KnownRed] = []
        for check in unique:
            row = self._open_row_of(check)
            if row is not None:
                await self._move_back(row, first_red_sha)
                continue
            entry = KnownRed(
                check=check, collects=collects, episode_id=prior.get(check.file, fresh_episode),
                first_red_sha=first_red_sha, last_green_sha=last_green_sha, armed_by=source, armed_at=now,
                fix_task_id=fix_task_id, passed_over=0, expired_at=None,
            )
            written = await self._insert(entry)
            if written is not None:
                opened.append(written)
        await self._announce_armed(opened, prior, source)
        return tuple(opened)

    async def _announce_armed(self, opened: Sequence[KnownRed], prior: Mapping[str, str], source: ArmSource) -> None:
        for group in _groups(opened):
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
            else:
                # Cleared elsewhere (the operator CLI); the next tick reads its own reason back.
                self._put(closed)
        for group in _groups(cleared):
            await self._emit(Transition.CLEARED, group, reason=reason, by=by, moved_sha=moved_sha)
        if cleared:
            self._observer.on_cleared(tuple(cleared), reason)
        return tuple(cleared)

    async def note_moved(
        self, moved_sha: str, *, reported_files: Collection[str], still_failing: Collection[FileCheck],
    ) -> tuple[KnownRed, ...]:
        """Clear by evidence of a move of main (K7); the entries cleared.

        *reported_files* are the files the move's verify did not exclude and whose module
        test leg wrote a report; *still_failing* are the checks among its failing ids. An
        entry that does not collect clears at any move reporting its file.
        """
        targets = [
            row for row in self._open_rows()
            if row.entry.check.file in reported_files
            and (not row.entry.collects or row.entry.check not in still_failing)
        ]
        return await self._clear_rows(
            targets, reason=ClearReason.PASSED_AT_LANDING, by=LANE, note=None, moved_sha=moved_sha,
        )

    async def clear(self, check: FileCheck, *, reason: ClearReason, by: str, note: str | None = None) -> None:
        """Clear *check*'s open entry; an operator clear needs a reason text."""
        if reason is ClearReason.OPERATOR and not (note and note.strip()):
            raise KnownRedViolation('operator-clear', f'clearing {check.test_id} by {by!r} needs a reason text')
        row = self._open_row_of(check)
        if row is not None:
            await self._clear_rows([row], reason=reason, by=by, note=note, moved_sha=None)

    async def note_release(self, request_id: str) -> int:
        """Count one more release of *request_id*; the persisted total."""
        total = await asyncio.to_thread(self._tables.bump_release, request_id)
        self._releases[request_id] = total
        return total

    async def note_search_done(self, episode_id: str, brief_note: str | None = None) -> None:
        """The search for *episode_id*'s cause ended; its fix task is due, with *brief_note* in the brief."""
        now = self._clock()
        for row in self._episode_rows(episode_id):
            updated = dataclasses.replace(row, search_done_at=now, brief_note=brief_note)
            await self._update(row, {'search_done_at': now, 'brief_note': brief_note}, updated)

    async def join_episodes(self, keep: str, absorbed: str) -> bool:
        """Move *absorbed*'s entries into *keep*; False when either is absent or already has a fix task."""
        kept_rows, absorbed_rows = self._episode_rows(keep), self._episode_rows(absorbed)
        if keep == absorbed or not kept_rows or not absorbed_rows:
            return False
        if any(row.entry.fix_task_id for row in (*kept_rows, *absorbed_rows)):
            return False
        for row in absorbed_rows:
            joined = dataclasses.replace(row, entry=dataclasses.replace(row.entry, episode_id=keep))
            await self._update(row, {'episode_id': keep}, joined)
        return True
