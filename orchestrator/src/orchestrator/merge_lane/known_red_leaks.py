"""The known-red book's leak rows, and the search for each episode's causing landing.

Contract: plans/rotating-merge-test-schedule-prd.md §6.3 (the leak table) and §6.8 (the search). The tracker is the
book's observer, but the book calls an observer under its lock, so the callbacks only note what cleared and at
which move. Everything else happens in :meth:`KnownRedLeakTracker.run_pass`, the 'known-red-search' background
pass: it reads the book and the schedule store afresh each time, so a restart loses nothing but a clear's move.
One pass searches at most one episode, so searches run one at a time; the pass reads the book's open entries and
pending searches together. A pass that fails raises to the BackgroundService running it, which bounds its logging
and backs off.
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

from shared.run_events import EventType

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps
from orchestrator.merge_known_red_config import KnownRedMode, MergeKnownRedConfig
from orchestrator.merge_lane.causing_landing import (
    Candidate,
    LandingSearch,
    classify,
    find_causing_landing,
    landing_candidates,
)
from orchestrator.merge_lane.known_red import (
    ArmSource,
    ClearReason,
    KnownRed,
    KnownRedBook,
    group_by_episode_file,
)
from orchestrator.merge_lane.known_red_arm import ControlRunner
from orchestrator.merge_lane.known_red_brief import search_note
from orchestrator.merge_lane.root_control import FileCheck, run_control
from orchestrator.merge_test_schedule.leaks import (
    DetectedBy,
    LeakClass,
    LeakRow,
    LeakTransition,
    leak_event_data,
)
from orchestrator.merge_test_schedule.state import (
    ScheduleStore,
    classify_leak,
    close_leak,
    move_seqs,
    open_leak,
    read_leaks,
    rekey_leak_episode,
)

logger = logging.getLogger(__name__)


class CandidateSource(Protocol):
    """``causing_landing.landing_candidates`` with its repository and branch naming bound."""

    async def __call__(
        self, store: ScheduleStore, *, last_green_sha: str, first_red_sha: str, file: str,
    ) -> tuple[Candidate, ...] | None: ...


def git_candidates(repo: Path, *, branch_prefix: str, main_branch: str) -> CandidateSource:
    """The production candidate source: main's first-parent advances read from *repo*."""

    async def candidates(
        store: ScheduleStore, *, last_green_sha: str, first_red_sha: str, file: str,
    ) -> tuple[Candidate, ...] | None:
        return await landing_candidates(
            repo, store, last_green_sha=last_green_sha, first_red_sha=first_red_sha, file=file,
            branch_prefix=branch_prefix, main_branch=main_branch,
        )

    return candidates


class LandingSearcher(Protocol):
    """``causing_landing.find_causing_landing`` with its git, config and control runner bound."""

    async def __call__(
        self,
        *,
        episode_id: str,
        file: str,
        last_green_sha: str | None,
        first_red_sha: str,
        checks: Sequence[FileCheck],
        candidates: Sequence[Candidate] | None,
        tree_budget_secs: float,
    ) -> LandingSearch: ...


def bind_search(
    git_ops: GitOps,
    config: OrchestratorConfig,
    module_configs: Mapping[str, ModuleConfig],
    *,
    run: ControlRunner = run_control,
) -> LandingSearcher:
    """The search every pass runs, each tree through *run*."""

    async def search(
        *,
        episode_id: str,
        file: str,
        last_green_sha: str | None,
        first_red_sha: str,
        checks: Sequence[FileCheck],
        candidates: Sequence[Candidate] | None,
        tree_budget_secs: float,
    ) -> LandingSearch:
        return await find_causing_landing(
            git_ops, config, module_configs, episode_id=episode_id, file=file, last_green_sha=last_green_sha,
            first_red_sha=first_red_sha, checks=checks, candidates=candidates, tree_budget_secs=tree_budget_secs,
            run=run,
        )

    return search


#: A file's last green main commit when its entries carry none; None when unknown.
LastGreen = Callable[[str], Awaitable[str | None]]

_Key = tuple[str, str]


def _key(entries: Sequence[KnownRed]) -> _Key:
    return entries[0].episode_id, entries[0].check.file


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _detected_by(source: ArmSource) -> DetectedBy:
    """The leak row's spelling of the arm source; raises ValueError for a source the leak vocabulary lacks."""
    return DetectedBy(source.value)


def _move_seq(search: LandingSearch, seqs: Mapping[str, int]) -> int | None:
    """The cause's move: the first recorded move at or after the cause, else the move of first_red_sha."""
    shas = [candidate.sha for candidate in search.candidates]
    start = shas.index(search.cause.sha) if search.cause is not None else len(shas)
    after = [seqs[sha] for sha in shas[start:] if sha in seqs]
    return after[0] if after else seqs.get(search.first_red_sha)


class KnownRedLeakTracker:
    """The book's observer and the 'known-red-search' pass: one leak row per episode file, classed by its search."""

    def __init__(
        self,
        *,
        book: Callable[[], KnownRedBook | None],
        settings: Callable[[], MergeKnownRedConfig],
        store: ScheduleStore,
        event_store: EventStore | None,
        candidates: CandidateSource,
        search: LandingSearcher,
        last_green: LastGreen,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._book = book
        self._settings = settings
        self._store = store
        self._event_store = event_store
        self._candidates = candidates
        self._search = search
        self._last_green = last_green
        self._clock = clock
        self._cleared_at: dict[_Key, str | None] = {}

    def on_armed(self, entries: tuple[KnownRed, ...]) -> None:
        logger.debug('known-red leaks: %d entries armed; the next pass opens their rows', len(entries))

    def on_cleared(self, entries: tuple[KnownRed, ...], reason: ClearReason, moved_sha: str | None) -> None:
        for entry in entries:
            self._cleared_at[(entry.episode_id, entry.check.file)] = moved_sha

    async def run_pass(self) -> None:
        """Close what cleared, give every open episode file its row, and search one pending episode."""
        book = self._book()
        if book is None:
            return
        groups = {_key(group): group for group in group_by_episode_file(book.open())}
        pending = book.searches_pending()
        await self._close_cleared(groups)
        await self._reconcile(groups)
        settings = self._settings()
        if settings.mode is KnownRedMode.ON and settings.search and pending:
            await self._search_episode(book, pending[0], groups, settings)

    async def _emit(self, transition: LeakTransition, row: LeakRow) -> None:
        if self._event_store is not None:
            await asyncio.to_thread(
                self._event_store.emit, EventType.merge_schedule_leak, task_id=None,
                data=leak_event_data(transition, row),
            )

    async def _rows(self) -> dict[_Key, LeakRow]:
        rows = await read_leaks(self._store)
        if not isinstance(rows, tuple):
            raise RuntimeError(f'the leak table is unreadable: {rows.detail}')
        return {(row.episode_id, row.file): row for row in rows}

    async def _close(self, key: _Key, moved_sha: str | None) -> None:
        closed = await close_leak(self._store, *key, moved_sha=moved_sha, closed_at=self._clock())
        if closed is not None:
            await self._emit(LeakTransition.CLOSED, closed)

    async def _close_cleared(self, groups: Mapping[_Key, Sequence[KnownRed]]) -> None:
        """Close each noted clear's row at its clearing move, once no check of its file is open."""
        noted, self._cleared_at = self._cleared_at, {}
        for key, moved_sha in noted.items():
            if key not in groups:
                await self._close(key, moved_sha)

    async def _reconcile(self, groups: Mapping[_Key, Sequence[KnownRed]]) -> None:
        """Open a row for each open episode file lacking one; close an open row whose file has no open entry."""
        rows = await self._rows()
        for key, group in groups.items():
            if key not in rows:
                await self._open(group)
        for key, row in rows.items():
            if row.is_open and key not in groups:
                await self._close(key, None)

    async def _open(self, group: Sequence[KnownRed]) -> None:
        first = group[0]
        seqs = await move_seqs(self._store, [first.first_red_sha])
        row = LeakRow(
            episode_id=first.episode_id, file=first.check.file, leak_class=LeakClass.PENDING, cause_sha=None,
            cause_task_id=None, detected_by=_detected_by(first.armed_by), move_seq=seqs.get(first.first_red_sha),
            members_exposed=None, first_red_sha=first.first_red_sha, last_green_sha=first.last_green_sha,
            opened_at=self._clock(),
        )
        if await open_leak(self._store, row):
            await self._emit(LeakTransition.OPENED, row)

    async def _search_episode(
        self,
        book: KnownRedBook,
        episode_id: str,
        groups: Mapping[_Key, Sequence[KnownRed]],
        settings: MergeKnownRedConfig,
    ) -> None:
        findings = [
            await self._search_file(group, settings)
            for key, group in groups.items() if key[0] == episode_id
        ]
        if not findings:
            logger.warning('known-red leaks: episode %s has no open entry in this pass; not searched', episode_id)
            return
        causes = {search.cause.sha if search.cause is not None else None for search, _ in findings}
        cause_sha = next(iter(causes)) if len(causes) == 1 else None
        await book.note_search_done(episode_id, brief_note=search_note(findings), cause_hint=cause_sha)
        if cause_sha is not None:
            await self._join(book, episode_id, cause_sha, groups)

    async def _search_file(
        self, group: Sequence[KnownRed], settings: MergeKnownRedConfig,
    ) -> tuple[LandingSearch, LeakClass]:
        first = group[0]
        file = first.check.file
        last_green = first.last_green_sha or await self._last_green(file)
        candidates = None if last_green is None else await self._candidates(
            self._store, last_green_sha=last_green, first_red_sha=first.first_red_sha, file=file,
        )
        search = await self._search(
            episode_id=first.episode_id, file=file, last_green_sha=last_green, first_red_sha=first.first_red_sha,
            checks=[entry.check for entry in group], candidates=candidates,
            tree_budget_secs=settings.search_tree_budget_secs,
        )
        cls = classify(search)
        await self._classify(search, cls)
        return search, cls

    async def _classify(self, search: LandingSearch, cls: LeakClass) -> None:
        seqs = await move_seqs(self._store, [*(c.sha for c in search.candidates), search.first_red_sha])
        cause = search.cause
        classified = await classify_leak(
            self._store, search.episode_id, search.file, leak_class=cls,
            cause_sha=None if cause is None else cause.sha, cause_task_id=None if cause is None else cause.task_id,
            move_seq=_move_seq(search, seqs), last_green_sha=search.last_green_sha, classified_at=self._clock(),
        )
        if classified is not None:
            await self._emit(LeakTransition.CLASSIFIED, classified)

    async def _join(
        self, book: KnownRedBook, episode_id: str, cause_sha: str, groups: Mapping[_Key, Sequence[KnownRed]],
    ) -> None:
        """Join the searched *episode_id* into another open episode whose search named the same landing.

        Both notes stay in the book, so the one fix task carries both; each leak row the join moves is announced
        again, classified, under the kept episode's id.
        """
        open_episodes = {key[0] for key in groups} - {episode_id}
        rows = await self._rows()
        other = next(
            (row.episode_id for row in rows.values()
             if row.is_open and row.cause_sha == cause_sha and row.episode_id in open_episodes),
            None,
        )
        if other is None or not await book.join_episodes(other, episode_id):
            return
        for row in await rekey_leak_episode(self._store, episode_id, other):
            await self._emit(LeakTransition.CLASSIFIED, row)
