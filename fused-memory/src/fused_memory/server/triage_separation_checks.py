"""What the live stores show about each settled separation, checked once by the rollout's worker (PRD write-triage-shadow §6).

Two facts a trial's own records cannot give: whether a standalone with the
same text was already there before the write, and, for a note that was filed
apart, whether a read can now show it. :class:`SeparationChecks` looks both up and
commits each answer on its own, so a pass that is cut short keeps what it
finished. A lookup that fails or outlasts its own deadline records nothing, and
a later pass asks again, after the separations it has not tried yet.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime

from fused_memory.memory_metadata import child_parent_id
from fused_memory.server.related_notes import RelatedNoteIndex, RelatedNoteStore, note_may_be_shown
from fused_memory.server.triage_duplicates import DuplicateProbe
from fused_memory.services.triage_evidence import SeparationCheck, TrialKey, UncheckedSeparation
from fused_memory.services.triage_observation import ObservedAction
from fused_memory.services.triage_store import MAX_PAGE, TriageStore

logger = logging.getLogger(__name__)

#: Whether a read can show the change a separation made. A read that fails raises.
SeparationReader = Callable[[UncheckedSeparation], Awaitable[bool]]


@dataclass(frozen=True, slots=True)
class CheckCounts:
    """One pass: the separations checked, what the checks found, and the ones whose lookup failed."""

    checked: int = 0
    duplicates: int = 0
    unreadable: int = 0
    failed: int = 0


def related_note_reader(index: RelatedNoteIndex, memory_store: RelatedNoteStore) -> SeparationReader:
    """The production :data:`SeparationReader`, by the rules a real read applies.

    A plain standalone must read back as a top-level record. A preview must be
    one its earlier record may show (:func:`note_may_be_shown`), whether or not
    newer notes take the few places a reply has.
    """

    async def reads_back(project_id: str, memory_id: str) -> bool:
        records = await memory_store.get_memories_by_ids(project_id, [memory_id])
        record = records.get(memory_id)
        return record is not None and child_parent_id(record.get('metadata')) is None

    async def read(found: UncheckedSeparation) -> bool:
        trial = found.trial
        if trial.stored_id is None:
            return False
        if found.action is not ObservedAction.STANDALONE_WITH_PREVIEW:
            return await reads_back(trial.project_id, trial.stored_id)
        if trial.related_earlier_id is None:
            return False
        return await note_may_be_shown(
            trial.project_id, trial.stored_id, trial.related_earlier_id, index=index, store=memory_store,
        )

    return read


class SeparationChecks:
    """The check pass. *lookup_seconds* bounds each separation's lookups, so one that hangs costs one slot."""

    def __init__(
        self,
        store: TriageStore,
        *,
        duplicate_probe: DuplicateProbe,
        reader: SeparationReader,
        clock: Callable[[], datetime],
        lookup_seconds: float,
    ) -> None:
        self._store = store
        self._duplicate_probe = duplicate_probe
        self._reader = reader
        self._clock = clock
        self._lookup_seconds = lookup_seconds
        #: The separations whose last lookup failed, longest untried first.
        self._failed: dict[TrialKey, None] = {}

    async def run(self, limit: int) -> CheckCounts:
        """Try up to *limit* settled separations (:meth:`_next`); a triage-store failure propagates."""
        checked = duplicates = unreadable = failed = 0
        for found in await self._next(limit):
            key = found.trial.key
            self._failed.pop(key, None)
            try:
                async with asyncio.timeout(self._lookup_seconds):
                    check = await self._look_up(found)
            except Exception as exc:  # class name only: a message could carry note text
                logger.warning(
                    'triage separation check: lookup failed (%s) for project=%s',
                    type(exc).__name__, found.trial.project_id,
                )
                self._failed[key] = None
                failed += 1
                continue
            await self._store.record_separation_check(key, check)
            checked += 1
            duplicates += check.duplicate
            unreadable += check.readable is False
        return CheckCounts(checked, duplicates, unreadable, failed)

    async def _next(self, limit: int) -> list[UncheckedSeparation]:
        """At most *limit*: the untried ones, oldest settled first, then those that failed, longest untried first."""
        page = await self._store.unchecked_separations(min(limit + len(self._failed), MAX_PAGE))
        by_key = {found.trial.key: found for found in page}
        self._failed = {key: None for key in self._failed if key in by_key}
        untried = [found for key, found in by_key.items() if key not in self._failed]
        return [*untried, *(by_key[key] for key in self._failed)][:limit]

    async def _look_up(self, found: UncheckedSeparation) -> SeparationCheck:
        trial = found.trial
        duplicate = await self._duplicate_probe(
            trial.project_id, found.child_text, before=trial.offered_at, excluding=trial.stored_id,
        )
        stored_apart = trial.linked_parent_id is None
        return SeparationCheck(
            duplicate=duplicate,
            readable=await self._reader(found) if stored_apart else None,
            checked_at=self._clock(),
        )
