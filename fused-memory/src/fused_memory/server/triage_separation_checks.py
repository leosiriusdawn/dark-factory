"""What the live stores show about each settled separation, checked once by the rollout's worker (PRD write-triage-shadow §6).

Two facts a trial's own records cannot give: whether a standalone with the
same text was already there before the write, and, for a note that was filed
apart, whether a read now shows it. :class:`SeparationChecks` looks both up and
commits each answer on its own, so a pass that is cut short keeps what it
finished. A lookup that fails records nothing, and a later pass asks again.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Final

from fused_memory.memory_metadata import child_parent_id
from fused_memory.server.related_notes import (
    RELATED_NOTES_KEY,
    ReadSurface,
    RelatedNoteIndex,
    RelatedNoteStore,
    decorate_related_notes,
)
from fused_memory.server.triage_duplicates import DuplicateProbe
from fused_memory.services.triage_evidence import SeparationCheck, UncheckedSeparation
from fused_memory.services.triage_observation import ObservedAction
from fused_memory.services.triage_store import TriageStore

logger = logging.getLogger(__name__)

#: Whether a read shows the change a separation made. A read that fails raises.
SeparationReader = Callable[[UncheckedSeparation], Awaitable[bool]]

#: The check looks for a preview's id, never its text, so the shortest cut will do.
_PREVIEW_TEXT_CAP: Final = 1


@dataclass(frozen=True, slots=True)
class CheckCounts:
    """One pass: the separations checked, what the checks found, and the ones whose lookup failed."""

    checked: int = 0
    duplicates: int = 0
    unreadable: int = 0
    failed: int = 0


def related_note_reader(index: RelatedNoteIndex, memory_store: RelatedNoteStore) -> SeparationReader:
    """The production :data:`SeparationReader`, over the lookups a real read makes.

    The stored note must read back as a top-level record, and a preview must
    also show beside its earlier record. It renders through the stateless
    :func:`decorate_related_notes`, so a check is never counted as a served read.
    """

    async def reads_back(project_id: str, memory_id: str) -> bool:
        records = await memory_store.get_memories_by_ids(project_id, [memory_id])
        record = records.get(memory_id)
        return record is not None and child_parent_id(record.get('metadata')) is None

    async def shown_beside(project_id: str, memory_id: str, earlier_id: str) -> bool:
        decoration = await decorate_related_notes(
            [{'memory_id': earlier_id}], surface=ReadSurface.EXACT, project_id=project_id,
            index=index, store=memory_store, text_cap=_PREVIEW_TEXT_CAP,
        )
        [entry] = decoration.entries
        return any(preview['id'] == memory_id for preview in entry.get(RELATED_NOTES_KEY, ()))

    async def read(found: UncheckedSeparation) -> bool:
        trial = found.trial
        if trial.stored_id is None or not await reads_back(trial.project_id, trial.stored_id):
            return False
        if found.action is not ObservedAction.STANDALONE_WITH_PREVIEW:
            return True
        earlier_id = trial.related_earlier_id
        return earlier_id is not None and await shown_beside(trial.project_id, trial.stored_id, earlier_id)

    return read


class SeparationChecks:
    def __init__(
        self,
        store: TriageStore,
        *,
        duplicate_probe: DuplicateProbe,
        reader: SeparationReader,
        clock: Callable[[], datetime],
    ) -> None:
        self._store = store
        self._duplicate_probe = duplicate_probe
        self._reader = reader
        self._clock = clock

    async def run(self, limit: int) -> CheckCounts:
        """Check up to *limit* settled separations, oldest settled first; a triage-store failure propagates."""
        checked = duplicates = unreadable = failed = 0
        for found in await self._store.unchecked_separations(limit):
            try:
                check = await self._look_up(found)
            except Exception as exc:  # class name only: a message could carry note text
                logger.warning(
                    'triage separation check: lookup failed (%s) for project=%s',
                    type(exc).__name__, found.trial.project_id,
                )
                failed += 1
                continue
            await self._store.record_separation_check(found.trial.key, check)
            checked += 1
            duplicates += check.duplicate
            unreadable += check.readable is False
        return CheckCounts(checked, duplicates, unreadable, failed)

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
