"""The background check of each settled separation: was there a duplicate, and does a read show the change?

``SeparationChecks.run`` over a real TriageStore, a real ``MemoryService`` with
``ShadowMem0`` at the Mem0 backend seam, and the journal's related-note index.
"""

import asyncio
import logging
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _related_note_fixtures import reference_for
from _triage_audit_fixtures import TrialBuilder, trial_pair
from _triage_observer_fixtures import (
    PROJECT,
    T0,
    SettableClock,
    ShadowMem0,
    open_journal,
    sequential_id,
    shadow_store,
)

from fused_memory.memory_metadata import RelatedNoteReference
from fused_memory.server.related_notes import CANDIDATES_PER_EARLIER
from fused_memory.server.triage_duplicates import mem0_duplicate_probe
from fused_memory.server.triage_separation_checks import (
    CheckCounts,
    SeparationChecks,
    related_note_reader,
)
from fused_memory.server.write_triage import PARENT_ID_KEY
from fused_memory.services.triage_evidence import SeparationCheck, TrialPair
from fused_memory.services.triage_observation import ObservedAction
from fused_memory.services.triage_store import TriageStore
from fused_memory.services.write_journal import WriteJournal

pytestmark = pytest.mark.medium

EARLIER = sequential_id(7)
CHILD = {'kind': 'amendment', PARENT_ID_KEY: EARLIER}
NOW = T0 + timedelta(hours=1)


@dataclass
class Rig:
    store: TriageStore
    trials: TrialBuilder
    mem0: ShadowMem0
    service: Any
    journal: WriteJournal
    checks: SeparationChecks

    def pair(self, tag: str) -> TrialPair:
        return trial_pair(EARLIER, tag=tag)

    async def separation(
        self, tag: str, minute: float, *, treated: bool = False, stored: dict[str, Any] | None = None,
    ) -> str:
        """One settled STANDALONE verdict whose record is stored as *stored* (None leaves it out of Mem0); its id."""
        memory_id = f'mem-{tag}'
        if stored is not None:
            self.mem0.put(memory_id, self.pair(tag).child_text, **stored)
        await self.trials.trial(
            tag, minute=minute, pair=self.pair(tag), stored_id=memory_id,
            action=ObservedAction.STANDALONE, treated=treated,
        )
        return memory_id

    async def previewed(self, tag: str, minute: float) -> str:
        """One treated STANDALONE_WITH_PREVIEW whose record the real service stored and indexed; its id."""
        pair = self.pair(tag)
        self.mem0.put(EARLIER, pair.parent_text)
        reference: RelatedNoteReference = reference_for(
            earlier_id=EARLIER, earlier_text=pair.parent_text, source_text=pair.child_text,
        )
        written = await self.service.add_memory(
            content=pair.child_text, category='procedural_knowledge', project_id=PROJECT,
            agent_id='claude-test', related_note=reference,
        )
        [memory_id] = written.memory_ids
        await self.trials.trial(
            tag, minute=minute, pair=pair, stored_id=memory_id,
            action=ObservedAction.STANDALONE_WITH_PREVIEW, treated=True,
        )
        return memory_id

    async def check(self, tag: str) -> SeparationCheck | None:
        evidence = await self.store.trial_evidence(f'op-{tag}')
        assert evidence is not None
        return evidence.check


@pytest_asyncio.fixture
async def rig(tmp_path: Path, mock_config, build_memory_service) -> AsyncIterator[Rig]:
    store, epoch = await shadow_store(tmp_path / 'triage')
    journal = await open_journal(tmp_path / 'journal')
    mem0 = ShadowMem0()
    service = build_memory_service(mock_config, mem0=mem0, write_journal=journal)
    try:
        yield Rig(
            store, TrialBuilder(store, epoch), mem0, service, journal,
            SeparationChecks(
                store,
                duplicate_probe=mem0_duplicate_probe(service),
                reader=related_note_reader(journal.related_note_index_store(), service),
                clock=SettableClock(NOW),
                lookup_seconds=5.0,
            ),
        )
    finally:
        await journal.close()
        await store.close()


class TestDuplicate:
    @pytest.mark.asyncio
    async def test_a_shadow_separation_owes_no_read_and_its_own_record_is_no_duplicate(self, rig: Rig):
        await rig.separation('a', 5, stored=CHILD)

        counts = await rig.checks.run(10)

        assert counts == CheckCounts(checked=1, duplicates=0, unreadable=0, failed=0)
        assert await rig.check('a') == SeparationCheck(duplicate=False, readable=None, checked_at=NOW)

    @pytest.mark.asyncio
    async def test_an_older_standalone_of_the_same_text_is_a_duplicate(self, rig: Rig):
        rig.mem0.put('mem-old', rig.pair('a').child_text)
        await rig.separation('a', 5, stored=CHILD)

        counts = await rig.checks.run(10)

        assert counts == CheckCounts(checked=1, duplicates=1, unreadable=0, failed=0)
        assert await rig.check('a') == SeparationCheck(duplicate=True, readable=None, checked_at=NOW)

    @pytest.mark.asyncio
    async def test_one_written_after_the_trial_was_offered_is_not(self, rig: Rig):
        rig.mem0.put('mem-later', rig.pair('a').child_text)
        rig.mem0.points['mem-later']['created_at'] = (T0 + timedelta(minutes=5)).isoformat()
        await rig.separation('a', 5, stored=CHILD)

        await rig.checks.run(10)

        assert await rig.check('a') == SeparationCheck(duplicate=False, readable=None, checked_at=NOW)


class TestReadable:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('stored', 'readable'),
        [({}, True), (None, False), (CHILD, False)],
        ids=['top-level', 'gone', 'moved-under-a-parent'],
    )
    async def test_a_standalone_reads_back_only_as_a_top_level_record(
        self, rig: Rig, stored: dict[str, Any] | None, readable: bool,
    ):
        await rig.separation('a', 5, treated=True, stored=stored)

        counts = await rig.checks.run(10)

        assert counts == CheckCounts(checked=1, duplicates=0, unreadable=int(not readable), failed=0)
        assert await rig.check('a') == SeparationCheck(duplicate=False, readable=readable, checked_at=NOW)

    @pytest.mark.asyncio
    async def test_a_preview_is_readable_while_the_earlier_record_shows_it(self, rig: Rig):
        await rig.previewed('a', 5)
        hidden = await rig.previewed('b', 6)
        await rig.journal.related_note_index_store().erase_related_notes([hidden])

        await rig.checks.run(10)

        shown, unshown = await rig.check('a'), await rig.check('b')
        assert shown is not None and shown.readable is True
        assert unshown is not None and unshown.readable is False

    @pytest.mark.asyncio
    async def test_a_preview_that_newer_notes_crowd_out_of_the_reply_is_still_readable(self, rig: Rig):
        crowd = CANDIDATES_PER_EARLIER + 2
        for minute in range(crowd):
            await rig.previewed(f'n{minute}', minute)

        counts = await rig.checks.run(crowd)

        assert counts == CheckCounts(checked=crowd, duplicates=0, unreadable=0, failed=0)
        checks = [await rig.check(f'n{minute}') for minute in range(crowd)]
        assert [check and check.readable for check in checks] == [True] * crowd

    @pytest.mark.asyncio
    async def test_a_preview_moved_under_a_parent_is_not_readable(self, rig: Rig):
        moved = await rig.previewed('a', 5)
        rig.mem0.points[moved].update(CHILD)

        await rig.checks.run(10)

        check = await rig.check('a')
        assert check is not None and check.readable is False


class TestContainment:
    @pytest.mark.asyncio
    async def test_a_failed_lookup_records_nothing_and_a_later_run_checks_it(
        self, rig: Rig, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
    ):
        caplog.set_level(logging.DEBUG)
        for minute, tag in enumerate(('probe', 'read', 'fine'), start=1):
            await rig.separation(tag, minute, treated=True, stored={})
        search, points = rig.mem0.search, rig.mem0.get_points_by_ids
        texts = {tag: rig.pair(tag).child_text for tag in ('probe', 'read', 'fine')}

        async def failing_search(query: str, *args: Any, **kwargs: Any) -> Any:
            if query == texts['probe']:
                raise ConnectionError(f'no search for {query}')
            return await search(query, *args, **kwargs)

        async def failing_points(memory_ids: Any, scope: Any) -> Any:
            if 'mem-read' in memory_ids:
                raise ConnectionError(f'no read of {texts["read"]}')
            return await points(memory_ids, scope)

        monkeypatch.setattr(rig.mem0, 'search', failing_search)
        monkeypatch.setattr(rig.mem0, 'get_points_by_ids', failing_points)

        counts = await rig.checks.run(10)

        assert counts == CheckCounts(checked=1, duplicates=0, unreadable=0, failed=2)
        assert [await rig.check(tag) is None for tag in ('probe', 'read', 'fine')] == [True, True, False]
        own_lines = [r.getMessage() for r in caplog.records if r.name.endswith('triage_separation_checks')]
        assert own_lines
        assert not [line for line in own_lines for text in texts.values() if text in line]

        monkeypatch.undo()
        assert await rig.checks.run(10) == CheckCounts(checked=2, duplicates=0, unreadable=0, failed=0)

    @pytest.mark.asyncio
    async def test_a_pass_checks_at_most_its_limit_oldest_first(self, rig: Rig):
        for minute, tag in enumerate(('c', 'a', 'b'), start=1):
            await rig.separation(tag, minute, stored=CHILD)

        assert (await rig.checks.run(2)).checked == 2
        assert [await rig.check(tag) is None for tag in ('c', 'a', 'b')] == [False, False, True]
        assert (await rig.checks.run(2)).checked == 1
        assert await rig.checks.run(2) == CheckCounts(checked=0, duplicates=0, unreadable=0, failed=0)

    @pytest.mark.asyncio
    async def test_lookups_that_keep_failing_do_not_hold_up_later_separations(
        self, rig: Rig, monkeypatch: pytest.MonkeyPatch,
    ):
        search = rig.mem0.search
        failing = {rig.pair(tag).child_text for tag in ('x', 'y')}

        async def failing_search(query: str, *args: Any, **kwargs: Any) -> Any:
            if query in failing:
                raise ConnectionError('no search')
            return await search(query, *args, **kwargs)

        monkeypatch.setattr(rig.mem0, 'search', failing_search)
        for minute, tag in enumerate(('x', 'y', 'a', 'b', 'c'), start=1):
            await rig.separation(tag, minute, stored=CHILD)

        passes = [await rig.checks.run(2) for _ in range(3)]

        assert [(counts.checked, counts.failed) for counts in passes] == [(0, 2), (2, 0), (1, 1)]
        monkeypatch.undo()
        assert (await rig.checks.run(2)).checked == 2
        assert await rig.store.unchecked_separations(10) == ()

    @pytest.mark.asyncio
    @pytest.mark.timing(reason='the per-lookup deadline cutting a hung lookup is the behaviour under test')
    async def test_a_hung_lookup_costs_one_slot_not_the_pass(self, rig: Rig):
        async def hangs_on_one(project_id: str, content: str, **_kwargs: Any) -> bool:
            if content == rig.pair('hung').child_text:
                await asyncio.Event().wait()
            return False

        async def reads_back(_found: Any) -> bool:
            return True

        checks = SeparationChecks(
            rig.store, duplicate_probe=hangs_on_one, reader=reads_back, clock=SettableClock(NOW), lookup_seconds=0.2,
        )
        for minute, tag in enumerate(('hung', 'fine'), start=1):
            await rig.separation(tag, minute, stored=CHILD)

        counts = await checks.run(2)

        assert (counts.checked, counts.failed) == (1, 1)
        assert [await rig.check(tag) is None for tag in ('hung', 'fine')] == [True, False]
