"""The known-red book over time: storm guard, load failure, restart, expiry, owners and filing.

plans/rotating-merge-test-schedule-prd.md §6.7, §7 rows 32 and 40; invariants K8, K9, K10.
"""
from __future__ import annotations

import asyncio
import sqlite3
from datetime import timedelta

import pytest
from _known_red_fakes import OTHER, ROOT, GatedLoadTables, evidence, file_check, make_book
from _orch_helpers import wait_responsive
from _poll_responsive import poll_responsive

from orchestrator.config import package_defaults_config
from orchestrator.merge_lane.known_red import STORM_SENTINEL, ArmSource, ClearReason
from orchestrator.merge_test_schedule.model import Mode
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig

pytestmark = pytest.mark.asyncio

T, U = file_check('t'), file_check('u')
V = file_check('v', 'pkg/tests/test_other.py')
CAUSE = 'c' * 40


def _file(n: int):
    return file_check('t', f'pkg/tests/test_f{n:02d}.py')


async def _arm(scene, checks, *, source=ArmSource.ROOT_CONTROL, **kwargs):
    return await scene.book.arm(checks, first_red_sha=ROOT, source=source, evidence=evidence(checks), **kwargs)


async def _storm(scene, files: int = 11):
    for n in range(files):
        await _arm(scene, [_file(n)])
        scene.clock.advance(minutes=1)


class TestScenario40StormGuard:
    async def test_scenario_40_storm_guard_eleven_files_start_it_once(self, tmp_path):
        scene = await make_book(tmp_path)
        assert MergeTestScheduleConfig().mode is Mode.OFF
        assert package_defaults_config().merge_test_schedule.mode is Mode.OFF

        await _storm(scene)
        for n in range(11, 14):
            assert await _arm(scene, [_file(n)]) == ()

        assert scene.book.storming(scene.clock()) is True
        ((_, data),) = scene.events('storm')
        assert data['armed_files_24h'] == 11
        assert len(scene.escalations.of_category('known_red_storm')) == 1
        assert scene.escalations.of_category('known_red_storm')[0].level == 1
        assert len(scene.book.open()) == 11

    async def test_scenario_40_storm_guard_other_sources_keep_arming(self, tmp_path):
        scene = await make_book(tmp_path)
        await _storm(scene)

        (probe,) = await _arm(scene, [V], source=ArmSource.PROBE)

        assert probe.armed_by is ArmSource.PROBE
        assert scene.book.cover_for(ROOT, member_task_ids=frozenset()).checks == (V,)

    async def test_scenario_40_storm_guard_survives_a_restart(self, tmp_path):
        scene = await make_book(tmp_path)
        await _storm(scene)

        book = await scene.reopen()

        assert book.storming(scene.clock()) is True
        assert book.status(scene.clock())['storm'] is True

    async def test_scenario_40_storm_guard_lifts_a_day_later_and_resolves_its_l1(self, tmp_path):
        scene = await make_book(tmp_path)
        await _storm(scene)
        (l1,) = scene.escalations.of_category('known_red_storm')

        await scene.book.tick(scene.clock.advance(hours=24))

        assert scene.book.storming(scene.clock()) is False
        assert scene.escalations.status[l1.id] == 'resolved'
        assert len(scene.book.cover_for(ROOT, member_task_ids=frozenset()).checks) == 11


class TestScenario32UnloadableBook:
    async def test_scenario_32_unloadable_book_garbage_file_starts_empty_with_one_l1(self, tmp_path):
        broken = tmp_path / 'book.db'
        broken.write_bytes(b'not a database ' * 256)

        scene = await make_book(tmp_path, tables_db=broken)
        await scene.reopen()

        assert scene.book.open() == ()
        status = scene.book.status(scene.clock())
        assert status['ok'] is False
        assert status['reason']
        assert len(scene.escalations.of_category('known_red_book_unloadable')) == 1

    async def test_scenario_32_unloadable_book_tables_that_cannot_be_opened_refuse_an_arm_quietly(self, tmp_path):
        broken = tmp_path / 'book.db'
        broken.write_bytes(b'not a database ' * 256)
        scene = await make_book(tmp_path, tables_db=broken)

        assert await _arm(scene, [T]) == ()
        assert await scene.book.note_release('r1') == 1

        assert scene.book.open() == ()
        assert scene.book.status(scene.clock())['ok'] is False
        assert scene.events('armed') == []
        assert len(scene.escalations.of_category('known_red_book_unloadable')) == 1

    async def test_scenario_32_unloadable_book_a_red_of_the_unloaded_check_itself_stays_unarmed(self, tmp_path):
        seeded = await make_book(tmp_path)
        await _arm(seeded, [T])
        with sqlite3.connect(seeded.db) as conn:
            conn.execute("UPDATE main_known_red SET armed_by = 'GUESSWORK'")
        scene = await make_book(tmp_path)

        # K9: the corrupt row still holds T's one open slot, so T is not armed and nothing covers it;
        # its red takes today's path and the unloadable L1 is the one signal.
        assert await _arm(scene, [T]) == ()

        assert scene.book.cover_for(ROOT, member_task_ids=frozenset()).checks == ()
        assert scene.book.status(scene.clock())['ok'] is False
        assert len(scene.events('armed')) == 1  # the seeding arm's
        assert len(scene.escalations.of_category('known_red_book_unloadable')) == 1

    async def test_scenario_32_unloadable_book_next_red_is_a_first_sighting(self, tmp_path):
        seeded = await make_book(tmp_path)
        await _arm(seeded, [T])
        with sqlite3.connect(seeded.db) as conn:
            conn.execute("UPDATE main_known_red SET armed_by = 'GUESSWORK'")

        scene = await make_book(tmp_path)
        assert scene.book.open() == ()
        assert scene.book.status(scene.clock())['ok'] is False

        (entry,) = await _arm(scene, [V])

        armed = scene.events('armed')
        assert armed[-1][1]['episode_id'] == entry.episode_id
        assert armed[-1][1]['file'] == V.file


async def test_a_restarted_book_restores_its_entries_and_release_count(tmp_path):
    scene = await make_book(tmp_path)
    await _arm(scene, [T, U])
    assert await scene.book.note_release('r1') == 1

    book = await scene.reopen()

    assert {entry.check for entry in book.open()} == {T, U}
    assert await book.note_release('r1') == 2


class TestExpiry:
    async def test_an_old_entry_expires_once_with_one_l2_naming_its_fix_task(self, tmp_path):
        scene = await make_book(tmp_path)
        await _arm(scene, [T], source=ArmSource.PROBE, fix_task_id='42')
        scene.owners.statuses['42'] = 'in-progress'

        await scene.book.tick(scene.clock.advance(hours=25))
        await scene.book.tick(scene.clock.advance(hours=1))

        (entry,) = scene.book.open()
        assert entry.expired_at is not None
        assert len(scene.events('expired')) == 1
        (l2,) = scene.escalations.of_category('known_red_expired')
        assert l2.level == 2
        assert '42' in l2.detail
        assert 'in-progress' in l2.detail

    async def test_a_failed_l2_filing_is_retried_at_the_next_tick_and_expires_once(self, tmp_path):
        scene = await make_book(tmp_path)
        await _arm(scene, [T], source=ArmSource.PROBE, fix_task_id='42')
        scene.escalations.failing_submits = 1

        await scene.book.tick(scene.clock.advance(hours=25))
        assert scene.escalations.of_category('known_red_expired') == []
        assert scene.book.open()[0].expired_at is None
        assert scene.events('expired') == []

        await scene.book.tick(scene.clock.advance(minutes=1))
        await scene.book.tick(scene.clock.advance(minutes=1))

        assert len(scene.escalations.of_category('known_red_expired')) == 1
        assert scene.book.open()[0].expired_at is not None
        assert len(scene.events('expired')) == 1

    async def test_a_failed_l2_filing_does_not_stop_the_rest_of_the_tick(self, tmp_path):
        scene = await make_book(tmp_path)
        await _arm(scene, [T], source=ArmSource.PROBE, fix_task_id='42')
        scene.owners.statuses['42'] = 'done'
        scene.escalations.failing_submits = 1

        await scene.book.tick(scene.clock.advance(hours=25))

        assert scene.book.open()[0].fix_task_id == '1001'


class TestOwners:
    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    async def test_a_terminal_owner_is_replaced_and_counted(self, tmp_path, status):
        scene = await make_book(tmp_path)
        await _arm(scene, [T], source=ArmSource.PROBE, fix_task_id='42')
        scene.owners.statuses['42'] = status

        await scene.book.tick(scene.clock.advance(minutes=1))

        (entry,) = scene.book.open()
        assert entry.fix_task_id == '1001'
        ((task_id, data),) = scene.events('owner_replaced')
        assert (task_id, data['fix_task_id'], data['replacements']) == ('1001', '1001', 1)

    async def test_an_open_owner_is_kept(self, tmp_path):
        scene = await make_book(tmp_path)
        await _arm(scene, [T], source=ArmSource.PROBE, fix_task_id='42')

        await scene.book.tick(scene.clock.advance(minutes=1))

        assert scene.filer.breaks == []
        assert scene.book.open()[0].fix_task_id == '42'


class TestFiling:
    async def test_nothing_is_filed_before_the_wait_and_one_break_after_it(self, tmp_path):
        scene = await make_book(tmp_path, fix_filing_wait_secs=900)
        (entry,) = await _arm(scene, [T])

        await scene.book.tick(scene.clock.advance(seconds=899))
        assert scene.filer.breaks == []

        await scene.book.tick(scene.clock.advance(seconds=2))
        await scene.book.tick(scene.clock.advance(seconds=60))

        (brk,) = scene.filer.breaks
        assert (brk.category, brk.cause_hint) == ('known_red', entry.episode_id)
        assert T.test_id in brk.reason
        ((task_id, data),) = scene.events('owner_filed')
        assert (task_id, data['fix_task_id']) == ('1001', '1001')
        assert scene.book.open()[0].fix_task_id == '1001'

    async def test_a_done_search_makes_the_filing_due_at_once_with_its_note(self, tmp_path):
        scene = await make_book(tmp_path)
        (entry,) = await _arm(scene, [T])

        await scene.book.note_search_done(entry.episode_id, brief_note='caused by landing x')
        await scene.book.tick(scene.clock.advance(seconds=1))

        (brk,) = scene.filer.breaks
        assert 'caused by landing x' in brk.reason

    async def test_a_noted_cause_hint_keys_the_break_and_the_note_is_in_its_reason(self, tmp_path):
        scene = await make_book(tmp_path)
        (entry,) = await _arm(scene, [T])

        await scene.book.note_search_done(entry.episode_id, brief_note='n', cause_hint=CAUSE)
        await scene.book.tick(scene.clock.advance(seconds=1))

        (brk,) = scene.filer.breaks
        assert brk.cause_hint == CAUSE
        assert 'n' in brk.reason

    async def test_a_noted_cause_hint_survives_a_restart(self, tmp_path):
        scene = await make_book(tmp_path)
        (entry,) = await _arm(scene, [T])
        await scene.book.note_search_done(entry.episode_id, brief_note='the note', cause_hint=CAUSE)

        book = await scene.reopen()
        await book.tick(scene.clock.advance(seconds=1))

        (brk,) = scene.filer.breaks
        assert brk.cause_hint == CAUSE
        assert 'the note' in brk.reason

    async def test_without_a_cause_hint_the_break_is_keyed_by_the_episode(self, tmp_path):
        scene = await make_book(tmp_path)
        (entry,) = await _arm(scene, [T])

        await scene.book.note_search_done(entry.episode_id, brief_note='n')
        await scene.book.tick(scene.clock.advance(seconds=1))

        (brk,) = scene.filer.breaks
        assert brk.cause_hint == entry.episode_id

    async def test_the_book_files_with_its_composer_s_text(self, tmp_path):
        composed: list[tuple[tuple[str, ...], str | None]] = []

        def composer(entries, note):
            composed.append((tuple(entry.check.test_id for entry in entries), note))
            return 'composed brief'

        scene = await make_book(tmp_path, composer=composer)
        (entry,) = await _arm(scene, [T])

        await scene.book.note_search_done(entry.episode_id, brief_note='n')
        await scene.book.tick(scene.clock.advance(seconds=1))

        (brk,) = scene.filer.breaks
        assert brk.reason == 'composed brief'
        assert composed == [((T.test_id,), 'n')]

    async def test_a_joined_episode_files_once_with_each_episode_s_note(self, tmp_path):
        notes: list[str | None] = []

        def composer(entries, note):
            notes.append(note)
            return 'composed brief'

        scene = await make_book(tmp_path, composer=composer)
        (kept,) = await _arm(scene, [T])
        (absorbed,) = await _arm(scene, [V])
        await scene.book.note_search_done(kept.episode_id, brief_note='kept note', cause_hint=CAUSE)
        await scene.book.note_search_done(absorbed.episode_id, brief_note='absorbed note', cause_hint=CAUSE)
        assert await scene.book.join_episodes(kept.episode_id, absorbed.episode_id) is True

        await scene.book.tick(scene.clock.advance(seconds=1))

        (brk,) = scene.filer.breaks
        assert brk.cause_hint == CAUSE
        assert notes == ['kept note\n\nabsorbed note']

    async def test_with_the_search_off_the_arm_itself_files(self, tmp_path):
        scene = await make_book(tmp_path, search=False)

        (entry,) = await _arm(scene, [T])

        assert len(scene.filer.breaks) == 1
        assert scene.book.open()[0].fix_task_id == '1001'
        assert entry.check == T

    async def test_an_adopted_fix_task_is_never_filed_again(self, tmp_path):
        scene = await make_book(tmp_path, search=False)
        await _arm(scene, [T], source=ArmSource.PROBE, fix_task_id='42')

        await scene.book.tick(scene.clock.advance(hours=1))

        assert scene.filer.breaks == []
        assert scene.events('owner_filed') == []

    async def test_a_further_check_of_a_filed_episode_joins_its_fix_task(self, tmp_path):
        scene = await make_book(tmp_path, search=False)
        await _arm(scene, [T])

        await _arm(scene, [U])

        assert len(scene.filer.breaks) == 1
        assert {entry.fix_task_id for entry in scene.book.open()} == {'1001'}

    async def test_no_escalation_is_filed_at_arming(self, tmp_path):
        scene = await make_book(tmp_path, search=False)

        await _arm(scene, [T, U])
        await _arm(scene, [V])

        assert scene.escalations.filed == []


def _waits_on_a_lock(task: asyncio.Task) -> bool:
    """Whether *task* is suspended in ``asyncio.Lock.acquire``, read down its coroutine's await chain."""
    awaited = task.get_coro()
    while awaited is not None:
        if getattr(awaited, 'cr_code', None) is asyncio.Lock.acquire.__code__:
            return True
        awaited = getattr(awaited, 'cr_await', None)
    return False


async def test_a_clear_made_while_a_tick_reads_the_tables_is_kept_and_told_once(tmp_path):
    scene = await make_book(tmp_path)
    await _arm(scene, [T])
    gated = GatedLoadTables(scene.store)
    book = await scene.reopen(tables=gated)
    gated.gated = True

    tick = asyncio.create_task(book.tick(scene.clock.advance(seconds=1)))
    try:
        await wait_responsive(asyncio.to_thread(gated.loaded.wait), label='the tick to read the tables')
        moved = asyncio.create_task(book.note_moved(OTHER, reported_files={T.file}, still_failing=frozenset()))
        # The clear either lands in the gap (no lock: the race) or waits for the tick (the lock).
        await poll_responsive(
            lambda: T not in {entry.check for entry in book.open()} or _waits_on_a_lock(moved),
            label='the clear to land or wait for the tick',
        )
    finally:
        gated.release.set()
    await tick
    cleared = await moved
    gated.gated = False

    assert [entry.check for entry in cleared] == [T]
    assert book.open() == ()
    await book.tick(scene.clock.advance(seconds=1))
    assert book.open() == ()
    assert [entries[0].check for entries, _, _ in scene.observer.cleared] == [T]


class TestTheTickReadsOnlyWhatItUses:
    async def test_an_old_cleared_row_is_not_reloaded_but_a_clear_outside_of_an_old_entry_is_seen(self, tmp_path):
        scene = await make_book(tmp_path)
        await _arm(scene, [T, U], source=ArmSource.PROBE)
        await scene.book.clear(U, reason=ClearReason.OPERATOR, by='leo', note='env')
        scene.clock.advance(hours=30)
        loaded = scene.store.load(armed_since=scene.clock() - timedelta(hours=24), keep=())
        assert [row.entry.check for row in loaded.rows] == [T]

        scene.store.clear_open(T.file, reason=ClearReason.OPERATOR, by='leo', note='env', at=scene.clock())
        await scene.book.tick(scene.clock.advance(seconds=1))

        assert scene.book.open() == ()
        assert [entries[0].check for entries, _, _ in scene.observer.cleared] == [U, T]

    async def test_a_calm_book_looks_the_storm_l1_up_once_after_a_load(self, tmp_path):
        scene = await make_book(tmp_path)

        for _ in range(3):
            await scene.book.tick(scene.clock.advance(minutes=1))

        assert scene.escalations.lookups.count(STORM_SENTINEL) == 1


async def test_an_operator_clear_from_the_tables_lands_at_the_next_tick(tmp_path):
    scene = await make_book(tmp_path)
    await _arm(scene, [T])

    scene.store.clear_open(T.file, reason=ClearReason.OPERATOR, by='leo', note='env', at=scene.clock())
    await scene.book.tick(scene.clock.advance(seconds=1))

    assert scene.book.open() == ()
    ((entries, reason, moved_sha),) = scene.observer.cleared
    assert reason is ClearReason.OPERATOR
    assert moved_sha is None
    assert entries[0].check == T
    # The writer of an outside clear writes its event row (orchestrator known-red clear); the book adds none.
    assert scene.events('cleared') == []


async def test_the_status_block_lists_each_open_file(tmp_path):
    scene = await make_book(tmp_path)
    await _arm(scene, [T, U])
    await _arm(scene, [V], source=ArmSource.PROBE, fix_task_id='42')

    status = scene.book.status(scene.clock.advance(seconds=30))

    assert (status['mode'], status['ok'], status['reason'], status['storm']) == ('off', True, None, False)
    by_file = {item['file']: item for item in status['entries']}
    assert set(by_file) == {T.file, V.file}
    assert by_file[T.file]['test_ids'] == [T.test_id, U.test_id]
    assert by_file[T.file]['first_red_sha'] == ROOT
    assert by_file[T.file]['age_secs'] == 30
    assert by_file[V.file]['fix_task_id'] == '42'
    assert by_file[V.file]['passed_over'] == 0
