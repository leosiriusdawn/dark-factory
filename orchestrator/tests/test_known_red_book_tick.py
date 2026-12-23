"""The known-red book over time: storm guard, load failure, restart, expiry, owners and filing.

plans/rotating-merge-test-schedule-prd.md §6.7, §7 rows 32 and 40; invariants K8, K9, K10.
"""
from __future__ import annotations

import sqlite3

import pytest
from _known_red_fakes import ROOT, evidence, file_check, make_book

from orchestrator.config import OrchestratorConfig
from orchestrator.merge_lane.known_red import ArmSource, ClearReason
from orchestrator.merge_test_schedule.model import Mode
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig

pytestmark = pytest.mark.asyncio

T, U = file_check('t'), file_check('u')
V = file_check('v', 'pkg/tests/test_other.py')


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
        assert OrchestratorConfig(project_root=tmp_path).merge_test_schedule.mode is Mode.OFF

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


async def test_an_operator_clear_from_the_tables_lands_at_the_next_tick(tmp_path):
    scene = await make_book(tmp_path)
    await _arm(scene, [T])

    scene.store.clear_open(T.file, reason=ClearReason.OPERATOR, by='leo', note='env', at=scene.clock())
    await scene.book.tick(scene.clock.advance(seconds=1))

    assert scene.book.open() == ()
    ((entries, reason),) = scene.observer.cleared
    assert reason is ClearReason.OPERATOR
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
