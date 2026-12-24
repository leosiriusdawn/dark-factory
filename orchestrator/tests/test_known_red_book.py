"""The known-red book's record (plans/rotating-merge-test-schedule-prd.md §6.7; K1, K2, K7)."""
from __future__ import annotations

import pytest
from _known_red_fakes import (
    OLDER,
    OTHER,
    ROOT,
    evidence,
    failed_run,
    file_check,
    make_book,
    mapping_of,
)

from orchestrator.merge_lane.known_red import (
    ArmEvidence,
    ArmSource,
    ClearReason,
    Cover,
    KnownRedViolation,
)

pytestmark = pytest.mark.asyncio

T, U = file_check('t'), file_check('u')
V = file_check('v', 'pkg/tests/test_other.py')

_EVENT_KEYS = {
    'transition', 'episode_id', 'file', 'module', 'test_ids', 'test_ids_overflow', 'first_red_sha',
    'last_green_sha', 'source', 'reason', 'by', 'moved_sha', 'fix_task_id', 'passed_over', 'collects',
    'replacements', 'armed_files_24h',
}


async def _arm(scene, checks, *, sha=ROOT, source=ArmSource.ROOT_CONTROL, **kwargs):
    return await scene.book.arm(checks, first_red_sha=sha, source=source, evidence=evidence(checks, sha), **kwargs)


class TestArm:
    async def test_two_checks_of_one_file_share_an_episode_and_write_one_armed_row(self, tmp_path):
        scene = await make_book(tmp_path)
        run = failed_run([T, U])

        armed = await scene.book.arm(
            [T, U], first_red_sha=ROOT, source=ArmSource.ROOT_CONTROL,
            evidence=ArmEvidence.of_control(run, [T, U], ROOT), last_green_sha=OLDER,
        )

        assert {entry.check for entry in armed} == {T, U}
        assert len({entry.episode_id for entry in armed}) == 1
        assert scene.book.open() == armed
        ((task_id, data),) = scene.events('armed')
        assert set(data) == _EVENT_KEYS
        assert task_id is None
        assert data['episode_id'] == armed[0].episode_id
        assert (data['file'], data['module']) == ('pkg/tests/test_probe.py', 'pkg')
        assert data['test_ids'] == ['tests/test_probe.py::test_t', 'tests/test_probe.py::test_u']
        assert data['test_ids_overflow'] == 0
        assert (data['first_red_sha'], data['last_green_sha']) == (ROOT, OLDER)
        assert data['source'] == 'ROOT_CONTROL'
        assert (data['reason'], data['by'], data['moved_sha']) == (None, None, None)
        assert (data['fix_task_id'], data['passed_over'], data['collects']) == (None, 0, True)
        assert scene.observer.armed == [armed]

    async def test_a_check_the_evidence_lacks_is_refused_naming_k1(self, tmp_path):
        scene = await make_book(tmp_path)

        with pytest.raises(KnownRedViolation, match='K1') as err:
            await scene.book.arm([T, U], first_red_sha=ROOT, source=ArmSource.ROOT_CONTROL, evidence=evidence([T]))
        assert 'test_u' in str(err.value)
        assert scene.book.open() == ()

    async def test_evidence_of_another_commit_is_refused_naming_k1(self, tmp_path):
        scene = await make_book(tmp_path)

        with pytest.raises(KnownRedViolation, match='K1') as err:
            await scene.book.arm([T], first_red_sha=ROOT, source=ArmSource.ROOT_CONTROL, evidence=evidence([T], OTHER))
        assert OTHER in str(err.value)

    async def test_a_further_check_of_an_open_file_extends_its_episode(self, tmp_path):
        scene = await make_book(tmp_path)
        (first,) = await _arm(scene, [T])

        (second,) = await _arm(scene, [U])

        assert second.episode_id == first.episode_id
        ((_, data),) = scene.events('extended')
        assert data['episode_id'] == first.episode_id
        assert data['test_ids'] == ['tests/test_probe.py::test_u']

    async def test_rearming_an_open_check_on_an_older_commit_moves_first_red_back(self, tmp_path):
        scene = await make_book(tmp_path)
        scene.ancestry.known[(OLDER, ROOT)] = True
        await _arm(scene, [T])

        await _arm(scene, [T], sha=OLDER)

        (entry,) = scene.book.open()
        assert entry.first_red_sha == OLDER
        assert entry.check == T

    async def test_a_check_of_a_file_with_no_open_entry_starts_a_new_episode(self, tmp_path):
        scene = await make_book(tmp_path)
        (first,) = await _arm(scene, [T])

        (other,) = await _arm(scene, [V])

        assert other.episode_id != first.episode_id

    async def test_an_entry_armed_with_a_fix_task_carries_it(self, tmp_path):
        scene = await make_book(tmp_path)

        (entry,) = await _arm(scene, [T], source=ArmSource.PROBE, fix_task_id='42')

        assert entry.fix_task_id == '42'
        ((task_id, data),) = scene.events('armed')
        assert (task_id, data['fix_task_id'], data['source']) == ('42', '42', 'PROBE')


class TestCover:
    async def test_the_cover_lists_collecting_entries_valid_at_the_root(self, tmp_path):
        scene = await make_book(tmp_path)
        scene.ancestry.known[(OLDER, ROOT)] = True
        await _arm(scene, [T], sha=OLDER)
        await _arm(scene, [V], sha=ROOT, collects=False)

        cover = scene.book.cover_for(ROOT, member_task_ids=frozenset())

        assert cover == Cover(root_sha=ROOT, checks=(T,))

    async def test_an_entry_on_a_commit_not_behind_the_root_is_not_covered(self, tmp_path):
        scene = await make_book(tmp_path)
        scene.ancestry.known[(OTHER, ROOT)] = False
        await _arm(scene, [T], sha=OTHER)

        assert scene.book.cover_for(ROOT, member_task_ids=frozenset()).checks == ()

    async def test_an_unknown_ancestry_is_not_covered(self, tmp_path):
        scene = await make_book(tmp_path)
        await _arm(scene, [T], sha=OTHER)

        assert scene.book.cover_for(ROOT, member_task_ids=frozenset()).checks == ()

    async def test_an_entry_owned_by_a_member_is_never_covered(self, tmp_path):
        scene = await make_book(tmp_path)
        await _arm(scene, [T], source=ArmSource.PROBE, fix_task_id='42')
        await _arm(scene, [V])

        cover = scene.book.cover_for(ROOT, member_task_ids=frozenset({'42'}))

        assert cover.checks == (V,)
        assert scene.book.owned_by(frozenset({'42'})) == {T}
        assert scene.book.owned_by(frozenset({'7'})) == frozenset()

    async def test_must_run_files_include_an_unknown_ancestry(self, tmp_path):
        scene = await make_book(tmp_path)
        scene.ancestry.known[(OLDER, ROOT)] = False
        await _arm(scene, [T], sha=OTHER)
        await _arm(scene, [V], sha=OLDER)

        assert scene.book.must_run_files(ROOT) == {'pkg/tests/test_probe.py'}

    async def test_a_cover_stops_covering_once_one_of_its_entries_clears(self, tmp_path):
        scene = await make_book(tmp_path)
        await _arm(scene, [T, U])
        cover = scene.book.cover_for(ROOT, member_task_ids=frozenset())
        assert scene.book.still_covers(cover)

        await scene.book.clear(T, reason=ClearReason.OPERATOR, by='leo', note='fixed by hand')

        assert not scene.book.still_covers(cover)


class TestNoteMoved:
    async def test_a_reported_file_clears_its_passing_checks_only(self, tmp_path):
        scene = await make_book(tmp_path)
        await _arm(scene, [T, U])

        cleared = await scene.book.note_moved(
            OTHER, reported_files=frozenset({T.file}), still_failing=frozenset({U}),
        )

        assert tuple(entry.check for entry in cleared) == (T,)
        assert tuple(entry.check for entry in scene.book.open()) == (U,)
        ((_, data),) = scene.events('cleared')
        assert (data['reason'], data['by'], data['moved_sha']) == ('PASSED_AT_LANDING', 'lane', OTHER)
        assert data['test_ids'] == [T.test_id]
        assert scene.observer.cleared == [(cleared, ClearReason.PASSED_AT_LANDING, OTHER)]

    async def test_a_file_the_move_did_not_report_clears_nothing(self, tmp_path):
        scene = await make_book(tmp_path)
        await _arm(scene, [T])

        cleared = await scene.book.note_moved(OTHER, reported_files=frozenset(), still_failing=frozenset())

        assert cleared == ()
        assert len(scene.book.open()) == 1
        assert scene.events('cleared') == []

    async def test_a_non_collecting_entry_clears_at_a_move_reporting_its_file(self, tmp_path):
        scene = await make_book(tmp_path)
        await _arm(scene, [V], collects=False)

        cleared = await scene.book.note_moved(
            OTHER, reported_files=frozenset({V.file}), still_failing=frozenset({V}),
        )

        assert tuple(entry.check for entry in cleared) == (V,)
        assert scene.book.open() == ()


    async def test_a_reported_file_absent_from_the_moved_tree_clears_absent(self, tmp_path):
        scene = await make_book(tmp_path)
        await _arm(scene, [T, V])

        await scene.book.note_moved(
            OTHER, reported_files=frozenset({T.file, V.file}), still_failing=frozenset(), absent_files={T.file},
        )

        assert scene.book.open() == ()
        reasons = {data['file']: data['reason'] for _, data in scene.events('cleared')}
        assert reasons == {T.file: 'ABSENT_AT_LANDING', V.file: 'PASSED_AT_LANDING'}

class TestOperatorClear:
    async def test_an_operator_clear_needs_a_reason_text(self, tmp_path):
        scene = await make_book(tmp_path)
        await _arm(scene, [T])

        with pytest.raises(ValueError, match='reason'):
            await scene.book.clear(T, reason=ClearReason.OPERATOR, by='leo', note='')
        assert len(scene.book.open()) == 1

    async def test_an_operator_clear_with_a_note_writes_its_cleared_row(self, tmp_path):
        scene = await make_book(tmp_path)
        await _arm(scene, [T])

        await scene.book.clear(T, reason=ClearReason.OPERATOR, by='leo', note='env fixed')

        assert scene.book.open() == ()
        ((_, data),) = scene.events('cleared')
        assert (data['reason'], data['by'], data['moved_sha']) == ('OPERATOR', 'leo', None)
        ((entries, reason, moved_sha),) = scene.observer.cleared
        assert ([entry.check for entry in entries], reason, moved_sha) == ([T], ClearReason.OPERATOR, None)


async def test_the_release_count_is_persisted(tmp_path):
    scene = await make_book(tmp_path)

    assert await scene.book.note_release('r1') == 1
    assert await scene.book.note_release('r1') == 2


class TestJoinEpisodes:
    async def test_joining_moves_the_absorbed_entries_into_the_kept_episode(self, tmp_path):
        scene = await make_book(tmp_path)
        (kept,) = await _arm(scene, [T])
        (absorbed,) = await _arm(scene, [V])

        assert await scene.book.join_episodes(kept.episode_id, absorbed.episode_id) is True

        by_id = mapping_of(scene.book.open())
        assert by_id[V.test_id].episode_id == kept.episode_id

    async def test_an_episode_with_a_fix_task_is_never_joined(self, tmp_path):
        scene = await make_book(tmp_path)
        (kept,) = await _arm(scene, [T])
        (absorbed,) = await _arm(scene, [V], source=ArmSource.PROBE, fix_task_id='42')

        assert await scene.book.join_episodes(kept.episode_id, absorbed.episode_id) is False
        assert await scene.book.join_episodes(absorbed.episode_id, kept.episode_id) is False
        assert mapping_of(scene.book.open())[V.test_id].episode_id == absorbed.episode_id


class TestSearchesPending:
    async def test_an_armed_episode_is_pending_in_arming_order(self, tmp_path):
        scene = await make_book(tmp_path)
        (first,) = await _arm(scene, [T])
        (second,) = await _arm(scene, [V])
        await _arm(scene, [U])

        assert scene.book.searches_pending() == (first.episode_id, second.episode_id)

    async def test_a_noted_search_is_no_longer_pending(self, tmp_path):
        scene = await make_book(tmp_path)
        (first,) = await _arm(scene, [T])
        (second,) = await _arm(scene, [V])

        await scene.book.note_search_done(first.episode_id, brief_note='n')

        assert scene.book.searches_pending() == (second.episode_id,)

    async def test_a_joined_episode_whose_kept_rows_were_noted_is_not_pending(self, tmp_path):
        scene = await make_book(tmp_path)
        (kept,) = await _arm(scene, [T])
        (absorbed,) = await _arm(scene, [V])
        await scene.book.note_search_done(kept.episode_id)

        assert await scene.book.join_episodes(kept.episode_id, absorbed.episode_id) is True

        assert scene.book.searches_pending() == ()
