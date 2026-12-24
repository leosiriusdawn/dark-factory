"""The merge lane's batch state through the lane: alone, the release rule, cleared and outcomes.

Task 11051, plans/merge-pool-batches-prd.md 6.4: members of a batch whose verify
shows no evidence (timed out, infra) or a red with no culprit verify alone, as
one red set, until they leave the lane; when one of a red set is blocked on its
own red verify, the others are new requests again. A raised batch verify sends
only its owner alone. Live merger and verifier loops over a real tmp repo
(``_batch_state_scene.py``), observed through request futures, ``snapshot()``,
``lane.batch_state`` and the events db.
"""
from __future__ import annotations

import asyncio
import dataclasses
import os
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _batch_state_scene import (
    HoldingTreeVerifier,
    Running,
    batch_rows,
    chain_items,
    deep_scene,
    first_call,
    first_verdict,
    observation_ids,
    red_with,
    running,
    task_request,
    tree_tips,
)
from _merge_lane_fakes import RestartScene, TreeKeyedVerifier, passes, times_out

from orchestrator.event_store import EventType
from orchestrator.merge_lane import MergeRequest
from orchestrator.merge_lane.types import TrainCallbacks
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import make_flock_contention_result

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_BATCH = ('S', 'B1', 'B2', 'B3')


async def _requests(scene: RestartScene, *names: str, **fields: Any) -> dict[str, MergeRequest]:
    return {name: await task_request(scene, name, **fields) for name in names}


async def _statuses(run: Running, reqs: dict[str, MergeRequest]) -> dict[str, str]:
    return {name: (await run.run.outcome(request)).status for name, request in reqs.items()}


def _alone_rows(scene: RestartScene) -> list[dict[str, Any]]:
    return batch_rows(scene, 'alone')


def _ids(reqs: dict[str, MergeRequest], *names: str) -> list[str]:
    return [reqs[name].request_id for name in names]


def _alone_of(run: Running, reqs: dict[str, MergeRequest], *names: str) -> dict[str, bool]:
    return {name: run.lane.batch_state.alone(reqs[name].request_id) for name in names}


def _calls_of(verifier: TreeKeyedVerifier, task_id: str) -> list[object]:
    """What ``observe`` read during each verify *task_id* owned."""
    return [observed for owner, _files, observed in verifier.calls if owner == task_id]


async def _git(repo: Path, *argv: str, env: dict[str, str] | None = None, stdin: bytes | None = None) -> str:
    proc = await asyncio.create_subprocess_exec(
        'git', *argv, cwd=repo, env=env, stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    out, err = await proc.communicate(stdin)
    assert proc.returncode == 0, (argv, err.decode())
    return out.decode().strip()


async def _move_main_by_a_foreign_commit(repo: Path, tmp_path: Path) -> None:
    """A direct commit onto main made with plumbing only, so no checkout or index of the lane is touched."""
    env = {**os.environ, 'GIT_INDEX_FILE': str(tmp_path / 'foreign.index')}
    old = await _git(repo, 'rev-parse', 'refs/heads/main')
    await _git(repo, 'read-tree', old, env=env)
    blob = await _git(repo, 'hash-object', '-w', '--stdin', stdin=b'landed elsewhere\n')
    await _git(repo, 'update-index', '--add', '--cacheinfo', f'100644,{blob},FOREIGN.txt', env=env)
    tree = await _git(repo, 'write-tree', env=env)
    new = await _git(repo, 'commit-tree', tree, '-p', old, '-m', 'Foreign landing')
    await _git(repo, 'update-ref', 'refs/heads/main', new, old)


_TRIVIAL = dataclasses.replace(passes('trivially passed').result, trivial=True)


class TestNoEvidenceSendsTheBatchAlone:
    """Row 3: a batch verify that shows nothing sends its members alone, as one red set."""

    @pytest.mark.parametrize('first', [
        pytest.param(times_out().result, id='timed_out'),
        pytest.param(make_flock_contention_result('local', 11, 12), id='lock_contention'),
    ])
    async def test_each_member_verifies_alone_with_reason_no_evidence(
        self, tmp_path: Path, first: VerifyResult,
    ) -> None:
        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH)
        async with running(scene, TreeKeyedVerifier(first_verdict(first, red_with()))) as run:
            run.put(*reqs.values())
            statuses = await _statuses(run, reqs)

        assert statuses == dict.fromkeys(_BATCH, 'done')
        (row,) = _alone_rows(scene)
        assert sorted(row['request_ids']) == sorted(_ids(reqs, *_BATCH))
        assert (row['reason'], row['scanning']) == ('no_evidence', False)
        assert row['red_set'] == observation_ids(scene, 'S')[0]
        assert chain_items(scene, 'S') == [4, 1]
        for name in _BATCH[1:]:
            assert chain_items(scene, name) == [1], name

    async def test_a_trivial_pass_sends_nobody_alone(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH)
        async with running(scene, TreeKeyedVerifier(lambda files: _TRIVIAL)) as run:
            run.put(*reqs.values())
            statuses = await _statuses(run, reqs)

        assert statuses == dict.fromkeys(_BATCH, 'done')
        assert _alone_rows(scene) == []
        assert chain_items(scene, 'S') == [4]


class TestARedBatchSendsItsMembersAlone:
    """A red batch verify names no culprit, so every member verifies alone (unscannable before sigma2)."""

    async def test_a_red_batch_sends_every_member_alone(self, tmp_path: Path) -> None:
        """B3 is red. Every later verify carries one item: no member of the
        red batch was taken into another batch while S was requeued."""
        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH)
        async with running(scene, TreeKeyedVerifier(red_with('B3'))) as run:
            run.put(*reqs.values())
            statuses = await _statuses(run, reqs)

        assert statuses == {'S': 'done', 'B1': 'done', 'B2': 'done', 'B3': 'blocked'}
        (row,) = _alone_rows(scene)
        assert sorted(row['request_ids']) == sorted(_ids(reqs, *_BATCH))
        assert (row['reason'], row['red_set']) == ('unscannable', observation_ids(scene, 'S')[0])
        assert chain_items(scene, 'S') == [4, 1]
        for name in _BATCH[1:]:
            assert chain_items(scene, name) == [1], name


class TestTheReleaseRule:
    """Rows 22 and 23: only a member blocked on its own red verify releases the rest of its red set."""

    async def test_a_member_blocked_on_its_own_red_makes_the_others_new(self, tmp_path: Path) -> None:
        """B2 is red. After the red batch the links verify alone first and the
        requeued owner last: B1 lands alone; B2 is blocked alone, so B3 and S
        are new requests again and B3 chains S."""
        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH)
        verifier = TreeKeyedVerifier(red_with('B2'))
        async with running(scene, verifier) as run:
            verifier.observe = lambda: (
                _alone_of(run, reqs, 'B3', 'S'),
                [run.lane.batch_state.cleared_at(reqs[name].request_id) is not None for name in ('B3', 'S')],
            )
            run.put(*reqs.values())
            statuses = await _statuses(run, reqs)

        assert statuses == {'S': 'done', 'B1': 'done', 'B2': 'blocked', 'B3': 'done'}
        (blocked,) = batch_rows(scene, 'blocked')
        assert blocked['request_id'] == reqs['B2'].request_id
        assert sorted(blocked['released']) == sorted(_ids(reqs, 'B3', 'S'))
        assert _calls_of(verifier, 'B3') == [({'B3': False, 'S': False}, [False, False])]
        assert chain_items(scene, 'B3') == [2]

    async def test_a_time_out_and_a_drop_release_nobody(self, tmp_path: Path) -> None:
        """S is red. B1's alone verify is cancelled by its waiter and B2's
        alone verify times out: neither is a block on a red, so B3 and S
        still verify alone."""
        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH)

        def verdict(files: frozenset[str]) -> VerifyResult:
            return times_out().result if files == {'B2.txt'} else red_with('S')(files)

        verifier = HoldingTreeVerifier(verdict, hold=lambda files: files == {'B1.txt'})
        async with running(scene, verifier) as run:
            verifier.observe = lambda: _alone_of(run, reqs, 'B3', 'S')
            run.put(*reqs.values())
            await run.run.reaches(verifier.entered, label="B1's alone verify under way")
            reqs['B1'].result.cancel()
            statuses = await _statuses(run, {name: reqs[name] for name in ('B2', 'B3', 'S')})

        assert statuses == {'B2': 'blocked', 'B3': 'done', 'S': 'blocked'}
        assert _calls_of(verifier, 'B3') == [{'B3': True, 'S': True}]
        assert chain_items(scene, 'B3') == [1]
        assert chain_items(scene, 'S') == [4, 1]
        assert [row['released'] for row in batch_rows(scene, 'blocked')] == [[]]


class TestARedSetMemberRebasedAtTheGate:
    """Task 14034: a rebased-head re-verify keeps the red set its request was sent alone in."""

    async def test_a_block_on_the_rebased_head_releases_the_rest_of_the_red_set(self, tmp_path: Path) -> None:
        """The batch is red and unscannable, so all four verify alone. Main moves
        during B2's alone verify, so B2's pass is gate-rebased and its rebased head
        re-verified; that re-verify is red. B2's block releases B3 and S."""
        members = frozenset(f'{name}.txt' for name in _BATCH)

        def verdict(files: frozenset[str]) -> VerifyResult:
            if files >= members:
                return red_with('B3')(files)
            if {'B2.txt', 'FOREIGN.txt'} <= files:
                return red_with('B2')(files)
            return passes().result

        scene = deep_scene(tmp_path)
        reqs = await _requests(scene, *_BATCH)
        verifier = HoldingTreeVerifier(
            verdict, hold=lambda files: 'B2.txt' in files and 'S.txt' not in files and 'FOREIGN.txt' not in files,
        )
        async with running(scene, verifier) as run:
            run.put(*reqs.values())
            await run.run.reaches(verifier.entered, label="B2's alone verify under way")
            b2_alone = run.lane.batch_state.alone_reason(reqs['B2'].request_id)
            await _move_main_by_a_foreign_commit(scene.git_ops.project_root, tmp_path)
            verifier.release.set()
            statuses = await _statuses(run, reqs)

        assert b2_alone is not None and b2_alone.red_set is not None
        assert statuses['B2'] == 'blocked'
        rebased = [row for row in _alone_rows(scene) if row['reason'] == 'rebased_head']
        assert rebased == []
        (blocked,) = [row for row in batch_rows(scene, 'blocked') if row['request_id'] == reqs['B2'].request_id]
        assert blocked['red_set'] == b2_alone.red_set
        assert sorted(blocked['released']) == sorted(_ids(reqs, 'B3', 'S'))
        assert chain_items(scene, 'B3') == [2]


class TestARaisedBatchVerify:
    """Row 39: an error out of a batch tree is not attributable, so only the owner goes alone."""

    async def test_the_owner_is_alone_with_no_red_set(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path, chain_cap=2)
        reqs = await _requests(scene, 'S', 'B1')
        verifier = TreeKeyedVerifier(red_with(), raising=first_call(lambda files: len(files) == 2))
        async with running(scene, verifier) as run:
            verifier.observe = lambda: [
                (row['owner_task_id'], row['link_task_ids']) for row in run.lane.snapshot()['chain_reservations']
            ]
            run.put(*reqs.values())
            statuses = await _statuses(run, reqs)

        assert statuses == {'S': 'done', 'B1': 'done'}
        (row,) = _alone_rows(scene)
        assert row['request_ids'] == [reqs['S'].request_id]
        assert (row['reason'], row['red_set']) == ('verify_raised', None)
        assert _calls_of(verifier, 'S') == [[('S', ['B1'])], []]


class _TrainHooks:
    """Train callbacks: every member reports merge-deferred, as a workflow parked on 'superseded' does."""

    def __init__(self) -> None:
        self.marked_done: list[str] = []

    def factory(self, train_id: str) -> TrainCallbacks:
        return TrainCallbacks(
            status_check=self._statuses, mark_member_done=self._mark_done, redrive_member=AsyncMock(),
        )

    async def _statuses(self, ids: list[str]) -> dict[str, str]:
        return dict.fromkeys(ids, 'merge-deferred')

    async def _mark_done(self, task_id: str, _sha: str) -> None:
        self.marked_done.append(task_id)


class TestCoalescing:

    async def test_alone_requests_waiting_together_form_no_train(self, tmp_path: Path) -> None:
        """B4 is red, so S and B1-B4 are alone. The coalescer is shut until the
        red batch verify is under way, and every member is awaited by a
        workflow, so after the red batch alone members wait in the lane
        together while the merger ticks: no train forms from them, and each
        verifies alone."""
        names = ('S', 'B1', 'B2', 'B3', 'B4')
        scene = deep_scene(tmp_path, chain_cap=5, merge_train_coalesce_enabled=True)
        reqs = await _requests(scene, *names, awaited_by_workflow=True)
        coalescing = asyncio.Event()
        verifier = HoldingTreeVerifier(red_with('B4'), hold=lambda files: len(files) == len(names))
        async with running(
            scene, verifier, train_callback_factory=_TrainHooks().factory,
            merge_ready_predicate=lambda request: None if coalescing.is_set() else 'not yet',
        ) as run:
            run.put(*reqs.values())
            await run.run.reaches(verifier.entered, label='the batch verify under way')
            coalescing.set()
            verifier.release.set()
            statuses = await _statuses(run, reqs)

        assert statuses == {'S': 'done', 'B1': 'done', 'B2': 'done', 'B3': 'done', 'B4': 'blocked'}
        assert _trains(scene) == []
        assert chain_items(scene, 'S') == [5, 1]
        for name in names[1:]:
            assert chain_items(scene, name) == [1], name


def _trains(scene: RestartScene) -> list[list[str]]:
    return [
        row['data']['member_task_ids']
        for row in scene.events('reader').fetch_events_by_type_all_runs(EventType.train_coalesced)
    ]


def _landed(scene: RestartScene) -> dict[str, str]:
    """Each landed request's kind, by request id, from the 'landed' rows."""
    return {row['request_id']: row['kind'] for row in batch_rows(scene, 'landed')}


def _cleared_in_snapshot(run: Running) -> dict[str, bool]:
    return {entry['task_id']: entry['cleared_at'] is not None for entry in run.lane.snapshot()['entries']}


class TestClearedAndOutcomes:
    """Rows 35, 47 and 48: links a green batch did not land are cleared at their tips, and a landing records its kind."""

    async def test_links_a_green_batch_did_not_land_are_cleared_and_land_as_cleared(
        self, tmp_path: Path,
    ) -> None:
        """Every tree is green. S lands, B1 lands, and the advance for B2 fails
        its CAS, so the walk stops: B2 and B3 are cleared at the tips the green
        batch merged, B2 then batches B3, and both land as cleared."""
        scene = deep_scene(tmp_path, advance_fails_at=3)
        reqs = await _requests(scene, *_BATCH)
        verifier = TreeKeyedVerifier(red_with())
        async with running(scene, verifier) as run:
            verifier.observe = lambda: tuple(_cleared_in_snapshot(run).get(name) for name in ('B2', 'B3'))
            run.put(*reqs.values())
            statuses = await _statuses(run, reqs)

        assert statuses == dict.fromkeys(_BATCH, 'done')
        tips = tree_tips(scene, 'S')
        assert [(row['request_id'], row['tip'], row['kind']) for row in batch_rows(scene, 'cleared')] == [
            (reqs[name].request_id, tips[reqs[name].request_id], 'new') for name in ('B2', 'B3')
        ]
        assert _calls_of(verifier, 'B2') == [(True, True)]
        assert chain_items(scene, 'B2') == [2]
        assert _landed(scene) == {
            reqs['S'].request_id: 'new', reqs['B1'].request_id: 'new',
            reqs['B2'].request_id: 'cleared', reqs['B3'].request_id: 'cleared',
        }

    async def test_a_red_batch_makes_cleared_members_new_and_sends_new_ones_alone(
        self, tmp_path: Path,
    ) -> None:
        """B2 and B3 are cleared as above; N1, red, waited behind the first
        batch and dispatches next, batching B2 and B3. That batch is red: B2
        and B3 were cleared at the tips it merged, so they are new again and
        not alone (row 47), while N1 goes alone. B2 batches B3 again and both
        land as new; N1 is blocked alone and records no landing."""
        scene = deep_scene(tmp_path, advance_fails_at=3)
        reqs = await _requests(scene, *_BATCH, 'N1')
        async with running(scene, TreeKeyedVerifier(red_with('N1'))) as run:
            run.put(*reqs.values())
            statuses = await _statuses(run, reqs)

        assert statuses == {**dict.fromkeys(_BATCH, 'done'), 'N1': 'blocked'}
        red_set = observation_ids(scene, 'N1')[0]
        (uncleared,) = batch_rows(scene, 'uncleared')
        assert sorted(uncleared['request_ids']) == sorted(_ids(reqs, 'B2', 'B3'))
        assert uncleared['red_set'] == red_set
        (alone,) = _alone_rows(scene)
        assert (alone['request_ids'], alone['red_set'], alone['reason']) == (
            [reqs['N1'].request_id], red_set, 'unscannable',
        )
        assert chain_items(scene, 'N1') == [3, 1]
        assert chain_items(scene, 'B2') == [2]
        assert _landed(scene) == {reqs[name].request_id: 'new' for name in _BATCH}

    async def test_a_dropped_request_records_no_landing(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path, chain_cap=2)
        reqs = await _requests(scene, 'S', 'D')
        verifier = HoldingTreeVerifier(red_with(), hold=lambda files: files == {'S.txt'})
        async with running(scene, verifier) as run:
            run.put(reqs['S'])
            await run.run.reaches(verifier.entered, label="S's verify under way")
            run.put(reqs['D'])
            await run.run.until(lambda: 'D' in _cleared_in_snapshot(run), label='D buffered')
            reqs['D'].result.cancel()
            verifier.release.set()
            assert (await run.run.outcome(reqs['S'])).status == 'done'

        assert _landed(scene) == {reqs['S'].request_id: 'new'}
