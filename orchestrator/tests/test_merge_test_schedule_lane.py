"""The rotating merge test schedule through a real merge lane (plans/rotating-merge-test-schedule-prd.md §6.3, §6.5).

A live ``MergeLane`` over a real repository merges requests through its queue, as production does; the schedule is
observed only through the merge_verify rows, the schedule store and the request futures. The repository carries the
gate scene's three modules (``_merge_test_schedule_gate_scene.py``), and each request is task-scoped to them.

- (a) one request: its row's block is planned over its one-member tree, its green covers every file, and its landing
  is one main_move under the block's run key.
- (b) scenario 44 through the lane: a chain landing k requests on one tip verdict is one move of k members.
- (c) scenario 7 through the lane: a request stacked on an in-flight one counts that entry as a move below it.
- (d) mode off: no store, and no 'schedule' key on any row.

This module imports merge_lane fakes, so the merge-lane ratchet counts its private reads: it makes none.
"""
from __future__ import annotations

import asyncio
import dataclasses
import sqlite3
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _merge_lane_fakes import (
    FakeRemoteRunner,
    TreeKeyedVerifier,
    branch_merge_request,
    lane_scene_config,
    make_lane,
    merge_through_lane,
    pinned_batch_size,
    running_lane,
)
from _merge_test_schedule_fit import model_fit
from _merge_test_schedule_gate_scene import (
    A_FILES,
    B_FILES,
    SEED_FILES,
    SLOW_SECONDS,
    TEST_FILES,
    green,
    scene_modules,
)
from _orch_helpers import MERGE_GATE_BARRIER_TIMEOUT, wait_responsive
from _scene_git import commit, git
from shared.run_events import EventType

from orchestrator.config import GitConfig, MergeDeepConfig, OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.types import MergeRequest
from orchestrator.merge_test_schedule.model import Mode, RunReason
from orchestrator.merge_test_schedule.plan import enumerate_test_files, is_rotation_turn
from orchestrator.merge_test_schedule.record import ScheduleLanding, record_landing, schedule_status
from orchestrator.merge_test_schedule.run_reason_code import RUN_REASONS_FIELD, decode_run_reasons
from orchestrator.merge_test_schedule.state import (
    ScheduleStore,
    read_would_leaks,
    schedule_db_path,
    write_model_fit,
)
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.narrow_gate_config import NarrowMergeGateConfig

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', worktree_dir='.worktrees',
    push_after_advance=False,
)
_DEEP = MergeDeepConfig(
    chain_cap=3, chain_build_timeout_secs=300,
    chain_reservation_timeout_secs=1e9,
)
NON_GUARD_FILES = tuple(sorted((*A_FILES, *B_FILES)))


@dataclasses.dataclass
class LaneScene:
    root: Path
    config: OrchestratorConfig
    git_ops: GitOps
    events: EventStore

    @property
    def store(self) -> ScheduleStore:
        return ScheduleStore(schedule_db_path(self.root))

    def head(self) -> str:
        return git(self.root, 'rev-parse', 'main')

    async def request(self, name: str) -> MergeRequest:
        """Task *name*'s request, adding root-level ``<name>.txt``, scoped to the scene's three modules."""
        req = await branch_merge_request(self.git_ops, self.config, name, filename=f'{name}.txt')
        return dataclasses.replace(req, module_configs=scene_modules())

    def rows(self) -> list[dict[str, Any]]:
        return self.events.fetch_events_by_type(EventType.merge_verify)

    def row_of(self, task_id: str) -> dict[str, Any]:
        """*task_id*'s newest merge_verify row."""
        return [row for row in self.rows() if row['task_id'] == task_id][-1]

    def moves(self) -> list[tuple[str, int, str | None]]:
        return [tuple(row) for row in self._query('SELECT tip_commit, members, run_key FROM main_move ORDER BY seq')]

    def coverage(self) -> dict[str, str]:
        return dict(self._query('SELECT path, covered_commit FROM file_coverage'))

    def _query(self, sql: str) -> list[tuple[Any, ...]]:
        path = self.store.path
        if not path.exists():
            return []
        conn = sqlite3.connect(f'{path.as_uri()}?mode=ro', uri=True)
        try:
            return conn.execute(sql).fetchall()
        finally:
            conn.close()

    def runs(self, row: Mapping[str, Any]) -> dict[str, RunReason | None]:
        """The run reason per file of *row*'s block, over its merge commit's enumeration."""
        block = row['data']['schedule']
        enumeration = enumerate_test_files(
            git(self.root, 'ls-tree', '-r', '--name-only', row['data']['merge_sha']).splitlines())
        decoded = decode_run_reasons(block[RUN_REASONS_FIELD], block['enumeration_digest'], enumeration)
        assert isinstance(decoded, Mapping), decoded
        return {path: code.reason for path, code in decoded.items()}

    async def direct_move(self, tag: str) -> None:
        """One recorded move of main that touches no test file, as an advance the lane did not make."""
        moved_from = self.head()
        tip = commit(self.root, f'direct {tag}', {'README.md': f'# direct {tag}\n'})
        await record_landing(
            self.config,
            ScheduleLanding(dispatch=None, tip_commit=tip, moved_from=moved_from, members=1, task_id='mover'),
            event_store=self.events, escalation_queue=None, now=datetime.now(UTC),
        )


async def _open_scene(tmp_path: Path, *, mode: str = 'log') -> LaneScene:
    root = seed_repo(tmp_path / 'repo', RepoSeed(files=tuple(sorted(SEED_FILES.items())), message='init'))
    config = lane_scene_config(
        root, _GIT, verify_host_policy='prefer_remote', verify_cross_check_remote_green=False,
        merge_deep=_DEEP, narrow_merge_gate=NarrowMergeGateConfig(enabled=False),
        merge_test_schedule=MergeTestScheduleConfig(mode=Mode(mode)),
    )
    scene = LaneScene(root, config, GitOps(_GIT, root), EventStore(db_path=tmp_path / 'events.db', run_id='lane'))
    if mode != 'off':
        await write_model_fit(scene.store, model_fit(seconds=dict.fromkeys(TEST_FILES, SLOW_SECONDS)),
                              {'file_runs': 0})
    return scene


def _green_verifier() -> TreeKeyedVerifier:
    return TreeKeyedVerifier(lambda _files: green())


class _Host:
    """A remote verify host that holds each verify until released."""

    def __init__(self, name: str, *, held: bool = True) -> None:
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        if not held:
            self.release.set()
        self.runner = FakeRemoteRunner(name, release=self.release, entered=self.entered)

    async def wait_entered(self, label: str) -> None:
        await wait_responsive(self.entered.wait(), timeout=MERGE_GATE_BARRIER_TIMEOUT, label=label)


async def _land_one_locally(scene: LaneScene, name: str) -> None:
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(scene.git_ops, queue, verifier=_green_verifier(), event_store=scene.events)
    outcome = await merge_through_lane(lane, queue, await scene.request(name))
    assert outcome.status == 'done', outcome


async def test_one_request_is_planned_covered_and_one_move(tmp_path: Path) -> None:
    scene = await _open_scene(tmp_path)
    seeded = scene.head()

    await _land_one_locally(scene, 'T1')

    row = scene.row_of('T1')
    block = row['data']['schedule']
    assert (block['status'], block['new_members']) == ('planned', 1)
    assert await read_would_leaks(scene.store) == ()
    landed = scene.head()
    assert scene.coverage() == dict.fromkeys(TEST_FILES, landed)
    # The store's first move records main's head before it as an advance the lane did not make, with no key.
    assert scene.moves() == [(seeded, 1, None), (landed, 1, block['run_key'])]


async def test_chain_landing_is_one_move_scenario_44_lane(tmp_path: Path) -> None:
    scene = await _open_scene(tmp_path)
    seeded = scene.head()
    reqs = {name: await scene.request(name) for name in ('H', 'S', 'F1', 'F2')}
    head_host, s_host = _Host('head-host'), _Host('s-host')
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        scene.git_ops, queue, verifier=_green_verifier(), speculation_depth=3,
        merge_evidence=pinned_batch_size(_DEEP.chain_cap),
        remote_runners=[head_host.runner, s_host.runner], event_store=scene.events,
    )

    async with running_lane(lane):
        queue.put_nowait(reqs['H'])
        await head_host.wait_entered('H verify under way on head-host')
        for name in ('S', 'F1', 'F2'):
            queue.put_nowait(reqs[name])
        await s_host.wait_entered("S's tip verify under way on s-host")
        (reservation,) = lane.snapshot()['chain_reservations']
        assert (reservation['owner_task_id'], reservation['link_task_ids']) == ('S', ['F1', 'F2'])
        head_host.release.set()
        s_host.release.set()
        outcomes = {name: await wait_responsive(req.result, label=f'{name} outcome') for name, req in reqs.items()}

    assert {name: outcome.status for name, outcome in outcomes.items()} == dict.fromkeys(reqs, 'done')
    h_block, s_block = scene.row_of('H')['data']['schedule'], scene.row_of('S')['data']['schedule']
    assert s_block['new_members'] == 4
    assert scene.moves() == [
        (seeded, 1, None),
        (head_host.runner.calls[0], 1, h_block['run_key']),
        (scene.head(), 3, s_block['run_key']),
    ]


async def test_a_stacked_request_counts_the_in_flight_entry_below_it_scenario_7_lane(tmp_path: Path) -> None:
    scene = await _open_scene(tmp_path)
    bound = scene.config.merge_test_schedule.schedule_params().bound_main_moves
    await _land_one_locally(scene, 'cold')
    assert set(scene.coverage()) == set(TEST_FILES)
    for i in range(bound - 2):
        await scene.direct_move(str(i))
    h_cursor = schedule_status(scene.config, None)['cursor'] + 1
    f = next(path for path in NON_GUARD_FILES if not is_rotation_turn(path, h_cursor, bound))
    reqs = {name: await scene.request(name) for name in ('H', 'X')}
    head_host, spare = _Host('head-host'), _Host('spare', held=False)
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        scene.git_ops, queue, verifier=_green_verifier(), speculation_depth=3,
        remote_runners=[head_host.runner, spare.runner], event_store=scene.events,
    )

    async with running_lane(lane):
        queue.put_nowait(reqs['H'])
        await head_host.wait_entered('H verify under way on head-host')
        queue.put_nowait(reqs['X'])
        await spare.wait_entered("X's verify under way on spare")
        head_host.release.set()
        outcomes = {name: await wait_responsive(req.result, label=f'{name} outcome') for name, req in reqs.items()}

    assert {name: outcome.status for name, outcome in outcomes.items()} == {'H': 'done', 'X': 'done'}
    h_row, x_row = scene.row_of('H'), scene.row_of('X')
    assert scene.runs(h_row)[f] is None
    assert scene.runs(x_row)[f] is RunReason.BOUND
    assert x_row['data']['schedule']['new_members'] == 2


async def test_mode_off_writes_no_store_and_no_block(tmp_path: Path) -> None:
    scene = await _open_scene(tmp_path, mode='off')

    await _land_one_locally(scene, 'T1')

    rows = scene.rows()
    assert rows
    assert all('schedule' not in row['data'] for row in rows)
    assert not schedule_db_path(scene.root).exists()
