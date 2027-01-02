"""A conflict decided on a base whose owner then fails is re-merged, not
delivered (task 7250; mr-3b29506c, 7217 vs 7180).

In that run 7180 failed its verify while nothing else was in the verify
frontier, so its commit was never recorded dead, and 7217's conflict with
it, decided on that commit, was delivered as final. Here H holds 'local',
the lane's only host. P merges on H's commit and waits for the host; S,
which conflicts with P alone, is decided a conflict on P's commit. P then
fails alone. S must be re-merged onto main at its dispatch and land.

Live merger and verifier loops over a real tmp git repo. Every observation
is public: request futures, main's tree, the verifier's calls and the
events.db rows.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import seed_repo
from _merge_lane_fakes import (
    FakeVerifier,
    branch_merge_request,
    fails,
    hangs_until,
    lane_scene_config,
    make_lane,
    running_lane,
)
from _recording_event_store import EventBellStore

from orchestrator.config import GitConfig, MergeDeepConfig
from orchestrator.event_store import EventType
from orchestrator.git_ops import GitOps

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', worktree_dir='.worktrees',
    push_after_advance=False,
)


async def _git_stdout(repo: Path, *args: str) -> str:
    proc = await asyncio.create_subprocess_exec(
        'git', *args, cwd=repo,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
    )
    stdout, _ = await proc.communicate()
    assert proc.returncode == 0, f'git {" ".join(args)} exited {proc.returncode}'
    return stdout.decode()


def _rows(db: Path, event_type: EventType, task_id: str) -> list[dict[str, Any]]:
    """The data of every *event_type* row for *task_id*, oldest first."""
    with contextlib.closing(sqlite3.connect(db)) as conn:
        found = conn.execute(
            'SELECT data FROM events WHERE event_type = ? AND task_id = ? ORDER BY id',
            (event_type.value, task_id),
        ).fetchall()
    return [json.loads(data) for (data,) in found]


class TestAConflictDecidedOnABaseThatThenFails:
    async def test_the_conflict_is_remerged_onto_main_and_lands(self, tmp_path: Path) -> None:
        repo = seed_repo(tmp_path / 'repo')
        git_ops = GitOps(_GIT, repo)
        config = lane_scene_config(
            repo, _GIT, merge_deep=MergeDeepConfig(chain_cap=0),
            verify_cross_check_remote_green=False,
        )
        assert config.merge_deep.chain_cap == 0, (
            f'the operational yaml switched deep chains on in the scene: {config.merge_deep!r}'
        )
        db = tmp_path / 'events.db'
        store = EventBellStore(db, run_id='conflict-on-dead-base')
        h = await branch_merge_request(git_ops, config, 'H', filename='H.txt')
        p = await branch_merge_request(git_ops, config, 'P', filename='shared.txt')
        s = await branch_merge_request(git_ops, config, 'S', filename='shared.txt')
        h_entered, release_h = asyncio.Event(), asyncio.Event()
        local = FakeVerifier(scripts={
            'H': hangs_until(release_h, entered=h_entered),
            'P': fails(category='test_failure', summary='P is red'),
        })
        queue: asyncio.Queue[Any] = asyncio.Queue()
        lane = make_lane(
            git_ops, queue, verifier=local, event_store=store,
            speculation_depth=3, remote_runners=[],
        )

        async with running_lane(lane) as run:
            queue.put_nowait(h)
            await run.reaches(h_entered, label='H verifying on local', unresolved=(h,))
            queue.put_nowait(p)
            await run.reaches(
                store.bell(EventType.merge_dequeued, 'P'), label='P dequeued behind H',
                unresolved=(h, p),
            )
            queue.put_nowait(s)
            await run.reaches(
                store.bell(EventType.merge_attempt, 'S'), label="S decided on P's commit",
                unresolved=(h, p, s),
            )
            release_h.set()
            outcomes = {req.task_id: (await run.outcome(req)).status for req in (h, p, s)}

        assert outcomes == {'H': 'done', 'P': 'blocked', 'S': 'done'}, outcomes
        assert 'H.txt' in (await _git_stdout(repo, 'ls-tree', '--name-only', 'main')).split()
        assert await _git_stdout(repo, 'show', 'main:shared.txt') == '# S\n'
        assert local.verified == ['H', 'P', 'S']
        [stacked] = _rows(db, EventType.speculative_merge, 'S')
        [voided] = _rows(db, EventType.verdict_voided, 'S')
        assert voided['point'] == 'dispatch'
        assert voided['dead_link'] == stacked['base_sha']
        assert voided['killer'] == {'site': 'head_failed', 'task_id': 'P', 'chain_id': None}
