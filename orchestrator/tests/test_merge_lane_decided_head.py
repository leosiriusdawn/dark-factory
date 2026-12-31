"""A front request decided before it became the front is finalized at once (task 9341).

Live merger and verifier loops over a real tmp git repo. H, the front, verifies
on 'h-host', P behind it on 'p-host', and S behind P on 'local', where S's
FIRST verify never ends. P is decided while H is still the front, so once H
lands P is a front with nothing left to wait for: S's verify is the only one
running, two hosts are free and nothing arrives.

Every observation is public: ``snapshot()``, request futures, main's history
and the fakes' call ledgers.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from _merge_deep_scene import (
    LiveLane,
    LiveLaneScene,
    _landed_task_files,
    deep_config,
    lane_requests,
    live_lane_scene,
    running_live_lane,
)
from _merge_lane_fakes import (
    FakeRemoteRunner,
    FakeVerifier,
    TreeKeyedRemote,
    TreeTest,
    fails,
    hangs_until,
    no_tree,
    passes,
    slot_states,
)
from _orch_helpers import wait_responsive

from orchestrator.merge_lane import MergeOutcome, MergeRequest
from orchestrator.verify import VerifyResult

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


def _holds_p(files: frozenset[str]) -> bool:
    return 'P.txt' in files


@dataclass
class _Scene:
    """A running lane with H, P and S all verifying, in that order."""

    scene: LiveLaneScene
    run: LiveLane
    reqs: dict[str, MergeRequest]
    verifier: FakeVerifier
    release_h: asyncio.Event
    release_p: asyncio.Event

    async def p_is_decided_behind_h(self) -> None:
        """P's verify has ended and freed its host while H still verifies."""
        await self.run.lane_run.until(
            lambda: slot_states(self.run.lane)['p-host'] == 'free',
            label="P's verify ended behind H", unresolved=(self.reqs['H'], self.reqs['S']),
        )

    async def outcome(self, name: str, *, why: str) -> MergeOutcome:
        return await wait_responsive(self.reqs[name].result, label=f'{name} outcome: {why}')

    async def landed(self) -> list[str]:
        return await _landed_task_files(self.scene)


@contextlib.asynccontextmanager
async def _three_verifying(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, red: TreeTest = no_tree,
) -> AsyncIterator[_Scene]:
    """Run a lane until H, P and S all verify; 'p-host' fails the trees *red* selects."""
    def verdict(files: frozenset[str]) -> VerifyResult:
        return (fails(category='test_failure', summary='red P') if red(files) else passes()).result

    scene = live_lane_scene(tmp_path, monkeypatch, merge_deep=deep_config(chain_cap=0))
    reqs = await lane_requests(scene, 'H', 'P', 'S')
    entered = {name: asyncio.Event() for name in reqs}
    release_h, release_p = asyncio.Event(), asyncio.Event()
    remotes = [
        FakeRemoteRunner('h-host', release=release_h, entered=entered['H']),
        TreeKeyedRemote(
            'p-host', scene.git_ops.project_root, verdict=verdict, hold=_holds_p,
            release=release_p, entered=entered['P'],
        ),
    ]
    verifier = FakeVerifier(sequence=[hangs_until(asyncio.Event(), entered=entered['S'])])
    async with running_live_lane(
        scene, verifier=verifier, remotes=remotes, speculation_depth=3,
    ) as run:
        for name, request in reqs.items():
            run.put(request)
            await run.lane_run.reaches(
                entered[name], label=f'{name} verify under way', unresolved=reqs.values(),
            )
        yield _Scene(scene, run, reqs, verifier, release_h, release_p)


class TestAFrontDecidedBeforeItWasTheFrontIsFinalizedAtOnce:

    async def test_a_passed_front_lands_while_the_verify_behind_it_runs(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """P's pass covers H too, so H lands on it (task 10995) and P is next."""
        async with _three_verifying(tmp_path, monkeypatch) as s:
            s.release_p.set()
            assert (await s.outcome('H', why="lands on P's pass")).status == 'done'
            assert (await s.outcome('P', why='passed before H landed')).status == 'done'
            assert await s.landed() == ['H', 'P']
            assert s.verifier.verified == ['S']
            assert not s.reqs['S'].result.done()

    async def test_a_failed_front_is_refused_while_the_verify_behind_it_runs(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Refusing P frees S, which lands on a fresh verify of a tree without P."""
        async with _three_verifying(tmp_path, monkeypatch, red=_holds_p) as s:
            s.release_p.set()
            await s.p_is_decided_behind_h()
            s.release_h.set()
            assert (await s.outcome('H', why='lands on its own pass')).status == 'done'
            refused = await s.outcome('P', why='failed before H landed')
            assert (refused.status, refused.failure_category) == ('blocked', 'test_failure')
            assert (await s.outcome('S', why='re-verified without P')).status == 'done'
            assert await s.landed() == ['H', 'S']

    async def test_a_withdrawn_front_is_dropped_while_the_verify_behind_it_runs(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Dropping P frees S, which lands on a fresh verify of a tree without P."""
        async with _three_verifying(tmp_path, monkeypatch) as s:
            s.reqs['P'].result.cancel()
            await s.p_is_decided_behind_h()
            s.release_h.set()
            assert (await s.outcome('H', why='lands on its own pass')).status == 'done'
            assert (await s.outcome('S', why='re-verified without P')).status == 'done'
            assert await s.landed() == ['H', 'S']
