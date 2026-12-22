"""A docs-lane request as a batch member (task 14035, plans/merge-pool-batches-prd.md 6.5).

While the pipeline is busy a docs-lane request rides it: a waiting docs request
is a batch-rule candidate and a chain link in pool order, and a chain holding
one is verified by the full gate on whatever host it leased, never the narrow
docs gate. Live merger and verifier loops over a real tmp repo
(``_batch_state_scene.py``, ``_scan_scene.py``) with the narrow merge gate on,
so intake places the ``.md``-only request in the docs lane; observed through
request futures and the events db.
"""
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from _batch_state_scene import chain_items, deep_scene, running, task_request
from _merge_lane_fakes import (
    RestartScene,
    TreeKeyedRemote,
    TreeKeyedVerifier,
    branch_merge_request,
    no_tree,
    passes,
)
from _scan_scene import event_rows, submit_together

from orchestrator.event_store import EventType
from orchestrator.merge_lane import MergeRequest
from orchestrator.narrow_gate_config import NarrowMergeGateConfig
from orchestrator.verify import VerifyResult

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_REMOTE = 'batch-remote'


def _docs_scene(tmp_path: Path, **overrides: object) -> RestartScene:
    """A deep-chain scene with the narrow merge gate on, so a ``*.md``-only request is placed in the docs lane."""
    return deep_scene(
        tmp_path, narrow_merge_gate=NarrowMergeGateConfig(enabled=True, docs_paths=['*.md']), **overrides,
    )


def _green(_files: frozenset[str]) -> VerifyResult:
    return passes().result


def _remote(scene: RestartScene) -> TreeKeyedRemote:
    """One remote host that holds no verify and passes every tree."""
    return TreeKeyedRemote(
        _REMOTE, scene.config.project_root, verdict=_green, hold=no_tree,
        release=asyncio.Event(), entered=asyncio.Event(),
    )


async def _docs_request(scene: RestartScene, name: str) -> MergeRequest:
    """Task *name*'s docs-only request: a branch adding ``<name>.md``."""
    return await branch_merge_request(scene.git_ops, scene.config, name, filename=f'{name}.md')


def _rows(scene: RestartScene, event_type: EventType, task_id: str) -> list[dict[str, object]]:
    return [
        row['data'] for row in scene.events('reader').fetch_events_after([event_type], 0, 100_000)
        if row['task_id'] == task_id
    ]


class TestADocsFrontVerifiesItsChainWithTheFullGate:
    """A docs request picked with code waiting heads a chain of both, verified on the remote by the full gate."""

    async def test_the_chain_lands_both_with_no_narrow_gate_decision(self, tmp_path: Path) -> None:
        scene = _docs_scene(tmp_path)
        req_d = await _docs_request(scene, 'D')
        req_c = await task_request(scene, 'C')
        async with running(scene, TreeKeyedVerifier(_green), remote_runners=[_remote(scene)]) as run:
            events = scene.events('submitter')
            await submit_together(run, events, req_d, req_c)
            assert req_d.lane == 'docs'
            outcomes = {name: await run.run.outcome(req) for name, req in (('D', req_d), ('C', req_c))}

        assert {name: out.status for name, out in outcomes.items()} == {'D': 'done', 'C': 'done'}
        assert [row['docs_route'] for row in _rows(scene, EventType.merge_dequeued, 'D')] == ['pipeline']
        assert chain_items(scene, 'D') == [2]
        assert [row['runner'] for row in event_rows(scene, EventType.merge_verify, 'D')] == [_REMOTE]
        assert _rows(scene, EventType.merge_gate_resolution, 'D') == []
        [c_final] = _rows(scene, EventType.merge_finalized, 'C')
        assert c_final['landed_via_chain'] == 1
        [d_final] = _rows(scene, EventType.merge_finalized, 'D')
        assert d_final['lane'] == 'docs'
