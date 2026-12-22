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
import subprocess
from pathlib import Path
from typing import Any

import pytest
from _batch_state_scene import (
    batch_rows,
    chain_items,
    deep_scene,
    red_with,
    running,
    task_request,
    tree_tips,
)
from _merge_lane_fakes import (
    RestartScene,
    TreeKeyedRemote,
    TreeKeyedVerifier,
    branch_merge_request,
    no_tree,
    passes,
    pinned_batch_size,
)
from _scan_scene import T, event_rows, red_on, scan_runner, scanning, submit_together

from orchestrator.event_store import EventType
from orchestrator.merge_lane import MergeRequest
from orchestrator.narrow_gate_config import NarrowMergeGateConfig
from orchestrator.verify import VerifyResult

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_REMOTE = 'batch-remote'


def _docs_scene(tmp_path: Path, **overrides: Any) -> RestartScene:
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


def _last_three_on_main(scene: RestartScene) -> list[str]:
    """The tmp repo's last three first-parent commits on main, oldest first."""
    out = subprocess.run(
        ['git', 'rev-parse', 'main~2', 'main~1', 'main'],
        cwd=scene.config.project_root, capture_output=True, text=True, check=True,
    )
    return out.stdout.split()


async def _high_docs_code(scene: RestartScene, high: str, code: str) -> tuple[MergeRequest, MergeRequest, MergeRequest]:
    """A high-lane code request *high*, docs-only ``D`` and normal-lane code *code*, in that pool order."""
    return await task_request(scene, high, lane='high'), await _docs_request(scene, 'D'), await task_request(scene, code)


class TestADocsLinkLandsWithTheChain:
    """A waiting docs request is a link of a code head's chain, landed in chain order with the chain's full gate."""

    async def test_the_head_verifies_the_three_and_they_land_in_order(self, tmp_path: Path) -> None:
        scene = _docs_scene(tmp_path)
        req_a, req_d, req_c = await _high_docs_code(scene, 'A', 'C')
        async with running(scene, TreeKeyedVerifier(_green), remote_runners=[_remote(scene)]) as run:
            await submit_together(run, scene.events('submitter'), req_a, req_d, req_c)
            assert (req_a.lane, req_d.lane, req_c.lane) == ('high', 'docs', 'normal')
            outcomes = {name: await run.run.outcome(req) for name, req in (('A', req_a), ('D', req_d), ('C', req_c))}

        assert {name: out.status for name, out in outcomes.items()} == dict.fromkeys('ADC', 'done')
        assert chain_items(scene, 'A') == [3]
        assert (chain_items(scene, 'D'), chain_items(scene, 'C')) == ([], [])
        [d_final] = _rows(scene, EventType.merge_finalized, 'D')
        assert (d_final['lane'], d_final['landed_via_chain']) == ('docs', 1)
        assert _last_three_on_main(scene) == [outcomes[name].merge_sha for name in 'ADC']
        assert all(
            row['decided_by'] != 'docs_lane'
            for name in 'ADC' for row in _rows(scene, EventType.merge_gate_resolution, name)
        )


class TestARedBatchWithADocsMemberConvictsTheCodeCulprit:
    """A red batch holding a docs member is scanned like any batch: the code culprit is blocked, the docs member cleared."""

    async def test_the_culprit_is_blocked_and_the_docs_member_lands_cleared(self, tmp_path: Path) -> None:
        scene = _docs_scene(tmp_path)
        req_s, req_d, req_b2 = await _high_docs_code(scene, 'S', 'B2')
        async with scanning(scene, TreeKeyedVerifier(red_on(T, 'B2')), scan_runner(scene, 'B2')) as run:
            await submit_together(run, scene.events('submitter'), req_s, req_d, req_b2)
            assert req_d.lane == 'docs'
            outcomes = {name: await run.run.outcome(req) for name, req in (('S', req_s), ('D', req_d), ('B2', req_b2))}

        assert {name: out.status for name, out in outcomes.items()} == {'S': 'done', 'D': 'done', 'B2': 'blocked'}
        assert req_d.request_id in tree_tips(scene, 'S')
        landed = {row['request_id']: row['kind'] for row in batch_rows(scene, 'landed')}
        assert landed[req_d.request_id] == 'cleared'
        assert _rows(scene, EventType.merge_docs_lane_returned, 'D') == []


class TestARedBatchWithScanningOffReleasesTheDocsMember:
    """With no scan, a red batch's docs member falls back like any member: it verifies alone and lands."""

    async def test_the_docs_member_verifies_alone_and_lands(self, tmp_path: Path) -> None:
        scene = _docs_scene(tmp_path, merge_evidence=pinned_batch_size(4))
        req_s, req_d, req_b2 = await _high_docs_code(scene, 'S', 'B2')
        async with running(scene, TreeKeyedVerifier(red_with('B2'))) as run:
            await submit_together(run, scene.events('submitter'), req_s, req_d, req_b2)
            assert req_d.lane == 'docs'
            outcomes = {name: await run.run.outcome(req) for name, req in (('S', req_s), ('D', req_d), ('B2', req_b2))}

        assert (outcomes['D'].status, outcomes['B2'].status) == ('done', 'blocked'), outcomes
        assert req_d.request_id in tree_tips(scene, 'S')
        assert chain_items(scene, 'D') == [1]


class TestAWaitingDocsRequestIsAChainCandidate:
    """A docs request waiting in its lane buffer is in the chain snapshot the batch rule plans from."""

    async def test_it_is_in_the_chain_snapshot(self, tmp_path: Path) -> None:
        scene = _docs_scene(tmp_path)
        req_d = await _docs_request(scene, 'D')
        req_c = await task_request(scene, 'C')
        async with running(scene, TreeKeyedVerifier(_green)) as run:
            run.lane.halt_admission('buffer both requests')
            await submit_together(run, scene.events('submitter'), req_d, req_c)
            assert req_d.lane == 'docs'
            await run.run.until(
                lambda: {req_d.request_id, req_c.request_id} <= set(run.lane.unfrozen_suffix()),
                label='D and C buffered', unresolved=(req_d, req_c),
            )

            chained = [req.request_id for req in run.lane.chain_snapshot()]
            run.lane.resume_admission()
            outcomes = [await run.run.outcome(req) for req in (req_d, req_c)]

        assert req_d.request_id in chained
        assert [out.status for out in outcomes] == ['done', 'done']
