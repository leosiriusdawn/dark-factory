"""What the §5.3 verify-base detector escalates, at the worker's dispatch seam (tasks 5302, 9482).

Every scene drives ``worker.verify_dispatch.dispatch`` over real commits, so
the dispatch's own ancestry check decides whether a base is landed.  The
detector's policy and alarm on their own are
test_merge_lane_verify_base_detector.py; the frozen prefix and the guard's
wiring are test_merge_queue_frozen_prefix.py.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import logging
from pathlib import Path
from typing import Any

import pytest
from _failing_escalations import FailingEscalations
from _frozen_prefix_scene import (
    _dispatch,
    _make_fake_item,
    _no_permit_lane,
    _seed_finalizing_head,
    _seed_frozen,
)
from _frozen_prefix_scene import config as config
from _frozen_prefix_scene import git_config as git_config
from _frozen_prefix_scene import git_ops as git_ops
from _frozen_prefix_scene import git_repo as git_repo
from _merge_deep_scene import _external_main_bump
from _merge_lane_fakes import (
    FakeRemoteRunner,
    RecordingEscalations,
    VerifyTask,
    VerifyTasks,
    inflight_entry,
)
from _merge_lane_fakes import verifies as verifies
from _unlanded_commit import unlanded_commit

from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps, MergeResult
from orchestrator.merge_lane.pipeline_items import (
    InflightVerifyResult,
    VerifyBaseDivergenceKind,
)
from orchestrator.merge_lane.worker import (
    InflightEntry,
    ItemLifecycleState,
    MergeOutcome,
    RealMergeItem,
    SpeculativeItem,
    SpeculativeMergeWorker,
)

pytestmark = pytest.mark.medium

_DIVERGENCE_CATEGORY = 'merge_verify_base_divergence'


async def _dispatch_on_main(
    worker: SpeculativeMergeWorker,
    git_ops: GitOps,
    item: SpeculativeItem,
    main_sha: str,
    calls: list[dict[str, Any]] | None = None,
) -> InflightEntry:
    """Dispatch *item* for real-verify while main reads *main_sha*, then admit
    the entry to the in-flight region as the verifier loop does.

    The verify itself is a no-op (:func:`_dispatch`).
    """
    async def _return_main(*_args, **_kwargs) -> str:
        return main_sha

    entry = await _dispatch(worker, git_ops, item, _return_main, calls)
    assert isinstance(entry, InflightEntry) and entry.verify_task is not None, 'dispatch was refused'
    _seed_frozen(worker, entry)
    return entry


async def _settle(*entries: InflightEntry) -> None:
    """Await each entry's no-op verify task so the loop closes clean."""
    for entry in entries:
        if entry.verify_task is not None:
            entry.verify_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await entry.verify_task


def _red_verify() -> InflightVerifyResult:
    return InflightVerifyResult(outcome=MergeOutcome(status='blocked'), merge_wt=None)


@dataclasses.dataclass
class _DetectorScene:
    """A no-permit lane over the fixture's real repo.  Its frontier is *head*
    H, built on main M0 with the unlanded merge commit C_H, in whatever verify
    or gate state the scene seeded it, and, when stacked, G on H (merge commit
    C_G, speculative, verify pending)."""

    worker: SpeculativeMergeWorker
    escalations: RecordingEscalations
    head: RealMergeItem
    m0: str
    c_h: str
    c_g: str | None
    main: str
    calls: list[dict[str, Any]] = dataclasses.field(default_factory=list)

    async def facts(self, entry: InflightEntry) -> dict[str, Any]:
        """The merge_verify dispatch fields handed to *entry*'s verify, the
        only one launched; its task runs first, so the call is recorded."""
        assert entry.verify_task is not None
        await asyncio.wait({entry.verify_task})
        [call] = self.calls
        return call['dispatch_facts'].event_fields()

    def filed(self) -> list[Any]:
        return [e for e in self.escalations.filed if e.category == _DIVERGENCE_CATEGORY]


@pytest.mark.asyncio
class TestVerifyBaseDetectorKey:
    """A divergent dispatch is published and escalated, never refused (task 5302).

    The record computed at dispatch is the one ``snapshot()`` reports under
    ``verify_base_divergences``, and its first hit files one L1.  Since task
    9482 only an UNLANDED base off both tips is a hit: a base on main, tip or
    older, is recorded on the merge_verify row and never escalated.  The lane
    has no speculation slot, so a divergent item is not restacked before the
    detector sees it, and a speculative item reads no main of its own in
    Mechanism 2.
    """

    async def _lane(
        self, git_ops: GitOps, config: OrchestratorConfig, git_repo: Path,
        verifies: VerifyTasks, escalations: RecordingEscalations | None = None, *,
        head_verify: VerifyTask | None = None, head_parked_in: ItemLifecycleState | None = None,
        stacked: bool = False, advance: bool = False, **lane_kwargs: Any,
    ) -> _DetectorScene:
        """H's verify is *head_verify*, pending when None; *head_parked_in*
        makes H the finalize head in that state.  *advance* moves main one
        commit past M0 once the frontier is seeded."""
        escalations = RecordingEscalations() if escalations is None else escalations
        worker = _no_permit_lane(git_ops, escalations, **lane_kwargs)
        m0 = await git_ops.get_main_sha()
        c_h = await unlanded_commit(git_repo, m0, 'C_H')
        _, head = _make_fake_item('t-h', base_sha=m0, merge_commit=c_h,
                                  config=config, git_repo=git_repo)
        assert isinstance(head, RealMergeItem)
        entry_h = inflight_entry(head, verify_task=head_verify or verifies.pending())
        if head_parked_in is None:
            _seed_frozen(worker, entry_h)
        else:
            _seed_finalizing_head(worker, entry_h, then=head_parked_in)
        c_g = None
        if stacked:
            c_g = await unlanded_commit(git_repo, c_h, 'C_G')
            _, item_g = _make_fake_item('t-g', base_sha=c_h, merge_commit=c_g,
                                        config=config, git_repo=git_repo)
            item_g = dataclasses.replace(item_g, speculative=True)
            _seed_frozen(worker, inflight_entry(item_g, verify_task=verifies.pending()))
        main = await _external_main_bump(git_repo) if advance else m0
        return _DetectorScene(worker, escalations, head, m0, c_h, c_g, main)

    def _candidate(
        self, task_id: str, base_sha: str, config: OrchestratorConfig, git_repo: Path,
        *, speculative: bool = True,
    ) -> SpeculativeItem:
        _, item = _make_fake_item(task_id, base_sha=base_sha, merge_commit=f'sha-{task_id}',
                                  config=config, git_repo=git_repo)
        return dataclasses.replace(item, speculative=speculative, merge_wt=git_repo)

    async def _dispatch(self, scene: _DetectorScene, git_ops: GitOps, item: SpeculativeItem) -> InflightEntry:
        return await _dispatch_on_main(scene.worker, git_ops, item, scene.main, scene.calls)

    async def test_divergent_dispatch_is_published_and_escalated(
        self, git_ops: GitOps, config: OrchestratorConfig, git_repo: Path, verifies: VerifyTasks,
    ) -> None:
        scene = await self._lane(git_ops, config, git_repo, verifies)
        unlanded = await unlanded_commit(git_repo, scene.m0, 'U')
        item_e = self._candidate('t-e', unlanded, config, git_repo)

        entry = await self._dispatch(scene, git_ops, item_e)

        published = scene.worker.snapshot()['verify_base_divergences']
        assert [d['request_id'] for d in published] == [item_e.request.request_id]
        assert published[0]['expected_tip'] == scene.c_h
        assert published[0]['base_landed'] is False
        filed = scene.filed()
        assert len(filed) == 1 and filed[0].level == 1
        assert (await scene.facts(entry))['base_relation'] == 'unlanded'
        await _settle(entry)

    async def test_a_failed_filing_neither_blocks_dispatch_nor_goes_silent(
        self,
        git_ops: GitOps,
        config: OrchestratorConfig,
        git_repo: Path,
        caplog: pytest.LogCaptureFixture, verifies: VerifyTasks,
    ) -> None:
        scene = await self._lane(git_ops, config, git_repo, verifies, FailingEscalations())
        item_e = self._candidate('t-e', await unlanded_commit(git_repo, scene.m0, 'U'), config, git_repo)

        with caplog.at_level(logging.WARNING, logger='orchestrator.merge_lane'):
            entry = await self._dispatch(scene, git_ops, item_e)

        published = scene.worker.snapshot()['verify_base_divergences']
        assert [d['request_id'] for d in published] == [item_e.request.request_id]
        failed = [r for r in caplog.records if 'failed to file' in r.getMessage()]
        assert len(failed) == 1 and failed[0].levelno == logging.WARNING, failed
        assert failed[0].exc_info is not None, 'the filing failure lost its traceback'
        await _settle(entry)

    async def test_divergent_successor_reads_as_a_chain_link_break_not_a_verify_base_string(
        self, git_ops: GitOps, config: OrchestratorConfig, git_repo: Path, verifies: VerifyTasks,
    ) -> None:
        scene = await self._lane(git_ops, config, git_repo, verifies)
        unlanded = await unlanded_commit(git_repo, scene.m0, 'U')
        item_e = self._candidate('t-e', unlanded, config, git_repo)

        entry = await self._dispatch(scene, git_ops, item_e)

        assert scene.worker.snapshot()['two_layer_invariants'] == [
            f'frozen-prefix base-chain broken at {item_e.request.request_id}: '
            f"expected base '{scene.c_h}' but item has '{unlanded}'"
        ]
        await _settle(entry)

    async def test_a_hit_under_an_open_l1_files_nothing_but_is_recorded(
        self, git_ops: GitOps, config: OrchestratorConfig, git_repo: Path, tmp_path: Path,
        verifies: VerifyTasks,
    ) -> None:
        """(e) A second verify host lets both hits go through dispatch: the
        first files the L1, the second finds it open, and each leaves its own
        event row."""
        events = EventStore(tmp_path / 'events.db', run_id='run-test')
        scene = await self._lane(
            git_ops, config, git_repo, verifies, stacked=True, advance=True,
            event_store=events, remote_runners=[FakeRemoteRunner()],
        )
        first = self._candidate('t-e', scene.c_h, config, git_repo)
        second = self._candidate('t-f', await unlanded_commit(git_repo, scene.m0, 'U'), config, git_repo)

        first_entry = await self._dispatch(scene, git_ops, first)
        scene.escalations.open_it()
        second_entry = await self._dispatch(scene, git_ops, second)

        assert len(scene.filed()) == 1
        rows = [
            row['data'] for row in events.fetch_events_by_type(EventType.merge_verify_base_divergence)
        ]
        assert [(row['request_id'], row['l1']) for row in rows] == [
            (first.request.request_id, 'filed'),
            (second.request.request_id, 'covered_by_open_l1'),
        ]
        await _settle(first_entry, second_entry)

    async def test_dispatch_on_the_tip_records_nothing(
        self, git_ops: GitOps, config: OrchestratorConfig, git_repo: Path, verifies: VerifyTasks,
    ) -> None:
        scene = await self._lane(git_ops, config, git_repo, verifies)
        item_e = self._candidate('t-e', scene.c_h, config, git_repo)

        entry = await self._dispatch(scene, git_ops, item_e)

        assert scene.worker.snapshot()['verify_base_divergences'] == []
        assert scene.escalations.filed == []
        await _settle(entry)

    async def test_a_follower_on_main_behind_a_head_parked_in_its_gate_is_silent(
        self, git_ops: GitOps, config: OrchestratorConfig, git_repo: Path, verifies: VerifyTasks,
    ) -> None:
        """(a) The dark-factory -94/-96 shape: H sits in its gate while main
        moves on, and a fresh follower is built on the new main."""
        scene = await self._lane(
            git_ops, config, git_repo, verifies,
            head_parked_in=ItemLifecycleState.GATE_REVERIFY, advance=True,
        )
        assert scene.worker.frozen_prefix_tip(scene.main) == scene.c_h

        entry = await self._dispatch(
            scene, git_ops, self._candidate('t-f', scene.main, config, git_repo, speculative=False),
        )

        assert scene.filed() == []
        assert scene.worker.snapshot()['verify_base_divergences'] == []
        assert (await scene.facts(entry))['base_relation'] == 'main'
        await _settle(entry)

    async def test_a_fresh_build_on_main_behind_a_red_frozen_entry_is_silent(
        self, git_ops: GitOps, config: OrchestratorConfig, git_repo: Path, verifies: VerifyTasks,
    ) -> None:
        """(a2) The reify -29/-30 shape: the frozen entry's verify already
        returned red, so there is no live tip, and the follower is built on
        main's tip."""
        scene = await self._lane(
            git_ops, config, git_repo, verifies, head_verify=await verifies.finished(_red_verify()),
        )
        assert scene.worker.frozen_prefix_tip(scene.main) == scene.c_h

        entry = await self._dispatch(
            scene, git_ops, self._candidate('t-f', scene.main, config, git_repo, speculative=False),
        )

        assert scene.filed() == []
        assert scene.worker.snapshot()['verify_base_divergences'] == []
        await _settle(entry)

    async def test_a_rebuild_of_the_frozen_request_itself_on_main_is_silent(
        self, git_ops: GitOps, config: OrchestratorConfig, git_repo: Path, verifies: VerifyTasks,
    ) -> None:
        """(a3) The reify -31/-32 shape: a new item for H's OWN request is
        built on main while H is still in the frozen prefix, so the expected
        tip is that request's own merge commit."""
        scene = await self._lane(git_ops, config, git_repo, verifies)
        rebuilt = dataclasses.replace(
            scene.head, merge_result=MergeResult(success=True, merge_commit='sha-h-rebuilt'),
            merge_wt=git_repo, speculative=False,
        )

        entry = await self._dispatch(scene, git_ops, rebuilt)

        assert entry.verify_base_divergence is None
        assert scene.filed() == []
        await _settle(entry)

    async def test_an_item_built_on_an_older_main_for_want_of_a_permit_is_silent(
        self, git_ops: GitOps, config: OrchestratorConfig, git_repo: Path, verifies: VerifyTasks,
    ) -> None:
        """(b) The frontier is H and G on H, main moved on, and a fresh item
        built on the old main verifies as built for want of a permit: a
        throughput fact on its merge_verify row, never an alarm."""
        scene = await self._lane(git_ops, config, git_repo, verifies, stacked=True, advance=True)

        entry = await self._dispatch(
            scene, git_ops, self._candidate('t-f', scene.m0, config, git_repo, speculative=False),
        )

        assert scene.filed() == []
        assert scene.worker.snapshot()['verify_base_divergences'] == []
        facts = await scene.facts(entry)
        assert (facts['base_relation'], facts['anchor_reason']) == ('older_main', 'no_permit')
        await _settle(entry)

    @pytest.mark.parametrize('shape', ['below-the-live-tip', 'on-no-frontier-entry'])
    async def test_an_unlanded_base_off_both_tips_is_escalated(
        self, git_ops: GitOps, config: OrchestratorConfig, git_repo: Path, verifies: VerifyTasks,
        shape: str,
    ) -> None:
        """(c) The safety class: a speculative item built on an unlanded
        commit that is not the live tip (C_H under C_G, the -6 shape), or on
        a real unlanded commit no frontier entry owns."""
        scene = await self._lane(git_ops, config, git_repo, verifies, stacked=True, advance=True)
        base, relation = (
            (scene.c_h, 'stacked') if shape == 'below-the-live-tip'
            else (await unlanded_commit(git_repo, scene.m0, 'U'), 'unlanded')
        )

        entry = await self._dispatch(scene, git_ops, self._candidate('t-f', base, config, git_repo))

        assert len(scene.filed()) == 1
        record = entry.verify_base_divergence
        assert record is not None
        assert record.kind is VerifyBaseDivergenceKind.OFF_FROZEN_TIP
        assert record.base_landed is False
        assert record.expected_tip == scene.c_g
        assert (await scene.facts(entry))['base_relation'] == relation
        await _settle(entry)

    async def test_an_item_on_the_live_tip_records_nothing(
        self, git_ops: GitOps, config: OrchestratorConfig, git_repo: Path, verifies: VerifyTasks,
    ) -> None:
        """(d) A speculative item built on C_G, the live tip."""
        scene = await self._lane(git_ops, config, git_repo, verifies, stacked=True, advance=True)
        assert scene.c_g is not None

        entry = await self._dispatch(scene, git_ops, self._candidate('t-f', scene.c_g, config, git_repo))

        assert scene.filed() == []
        assert scene.worker.snapshot()['verify_base_divergences'] == []
        await _settle(entry)
