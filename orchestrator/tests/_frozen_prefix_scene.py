"""A lane whose in-flight region a test seeds directly, for the PRD §5.3 frozen-prefix suites.

Shared by test_merge_queue_frozen_prefix.py (the accessors and the guard) and
test_merge_queue_verify_base_escalation.py (the verify-base detector over real
commits).  A test imports the fixtures it uses by name.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, Literal

import pytest
from _git_fixtures import seed_repo
from _merge_lane_fakes import FakeClock, FakeVerifier, lane_scene_config, make_lane
from shared.branch_names import QueuedBranch

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps, MergeResult
from orchestrator.merge_lane.pipeline_items import ParkedDispatch, VerifyBaseDivergence
from orchestrator.merge_lane.worker import (
    DecidedItem,
    InflightEntry,
    ItemLifecycleState,
    MergeOutcome,
    MergeRequest,
    RealMergeItem,
    SpeculativeItem,
    SpeculativeMergeWorker,
)

# ── Fixtures (mirrored from test_merge_queue_conflict_graph.py) ───────────────


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


@pytest.fixture
def git_config() -> GitConfig:
    return GitConfig(
        main_branch='main',
        branch_prefix='task/',
        remote='origin',
        worktree_dir='.worktrees',
        push_after_advance=False,
    )


@pytest.fixture
def git_ops(git_config: GitConfig, git_repo: Path) -> GitOps:
    return GitOps(git_config, git_repo)


@pytest.fixture
def config(git_repo: Path, git_config: GitConfig) -> OrchestratorConfig:
    return lane_scene_config(git_repo, git_config)


# ── Module-level helpers ──────────────────────────────────────────────────────


def _make_req(
    task_id: str,
    branch: str,
    config: OrchestratorConfig,
    git_repo: Path,
    lane: Literal['normal', 'high'] = 'normal',
) -> MergeRequest:
    """Build a minimal MergeRequest with a fresh event-loop future.

    Must be called from within an async context (asyncio.get_running_loop()).
    """
    return MergeRequest(
        task_id=task_id,
        branch=QueuedBranch.parse(branch, config.git.branch_prefix),
        worktree=git_repo,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=config,
        result=asyncio.get_running_loop().create_future(),
        lane=lane,
    )


def _make_worker(git_ops: GitOps) -> SpeculativeMergeWorker:
    """Build a lane on the fakes for unit tests (no harness wiring).

    The verifier and clock are injected rather than left to the production
    adapters, so no row here shells out or reads the wall clock -- which is
    also what keeps a snapshot's derived ``age_secs`` stable across the
    before/after comparisons in the suites.
    """
    return make_lane(git_ops, verifier=FakeVerifier(), clock=FakeClock())


def _no_permit_lane(
    git_ops: GitOps, escalation_queue: Any = None, **lane_kwargs: Any,
) -> SpeculativeMergeWorker:
    """:func:`_make_worker` with no speculation slot.

    A divergent item dispatched beside an in-flight verify then launches as
    built, which is where the detector still sees it: with a free slot, task
    11002's dispatch rule first restacks it onto the live tip.
    *lane_kwargs* are ``make_lane``'s.
    """
    return make_lane(
        git_ops, verifier=FakeVerifier(), clock=FakeClock(),
        escalation_queue=escalation_queue, speculation_depth=0, **lane_kwargs,
    )


def _make_fake_item(
    task_id: str,
    *,
    base_sha: str = 'aaaa0000',
    merge_commit: str | None = 'bbbb1111',
    config: OrchestratorConfig,
    git_repo: Path,
) -> tuple[MergeRequest, SpeculativeItem]:
    """Build a (MergeRequest, SpeculativeItem) pair from fake SHAs.

    Does NOT create real git branches — suitable for pure-unit tests that
    only exercise the accessor methods (frozen_prefix, frozen_prefix_tip,
    check_frozen_prefix_invariant) without needing actual git operations.
    Must be called from an async context (for MergeRequest.result future).
    """
    req = _make_req(task_id, f'task/{task_id}', config, git_repo)
    item: SpeculativeItem
    if merge_commit is not None:
        item = RealMergeItem(
            request=req,
            merge_result=MergeResult(success=True, merge_commit=merge_commit),
            merge_wt=Path('/fake/merge-wt'),
            base_sha=base_sha,
            speculative=False,
        )
    else:
        item = DecidedItem(
            request=req,
            immediate_outcome=MergeOutcome('conflict'),
            base_sha=base_sha,
            speculative=False,
        )
    return req, item


# ── The lane-state seam, and the public observations that replace it ─────────
#
# §5.3's accessors are pure functions of the lane's in-flight region and its
# lane buffers, and the rows below need regions the live pipeline cannot
# produce: a broken base chain, one rid in BOTH regions, a passthrough entry
# carrying no merge commit, a finalize head parked mid-phase.  The lane
# exposes no public seam for admitting such a region, so the helpers below
# are the ONLY places in either suite that name a lane internal -- one per
# internal, so both suites move the day a seam lands (task 5032 filed an
# escalate_info naming them, for PRD task δ).  Everything a row OBSERVES goes
# through the public accessors and snapshot() instead.


def _seed_frozen(worker: SpeculativeMergeWorker, *entries: InflightEntry) -> None:
    """Admit *entries* to the lane's in-flight region, oldest first."""
    worker._inflight.extend(entries)


def _seed_suffix(
    worker: SpeculativeMergeWorker,
    *reqs: MergeRequest,
    lane: Literal['normal', 'high'] = 'normal',
    replace: bool = False,
) -> None:
    """Admit *reqs* to *lane*'s buffer; *replace* reorders the lane wholesale."""
    intake = worker._intake
    kept = () if replace else intake.buffered(lane)
    intake.replace_lane(lane, (*kept, *reqs))


def _seed_finalizing_head(
    worker: SpeculativeMergeWorker,
    entry: InflightEntry,
    *,
    phase: ItemLifecycleState = ItemLifecycleState.VERIFYING,
    then: ItemLifecycleState | None = None,
) -> None:
    """Park *entry* as the finalize head at *phase*, then move it to *then*.

    The head is derived from the lifecycle registry, so registering the entry
    is what puts it at the submission-order head of the frozen prefix.
    """
    worker._register_item(entry, initial=phase)
    if then is not None:
        worker._note_transition(entry.item.request.request_id, phase, then)


def _guard_warn(
    worker: SpeculativeMergeWorker, item: SpeculativeItem, main_sha: str, *,
    base_landed: bool | None,
) -> VerifyBaseDivergence | None:
    """Call the §5.3 dispatch-time verify-base detector directly.

    *base_landed* is the dispatch's own landedness (task 9482).  A row that
    pins the tip comparison, the vacated-head liveness rule or the
    fell-to-main carve-out passes False, so the landed exemption cannot be
    what silences it.
    """
    return worker._verify_base_divergence_at_dispatch(item, main_sha, base_landed)


async def _dispatch(
    worker: SpeculativeMergeWorker,
    git_ops: GitOps,
    item: SpeculativeItem,
    get_main_sha: Callable[..., Awaitable[str]],
    calls: list[dict[str, Any]] | None = None,
) -> InflightEntry | ParkedDispatch:
    """Drive *item* through the lane's dispatch step while git's main read is
    *get_main_sha*.  The verify the dispatch launches is a no-op, so a row
    observes only what dispatch itself decided; *calls*, when given, collects
    the keyword arguments each launched verify was handed (its
    ``dispatch_facts`` are what the merge_verify row carries)."""
    import unittest.mock as mock

    async def _noop_verify(_item, _lease, **kwargs):
        if calls is not None:
            calls.append(kwargs)
        return None

    with (
        mock.patch.object(git_ops, 'get_main_sha', side_effect=get_main_sha),
        mock.patch.object(worker.verify_dispatch, 'run_inflight_verify', _noop_verify),
    ):
        return await worker.verify_dispatch.dispatch(item)
