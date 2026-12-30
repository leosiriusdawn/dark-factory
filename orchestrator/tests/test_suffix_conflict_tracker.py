"""Tests for SuffixConflictTracker (MQ-refactor task δ=1988): conflict-graph +
bounce-state extraction from SpeculativeMergeWorker into orchestrator.suffix_graph.

Covers:
  step-1 RED  — module surface (SuffixConflictGraph / EMPTY_SUFFIX_CONFLICT_GRAPH /
                SuffixConflictTracker importable from orchestrator.suffix_graph),
                merge_queue shim re-export identity, module logger name, and
                SuffixConflictTracker construction WITHOUT a worker.
  step-3 RED  — SuffixConflictTracker.recompute() without a worker.
  step-5 RED  — SuffixConflictTracker.bounce_conflicting_suffix_items() without
                a worker.
  step-7 RED  — SpeculativeMergeWorker's PUBLIC suffix-conflict surface:
                recompute_suffix_conflict_graph() drives the tracker over the
                worker's live state and snapshot()['suffix_conflict_graph']
                publishes the result.
"""

from __future__ import annotations

import asyncio
import collections
import os
import shlex
import shutil
from pathlib import Path
from types import MappingProxyType
from typing import Literal
from unittest.mock import AsyncMock

import pytest
from _git import run as _run
from _git_fixtures import RepoSeed, seed_repo
from _merge_lane_fakes import lane_scene_config
from shared.branch_names import QueuedBranch

import orchestrator.suffix_graph as suffix_graph
from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.intake import MERGE_LANES
from orchestrator.merge_lane.outcome_facts import ConflictEvidence, MergeBlockCategory
from orchestrator.merge_lane.types import MergeBounceRegistry
from orchestrator.merge_lane.worker import (
    NEEDS_REBASE_REASON_PREFIX,
    GroupMergeRequest,
    MergeOutcome,
    MergeRequest,
    SpeculativeMergeWorker,
)
from orchestrator.merge_pool_config import MergePoolConfig
from orchestrator.suffix_graph import (
    EMPTY_SUFFIX_CONFLICT_GRAPH,
    SuffixConflictGraph,
    SuffixConflictTracker,
    SuffixSignature,
)

pytestmark = pytest.mark.medium

# ── fixtures (mirrors test_merge_queue_conflict_graph.py) ──────────────────────


_REPO_SEED = RepoSeed(
    files=(
        ('README.md', '# Test\n'),
        ('shared.txt', 'line1\nline2\nline3\n'),
        ('disjoint.txt', 'aaa\nbbb\nccc\n'),
    ),
    message='Initial commit',
)


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo', _REPO_SEED)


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


def _make_req(
    task_id: str,
    branch: str,
    config: OrchestratorConfig,
    git_repo: Path,
) -> MergeRequest:
    """Build a minimal MergeRequest with a fresh event-loop future."""
    return MergeRequest(
        task_id=task_id,
        branch=QueuedBranch.parse(branch, config.git.branch_prefix),
        worktree=git_repo,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=config,
        result=asyncio.get_running_loop().create_future(),
        lane='normal',
    )



def _lane_buffers(normal=()):
    """One deque per lane, as MergeIntake holds them, with *normal* queued."""
    buffers = {lane: collections.deque() for lane in MERGE_LANES}
    buffers['normal'].extend(normal)
    return buffers

def _make_tracker(
    git_ops: GitOps,
    *,
    lane_buffers=None,
    frozen_requests=None,
    frozen_prefix_tip=None,
    retire_item=None,
    is_hidden=None,
    waiting=None,
    settings=None,
) -> SuffixConflictTracker:
    """Build a bare SuffixConflictTracker with trivial default callables.

    No SpeculativeMergeWorker involved — exercises the tracker's own
    unit-testability contract (task δ=1988 design, amended per reviewer
    robustness_stale_reference/consistency: git_ops, like lane_buffers and
    the frozen-prefix accessors, is injected as a re-reading callable —
    ``lambda: git_ops`` — rather than a direct GitOps reference, so the
    tracker never needs a worker reference and always observes the
    caller's live GitOps object).

    *waiting* defaults to every buffer in ``MERGE_LANES`` order (the arrival
    pool order) and *settings* to a fresh ``MergePoolConfig()``.
    """
    if lane_buffers is None:
        lane_buffers = _lane_buffers
    if waiting is None:
        def _default_waiting(buffers=lane_buffers):
            return [req for lane in MERGE_LANES for req in buffers()[lane]]
        waiting = _default_waiting
    if frozen_requests is None:
        def _default_frozen_requests():
            return ()
        frozen_requests = _default_frozen_requests
    if frozen_prefix_tip is None:
        def _default_frozen_prefix_tip(main_sha):
            return main_sha
        frozen_prefix_tip = _default_frozen_prefix_tip
    if retire_item is None:
        def _default_retire_item(rid):
            return None
        retire_item = _default_retire_item
    if is_hidden is None:
        def _default_is_hidden(rid):
            return False
        is_hidden = _default_is_hidden
    return SuffixConflictTracker(
        git_ops=lambda: git_ops,
        lane_buffers=lane_buffers,
        frozen_requests=frozen_requests,
        frozen_prefix_tip=frozen_prefix_tip,
        retire_item=retire_item,
        is_hidden=is_hidden,
        waiting=waiting,
        settings=MergePoolConfig() if settings is None else settings,
    )


async def _create_branch_editing(
    repo: Path,
    branch_name: str,
    filename: str,
    content: str,
    base_branch: str = 'main',
) -> str:
    """Create a branch that edits filename with content; return the branch SHA."""
    await _run(['git', 'checkout', '-b', branch_name], cwd=repo)
    (repo / filename).write_text(content)
    await _run(['git', 'add', filename], cwd=repo)
    await _run(['git', 'commit', '-m', f'Edit {filename} in {branch_name}'], cwd=repo)
    _, sha, _ = await _run(['git', 'rev-parse', 'HEAD'], cwd=repo)
    await _run(['git', 'checkout', base_branch], cwd=repo)
    return sha.strip()


# ── task 9935: the tracker reads the pool order and merge_pool ────────────────


class _GitCalls:
    """Counts the tracker's per-branch git probes by wrapping GitOps' public methods."""

    _PROBES = ('get_changed_files', 'get_branch_changed_files', 'merge_tree_conflicts')

    def __init__(self, git_ops: GitOps) -> None:
        self.count = 0
        for name in self._PROBES:
            setattr(git_ops, name, self._counting(getattr(git_ops, name)))

    def _counting(self, probe):
        async def counted(*args, **kwargs):
            self.count += 1
            return await probe(*args, **kwargs)
        return counted


def _fail_three_dot_diff_of(monkeypatch: pytest.MonkeyPatch, where: Path, head: str) -> None:
    """Put a ``git`` shim first on PATH that fails only ``diff --name-only main...<head>``."""
    real_git = shutil.which('git')
    assert real_git is not None
    bin_dir = where / 'failing-git-bin'
    bin_dir.mkdir(parents=True)
    shim = bin_dir / 'git'
    shim.write_text(
        '#!/bin/sh\n'
        'for arg in "$@"; do\n'
        f'  if [ "$arg" = {shlex.quote(f"main...{head}")} ]; then echo "injected failure" >&2; exit 1; fi\n'
        'done\n'
        f'exec {shlex.quote(real_git)} "$@"\n'
    )
    shim.chmod(0o755)
    monkeypatch.setenv('PATH', f'{bin_dir}{os.pathsep}{os.environ["PATH"]}')


@pytest.mark.asyncio
class TestTheTrackerReadsThePool:

    async def test_nodes_follow_the_waiting_port_without_frozen_requests(
        self, git_ops, config, git_repo,
    ):
        req_a, req_b, req_c = (_make_req(f'task-{x}', f'node-{x}', config, git_repo) for x in 'abc')
        buffers = _lane_buffers([req_a, req_b, req_c])
        tracker = _make_tracker(
            git_ops, lane_buffers=lambda: buffers,
            waiting=lambda: [req_c, req_a, req_b], frozen_requests=lambda: (req_b,),
        )

        await tracker.recompute()

        assert tracker.graph.nodes == (req_c.request_id, req_a.request_id)

    async def test_the_debounce_keys_on_the_waiting_set_and_the_order(
        self, git_ops, config, git_repo,
    ):
        await _create_branch_editing(git_repo, 'task/deb-a', 'shared.txt', 'a\nline2\nline3\n')
        await _create_branch_editing(git_repo, 'task/deb-b', 'shared.txt', 'b\nline2\nline3\n')
        req_a = _make_req('task-a', 'deb-a', config, git_repo)
        req_b = _make_req('task-b', 'deb-b', config, git_repo)
        buffers = _lane_buffers([req_a, req_b])
        waiting = [req_a, req_b]
        settings = MergePoolConfig()
        tracker = _make_tracker(
            git_ops, lane_buffers=lambda: buffers, waiting=lambda: list(waiting), settings=settings,
        )
        calls = _GitCalls(git_ops)
        _, main_sha, _ = await _run(['git', 'rev-parse', 'main'], cwd=git_repo)

        await tracker.recompute()
        probed = calls.count
        waiting.reverse()
        await tracker.recompute()

        assert probed > 0
        assert calls.count == probed, 'a reorder of the same waiting ids must not re-probe'
        assert tracker.signature == SuffixSignature(
            frozenset({req_a.request_id, req_b.request_id}), main_sha.strip(), 'arrival',
        )

        settings.order = 'priority'
        await tracker.recompute()

        assert calls.count > probed, 'flipping merge_pool.order must re-probe'
        assert tracker.signature is not None
        assert (tracker.signature.main_sha, tracker.signature.order) == (main_sha.strip(), 'priority')

    @staticmethod
    async def _cut_then_main_moves(git_repo: Path, config: OrchestratorConfig) -> tuple[MergeRequest, MergeRequest]:
        """Boundary row 14: two branches cut, then main changes F (shared.txt);
        branch 1 changes A and branch 2 changes B."""
        await _create_branch_editing(git_repo, 'task/row14-a', 'a.txt', 'A\n')
        await _create_branch_editing(git_repo, 'task/row14-b', 'b.txt', 'B\n')
        (git_repo / 'shared.txt').write_text('main moved\nline2\nline3\n')
        await _run(['git', 'add', 'shared.txt'], cwd=git_repo)
        await _run(['git', 'commit', '-m', 'main changes F'], cwd=git_repo)
        return (
            _make_req('task-a', 'row14-a', config, git_repo),
            _make_req('task-b', 'row14-b', config, git_repo),
        )

    @pytest.mark.parametrize(('order', 'linked'), [('priority', False), ('arrival', True)])
    async def test_the_footprint_under_priority_is_what_the_branch_changed(
        self, git_ops, config, git_repo, order, linked,
    ):
        req_a, req_b = await self._cut_then_main_moves(git_repo, config)
        buffers = _lane_buffers([req_a, req_b])
        tracker = _make_tracker(
            git_ops, lane_buffers=lambda: buffers, settings=MergePoolConfig(order=order),
        )

        await tracker.recompute()

        pair = frozenset({req_a.request_id, req_b.request_id})
        assert (pair in tracker.graph.footprint_edges) is linked

    async def test_a_failed_three_dot_diff_is_a_probe_error(
        self, git_ops, config, git_repo, tmp_path, monkeypatch,
    ):
        sha_a = await _create_branch_editing(git_repo, 'task/fail-a', 'shared.txt', 'a\nline2\nline3\n')
        await _create_branch_editing(git_repo, 'task/fail-b', 'shared.txt', 'b\nline2\nline3\n')
        req_a = _make_req('task-a', 'fail-a', config, git_repo)
        req_b = _make_req('task-b', 'fail-b', config, git_repo)
        buffers = _lane_buffers([req_a, req_b])
        tracker = _make_tracker(
            git_ops, lane_buffers=lambda: buffers, settings=MergePoolConfig(order='priority'),
        )
        _fail_three_dot_diff_of(monkeypatch, tmp_path, sha_a)
        calls = _GitCalls(git_ops)

        await tracker.recompute()
        probed = calls.count

        assert not any(req_a.request_id in edge for edge in tracker.graph.footprint_edges)
        assert tracker.signature is None

        await tracker.recompute()

        assert calls.count > probed, 'an uncached signature must re-probe'


# ── step-1: module surface ─────────────────────────────────────────────────────


class TestModuleSurface:
    """orchestrator.suffix_graph exports SuffixConflictGraph,
    EMPTY_SUFFIX_CONFLICT_GRAPH, and SuffixConflictTracker.

    RED until step-2 GREEN creates the module.
    """

    def test_suffix_conflict_graph_importable(self):
        assert SuffixConflictGraph is not None

    def test_empty_suffix_conflict_graph_importable(self):
        assert isinstance(EMPTY_SUFFIX_CONFLICT_GRAPH, SuffixConflictGraph)

    def test_suffix_conflict_tracker_importable(self):
        assert SuffixConflictTracker is not None


# ── step-1: merge_queue shim re-export identity ────────────────────────────────


# ── step-1: module logger name ─────────────────────────────────────────────────


class TestModuleLogger:
    """suffix_graph is the worker's suffix tracker kept outside the package, so
    it logs under the merge lane's one logger name and caplog filters on
    'orchestrator.merge_lane' see its records."""

    def test_logger_name_is_the_merge_lanes(self):
        assert suffix_graph.logger.name == 'orchestrator.merge_lane'


# ── step-1: tracker construction without a worker ──────────────────────────────


class TestTrackerConstructionWithoutWorker:
    """SuffixConflictTracker is constructable from git_ops + narrow accessor
    callables alone — no SpeculativeMergeWorker required.

    RED until step-2 GREEN adds the class with its state-initialising __init__.
    """

    def test_tracker_initial_graph_is_empty_sentinel(self, git_ops):
        tracker = _make_tracker(git_ops)
        assert tracker.graph is EMPTY_SUFFIX_CONFLICT_GRAPH

    def test_tracker_initial_signature_is_none(self, git_ops):
        tracker = _make_tracker(git_ops)
        assert tracker.signature is None

    def test_tracker_initial_last_known_main_sha_is_none(self, git_ops):
        tracker = _make_tracker(git_ops)
        assert tracker.last_known_main_sha is None

    def test_tracker_bounce_registry_is_merge_bounce_registry(self, git_ops):
        tracker = _make_tracker(git_ops)
        assert isinstance(tracker.bounce_registry, MergeBounceRegistry)


# ── step-3: recompute() without a worker ────────────────────────────────────────


@pytest.mark.asyncio
class TestTrackerRecomputeWithoutWorker:
    """SuffixConflictTracker.recompute() builds the conflict graph directly
    from a git_ops + lane_buffers callable — no SpeculativeMergeWorker
    involved.

    RED until step-4 GREEN moves the recompute_suffix_conflict_graph() body
    (verbatim) into SuffixConflictTracker.recompute().
    """

    async def test_recompute_builds_edges_and_conflicts_with_main(
        self, git_ops, config, git_repo,
    ):
        """footprint_edges / textual_edges (⊆ footprint) / conflicts_with_main
        all populate correctly, and nodes preserve pick order.
        """
        # A and B both edit shared.txt's line1 -> footprint overlap AND a
        # genuine 3-way textual conflict (textual_edge ⊆ footprint_edge).
        await _run(['git', 'checkout', '-b', 'task/branch-a'], cwd=git_repo)
        (git_repo / 'shared.txt').write_text('EDITED-BY-A\nline2\nline3\n')
        await _run(['git', 'add', 'shared.txt'], cwd=git_repo)
        await _run(['git', 'commit', '-m', 'branch-a edits line1'], cwd=git_repo)
        await _run(['git', 'checkout', 'main'], cwd=git_repo)

        await _run(['git', 'checkout', '-b', 'task/branch-b'], cwd=git_repo)
        (git_repo / 'shared.txt').write_text('EDITED-BY-B\nline2\nline3\n')
        await _run(['git', 'add', 'shared.txt'], cwd=git_repo)
        await _run(['git', 'commit', '-m', 'branch-b edits line1'], cwd=git_repo)
        await _run(['git', 'checkout', 'main'], cwd=git_repo)

        # C forks from the INITIAL main tip and adds conflict.txt; main then
        # advances by adding the SAME path with different content, so C's
        # merge-tree probe against (new) main fails -> conflicts_with_main.
        # conflict.txt is untouched by A/B, so C has no footprint edge with them.
        await _run(['git', 'checkout', '-b', 'task/branch-c'], cwd=git_repo)
        (git_repo / 'conflict.txt').write_text('C-EDIT\n')
        await _run(['git', 'add', 'conflict.txt'], cwd=git_repo)
        await _run(['git', 'commit', '-m', 'branch-c adds conflict.txt'], cwd=git_repo)
        await _run(['git', 'checkout', 'main'], cwd=git_repo)

        (git_repo / 'conflict.txt').write_text('MAIN-EDIT\n')
        await _run(['git', 'add', 'conflict.txt'], cwd=git_repo)
        await _run(['git', 'commit', '-m', 'main advances conflict.txt'], cwd=git_repo)

        req_a = _make_req('task-a', 'branch-a', config, git_repo)
        req_b = _make_req('task-b', 'branch-b', config, git_repo)
        req_c = _make_req('task-c', 'branch-c', config, git_repo)
        buffers = _lane_buffers([req_a, req_b, req_c])
        tracker = _make_tracker(git_ops, lane_buffers=lambda: buffers)

        await tracker.recompute()

        pair_ab = frozenset({req_a.request_id, req_b.request_id})
        assert pair_ab in tracker.graph.footprint_edges
        assert pair_ab in tracker.graph.textual_edges
        assert tracker.graph.textual_edges <= tracker.graph.footprint_edges
        assert req_c.request_id in tracker.graph.conflicts_with_main
        # An empty frozen prefix: C conflicted against main itself.
        assert tracker.graph.conflict_evidence[req_c.request_id] == ConflictEvidence(
            conflicted_paths=('conflict.txt',), counterpart_task_ids=(),
        )
        # nodes are in pick order: high (empty) then normal, FIFO.
        assert tracker.graph.nodes == (
            req_a.request_id, req_b.request_id, req_c.request_id,
        )

    async def test_recompute_sets_signature_and_debounces(
        self, git_ops, config, git_repo,
    ):
        """signature == (waiting ids, main_sha, order); a second call with an
        unchanged suffix short-circuits (same graph object returned)."""
        await _create_branch_editing(git_repo, 'task/branch-deb', 'README.md', 'debounce\n')
        req = _make_req('task-deb', 'branch-deb', config, git_repo)
        buffers = _lane_buffers([req])
        tracker = _make_tracker(git_ops, lane_buffers=lambda: buffers)

        await tracker.recompute()
        assert tracker.signature is not None
        assert tracker.signature.waiting == frozenset({req.request_id})
        assert isinstance(tracker.signature.main_sha, str) and tracker.signature.main_sha
        assert tracker.signature.order == 'arrival'

        first_graph = tracker.graph
        await tracker.recompute()
        assert tracker.graph is first_graph, (
            'Expected the debounce to short-circuit (identical graph object) '
            'when the suffix + main_sha are unchanged.'
        )

    async def test_recompute_empty_suffix_yields_sentinel(self, git_ops, config, git_repo):
        """Empty suffix -> graph is the EMPTY_SUFFIX_CONFLICT_GRAPH sentinel."""
        buffers = _lane_buffers()
        tracker = _make_tracker(git_ops, lane_buffers=lambda: buffers)

        await tracker.recompute()

        assert tracker.graph is EMPTY_SUFFIX_CONFLICT_GRAPH

    async def test_recompute_fail_open_on_get_main_sha_error(
        self, git_ops, config, git_repo,
    ):
        """get_main_sha() raising -> recompute() returns without raising and
        leaves the graph untouched."""
        req = _make_req('task-fo', 'branch-that-does-not-exist', config, git_repo)
        buffers = _lane_buffers([req])
        tracker = _make_tracker(git_ops, lane_buffers=lambda: buffers)
        original_graph = tracker.graph

        git_ops.get_main_sha = AsyncMock(side_effect=RuntimeError('simulated failure'))

        await tracker.recompute()  # must NOT raise

        assert tracker.graph is original_graph, (
            'Expected the graph to be left untouched (fail-open) when '
            'get_main_sha() raises.'
        )

    async def test_footprint_edges_are_exactly_the_path_sharing_pairs(
        self, git_ops, config, git_repo,
    ):
        """Only the pair sharing a path is linked, even with a missing-ref item
        queued between its two members.

        Main stays put after the branches are cut: under ``'arrival'`` the
        footprint is current-main..head, so a main advance would put its paths
        in every footprint.
        """
        await _create_branch_editing(git_repo, 'task/fp-a', 'shared.txt', 'a\nline2\nline3\n')
        await _create_branch_editing(git_repo, 'task/fp-b', 'shared.txt', 'b\nline2\nline3\n')
        await _create_branch_editing(git_repo, 'task/fp-c', 'disjoint.txt', 'c\nbbb\nccc\n')
        req_a = _make_req('task-a', 'fp-a', config, git_repo)
        req_d = _make_req('task-d', 'fp-missing', config, git_repo)
        req_b = _make_req('task-b', 'fp-b', config, git_repo)
        req_c = _make_req('task-c', 'fp-c', config, git_repo)
        buffers = _lane_buffers([req_a, req_d, req_b, req_c])
        tracker = _make_tracker(git_ops, lane_buffers=lambda: buffers)

        await tracker.recompute()

        assert tracker.graph.footprint_edges == frozenset({
            frozenset({req_a.request_id, req_b.request_id}),
        })
        assert tracker.graph.textual_edges <= tracker.graph.footprint_edges


# ── step-5: bounce_conflicting_suffix_items() without a worker ─────────────────


def _make_group_req(
    config: OrchestratorConfig,
    git_repo: Path,
    branch: str = 'tip-task',
) -> GroupMergeRequest:
    """Build a minimal GroupMergeRequest for unit tests (mirrors the helper in
    test_merge_queue_bounce.py).

    Must be called from within an async context (asyncio.get_running_loop()).
    """
    async def _dummy_status_check(tids: list) -> dict:
        return {}

    async def _dummy_mark_done(tid: str, sha: str) -> None:
        pass

    return GroupMergeRequest(
        task_id=branch,
        branch=QueuedBranch.parse(branch, config.git.branch_prefix),
        worktree=git_repo,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=config,
        result=asyncio.get_running_loop().create_future(),
        lane='normal',
        merge_first_enqueued_at=None,
        train_id='train-1',
        member_task_ids=[branch],
        tip_branch=QueuedBranch.parse(branch, config.git.branch_prefix),
        tip_task_id=branch,
        status_check=_dummy_status_check,
        mark_member_done=_dummy_mark_done,
    )


@pytest.mark.asyncio
class TestTrackerBounceWithoutWorker:
    """SuffixConflictTracker.bounce_conflicting_suffix_items() diverts suffix
    items that conflict with the frozen tip — no SpeculativeMergeWorker
    involved.

    RED until step-6 GREEN moves the worker's bounce body (verbatim) into
    SuffixConflictTracker.bounce_conflicting_suffix_items().
    """

    async def test_clean_rebase_requeues_item(self, git_ops, config, git_repo):
        """Clean rebase -> item stays in the lane buffer, req.result is left
        untouched, and the debounce signature is invalidated (set to None)."""
        req = _make_req('591', '591', config, git_repo)
        buffers = _lane_buffers([req])
        main_sha = 'deadbeef0000'
        tracker = _make_tracker(
            git_ops, lane_buffers=lambda: buffers,
            frozen_prefix_tip=lambda s: 'FROZENTIP',
        )
        tracker.graph = SuffixConflictGraph(
            nodes=(req.request_id,),
            textual_edges=frozenset(),
            footprint_edges=frozenset(),
            conflicts_with_main=frozenset({req.request_id}),
        )
        tracker.signature = SuffixSignature(frozenset({req.request_id}), main_sha, 'arrival')

        git_ops.rebase_onto_main = AsyncMock(return_value=True)

        await tracker.bounce_conflicting_suffix_items()

        git_ops.rebase_onto_main.assert_awaited_once()
        call_kwargs = git_ops.rebase_onto_main.call_args
        assert call_kwargs.kwargs.get('onto') == 'FROZENTIP' or (
            len(call_kwargs.args) >= 2 and call_kwargs.args[1] == 'FROZENTIP'
        ), f'Expected onto="FROZENTIP", got {call_kwargs}'

        assert req in buffers['normal'], (
            'Expected req to remain in the lane buffer after a clean rebase (re-queue).'
        )
        assert not req.result.done(), (
            'Expected req.result future to remain pending after a clean rebase.'
        )
        assert tracker.signature is None, (
            'Expected signature to be None after a bounce (debounce invalidated).'
        )

    async def test_real_conflict_escalates(self, git_ops, config, git_repo):
        """Real rebase conflict -> item removed from the lane buffer and
        req.result resolved 'blocked' with NEEDS_REBASE_REASON_PREFIX."""
        req = _make_req('591', '591', config, git_repo)
        buffers = _lane_buffers([req])
        tracker = _make_tracker(
            git_ops, lane_buffers=lambda: buffers,
            frozen_prefix_tip=lambda s: 'FROZENTIP',
        )
        tracker.graph = SuffixConflictGraph(
            nodes=(req.request_id,),
            textual_edges=frozenset(),
            footprint_edges=frozenset(),
            conflicts_with_main=frozenset({req.request_id}),
        )
        tracker.signature = SuffixSignature(frozenset({req.request_id}), 'deadbeef0000', 'arrival')

        git_ops.rebase_onto_main = AsyncMock(return_value=False)

        await tracker.bounce_conflicting_suffix_items()

        assert req not in buffers['normal'], (
            'Expected req to be removed from the lane buffer after a rebase conflict.'
        )
        assert req.result.done(), 'Expected req.result to be resolved after escalation.'
        outcome: MergeOutcome = req.result.result()
        assert outcome.status == 'blocked', (
            f'Expected status="blocked" but got {outcome.status!r}.'
        )
        assert outcome.reason is not None
        assert outcome.reason.startswith(NEEDS_REBASE_REASON_PREFIX), (
            f'Expected reason to start with NEEDS_REBASE_REASON_PREFIX but got '
            f'{outcome.reason!r}.'
        )
        assert tracker.signature is None

    async def test_cap_exceeded_escalates_without_rebase(self, git_ops, config, git_repo):
        """Bounce cap already exceeded -> escalate WITHOUT calling rebase_onto_main."""
        req = _make_req('591', '591', config, git_repo)
        buffers = _lane_buffers([req])
        settings = MergePoolConfig(bounce_cap=3)
        tracker = _make_tracker(
            git_ops, lane_buffers=lambda: buffers,
            frozen_prefix_tip=lambda s: 'FROZENTIP', settings=settings,
        )
        tracker.graph = SuffixConflictGraph(
            nodes=(req.request_id,),
            textual_edges=frozenset(),
            footprint_edges=frozenset(),
            conflicts_with_main=frozenset({req.request_id}),
        )
        tracker.signature = SuffixSignature(frozenset({req.request_id}), 'deadbeef0000', 'arrival')

        # Pre-bump the registry to the cap so the NEXT record_bounce exceeds it.
        for _ in range(settings.bounce_cap):
            tracker.bounce_registry.record_bounce('591')
        assert tracker.bounce_registry.count('591') == settings.bounce_cap

        rebase_spy = AsyncMock(return_value=True)
        git_ops.rebase_onto_main = rebase_spy

        await tracker.bounce_conflicting_suffix_items()

        rebase_spy.assert_not_awaited()
        assert req not in buffers['normal'], (
            'Expected req to be removed from the lane buffer when the bounce cap is exceeded.'
        )
        assert req.result.done(), 'Expected req.result to be resolved after cap escalation.'
        outcome: MergeOutcome = req.result.result()
        assert outcome.status == 'blocked'
        assert outcome.reason is not None
        assert outcome.reason.startswith(NEEDS_REBASE_REASON_PREFIX), (
            f'Expected cap-exceeded reason to start with NEEDS_REBASE_REASON_PREFIX, '
            f'got {outcome.reason!r}.'
        )
        assert tracker.signature is None

    async def test_toctou_reuses_signature_main_sha(self, git_ops, config, git_repo):
        """With signature set, bounce must reuse signature[1] as main_sha and
        must NOT call get_main_sha() (TOCTOU protection)."""
        req = _make_req('591', '591', config, git_repo)
        buffers = _lane_buffers([req])
        main_sha = 'deadbeef0000'
        seen_main_shas: list[str] = []

        def _tip(s):
            seen_main_shas.append(s)
            return 'FROZENTIP'

        tracker = _make_tracker(git_ops, lane_buffers=lambda: buffers, frozen_prefix_tip=_tip)
        tracker.graph = SuffixConflictGraph(
            nodes=(req.request_id,),
            textual_edges=frozenset(),
            footprint_edges=frozenset(),
            conflicts_with_main=frozenset({req.request_id}),
        )
        tracker.signature = SuffixSignature(frozenset({req.request_id}), main_sha, 'arrival')

        git_ops.rebase_onto_main = AsyncMock(return_value=True)
        get_main_sha_spy = AsyncMock(return_value='SHOULD-NOT-BE-USED')
        git_ops.get_main_sha = get_main_sha_spy

        await tracker.bounce_conflicting_suffix_items()

        get_main_sha_spy.assert_not_awaited()
        assert seen_main_shas == [main_sha], (
            f'Expected frozen_prefix_tip to be called with signature[1]={main_sha!r} '
            f'(TOCTOU reuse), got {seen_main_shas!r}.'
        )

    async def test_group_merge_request_skipped(self, git_ops, config, git_repo):
        """A GroupMergeRequest in conflicts_with_main must NOT be bounced —
        trains keep their existing TRAIN_REBASE_CONFLICT path."""
        grp_req = _make_group_req(config, git_repo, branch='tip-task')
        buffers = _lane_buffers([grp_req])
        tracker = _make_tracker(
            git_ops, lane_buffers=lambda: buffers,
            frozen_prefix_tip=lambda s: 'FROZENTIP',
        )
        tracker.graph = SuffixConflictGraph(
            nodes=(grp_req.request_id,),
            textual_edges=frozenset(),
            footprint_edges=frozenset(),
            conflicts_with_main=frozenset({grp_req.request_id}),
        )
        tracker.signature = SuffixSignature(frozenset({grp_req.request_id}), 'deadbeef0000', 'arrival')

        await tracker.bounce_conflicting_suffix_items()

        assert grp_req in buffers['normal'], (
            'GroupMergeRequest was removed from the lane buffer — trains must '
            'NOT be bounced by bounce_conflicting_suffix_items().'
        )
        assert not grp_req.result.done(), (
            'GroupMergeRequest future was resolved — trains must NOT be '
            'escalated by bounce_conflicting_suffix_items().'
        )

    async def test_reserved_request_is_neither_rebased_nor_escalated(
        self, git_ops, config, git_repo,
    ):
        """A deep chain's reserved link is under a tip verify (task 7720): the
        bounce leaves it alone, while an unreserved conflicting peer is still
        bounced."""
        reserved = _make_req('591', '591', config, git_repo)
        reserved.worktree = git_repo / 'reserved-wt'
        peer = _make_req('592', '592', config, git_repo)
        buffers = _lane_buffers([reserved, peer])
        tracker = _make_tracker(
            git_ops, lane_buffers=lambda: buffers,
            frozen_prefix_tip=lambda s: 'FROZENTIP',
            is_hidden=lambda rid: rid == reserved.request_id,
        )
        tracker.graph = SuffixConflictGraph(
            nodes=(reserved.request_id, peer.request_id),
            textual_edges=frozenset(),
            footprint_edges=frozenset(),
            conflicts_with_main=frozenset({reserved.request_id, peer.request_id}),
        )
        tracker.signature = SuffixSignature(
            frozenset({reserved.request_id, peer.request_id}), 'deadbeef0000', 'arrival',
        )
        git_ops.rebase_onto_main = AsyncMock(return_value=False)

        await tracker.bounce_conflicting_suffix_items()

        rebased = [call.args[0] for call in git_ops.rebase_onto_main.await_args_list]
        assert rebased == [peer.worktree]
        assert list(buffers['normal']) == [reserved]
        assert not reserved.result.done()
        assert tracker.bounce_registry.count('591') == 0
        assert peer.result.done()
        assert peer.result.result().status == 'blocked'

    async def test_empty_conflicts_with_main_is_a_noop(self, git_ops, config, git_repo):
        """Empty conflicts_with_main -> return immediately; signature untouched."""
        tracker = _make_tracker(git_ops, frozen_prefix_tip=lambda s: 'FROZENTIP')
        sentinel_sig = SuffixSignature(frozenset({'rid-a'}), 'abc123', 'arrival')
        tracker.signature = sentinel_sig
        tracker.graph = SuffixConflictGraph(
            nodes=(),
            textual_edges=frozenset(),
            footprint_edges=frozenset(),
            conflicts_with_main=frozenset(),
        )

        await tracker.bounce_conflicting_suffix_items()

        assert tracker.signature == sentinel_sig, (
            'signature was modified even though conflicts_with_main was empty. '
            f'Expected {sentinel_sig!r}, got {tracker.signature!r}.'
        )


@pytest.mark.asyncio
class TestTheBounceFindsTheBufferAtUse:
    """The bounce awaits a rebase per conflicting item; during one item's await
    another coroutine can take another item out of the buffers (the verifier's
    deep-chain walk through ``MergeIntake.take_buffered``, or ``stop()``'s
    drain), and a relane can change its ``lane`` (task 7494).  The bounce must
    act on the buffer that holds a request when it uses it, and leave alone a
    request no buffer holds any more.

    The dropped case reproduces the real hazard: on the pre-fix code
    ``.remove(req)`` raised ValueError.  The relaned case is a regression
    guard: ``MergeIntake.relane_waiting`` sets only ``req.lane`` and the merger
    re-buckets it at its next pick, so the request is bounced from the buffer
    it still occupies, not from the lane it names.

    The graph's ``conflicts_with_main`` is a frozenset, so the order the two
    requests are visited in is not fixed: the fake rebase acts on whichever
    request it was NOT handed on its first call.
    """

    @staticmethod
    def _two_conflicting(git_ops, config, git_repo, tmp_path):
        first = _make_req('591', '591', config, git_repo)
        first.worktree = tmp_path / 'wt-591'
        second = _make_req('592', '592', config, git_repo)
        second.worktree = tmp_path / 'wt-592'
        buffers = _lane_buffers([first, second])
        retired: list[str] = []
        tracker = _make_tracker(
            git_ops,
            lane_buffers=lambda: buffers,
            frozen_prefix_tip=lambda s: 'FROZENTIP',
            retire_item=retired.append,
        )
        rids = frozenset({first.request_id, second.request_id})
        tracker.graph = SuffixConflictGraph(
            nodes=(first.request_id, second.request_id),
            textual_edges=frozenset(),
            footprint_edges=frozenset(),
            conflicts_with_main=rids,
        )
        tracker.signature = SuffixSignature(rids, 'deadbeef0000', 'arrival')
        return first, second, buffers, retired, tracker

    @staticmethod
    def _rebase_that_first_moves_the_other(requests, on_other):
        """A real-conflict rebase whose FIRST call applies *on_other* to the
        request it was not handed."""
        calls: list[Path] = []

        async def _rebase(worktree, onto=None):
            if not calls:
                other = next(req for req in requests if req.worktree != worktree)
                on_other(other)
            calls.append(worktree)
            return False

        return calls, _rebase

    async def test_a_request_relaned_during_an_earlier_rebase_is_bounced_from_the_buffer_it_occupies(
        self, git_ops, config, git_repo, tmp_path,
    ):
        first, second, buffers, retired, tracker = self._two_conflicting(
            git_ops, config, git_repo, tmp_path,
        )

        def _relane(req):
            # All MergeIntake.relane_waiting does: the request stays in
            # buffers['normal'] until the merger's next pick re-buckets it.
            req.lane = 'high'

        _calls, rebase = self._rebase_that_first_moves_the_other((first, second), _relane)
        git_ops.rebase_onto_main = rebase

        await tracker.bounce_conflicting_suffix_items()

        for req in (first, second):
            assert req.result.done(), f'{req.task_id} was not resolved'
            outcome: MergeOutcome = req.result.result()
            assert outcome.status == 'blocked'
            assert outcome.reason is not None
            assert outcome.reason.startswith(NEEDS_REBASE_REASON_PREFIX)
        assert all(not buffers[lane] for lane in MERGE_LANES), {
            lane: [req.task_id for req in buffers[lane]] for lane in MERGE_LANES
        }
        assert sorted(retired) == sorted([first.request_id, second.request_id])

    async def test_a_request_dropped_during_an_earlier_rebase_is_left_alone(
        self, git_ops, config, git_repo, tmp_path,
    ):
        first, second, buffers, retired, tracker = self._two_conflicting(
            git_ops, config, git_repo, tmp_path,
        )

        def _drop(req):
            for lane in MERGE_LANES:
                if req in buffers[lane]:
                    buffers[lane].remove(req)

        calls, rebase = self._rebase_that_first_moves_the_other((first, second), _drop)
        git_ops.rebase_onto_main = rebase

        await tracker.bounce_conflicting_suffix_items()

        assert len(calls) == 1, f'expected one rebase, got {calls!r}'
        bounced = next(req for req in (first, second) if req.worktree == calls[0])
        dropped = next(req for req in (first, second) if req is not bounced)
        assert not dropped.result.done(), 'the dropped request was resolved'
        assert dropped.request_id not in retired
        assert bounced.result.done()
        assert bounced.result.result().status == 'blocked'
        assert retired == [bounced.request_id]
        assert all(not buffers[lane] for lane in MERGE_LANES)


# ── step-7: the worker's PUBLIC suffix-conflict surface ───────────────────────


def _make_worker(git_ops: GitOps) -> SpeculativeMergeWorker:
    """Build a bare SpeculativeMergeWorker for unit tests (no harness wiring)."""
    return SpeculativeMergeWorker(git_ops, asyncio.Queue())


class TestWorkerPublishesTheSuffixConflictGraph:
    """A worker publishes its suffix-conflict state through snapshot()'s
    ``suffix_conflict_graph`` key — the only surface a reader outside the
    worker is entitled to.

    (Sync-only class — see TestWorkerRecomputeIsPubliclyObservable for the
    async cases; mixing sync defs into an @pytest.mark.asyncio class is a
    hard error here, see the "Sync def collected inside an
    @pytest.mark.asyncio class" filterwarnings entry.)
    """

    def test_fresh_worker_publishes_the_empty_sentinel_graph(self, git_ops):
        worker = _make_worker(git_ops)
        assert (
            worker.snapshot()['suffix_conflict_graph']
            == EMPTY_SUFFIX_CONFLICT_GRAPH.to_snapshot_dict()
        )


@pytest.mark.asyncio
class TestWorkerRecomputeIsPubliclyObservable:
    """Driving the worker's PUBLIC recompute_suffix_conflict_graph() reaches
    the tracker over the worker's LIVE attributes and lands in the worker's
    PUBLIC snapshot.
    """

    async def test_recompute_drives_the_tracker_over_live_state_and_publishes_it(
        self, git_ops,
    ):
        """Two guarantees in one drive, because each is the other's discriminator.

        LIVE STATE: the worker injects ``frozen_prefix_requests`` into its tracker
        as a callable that RE-READS the attribute on every call (merge_queue.py::
        SpeculativeMergeWorker.__init__), not as a bound-method snapshot taken
        at construction.  So a ``frozen_prefix_requests`` reassigned AFTER the worker
        exists is the one the recompute consults — which is what the spy
        below observes, and what proves the drive really reached the tracker
        rather than returning early.  ``git_ops`` / ``lane_buffers`` /
        ``frozen_prefix_tip`` are injected by the same expression in the same
        shape; this witnesses that shape.

        PUBLICATION: over an empty suffix the recompute yields the empty
        sentinel (covered semantically by
        TestTrackerRecomputeWithoutWorker::test_recompute_empty_suffix_yields_sentinel),
        and snapshot() must publish exactly that.  Driving over EMPTY lane
        buffers is deliberate: the populated-suffix case is covered at tracker
        level by test_recompute_builds_edges_and_conflicts_with_main, which
        injects buffers through _make_tracker's public ``lane_buffers=``
        keyword, so nothing here needs to reach into the worker's buffers.
        """
        worker = _make_worker(git_ops)
        consulted: list[str] = []

        def _spy_frozen_prefix_requests() -> tuple[MergeRequest, ...]:
            consulted.append('frozen_prefix_requests')
            return ()

        worker.frozen_prefix_requests = _spy_frozen_prefix_requests

        await worker.recompute_suffix_conflict_graph()

        assert consulted == ['frozen_prefix_requests'], (
            'Expected recompute_suffix_conflict_graph() to consult the '
            'frozen_prefix_requests reassigned after construction (a re-reading '
            f'callable, not a construction-time snapshot); consulted={consulted!r}.'
        )
        assert (
            worker.snapshot()['suffix_conflict_graph']
            == EMPTY_SUFFIX_CONFLICT_GRAPH.to_snapshot_dict()
        ), 'Expected snapshot() to publish the graph the recompute just built.'


@pytest.mark.asyncio
class TestBounceRecordsItsConflict:
    """A graph-time bounce carries its own category and the conflict the probe
    saw: the paths, and the frozen-prefix tasks it conflicted with (task 7302)."""

    @pytest.mark.parametrize('arm', ['real_conflict', 'cap_exceeded'])
    async def test_the_bounced_outcome_records_paths_counterparts_and_category(
        self, git_ops, config, git_repo, arm: Literal['real_conflict', 'cap_exceeded'],
    ):
        frozen_sha = await _create_branch_editing(
            git_repo, 'task/frozen', 'shared.txt', 'FROZEN\nline2\nline3\n',
        )
        await _create_branch_editing(
            git_repo, 'task/suffix', 'shared.txt', 'SUFFIX\nline2\nline3\n',
        )
        frozen_req = _make_req('frozen-task', 'frozen', config, git_repo)
        suffix_req = _make_req('suffix-task', 'suffix', config, git_repo)
        buffers = _lane_buffers([suffix_req])
        settings = MergePoolConfig(bounce_cap=3)
        tracker = _make_tracker(
            git_ops, lane_buffers=lambda: buffers,
            frozen_requests=lambda: (frozen_req,),
            frozen_prefix_tip=lambda _s: frozen_sha, settings=settings,
        )
        await tracker.recompute()
        if arm == 'cap_exceeded':
            for _ in range(settings.bounce_cap):
                tracker.bounce_registry.record_bounce('suffix')
        git_ops.rebase_onto_main = AsyncMock(return_value=False)

        await tracker.bounce_conflicting_suffix_items()

        outcome: MergeOutcome = suffix_req.result.result()
        assert outcome.reason.startswith(NEEDS_REBASE_REASON_PREFIX), outcome.reason
        assert outcome.block_category is MergeBlockCategory.MERGE_NEEDS_REBASE
        assert outcome.conflict_evidence == ConflictEvidence(
            conflicted_paths=('shared.txt',), counterpart_task_ids=('frozen-task',),
        )

    @pytest.mark.parametrize('change', ['grows_from_empty', 'shrinks'])
    async def test_counterparts_are_the_frozen_prefix_whose_tip_was_probed(
        self, git_ops, config, git_repo, change: Literal['grows_from_empty', 'shrinks'],
    ):
        frozen_sha = await _create_branch_editing(
            git_repo, 'task/frozen', 'shared.txt', 'FROZEN\nline2\nline3\n',
        )
        await _create_branch_editing(
            git_repo, 'task/suffix', 'shared.txt', 'SUFFIX\nline2\nline3\n',
        )
        req_a = _make_req('frozen-a', 'frozen-a', config, git_repo)
        req_b = _make_req('frozen-b', 'frozen-b', config, git_repo)
        suffix_req = _make_req('suffix-task', 'suffix', config, git_repo)
        buffers = _lane_buffers([suffix_req])
        before, after = {
            'grows_from_empty': ({'requests': (), 'tip': None},
                                 {'requests': (req_b,), 'tip': frozen_sha}),
            'shrinks': ({'requests': (req_a, req_b), 'tip': frozen_sha},
                        {'requests': (req_b,), 'tip': frozen_sha}),
        }[change]
        live = dict(before)
        tracker = _make_tracker(
            git_ops, lane_buffers=lambda: buffers,
            frozen_requests=lambda: live['requests'],
            frozen_prefix_tip=lambda main_sha: live['tip'] or main_sha,
        )
        real_get_main_sha = git_ops.get_main_sha

        async def _prefix_changes_while_awaiting():
            live.update(after)
            return await real_get_main_sha()

        git_ops.get_main_sha = _prefix_changes_while_awaiting

        await tracker.recompute()

        assert tracker.graph.conflict_evidence[suffix_req.request_id] == ConflictEvidence(
            conflicted_paths=('shared.txt',), counterpart_task_ids=('frozen-b',),
        ), (
            f'frozen prefix moved from {[r.task_id for r in before["requests"]]} '
            f'to {[r.task_id for r in after["requests"]]} during recompute'
        )

    async def test_fail_open_probe_records_no_evidence(self, git_ops, config, git_repo):
        await _create_branch_editing(
            git_repo, 'task/suffix', 'shared.txt', 'SUFFIX\nline2\nline3\n',
        )
        req = _make_req('suffix-task', 'suffix', config, git_repo)
        buffers = _lane_buffers([req])
        tracker = _make_tracker(git_ops, lane_buffers=lambda: buffers)
        git_ops.merge_tree_conflicts = AsyncMock(side_effect=RuntimeError('probe failed'))
        git_ops.rebase_onto_main = AsyncMock(return_value=False)

        await tracker.recompute()

        assert req.request_id in tracker.graph.conflicts_with_main
        assert req.request_id not in tracker.graph.conflict_evidence

        await tracker.bounce_conflicting_suffix_items()

        outcome: MergeOutcome = req.result.result()
        assert outcome.block_category is MergeBlockCategory.MERGE_NEEDS_REBASE
        assert outcome.conflict_evidence is None


class TestSuffixConflictGraphInvariant:
    def test_graph_rejects_evidence_for_a_rid_not_conflicting(self):
        with pytest.raises(ValueError, match='mr-x'):
            SuffixConflictGraph(
                nodes=(),
                textual_edges=frozenset(),
                footprint_edges=frozenset(),
                conflicts_with_main=frozenset(),
                conflict_evidence=MappingProxyType({'mr-x': ConflictEvidence(('a',))}),
            )
