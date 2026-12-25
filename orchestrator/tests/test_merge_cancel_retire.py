"""Unit tests for ``retire_cancelled_merge_request`` (PRD merge-worktree-
lifecycle-integrity §4 C3 last row / §5 D3 — task ε).

``retire_cancelled_merge_request`` FULLY RETIRES a cancelled live merge entry
before ``merge_cancel`` returns, so an immediate resubmit gets a FRESH entry
and never coalesces onto / observes the cancelled corpse, in two steps:

  (i)   identity-guarded ``registry.release(branch, detach_waiters=True)`` —
        release only when the slot still belongs to the retiring request_id
        (a concurrent resubmit may have reclaimed the freed slot);
  (ii)  route the branch's in-flight worktree through the C1 primitive
        ``remove_merge_worktree_guarded(reason='merge_cancel_retire')`` and
        emit ``worktree_reaped``.

The terminal ``'abandoned'`` outcome is not the retirement's business: the
cancel's ``_on_finalized`` done-callback publishes it as the durable
``merge_finalized`` row.

``retire_cancelled_merge_request`` is imported LOCALLY inside each test so the
not-yet-defined symbol never breaks collection during RED (step-3 → step-4).
"""

from __future__ import annotations

import asyncio
import shutil
from pathlib import Path

import pytest

from orchestrator.merge_lane.types import InFlightMergeRegistry

pytestmark = pytest.mark.medium


class _RetireSpy:
    """git_ops spy for retirement tests.

    ``find_inflight_merge_worktree`` returns the planted scratch path only
    WHILE it still exists on disk, so a post-removal re-scan finds nothing
    (mirrors the disk-scan/removal surface of the C3
    ``test_merge_queue_c3_submit_identity._ScratchSpy``).
    ``remove_merge_worktree_guarded`` records ``(path, reason)`` and deletes
    the dir, returning the ``'removed'`` outcome.
    """

    def __init__(self, scratch: Path | None) -> None:
        self._scratch = scratch
        self.removed: list[tuple[Path, str]] = []
        self.find_calls = 0

    async def find_inflight_merge_worktree(self, branch: str) -> Path | None:
        self.find_calls += 1
        if self._scratch is not None and self._scratch.exists():
            return self._scratch
        return None

    async def remove_merge_worktree_guarded(self, path: Path, *, reason: str) -> str:
        self.removed.append((path, reason))
        if path.exists():
            shutil.rmtree(path)
        return 'removed'


def _plant_worktree(tmp_path: Path, name: str) -> Path:
    wt = tmp_path / name
    wt.mkdir()
    (wt / '.git').write_text('gitdir: elsewhere\n')
    return wt


class TestRetireCancelledMergeRequest:
    """Behavior of the orchestrator-owned retirement helper."""

    @pytest.mark.asyncio
    async def test_basic_release_and_worktree_removal(self, tmp_path: Path) -> None:
        """(a) release the slot and remove the worktree via C1."""
        from orchestrator.merge_lane.worker import retire_cancelled_merge_request

        registry = InFlightMergeRegistry()
        fut = asyncio.get_running_loop().create_future()
        registry.acquire('B', 'T', fut, request_id='mr-a', snapshot_tip='sha-a')
        wt = _plant_worktree(tmp_path, 'merge-B')
        spy = _RetireSpy(wt)

        outcome = await retire_cancelled_merge_request(
            request_id='mr-a', branch='B', task_id='T',
            registry=registry, git_ops=spy, event_store=None,
        )

        assert registry.is_inflight('B') is False
        assert spy.removed == [(wt, 'merge_cancel_retire')]
        assert not wt.exists()
        assert outcome == 'removed'

    @pytest.mark.asyncio
    async def test_identity_guard_does_not_drop_fresh_slot(self, tmp_path: Path) -> None:
        """(c) a slot reclaimed by a DIFFERENT request_id must NOT be released."""
        from orchestrator.merge_lane.worker import retire_cancelled_merge_request

        registry = InFlightMergeRegistry()
        fut_a = asyncio.get_running_loop().create_future()
        registry.acquire('B', 'T', fut_a, request_id='mr-a', snapshot_tip='sha-a')
        # An immediate resubmit reclaims the freed branch slot for a new id.
        registry.release('B', detach_waiters=True)  # cancels fut_a
        fut_other = asyncio.get_running_loop().create_future()
        registry.acquire('B', 'T2', fut_other, request_id='mr-other', snapshot_tip='sha-o')

        await retire_cancelled_merge_request(
            request_id='mr-a', branch='B', task_id='T',
            registry=registry, git_ops=None, event_store=None,
        )

        entry = registry.entry('B')
        assert entry is not None
        assert entry.request_id == 'mr-other'  # fresh slot preserved
        assert not fut_other.done()  # its future was NOT cancelled
        fut_other.cancel()  # cleanup

    @pytest.mark.asyncio
    async def test_none_guards_degrade_to_noop(self, tmp_path: Path) -> None:
        """(d) git_ops=None / registry=None never raise."""
        from orchestrator.merge_lane.worker import retire_cancelled_merge_request

        outcome = await retire_cancelled_merge_request(
            request_id='mr-a', branch='B', task_id='T',
            registry=None, git_ops=None, event_store=None,
        )
        assert outcome is None

    @pytest.mark.asyncio
    async def test_branch_none_skips_worktree_scan(
        self, tmp_path: Path,
    ) -> None:
        """(d2) branch=None: both retirement steps are skipped; no worktree scan."""
        from orchestrator.merge_lane.worker import retire_cancelled_merge_request

        registry = InFlightMergeRegistry()
        spy = _RetireSpy(_plant_worktree(tmp_path, 'merge-orphan'))

        outcome = await retire_cancelled_merge_request(
            request_id='mr-a', branch=None, task_id=None,
            registry=registry, git_ops=spy, event_store=None,
        )

        assert outcome is None
        assert spy.find_calls == 0  # no branch -> no worktree scan
