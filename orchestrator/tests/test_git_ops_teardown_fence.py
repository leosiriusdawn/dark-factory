"""No checkout is torn down while a remote attempt holds its task (remote-agent-workers-prd.md §2, §4, task 15641)."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import Path

import pytest
import pytest_asyncio
from _lane_test_helpers import add_warm_lane_scripts, make_warm_lane_repo
from _seed_script_stubs import warm_pool_git_config

from orchestrator.gate_deployment import run_captured
from orchestrator.git_ops import GitOps, WorktreeInfo
from orchestrator.quarantine_provenance import NOT_RELOCATED
from orchestrator.teardown import TeardownFence, teardown_refusal
from orchestrator.warm_lane_pool import LaneState

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

WHY = 'remote attempt 7 is unresolved'


async def _holds_42(task_id: str) -> str | None:
    return WHY if task_id == '42' else None


async def _holds_nothing(task_id: str) -> str | None:
    return None


async def _breaks(task_id: str) -> str | None:
    raise OSError('the journal is gone')


@dataclass
class _Checkout:
    """One task's checkout, with work nobody committed."""

    git_ops: GitOps
    path: Path

    @property
    def draft(self) -> Path:
        return self.path / 'draft.txt'

    async def branch_exists(self, branch: str) -> bool:
        code, _, _ = await run_captured(
            ['git', 'rev-parse', '--verify', '-q', f'refs/heads/{branch}'], cwd=self.git_ops.project_root)
        return code == 0


async def _checkout(git_ops: GitOps, task_id: str) -> _Checkout:
    made = await git_ops.create_worktree(task_id)
    assert isinstance(made, WorktreeInfo)
    checkout = _Checkout(git_ops, made.path)
    checkout.draft.write_text('not committed')
    return checkout


@pytest_asyncio.fixture
async def repo(tmp_path: Path) -> Path:
    repo = make_warm_lane_repo(tmp_path)
    await add_warm_lane_scripts(repo)
    return repo


@pytest.fixture
def cold(repo: Path) -> GitOps:
    return GitOps(warm_pool_git_config().model_copy(update={'warm_lane_pool': False}), repo)


@pytest.fixture
def warm(repo: Path) -> GitOps:
    return GitOps(warm_pool_git_config(), repo, warm_lane_pool_size=2)


@pytest.mark.parametrize('fence', [_holds_42, _breaks])
@pytest.mark.parametrize('name', ['42', 'task/42'])
class TestAFencedTask:
    async def test_keeps_its_cold_worktree(
        self, cold: GitOps, fence: TeardownFence, name: str, caplog: pytest.LogCaptureFixture,
    ) -> None:
        checkout = await _checkout(cold, '42')
        cold.teardown_fence = fence

        with caplog.at_level(logging.WARNING):
            await cold.cleanup_worktree(checkout.path, name)
            assert await cold.quarantine_worktree(checkout.path, name, 'its plan is gone') == NOT_RELOCATED

        assert checkout.draft.read_text() == 'not committed'
        assert await checkout.branch_exists('task/42')
        assert (WHY if fence is _holds_42 else 'the journal is gone') in caplog.text

    async def test_keeps_its_warm_lane(self, warm: GitOps, fence: TeardownFence, name: str) -> None:
        checkout = await _checkout(warm, '42')
        warm.teardown_fence = fence
        pool = warm.warm_lane_pool
        assert pool is not None

        await warm.cleanup_worktree(checkout.path, name)
        await warm.release_warm_lane(checkout.path, name)
        assert await warm.release_lane_for_terminal_task(name) is False

        assert (pool.state(checkout.path), pool.assignment_for('42')) == (LaneState.ASSIGNED, checkout.path)
        assert checkout.draft.read_text() == 'not committed'
        head = (checkout.path / '.git').read_text().removeprefix('gitdir: ').strip()
        assert (Path(head) / 'HEAD').read_text().strip() == 'ref: refs/heads/task/42'


@pytest.mark.parametrize('fence', [None, _holds_nothing, _holds_42])
class TestATaskNothingHolds:
    async def test_is_torn_down_as_ever_when_cold(self, cold: GitOps, fence: TeardownFence | None) -> None:
        cold.teardown_fence = fence
        cleaned, moved = await _checkout(cold, '43'), await _checkout(cold, '44')

        await cold.cleanup_worktree(cleaned.path, '43')
        outcome = await cold.quarantine_worktree(moved.path, '44', 'its plan is gone')

        assert not cleaned.path.exists()
        assert outcome.dest is not None
        assert not moved.path.exists()

    async def test_is_torn_down_as_ever_when_warm(self, warm: GitOps, fence: TeardownFence | None) -> None:
        warm.teardown_fence = fence
        pool = warm.warm_lane_pool
        assert pool is not None
        cleaned, released = await _checkout(warm, '43'), await _checkout(warm, '44')

        await warm.cleanup_worktree(cleaned.path, '43')
        assert await warm.release_lane_for_terminal_task('44') is True

        assert [pool.state(lane.path) for lane in (cleaned, released)] == [LaneState.FREE, LaneState.FREE]


async def test_a_fence_that_breaks_refuses() -> None:
    assert await teardown_refusal(None, '42') is None
    assert await teardown_refusal(_holds_nothing, '42') is None
    assert await teardown_refusal(_holds_42, '42') == WHY
    refusal = await teardown_refusal(_breaks, '42')
    assert refusal is not None
    assert 'the journal is gone' in refusal
