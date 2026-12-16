"""What _run_merge_phase counts against max_merge_retries.

A steward-resolved REQUEUED is one of max_merge_retries, and the merge phase
blocks with 'Merge retries exhausted after steward resolutions' once they are
spent. A backstop REQUEUED (the lane refused the branch as built on unlanded
work) is not counted. The end-to-end backstop scenarios live in
test_workflow_settle_on_queued_work.py::TestRow32TheBackstop.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from _workflow_helpers import _make

from orchestrator.workflow import TaskWorkflow, WorkflowOutcome

pytestmark = pytest.mark.asyncio

EXHAUSTED = 'Merge retries exhausted after steward resolutions'
STACKED = 'stacked on an unlanded base: scripted'


def _merge_phase_with_attempts(
    wf: TaskWorkflow, monkeypatch: pytest.MonkeyPatch, refusals: list[str | None],
) -> tuple[list[int], AsyncMock]:
    """Every attempt returns REQUEUED; attempt i is a backstop refusal when refusals[i] is set.

    Returns the list that records each attempt and the _mark_blocked stand-in.
    """
    attempts: list[int] = []

    async def attempt(_branch: str, _replay: object) -> WorkflowOutcome:
        wf._backstop_refusal = refusals[len(attempts)] if len(attempts) < len(refusals) else None
        attempts.append(len(attempts))
        return WorkflowOutcome.REQUEUED

    async def fake_run(_cmd: list[str], **_kwargs: object) -> tuple[int, str, str]:
        return 0, 'branch_head_sha\n', ''

    monkeypatch.setattr('orchestrator.workflow._run', fake_run)
    wf.plan = {'files': ['a.py']}
    wf.event_store = None
    wf._maybe_defer_as_train_member = AsyncMock(return_value=None)  # type: ignore[method-assign]
    wf._enter_phase = MagicMock()  # type: ignore[method-assign]
    wf._read_settle_entry = AsyncMock(return_value=SimpleNamespace(applies=False))  # type: ignore[method-assign]
    wf._stamp_merge_phase_entered = AsyncMock(return_value=None)  # type: ignore[method-assign]
    wf._check_scope_invariant = AsyncMock()  # type: ignore[method-assign]
    wf._check_escalations = MagicMock(return_value=[])  # type: ignore[method-assign]
    wf._settle_unmergeable_branch = AsyncMock(return_value=None)  # type: ignore[method-assign]
    wf._recover_before_merge = AsyncMock(return_value=None)  # type: ignore[method-assign]
    wf._merge_attempt = attempt  # type: ignore[method-assign]
    blocked = AsyncMock(return_value=WorkflowOutcome.BLOCKED)
    wf._mark_blocked = blocked  # type: ignore[method-assign]
    return attempts, blocked


async def test_steward_resolved_requeues_are_counted_and_exhaust_the_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    f = _make(worktree=tmp_path / 'wt', project_root=tmp_path, branch_on_main=False)
    f.wf.config.max_merge_retries = 2
    attempts, blocked = _merge_phase_with_attempts(f.wf, monkeypatch, [])

    outcome = await f.wf._run_merge_phase('task/50')

    assert outcome == WorkflowOutcome.BLOCKED
    assert len(attempts) == 2
    blocked.assert_awaited_once_with(EXHAUSTED)


async def test_one_backstop_refusal_is_not_counted_so_the_retries_take_one_more_submission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    f = _make(worktree=tmp_path / 'wt', project_root=tmp_path, branch_on_main=False)
    f.wf.config.max_merge_retries = 2
    attempts, blocked = _merge_phase_with_attempts(f.wf, monkeypatch, [STACKED])

    outcome = await f.wf._run_merge_phase('task/50')

    assert outcome == WorkflowOutcome.BLOCKED
    assert len(attempts) == 3
    blocked.assert_awaited_once_with(EXHAUSTED)


async def test_a_second_backstop_refusal_blocks_naming_it_before_the_retries_are_spent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    f = _make(worktree=tmp_path / 'wt', project_root=tmp_path, branch_on_main=False)
    f.wf.config.max_merge_retries = 2
    attempts, blocked = _merge_phase_with_attempts(f.wf, monkeypatch, [STACKED, STACKED])

    outcome = await f.wf._run_merge_phase('task/50')

    assert outcome == WorkflowOutcome.BLOCKED
    assert len(attempts) == 2
    assert blocked.await_args is not None
    [reason] = blocked.await_args.args
    assert STACKED in reason and EXHAUSTED not in reason
