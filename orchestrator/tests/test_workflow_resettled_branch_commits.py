"""The resettled adjudicator's prompt carries the task branch's own commits (task 14135).

A tool-less adjudicator cannot run ``git log``; the one load-bearing input its
Bash calls ever fetched was the task branch's commit subjects. The worktree is
a real git checkout in the task 5695 shape (``_merged_in_branch``), so the
commits come through ``TaskWorkflow._adjudicate_resettled``'s real own-work
detection rather than a stubbed internal.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from _merged_in_branch import branch_with_main_merged_in, git
from _workflow_helpers import _make, _make_git_ops

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_AMEND_SUBJECT = 'amend: name the parity fixture and both guards for finding_key'
_WIP_SUBJECT = 'chore: save WIP before rebase'


def _issue(description: str) -> dict:
    return {
        'severity': 'suggestion', 'location': 'src/foo.py:1', 'category': 'coverage',
        'description': description, 'suggested_fix': f'fix for {description}',
    }


async def _adjudication_prompt(tmp_path: Path) -> tuple[str, str]:
    """Run _adjudicate_resettled over a real branch; return (prompt, amend sha)."""
    merged = branch_with_main_merged_in(tmp_path, base_files={'.gitignore': '.task/\n'})
    (merged.worktree / 'a.py').write_text('a = 3\n')
    git(merged.worktree, 'commit', '-q', '-am', _AMEND_SUBJECT)
    amend_sha = git(merged.worktree, 'rev-parse', 'HEAD')
    (merged.worktree / 'a.py').write_text('a = 4\n')
    git(merged.worktree, 'commit', '-q', '-am', _WIP_SUBJECT)

    f = _make(worktree=merged.worktree, project_root=merged.repo)
    f.wf.git_ops = _make_git_ops(merged.repo)
    f.artifacts.update_base_commit(merged.creation_sha)
    f.wf._invoke = AsyncMock(return_value=SimpleNamespace(
        success=True, timed_out=False,
        structured_output={'decisions': [{'index': 0, 'decision': 'not_settled'}]},
    ))

    await f.wf._adjudicate_resettled([_issue('a')], [_issue('p')])

    assert f.wf._invoke.await_args is not None, 'adjudicator never invoked'
    return await f.wf._invoke.await_args.args[1](), amend_sha


async def test_the_prompt_carries_the_branch_s_own_commits(tmp_path: Path) -> None:
    prompt, amend_sha = await _adjudication_prompt(tmp_path)

    assert f'{amend_sha[:12]} {_AMEND_SUBJECT}' in prompt
    assert 'task work' in prompt
    assert 'main advances' not in prompt


async def test_the_harness_wip_safety_commits_are_left_out(tmp_path: Path) -> None:
    """A WIP safety commit's subject says nothing about whether a prior
    suggestion was applied, so it only dilutes the amend subjects."""
    prompt, _ = await _adjudication_prompt(tmp_path)

    assert _WIP_SUBJECT not in prompt
