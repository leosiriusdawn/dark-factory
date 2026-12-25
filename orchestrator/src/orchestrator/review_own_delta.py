"""The own-work review key of a stacked branch.

The rule (``plans/start-on-queued-work-prd.md`` section 14, open question 3,
decided in task 12591, T7): a passing review of a stacked branch's own work
stands across a clean replay onto another base.  A task started on queued
work is replayed onto a new base at a later start and at merge entry; the
replay changes the HEAD tree (the base moved under it), so the task-2749
tree-hash verdict cache misses, yet the work the reviewer judged is the same.
Reviewing it again would spend a reviewer on nothing new.

So the key here is the verbatim patch-id of ``git diff <recorded stack base>
HEAD``: the branch's own delta, independent of the base it sits on.  A clean
replay reproduces the same hunks and the same key: patch-id ignores hunk line
numbers.  A changed own delta (a new commit, a resolved conflict) gives
another key and is reviewed again: that is "the task's result argues
otherwise".  The patch-id is ``--verbatim``, not ``--stable``, because
``--stable`` ignores whitespace and indentation is semantic in Python and
YAML: a re-indent made after a passing review must be reviewed again.

The key exists only while the branch has a stack-base record
(:class:`orchestrator.branch_stack.StackBaseLedger`).  A branch with no
record, an unreadable record, an empty own delta or any git failure has no
key (``None``), and its review is decided exactly as before, by the tree hash
alone.  A failure is logged at WARNING; nothing here raises.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Protocol

from orchestrator.branch_stack import StackBaseRead, StackRecordState

logger = logging.getLogger(__name__)

OWN_DELTA_KEY_PREFIX = 'own-delta:'


class StackBaseReader(Protocol):
    async def read(self, full_branch: str) -> StackBaseRead: ...


class _InputRunner(Protocol):
    async def __call__(
        self, cmd: list[str], cwd: Path | None = None, *, input_text: str | None = None,
    ) -> tuple[int, str, str]: ...


async def own_delta_review_key(
    run: _InputRunner, worktree: Path, *, ledger: StackBaseReader, branch: str,
) -> str | None:
    """``own-delta:<patch-id>`` of *branch*'s own work in *worktree*, or None.

    *run* is the ``(cmd, cwd, *, input_text) -> (rc, out, err)`` runner of
    :func:`orchestrator.git_run.run_in_worktree_triple`; it pipes the diff into ``git patch-id``.
    """
    try:
        return await _key(run, worktree, ledger=ledger, branch=branch)
    except Exception:
        logger.warning(
            'own-delta review key of %s in %s failed; reviewing by tree hash alone',
            branch, worktree, exc_info=True,
        )
        return None


async def _key(
    run: _InputRunner, worktree: Path, *, ledger: StackBaseReader, branch: str,
) -> str | None:
    record = await ledger.read(branch)
    if record.state is StackRecordState.UNREADABLE:
        logger.warning(
            'stack-base record of %s is unreadable (%s); no own-delta review key',
            branch, record.detail,
        )
        return None
    if record.state is not StackRecordState.RECORDED or record.base is None:
        return None
    rc, diff, err = await run(
        ['git', 'diff', '--full-index', '--no-color', record.base, 'HEAD'], cwd=worktree,
    )
    if rc != 0:
        logger.warning(
            'git diff %s HEAD in %s failed (rc=%d): %s; no own-delta review key',
            record.base, worktree, rc, err.strip(),
        )
        return None
    if not diff.strip():
        return None
    rc, out, err = await run(['git', 'patch-id', '--verbatim'], cwd=worktree, input_text=diff)
    if rc != 0:
        logger.warning(
            'git patch-id in %s failed (rc=%d): %s; no own-delta review key',
            worktree, rc, err.strip(),
        )
        return None
    fields = out.split()
    if not fields:
        return None
    return f'{OWN_DELTA_KEY_PREFIX}{fields[0]}'
