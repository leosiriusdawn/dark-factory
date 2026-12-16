"""The own-work review key of a stacked branch (plans/start-on-queued-work-prd.md section 14, open question 3).

A passing review of a stacked branch's own work stands across a clean replay
onto another base: the key is the verbatim patch-id of the diff from the
branch's recorded stack base to HEAD, so it is the same after the replay
and changes with the own work.  A branch with no record has no key.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _stacked_repo import (
    add_worktree,
    commit_files,
    fail_git_calls_starting,
    ledger_of,
    make_repo,
    rev_parse,
)

from orchestrator.branch_stack import (
    BaseEdge,
    EdgeKind,
    StackBaseLedger,
    StackBaseRead,
    StackRecordState,
    restack_own_delta,
)
from orchestrator.git_ops import GitOps, _run
from orchestrator.review_own_delta import StackBaseReader, own_delta_review_key
from orchestrator.stack_base_builder import BaseTip, BuiltBase, build_base

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


async def _base_on_holder(git_ops: GitOps, holder_tip: str) -> str:
    built = await build_base(
        _run, git_ops.project_root, main='main',
        tips=[BaseTip(BaseEdge('H', holder_tip, EdgeKind.LOCK), 1.0)],
    )
    assert isinstance(built, BuiltBase), built
    return built.commit


class _Scene:
    def __init__(self, git_ops: GitOps, worktree: Path, base: str, holder_tip: str) -> None:
        self.git_ops = git_ops
        self.worktree = worktree
        self.base = base
        self.holder_tip = holder_tip

    @property
    def ledger(self) -> StackBaseLedger:
        return ledger_of(self.git_ops)

    async def key(self, *, ledger: StackBaseReader | None = None, branch: str = 'task/N') -> str | None:
        return await own_delta_review_key(_run, self.worktree, ledger=ledger or self.ledger, branch=branch)


async def _stacked(tmp_path: Path) -> _Scene:
    """task/N, recorded on a base B1 of main plus holder H's tip, with one own commit."""
    git_ops = await make_repo(tmp_path / 'repo')
    holder = await add_worktree(git_ops, 'H', 'main')
    holder_tip = await commit_files(holder, {'h.txt': 'h\n'}, 'H: work')
    base = await _base_on_holder(git_ops, holder_tip)
    worktree = await add_worktree(git_ops, 'N', base)
    await ledger_of(git_ops).record('task/N', base)
    await commit_files(worktree, {'n.txt': 'n\n'}, 'N: own work')
    return _Scene(git_ops, worktree, base, holder_tip)


class _UnreadableLedger:
    async def read(self, full_branch: str) -> StackBaseRead:
        return StackBaseRead(StackRecordState.UNREADABLE, detail='ledger down')


class TestOwnDeltaReviewKey:
    async def test_a_recorded_branch_with_own_work_has_a_key(self, tmp_path: Path) -> None:
        scene = await _stacked(tmp_path)

        key = await scene.key()

        assert key is not None and key.startswith('own-delta:')

    async def test_a_clean_replay_onto_a_new_base_keeps_the_key(self, tmp_path: Path) -> None:
        scene = await _stacked(tmp_path)
        before = await scene.key()
        await commit_files(scene.git_ops.project_root, {'m.txt': 'm\n'}, 'main moves')
        new_base = await _base_on_holder(scene.git_ops, scene.holder_tip)
        assert new_base != scene.base

        restacked = await restack_own_delta(
            _run, scene.worktree, ledger=scene.ledger, branch='task/N', onto=new_base,
            record=await scene.ledger.read('task/N'), upstream=scene.base,
        )

        assert (await scene.ledger.read('task/N')).base == new_base, restacked
        assert await rev_parse(scene.worktree, 'HEAD^') == new_base
        assert await scene.key() == before

    async def test_more_own_work_changes_the_key(self, tmp_path: Path) -> None:
        scene = await _stacked(tmp_path)
        before = await scene.key()

        await commit_files(scene.worktree, {'n2.txt': 'more\n'}, 'N: more own work')

        after = await scene.key()
        assert after is not None and after != before

    async def test_a_re_indent_alone_changes_the_key(self, tmp_path: Path) -> None:
        # Indentation is semantic in Python: a whitespace-blind key would let
        # an earlier PASS stand for code the reviewer never saw.
        scene = await _stacked(tmp_path)
        await commit_files(scene.worktree, {'p.py': 'if x:\n    a()\nb()\n'}, 'N: p.py')
        before = await scene.key()

        await commit_files(scene.worktree, {'p.py': 'if x:\n    a()\n    b()\n'}, 'N: re-indent')

        after = await scene.key()
        assert after is not None and after != before

    async def test_a_branch_with_no_record_has_no_key(self, tmp_path: Path) -> None:
        scene = await _stacked(tmp_path)

        assert await scene.key(branch='task/unrecorded') is None

    async def test_an_unreadable_record_has_no_key(self, tmp_path: Path) -> None:
        scene = await _stacked(tmp_path)

        assert await scene.key(ledger=_UnreadableLedger()) is None

    @pytest.mark.parametrize('failing', ['diff', 'patch-id'])
    async def test_a_failing_git_read_has_no_key_and_does_not_raise(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failing: str,
    ) -> None:
        scene = await _stacked(tmp_path)
        fail_git_calls_starting(monkeypatch, tmp_path / 'shim', failing)

        assert await scene.key() is None
