"""Tests for orchestrator/src/orchestrator/merge_lane/branch_resolution.py::resolve_queued_branch.

A submitted queued-branch name resolves to the QueuedBranch naming its real
ref: the canonical prefixed ref when it exists, else the name as-is, else the
parse() shape with no tip.
"""

from __future__ import annotations

import dataclasses

import pytest

from orchestrator.merge_lane.branch_resolution import (
    ResolvedQueuedBranch,
    resolve_queued_branch,
)
from orchestrator.merge_lane.types import QueuedBranch


class _DictRefs:
    """A branch-sha reader answering only the refs it was built with."""

    def __init__(self, refs: dict[str, str]) -> None:
        self.refs = refs

    async def resolve_branch_sha(self, branch_name: str) -> str | None:
        return self.refs.get(branch_name)


@pytest.mark.asyncio
class TestResolveQueuedBranch:
    async def test_bare_task_id_resolves_to_its_prefixed_ref(self) -> None:
        resolved = await resolve_queued_branch(
            '4778', 'task/', _DictRefs({'task/4778': 'a' * 40}),
        )
        assert resolved.branch == QueuedBranch.parse('4778', 'task/')
        assert resolved.tip == 'a' * 40

    async def test_docs_branch_resolves_as_is(self) -> None:
        name = 'docs/fallback-soundness-evidence'
        resolved = await resolve_queued_branch(name, 'task/', _DictRefs({name: 'b' * 40}))
        assert resolved.branch.full_name == name
        assert resolved.branch.bare_id == name
        assert resolved.tip == 'b' * 40

    async def test_solo_branch_resolves_as_is(self) -> None:
        resolved = await resolve_queued_branch(
            '_solo-b7', 'task/', _DictRefs({'_solo-b7': 'c' * 40}),
        )
        assert resolved.branch.full_name == '_solo-b7'
        assert resolved.tip == 'c' * 40

    async def test_prefixed_ref_wins_when_both_exist(self) -> None:
        refs = _DictRefs({'task/prd/foo': 'd' * 40, 'prd/foo': 'e' * 40})
        resolved = await resolve_queued_branch('prd/foo', 'task/', refs)
        assert resolved.branch.full_name == 'task/prd/foo'
        assert resolved.tip == 'd' * 40

    async def test_miss_keeps_the_parse_shape_with_no_tip(self) -> None:
        """An absent ref keeps today's shape, so unknown_branch handling is unchanged."""
        resolved = await resolve_queued_branch('docs/gone', 'task/', _DictRefs({}))
        assert resolved.branch == QueuedBranch.parse('docs/gone', 'task/')
        assert resolved.tip is None


class TestResolvedQueuedBranch:
    def test_is_frozen(self) -> None:
        resolved = ResolvedQueuedBranch(QueuedBranch.parse('4778', 'task/'), None)
        with pytest.raises(dataclasses.FrozenInstanceError):
            resolved.tip = 'x'  # type: ignore[misc]
