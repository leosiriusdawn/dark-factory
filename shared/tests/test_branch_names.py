"""Tests for shared.branch_names — the queued-branch prefix rule and its ref probe order.

Locks the "prepend branch_prefix unless branch already starts with it"
shape-normalization rule shared by orchestrator's ``recover_pending_merges``
(merge_queue_store.py), ``QueuedBranch.parse`` (merge_types.py), and
escalation's merge_status/merge_request handlers (server.py) — the single
source of truth so the "is this branch name already prefixed?" rule is not
duplicated with divergent fidelity across packages.
"""

from __future__ import annotations

import pytest

from shared.branch_names import (
    QueuedRef,
    bare_queued_branch_id,
    canonical_queued_branch_name,
    queued_branch_ref_candidates,
    resolve_queued_ref,
)


class TestCanonicalQueuedBranchName:
    @pytest.mark.parametrize(
        'branch, branch_prefix, expected',
        [
            # Bare branch name gets the prefix prepended.
            ('x', 'task/', 'task/x'),
            # Already-prefixed: NO double prefix — this is the bug guard.
            ('task/x', 'task/', 'task/x'),
            # Acceptance-(a) pair: bare and pre-prefixed inputs converge on
            # the same canonical ref.
            ('123', 'task/', 'task/123'),
            ('task/123', 'task/', 'task/123'),
            # Empty prefix leaves the branch unchanged.
            ('x', '', 'x'),
        ],
    )
    def test_canonical_shape(
        self, branch: str, branch_prefix: str, expected: str
    ) -> None:
        """canonical_queued_branch_name prepends branch_prefix unless already present."""
        assert canonical_queued_branch_name(branch, branch_prefix) == expected


class TestBareQueuedBranchId:
    @pytest.mark.parametrize(
        'branch, branch_prefix, expected',
        [
            ('task/123', 'task/', '123'),
            ('123', 'task/', '123'),
            ('feature/x', 'task/', 'feature/x'),
            ('task/x', '', 'task/x'),
        ],
    )
    def test_bare_shape(
        self, branch: str, branch_prefix: str, expected: str
    ) -> None:
        """bare_queued_branch_id strips branch_prefix when present and leaves any other name as is."""
        assert bare_queued_branch_id(branch, branch_prefix) == expected

    @pytest.mark.parametrize('branch', ['123', 'task/123', 'feature/x'])
    def test_round_trips_through_the_canonical_name(self, branch: str) -> None:
        """The bare id and the full ref name the same queued branch."""
        prefix = 'task/'
        assert canonical_queued_branch_name(
            bare_queued_branch_id(branch, prefix), prefix
        ) == canonical_queued_branch_name(branch, prefix)


class TestQueuedBranchRefCandidates:
    @pytest.mark.parametrize(
        'branch, branch_prefix, expected',
        [
            # A bare id: the prefixed ref first, then the name as-is.
            ('4778', 'task/', ('task/4778', '4778')),
            # Already prefixed: one candidate, no 'task/task/4778' probe.
            ('task/4778', 'task/', ('task/4778',)),
            # A non-task branch: its real ref is the as-is candidate.
            ('docs/x', 'task/', ('task/docs/x', 'docs/x')),
            ('_solo-b2', 'task/', ('task/_solo-b2', '_solo-b2')),
            # Empty prefix: the canonical name is the name itself.
            ('4778', '', ('4778',)),
        ],
    )
    def test_candidates(
        self, branch: str, branch_prefix: str, expected: tuple[str, ...]
    ) -> None:
        """The canonical name is probed first, then the name as-is when it differs."""
        assert queued_branch_ref_candidates(branch, branch_prefix) == expected


class _DictShaReader:
    """Answers a sha for the names in *refs* and records every name asked."""

    def __init__(self, refs: dict[str, str]) -> None:
        self.refs = refs
        self.asked: list[str] = []

    async def __call__(self, name: str) -> str | None:
        self.asked.append(name)
        return self.refs.get(name)


class TestResolveQueuedRef:
    async def test_bare_id_resolves_its_prefixed_ref_in_one_probe(self) -> None:
        reader = _DictShaReader({'task/4778': 'a' * 40})
        found = await resolve_queued_ref('4778', 'task/', reader)
        assert found == QueuedRef(ref='task/4778', sha='a' * 40)
        assert reader.asked == ['task/4778']

    async def test_non_task_name_resolves_as_is(self) -> None:
        reader = _DictShaReader({'docs/x': 'b' * 40})
        found = await resolve_queued_ref('docs/x', 'task/', reader)
        assert found == QueuedRef(ref='docs/x', sha='b' * 40)
        assert reader.asked == ['task/docs/x', 'docs/x']

    async def test_prefixed_ref_wins_when_both_exist(self) -> None:
        reader = _DictShaReader({'task/prd/foo': 'c' * 40, 'prd/foo': 'd' * 40})
        found = await resolve_queued_ref('prd/foo', 'task/', reader)
        assert found == QueuedRef(ref='task/prd/foo', sha='c' * 40)
        assert reader.asked == ['task/prd/foo']

    async def test_already_prefixed_input_probes_only_itself(self) -> None:
        reader = _DictShaReader({})
        found = await resolve_queued_ref('task/4778', 'task/', reader)
        assert found == QueuedRef(ref='task/4778', sha=None)
        assert reader.asked == ['task/4778']

    async def test_miss_returns_the_canonical_name_with_no_sha(self) -> None:
        reader = _DictShaReader({})
        found = await resolve_queued_ref('docs/x', 'task/', reader)
        assert found == QueuedRef(ref='task/docs/x', sha=None)
        assert reader.asked == ['task/docs/x', 'docs/x']

    async def test_reader_exception_propagates(self) -> None:
        """Callers own fail-open: the resolver does not swallow a reader failure."""

        async def boom(name: str) -> str | None:
            raise RuntimeError(f'git failed for {name}')

        with pytest.raises(RuntimeError, match='git failed for task/4778'):
            await resolve_queued_ref('4778', 'task/', boom)
