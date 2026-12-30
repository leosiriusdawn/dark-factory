"""Tests for shared.branch_names — the queued-branch prefix rule and its ref probe order.

Locks the "prepend branch_prefix unless branch already starts with it"
shape-normalization rule, its inverse (the bare id a queued branch is keyed
by), and the order in which a submitted name's candidate refs are probed. It also covers the
QueuedBranch value type (parse/of_ref and its coherence guard).
"""

from __future__ import annotations

import dataclasses

import pytest

from shared.branch_names import (
    QueuedBranch,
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


class TestQueuedBranch:
    """Unit tests for QueuedBranch.parse (PRD merge-queue-reliability-prd.md
    task mu, scope 5, DD7 — B9 boundary test, producer half).

    parse(raw, branch_prefix) is the ONLY place branch-prefix logic lives
    (parse-don't-validate): a bare id ('4778') and an already-prefixed name
    ('task/4778') both collapse to the same canonical QueuedBranch value.
    """

    def test_parse_bare_raw(self) -> None:
        """parse('4778', 'task/') -> bare_id='4778', full_name='task/4778'."""
        qb = QueuedBranch.parse('4778', 'task/')
        assert qb.bare_id == '4778'
        assert qb.full_name == 'task/4778'

    def test_parse_already_prefixed_raw(self) -> None:
        """parse('task/4778', 'task/') yields the SAME shape as the bare form."""
        qb = QueuedBranch.parse('task/4778', 'task/')
        assert qb.bare_id == '4778'
        assert qb.full_name == 'task/4778'

    def test_bare_and_prefixed_raw_compare_equal(self) -> None:
        """Mixed input shape collapses to one canonical value (value equality)."""
        assert QueuedBranch.parse('4778', 'task/') == QueuedBranch.parse('task/4778', 'task/')

    def test_parse_is_idempotent_round_trip(self) -> None:
        """Re-parsing either derived field reproduces the same QueuedBranch."""
        qb = QueuedBranch.parse('4778', 'task/')
        assert QueuedBranch.parse(qb.full_name, 'task/') == qb
        assert QueuedBranch.parse(qb.bare_id, 'task/') == qb

    def test_parse_empty_prefix_is_noop(self) -> None:
        """An empty branch_prefix leaves bare_id and full_name identical."""
        qb = QueuedBranch.parse('4778', '')
        assert qb.bare_id == '4778'
        assert qb.full_name == '4778'

    def test_incoherent_pair_raises_value_error(self) -> None:
        """A hand-built (bare_id, full_name) pair that doesn't cohere is rejected.

        parse() never produces this shape — full_name always ends with
        bare_id — so this only trips on a direct, bypassing-parse
        construction. Realizes "mixed shape unrepresentable" (PRD DD7).
        """
        with pytest.raises(ValueError):
            QueuedBranch(bare_id='4778', full_name='wrong/9999')

    def test_parse_result_is_frozen(self) -> None:
        """A QueuedBranch produced by parse is immutable."""
        qb = QueuedBranch.parse('4778', 'task/')
        with pytest.raises(dataclasses.FrozenInstanceError):
            qb.bare_id = 'x'  # type: ignore[misc]

    @pytest.mark.parametrize(
        'ref', ['docs/fallback-soundness-evidence', '_solo-b2', 'prd/foo'],
    )
    def test_of_ref_names_a_non_task_ref_as_is(self, ref: str) -> None:
        """of_ref on a ref outside the prefix namespace keeps it as the full name and the bare id."""
        qb = QueuedBranch.of_ref(ref, 'task/')
        assert qb.full_name == ref
        assert qb.bare_id == ref

    def test_of_ref_on_a_task_ref_equals_parse(self) -> None:
        """A task ref keeps parse()'s canonical value, so its bookkeeping key is unchanged."""
        assert QueuedBranch.of_ref('task/4778', 'task/') == QueuedBranch.parse('4778', 'task/')

    def test_of_ref_round_trips_the_full_name(self) -> None:
        """of_ref(qb.full_name) reproduces qb for a task branch and a non-task branch."""
        task_branch = QueuedBranch.parse('4778', 'task/')
        non_task_branch = QueuedBranch.of_ref('prd/foo', 'task/')
        assert QueuedBranch.of_ref(task_branch.full_name, 'task/') == task_branch
        assert QueuedBranch.of_ref(non_task_branch.full_name, 'task/') == non_task_branch

    def test_of_ref_empty_prefix_equals_parse(self) -> None:
        """An empty branch_prefix gives the same value as parse()."""
        assert QueuedBranch.of_ref('4778', '') == QueuedBranch.parse('4778', '')

    def test_of_ref_of_the_bare_prefix_raises(self) -> None:
        """The prefix alone strips to an empty bare id, which the existing guard refuses."""
        with pytest.raises(ValueError):
            QueuedBranch.of_ref('task/', 'task/')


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
