"""Tests for orchestrator.merge_lane.types: extracted request/outcome/item/entry

types + registries (MQ-refactor task α).

Module-existence — ``orchestrator.merge_lane.types`` exists and exports the
full closure of moved public (and internal-but-referenced) symbols.
"""

from __future__ import annotations

import dataclasses

import pytest


def test_merge_types_exports_moved_public_symbols() -> None:
    from orchestrator.merge_lane.types import (
        GroupMergeRequest,
        InflightEntry,
        InFlightMergeRegistry,
        InflightVerifyResult,
        MainHealthAutoHealRegistry,
        MergeBounceRegistry,
        MergeDispatchResult,
        MergeOutcome,
        MergeRequest,
        SoloVerifyResult,
        SpeculativeItem,
        TerminalOutcomeRecord,
        TrainCallbackFactory,
        TrainCallbacks,
        WaiterRecord,
    )

    for name, obj in {
        "GroupMergeRequest": GroupMergeRequest,
        "InflightEntry": InflightEntry,
        "InflightVerifyResult": InflightVerifyResult,
        "InFlightMergeRegistry": InFlightMergeRegistry,
        "MainHealthAutoHealRegistry": MainHealthAutoHealRegistry,
        "MergeBounceRegistry": MergeBounceRegistry,
        "MergeDispatchResult": MergeDispatchResult,
        "MergeOutcome": MergeOutcome,
        "MergeRequest": MergeRequest,
        "SoloVerifyResult": SoloVerifyResult,
        "SpeculativeItem": SpeculativeItem,
        "TerminalOutcomeRecord": TerminalOutcomeRecord,
        "TrainCallbackFactory": TrainCallbackFactory,
        "TrainCallbacks": TrainCallbacks,
        "WaiterRecord": WaiterRecord,
    }.items():
        assert obj is not None, f"{name} must not be None"


class TestQueuedBranch:
    """Unit tests for QueuedBranch.parse (PRD merge-queue-reliability-prd.md
    task mu, scope 5, DD7 — B9 boundary test, producer half).

    parse(raw, branch_prefix) is the ONLY place branch-prefix logic lives
    (parse-don't-validate): a bare id ('4778') and an already-prefixed name
    ('task/4778') both collapse to the same canonical QueuedBranch value.
    """

    def test_parse_bare_raw(self) -> None:
        """parse('4778', 'task/') -> bare_id='4778', full_name='task/4778'."""
        from orchestrator.merge_lane.types import QueuedBranch

        qb = QueuedBranch.parse('4778', 'task/')
        assert qb.bare_id == '4778'
        assert qb.full_name == 'task/4778'

    def test_parse_already_prefixed_raw(self) -> None:
        """parse('task/4778', 'task/') yields the SAME shape as the bare form."""
        from orchestrator.merge_lane.types import QueuedBranch

        qb = QueuedBranch.parse('task/4778', 'task/')
        assert qb.bare_id == '4778'
        assert qb.full_name == 'task/4778'

    def test_bare_and_prefixed_raw_compare_equal(self) -> None:
        """Mixed input shape collapses to one canonical value (value equality)."""
        from orchestrator.merge_lane.types import QueuedBranch

        assert QueuedBranch.parse('4778', 'task/') == QueuedBranch.parse('task/4778', 'task/')

    def test_parse_is_idempotent_round_trip(self) -> None:
        """Re-parsing either derived field reproduces the same QueuedBranch."""
        from orchestrator.merge_lane.types import QueuedBranch

        qb = QueuedBranch.parse('4778', 'task/')
        assert QueuedBranch.parse(qb.full_name, 'task/') == qb
        assert QueuedBranch.parse(qb.bare_id, 'task/') == qb

    def test_parse_empty_prefix_is_noop(self) -> None:
        """An empty branch_prefix leaves bare_id and full_name identical."""
        from orchestrator.merge_lane.types import QueuedBranch

        qb = QueuedBranch.parse('4778', '')
        assert qb.bare_id == '4778'
        assert qb.full_name == '4778'

    def test_incoherent_pair_raises_value_error(self) -> None:
        """A hand-built (bare_id, full_name) pair that doesn't cohere is rejected.

        parse() never produces this shape — full_name always ends with
        bare_id — so this only trips on a direct, bypassing-parse
        construction. Realizes "mixed shape unrepresentable" (PRD DD7).
        """
        from orchestrator.merge_lane.types import QueuedBranch

        with pytest.raises(ValueError):
            QueuedBranch(bare_id='4778', full_name='wrong/9999')

    def test_parse_result_is_frozen(self) -> None:
        """A QueuedBranch produced by parse is immutable."""
        from orchestrator.merge_lane.types import QueuedBranch

        qb = QueuedBranch.parse('4778', 'task/')
        with pytest.raises(dataclasses.FrozenInstanceError):
            qb.bare_id = 'x'  # type: ignore[misc]

    @pytest.mark.parametrize(
        'ref', ['docs/fallback-soundness-evidence', '_solo-b2', 'prd/foo'],
    )
    def test_of_ref_names_a_non_task_ref_as_is(self, ref: str) -> None:
        """of_ref on a ref outside the prefix namespace keeps it as the full name and the bare id."""
        from orchestrator.merge_lane.types import QueuedBranch

        qb = QueuedBranch.of_ref(ref, 'task/')
        assert qb.full_name == ref
        assert qb.bare_id == ref

    def test_of_ref_on_a_task_ref_equals_parse(self) -> None:
        """A task ref keeps parse()'s canonical value, so its bookkeeping key is unchanged."""
        from orchestrator.merge_lane.types import QueuedBranch

        assert QueuedBranch.of_ref('task/4778', 'task/') == QueuedBranch.parse('4778', 'task/')

    def test_of_ref_round_trips_the_full_name(self) -> None:
        """of_ref(qb.full_name) reproduces qb for a task branch and a non-task branch."""
        from orchestrator.merge_lane.types import QueuedBranch

        task_branch = QueuedBranch.parse('4778', 'task/')
        non_task_branch = QueuedBranch.of_ref('prd/foo', 'task/')
        assert QueuedBranch.of_ref(task_branch.full_name, 'task/') == task_branch
        assert QueuedBranch.of_ref(non_task_branch.full_name, 'task/') == non_task_branch

    def test_of_ref_empty_prefix_equals_parse(self) -> None:
        """An empty branch_prefix gives the same value as parse()."""
        from orchestrator.merge_lane.types import QueuedBranch

        assert QueuedBranch.of_ref('4778', '') == QueuedBranch.parse('4778', '')

    def test_of_ref_of_the_bare_prefix_raises(self) -> None:
        """The prefix alone strips to an empty bare id, which the existing guard refuses."""
        from orchestrator.merge_lane.types import QueuedBranch

        with pytest.raises(ValueError):
            QueuedBranch.of_ref('task/', 'task/')
