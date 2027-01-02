"""Tests for orchestrator.merge_lane.types: extracted request/outcome/item/entry

types + registries (MQ-refactor task α).

Module-existence — ``orchestrator.merge_lane.types`` exists and exports the
full closure of moved public (and internal-but-referenced) symbols.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from orchestrator.merge_lane.types import MergeOutcome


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


class TestRestsOnBase:
    """``rests_on_base`` names the items INV-3 judges by their base (task 7250).

    A real merge always does. A decided item does only when it is a conflict
    decided on a speculative base: main never dies under a conflict decided
    against it, and an already-merged verdict holds whatever that base's owner
    later does. A speculative ``blocked`` is left out although a merge-screen
    bounce or a drop-guard block also depends on its base.
    """

    @pytest.mark.parametrize('speculative', [False, True], ids=['on-main', 'speculative'])
    def test_a_real_merge_rests_on_its_base(self, speculative: bool) -> None:
        from orchestrator.git_ops import MergeResult
        from orchestrator.merge_lane.types import RealMergeItem, rests_on_base

        item = RealMergeItem(
            request=MagicMock(),
            merge_result=MergeResult(success=True, merge_commit='deadbeef'),
            merge_wt=Path('/fake/merge-wt'),
            base_sha='aabbccdd',
            speculative=speculative,
        )

        assert rests_on_base(item) is True

    @pytest.mark.parametrize(
        ('speculative', 'outcome', 'rests'),
        [
            (True, MergeOutcome('conflict'), True),
            (False, MergeOutcome('conflict'), False),
            (True, MergeOutcome('already_merged'), False),
            (True, MergeOutcome('blocked'), False),
        ],
        ids=[
            'speculative-conflict',
            'conflict-on-main',
            'speculative-already-merged',
            'speculative-blocked',
        ],
    )
    def test_a_decided_item_rests_on_its_base_only_as_a_speculative_conflict(
        self, speculative: bool, outcome: MergeOutcome, rests: bool,
    ) -> None:
        from orchestrator.merge_lane.types import DecidedItem, rests_on_base

        item = DecidedItem(
            request=MagicMock(),
            immediate_outcome=outcome,
            base_sha='aabbccdd',
            speculative=speculative,
        )

        assert rests_on_base(item) is rests
