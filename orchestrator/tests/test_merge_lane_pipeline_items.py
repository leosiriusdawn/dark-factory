"""``merge_lane/pipeline_items.py``: the shapes the merge pipeline's item model admits.

A merged item and a decided one are separate classes joined by the
``SpeculativeItem`` union, so a field of the wrong variant is a TypeError at
construction.  The cross-field rules a class cannot express that way are
``__post_init__`` refusals.  Requests are mocks: nothing here needs a git
repository or an event loop.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from orchestrator.git_ops import MergeResult
from orchestrator.merge_lane import worker
from orchestrator.merge_lane.pipeline_items import (
    DecidedItem,
    InflightEntry,
    InflightStatus,
    InflightVerifyResult,
    RealMergeItem,
    SpeculativeItem,
    rests_on_base,
)
from orchestrator.merge_lane.types import MergeOutcome
from orchestrator.merge_lane.worker import _elapsed_ms


@pytest.mark.parametrize(
    ('name', 'moved'),
    [
        ('RealMergeItem', RealMergeItem),
        ('DecidedItem', DecidedItem),
        ('SpeculativeItem', SpeculativeItem),
        ('InflightStatus', InflightStatus),
    ],
)
def test_the_worker_serves_the_same_object(name: str, moved: object) -> None:
    assert getattr(worker, name) is moved


# ── RealMergeItem / DecidedItem: a field of the other variant is unrepresentable ──


def _real_kwargs() -> dict:
    """Minimal well-formed RealMergeItem kwargs."""
    return dict(
        request=MagicMock(),
        merge_result=MergeResult(success=True, merge_commit='deadbeef'),
        merge_wt=Path('/fake/merge-wt'),
        base_sha='aabbccdd',
        speculative=False,
    )


def _decided_kwargs() -> dict:
    """Minimal well-formed DecidedItem kwargs."""
    return dict(
        request=MagicMock(),
        base_sha='aabbccdd',
        speculative=False,
        immediate_outcome=MergeOutcome('blocked', reason='test'),
    )


class TestRealMergeItemUnrepresentability:
    """A RealMergeItem cannot carry any DECIDED-only field: passing one is a
    TypeError (unknown kwarg) at construction time, never a runtime shape
    check — the illegal state cannot be built at all."""

    def test_immediate_outcome_kwarg_raises_type_error(self) -> None:
        kwargs = _real_kwargs()
        kwargs['immediate_outcome'] = MergeOutcome('conflict')
        with pytest.raises(TypeError):
            RealMergeItem(**kwargs)

    def test_already_delivered_kwarg_raises_type_error(self) -> None:
        kwargs = _real_kwargs()
        kwargs['already_delivered'] = True
        with pytest.raises(TypeError):
            RealMergeItem(**kwargs)

    def test_lacks_decided_only_attributes(self) -> None:
        item = RealMergeItem(**_real_kwargs())
        assert not hasattr(item, 'immediate_outcome')
        assert not hasattr(item, 'already_delivered')
        assert not hasattr(item, 'failure_diagnostic')

    def test_real_shape_constructs(self) -> None:
        item = RealMergeItem(**_real_kwargs())
        assert item.merge_result is not None
        assert item.merge_wt is not None


class TestDecidedItemUnrepresentability:
    """A DecidedItem cannot carry any REAL-only field: passing one is a
    TypeError (unknown kwarg) at construction time, never a runtime shape
    check — the illegal state cannot be built at all."""

    def test_merge_result_kwarg_raises_type_error(self) -> None:
        kwargs = _decided_kwargs()
        kwargs['merge_result'] = MergeResult(success=True, merge_commit='deadbeef')
        with pytest.raises(TypeError):
            DecidedItem(**kwargs)

    def test_merge_wt_kwarg_raises_type_error(self) -> None:
        kwargs = _decided_kwargs()
        kwargs['merge_wt'] = Path('/fake/merge-wt')
        with pytest.raises(TypeError):
            DecidedItem(**kwargs)

    def test_lacks_real_only_attributes(self) -> None:
        item = DecidedItem(**_decided_kwargs())
        assert not hasattr(item, 'merge_result')
        assert not hasattr(item, 'merge_wt')
        assert not hasattr(item, 'merged_branch_tip')
        assert not hasattr(item, 'cap_permit')

    def test_decided_shape_constructs(self) -> None:
        item = DecidedItem(**_decided_kwargs())
        assert item.immediate_outcome is not None


class TestSpeculativeItemUnionAlias:
    """SpeculativeItem is a RealMergeItem | DecidedItem union alias."""

    def test_isinstance_real_against_union(self) -> None:
        assert isinstance(RealMergeItem(**_real_kwargs()), SpeculativeItem)

    def test_isinstance_decided_against_union(self) -> None:
        assert isinstance(DecidedItem(**_decided_kwargs()), SpeculativeItem)


class TestSpeculativeItemDefaults:
    def test_started_monotonic_default_is_none(self):
        """SpeculativeItem.started_monotonic defaults to None when not passed.

        Ensures construction sites that omit started_monotonic produce NULL
        duration_ms (via _elapsed_ms) rather than a bogus time-since-process-start
        value derived from the 0.0 sentinel.

        Uses a MagicMock for request to avoid the asyncio.Future that
        MergeRequest.result requires (we only care about the dataclass default).
        """
        item = DecidedItem(
            request=MagicMock(),
            base_sha='',
            speculative=False,
            immediate_outcome=MergeOutcome('blocked'),
        )
        assert item.started_monotonic is None
        # Tie the default to the observability guarantee: None → NULL duration_ms
        assert _elapsed_ms(item.started_monotonic) is None

    def test_already_delivered_default_is_false(self):
        """SpeculativeItem.already_delivered defaults to False when not passed.

        True means the merger already resolved req.result out-of-band; the
        verifier must skip set_result but still run n_failed / slot bookkeeping
        for that ordering token.  The default must be False so existing
        construction sites that omit the flag behave identically to before.
        """
        item = DecidedItem(
            request=MagicMock(),
            base_sha='',
            speculative=False,
            immediate_outcome=MergeOutcome('blocked'),
        )
        assert item.already_delivered is False


def test_speculative_item_has_merged_branch_tip() -> None:
    """RealMergeItem can carry merged_branch_tip (default None).

    merged_branch_tip is a RealMergeItem-only field (task ο); a DecidedItem
    has no such field at all, so this is exercised on the REAL variant.
    """
    item = RealMergeItem(
        request=MagicMock(),
        merge_result=MagicMock(),
        merge_wt=MagicMock(),
        base_sha='base',
        speculative=False,
    )
    assert hasattr(item, 'merged_branch_tip')
    assert item.merged_branch_tip is None
    # Can be set explicitly
    item2 = RealMergeItem(
        request=MagicMock(),
        merge_result=MagicMock(),
        merge_wt=MagicMock(),
        base_sha='base',
        speculative=False,
        merged_branch_tip='T1',
    )
    assert item2.merged_branch_tip == 'T1'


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
        item = DecidedItem(
            request=MagicMock(),
            immediate_outcome=outcome,
            base_sha='aabbccdd',
            speculative=speculative,
        )

        assert rests_on_base(item) is rests


# ── InflightEntry passthrough_outcome shadow invariant ───────────────────────


def _entry_kwargs(item: SpeculativeItem, **overrides: object) -> dict:
    base: dict[str, object] = dict(
        item=item,
        lease=None,
        verify_task=None,
        merge_wt=None,
        was_speculative=False,
        passthrough_outcome=None,
    )
    base.update(overrides)
    return base


class TestInflightEntryPassthroughInvariant:
    """passthrough_outcome is not None => item is a DecidedItem."""

    def test_passthrough_outcome_wrapping_real_item_raises(self) -> None:
        real_item = RealMergeItem(**_real_kwargs())
        with pytest.raises(ValueError):
            InflightEntry(**_entry_kwargs(real_item, passthrough_outcome=MergeOutcome('conflict')))

    def test_passthrough_outcome_wrapping_decided_item_constructs(self) -> None:
        decided_item = DecidedItem(**_decided_kwargs())
        entry = InflightEntry(
            **_entry_kwargs(decided_item, passthrough_outcome=decided_item.immediate_outcome),
        )
        assert entry.passthrough_outcome is decided_item.immediate_outcome

    def test_no_passthrough_outcome_wrapping_any_item_constructs(self) -> None:
        real_item = RealMergeItem(**_real_kwargs())
        decided_item = DecidedItem(**_decided_kwargs())
        InflightEntry(**_entry_kwargs(real_item, passthrough_outcome=None))
        InflightEntry(**_entry_kwargs(decided_item, passthrough_outcome=None))


# ── InflightStatus ───────────────────────────────────────────────────────────


class TestInflightStatusEnum:
    """InflightStatus is a single str-compatible Enum shared by
    InflightEntry.status and InflightVerifyResult.status."""

    _MEMBER_NAMES = (
        'DROPPED',
        'REQUEUED',
        'RUNNER_UNAVAILABLE',
        'ABANDONED_PREDISPATCH',
        'REQUEUED_PREDISPATCH',
    )

    def test_members_exist_with_value_equal_to_name(self) -> None:
        for name in self._MEMBER_NAMES:
            member = getattr(InflightStatus, name)
            assert member.value == name

    def test_str_compatibility(self) -> None:
        assert InflightStatus.DROPPED == 'DROPPED'
        assert InflightStatus.REQUEUED in ('DROPPED', 'REQUEUED')

    def test_inflight_verify_result_status_is_str_compatible(self) -> None:
        result = InflightVerifyResult(outcome=None, merge_wt=None, status=InflightStatus.DROPPED)
        assert result.status == 'DROPPED'


# ── InflightVerifyResult status subset ───────────────────────────────────────


class TestInflightVerifyResultStatusInvariant:
    """InflightVerifyResult.status is restricted to the 3 verify-result
    sentinels; the 2 predispatch-only sentinels belong exclusively to
    InflightEntry and must be rejected here (parity with SpeculativeItem /
    InflightEntry, which both validate their shape in __post_init__)."""

    def test_none_constructs(self) -> None:
        result = InflightVerifyResult(outcome=None, merge_wt=None, status=None)
        assert result.status is None

    def test_each_valid_member_constructs(self) -> None:
        for member in (
            InflightStatus.DROPPED,
            InflightStatus.REQUEUED,
            InflightStatus.RUNNER_UNAVAILABLE,
        ):
            result = InflightVerifyResult(outcome=None, merge_wt=None, status=member)
            assert result.status == member

    def test_raw_string_equal_to_valid_member_constructs(self) -> None:
        # Matches existing test fixtures (e.g. test_merge_queue_concurrent_verify.py's
        # _make_sentinel_entry) that pass a raw string rather than the enum member;
        # InflightStatus's str-compatibility must keep this working at runtime even
        # though a bare literal is a static type mismatch (deliberately exercised here).
        result = InflightVerifyResult(outcome=None, merge_wt=None, status='DROPPED')  # type: ignore[arg-type]
        assert result.status == 'DROPPED'

    def test_predispatch_only_member_raises(self) -> None:
        with pytest.raises(ValueError):
            InflightVerifyResult(
                outcome=None, merge_wt=None, status=InflightStatus.ABANDONED_PREDISPATCH,
            )

    def test_other_predispatch_only_member_raises(self) -> None:
        with pytest.raises(ValueError):
            InflightVerifyResult(
                outcome=None, merge_wt=None, status=InflightStatus.REQUEUED_PREDISPATCH,
            )
