"""``merge_lane/pipeline_items.py``: the shapes the merge pipeline's item model admits.

A merged item and a decided one are separate classes joined by the
``SpeculativeItem`` union, so a field of the wrong variant is a TypeError at
construction.  The cross-field rules a class cannot express that way are
``__post_init__`` refusals.  Requests are mocks: nothing here needs a git
repository or an event loop.
"""

from __future__ import annotations

import dataclasses
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from orchestrator.git_ops import MergeResult
from orchestrator.merge_lane import worker
from orchestrator.merge_lane.pipeline_items import (
    CapPermit,
    ChainPlan,
    ChainResult,
    Decided,
    DecidedItem,
    InflightEntry,
    InflightStatus,
    InflightVerifyResult,
    MergedOk,
    RealMergeItem,
    RemergeBase,
    SpecPermit,
    SpeculativeItem,
    VerifyWorktreeHandle,
    carry_cas_retries,
    rests_on_base,
)
from orchestrator.merge_lane.types import MergeOutcome
from orchestrator.merge_lane.worker import _elapsed_ms
from orchestrator.merge_verify_facts import RemergeReason


@pytest.mark.parametrize(
    ('name', 'moved'),
    [
        ('RealMergeItem', RealMergeItem),
        ('DecidedItem', DecidedItem),
        ('SpeculativeItem', SpeculativeItem),
        ('MergedOk', MergedOk),
        ('Decided', Decided),
        ('ChainResult', ChainResult),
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


def _remerged() -> RealMergeItem:
    return RealMergeItem(**{
        **_real_kwargs(), 'merge_result': MergeResult(success=True, merge_commit='sha-a-remerged'),
    })


def _gate_rebased_prior() -> RealMergeItem:
    """A head its gate rebased, with 3 CAS retries spent."""
    return RealMergeItem(**_real_kwargs(), cas_retries=3, gate_rebase_of='sha-a')


class TestCarryCasRetries:
    """A re-merged head keeps the CAS retries its request spent, and nothing else of the head it replaces."""

    def test_a_remerged_head_keeps_the_retries_its_request_spent(self) -> None:
        replacement = _remerged()

        carried = carry_cas_retries(replacement, prior=_gate_rebased_prior())

        assert isinstance(carried, RealMergeItem)
        assert carried.cas_retries == 3
        assert carried == dataclasses.replace(replacement, cas_retries=3)
        assert replacement.cas_retries == 0

    def test_the_superseded_commit_does_not_travel(self) -> None:
        carried = carry_cas_retries(_remerged(), prior=_gate_rebased_prior())

        assert isinstance(carried, RealMergeItem)
        assert carried.gate_rebase_of is None

    def test_a_decided_replacement_is_returned_as_is(self) -> None:
        replacement = DecidedItem(**_decided_kwargs())

        assert carry_cas_retries(replacement, prior=_gate_rebased_prior()) is replacement

    def test_a_decided_prior_carries_no_budget(self) -> None:
        replacement = _remerged()

        carried = carry_cas_retries(replacement, prior=DecidedItem(**_decided_kwargs()))

        assert carried is replacement
        assert replacement.cas_retries == 0


# ── What a merge attempt returns, and where it was based ─────────────────────


class TestMergedOkDecidedTypes:
    """Value-type tests for MergedOk / Decided (task 1995)."""

    def test_merged_ok_exposes_merge_result_wt_and_branch_tip(self):
        mr = MergeResult(success=True, conflicts=False, details='ok')
        ok = MergedOk(merge_result=mr, merge_wt=Path('/x'), branch_tip='abc123')

        assert ok.merge_result is mr
        assert ok.merge_wt == Path('/x')
        assert ok.branch_tip == 'abc123'

    def test_decided_exposes_outcome_and_defaults_merge_result_to_none(self):
        d = Decided(outcome=MergeOutcome('conflict', conflict_details='x'))

        assert d.outcome.status == 'conflict'
        assert d.outcome.conflict_details == 'x'
        assert d.merge_result is None

    def test_decided_carries_merge_result_when_explicitly_set(self):
        mr = MergeResult(success=False, conflicts=True, details='c')
        d = Decided(outcome=MergeOutcome('blocked'), merge_result=mr)

        assert d.merge_result is mr


class TestRemergeBaseInvariant:
    """A tip is set exactly when the decision is LIVE_TIP."""

    def test_live_tip_without_a_tip_is_refused(self) -> None:
        with pytest.raises(ValueError, match=r'live_tip.*None|None.*live_tip'):
            RemergeBase(tip=None, reason=RemergeReason.LIVE_TIP)

    def test_a_tip_on_a_fall_to_main_reason_is_refused(self) -> None:
        with pytest.raises(ValueError, match=r"no_tip.*'t'|'t'.*no_tip"):
            RemergeBase(tip='t', reason=RemergeReason.NO_TIP)

    def test_speculative_iff_a_tip_is_set(self) -> None:
        assert RemergeBase(tip='t', reason=RemergeReason.LIVE_TIP).speculative is True
        assert RemergeBase(tip=None, reason=RemergeReason.TIP_DEAD).speculative is False

    def test_wire_names_the_reason_and_the_anchor(self) -> None:
        assert RemergeBase(tip='t', reason=RemergeReason.LIVE_TIP).to_wire() == {
            'anchor_reason': 'live_tip', 'anchor_base': 't',
        }
        assert RemergeBase(tip=None, reason=RemergeReason.NO_PERMIT).to_wire() == {
            'anchor_reason': 'no_permit', 'anchor_base': None,
        }


# ── Chains ───────────────────────────────────────────────────────────────────


class TestChainResultContract:
    """ChainResult carries the contract shape of ``plans/deep-merge-ahead-prd.md`` (PRD β)."""

    def test_links_and_tip_are_the_only_required_fields(self):
        """ChainResult(links=[], tip='abc123') constructs with no other args."""
        res = ChainResult(links=[], tip='abc123')
        assert res.links == []
        assert res.tip == 'abc123'

    def test_links_round_trip_task_id_sha_pairs(self):
        """links is a list[tuple[task_id, merge_commit]] in land order."""
        pairs = [('101', 'sha1'), ('102', 'sha2')]
        res = ChainResult(links=list(pairs), tip='sha2')
        assert res.links == pairs

    def test_optional_field_defaults(self):
        """truncated_at/truncated_reason/lane default None; lane_warm defaults False."""
        res = ChainResult(links=[], tip='abc123')
        assert res.truncated_at is None
        assert res.truncated_reason is None
        assert res.lane is None
        assert res.lane_warm is False
        assert res.link_tips == ()

    def test_depth_is_link_count(self):
        """.depth == len(links) — the value γ will emit as chain_items."""
        assert ChainResult(links=[], tip='x').depth == 0
        assert ChainResult(
            links=[('101', 'a'), ('102', 'b')], tip='b',
        ).depth == 2


def test_a_chain_plan_needs_a_link_and_a_base() -> None:
    link = MagicMock()

    with pytest.raises(ValueError, match='at least one link and a base'):
        ChainPlan(links=(), base='b' * 40, verify_is_local=True)
    with pytest.raises(ValueError, match='at least one link and a base'):
        ChainPlan(links=(link,), base='', verify_is_local=True)
    assert ChainPlan(links=(link,), base='b' * 40, verify_is_local=True).depth == 2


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


# ── Permits and the slots that hold them ─────────────────────────────────────


class TestCapPermit:
    """CapPermit is a distinct token type, byte-for-byte mirroring SpecPermit's
    identity semantics (task 2161)."""

    def test_cap_permit_released_defaults_false(self) -> None:
        p = CapPermit()

        assert p.released is False

    def test_two_cap_permits_compare_unequal(self) -> None:
        """eq=False -> identity, not field-value, comparison (mirrors
        SpecPermit): a PermitLedger's ``live`` set must treat every acquired
        CapPermit as a distinct member."""
        p1 = CapPermit()
        p2 = CapPermit()

        assert p1 != p2
        assert p1 == p1


class TestPermitStorageSlot:
    """RealMergeItem, DecidedItem, and InflightEntry each accept an optional
    ``permit`` keyword (a :class:`SpecPermit` or ``None``) (task 2159)."""

    def test_real_merge_item_carries_a_permit(self) -> None:
        p = SpecPermit()
        item = RealMergeItem(**_real_kwargs(), permit=p)

        assert item.permit is p

    def test_real_merge_item_permit_defaults_to_none(self) -> None:
        item = RealMergeItem(**_real_kwargs())

        assert item.permit is None

    def test_decided_item_carries_a_permit(self) -> None:
        p = SpecPermit()
        item = DecidedItem(**_decided_kwargs(), permit=p)

        assert item.permit is p

    def test_decided_item_permit_defaults_to_none(self) -> None:
        item = DecidedItem(**_decided_kwargs())

        assert item.permit is None

    def test_inflight_entry_carries_a_permit(self) -> None:
        p = SpecPermit()
        decided_item = DecidedItem(**_decided_kwargs())
        entry = InflightEntry(**_entry_kwargs(decided_item, permit=p))

        assert entry.permit is p

    def test_inflight_entry_permit_defaults_to_none(self) -> None:
        decided_item = DecidedItem(**_decided_kwargs())
        entry = InflightEntry(**_entry_kwargs(decided_item))

        assert entry.permit is None


class TestCapPermitStorageSlot:
    """RealMergeItem carries an optional ``cap_permit`` (a :class:`CapPermit`
    or ``None``) REPLACING the old ``counts_against_cap: bool`` field --
    permit PRESENCE is now the counts-against-cap signal, mirroring how
    ``permit: SpecPermit | None`` already tracks speculation-slot ownership
    (task 2161)."""

    def test_real_merge_item_carries_a_cap_permit(self) -> None:
        p = CapPermit()
        item = RealMergeItem(**_real_kwargs(), cap_permit=p)

        assert item.cap_permit is p

    def test_real_merge_item_cap_permit_defaults_to_none(self) -> None:
        item = RealMergeItem(**_real_kwargs())

        assert item.cap_permit is None

    def test_real_merge_item_no_longer_has_counts_against_cap(self) -> None:
        item = RealMergeItem(**_real_kwargs())

        assert not hasattr(item, 'counts_against_cap')


# ── The verify worktree a dispatch holds ─────────────────────────────────────


class TestVerifyWorktreeHandleTake:
    """``take()`` hands the held worktree's release to exactly one taker.

    Take-once is load-bearing: ``WarmLanePool.release`` is not owner-keyed, so
    a second release of a lane another verify has re-acquired would free it
    under that verify.
    """

    def test_take_returns_the_held_worktree_and_clears_the_handle(self) -> None:
        lane = Path('/wt/_spec-0')
        handle = VerifyWorktreeHandle(merge_wt=lane, spec_warm=True)

        held = handle.take()

        assert held is not None
        assert held.merge_wt == lane
        assert held.spec_warm is True
        assert handle.merge_wt is None

    def test_second_take_returns_none(self) -> None:
        handle = VerifyWorktreeHandle(merge_wt=Path('/wt/_spec-0'), spec_warm=True)
        handle.take()

        assert handle.take() is None

    def test_take_on_an_empty_handle_returns_none(self) -> None:
        assert VerifyWorktreeHandle().take() is None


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


# ── InflightVerifyResult ─────────────────────────────────────────────────────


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


class TestInflightVerifyResultReasonField:
    """InflightVerifyResult has a reason: str | None = None field (task 1795)."""

    def test_reason_field_defaults_to_none(self):
        """InflightVerifyResult() has reason attribute defaulting to None."""
        ivr = InflightVerifyResult(outcome=None, merge_wt=None)
        assert ivr.reason is None

    def test_reason_field_accepts_string(self):
        """InflightVerifyResult(reason='...') stores the value."""
        ivr = InflightVerifyResult(outcome=None, merge_wt=None, reason='ssh timeout')
        assert ivr.reason == 'ssh timeout'

    def test_reason_field_in_runner_unavailable_sentinel(self):
        """InflightVerifyResult with status='RUNNER_UNAVAILABLE' can carry reason."""
        ivr = InflightVerifyResult(
            outcome=None,
            merge_wt=None,
            status=InflightStatus.RUNNER_UNAVAILABLE,
            reason='ssh: Could not resolve hostname leo-laptop',
        )
        assert ivr.status == 'RUNNER_UNAVAILABLE'
        assert ivr.reason is not None
        assert 'Could not resolve hostname' in ivr.reason
