"""The rank encoding in orchestrator.pin_reservation and its inverse.

``park_rank`` turns a park priority into a stack rank; ``rank_payload`` and
``PinOrder.from_rank`` name the priority behind a stored rank.  The inverse
must round-trip every rank ``park_rank`` can produce and refuse every rank it
cannot, so a breach of the band invariant is reported instead of relabelled.
"""

from __future__ import annotations

import pytest
from shared.task_priorities import PRIORITY_TIERS

from orchestrator.pin_reservation import PinHeads, PinOrder, park_rank, rank_payload


@pytest.mark.parametrize('pin_order', [0, 1, 42, 999_998])
def test_from_rank_inverts_pin_order_rank(pin_order):
    assert PinOrder.from_rank(PinOrder(pin_order).rank) == PinOrder(pin_order)


@pytest.mark.parametrize('rank', [PinOrder(0).rank - 1, park_rank(PRIORITY_TIERS[0])])
def test_from_rank_refuses_rank_outside_pin_band(rank):
    with pytest.raises(ValueError, match=f'rank {rank} '):
        PinOrder.from_rank(rank)


@pytest.mark.parametrize('tier', PRIORITY_TIERS)
def test_rank_payload_names_every_tier(tier):
    assert rank_payload(park_rank(tier)) == {'source': 'fairness', 'tier': tier}


def test_rank_payload_names_pin_order():
    assert rank_payload(park_rank(PinOrder(3))) == {'source': 'pin', 'pin_order': 3}


def test_rank_payload_refuses_rank_past_last_tier():
    rank = park_rank(PRIORITY_TIERS[-1]) + 1
    with pytest.raises(ValueError, match=f'rank {rank} names no priority tier'):
        rank_payload(rank)


def test_pin_heads_admits_reservable_candidates_up_to_the_cap():
    heads = PinHeads(('A', 'B', 'C'), cap=2)
    assert [heads.admit(tid) for tid in ('A', 'B', 'C')] == [True, True, False]


def test_pin_heads_never_admits_a_candidate_that_is_not_reservable():
    heads = PinHeads(('A',), cap=2)
    assert heads.admit('D') is False
    assert heads.admit('A') is True


def test_a_kept_reservation_counts_against_the_cap():
    heads = PinHeads(('A', 'B'), cap=1)
    heads.keep()
    assert heads.admit('A') is False


def test_a_zero_cap_admits_nobody():
    assert PinHeads(('A',), cap=0).admit('A') is False
