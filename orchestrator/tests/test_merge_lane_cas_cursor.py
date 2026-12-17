"""The CAS cursor: one landing's position in its CAS loop and its one retry budget."""
from __future__ import annotations

import pytest

from orchestrator.git_ops import AdvanceOutcome
from orchestrator.merge_lane.cas_cursor import (
    CasCursor,
    CasExhausted,
    GateSpan,
    RebasedTip,
    rebased_tip,
)

_SHA = 'verified-merge-sha'
_BASE = 'verified-base-sha'


def _rebase(*, rebased_from: str = _BASE, rebased_onto: str = 'moved-main') -> RebasedTip:
    return RebasedTip(
        rebased_sha='rebased-sha', rebased_from=rebased_from, rebased_onto=rebased_onto,
    )


class TestStart:
    def test_a_fresh_cursor_expects_the_main_its_tree_was_verified_on(self) -> None:
        cursor = CasCursor.start(_SHA, verified_on=_BASE)

        assert (cursor.sha, cursor.verified_base, cursor.expected_main, cursor.spent) == (
            _SHA, _BASE, _BASE, 0,
        )

    def test_a_cursor_resumes_a_spent_count(self) -> None:
        assert CasCursor.start(_SHA, verified_on=_BASE, spent=3).spent == 3

    def test_a_negative_spend_is_refused_by_value(self) -> None:
        with pytest.raises(ValueError, match='-1'):
            CasCursor.start(_SHA, verified_on=_BASE, spent=-1)


class TestSpend:
    def test_spending_under_the_budget_counts_one_more(self) -> None:
        spent = CasCursor.start(_SHA, verified_on=_BASE, spent=2).spend(5)

        assert isinstance(spent, CasCursor)
        assert spent.spent == 3

    def test_spending_at_the_budget_exhausts_on_the_next_attempt(self) -> None:
        cursor = CasCursor.start(_SHA, verified_on=_BASE, spent=5).lost_to('reread-main')

        exhausted = cursor.spend(5)

        assert isinstance(exhausted, CasExhausted)
        assert exhausted.attempt == 6
        assert exhausted.cursor == cursor
        assert (exhausted.cursor.expected_main, exhausted.cursor.verified_base) == (
            'reread-main', _BASE,
        )


class TestLostTo:
    def test_a_lost_cas_moves_only_the_expected_main(self) -> None:
        cursor = CasCursor.start(_SHA, verified_on=_BASE, spent=1)

        lost = cursor.lost_to('moved-main')

        assert lost.expected_main == 'moved-main'
        assert (lost.sha, lost.verified_base, lost.spent) == (_SHA, _BASE, 1)


class TestSpanTo:
    def test_the_gate_measures_from_the_verified_base_not_the_advance_echo(self) -> None:
        """Task 6232 / train test J at the value level.

        After a lost CAS, advance_main echoes the re-read main as rebased_from;
        a delta measured from it omits the drift that won the CAS.
        """
        cursor = CasCursor.start(_SHA, verified_on=_BASE).lost_to('reread-main')
        tip = _rebase(rebased_from='reread-main', rebased_onto='moved-main')

        span = cursor.span_to(tip)

        assert span == GateSpan(
            verified_merge_sha=_SHA,
            rebased_from=_BASE,
            rebased_onto='moved-main',
            merge_sha='rebased-sha',
        )


class TestClearedOnto:
    def test_a_cleared_gate_makes_the_rebased_tip_the_verified_candidate(self) -> None:
        cursor = CasCursor.start(_SHA, verified_on=_BASE, spent=2)

        cleared = cursor.cleared_onto(_rebase(rebased_onto='moved-main'))

        assert (cleared.sha, cleared.verified_base, cleared.expected_main, cleared.spent) == (
            'rebased-sha', 'moved-main', 'moved-main', 2,
        )


def test_lost_cases_and_rebases_spend_one_budget() -> None:
    cursor: CasCursor | CasExhausted = CasCursor.start(_SHA, verified_on=_BASE)
    for main in ('m1', 'm2', 'm3'):
        assert isinstance(cursor, CasCursor)
        spent = cursor.spend(5)
        assert isinstance(spent, CasCursor)
        cursor = spent.lost_to(main)
    for onto in ('r1', 'r2'):
        assert isinstance(cursor, CasCursor)
        spent = cursor.spend(5)
        assert isinstance(spent, CasCursor)
        cursor = spent.cleared_onto(_rebase(rebased_onto=onto))

    assert isinstance(cursor, CasCursor)
    assert cursor.spent == 5
    exhausted = cursor.spend(5)
    assert isinstance(exhausted, CasExhausted)
    assert exhausted.attempt == 6


class TestRebasedTip:
    def test_narrows_the_sha_fields_of_a_rebased_advance(self) -> None:
        adv = AdvanceOutcome(
            'rebased_pending_reverify',
            advanced_sha='rebased-sha', rebased_from='echo', rebased_onto='onto',
        )

        assert rebased_tip(adv, 'tid') == RebasedTip('rebased-sha', 'echo', 'onto')

    @pytest.mark.parametrize('missing', ['advanced_sha', 'rebased_from', 'rebased_onto'])
    def test_a_missing_sha_field_names_the_task(self, missing: str) -> None:
        fields = {'advanced_sha': 'a', 'rebased_from': 'b', 'rebased_onto': 'c', missing: None}
        adv = AdvanceOutcome('rebased_pending_reverify', **fields)

        with pytest.raises(AssertionError, match='task tid'):
            rebased_tip(adv, 'tid')
