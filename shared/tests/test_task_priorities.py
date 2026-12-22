"""Tests for shared.task_priorities — the task-priority tier vocabulary.

``PriorityTier`` is the one declaration of the tier names and their order;
``PRIORITY_TIERS``, ``PRIORITY_RANK`` and ``DEFAULT_TIER`` are plain-``str``
views derived from it, and ``tier_table`` builds a read-only, tier-ordered
per-tier policy table whose key set must be exactly the vocabulary.
"""
from __future__ import annotations

import enum
from collections.abc import MutableMapping

import pytest

from shared.task_priorities import (
    DEFAULT_TIER,
    GATE_RANK,
    PINNED,
    PRIORITY_RANK,
    PRIORITY_TIERS,
    PriorityTier,
    pinned_storage_refusal,
    tier_table,
)

_EXPECTED_TIERS = ('critical', 'high', 'medium', 'low', 'polish')


class TestPriorityTier:
    def test_is_a_str_enum(self) -> None:
        assert issubclass(PriorityTier, enum.StrEnum)

    def test_members_in_declaration_order_are_the_tiers_best_first(self) -> None:
        assert tuple(tier.value for tier in PriorityTier) == _EXPECTED_TIERS

    @pytest.mark.parametrize('tier', list(PriorityTier))
    def test_each_member_equals_its_value_string(self, tier: PriorityTier) -> None:
        assert tier == tier.value


class TestPriorityTiers:
    def test_is_the_enum_values_in_order(self) -> None:
        assert tuple(tier.value for tier in PriorityTier) == PRIORITY_TIERS

    def test_elements_are_plain_str_not_enum_members(self) -> None:
        # Plain strings keep reprs in error messages and logs unchanged.
        assert all(type(tier) is str for tier in PRIORITY_TIERS)


class TestPriorityRank:
    def test_maps_each_tier_to_its_position(self) -> None:
        assert dict(PRIORITY_RANK) == {
            'critical': 0,
            'high': 1,
            'medium': 2,
            'low': 3,
            'polish': 4,
        }
        assert all(
            PRIORITY_RANK[tier] == index for index, tier in enumerate(PRIORITY_TIERS)
        )

    def test_is_read_only(self) -> None:
        assert not isinstance(PRIORITY_RANK, MutableMapping)


class TestDefaultTier:
    def test_is_medium_as_a_plain_str(self) -> None:
        assert DEFAULT_TIER == 'medium'
        assert type(DEFAULT_TIER) is str

    def test_is_a_ranked_tier(self) -> None:
        assert DEFAULT_TIER in PRIORITY_RANK


class TestTierTable:
    def test_returns_an_equal_mapping_in_tier_order(self) -> None:
        scrambled = {'low': 1, 'critical': 4, 'polish': 0, 'medium': 2, 'high': 3}
        table = tier_table('T', scrambled)
        assert dict(table) == scrambled
        assert tuple(table) == PRIORITY_TIERS

    def test_result_is_read_only(self) -> None:
        table = tier_table(
            'T', {'critical': 4, 'high': 3, 'medium': 2, 'low': 1, 'polish': 0}
        )
        assert not isinstance(table, MutableMapping)

    def test_a_missing_tier_is_refused_naming_table_and_tier(self) -> None:
        with pytest.raises(ValueError) as excinfo:
            tier_table('WEIGHTS', {'critical': 4, 'high': 3, 'medium': 2, 'low': 1})
        message = str(excinfo.value)
        assert 'WEIGHTS' in message
        assert 'polish' in message

    def test_an_unknown_key_is_refused_naming_table_and_key(self) -> None:
        with pytest.raises(ValueError) as excinfo:
            tier_table(
                'WEIGHTS',
                {
                    'critical': 4,
                    'high': 3,
                    'medium': 2,
                    'low': 1,
                    'polish': 1,
                    'urgent': 5,
                },
            )
        message = str(excinfo.value)
        assert 'WEIGHTS' in message
        assert 'urgent' in message


class TestPinned:
    def test_is_the_plain_string_pinned(self) -> None:
        assert PINNED == 'pinned'
        assert type(PINNED) is str

    def test_is_not_a_stored_tier(self) -> None:
        assert PINNED not in PRIORITY_TIERS
        assert PINNED not in PRIORITY_RANK
        assert PINNED not in {tier.value for tier in PriorityTier}

    def test_a_tier_table_keyed_by_pinned_is_refused(self) -> None:
        table = {tier: 0 for tier in PRIORITY_TIERS}
        table[PINNED] = 0
        with pytest.raises(ValueError) as excinfo:
            tier_table('T', table)
        assert 'pinned' in str(excinfo.value)


class TestGateRank:
    def test_is_pinned_ahead_of_every_stored_tier(self) -> None:
        assert (PINNED, *PRIORITY_TIERS) == GATE_RANK

    def test_elements_are_plain_strings(self) -> None:
        assert all(type(tier) is str for tier in GATE_RANK)


class TestPinnedStorageRefusal:
    def test_pinned_boost_tier_is_refused_naming_pinned_true(self) -> None:
        refusal = pinned_storage_refusal('boost_tier', PINNED)
        assert isinstance(refusal, str)
        assert "boost_tier='pinned'" in refusal
        assert 'set_task_priority_override(pinned=True)' in refusal

    def test_the_text_names_the_field(self) -> None:
        refusal = pinned_storage_refusal('priority', PINNED)
        assert refusal is not None
        assert "priority='pinned'" in refusal

    @pytest.mark.parametrize('value', [*PRIORITY_TIERS, None, 'urgent'])
    def test_judges_only_pinned(self, value: str | None) -> None:
        assert pinned_storage_refusal('priority', value) is None
