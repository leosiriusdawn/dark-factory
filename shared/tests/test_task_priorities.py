"""Tests for shared.task_priorities — the task-priority tier vocabulary.

``PriorityTier`` is the one declaration of the tier names and their order;
``PRIORITY_TIERS``, ``PRIORITY_RANK`` and ``DEFAULT_TIER`` are plain-``str``
views derived from it, and ``tier_table`` builds a read-only, tier-ordered
per-tier policy table whose key set must be exactly the vocabulary.
"""
from __future__ import annotations

import enum
from typing import Any, cast

import pytest

from shared.task_priorities import (
    DEFAULT_TIER,
    PRIORITY_RANK,
    PRIORITY_TIERS,
    PriorityTier,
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
        with pytest.raises(TypeError):
            cast(Any, PRIORITY_RANK)['critical'] = 9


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
        with pytest.raises(TypeError):
            cast(Any, table)['critical'] = 0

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
