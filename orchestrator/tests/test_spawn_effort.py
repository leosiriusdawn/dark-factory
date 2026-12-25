"""Tests for orchestrator.spawn_effort against T3 Code's ``modelSelection`` and ``orchestrator_capabilities`` shapes.

The capabilities reply below is what the live T3 server (0.1.10) answered a
``search`` for ``fable`` with on 2026-11-24, abridged to two providers. The
non-Claude providers, whose effort option has another id, are
``_t3_catalogue``'s.
"""

from __future__ import annotations

from typing import Any

import pytest
from _t3_catalogue import ASTRA_LEVELS, NEON_LEVELS, NON_CLAUDE_EFFORT_PROVIDERS

from orchestrator.spawn_effort import (
    EFFORT_OPTION_IDS,
    EffortChoice,
    EffortLevel,
    ListedEffort,
    in_level_order,
    listed_driver,
    listed_effort,
)

FABLE_LEVELS = ['low', 'medium', 'high', 'xhigh', 'max', 'ultrathink']


def fable(model_id: str, levels: list[Any] = FABLE_LEVELS) -> dict[str, Any]:
    return {
        'id': model_id,
        'options': [
            {'id': 'effort', 'values': levels, 'default': 'medium'},
            {'id': 'ultracode', 'values': [False, True]},
        ],
    }


def capabilities(*providers: tuple[str, list[dict[str, Any]]]) -> dict[str, Any]:
    return {
        'providers': [
            {'providerInstanceId': instance_id, 'driverKind': 'claudeAgent', 'models': models}
            for instance_id, models in providers
        ],
    }


LIVE_FABLE_SEARCH = capabilities(
    ('claudeAgent', [fable('claude-fable-5-2')]),
    ('claude-proxy', [fable('claude-fable-5-1'), fable('claude-fable-5-2')]),
)


class TestInLevelOrder:
    def test_levels_run_low_to_max(self) -> None:
        assert in_level_order(['max', 'low', 'xhigh', 'medium', 'high']) == [level.value for level in EffortLevel]

    def test_levels_outside_the_closed_set_come_last_by_name(self) -> None:
        assert in_level_order(['ultrathink', 'max', 'turbo', 'low']) == ['low', 'max', 'turbo', 'ultrathink']


class TestListedEffort:
    def test_a_model_listed_by_id_answers_its_effort_option(self) -> None:
        assert listed_effort(LIVE_FABLE_SEARCH, 'claude-proxy', 'claude-fable-5-1') == ListedEffort(
            'effort', frozenset(FABLE_LEVELS)
        )

    def test_an_alias_the_search_matched_to_one_model_answers_that_models_option(self) -> None:
        assert listed_effort(LIVE_FABLE_SEARCH, 'claudeAgent', 'fable') == ListedEffort('effort', frozenset(FABLE_LEVELS))

    def test_the_values_are_those_of_the_instance_asked_about(self) -> None:
        listed = capabilities(
            ('claudeAgent', [fable('claude-haiku-4-5', ['low'])]),
            ('claude-proxy', [fable('claude-haiku-4-5', ['low', 'high'])]),
        )

        assert listed_effort(listed, 'claude-proxy', 'claude-haiku-4-5') == ListedEffort('effort', frozenset({'low', 'high'}))

    @pytest.mark.parametrize(
        ('instance_id', 'model', 'expected'),
        [
            ('codex', 'gpt-6.3-astra', ListedEffort('reasoningEffort', frozenset(ASTRA_LEVELS))),
            ('antigravity', 'gemini-4-neon', ListedEffort('thought_level', frozenset(NEON_LEVELS))),
        ],
        ids=['codex', 'antigravity'],
    )
    def test_a_non_claude_model_answers_its_providers_effort_option(
        self, instance_id: str, model: str, expected: ListedEffort
    ) -> None:
        assert listed_effort({'providers': NON_CLAUDE_EFFORT_PROVIDERS}, instance_id, model) == expected

    @pytest.mark.parametrize(
        ('listed', 'instance_id', 'model'),
        [
            (LIVE_FABLE_SEARCH, 'claude-proxy', 'fable'),
            (LIVE_FABLE_SEARCH, 'codex', 'claude-fable-5-2'),
            (capabilities(('claude-proxy', [])), 'claude-proxy', 'claude-fable-5-2'),
            (
                capabilities(('claude-proxy', [{'id': 'claude-fable-5-2', 'options': [{'id': 'fastMode', 'values': [True]}]}])),
                'claude-proxy',
                'claude-fable-5-2',
            ),
            (capabilities(('claude-proxy', [fable('claude-fable-5-2', [])])), 'claude-proxy', 'claude-fable-5-2'),
            (capabilities(('claude-proxy', [fable('claude-fable-5-2', [True, 3])])), 'claude-proxy', 'claude-fable-5-2'),
            ({'providers': {'claude-proxy': []}}, 'claude-proxy', 'claude-fable-5-2'),
            ({'providers': [{'providerInstanceId': 'claude-proxy', 'models': 'claude-fable-5-2'}]}, 'claude-proxy', 'claude-fable-5-2'),
            (None, 'claude-proxy', 'claude-fable-5-2'),
            (
                capabilities(
                    (
                        'claude-proxy',
                        [
                            {
                                'id': 'claude-fable-5-2',
                                'options': [
                                    {'id': 'effort', 'values': ['low', 'high']},
                                    {'id': 'reasoningEffort', 'values': ['low', 'high']},
                                ],
                            }
                        ],
                    )
                ),
                'claude-proxy',
                'claude-fable-5-2',
            ),
        ],
        ids=[
            'alias-ambiguous',
            'instance-unlisted',
            'model-unlisted',
            'no-effort-option',
            'no-values',
            'values-not-text',
            'providers-not-a-list',
            'models-not-a-list',
            'no-reply',
            'two-effort-options',
        ],
    )
    def test_a_catalogue_naming_no_effort_option_for_the_model_answers_none(
        self, listed: object, instance_id: str, model: str
    ) -> None:
        assert listed_effort(listed, instance_id, model) is None


class TestListedDriver:
    @pytest.mark.parametrize(
        ('instance_id', 'driver'),
        [('codex', 'codex'), ('antigravity', 'antigravity'), ('claude-proxy', 'claudeAgent')],
    )
    def test_an_instance_answers_the_driver_kind_the_catalogue_lists_it_under(self, instance_id: str, driver: str) -> None:
        listed = {'providers': [*NON_CLAUDE_EFFORT_PROVIDERS, *capabilities(('claude-proxy', []))['providers']]}

        assert listed_driver(listed, instance_id) == driver

    def test_an_instance_listing_no_model_still_answers_its_driver_kind(self) -> None:
        assert listed_driver({'providers': [{'providerInstanceId': 'codex', 'driverKind': 'codex', 'models': []}]}, 'codex') == 'codex'

    @pytest.mark.parametrize(
        ('listed', 'instance_id'),
        [
            ({'providers': NON_CLAUDE_EFFORT_PROVIDERS}, 'claude-proxy'),
            ({'providers': [{'providerInstanceId': 'codex', 'models': []}]}, 'codex'),
            ({'providers': [{'providerInstanceId': 'codex', 'driverKind': 7}]}, 'codex'),
            ({'providers': {'codex': {'driverKind': 'codex'}}}, 'codex'),
            (None, 'codex'),
        ],
        ids=['instance-unlisted', 'no-driver-kind', 'driver-kind-not-text', 'providers-not-a-list', 'no-reply'],
    )
    def test_a_catalogue_naming_no_driver_for_the_instance_answers_none(self, listed: object, instance_id: str) -> None:
        assert listed_driver(listed, instance_id) is None


class TestListedEffortChoose:
    def test_a_listed_level_is_chosen_under_the_listed_option_id(self) -> None:
        listed = ListedEffort('thought_level', frozenset(NEON_LEVELS))

        assert listed.choose(EffortLevel.XHIGH) == EffortChoice(EffortLevel.XHIGH, 'thought_level')

    def test_an_unlisted_level_is_not_chosen(self) -> None:
        assert ListedEffort('thought_level', frozenset(NEON_LEVELS)).choose(EffortLevel.MAX) is None


class TestEffortChoice:
    @pytest.mark.parametrize('level', list(EffortLevel))
    def test_an_unverified_level_is_sent_under_claudes_effort_id(self, level: EffortLevel) -> None:
        assert EffortChoice.unverified(level) == EffortChoice(level, 'effort')
        assert EffortChoice.unverified(level).option() == {'id': 'effort', 'value': level.value}

    def test_a_level_is_sent_under_the_option_id_it_was_chosen_with(self) -> None:
        assert EffortChoice(EffortLevel.XHIGH, 'reasoningEffort').option() == {'id': 'reasoningEffort', 'value': 'xhigh'}

    def test_the_held_level_is_read_under_the_choices_own_id_only(self) -> None:
        selection = {
            'instanceId': 'codex',
            'model': 'gpt-6.3-astra',
            'options': [{'id': 'fastMode', 'value': False}, {'id': 'reasoningEffort', 'value': 'xhigh'}],
        }

        assert EffortChoice(EffortLevel.XHIGH, 'reasoningEffort').held_by(selection) == 'xhigh'
        assert EffortChoice(EffortLevel.XHIGH, 'effort').held_by(selection) is None

    @pytest.mark.parametrize(
        'selection',
        [
            None,
            ['effort', 'xhigh'],
            {'instanceId': 'claude-proxy', 'model': 'claude-fable-5-2'},
            {'options': {'effort': 'xhigh'}},
            {'options': ['effort', {'id': 'fastMode', 'value': True}]},
            {'options': [{'id': 'effort', 'value': None}]},
        ],
        ids=['no-selection', 'not-a-mapping', 'no-options', 'options-not-a-list', 'no-effort-entry', 'value-not-text'],
    )
    def test_a_selection_naming_no_effort_holds_none(self, selection: object) -> None:
        assert EffortChoice(EffortLevel.XHIGH, 'effort').held_by(selection) is None

    def test_an_option_id_no_provider_gives_its_effort_is_refused_by_name(self) -> None:
        with pytest.raises(ValueError, match='fastMode') as refused:
            EffortChoice(EffortLevel.HIGH, 'fastMode')

        assert all(option_id in str(refused.value) for option_id in EFFORT_OPTION_IDS)
