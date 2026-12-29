"""Tests for shared.chain_telemetry — the deep merge-ahead chain aggregation core (task 3188 ε)."""

from __future__ import annotations

import dataclasses

import pytest

from shared.chain_telemetry import (
    ChainBucket,
    ChainLandingSources,
    ChainShare,
    ChainTelemetry,
    RedMainAttribution,
    is_deep_chain,
    summarize_chain_telemetry,
    usable_chain_items,
)


def _histogram_counts(telemetry: ChainTelemetry) -> dict[int, tuple[int, int]]:
    return {k: (b.passed, b.total) for k, b in telemetry.chain_items_histogram.items()}


class TestSummarizeChainTelemetryHistogram:
    def test_buckets_by_chain_items_with_pass_rate(self):
        telemetry = summarize_chain_telemetry(
            [
                {'chain_items': 1, 'passed': True},
                {'chain_items': 1, 'passed': False},
                {'chain_items': 4, 'passed': True},
            ],
            [],
        )
        histogram = telemetry.chain_items_histogram
        assert histogram == {1: ChainBucket(1, 2), 4: ChainBucket(1, 1)}, f'{histogram=}'
        assert histogram[1].rate == 0.5, f'{histogram[1].rate=}'
        assert histogram[4].rate == 1.0, f'{histogram[4].rate=}'

    def test_empty_bucket_rate_is_none(self):
        assert ChainBucket(0, 0).rate is None, f'{ChainBucket(0, 0).rate=}'

    def test_payload_without_chain_items_is_not_bucketed(self):
        telemetry = summarize_chain_telemetry([{'passed': True}], [])
        assert telemetry.chain_items_histogram == {}, f'{telemetry.chain_items_histogram=}'

    @pytest.mark.parametrize(
        'untrusted', [None, '2', True, 0, -1, 2.0],
        ids=['none', 'str', 'bool', 'zero', 'negative', 'float'],
    )
    def test_untrusted_chain_items_is_skipped_not_coerced(self, untrusted):
        telemetry = summarize_chain_telemetry([{'chain_items': untrusted, 'passed': True}], [])
        assert telemetry.chain_items_histogram == {}, f'{untrusted=!r}: {telemetry=}'
        assert telemetry.deep_verifies == 0, f'{untrusted=!r}: {telemetry.deep_verifies=}'

    def test_histogram_iterates_in_ascending_chain_items(self):
        telemetry = summarize_chain_telemetry(
            [{'chain_items': k, 'passed': True} for k in (4, 1, 3)], [],
        )
        assert list(telemetry.chain_items_histogram) == [1, 3, 4], (
            f'{list(telemetry.chain_items_histogram)=}'
        )

    def test_empty_input_is_the_neutral_value(self):
        telemetry = summarize_chain_telemetry([], [])
        assert telemetry == ChainTelemetry(), f'{telemetry=}'

    def test_neutral_value_has_no_signal(self):
        neutral = ChainTelemetry()
        assert neutral.chain_items_histogram == {}, f'{neutral=}'
        assert (neutral.deep_verifies, neutral.deep_failures) == (0, 0), f'{neutral=}'
        assert neutral.deep_fail_rate is None, f'{neutral=}'
        assert neutral.items_landed_via_chain == 0, f'{neutral=}'
        assert neutral.items_landed_per_deep_verify is None, f'{neutral=}'
        assert neutral.excluded_legacy_depth == 0, f'{neutral=}'

    def test_values_are_frozen(self):
        pytest.raises(dataclasses.FrozenInstanceError, setattr, ChainTelemetry(), 'deep_verifies', 1)
        pytest.raises(dataclasses.FrozenInstanceError, setattr, ChainBucket(), 'total', 1)


class TestSummarizeChainTelemetryRates:
    def test_only_chain_items_of_two_or_more_are_deep(self):
        telemetry = summarize_chain_telemetry(
            [
                {'chain_items': 1, 'passed': False},
                {'chain_items': 2, 'passed': True},
                {'chain_items': 3, 'passed': False},
            ],
            [],
        )
        assert telemetry.deep_verifies == 2, f'{telemetry.deep_verifies=}'
        assert telemetry.deep_failures == 1, f'{telemetry.deep_failures=}'

    def test_missing_passed_counts_as_a_failure(self):
        telemetry = summarize_chain_telemetry([{'chain_items': 2}], [])
        assert telemetry.deep_failures == 1, f'{telemetry.deep_failures=}'

    def test_deep_fail_rate(self):
        telemetry = summarize_chain_telemetry(
            [{'chain_items': 2, 'passed': p} for p in (True, True, True, False)], [],
        )
        assert telemetry.deep_fail_rate == 0.25, f'{telemetry.deep_fail_rate=}'

    @pytest.mark.parametrize(
        'untrusted', [None, 0, '1', True, 1.0],
        ids=['none', 'zero', 'str', 'bool', 'float'],
    )
    def test_untrusted_landed_via_chain_is_not_summed(self, untrusted):
        telemetry = summarize_chain_telemetry(
            [{'chain_items': 2, 'passed': True}],
            [{'landed_via_chain': untrusted}, {'landed_via_chain': 1}],
        )
        assert telemetry.items_landed_via_chain == 1, (
            f'{untrusted=!r}: {telemetry.items_landed_via_chain=}'
        )

    def test_absent_landed_via_chain_is_not_summed(self):
        telemetry = summarize_chain_telemetry([], [{'state': 'done'}])
        assert telemetry.items_landed_via_chain == 0, f'{telemetry.items_landed_via_chain=}'

    def test_items_landed_per_deep_verify(self):
        telemetry = summarize_chain_telemetry(
            [{'chain_items': 3, 'passed': True}, {'chain_items': 3, 'passed': True}],
            [{'landed_via_chain': 1}] * 6,
        )
        assert telemetry.items_landed_via_chain == 6, f'{telemetry.items_landed_via_chain=}'
        assert telemetry.items_landed_per_deep_verify == 3.0, (
            f'{telemetry.items_landed_per_deep_verify=}'
        )

    def test_no_deep_verify_means_no_signal_not_zero(self):
        telemetry = summarize_chain_telemetry(
            [{'chain_items': 1, 'passed': True}, {'chain_items': 1, 'passed': False}],
            [{'landed_via_chain': 1}],
        )
        assert telemetry.deep_verifies == 0, f'{telemetry.deep_verifies=}'
        assert telemetry.deep_fail_rate is None, f'{telemetry.deep_fail_rate=}'
        assert telemetry.items_landed_per_deep_verify is None, (
            f'{telemetry.items_landed_per_deep_verify=}'
        )


class TestSummarizeChainTelemetryLegacyDepthExclusion:
    @pytest.mark.parametrize('depth', [3, '2'], ids=['int', 'str'])
    def test_pre_chain_items_deep_label_is_counted_and_not_bucketed(self, depth):
        telemetry = summarize_chain_telemetry([{'depth': depth, 'passed': True}], [])
        assert telemetry.excluded_legacy_depth == 1, f'{depth=!r}: {telemetry=}'
        assert telemetry.chain_items_histogram == {}, f'{depth=!r}: {telemetry=}'

    @pytest.mark.parametrize(
        'payload',
        [{'depth': 1}, {'depth': 0}, {'depth': None}, {}, {'depth': 'abc'}, {'depth': [3]}],
        ids=['one', 'zero', 'none', 'absent', 'unparseable', 'list'],
    )
    def test_shallow_or_unreadable_depth_is_not_a_legacy_label(self, payload):
        telemetry = summarize_chain_telemetry([{**payload, 'passed': True}], [])
        assert telemetry.excluded_legacy_depth == 0, f'{payload=}: {telemetry=}'

    def test_chain_items_overrides_the_depth_label(self):
        telemetry = summarize_chain_telemetry(
            [{'depth': 3, 'chain_items': 1, 'passed': True}], [],
        )
        assert telemetry.excluded_legacy_depth == 0, f'{telemetry=}'
        assert _histogram_counts(telemetry) == {1: (1, 1)}, f'{telemetry=}'

    def test_all_post_chain_items_traffic_excludes_nothing(self):
        telemetry = summarize_chain_telemetry(
            [{'depth': d, 'chain_items': k, 'passed': True} for d, k in ((2, 1), (5, 4))], [],
        )
        assert telemetry.excluded_legacy_depth == 0, f'{telemetry=}'


class TestPublicChainRules:
    """The trust guard and deep threshold the Recent verifies list shares with the Deep chains card."""

    @pytest.mark.parametrize('chain_items', [1, 3])
    def test_a_native_positive_int_is_usable(self, chain_items):
        value = usable_chain_items({'chain_items': chain_items})
        assert value == chain_items and type(value) is int, f'{value=}'

    @pytest.mark.parametrize(
        'payload',
        [{}, {'chain_items': None}, {'chain_items': '2'}, {'chain_items': True},
         {'chain_items': 2.0}, {'chain_items': 0}],
        ids=['absent', 'none', 'str', 'bool', 'float', 'zero'],
    )
    def test_an_untrusted_value_is_skipped_not_coerced(self, payload):
        assert usable_chain_items(payload) is None, f'{payload=}'

    @pytest.mark.parametrize(('chain_items', 'deep'), [(None, False), (1, False), (2, True), (5, True)])
    def test_deep_threshold(self, chain_items, deep):
        assert is_deep_chain(chain_items) is deep, f'{chain_items=}'


# ---------------------------------------------------------------------------
# The deep-merge canary readers (task 7925). Payloads are written in the
# merge_observation, merge_finalized and merge_attempt wire shapes by hand:
# shared cannot import their orchestrator producers, whose agreement is locked
# in orchestrator/tests/test_runs_read_contract.py.


_A_RULE_PLAN = {'members': ['mr-owner', 'mr-next'], 'fresh_members': 1}


def _observation(*, reserved: object, built: object, rule_plan: object = _A_RULE_PLAN) -> dict:
    return {
        'rule_plan': rule_plan,
        'chain_build': {'reserved': reserved, 'built': built, 'truncated_reason': None},
    }


class TestChainShare:
    def test_eligible_dispatches_builds_and_fallbacks_are_counted(self):
        no_chain_build = _observation(reserved=2, built=2)
        del no_chain_build['chain_build']
        no_rule_plan = _observation(reserved=2, built=2)
        del no_rule_plan['rule_plan']

        telemetry = summarize_chain_telemetry([], [], merge_observation_data=[
            _observation(reserved=3, built=3),
            _observation(reserved=3, built=1),
            _observation(reserved=1, built=1),
            _observation(reserved=1, built=1, rule_plan=None),
            no_chain_build,
            no_rule_plan,
            _observation(reserved=True, built=1),
            _observation(reserved=2, built=3),
        ])

        assert telemetry.chain_share == ChainShare(
            eligible_dispatches=3, chain_builds=1, build_fallbacks=1, unreadable=4,
        ), f'{telemetry.chain_share=}'
        assert telemetry.chain_share.rate == pytest.approx(1 / 3), f'{telemetry.chain_share.rate=}'

    def test_only_an_eligible_row_needs_a_chain_build_to_be_readable(self):
        # The live store holds rows of three vintages: before task 11053 no
        # rule_plan, before task 11056 no chain_build, and both after.
        before_rule_plan = _observation(reserved=2, built=2)
        del before_rule_plan['rule_plan'], before_rule_plan['chain_build']
        unplanned_before_chain_build = _observation(reserved=2, built=2, rule_plan=None)
        del unplanned_before_chain_build['chain_build']
        planned_before_chain_build = _observation(reserved=2, built=2)
        del planned_before_chain_build['chain_build']

        telemetry = summarize_chain_telemetry([], [], merge_observation_data=[
            before_rule_plan,
            unplanned_before_chain_build,
            _observation(reserved='2', built=None, rule_plan=None),
            planned_before_chain_build,
        ])

        assert telemetry.chain_share == ChainShare(unreadable=2), f'{telemetry.chain_share=}'

    def test_no_eligible_dispatch_means_no_signal_not_zero(self):
        telemetry = summarize_chain_telemetry([], [], merge_observation_data=[
            _observation(reserved=1, built=1, rule_plan=None),
        ])
        assert telemetry.chain_share.eligible_dispatches == 0, f'{telemetry.chain_share=}'
        assert telemetry.chain_share.rate is None, f'{telemetry.chain_share.rate=}'
        assert ChainShare().rate is None, f'{ChainShare().rate=}'


class TestChainLandingSources:
    def test_chain_landings_are_counted_by_recorded_source(self):
        telemetry = summarize_chain_telemetry([], [
            {'source': 'mcp', 'landed_via_chain': 1},
            {'source': 'mcp', 'landed_via_chain': 1},
            {'source': 'restart-recovery', 'landed_via_chain': 1},
            {'source': None, 'landed_via_chain': 1},
            {'landed_via_chain': 1},
            {'source': 7, 'landed_via_chain': 1},
            {'source': 'mcp', 'landed_via_chain': True},
            {'source': 'mcp'},
        ])

        sources = telemetry.chain_landing_sources
        assert dict(sources.by_source) == {'mcp': 2, 'restart-recovery': 1}, f'{sources=}'
        assert (sources.null_source, sources.unrecorded) == (1, 2), f'{sources=}'


class TestRedMainAttribution:
    def test_distinct_red_mains_are_attributed_to_chain_landings(self):
        telemetry = summarize_chain_telemetry(
            [],
            [
                {'state': 'done', 'landed_via_chain': 1, 'merge_sha': 'A'},
                {'state': 'done', 'merge_sha': 'B'},
            ],
            merge_attempt_data=[
                {'outcome': 'main_health_red', 'main_sha': 'A'},
                {'outcome': 'main_health_red', 'main_sha': 'A'},
                {'outcome': 'main_health_red', 'main_sha': 'B'},
                {'outcome': 'main_health_red'},
                {'outcome': 'main_health_red', 'main_sha': ''},
                {'outcome': 'done', 'main_sha': 'C'},
            ],
        )

        assert telemetry.red_main_attribution == RedMainAttribution(
            red_mains=2, chain_attributed=1, unrecorded_sha_rows=2,
        ), f'{telemetry.red_main_attribution=}'


class TestCallersWithoutTheCanaryInputs:
    def test_the_two_positional_inputs_summarize_as_before(self):
        telemetry = summarize_chain_telemetry(
            [{'chain_items': 3, 'passed': True}, {'chain_items': 3, 'passed': False}],
            [{'state': 'done', 'landed_via_chain': 1}] * 3,
        )

        assert _histogram_counts(telemetry) == {3: (1, 2)}, f'{telemetry=}'
        assert (telemetry.deep_fail_rate, telemetry.items_landed_per_deep_verify) == (0.5, 1.5), (
            f'{telemetry=}'
        )
        assert telemetry.chain_share == ChainShare(), f'{telemetry.chain_share=}'
        assert telemetry.red_main_attribution == RedMainAttribution(), (
            f'{telemetry.red_main_attribution=}'
        )
        assert telemetry.chain_landing_sources == ChainLandingSources(unrecorded=3), (
            f'rows written before task 7925 carry no source: {telemetry.chain_landing_sources=}'
        )

    def test_the_no_data_value_has_no_canary_signal(self):
        neutral = ChainTelemetry()
        assert summarize_chain_telemetry([], []) == neutral, f'{neutral=}'
        assert (
            neutral.chain_share, neutral.chain_landing_sources, neutral.red_main_attribution,
        ) == (
            ChainShare(), ChainLandingSources(), RedMainAttribution(),
        ), f'{neutral=}'
