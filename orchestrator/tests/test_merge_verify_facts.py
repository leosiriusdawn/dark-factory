"""The typed dispatch facts a ``merge_verify`` row carries.

``orchestrator.merge_verify_facts`` is the closed wire vocabulary the
merge-lane-policy PRD (``plans/merge-lane-policy-prd.md`` D10) keys on:
``runner_reason`` says why a verify ran on the host it ran on,
``base_relation`` says what the verified merge was built on,
``chain_depth_reason`` says why the deep policy chose the verify's depth, and
``anchor_reason`` says which base decision the dispatch ran under, and
``chain_truncated_reason`` / ``chain_truncated_at`` say where the verify's
chain build stopped short, and why.
"""
from __future__ import annotations

import dataclasses
import typing

import pytest

from orchestrator.merge_verify_facts import (
    CHAIN_FAULT_REASONS,
    CHAIN_TRUNCATION_REASONS,
    BaseRelation,
    ChainDepthBasis,
    ChainDepthReason,
    ChainMembers,
    ChainTruncation,
    ChainTruncationReason,
    ChainTruncationViolation,
    MergeVerifyDispatchFacts,
    RemergeReason,
    RunnerReason,
    classify_base_relation,
)


class TestClassifyBaseRelation:
    def test_base_equal_to_main_is_main(self) -> None:
        assert classify_base_relation(
            'm1', main_sha='m1', base_landed=True,
            stacked_on=set(), rebased_heads=set(),
        ) is BaseRelation.MAIN

    @pytest.mark.parametrize('base_landed', [True, False, None])
    def test_base_equal_to_main_is_main_whatever_landedness_says(
        self, base_landed: bool | None,
    ) -> None:
        assert classify_base_relation(
            'm1', main_sha='m1', base_landed=base_landed,
            stacked_on=set(), rebased_heads=set(),
        ) is BaseRelation.MAIN

    def test_base_on_a_rebased_head_is_rebased_head(self) -> None:
        assert classify_base_relation(
            'r1', main_sha='m1', base_landed=False,
            stacked_on=set(), rebased_heads={'r1'},
        ) is BaseRelation.REBASED_HEAD

    def test_rebased_head_is_checked_before_stacked(self) -> None:
        assert classify_base_relation(
            'x1', main_sha='m1', base_landed=False,
            stacked_on={'x1'}, rebased_heads={'x1'},
        ) is BaseRelation.REBASED_HEAD

    def test_base_on_an_inflight_merge_commit_is_stacked(self) -> None:
        assert classify_base_relation(
            's1', main_sha='m1', base_landed=False,
            stacked_on={'s1'}, rebased_heads=set(),
        ) is BaseRelation.STACKED

    def test_frontier_relations_win_over_a_landed_base(self) -> None:
        assert classify_base_relation(
            's1', main_sha='m1', base_landed=True,
            stacked_on={'s1'}, rebased_heads=set(),
        ) is BaseRelation.STACKED
        assert classify_base_relation(
            'r1', main_sha='m1', base_landed=True,
            stacked_on=set(), rebased_heads={'r1'},
        ) is BaseRelation.REBASED_HEAD

    def test_a_landed_base_behind_mains_tip_is_older_main(self) -> None:
        assert classify_base_relation(
            'old', main_sha='m1', base_landed=True,
            stacked_on={'s1'}, rebased_heads={'r1'},
        ) is BaseRelation.OLDER_MAIN

    def test_an_unlanded_base_off_the_frontier_is_unlanded(self) -> None:
        assert classify_base_relation(
            'old', main_sha='m1', base_landed=False,
            stacked_on={'s1'}, rebased_heads={'r1'},
        ) is BaseRelation.UNLANDED

    def test_undecided_landedness_is_unknown_not_stale(self) -> None:
        assert classify_base_relation(
            'old', main_sha='m1', base_landed=None,
            stacked_on={'s1'}, rebased_heads={'r1'},
        ) is None

    def test_unreadable_main_and_unknown_base_is_unknown(self) -> None:
        assert classify_base_relation(
            'old', main_sha=None, base_landed=None,
            stacked_on={'s1'}, rebased_heads={'r1'},
        ) is None

    def test_unreadable_main_still_classifies_a_stacked_base(self) -> None:
        assert classify_base_relation(
            's1', main_sha=None, base_landed=None,
            stacked_on={'s1'}, rebased_heads=set(),
        ) is BaseRelation.STACKED

    def test_whitespace_around_shas_is_stripped(self) -> None:
        assert classify_base_relation(
            ' m1\n', main_sha='m1\n', base_landed=True,
            stacked_on=set(), rebased_heads=set(),
        ) is BaseRelation.MAIN
        assert classify_base_relation(
            's1\n', main_sha='m1', base_landed=False,
            stacked_on={' s1 '}, rebased_heads=set(),
        ) is BaseRelation.STACKED
        assert classify_base_relation(
            'r1 ', main_sha='m1', base_landed=False,
            stacked_on=set(), rebased_heads={'\nr1'},
        ) is BaseRelation.REBASED_HEAD


class TestMergeVerifyDispatchFacts:
    def test_event_fields_are_plain_strings(self) -> None:
        facts = MergeVerifyDispatchFacts(
            runner_reason=RunnerReason.REMOTE_BUSY,
            base_relation=BaseRelation.STACKED,
        )
        fields = facts.event_fields()
        assert fields == {
            'runner_reason': 'remote_busy', 'base_relation': 'stacked',
            'chain_depth_reason': None, 'anchor_reason': None,
            'chain_truncated_reason': None, 'chain_truncated_at': None, 'chain_id': None,
        }
        assert type(fields['runner_reason']) is str
        assert type(fields['base_relation']) is str

    def test_event_fields_of_no_facts_are_present_and_null(self) -> None:
        assert MergeVerifyDispatchFacts().event_fields() == {
            'runner_reason': None, 'base_relation': None, 'chain_depth_reason': None,
            'anchor_reason': None, 'chain_truncated_reason': None, 'chain_truncated_at': None,
            'chain_id': None,
        }

    def test_as_retry_marks_the_held_host_and_keeps_the_base(self) -> None:
        original = MergeVerifyDispatchFacts(
            runner_reason=RunnerReason.PREFER_REMOTE_FREE,
            base_relation=BaseRelation.MAIN,
        )
        retry = original.as_retry()
        assert retry is not original
        assert retry.runner_reason is RunnerReason.RETRY_HELD_HOST
        assert retry.base_relation is BaseRelation.MAIN
        assert original.runner_reason is RunnerReason.PREFER_REMOTE_FREE

    def test_local_only_has_no_base_relation(self) -> None:
        facts = MergeVerifyDispatchFacts.local_only()
        assert facts.runner_reason is RunnerReason.LOCAL_ONLY_RULE
        assert facts.base_relation is None

    def test_is_frozen(self) -> None:
        pytest.raises(
            dataclasses.FrozenInstanceError, setattr,
            MergeVerifyDispatchFacts(), 'runner_reason', RunnerReason.LOCAL_BUSY,
        )


def _cost_rule_reason() -> ChainDepthReason:
    return ChainDepthReason.cost_rule(pass_estimate=0.86, queue_depth=6)


class TestChainDepthReason:
    def test_is_frozen(self) -> None:
        pytest.raises(
            dataclasses.FrozenInstanceError, setattr,
            _cost_rule_reason(), 'queue_depth', 1,
        )

    def test_wire_of_the_cost_rules_choice_has_no_row(self) -> None:
        wire = _cost_rule_reason().wire()
        assert wire == {
            'basis': 'cost_rule',
            'pass_estimate': 0.86,
            'row': None,
            'queue_depth': 6,
        }
        assert type(wire['basis']) is str


class TestChainDepthReasonOnTheRow:
    def test_with_chain_depth_reason_is_a_new_value(self) -> None:
        original = MergeVerifyDispatchFacts(runner_reason=RunnerReason.REMOTE_BUSY)
        reasoned = original.with_chain_depth_reason(_cost_rule_reason())
        assert reasoned is not original
        assert original.chain_depth_reason is None
        assert reasoned.chain_depth_reason == _cost_rule_reason()
        assert reasoned.runner_reason is RunnerReason.REMOTE_BUSY

    def test_event_fields_carry_the_wire_shape(self) -> None:
        facts = MergeVerifyDispatchFacts().with_chain_depth_reason(_cost_rule_reason())
        assert facts.event_fields()['chain_depth_reason'] == _cost_rule_reason().wire()

    def test_event_fields_carry_the_cost_rules_reason(self) -> None:
        reason = ChainDepthReason.cost_rule(pass_estimate=0.86, queue_depth=6)
        facts = MergeVerifyDispatchFacts().with_chain_depth_reason(reason)
        assert facts.event_fields()['chain_depth_reason'] == {
            'basis': 'cost_rule', 'pass_estimate': 0.86, 'row': None, 'queue_depth': 6,
        }

    def test_reason_survives_covering_and_retry(self) -> None:
        members = ChainMembers(('mr-a', 'mr-b'), ('101', '102'))
        facts = (
            MergeVerifyDispatchFacts(runner_reason=RunnerReason.PREFER_REMOTE_FREE)
            .with_chain_depth_reason(_cost_rule_reason())
            .covering(members)
            .as_retry()
        )
        assert facts.chain_depth_reason == _cost_rule_reason()
        assert facts.members == members
        assert facts.event_fields()['chain_depth_reason'] == _cost_rule_reason().wire()


class TestAnchorReasonOnTheRow:
    def test_event_fields_write_the_reason_value(self) -> None:
        facts = MergeVerifyDispatchFacts(anchor_reason=RemergeReason.NO_PERMIT)
        assert facts.event_fields()['anchor_reason'] == 'no_permit'
        assert type(facts.event_fields()['anchor_reason']) is str

    def test_a_default_row_writes_no_reason(self) -> None:
        assert MergeVerifyDispatchFacts().event_fields()['anchor_reason'] is None

    def test_with_anchor_reason_is_a_new_frozen_value(self) -> None:
        original = MergeVerifyDispatchFacts(runner_reason=RunnerReason.REMOTE_BUSY)
        reasoned = original.with_anchor_reason(RemergeReason.LIVE_TIP)
        assert reasoned is not original
        assert original.anchor_reason is None
        assert reasoned.anchor_reason is RemergeReason.LIVE_TIP
        assert reasoned.runner_reason is RunnerReason.REMOTE_BUSY
        pytest.raises(
            dataclasses.FrozenInstanceError, setattr,
            reasoned, 'anchor_reason', RemergeReason.NO_TIP,
        )

    def test_reason_survives_covering_and_retry(self) -> None:
        facts = (
            MergeVerifyDispatchFacts(runner_reason=RunnerReason.PREFER_REMOTE_FREE)
            .with_anchor_reason(RemergeReason.NO_PERMIT)
            .covering(ChainMembers(('mr-a',), ('101',)))
            .as_retry()
        )
        assert facts.event_fields()['anchor_reason'] == 'no_permit'


_CONFLICT_AT_B3 = ChainTruncation(reason='conflict', at_task_id='b3')


class TestChainTruncationOnTheRow:
    def test_event_fields_write_the_reason_and_the_first_request_left_out(self) -> None:
        fields = MergeVerifyDispatchFacts().truncated_by(_CONFLICT_AT_B3).event_fields()
        assert fields['chain_truncated_reason'] == 'conflict'
        assert fields['chain_truncated_at'] == 'b3'
        assert type(fields['chain_truncated_reason']) is str
        assert type(fields['chain_truncated_at']) is str

    def test_truncated_by_is_a_new_frozen_value(self) -> None:
        original = MergeVerifyDispatchFacts(runner_reason=RunnerReason.REMOTE_BUSY)
        truncated = original.truncated_by(_CONFLICT_AT_B3)
        assert truncated is not original
        assert original.truncation is None
        assert truncated.truncation == _CONFLICT_AT_B3
        assert truncated.runner_reason is RunnerReason.REMOTE_BUSY
        pytest.raises(
            dataclasses.FrozenInstanceError, setattr, truncated, 'truncation', None,
        )

    def test_truncation_survives_covering_reasons_and_retry(self) -> None:
        facts = (
            MergeVerifyDispatchFacts(runner_reason=RunnerReason.PREFER_REMOTE_FREE)
            .truncated_by(_CONFLICT_AT_B3)
            .covering(ChainMembers(('mr-a', 'mr-b'), ('b1', 'b2')))
            .with_chain_depth_reason(_cost_rule_reason())
            .with_anchor_reason(RemergeReason.LIVE_TIP)
            .as_retry()
        )
        assert facts.truncation == _CONFLICT_AT_B3
        fields = facts.event_fields()
        assert (fields['chain_truncated_reason'], fields['chain_truncated_at']) == ('conflict', 'b3')

    def test_a_screen_truncation_is_recorded_on_the_row(self) -> None:
        screened = ChainTruncation('screen_failed', 'b4')
        assert screened.event_fields() == {
            'chain_truncated_reason': 'screen_failed', 'chain_truncated_at': 'b4',
        }
        fields = MergeVerifyDispatchFacts().truncated_by(
            ChainTruncation.of('screen_failed', 'b4'),
        ).event_fields()
        assert (fields['chain_truncated_reason'], fields['chain_truncated_at']) == ('screen_failed', 'b4')


class TestChainIdOnTheRow:
    """A round's tip verify names its round (plans/merge-chain-visibility-prd.md §8.1, task 10759)."""

    def test_a_verify_outside_a_round_writes_a_null_chain_id(self) -> None:
        assert MergeVerifyDispatchFacts().event_fields()['chain_id'] is None

    def test_with_chain_id_writes_it(self) -> None:
        assert MergeVerifyDispatchFacts().with_chain_id('ch-1').event_fields()['chain_id'] == 'ch-1'

    def test_chain_id_survives_covering_truncation_and_retry(self) -> None:
        facts = (
            MergeVerifyDispatchFacts(runner_reason=RunnerReason.PREFER_REMOTE_FREE)
            .with_chain_id('ch-1')
            .covering(ChainMembers(('mr-a', 'mr-b'), ('b1', 'b2')))
            .truncated_by(_CONFLICT_AT_B3)
            .as_retry()
        )
        assert facts.event_fields()['chain_id'] == 'ch-1'


class TestChainTruncationInvariants:
    def test_of_nothing_is_no_truncation(self) -> None:
        assert ChainTruncation.of(None, None) is None

    def test_of_a_reason_and_a_task_is_that_truncation(self) -> None:
        assert ChainTruncation.of('conflict', 'b3') == _CONFLICT_AT_B3

    @pytest.mark.parametrize(
        ('reason', 'at'), [('conflict', None), (None, 'b3')], ids=['no_task', 'no_reason'],
    )
    def test_a_half_recorded_truncation_is_refused(
        self, reason: ChainTruncationReason | None, at: str | None,
    ) -> None:
        with pytest.raises(ChainTruncationViolation) as raised:
            ChainTruncation.of(reason, at)
        assert isinstance(raised.value, ValueError)
        message = str(raised.value)
        assert 'truncated_together' in message
        assert f'reason={reason!r}' in message and f'at_task_id={at!r}' in message

    def test_an_unknown_reason_is_refused_by_name(self) -> None:
        with pytest.raises(ChainTruncationViolation, match='gremlins'):
            dataclasses.replace(_CONFLICT_AT_B3, reason='gremlins')

    def test_an_empty_task_id_is_refused(self) -> None:
        with pytest.raises(ChainTruncationViolation, match='at_task_id'):
            ChainTruncation(reason='conflict', at_task_id='')


class TestClosedVocabulary:
    def test_runner_reason_values(self) -> None:
        assert {r.value for r in RunnerReason} == {
            'prefer_remote_free', 'remote_busy', 'remote_quarantined',
            'local_only_rule', 'gate_on_head_host', 'retry_held_host',
            'prefer_local_free', 'local_busy', 'local_last_resort', 'cross_check', 'drift_check',
        }

    def test_base_relation_values(self) -> None:
        assert {b.value for b in BaseRelation} == {
            'main', 'stacked', 'rebased_head', 'stale', 'older_main',
            'unlanded',
        }

    def test_chain_depth_basis_values(self) -> None:
        assert {b.value for b in ChainDepthBasis} == {'cost_rule'}

    def test_chain_truncation_reason_values(self) -> None:
        reasons = set(typing.get_args(ChainTruncationReason))
        assert reasons == {
            'conflict', 'train_request', 'stacked_on_unlanded_base', 'already_merged',
            'merge_error', 'lane_base_mismatch', 'screen_failed',
        }
        assert reasons == CHAIN_TRUNCATION_REASONS

    def test_only_merge_error_and_lane_base_mismatch_are_faults(self) -> None:
        assert {'merge_error', 'lane_base_mismatch'} == CHAIN_FAULT_REASONS
