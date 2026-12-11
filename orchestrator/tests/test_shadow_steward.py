"""The steward shadow shape's pure policy (task 5820): what production did, what the shadow did.

``production_reference`` classifies production's handling of one L0;
``recorded_action`` classifies the shadow arm's recorded escalation calls;
``StewardCellResult`` is one shadow L0 run's persisted result;
``StewardConclusions`` holds a conclusion until its cell can settle; and
``steward_arm_config`` names a session-mode arm as an eval candidate.
"""

from __future__ import annotations

import dataclasses
import json
from typing import Any, get_args

import pytest
from _steward_shadow_doubles import session_mode_refusal
from escalation.action_effects import ACTION_EFFECTS
from escalation.queue import Escalation, EscalationQueue
from shared.task_statuses import TaskStatus

from orchestrator.evals.metrics import RoleUnderTest
from orchestrator.evals.results import ResultLoadError
from orchestrator.shadow_eval import candidate_has_credentials, cost_basis_of, shape_admits
from orchestrator.shadow_steward import (
    ProductionL0Record,
    RecordedCall,
    StewardCellResult,
    StewardConclusions,
    load_steward_result,
    production_reference,
    recorded_action,
    steward_arm_config,
    write_steward_result,
)
from orchestrator.shadow_types import CostBasis, ReferenceKind, ShadowShape, StewardAction
from orchestrator.steward_session_mode import STEWARD_SESSION_MODES
from orchestrator.workflow_types import (
    StewardBudgetExhausted,
    StewardInterrupted,
    StewardOutcome,
    StewardReescalatedL1,
    StewardResolved,
    StewardTerminalDecision,
)

_RK = ReferenceKind

# One instance of every StewardOutcome variant, with what it says on its own
# (None: the escalation record decides).
_OUTCOME_VERDICTS: list[tuple[StewardOutcome, ReferenceKind | None]] = [
    (StewardReescalatedL1(esc_id='esc-42-9'), _RK.L0_ESCALATED),
    (StewardBudgetExhausted(), _RK.L0_ESCALATED),
    (StewardInterrupted(reason='timeout', wip_commits_present=False), _RK.L0_ESCALATED),
    (StewardInterrupted(reason='attempt_cap', wip_commits_present=False), _RK.L0_ESCALATED),
    (StewardInterrupted(reason='timeout', wip_commits_present=True), _RK.L0_ABANDONED),
    (StewardInterrupted(reason='attempt_cap', wip_commits_present=True), _RK.L0_ABANDONED),
    (StewardResolved(resolution_text='fixed'), None),
    (StewardTerminalDecision(new_status=TaskStatus.DONE), None),
]

_RECORD_VERDICTS: list[tuple[ProductionL0Record | None, ReferenceKind | None]] = [
    (ProductionL0Record('resolved', 0), _RK.L0_RESOLVED),
    (ProductionL0Record('dismissed', 0), _RK.L0_DISMISSED),
    (ProductionL0Record('pending', 0), None),
    (None, None),
    (ProductionL0Record('pending', 2), _RK.L0_ESCALATED),
    (ProductionL0Record('resolved', 2), _RK.L0_ESCALATED),
    (ProductionL0Record('dismissed', 2), _RK.L0_ESCALATED),
]


class TestProductionReference:
    def test_every_outcome_variant_is_classified(self):
        variants = {type(outcome) for outcome, _ in _OUTCOME_VERDICTS}
        assert variants == set(get_args(StewardOutcome))

    @pytest.mark.parametrize(
        ('outcome', 'kind'),
        [(o, k) for o, k in _OUTCOME_VERDICTS if k is not None],
        ids=repr,
    )
    @pytest.mark.parametrize('record', [record for record, _ in _RECORD_VERDICTS], ids=repr)
    def test_an_outcome_that_says_enough_decides_whatever_the_record(self, outcome, kind, record):
        assert production_reference(outcome, record) is kind

    @pytest.mark.parametrize(
        'outcome',
        [o for o, k in _OUTCOME_VERDICTS if k is None] + [None],
        ids=repr,
    )
    @pytest.mark.parametrize(('record', 'kind'), _RECORD_VERDICTS, ids=repr)
    def test_otherwise_the_record_decides(self, outcome, record, kind):
        assert production_reference(outcome, record) is kind

    def test_the_view_reads_a_record_production_parked(self, tmp_path):
        queue = EscalationQueue(tmp_path / 'escalations')
        escalation = Escalation(
            id=queue.make_id('42'),
            task_id='42',
            agent_role='implementer',
            severity='blocking',
            category='design_concern',
            summary='the implementer needs a ruling',
        )
        queue.submit(escalation)

        queue.park(escalation.id, 'needs a human ruling', resolved_by='steward')

        parked = queue.get(escalation.id)
        assert parked is not None
        assert ProductionL0Record.of(parked) == ProductionL0Record('pending', 2)


def _call(tool: str, **arguments: Any) -> RecordedCall:
    return RecordedCall(tool=tool, arguments=arguments)


class TestRecordedAction:
    @pytest.mark.parametrize(
        ('action', 'expected'),
        [
            ('resume', StewardAction.RESOLVE),
            ('restart', StewardAction.RESOLVE),
            ('abandon', StewardAction.DISMISS),
            ('close_only', StewardAction.DISMISS),
            ('park', StewardAction.ESCALATE),
        ],
    )
    def test_a_resolve_issue_action_decides(self, action, expected):
        assert recorded_action([_call('resolve_issue', action=action)]) is expected

    def test_every_live_resolve_action_is_classified(self):
        live = {action for action, _, _ in ACTION_EFFECTS}
        for action in live:
            assert recorded_action([_call('resolve_issue', action=action)]) is not StewardAction.NONE

    def test_the_last_resolve_issue_wins(self):
        calls = [_call('resolve_issue', action='park'), _call('resolve_issue', action='resume')]
        assert recorded_action(calls) is StewardAction.RESOLVE

    def test_a_resolve_issue_outranks_an_earlier_escalation(self):
        calls = [_call('escalate_blocker', summary='s'), _call('resolve_issue', action='close_only')]
        assert recorded_action(calls) is StewardAction.DISMISS

    @pytest.mark.parametrize('tool', ['escalate_blocker', 'escalate_info'])
    def test_an_escalation_without_a_resolve_is_escalate(self, tool):
        assert recorded_action([_call('get_escalation'), _call(tool)]) is StewardAction.ESCALATE

    @pytest.mark.parametrize(
        'calls',
        [[], [_call('get_escalation')], [_call('merge_request')], [_call('get_pending_escalations')]],
        ids=['none', 'read', 'merge-request', 'pending-read'],
    )
    def test_reads_and_a_merge_request_alone_are_none(self, calls):
        assert recorded_action(calls) is StewardAction.NONE


def _result(**overrides: Any) -> StewardCellResult:
    fields: dict[str, Any] = {
        'escalation_id': 'esc-42-1',
        'arm': 'resume',
        'production_mode': 'fresh_per_l0',
        'cost_usd': 0.42,
        'turns': 7,
        'duration_ms': 61_000,
        'budget_killed': False,
        'fresh_fallbacks': 0,
        'resumed_session': True,
        'action': StewardAction.RESOLVE,
        'calls': (_call('resolve_issue', action='resume', escalation_id='esc-42-1'),),
        'committed': True,
        'verify_passed': True,
        'served_model': 'claude-opus-4-7',
    }
    fields.update(overrides)
    return StewardCellResult(**fields)



class TestStewardCellResult:
    def test_a_valid_result_constructs_and_is_frozen(self):
        result = _result()
        for field in dataclasses.fields(result):
            with pytest.raises(dataclasses.FrozenInstanceError):
                setattr(result, field.name, getattr(result, field.name))

    @pytest.mark.parametrize('field', ['cost_usd', 'turns', 'duration_ms', 'fresh_fallbacks'])
    def test_a_negative_measure_is_refused_naming_it(self, field):
        with pytest.raises(ValueError) as excinfo:
            _result(**{field: -1})
        assert field in str(excinfo.value)
        assert '-1' in str(excinfo.value)

    def test_a_verify_verdict_without_a_commit_is_refused(self):
        with pytest.raises(ValueError, match='verify_passed'):
            _result(committed=False, verify_passed=False)

    def test_a_commit_without_a_verify_verdict_is_refused(self):
        with pytest.raises(ValueError, match='verify_passed'):
            _result(committed=True, verify_passed=None)

    def test_no_commit_and_no_verdict_constructs(self):
        assert _result(committed=False, verify_passed=None).verify_passed is None

    @pytest.mark.parametrize(
        'result',
        [_result(), _result(committed=False, verify_passed=None, served_model=None, calls=())],
        ids=['full', 'minimal'],
    )
    def test_to_dict_round_trips_exactly(self, result):
        assert StewardCellResult.from_dict(json.loads(json.dumps(result.to_dict()))) == result

    @pytest.mark.parametrize(
        ('field', 'value'), [('action', 'shrug'), ('arm', 'carry'), ('production_mode', 'carry')],
    )
    def test_from_dict_refuses_an_unknown_vocabulary_value(self, field, value):
        raw = {**_result().to_dict(), field: value}
        with pytest.raises(ValueError, match=repr(value)):
            StewardCellResult.from_dict(raw)

    @pytest.mark.parametrize('field', ['arm', 'production_mode'])
    def test_from_dict_refuses_an_unknown_session_mode_as_the_axis_does(self, field):
        raw = {**_result().to_dict(), field: 'carry'}
        with pytest.raises(ValueError, match=session_mode_refusal('carry')):
            StewardCellResult.from_dict(raw)

    def test_write_then_load_round_trips(self, tmp_path):
        path = tmp_path / 'cell' / 'steward_result.json'
        write_steward_result(path, _result())
        assert load_steward_result(path) == _result()

    @pytest.mark.parametrize(
        'content', ['not json', '[]', json.dumps({'escalation_id': 'x'})],
        ids=['garbage', 'list', 'partial'],
    )
    def test_an_unreadable_result_raises_naming_the_path(self, tmp_path, content):
        path = tmp_path / 'steward_result.json'
        path.write_text(content)
        with pytest.raises(ResultLoadError) as excinfo:
            load_steward_result(path)
        assert excinfo.value.path == path

    def test_a_missing_result_raises_naming_the_path(self, tmp_path):
        path = tmp_path / 'absent.json'
        with pytest.raises(ResultLoadError) as excinfo:
            load_steward_result(path)
        assert excinfo.value.path == path


class TestStewardConclusions:
    _RESOLVED = StewardResolved(resolution_text='ruled')
    _REESCALATED = StewardReescalatedL1(esc_id='esc-1-9')

    def test_outcome_of_returns_a_recorded_outcome_without_consuming_it(self):
        stash = StewardConclusions()
        stash.record('lin-1', 'esc-1', self._RESOLVED)
        assert stash.outcome_of('esc-1') == self._RESOLVED
        assert stash.outcome_of('esc-1') == self._RESOLVED

    def test_outcome_of_an_unknown_escalation_is_none(self):
        assert StewardConclusions().outcome_of('esc-9') is None

    def test_a_later_record_replaces_an_earlier_one(self):
        stash = StewardConclusions()
        stash.record('lin-1', 'esc-1', self._RESOLVED)
        stash.record('lin-1', 'esc-1', self._REESCALATED)
        assert stash.outcome_of('esc-1') == self._REESCALATED

    def test_discard_drops_only_that_escalations_entry(self):
        stash = StewardConclusions()
        stash.record('lin-1', 'esc-1', self._RESOLVED)
        stash.record('lin-1', 'esc-2', self._REESCALATED)

        stash.discard('esc-1')

        assert stash.outcome_of('esc-1') is None
        assert stash.outcome_of('esc-2') == self._REESCALATED

    def test_forget_drops_that_lineages_entries_except_the_kept_ones(self):
        stash = StewardConclusions()
        stash.record('lin-1', 'esc-1', self._RESOLVED)
        stash.record('lin-1', 'esc-2', self._REESCALATED)
        stash.record('lin-1', 'esc-3', self._RESOLVED)
        stash.record('lin-2', 'esc-4', self._REESCALATED)

        stash.forget('lin-1', keep=frozenset({'esc-2'}))

        assert stash.outcome_of('esc-1') is None
        assert stash.outcome_of('esc-2') == self._REESCALATED
        assert stash.outcome_of('esc-3') is None
        assert stash.outcome_of('esc-4') == self._REESCALATED


class TestStewardArmConfig:
    @pytest.mark.parametrize('arm', STEWARD_SESSION_MODES)
    def test_an_arm_is_a_metered_claude_steward_candidate_named_by_its_mode(self, arm):
        config = steward_arm_config(arm, model='opus', effort='high', max_turns=60)
        assert config.name == arm
        assert config.backend == 'claude'
        assert config.model == 'opus'
        assert config.effort == 'high'
        assert config.max_turns == 60
        assert config.role is RoleUnderTest.STEWARD
        assert cost_basis_of(config) is CostBasis.METERED
        assert candidate_has_credentials(config)

    @pytest.mark.parametrize('shape', list(ShadowShape), ids=lambda s: s.value)
    def test_only_the_steward_shape_admits_an_arm(self, shape):
        config = steward_arm_config('resume', model='opus', effort='high', max_turns=60)
        assert shape_admits(shape, config.role) is (shape is ShadowShape.STEWARD)

    @pytest.mark.parametrize('arm', ['carry'])
    def test_an_unknown_arm_is_refused_naming_it(self, arm):
        with pytest.raises(ValueError, match=session_mode_refusal(arm)):
            steward_arm_config(arm, model='opus', effort='high', max_turns=60)

