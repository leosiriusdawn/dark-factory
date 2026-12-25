"""The ordered, pure refusal gates of ``resolve_issue`` and ``promote_to_l2``.

Pins ``escalation/src/escalation/ladder_gates.py``: the ``Refusal`` value and
``first_refusal`` contract, then each gate over an in-memory input with no
queue, then each table's order (its one home).
"""

from __future__ import annotations

import operator
from collections.abc import Mapping
from dataclasses import FrozenInstanceError, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TypeVar

import pytest
from _ladder_fixtures import EVAL_FIXTURE_ID, SWEEP_EVIDENCE

from escalation.abandon_children import AbandonDispositions
from escalation.action_effects import (
    ACTION_EFFECTS,
    ANY,
    WORKFLOW_PARK,
    ActionPrecondition,
    RecordDisposition,
    TaskEffect,
    effect_for,
)
from escalation.authority import (
    EXECUTOR_IDENTITY,
    L2_AUTO_CLOSE_ALLOWLIST,
    PROMOTE_ALLOWED,
    WATCHER_AUTO_IDENTITY,
    ClassSwitch,
)
from escalation.ladder_gates import (
    PRECONDITION_CHECKS,
    PROMOTE_CALLER_GATES,
    PROMOTE_GATES,
    RESOLVE_GATES,
    Gate,
    PromoteCaller,
    PromoteGateInput,
    Refusal,
    ResolveGateInput,
    action_preconditions,
    already_clustered,
    automated_seat_close,
    capability_ceiling,
    declared_pin,
    duplicate_of_survivor,
    eval_lane_members,
    eval_lane_task,
    first_refusal,
    identity_policy,
    info_only,
    promote_identity,
    sentinel_subject,
    sentinel_task_id,
    table_b,
)
from escalation.models import CallerChannel, CallerIdentity, Escalation, ResolveAction
from escalation.policy_gate import cascade_candidates, read_class_states
from escalation.policy_state import PolicyStateUnreadable
from escalation.task_status import TaskStatusLookup, TaskStatusUnavailable


class TestRefusal:
    def test_response_is_facts_plus_code_and_gate(self) -> None:
        refusal = Refusal(gate='g', code='c', facts={'error': 'm', 'k': [1]})
        assert refusal.response() == {'error': 'm', 'k': [1], 'code': 'c', 'gate': 'g'}

    @pytest.mark.parametrize(
        ('kwargs', 'named'),
        [
            ({'gate': '', 'code': 'c', 'facts': {}}, 'gate'),
            ({'gate': 'g', 'code': '', 'facts': {}}, 'code'),
            ({'gate': 'g', 'code': 'c', 'facts': {'code': 'x'}}, "'code'"),
            ({'gate': 'g', 'code': 'c', 'facts': {'gate': 'x'}}, "'gate'"),
        ],
    )
    def test_construction_refuses_a_malformed_shape(self, kwargs, named) -> None:
        with pytest.raises(ValueError, match='Refusal') as info:
            Refusal(**kwargs)
        assert named in str(info.value)

    def test_is_frozen(self) -> None:
        refusal = Refusal(gate='g', code='c', facts={'error': 'm'})
        pytest.raises(FrozenInstanceError, setattr, refusal, 'code', 'other')

    def test_facts_cannot_be_changed_through_it_or_its_source(self) -> None:
        source = {'error': 'm'}
        refusal = Refusal(gate='g', code='c', facts=source)
        pytest.raises(TypeError, operator.setitem, refusal.facts, 'error', 'changed')
        source['error'] = 'changed'
        source['extra'] = 'added'
        assert refusal.response() == {'error': 'm', 'code': 'c', 'gate': 'g'}

    def test_from_response_splits_code_off_a_wire_dict(self) -> None:
        refusal = Refusal.from_response('g', {'error': 'm', 'code': 'c', 'x': 1})
        assert refusal == Refusal('g', 'c', {'error': 'm', 'x': 1})

    def test_from_response_refuses_a_payload_without_a_code(self) -> None:
        with pytest.raises(ValueError, match='my_gate'):
            Refusal.from_response('my_gate', {'error': 'm'})


class TestFirstRefusal:
    def test_an_empty_table_admits(self) -> None:
        assert first_refusal((), object()) is None

    def test_every_admitting_gate_is_asked_once_in_order(self) -> None:
        ctx = object()
        calls: list[tuple[str, object]] = []

        def recorder(name: str):
            def gate(seen: object) -> Refusal | None:
                calls.append((name, seen))
                return None
            return gate

        assert first_refusal((recorder('a'), recorder('b'), recorder('c')), ctx) is None
        assert calls == [('a', ctx), ('b', ctx), ('c', ctx)]

    def test_the_first_refusal_answers_and_later_gates_are_not_asked(self) -> None:
        calls: list[str] = []
        refused = Refusal(gate='b', code='no', facts={'error': 'no'})

        def admit_a(_ctx: object) -> Refusal | None:
            calls.append('a')
            return None

        def refuse_b(_ctx: object) -> Refusal | None:
            calls.append('b')
            return refused

        def admit_c(_ctx: object) -> Refusal | None:
            calls.append('c')
            return None

        assert first_refusal((admit_a, refuse_b, admit_c), object()) is refused
        assert calls == ['a', 'b']


# ---------------------------------------------------------------------------
# resolve_issue gates
# ---------------------------------------------------------------------------

_NOW = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)

def _rec(**kw: Any) -> Escalation:
    kw.setdefault('id', 'esc-100-1')
    kw.setdefault('task_id', '100')
    kw.setdefault('agent_role', 'implementer')
    kw.setdefault('severity', 'blocking')
    kw.setdefault('category', 'scope_violation')
    kw.setdefault('summary', 'ladder gate test record')
    return Escalation(**kw)


def _sweep_l2() -> Escalation:
    return _rec(
        id='esc-sweep-1', task_id='main-sweep', level=2,
        category='infra_issue', agent_role='orchestrator-main-sweep',
    )


def _no_task_store(task_id: str) -> str | None:
    raise TaskStatusUnavailable(f'no task store in this test; asked for task {task_id!r}')


def _store_reading(status: str | None) -> TaskStatusLookup:
    def read(_task_id: str) -> str | None:
        return status

    return read


def _resolve_input(
    tmp_path: Path,
    *,
    action: str = 'close_only',
    rec: Escalation | None = None,
    members: tuple[Escalation | None, ...] = (),
    identity: str | None = None,
    levels: frozenset[int] | None = None,
    channel: CallerChannel | None = None,
    resolution: str = 'resolved in a test',
    resolution_class: str | None = None,
    ruled_by_human: bool | None = None,
    acknowledged_pins: tuple[str, ...] = (),
    class_states: Mapping[str, ClassSwitch] | PolicyStateUnreadable | None = None,
    duplicate_of: str | None = None,
    survivor: Escalation | None = None,
    task_status: TaskStatusLookup = _no_task_store,
) -> ResolveGateInput:
    rec = rec if rec is not None else _rec()
    return ResolveGateInput(
        action=action,
        resolution=resolution,
        resolution_class=resolution_class,
        ruled_by_human=ruled_by_human,
        caller=_caller_defaulting_in_process(identity, levels, channel),
        rec=rec,
        members=members,
        candidates=tuple(cascade_candidates(rec, members)),
        effect=effect_for(action, rec.level, rec.category),
        acknowledged_pins=acknowledged_pins,
        dispositions=AbandonDispositions(),
        class_states=class_states if class_states is not None else read_class_states(tmp_path),
        queue_kind='project',
        now=_NOW,
        duplicate_of=duplicate_of,
        survivor=survivor,
        task_status=task_status,
    )


def _caller_defaulting_in_process(
    identity: str | None = None,
    levels: frozenset[int] | None = None,
    channel: CallerChannel | None = None,
) -> CallerIdentity:
    """A parsed caller; the channel defaults to IDENTIFIED with an identity, else IN_PROCESS.

    test_authority.py::_caller_defaulting_unidentified defaults to UNIDENTIFIED instead: name
    the channel explicitly when a test's result depends on it.
    """
    if channel is None:
        channel = CallerChannel.IDENTIFIED if identity is not None else CallerChannel.IN_PROCESS
    return CallerIdentity(identity=identity, levels=levels, channel=channel)


def _promote_caller(
    identity: str | None = None,
    levels: frozenset[int] | None = None,
    channel: CallerChannel | None = None,
    *,
    task_id: str = '500',
) -> PromoteCaller:
    """A promote's caller, its channel defaulted as :func:`_caller_defaulting_in_process` does."""
    caller = _caller_defaulting_in_process(identity, levels, channel)
    return PromoteCaller(caller=caller, task_id=task_id)


_T = TypeVar('_T')


def _refused_by(gate: Gate[_T], ctx: _T) -> Refusal:
    refusal = gate(ctx)
    assert refusal is not None, f'{gate.__name__} admitted {ctx!r}'
    assert refusal.gate == gate.__name__
    return refusal


class TestCapabilityCeiling:
    def test_a_header_less_connection_is_unrestricted(self, tmp_path) -> None:
        assert capability_ceiling(_resolve_input(tmp_path, rec=_rec(level=2))) is None

    def test_a_levels_header_restricts_an_anonymous_connection(self, tmp_path) -> None:
        ctx = _resolve_input(tmp_path, rec=_rec(level=2), levels=frozenset({0, 1}))
        refusal = _refused_by(capability_ceiling, ctx)
        assert refusal.code == 'level_forbidden'
        assert dict(refusal.facts) == {
            'error': 'connection not permitted to change level-2 escalations',
        }

    @pytest.mark.parametrize('levels', [None, frozenset({0, 1, 2})])
    def test_the_role_ceiling_is_authoritative_and_a_header_only_narrows(
        self, tmp_path, levels,
    ) -> None:
        ctx = _resolve_input(
            tmp_path, action='resume', rec=_rec(level=2),
            identity=WATCHER_AUTO_IDENTITY, levels=levels,
        )
        assert _refused_by(capability_ceiling, ctx).code == 'level_forbidden'
        assert capability_ceiling(replace(ctx, rec=_rec(level=1))) is None

    def test_the_executor_identity_is_unrestricted(self, tmp_path) -> None:
        ctx = _resolve_input(tmp_path, rec=_rec(level=2), identity=EXECUTOR_IDENTITY)
        assert capability_ceiling(ctx) is None

    def test_the_carve_out_admits_an_allowlisted_close_with_its_evidence(self, tmp_path) -> None:
        assert 'superseded_main_sweep' in {row.policy_class for row in L2_AUTO_CLOSE_ALLOWLIST}
        ctx = _resolve_input(
            tmp_path, rec=_sweep_l2(), identity=WATCHER_AUTO_IDENTITY,
            resolution=SWEEP_EVIDENCE,
        )
        assert capability_ceiling(ctx) is None

    def test_the_carve_out_admits_close_only_and_nothing_else(self, tmp_path) -> None:
        ctx = _resolve_input(
            tmp_path, action='resume', rec=_sweep_l2(), identity=WATCHER_AUTO_IDENTITY,
            resolution=SWEEP_EVIDENCE,
        )
        assert _refused_by(capability_ceiling, ctx).code == 'level_forbidden'

    def test_the_carve_out_needs_its_evidence(self, tmp_path) -> None:
        ctx = _resolve_input(
            tmp_path, rec=_sweep_l2(), identity=WATCHER_AUTO_IDENTITY,
            resolution='closing it',
        )
        assert _refused_by(capability_ceiling, ctx).code == 'level_forbidden'

    def test_the_carve_out_never_refuses_within_the_ceiling(self, tmp_path) -> None:
        ctx = _resolve_input(
            tmp_path, rec=_rec(level=1), identity=WATCHER_AUTO_IDENTITY,
            resolution='closing it',
        )
        assert capability_ceiling(ctx) is None

    def test_a_stale_close_is_admitted_when_the_task_store_reads_done(self, tmp_path) -> None:
        ctx = _resolve_input(
            tmp_path, rec=_rec(level=2, category='task_failure'), identity=WATCHER_AUTO_IDENTITY,
            resolution='get_task 100 -> status: done', task_status=_store_reading('done'),
        )
        assert capability_ceiling(ctx) is None

    def test_a_stale_close_is_level_forbidden_when_the_task_store_reads_pending(
        self, tmp_path,
    ) -> None:
        ctx = _resolve_input(
            tmp_path, rec=_rec(level=2, category='task_failure'), identity=WATCHER_AUTO_IDENTITY,
            resolution='get_task 100 -> status: done', task_status=_store_reading('pending'),
        )
        assert _refused_by(capability_ceiling, ctx).code == 'level_forbidden'


class TestIdentityPolicy:
    def test_the_executor_must_state_a_resolution_class(self, tmp_path) -> None:
        ctx = _resolve_input(tmp_path, identity=EXECUTOR_IDENTITY)
        assert _refused_by(identity_policy, ctx).code == 'resolution_class_required'

    def test_the_executor_is_refused_on_an_unreadable_policy_state(self, tmp_path) -> None:
        ctx = _resolve_input(
            tmp_path, identity=EXECUTOR_IDENTITY, resolution_class='benign',
            class_states=PolicyStateUnreadable(tmp_path / 'state.json', 'not JSON'),
        )
        refusal = _refused_by(identity_policy, ctx)
        assert refusal.code == 'policy_state_unreadable'
        assert 'not JSON' in refusal.facts['error']

    def test_an_automated_seat_cannot_claim_a_human_ruling(self, tmp_path) -> None:
        ctx = _resolve_input(tmp_path, identity=WATCHER_AUTO_IDENTITY, ruled_by_human=True)
        assert _refused_by(identity_policy, ctx).code == 'ruled_by_human_forbidden'

    def test_a_header_less_connection_is_not_gated(self, tmp_path) -> None:
        assert identity_policy(_resolve_input(tmp_path, ruled_by_human=True)) is None

    def test_the_executor_stale_close_on_a_pending_task_is_not_corroborated(self, tmp_path) -> None:
        rec = _rec(
            level=2, category='task_failure', policy_class='stale_task_scoped',
            claimed_by=EXECUTOR_IDENTITY, claimed_at=_NOW.isoformat(),
        )
        ctx = _resolve_input(
            tmp_path, rec=rec, identity=EXECUTOR_IDENTITY, resolution_class='benign',
            resolution='get_task 100 -> status: done',
            class_states={'stale_task_scoped': ClassSwitch.LIVE},
            task_status=_store_reading('pending'),
        )
        refusal = _refused_by(identity_policy, ctx)
        assert refusal.code == 'level_forbidden'
        assert refusal.facts['policy_refusal'] == 'not_corroborated'
        assert identity_policy(replace(ctx, task_status=_store_reading('done'))) is None


class TestTableB:
    def test_an_unknown_action_is_an_illegal_transition(self, tmp_path) -> None:
        # The category is the record's EscalationCategory member, spelled by its repr, as
        # resolve_issue has always spelled it.
        refusal = _refused_by(table_b, _resolve_input(tmp_path, action='bogus'))
        assert refusal.code == 'illegal_transition'
        assert refusal.facts['error'] == (
            "illegal resolution: no TaskEffect for (action='bogus', level=0, "
            "category=<EscalationCategory.SCOPE_VIOLATION: 'scope_violation'>); expected action in "
            "['resume', 'restart', 'park', 'abandon', 'close_only']"
        )

    def test_a_known_action_is_admitted(self, tmp_path) -> None:
        assert table_b(_resolve_input(tmp_path, action='resume')) is None


def _stall(*, target: bool) -> Escalation:
    return _rec(
        id='esc-stall-1', task_id='__progress_stall__42', level=1,
        agent_role='orchestrator-progress-age', category='workflow_progress_stalled',
        summary='Task 42 recorded no runs.db event',
        target_task_id='42' if target else None,
    )


class TestSentinelSubject:
    def test_a_restart_on_an_untargeted_sentinel_record_names_no_task(self, tmp_path) -> None:
        ctx = _resolve_input(tmp_path, action='restart', rec=_stall(target=False))
        assert _refused_by(sentinel_subject, ctx).code == 'ruling_names_no_task'

    def test_a_resume_is_not_a_teardown(self, tmp_path) -> None:
        ctx = _resolve_input(tmp_path, action='resume', rec=_stall(target=False))
        assert sentinel_subject(ctx) is None

    def test_an_illegal_action_abstains(self, tmp_path) -> None:
        ctx = _resolve_input(tmp_path, action='bogus', rec=_stall(target=False))
        assert ctx.effect is None
        assert sentinel_subject(ctx) is None


class TestRecordDispositionInput:
    """The input's record disposition is the row's, not a copy keyed on the action name."""

    @pytest.mark.parametrize('action', [ResolveAction.PARK, ResolveAction.CLOSE_ONLY, ResolveAction.RESUME])
    def test_it_is_the_rows_record_disposition(self, tmp_path, action: ResolveAction) -> None:
        ctx = _resolve_input(tmp_path, action=action)
        assert ctx.record_disposition is ACTION_EFFECTS[(action, ANY, ANY)].record_disposition

    def test_an_illegal_action_has_none(self, tmp_path) -> None:
        assert _resolve_input(tmp_path, action='bogus').record_disposition is None

    @pytest.mark.parametrize(('action', 'archives'), [
        ('resume', True), ('restart', True), ('abandon', True), ('close_only', True),
        ('park', False), ('bogus', False),
    ])
    def test_archives_is_the_rows_answer(self, tmp_path, action: str, archives: bool) -> None:
        assert _resolve_input(tmp_path, action=action).archives is archives


class TestActionPreconditions:
    def test_parking_an_info_record_is_refused(self, tmp_path) -> None:
        info = _rec(severity='info', level=1)
        refusal = _refused_by(action_preconditions, _resolve_input(tmp_path, action='park', rec=info))
        assert refusal.code == 'park_on_info'
        assert refusal.facts['precondition'] == 'not_info_severity'
        assert refusal.facts['action'] == 'park'
        assert refusal.facts['escalation_id'] == info.id
        assert refusal.facts['task_id'] == info.task_id
        assert 'deferred' in refusal.facts['hint']
        assert info.id in refusal.facts['error']

    def test_a_row_without_the_precondition_admits_an_info_record(self, tmp_path) -> None:
        info = _rec(severity='info', level=1)
        assert action_preconditions(_resolve_input(tmp_path, action='close_only', rec=info)) is None

    def test_parking_a_blocking_record_is_admitted(self, tmp_path) -> None:
        assert action_preconditions(_resolve_input(tmp_path, action='park', rec=_rec(level=1))) is None

    def test_legality_is_read_from_the_row_not_the_action_name(self, tmp_path) -> None:
        info = _rec(severity='info', level=1)
        ctx = _resolve_input(tmp_path, action='park', rec=info)
        unconditional_park = TaskEffect('blocked', WORKFLOW_PARK, RecordDisposition.KEEP_OPEN_AT_L2)
        assert action_preconditions(replace(ctx, effect=unconditional_park)) is None

    def test_an_illegal_action_abstains(self, tmp_path) -> None:
        info = _rec(severity='info', level=1)
        ctx = _resolve_input(tmp_path, action='park', rec=info)
        assert action_preconditions(replace(ctx, effect=None)) is None

    def test_every_precondition_has_a_check(self) -> None:
        assert set(PRECONDITION_CHECKS) == set(ActionPrecondition)

    def test_a_check_answers_its_finding_and_the_gate_names_itself(self, tmp_path) -> None:
        info = _rec(severity='info', level=1)
        ctx = _resolve_input(tmp_path, action='park', rec=info)
        unmet = PRECONDITION_CHECKS[ActionPrecondition.NOT_INFO_SEVERITY](ctx)
        assert unmet is not None
        assert not isinstance(unmet, Refusal)
        assert unmet.code == 'park_on_info'
        assert {'gate', 'precondition', 'action'}.isdisjoint(unmet.facts)
        refusal = _refused_by(action_preconditions, ctx)
        assert refusal.response() == {
            **unmet.facts, 'precondition': 'not_info_severity', 'action': 'park',
            'code': 'park_on_info', 'gate': 'action_preconditions',
        }


class TestDuplicateOfSurvivor:
    _SURVIVOR = _rec(id='esc-100-0', status='dismissed')

    def _input(self, tmp_path, action: str, **kw: Any) -> ResolveGateInput:
        kw.setdefault('duplicate_of', self._SURVIVOR.id)
        kw.setdefault('survivor', self._SURVIVOR)
        return _resolve_input(tmp_path, action=action, **kw)

    def _assert_refused(self, ctx: ResolveGateInput) -> Refusal:
        refusal = _refused_by(duplicate_of_survivor, ctx)
        assert refusal.code == 'invalid_duplicate_of'
        assert set(refusal.facts) == {'error', 'escalation_id', 'duplicate_of', 'action'}
        assert refusal.facts['escalation_id'] == ctx.rec.id
        assert refusal.facts['duplicate_of'] == ctx.duplicate_of
        assert refusal.facts['action'] == ctx.action
        return refusal

    def test_no_duplicate_of_abstains(self, tmp_path) -> None:
        assert duplicate_of_survivor(_resolve_input(tmp_path, action='resume')) is None

    def test_an_illegal_action_abstains(self, tmp_path) -> None:
        ctx = self._input(tmp_path, 'bogus')
        assert ctx.effect is None
        assert duplicate_of_survivor(ctx) is None

    @pytest.mark.parametrize('action', ['close_only', 'abandon'])
    def test_a_dismissing_row_naming_another_record_is_admitted(self, tmp_path, action) -> None:
        assert duplicate_of_survivor(self._input(tmp_path, action)) is None

    @pytest.mark.parametrize(('action', 'disposition'), [
        ('resume', 'archive_resolved'),
        ('restart', 'archive_resolved'),
        ('park', 'keep_open_at_l2'),
    ])
    def test_a_row_that_does_not_dismiss_is_refused(self, tmp_path, action, disposition) -> None:
        refusal = self._assert_refused(self._input(tmp_path, action))
        assert disposition in refusal.facts['error']

    def test_naming_the_record_itself_is_refused(self, tmp_path) -> None:
        rec = _rec()
        ctx = self._input(tmp_path, 'close_only', rec=rec, duplicate_of=rec.id, survivor=rec)
        assert rec.id in self._assert_refused(ctx).facts['error']

    def test_a_survivor_in_neither_tier_is_refused(self, tmp_path) -> None:
        ctx = self._input(tmp_path, 'close_only', duplicate_of='esc-nowhere-1', survivor=None)
        assert 'esc-nowhere-1' in self._assert_refused(ctx).facts['error']

    def test_a_path_alias_of_the_survivor_is_refused(self, tmp_path) -> None:
        ctx = self._input(tmp_path, 'close_only', duplicate_of=f'./{self._SURVIVOR.id}')
        error = self._assert_refused(ctx).facts['error']
        assert repr(self._SURVIVOR.id) in error

    def test_a_path_alias_of_the_record_itself_is_refused(self, tmp_path) -> None:
        rec = _rec()
        ctx = self._input(tmp_path, 'close_only', rec=rec, duplicate_of=f'./{rec.id}', survivor=rec)
        assert 'itself' in self._assert_refused(ctx).facts['error']

    def test_a_non_dismissing_row_names_the_dismissing_actions(self, tmp_path) -> None:
        error = self._assert_refused(self._input(tmp_path, 'resume')).facts['error']
        assert 'dismiss=' not in error
        assert 'abandon or close_only' in error


class TestDeclaredPin:
    def _pinned_l2(self) -> tuple[Escalation, Escalation]:
        member = _rec(
            id='esc-200-1', task_id='200', level=1,
            pin_declared_by=['merge-queue'], pin_declared_reason='holds the lane',
        )
        return _rec(id='esc-l2-1', level=2, members=[member.id]), member

    def test_closing_a_declared_pin_is_refused(self, tmp_path) -> None:
        l2, member = self._pinned_l2()
        ctx = _resolve_input(tmp_path, rec=l2, members=(member,))
        refusal = _refused_by(declared_pin, ctx)
        assert refusal.code == 'declared_pin_refused'
        assert refusal.facts['declared_pins'] == [
            {'escalation_id': member.id, 'declared_by': ['merge-queue'], 'reason': 'holds the lane'},
        ]

    def test_an_acknowledged_pin_is_admitted(self, tmp_path) -> None:
        l2, member = self._pinned_l2()
        ctx = _resolve_input(tmp_path, rec=l2, members=(member,), acknowledged_pins=(member.id,))
        assert declared_pin(ctx) is None

    def test_the_park_branch_abstains(self, tmp_path) -> None:
        l2, member = self._pinned_l2()
        assert declared_pin(_resolve_input(tmp_path, action='park', rec=l2, members=(member,))) is None


class TestAutomatedSeatClose:
    def _residue_cluster(self) -> tuple[Escalation, Escalation]:
        residue = _rec(
            id='esc-300-1', task_id='300', level=1, agent_role='reconciliation',
            cancel_children=[{'task_id': 3001}],
        )
        return _rec(id='esc-l2-2', level=1, members=[residue.id]), residue

    def test_the_watcher_may_not_archive_a_residue_record(self, tmp_path) -> None:
        l2, residue = self._residue_cluster()
        ctx = _resolve_input(tmp_path, rec=l2, members=(residue,), identity=WATCHER_AUTO_IDENTITY)
        refusal = _refused_by(automated_seat_close, ctx)
        assert refusal.code == 'cancel_children_residue_requires_late_disposition'

    def test_the_park_branch_abstains(self, tmp_path) -> None:
        l2, residue = self._residue_cluster()
        ctx = _resolve_input(
            tmp_path, action='park', rec=l2, members=(residue,), identity=WATCHER_AUTO_IDENTITY,
        )
        assert automated_seat_close(ctx) is None

    def test_a_header_less_connection_is_admitted(self, tmp_path) -> None:
        l2, residue = self._residue_cluster()
        assert automated_seat_close(_resolve_input(tmp_path, rec=l2, members=(residue,))) is None


class TestResolveTable:
    def test_the_documented_precedence(self) -> None:
        assert (
            capability_ceiling, identity_policy, table_b, sentinel_subject,
            action_preconditions, duplicate_of_survivor, declared_pin, automated_seat_close,
        ) == RESOLVE_GATES

    def test_the_input_is_frozen(self, tmp_path) -> None:
        ctx = _resolve_input(tmp_path)
        pytest.raises(FrozenInstanceError, setattr, ctx, 'action', 'resume')


# ---------------------------------------------------------------------------
# promote_to_l2 gates
# ---------------------------------------------------------------------------

_CONTAINMENT_ADVICE = (
    '; eval-lane escalations are contained to the eval harness '
    'and never promoted to the human L2 queue. Close the eval-lane L1(s) '
    "with resolve_issue(action='close_only', resolution_class='benign') "
    'and re-promote only the production members, if any, under a '
    'production task_id.'
)


def _promote_input(**kw: Any) -> PromoteGateInput:
    member = _rec(id='esc-500-1', task_id='500', level=1)
    kw.setdefault('task_id', '500')
    kw.setdefault('explicit_severity', None)
    kw.setdefault('derived_severity', 'blocking')
    kw.setdefault('joining', {member.id: member})
    kw.setdefault('claimed', {})
    kw.setdefault('usable_ids', (member.id,))
    kw.setdefault('unusable_ids', ())
    kw.setdefault('sentinel_task_ids', frozenset())
    kw.setdefault('eval_lane_members', {})
    kw.setdefault('fold_target', None)
    return PromoteGateInput(**kw)


class TestPromoteIdentity:
    @pytest.mark.parametrize('channel', [CallerChannel.UNIDENTIFIED, CallerChannel.IN_PROCESS])
    def test_a_header_less_caller_is_admitted(self, channel: CallerChannel) -> None:
        """Admitted and warned (S2 ε) until ο refuses an unidentified promote."""
        assert promote_identity(_promote_caller(channel=channel)) is None

    @pytest.mark.parametrize('identity', sorted(PROMOTE_ALLOWED))
    def test_every_allowed_identity_is_admitted(self, identity) -> None:
        assert promote_identity(_promote_caller(identity)) is None

    def test_the_watcher_is_admitted_by_identity_whatever_its_ceiling(self) -> None:
        """Identity first: the auto-watcher's {0,1} ceiling is not asked about level 2."""
        assert promote_identity(_promote_caller(WATCHER_AUTO_IDENTITY, frozenset({0, 1}))) is None

    def test_a_human_identity_with_no_levels_is_admitted(self) -> None:
        assert promote_identity(_promote_caller('interactive')) is None

    def test_any_other_identity_is_level_forbidden(self) -> None:
        caller = _promote_caller('not-a-promote-identity')
        refusal = _refused_by(promote_identity, caller)
        assert refusal.response() == {
            'error': "identity 'not-a-promote-identity' is not permitted to mint L2 escalations",
            'code': 'level_forbidden',
            'gate': 'promote_identity',
        }

    def test_levels_without_identity_lacking_level_2_are_level_forbidden(self) -> None:
        """PRD row 18: a levels header such as '0,1' with no identity may not mint an L2."""
        refusal = promote_identity(
            _promote_caller(levels=frozenset({0, 1}), channel=CallerChannel.UNIDENTIFIED),
        )
        assert refusal == Refusal(
            gate='promote_identity', code='level_forbidden',
            facts={'error': 'connection not permitted to mint level-2 escalations'},
        )

    def test_levels_without_identity_including_level_2_are_admitted(self) -> None:
        assert promote_identity(
            _promote_caller(levels=frozenset({0, 1, 2}), channel=CallerChannel.UNIDENTIFIED),
        ) is None


class TestEvalLaneTask:
    def test_an_eval_fixture_task_id_is_contained(self) -> None:
        refusal = _refused_by(
            eval_lane_task, _promote_caller(task_id=EVAL_FIXTURE_ID),
        )
        assert refusal.response() == {
            'error': (
                f"task_id '{EVAL_FIXTURE_ID}' is an eval-lane artifact "
                f'(fixture-task-id:{EVAL_FIXTURE_ID})' + _CONTAINMENT_ADVICE
            ),
            'code': 'eval_lane_contained',
            'gate': 'eval_lane_task',
        }

    def test_a_production_task_id_is_admitted(self) -> None:
        assert eval_lane_task(_promote_caller(task_id='3096')) is None


class TestAlreadyClustered:
    def test_no_joining_member_is_refused(self) -> None:
        claimed = {'esc-500-1': ['esc-l2-9']}
        refusal = _refused_by(
            already_clustered, _promote_input(joining={}, claimed=claimed, usable_ids=()),
        )
        assert refusal.response() == {
            'status': 'refused',
            'code': 'members_already_clustered',
            'claimed': claimed,
            'next_action': 'amend or fold into the named parent instead',
            'gate': 'already_clustered',
        }

    def test_a_joining_member_is_admitted(self) -> None:
        assert already_clustered(_promote_input()) is None


class TestEvalLaneMembers:
    def test_each_flagged_member_is_named_with_its_reason(self) -> None:
        flagged = {'esc-500-1': 'fixture-task-id:x', 'esc-500-2': 'eval-worktree:/w'}
        refusal = _refused_by(eval_lane_members, _promote_input(eval_lane_members=flagged))
        assert refusal.response() == {
            'error': (
                'member(s) esc-500-1 (fixture-task-id:x), esc-500-2 (eval-worktree:/w) '
                'are eval-lane artifacts' + _CONTAINMENT_ADVICE
            ),
            'code': 'eval_lane_contained',
            'gate': 'eval_lane_members',
        }

    def test_no_flagged_member_is_admitted(self) -> None:
        assert eval_lane_members(_promote_input()) is None


class TestInfoOnly:
    def test_an_info_derived_cluster_is_refused(self) -> None:
        ctx = _promote_input(
            derived_severity='info', usable_ids=('esc-500-1',), unusable_ids=('esc-404-1',),
        )
        refusal = _refused_by(info_only, ctx)
        assert refusal.response() == {
            'status': 'refused',
            'code': 'info_only_cluster',
            'members': ['esc-500-1'],
            'unusable': ['esc-404-1'],
            'derived_severity': 'info',
            'next_action': (
                "close the listed info members at L1 (resolve_issue action='close_only'), "
                'or, if your analysis finds the cluster collectively blocking, re-issue '
                'promote_to_l2 with an explicit severity'
            ),
            'gate': 'info_only',
        }

    def test_an_explicit_severity_is_admitted(self) -> None:
        assert info_only(_promote_input(explicit_severity='info', derived_severity=None)) is None

    def test_a_blocking_derived_cluster_is_admitted(self) -> None:
        assert info_only(_promote_input(derived_severity='blocking')) is None


class TestSentinelTaskId:
    def test_a_create_under_a_real_id_for_sentinel_members_is_refused(self) -> None:
        ctx = _promote_input(task_id='5469', sentinel_task_ids=frozenset({'s2', 's1'}))
        refusal = _refused_by(sentinel_task_id, ctx)
        assert refusal.code == 'sentinel_task_id_required'
        assert refusal.facts['required_task_ids'] == ['s1', 's2']
        assert "not '5469'" in refusal.facts['error']

    def test_a_fold_abstains(self) -> None:
        ctx = _promote_input(
            task_id='5469', sentinel_task_ids=frozenset({'s1'}), fold_target='esc-l2-1',
        )
        assert sentinel_task_id(ctx) is None

    def test_a_create_under_a_sentinel_id_is_admitted(self) -> None:
        ctx = _promote_input(task_id='s1', sentinel_task_ids=frozenset({'s1', 's2'}))
        assert sentinel_task_id(ctx) is None


class TestPromoteTables:
    def test_the_caller_gates_order(self) -> None:
        assert (promote_identity, eval_lane_task) == PROMOTE_CALLER_GATES

    def test_the_read_gates_order(self) -> None:
        assert (
            already_clustered, eval_lane_members, info_only, sentinel_task_id,
        ) == PROMOTE_GATES

    def test_the_read_input_is_frozen_with_its_mappings(self) -> None:
        source_claimed = {'esc-500-2': ['esc-l2-9']}
        ctx = _promote_input(claimed=source_claimed, eval_lane_members={'esc-500-3': 'r'})
        pytest.raises(TypeError, operator.setitem, ctx.joining, 'esc-x', None)
        pytest.raises(TypeError, operator.setitem, ctx.claimed, 'esc-x', ())
        pytest.raises(TypeError, operator.setitem, ctx.eval_lane_members, 'esc-x', 'r')
        source_claimed['esc-500-2'].append('esc-l2-10')
        assert ctx.claimed == {'esc-500-2': ('esc-l2-9',)}
        wire = ctx.claimed_json()
        wire['esc-500-2'].append('changed')
        assert ctx.claimed_json() == {'esc-500-2': ['esc-l2-9']}
