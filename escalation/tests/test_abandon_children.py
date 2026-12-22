"""escalation.abandon_children: the cancel-with-children arguments of an abandon, as pure functions.

Contract: plans/cancel-with-children-prd.md §4.12. Shape validation reuses
shared/src/shared/cancel_dispositions.py, so the reason codes asserted here are α's.
"""

from __future__ import annotations

from typing import Any

import pytest
from shared.cancel_dispositions import (
    CANCEL_CHILDREN_SKILL,
    CancelChildrenInvalidReason,
    CancelChildrenRefusalCode,
    CancelChildrenView,
    ChildRelation,
    ChildRow,
    ExternalChild,
    RepointDisposition,
    children_to_json,
    rows_to_json,
)
from shared.task_statuses import TaskStatus
from shared.testing_cancel_children import EVAL_WORKTREE, PROJECT, child_row, family_view

from escalation.abandon_children import (
    ABANDON_REASON_NOTE,
    AbandonDispositions,
    Clear,
    Refused,
    TaskCancelArgs,
    UnverifiedCause,
    ViewUnavailable,
    cascade_layers,
    cascade_task_args,
    cascade_task_ids,
    child_row_evidence,
    parse_abandon_dispositions,
    preflight_verdict,
    refusal_rows,
    unverified,
)
from escalation.authority import COORDINATOR_IDENTITY
from escalation.models import Escalation

HEAD = '5869'


def _parse(
    *,
    children: Any = None,
    superseded_by: Any = None,
    action: str = 'abandon',
    head_task_id: str = HEAD,
    project_id: str | None = 'dark_factory',
) -> AbandonDispositions | dict[str, Any]:
    return parse_abandon_dispositions(
        children=children,
        superseded_by=superseded_by,
        action=action,
        head_task_id=head_task_id,
        project_id=project_id,
    )


def _refusal(result: AbandonDispositions | dict[str, Any]) -> dict[str, Any]:
    assert isinstance(result, dict), result
    assert result['success'] is False
    assert result['error'] == CancelChildrenRefusalCode.INVALID.value
    assert result['error_type'] == CancelChildrenRefusalCode.INVALID.error_type
    return result


class TestParsedDispositions:
    def test_a_valid_map_and_superseders_parse(self) -> None:
        raw = {'12': {'action': 'repoint', 'onto': [30]}, '13': {'action': 'keep'}}

        parsed = _parse(children=raw, superseded_by=[30])

        assert isinstance(parsed, AbandonDispositions)
        assert parsed.carries_dispositions is True
        assert parsed.children_json() == children_to_json(parsed.children)
        assert parsed.children_json() == {
            '12': {'action': 'repoint', 'onto': [30], 'reason': None},
            '13': {'action': 'keep', 'reason': None},
        }
        assert parsed.superseded_by == (30,)
        assert parsed.superseded_by_json() == [30]

    def test_nothing_carried_is_empty(self) -> None:
        parsed = _parse()

        assert isinstance(parsed, AbandonDispositions)
        assert parsed.carries_dispositions is False
        assert parsed.children_json() is None
        assert parsed.superseded_by_json() is None

    def test_nothing_carried_on_another_action_is_empty(self) -> None:
        parsed = _parse(action='close_only')

        assert isinstance(parsed, AbandonDispositions)
        assert parsed.carries_dispositions is False


class TestRefusals:
    @pytest.mark.parametrize(
        ('children', 'superseded_by'),
        [({'12': {'action': 'keep'}}, None), (None, [30])],
        ids=['children', 'superseded_by'],
    )
    def test_carried_on_a_non_abandon_action(self, children: Any, superseded_by: Any) -> None:
        refusal = _refusal(_parse(children=children, superseded_by=superseded_by, action='resume'))

        assert refusal['field'] == 'action'
        assert refusal['reason_code'] == CancelChildrenInvalidReason.INVALID_VALUE.value
        assert refusal['value'] == 'resume'
        assert refusal['task_id'] == HEAD

    @pytest.mark.parametrize(
        ('children', 'superseded_by', 'reason'),
        [
            ({'12': {'action': 'shelve'}}, None, CancelChildrenInvalidReason.UNKNOWN_ACTION),
            (
                {'12': {'action': 'repoint', 'onto': [int(HEAD)]}},
                None,
                CancelChildrenInvalidReason.TARGET_IS_PARENT,
            ),
            ({HEAD: {'action': 'keep'}}, None, CancelChildrenInvalidReason.CHILD_IS_PARENT),
            (None, [int(HEAD)], CancelChildrenInvalidReason.TARGET_IS_PARENT),
            (
                {'12': {'action': 'co_cancelled'}},
                None,
                CancelChildrenInvalidReason.ENTRY_ONLY_ACTION,
            ),
        ],
        ids=['unknown_action', 'onto_head', 'key_head', 'superseded_by_head', 'entry_only'],
    )
    def test_alpha_reason_codes_pass_through(
        self, children: Any, superseded_by: Any, reason: CancelChildrenInvalidReason
    ) -> None:
        refusal = _refusal(_parse(children=children, superseded_by=superseded_by))

        assert refusal['reason_code'] == reason.value
        assert refusal['task_id'] == HEAD

    def test_a_non_decimal_head_carrying_children(self) -> None:
        refusal = _refusal(_parse(children={'12': {'action': 'keep'}}, head_task_id='orphan-1'))

        assert refusal['field'] == 'task_id'
        assert refusal['value'] == 'orphan-1'

    def test_a_non_decimal_head_carrying_nothing_parses(self) -> None:
        parsed = _parse(head_task_id='orphan-1')

        assert isinstance(parsed, AbandonDispositions)
        assert parsed.carries_dispositions is False


class TestExternalKeys:
    def test_no_project_reads_every_qualified_key_as_external(self) -> None:
        parsed = _parse(
            children={'reify:12': {'action': 'repoint', 'onto': [30]}}, project_id=None
        )

        assert isinstance(parsed, AbandonDispositions)
        assert list(parsed.children) == [ExternalChild(project_id='reify', task_id=12)]
        assert isinstance(parsed.children[ExternalChild('reify', 12)], RepointDisposition)

    def test_an_external_key_still_admits_only_repoint(self) -> None:
        refusal = _refusal(_parse(children={'reify:12': {'action': 'keep'}}, project_id=None))

        assert refusal['reason_code'] == CancelChildrenInvalidReason.EXTERNAL_NOT_REPOINT.value

    def test_a_key_qualified_by_the_own_project_is_refused(self) -> None:
        refusal = _refusal(
            _parse(children={'dark_factory:12': {'action': 'keep'}}, project_id='dark_factory')
        )

        assert refusal['reason_code'] == CancelChildrenInvalidReason.INVALID_CHILD_KEY.value


P, C1, C2, Q, D1, SUPERSEDER = 100, 101, 102, 200, 201, 300


def _carried(
    children: dict[str, Any] | None, superseded_by: list[int] | None = None
) -> AbandonDispositions:
    parsed = parse_abandon_dispositions(
        children=children,
        superseded_by=superseded_by,
        action='abandon',
        head_task_id=str(P),
        project_id=PROJECT,
    )
    assert isinstance(parsed, AbandonDispositions)
    return parsed


def _map(*keys: int) -> AbandonDispositions:
    return _carried({str(key): {'action': 'keep'} for key in keys})


def _verdict(
    *views: CancelChildrenView | ViewUnavailable,
    dispositions: AbandonDispositions | None = None,
) -> Clear | Refused:
    return preflight_verdict(
        {view.task_id: view for view in views},
        head=P,
        cascade=frozenset(view.task_id for view in views),
        dispositions=dispositions or AbandonDispositions(),
    )


def _refused(verdict: object, code: CancelChildrenRefusalCode) -> dict[str, Any]:
    assert isinstance(verdict, Refused), verdict
    assert verdict.payload['success'] is False
    assert verdict.payload['error'] == code.value
    assert verdict.payload['error_type'] == code.error_type
    return dict(verdict.payload)


class TestUndispositioned:
    def test_an_uncovered_live_child_refuses(self) -> None:
        row = child_row(C2)

        payload = _refused(_verdict(family_view(P, row)), CancelChildrenRefusalCode.UNDISPOSITIONED)

        assert payload['task_id'] == str(P)
        assert payload['undispositioned'] == [str(C2)]
        assert payload['undispositioned_total'] == 1
        assert payload['children'] == rows_to_json([row])
        assert payload['children_total'] == 1
        assert payload['defaulted_keep'] == []
        assert payload['external_dependents_checked'] is True
        assert payload['skill'] == CANCEL_CHILDREN_SKILL
        assert "resolve_issue(action='abandon', children=" in payload['hint']

    def test_an_undispositioned_child_is_refused_whatever_the_view_says_of_enforce(self) -> None:
        old_server_view = family_view(P, child_row(C2)).model_copy(update={'enforce': False})

        payload = _refused(_verdict(old_server_view), CancelChildrenRefusalCode.UNDISPOSITIONED)

        assert payload['undispositioned'] == [str(C2)]

    def test_a_map_covering_every_live_child_is_clear(self) -> None:
        assert isinstance(_verdict(family_view(P, child_row(C2)), dispositions=_map(C2)), Clear)

    def test_a_named_superseder_defaults_to_keep(self) -> None:
        assert isinstance(_verdict(family_view(P, child_row(SUPERSEDER, named_superseder=True))), Clear)

    def test_the_refusal_lists_the_defaulted_keeps(self) -> None:
        view = family_view(P, child_row(C2), child_row(SUPERSEDER, named_superseder=True))

        payload = _refused(_verdict(view), CancelChildrenRefusalCode.UNDISPOSITIONED)

        assert payload['undispositioned'] == [str(C2)]
        assert payload['defaulted_keep'] == [str(SUPERSEDER)]

    def test_a_cascade_member_needs_no_disposition(self) -> None:
        verdict = _verdict(family_view(P, child_row(C1), child_row(C2)), family_view(C1), dispositions=_map(C2))

        assert isinstance(verdict, Clear)

    def test_a_flat_map_covers_every_cascade_parent(self) -> None:
        verdict = _verdict(family_view(P, child_row(C2)), family_view(Q, child_row(D1)), dispositions=_map(C2, D1))

        assert isinstance(verdict, Clear)

    def test_a_member_parent_is_judged_on_its_own_rows(self) -> None:
        verdict = _verdict(family_view(P, child_row(C2)), family_view(Q, child_row(D1)), dispositions=_map(C2))

        payload = _refused(verdict, CancelChildrenRefusalCode.UNDISPOSITIONED)
        assert payload['task_id'] == str(Q)
        assert payload['undispositioned'] == [str(D1)]


class TestUnknown:
    def test_a_key_no_cascade_parent_lists_refuses(self) -> None:
        rows = (child_row(C2),)

        verdict = _verdict(family_view(P, *rows), dispositions=_map(C2, 999))

        payload = _refused(verdict, CancelChildrenRefusalCode.UNKNOWN)
        assert payload['task_id'] == str(P)
        assert payload['unknown'] == ['999']
        assert payload['unknown_total'] == 1
        assert payload['children'] == rows_to_json(rows)

    def test_a_terminal_member_is_not_a_parent(self) -> None:
        verdict = _verdict(
            family_view(P), family_view(Q, child_row(D1), status=TaskStatus.CANCELLED), dispositions=_map(D1)
        )

        payload = _refused(verdict, CancelChildrenRefusalCode.UNKNOWN)
        assert payload['unknown'] == [str(D1)]


class TestCascadeTargets:
    def test_a_key_that_is_a_cascade_task(self) -> None:
        verdict = _verdict(family_view(P, child_row(C1)), family_view(C1), dispositions=_map(C1))

        payload = _refused(verdict, CancelChildrenRefusalCode.INVALID)
        assert payload['reason_code'] == CancelChildrenInvalidReason.CO_CANCELLED_CHILD.value
        assert payload['field'] == f'children.{C1}'
        assert payload['task_id'] == str(P)

    @pytest.mark.parametrize(
        ('children', 'superseded_by', 'field'),
        [
            ({str(C2): {'action': 'repoint', 'onto': [Q]}}, None, f'children.{C2}.onto'),
            ({str(C2): {'action': 'fold', 'into': Q}}, None, f'children.{C2}.into'),
            ({str(C2): {'action': 'keep'}}, [Q], 'superseded_by'),
        ],
        ids=['onto', 'into', 'superseded_by'],
    )
    def test_a_target_that_is_a_cascade_task(
        self, children: dict[str, Any], superseded_by: list[int] | None, field: str
    ) -> None:
        verdict = _verdict(
            family_view(P, child_row(C2)), family_view(Q), dispositions=_carried(children, superseded_by)
        )

        payload = _refused(verdict, CancelChildrenRefusalCode.INVALID)
        assert payload['reason_code'] == CancelChildrenInvalidReason.TARGET_CANCELLED.value
        assert payload['field'] == field
        assert payload['value'] == Q


class TestTerminalHead:
    @pytest.mark.parametrize('status', [TaskStatus.CANCELLED, TaskStatus.DONE])
    def test_a_terminal_head_carrying_dispositions(self, status: TaskStatus) -> None:
        verdict = _verdict(family_view(P, child_row(C2), status=status), dispositions=_map(C2))

        payload = _refused(verdict, CancelChildrenRefusalCode.PARENT_TERMINAL)
        assert payload['task_id'] == str(P)
        assert payload['status'] == status.value
        assert f"set_task_status({P}, 'cancelled', children=" in payload['hint']
        assert 'close_only' in payload['hint']

    def test_a_terminal_head_carrying_nothing_is_not_judged(self) -> None:
        verdict = _verdict(family_view(P, child_row(C2), status=TaskStatus.DONE))

        assert isinstance(verdict, Clear)

    def test_a_terminal_head_carrying_nothing_still_checks_members(self) -> None:
        verdict = _verdict(family_view(P, status=TaskStatus.DONE), family_view(Q, child_row(D1)))

        payload = _refused(verdict, CancelChildrenRefusalCode.UNDISPOSITIONED)
        assert payload['task_id'] == str(Q)


class TestUnverified:
    def test_an_unavailable_view_refuses_unverified(self) -> None:
        verdict = _verdict(
            family_view(P, status=TaskStatus.CANCELLED),
            ViewUnavailable(task_id=Q, reason='fused-memory unreachable'),
            dispositions=_map(C2),
        )

        payload = _refused(verdict, CancelChildrenRefusalCode.UNVERIFIED)
        assert payload['cause'] == UnverifiedCause.VIEW_UNAVAILABLE.value
        assert str(Q) in payload['reason']
        assert 'fused-memory unreachable' in payload['reason']

    def test_unverified_payload(self) -> None:
        verdict = unverified('timed out', cause=UnverifiedCause.TIMED_OUT, task_id=str(P))

        payload = _refused(verdict, CancelChildrenRefusalCode.UNVERIFIED)
        assert payload['error_type'] == 'CancelChildrenUnverified'
        assert payload['reason'] == 'timed out'
        assert payload['cause'] == 'timed_out'
        assert payload['task_id'] == str(P)
        assert 'retry' in payload['hint']
        assert 'set_task_status' in payload['hint']


def _external_row(task_id: int) -> ChildRow:
    return child_row(task_id, project_id='reify', relation=ChildRelation.EXTERNAL_DEPENDENT)


KEEP = {'action': 'keep', 'reason': None}
G1, M = 111, 400


class TestCascadeTaskArgs:
    def test_a_task_gets_its_own_keys_and_its_cascade_children(self) -> None:
        view = family_view(P, child_row(C1), child_row(C2), _external_row(Q), _external_row(7))
        children_json = {
            str(C2): KEEP,
            str(D1): KEEP,
            'reify:7': {'action': 'repoint', 'onto': [SUPERSEDER], 'reason': None},
        }

        args = cascade_task_args(
            P, view, children_json=children_json, superseded_by=[SUPERSEDER],
            cascade=frozenset({P, C1, Q}),
        )

        assert args == TaskCancelArgs(
            children={str(C2): KEEP, 'reify:7': children_json['reify:7']},
            superseded_by=[SUPERSEDER],
            co_cancelled=[C1],
        )
        assert args.kwargs() == {
            'children': args.children,
            'superseded_by': [SUPERSEDER],
            'co_cancelled': [C1],
            'cancel_reason': SUPERSEDED_REASON,
        }

    def test_a_bare_abandon_sends_only_a_moot_reason(self) -> None:
        """Contract change (task 8264): every abandon cancel now says why, so a bare one
        sends the moot reason where it used to send nothing."""
        args = cascade_task_args(
            P, family_view(P, child_row(C2)), children_json=None, superseded_by=None,
            cascade=frozenset({P}),
        )

        assert args.kwargs() == {'cancel_reason': MOOT_REASON}

    def test_an_unreadable_view_carries_the_whole_map_for_the_gate(self) -> None:
        children_json = {str(D1): KEEP, str(C2): KEEP}

        args = cascade_task_args(
            Q, ViewUnavailable(Q, 'timed out'), children_json=children_json,
            superseded_by=[SUPERSEDER], cascade=frozenset({P, Q}),
        )

        assert args == TaskCancelArgs(
            children=children_json, superseded_by=[SUPERSEDER], co_cancelled=None,
        )

    def test_from_record_reads_the_persisted_dispositions(self) -> None:
        record = Escalation(
            id=f'esc-{P}-1', task_id=str(P), agent_role='harness-test', severity='blocking',
            category='design_concern', summary='held', children={str(C2): KEEP},
            superseded_by=[SUPERSEDER],
        )

        assert TaskCancelArgs.from_record(record) == TaskCancelArgs(
            children={str(C2): KEEP}, superseded_by=[SUPERSEDER], co_cancelled=None
        )

    def test_from_a_record_carrying_nothing(self) -> None:
        record = Escalation(
            id=f'esc-{P}-1', task_id=str(P), agent_role='harness-test', severity='blocking',
            category='design_concern', summary='held',
        )

        assert TaskCancelArgs.from_record(record).kwargs() == {'cancel_reason': MOOT_REASON}


SUPERSEDED_REASON = {'kind': 'superseded_by'}
MOOT_REASON = {'kind': 'moot', 'note': ABANDON_REASON_NOTE}


class TestTaskCancelArgsReason:
    """Every abandon cancel carries a cancel_reason, so the reason gate never refuses it."""

    def test_superseders_make_it_a_superseded_by_reason(self) -> None:
        assert TaskCancelArgs(superseded_by=[5]).kwargs() == {
            'superseded_by': [5], 'cancel_reason': SUPERSEDED_REASON,
        }

    def test_no_superseders_make_it_a_moot_reason(self) -> None:
        assert TaskCancelArgs().kwargs() == {'cancel_reason': MOOT_REASON}

    def test_children_alone_still_make_it_moot(self) -> None:
        args = TaskCancelArgs(children={str(C2): KEEP})

        assert args.kwargs() == {'children': {str(C2): KEEP}, 'cancel_reason': MOOT_REASON}

    def test_cascade_args_carry_the_matching_reason(self) -> None:
        superseded = cascade_task_args(
            P, ViewUnavailable(P, 'timed out'), children_json=None,
            superseded_by=[SUPERSEDER], cascade=frozenset({P}),
        )
        mooted = cascade_task_args(
            P, ViewUnavailable(P, 'timed out'), children_json=None, superseded_by=None,
            cascade=frozenset({P}),
        )

        assert superseded.kwargs()['cancel_reason'] == SUPERSEDED_REASON
        assert mooted.kwargs()['cancel_reason'] == MOOT_REASON


def _record(
    task_id: int | str,
    seq: int = 1,
    *,
    status: str = 'pending',
    resolved_by: str | None = None,
    cascade_parent_id: str | None = None,
    worktree: str | None = None,
    target_task_id: str | None = None,
) -> Escalation:
    return Escalation(
        id=f'esc-{task_id}-{seq}', task_id=str(task_id), agent_role='harness-test',
        severity='blocking', category='design_concern', summary='held', status=status,
        resolved_by=resolved_by, cascade_parent_id=cascade_parent_id, worktree=worktree,
        target_task_id=target_task_id,
    )


def _stall(task: int, seq: int = 1, *, target: bool = True) -> Escalation:
    """A progress-stall record under the sentinel for *task*, targeting it unless *target* is False."""
    return _record(
        f'__progress_stall__{task}', seq, target_task_id=str(task) if target else None,
    )


class TestCascadeTaskIds:
    def test_the_head_comes_first_then_each_pending_member_in_order(self) -> None:
        members = [_record(Q), _record(C1)]

        assert cascade_task_ids(_record(P), members) == [str(P), str(Q), str(C1)]

    def test_a_member_this_heads_cascade_closed_is_included(self) -> None:
        head = _record(P)
        closed = _record(
            C1, status='dismissed', resolved_by=COORDINATOR_IDENTITY, cascade_parent_id=head.id,
        )

        assert cascade_task_ids(head, [closed]) == [str(P), str(C1)]

    @pytest.mark.parametrize(
        ('resolved_by', 'cascade_parent_id'),
        [('interactive', None), (COORDINATOR_IDENTITY, 'esc-999-1')],
        ids=['closed_by_hand', 'closed_by_another_l2'],
    )
    def test_a_member_closed_any_other_way_is_excluded(
        self, resolved_by: str, cascade_parent_id: str | None,
    ) -> None:
        member = _record(
            C1, status='dismissed', resolved_by=resolved_by, cascade_parent_id=cascade_parent_id,
        )

        assert cascade_task_ids(_record(P), [member]) == [str(P)]

    def test_an_unreadable_member_is_skipped(self) -> None:
        assert cascade_task_ids(_record(P), [None, _record(C1)]) == [str(P), str(C1)]

    @pytest.mark.parametrize(
        'member',
        [_record(C1, worktree=EVAL_WORKTREE), _record('df_task_2430_adv_plan')],
        ids=['eval_worktree', 'fixture_task_id'],
    )
    def test_a_pending_eval_lane_member_is_excluded(self, member: Escalation) -> None:
        assert cascade_task_ids(_record(P), [member]) == [str(P)]

    @pytest.mark.parametrize(
        'head',
        [_record(P, worktree=EVAL_WORKTREE), _record('df_task_2430_adv_plan')],
        ids=['eval_worktree', 'fixture_task_id'],
    )
    def test_an_eval_lane_head_cancels_nothing(self, head: Escalation) -> None:
        assert cascade_task_ids(head, [_record(C1)]) == []

    def test_a_member_on_the_heads_own_task_collapses(self) -> None:
        assert cascade_task_ids(_record(P), [_record(P, 2), _record(C1)]) == [str(P), str(C1)]

    def test_a_sentinel_l2_cancels_its_members_targets_and_never_the_sentinel(self) -> None:
        # A real L2 head carries its own seq, never a member's id.
        head = _stall(P, 2, target=False)

        assert cascade_task_ids(head, [_stall(P), _stall(Q)]) == [str(P), str(Q)]

    def test_a_lone_targeted_sentinel_head_cancels_its_target(self) -> None:
        assert cascade_task_ids(_stall(P), []) == [str(P)]

    def test_an_untargeted_sentinel_member_is_dropped(self) -> None:
        members = [_stall(Q, target=False), _record(C1)]

        assert cascade_task_ids(_record(P), members) == [str(P), str(C1)]


def _layers(*views: CancelChildrenView | ViewUnavailable) -> tuple[tuple[int, ...], ...]:
    return cascade_layers(
        {view.task_id: view for view in views},
        frozenset(view.task_id for view in views),
    )


class TestCascadeLayers:
    def test_children_before_parents_two_levels(self) -> None:
        views = family_view(P, child_row(C1)), family_view(C1, child_row(G1)), family_view(G1)

        assert _layers(*views) == ((G1,), (C1,), (P,))

    def test_a_head_depending_on_a_member_goes_first(self) -> None:
        assert _layers(family_view(P), family_view(M, child_row(P))) == ((P,), (M,))

    def test_unrelated_tasks_share_one_ascending_layer(self) -> None:
        assert _layers(family_view(Q), family_view(P), family_view(M)) == ((P, Q, M),)

    def test_siblings_share_a_layer_before_their_parent(self) -> None:
        views = family_view(P, child_row(C1), child_row(C2)), family_view(C2), family_view(C1)

        assert _layers(*views) == ((C1, C2), (P,))

    def test_a_cycle_breaks_at_the_lowest_id(self) -> None:
        views = family_view(Q, child_row(P)), family_view(P, child_row(Q))

        assert _layers(*views) == ((P,), (Q,))

    def test_an_unreadable_view_constrains_nothing(self) -> None:
        assert _layers(family_view(P, child_row(C1)), family_view(C1)) == ((C1,), (P,))
        assert _layers(ViewUnavailable(P, 'timed out'), family_view(C1)) == ((P, C1),)

    def test_an_external_row_is_not_a_cascade_child(self) -> None:
        assert _layers(family_view(P, _external_row(Q)), family_view(Q)) == ((P, Q),)


class TestChildRowEvidence:
    def test_the_row_is_one_observation(self) -> None:
        row = ChildRow(
            id=C2, project_id=PROJECT, title='wire the probe', status=TaskStatus.BLOCKED,
            relation=ChildRelation.BOTH, declared_files_total=3,
            declared_files_missing_from_main=('a.py',), declared_files_missing_from_main_total=1,
            depends_on_superseder=True, named_superseder=False, has_live_children=True,
        )

        entry = child_row_evidence(row, measured_at='2026-12-06T00:00:00+00:00')

        assert entry['ref'] == f'task:{PROJECT}:{C2}'
        assert entry['measured_at'] == '2026-12-06T00:00:00+00:00'
        for fact in (
            str(C2), 'wire the probe', 'blocked', 'both', 'declared_files_total=3',
            'declared_files_missing_from_main_total=1', 'depends_on_superseder=True',
            'named_superseder=False', 'has_live_children=True',
        ):
            assert fact in entry['observation']


class TestRefusalRows:
    def test_an_undispositioned_payload_carries_its_rows(self) -> None:
        rows = (child_row(C2), child_row(SUPERSEDER, named_superseder=True))

        assert refusal_rows({'children': rows_to_json(rows)}) == rows

    def test_a_nested_payload_carries_its_grandchildren(self) -> None:
        rows = (child_row(G1),)

        assert refusal_rows({'grandchildren': rows_to_json(rows)}) == rows

    @pytest.mark.parametrize(
        'payload',
        [{'field': 'children.12'}, {'children': [{'id': 'not a row'}]}, {'children': 'rows'}],
        ids=['no_rows', 'malformed_row', 'not_a_list'],
    )
    def test_no_rows(self, payload: dict[str, Any]) -> None:
        assert refusal_rows(payload) == ()
