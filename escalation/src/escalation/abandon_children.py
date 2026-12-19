"""The cancel-with-children arguments of an abandon, judged and derived as pure functions.

Each function reads the resolver's map and the cascade's get_cancel_children views and
writes nothing. Contract: plans/cancel-with-children-prd.md §4.12.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Final

from pydantic import ValidationError
from shared.cancel_dispositions import (
    CANCEL_CHILDREN_SKILL,
    CancelChildrenInvalid,
    CancelChildrenInvalidReason,
    CancelChildrenRefusalCode,
    CancelChildrenView,
    CancelReason,
    CancelReasonKind,
    ChildDispositionVariant,
    ChildKey,
    ChildRelation,
    ChildRow,
    ExternalChild,
    FoldDisposition,
    RepointDisposition,
    capped,
    children_to_json,
    parse_children,
    parse_superseded_by,
    qualified_task_ref,
    rows_to_json,
)
from shared.eval_lane import eval_lane_provenance
from shared.task_statuses import TERMINAL

from escalation.action_effects import WORKFLOW_ABANDON
from escalation.models import Escalation, EvidenceEntry, cascade_resolved_by
from escalation.ruling_target import ruling_target

__all__ = [
    'ABANDON_ACTION',
    'ABANDON_REASON_NOTE',
    'AbandonDispositions',
    'Clear',
    'PreflightVerdict',
    'Refused',
    'TaskCancelArgs',
    'UnverifiedCause',
    'ViewUnavailable',
    'cascade_layers',
    'cascade_task_args',
    'cascade_task_ids',
    'child_row_evidence',
    'parse_abandon_dispositions',
    'preflight_verdict',
    'refusal_rows',
    'unverified',
]

ABANDON_ACTION = 'abandon'


@dataclass(frozen=True)
class AbandonDispositions:
    """The parsed children map and superseders an abandon carries; empty when it carries none."""

    children: Mapping[ChildKey, ChildDispositionVariant] = field(
        default_factory=lambda: MappingProxyType({})
    )
    superseded_by: tuple[int, ...] = ()

    @property
    def carries_dispositions(self) -> bool:
        return bool(self.children) or bool(self.superseded_by)

    def children_json(self) -> dict[str, dict[str, Any]] | None:
        return children_to_json(self.children) if self.children else None

    def superseded_by_json(self) -> list[int] | None:
        return list(self.superseded_by) if self.superseded_by else None

    @property
    def child_keys(self) -> frozenset[str]:
        """Each map key spelled as a ChildRow.key spells it."""
        return frozenset(map(_key_text, self.children))


def _key_text(child: ChildKey) -> str:
    """A children-map key as the wire and ChildRow.key spell it."""
    return child.key if isinstance(child, ExternalChild) else str(child)


def _parsed(
    children: object, superseded_by: object, *, action: str, head_task_id: str, project_id: str
) -> AbandonDispositions:
    if action != ABANDON_ACTION:
        raise CancelChildrenInvalid(CancelChildrenInvalidReason.INVALID_VALUE, 'action', action)
    if not head_task_id.isdecimal():
        raise CancelChildrenInvalid(
            CancelChildrenInvalidReason.INVALID_VALUE, 'task_id', head_task_id
        )
    head = int(head_task_id)
    return AbandonDispositions(
        children=(
            MappingProxyType({})
            if children is None
            else parse_children(children, parent_id=head, parent_project_id=project_id)
        ),
        superseded_by=(
            () if superseded_by is None else parse_superseded_by(superseded_by, parent_id=head)
        ),
    )


def parse_abandon_dispositions(
    *,
    children: object,
    superseded_by: object,
    action: str,
    head_task_id: str,
    project_id: str | None,
) -> AbandonDispositions | dict[str, Any]:
    """The abandon's dispositions, or the cancel_children_invalid refusal that names the field.

    project_id None (a queue serving no project) reads every qualified key as external:
    no project id is spelled '', and the gate re-checks every key when the harness cancels.
    """
    if children is None and superseded_by is None:
        return AbandonDispositions()
    try:
        return _parsed(
            children,
            superseded_by,
            action=action,
            head_task_id=head_task_id,
            project_id=project_id or '',
        )
    except CancelChildrenInvalid as invalid:
        return invalid.to_error_dict(task_id=head_task_id)


@dataclass(frozen=True)
class ViewUnavailable:
    """A cascade task whose get_cancel_children view could not be read, and why."""

    task_id: int
    reason: str


@dataclass(frozen=True)
class Clear:
    """The abandon may proceed: no refusal the pre-flight can see."""


@dataclass(frozen=True)
class Refused:
    """The abandon is refused with this PRD §4.4 payload; nothing may be written."""

    payload: Mapping[str, Any]


PreflightVerdict = Clear | Refused


def _refusal(
    code: CancelChildrenRefusalCode, task_id: str, hint: str, **fields: Any
) -> Mapping[str, Any]:
    return MappingProxyType({
        'success': False,
        'error': code.value,
        'error_type': code.error_type,
        'task_id': task_id,
        **fields,
        'hint': hint,
    })


class UnverifiedCause(StrEnum):
    """Why a pre-flight could not judge the abandon: the payload's structured ``cause``."""

    NO_LOOP = 'no_loop'
    ON_LOOP = 'on_loop'
    TIMED_OUT = 'timed_out'
    RAISED = 'raised'
    NOT_A_VERDICT = 'not_a_verdict'
    VIEW_UNAVAILABLE = 'view_unavailable'


def unverified(reason: str, *, cause: UnverifiedCause, task_id: str) -> Refused:
    """The fail-closed refusal of a pre-flight that could not read what it judges."""
    return Refused(_refusal(
        CancelChildrenRefusalCode.UNVERIFIED,
        task_id,
        'The children of the abandoned tasks could not be read, so nothing was written: retry '
        "the abandon, or cancel each task through set_task_status(<id>, 'cancelled', "
        'children=...) directly.',
        reason=reason,
        cause=cause.value,
    ))


def _parent_terminal(view: CancelChildrenView) -> Refused:
    return Refused(_refusal(
        CancelChildrenRefusalCode.PARENT_TERMINAL,
        str(view.task_id),
        f'Task {view.task_id} is already {view.status.value}, so the abandon would cancel '
        f"nothing and its dispositions would never run: call set_task_status({view.task_id}, "
        "'cancelled', children=...) (the late path), then resolve this escalation with "
        "action='close_only'. Nothing was written.",
        status=view.status.value,
    ))


def _targets(disposition: ChildDispositionVariant) -> Iterator[tuple[str, int]]:
    match disposition:
        case RepointDisposition():
            yield from (('onto', target) for target in disposition.onto)
        case FoldDisposition():
            yield 'into', disposition.into
        case _:
            pass


def _cascade_conflict(
    dispositions: AbandonDispositions, cascade: frozenset[int]
) -> CancelChildrenInvalid | None:
    """A key or a target the cascade cancels: the gate would refuse it at harness time."""
    local = sorted(child for child in dispositions.children if isinstance(child, int))
    for child in local:
        if child in cascade:
            return CancelChildrenInvalid(
                CancelChildrenInvalidReason.CO_CANCELLED_CHILD, f'children.{child}', child
            )
    for child, disposition in dispositions.children.items():
        for field_name, target in _targets(disposition):
            if target in cascade:
                return CancelChildrenInvalid(
                    CancelChildrenInvalidReason.TARGET_CANCELLED,
                    f'children.{_key_text(child)}.{field_name}',
                    target,
                )
    for target in dispositions.superseded_by:
        if target in cascade:
            return CancelChildrenInvalid(
                CancelChildrenInvalidReason.TARGET_CANCELLED, 'superseded_by', target
            )
    return None


def _live_parents(
    views: Mapping[int, CancelChildrenView], cascade: frozenset[int]
) -> list[CancelChildrenView]:
    """The cascade's non-terminal tasks, ascending: the parents whose children need deciding."""
    return [views[task] for task in sorted(cascade) if views[task].status not in TERMINAL]


def _unknown(
    parents: Sequence[CancelChildrenView], dispositions: AbandonDispositions, head: int
) -> Refused | None:
    rows = [row for parent in parents for row in parent.children]
    unknown = sorted(dispositions.child_keys - {row.key for row in rows})
    if not unknown:
        return None
    return Refused(_refusal(
        CancelChildrenRefusalCode.UNKNOWN,
        str(head),
        'No live child of any abandoned task carries the keys in unknown: drop them (a child '
        'already done or cancelled needs no disposition) and abandon again; get_cancel_children '
        'lists each task\'s live children. Nothing was written.',
        **capped('unknown', unknown),
        **capped('children', rows_to_json(rows)),
    ))


def _undispositioned(
    parent: CancelChildrenView, dispositions: AbandonDispositions, cascade: frozenset[int]
) -> Refused | None:
    defaulted_keep = [
        row.key for row in parent.children
        if row.named_superseder and row.key not in dispositions.child_keys
    ]
    co_cancelled = {str(task) for task in cascade}
    covered = dispositions.child_keys | set(defaulted_keep) | co_cancelled
    undispositioned = [row.key for row in parent.children if row.key not in covered]
    if not undispositioned:
        return None
    payload = _refusal(
        CancelChildrenRefusalCode.UNDISPOSITIONED,
        str(parent.task_id),
        f'Run {CANCEL_CHILDREN_SKILL} {parent.task_id}; or pass children={{...}} with a '
        'disposition for every id in undispositioned; or, for an L2-held task, '
        "resolve_issue(action='abandon', children=...). Nothing was written.",
        **capped('children', rows_to_json(parent.children)),
        **capped('undispositioned', undispositioned),
        **capped('defaulted_keep', defaulted_keep),
        external_dependents_checked=parent.external_dependents_checked,
        skill=CANCEL_CHILDREN_SKILL,
    )
    return Refused(payload)


def preflight_verdict(
    views: Mapping[int, CancelChildrenView | ViewUnavailable],
    *,
    head: int,
    cascade: frozenset[int],
    dispositions: AbandonDispositions,
) -> PreflightVerdict:
    """Whether the gate would refuse the abandon's cancels: one verdict, first refusal wins.

    cascade is every task the abandon cancels, head included; each must have a view.
    """
    read: dict[int, CancelChildrenView] = {}
    for task in sorted(cascade):
        view = views.get(task, ViewUnavailable(task, 'no get_cancel_children view was read'))
        if isinstance(view, ViewUnavailable):
            return unverified(
                f'get_cancel_children for task {task} failed: {view.reason}',
                cause=UnverifiedCause.VIEW_UNAVAILABLE,
                task_id=str(head),
            )
        read[task] = view
    if dispositions.carries_dispositions and read[head].status in TERMINAL:
        return _parent_terminal(read[head])
    conflict = _cascade_conflict(dispositions, cascade)
    if conflict is not None:
        return Refused(MappingProxyType(conflict.to_error_dict(task_id=str(head))))
    parents = _live_parents(read, cascade)
    unknown = _unknown(parents, dispositions, head)
    if unknown is not None:
        return unknown
    for parent in parents:
        verdict = _undispositioned(parent, dispositions, cascade)
        if verdict is not None:
            return verdict
    return Clear()


ABANDON_REASON_NOTE: Final = 'abandoned through resolve_issue(action=abandon)'


@dataclass(frozen=True)
class TaskCancelArgs:
    """The cancel-with-children arguments of one task's cancel; an empty field sends nothing.
    The cancel's own reason is always sent: superseded_by when there are superseders, else
    moot (docs/task-authoring.md §9)."""

    children: dict[str, dict[str, Any]] | None = None
    superseded_by: list[int] | None = None
    co_cancelled: list[int] | None = None

    def kwargs(self) -> dict[str, Any]:
        """The set_task_status keyword arguments these send."""
        fields = {
            'children': self.children,
            'superseded_by': self.superseded_by,
            'co_cancelled': self.co_cancelled,
        }
        sent = {name: value for name, value in fields.items() if value}
        return {**sent, 'cancel_reason': self._reason().model_dump(mode='json', exclude_defaults=True)}

    def _reason(self) -> CancelReason:
        if self.superseded_by:
            return CancelReason(kind=CancelReasonKind.SUPERSEDED_BY)
        return CancelReason(kind=CancelReasonKind.MOOT, note=ABANDON_REASON_NOTE)

    @classmethod
    def from_record(cls, escalation: Escalation) -> TaskCancelArgs:
        """A single abandon's arguments: the record's map unfiltered, so the gate judges it."""
        return cls(
            children=escalation.children or None, superseded_by=escalation.superseded_by or None
        )


def cascade_task_ids(head: Escalation, members: Iterable[Escalation | None]) -> list[str]:
    """The tasks an abandoned L2's records' abandon acts on: its own, then each member's that is still open or that its cascade closed; an eval-lane record, head or member, names a production task it must not touch."""
    if eval_lane_provenance(head.task_id, head.worktree) is not None:
        return []
    closed_by_head = cascade_resolved_by(head.id)
    records = [head, *(
        member for member in members
        if member is not None
        and (member.status == 'pending' or member.resolved_by == closed_by_head)
        and eval_lane_provenance(member.task_id, member.worktree) is None
    )]
    tasks = [ruling_target(record, WORKFLOW_ABANDON) for record in records]
    return list(dict.fromkeys(task for task in tasks if task is not None))


def _cascade_children(
    task: int, view: CancelChildrenView | ViewUnavailable | None, cascade: frozenset[int]
) -> frozenset[int]:
    """The cascade tasks the view lists as task's live local children."""
    if not isinstance(view, CancelChildrenView):
        return frozenset()
    return frozenset(
        row.id for row in view.children
        if row.relation != ChildRelation.EXTERNAL_DEPENDENT and row.id in cascade and row.id != task
    )


def cascade_task_args(
    task: int,
    view: CancelChildrenView | ViewUnavailable,
    *,
    children_json: Mapping[str, dict[str, Any]] | None,
    superseded_by: Sequence[int] | None,
    cascade: frozenset[int],
) -> TaskCancelArgs:
    """One cascade task's arguments: its own keys of the flat map, its cascade children
    co-cancelled, the superseders unfiltered. The gate refuses a key that is not the task's
    child and a co-cancelled id outside its family, so both are filtered per task.

    An unreadable view filters nothing out of the map: the gate judges it whole, so a key
    that is not the task's child is refused and re-filed rather than silently dropped.
    """
    if not isinstance(view, CancelChildrenView):
        return TaskCancelArgs(
            children=dict(children_json) if children_json else None,
            superseded_by=list(superseded_by) if superseded_by else None,
        )
    own_keys = {row.key for row in view.children}
    children = {key: value for key, value in (children_json or {}).items() if key in own_keys}
    return TaskCancelArgs(
        children=children or None,
        superseded_by=list(superseded_by) if superseded_by else None,
        co_cancelled=sorted(_cascade_children(task, view, cascade)) or None,
    )


def cascade_layers(
    views: Mapping[int, CancelChildrenView | ViewUnavailable], cascade: frozenset[int]
) -> tuple[tuple[int, ...], ...]:
    """The cascade's tasks in layers, each layer after every cascade task its views list as
    a live child; no task in a layer is another's child, so a layer's cancels may run at once.

    Each layer is ascending. A cycle is broken by a layer of the lowest id left alone, so
    the layering is deterministic. An unreadable view constrains nothing.
    """
    waits_on = {task: _cascade_children(task, views.get(task), cascade) for task in cascade}
    remaining = set(cascade)
    layers: list[tuple[int, ...]] = []
    while remaining:
        ready = sorted(task for task in remaining if not waits_on[task] & remaining)
        layer = tuple(ready) if ready else (min(remaining),)
        layers.append(layer)
        remaining.difference_update(layer)
    return tuple(layers)


def child_row_evidence(row: ChildRow, *, measured_at: str) -> EvidenceEntry:
    """The one rendering of a child row as an escalation's raw observation."""
    return EvidenceEntry(
        observation=(
            f'child task {row.id} {row.title!r}: status={row.status.value}, '
            f'relation={row.relation.value}, declared_files_total={row.declared_files_total}, '
            'declared_files_missing_from_main_total='
            f'{row.declared_files_missing_from_main_total}, '
            f'depends_on_superseder={row.depends_on_superseder}, '
            f'named_superseder={row.named_superseder}, '
            f'has_live_children={row.has_live_children}'
        ),
        measured_at=measured_at,
        ref=f'task:{qualified_task_ref(row.project_id, row.id)}',
    )


_ROW_FIELDS = ('children', 'grandchildren')


def refusal_rows(payload: Mapping[str, Any]) -> tuple[ChildRow, ...]:
    """The child rows a refusal payload carries (a nested refusal's grandchildren), or ()."""
    raw = next((payload[name] for name in _ROW_FIELDS if name in payload), None)
    if not isinstance(raw, list | tuple):
        return ()
    try:
        return tuple(ChildRow.model_validate(item) for item in raw)
    except ValidationError:
        return ()
