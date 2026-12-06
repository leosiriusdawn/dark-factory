"""The cancel-with-children arguments of an abandon, judged and derived as pure functions.

Each function reads the resolver's map and the cascade's get_cancel_children views and
writes nothing. Contract: plans/cancel-with-children-prd.md §4.12.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

from shared.cancel_dispositions import (
    CancelChildrenInvalid,
    CancelChildrenInvalidReason,
    ChildDispositionVariant,
    ChildKey,
    children_to_json,
    parse_children,
    parse_superseded_by,
)

__all__ = [
    'ABANDON_ACTION',
    'AbandonDispositions',
    'parse_abandon_dispositions',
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
