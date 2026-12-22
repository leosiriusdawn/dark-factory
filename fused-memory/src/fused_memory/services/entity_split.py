"""The vocabulary of a split: what ``GraphMutations.split_entity`` plans, refuses and reports.

``services/graph_mutations.py::GraphMutations.split_entity`` mints a node and
moves one end of each chosen edge from the entity being split onto it. This
module holds the value types of that operation and the pure classification of
one edge against the entity. It imports no service, so the orchestration
can live on GraphMutations without a reach-back.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Literal

from fused_memory.backends.edge_detail import EdgeDetail

EdgeEnd = Literal['source', 'target']


class EdgeRejection(StrEnum):
    """Why a requested edge cannot be moved off the entity being split."""

    NOT_FOUND = 'not_found'
    UUID_NOT_UNIQUE = 'uuid_not_unique'
    NOT_INCIDENT = 'not_incident'
    SELF_LOOP = 'self_loop'


@dataclass(frozen=True)
class EdgeMove:
    """Move this end of the edge, the end that carries the entity, onto the new node."""

    edge_uuid: str
    which_end: EdgeEnd

    def to_dict(self) -> dict[str, Any]:
        return {'edge_uuid': self.edge_uuid, 'which_end': self.which_end}


@dataclass(frozen=True)
class RejectedEdge:
    """A requested edge the split refuses to move, and why."""

    edge_uuid: str
    reason: EdgeRejection

    def to_dict(self) -> dict[str, Any]:
        return {'edge_uuid': self.edge_uuid, 'reason': str(self.reason)}


@dataclass(frozen=True)
class FailedMove:
    """A planned move whose backend call raised after the mint; finish it with reassign_edge."""

    edge_uuid: str
    which_end: EdgeEnd
    error_type: str
    error: str

    def to_dict(self) -> dict[str, Any]:
        return {
            'edge_uuid': self.edge_uuid,
            'which_end': self.which_end,
            'error_type': self.error_type,
            'error': self.error,
        }


def plan_edge_move(entity_uuid: str, detail: EdgeDetail) -> EdgeMove | RejectedEdge:
    """The move that takes *detail*'s end carrying *entity_uuid* off it, or why there is none.

    An edge with the entity at both ends is a self-loop: moving one end would
    leave the edge between the old and the new node, which is a different
    fact, so it is rejected rather than guessed at.
    """
    at_source = detail.source.uuid == entity_uuid
    at_target = detail.target.uuid == entity_uuid
    if at_source and at_target:
        return RejectedEdge(detail.uuid, EdgeRejection.SELF_LOOP)
    if at_source:
        return EdgeMove(detail.uuid, 'source')
    if at_target:
        return EdgeMove(detail.uuid, 'target')
    return RejectedEdge(detail.uuid, EdgeRejection.NOT_INCIDENT)


@dataclass(frozen=True)
class SplitRefused:
    """The split wrote nothing: *details* carries what the caller needs to fix the request."""

    error_type: str
    error: str
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            'status': 'refused',
            'error': self.error,
            'error_type': self.error_type,
            **self.details,
        }


@dataclass(frozen=True)
class SplitDone:
    """The node was minted; *moved* landed and *failed* did not ('partial' when any failed)."""

    entity_uuid: str
    new_entity_uuid: str
    new_entity_name: str
    moved: tuple[EdgeMove, ...]
    failed: tuple[FailedMove, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            'status': 'partial' if self.failed else 'split',
            'entity_uuid': self.entity_uuid,
            'new_entity_uuid': self.new_entity_uuid,
            'new_entity_name': self.new_entity_name,
            'moved_edges': [move.to_dict() for move in self.moved],
            'failed_edges': [failure.to_dict() for failure in self.failed],
        }
