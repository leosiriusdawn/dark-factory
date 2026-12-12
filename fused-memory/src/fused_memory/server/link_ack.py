"""add_memory's ``link`` ack: will the read path group this write as a child? (task 6183)

The ack describes the write and never rejects or rewrites it. ``child`` is
claimed only when both halves the read path needs hold: the record is
child-shaped by ``grouped_read.child_parent_id``, and it has a Mem0 record,
because grouped reads find children only by scrolling Mem0 for their
``parent_id``.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

from fused_memory.models.memory import Mem0WriteState
from fused_memory.server.grouped_read import CHILD_KINDS, PARENT_ID_KEY, child_parent_id

__all__ = ['LINK_ACK_KEY', 'LinkAck', 'LinkStatus', 'link_ack']

LINK_ACK_KEY = 'link'


class LinkStatus(StrEnum):
    CHILD = 'child'
    INERT = 'inert'


@dataclass(frozen=True)
class LinkAck:
    status: LinkStatus
    reason: str

    def to_ack(self) -> dict[str, str]:
        return {'status': self.status.value, 'reason': self.reason}


def link_ack(
    metadata: Mapping[str, Any] | None, *, mem0_write_state: Mem0WriteState,
) -> LinkAck | None:
    """The link a write declares, or ``None`` when it carries no ``parent_id``.

    *mem0_write_state* is the written response's own reading
    (``AddMemoryResponse.mem0_write_state``): a Mem0 leg queued for retry
    lands with its metadata, so only ``NOT_LANDED`` leaves the link unseen.

    The ``str`` guard on ``kind`` exists because ``child_parent_id`` raises
    ``TypeError`` on an unhashable one (task 6720 moves it there).
    """
    if not isinstance(metadata, Mapping) or metadata.get(PARENT_ID_KEY) is None:
        return None
    kind = metadata.get('kind')
    parent_id = metadata[PARENT_ID_KEY]
    if not isinstance(kind, str) or child_parent_id(metadata) is None:
        return LinkAck(LinkStatus.INERT, _not_child_shaped_reason(kind, parent_id))
    if mem0_write_state is Mem0WriteState.NOT_LANDED:
        return LinkAck(
            LinkStatus.INERT,
            'this write left no Mem0 record, and the read path finds children '
            'only among Mem0 records, so it ignores the link',
        )
    return LinkAck(
        LinkStatus.CHILD,
        f'kind {kind!r} makes this record a child of {parent_id!r} on the read '
        'path; this ack does not check that the parent exists',
    )


def _not_child_shaped_reason(kind: object, parent_id: object) -> str:
    """Which half of ``child_parent_id``'s rule failed; never decides the status."""
    if isinstance(kind, str) and kind in CHILD_KINDS:
        return (
            f'parent_id {parent_id!r} is not one the read path accepts '
            '(grouped_read.child_parent_id), so it ignores the link; the '
            'write is stored unchanged'
        )
    stated = 'no kind' if kind is None else f'kind {kind!r}'
    child_kinds = ' or '.join(sorted(CHILD_KINDS))
    return (
        f'{stated} is not a child kind ({child_kinds}), so the read path '
        'ignores parent_id; the write is stored unchanged'
    )
