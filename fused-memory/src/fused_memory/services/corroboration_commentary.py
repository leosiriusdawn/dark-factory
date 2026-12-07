"""Recognise extracted fact edges that comment on whether one of the system's own premises or findings is corroborated, and remove the ones a write minted."""

import logging
import re
from collections.abc import Sequence
from typing import Any, Protocol

from fused_memory.reconciliation.recon_prose_grammar import (
    STRICT_CLAUSE_BOUNDARY_RE,
    TASK_REF_RE,
)

CORROBORATION_RE: re.Pattern[str] = re.compile(r'\bcorroborat(?:e|es|ed|ing)\b', re.IGNORECASE)
EPISTEMIC_OBJECT_RE: re.Pattern[str] = re.compile(r'\b(?:premises?|findings?)\b', re.IGNORECASE)
TASK_ID_FIELD_RE: re.Pattern[str] = re.compile(r"\btask_id\b\W{0,3}(\d+)", re.IGNORECASE)

logger = logging.getLogger(__name__)


class EdgeRemover(Protocol):
    async def bulk_remove_edges(self, uuids: list[str], *, group_id: str) -> int: ...


def is_corroboration_commentary(fact: str | None) -> bool:
    """True when a clause of `fact` says a task's premise or finding is corroborated.

    Narrow by design: a false positive deletes a true edge, so precision comes
    before recall and the detector fails open on under-firing. Clauses split on
    ``STRICT_CLAUSE_BOUNDARY_RE`` because a longer clause is the unsafe
    direction on a path that deletes edges. Only the verb and participle forms
    count: the noun "corroboration" names features (a corroboration window, a
    corroboration step), so true facts about them would match.
    """
    if not fact:
        return False
    return any(_clause_is_commentary(clause) for clause in STRICT_CLAUSE_BOUNDARY_RE.split(fact))


def _clause_is_commentary(clause: str) -> bool:
    if not CORROBORATION_RE.search(clause):
        return False
    task_ids = {int(ref) for ref in TASK_REF_RE.findall(clause) + TASK_ID_FIELD_RE.findall(clause)}
    if EPISTEMIC_OBJECT_RE.search(clause):
        return len(task_ids) >= 1
    return len(task_ids) >= 2


async def remove_corroboration_commentary_edges(
    graphiti: EdgeRemover,
    minted: Sequence[Any],
    *,
    group_id: str,
    episode_uuid: str,
) -> tuple[str, ...]:
    """Delete the corroboration-commentary edges among `minted`; return their uuids in edge order.

    The caller decides which edges the write minted. Backend errors propagate.
    A backend that matches fewer edges than requested is logged as a warning,
    and every requested uuid is still returned so later passes skip it.
    """
    commentary = [
        (edge.uuid, edge.fact)
        for edge in minted
        if isinstance(getattr(edge, 'uuid', None), str)
        and edge.uuid
        and is_corroboration_commentary(getattr(edge, 'fact', None))
    ]
    if not commentary:
        return ()
    requested = [uuid for uuid, _ in commentary]
    matched = await graphiti.bulk_remove_edges(requested, group_id=group_id)
    if matched != len(requested):
        logger.warning(
            'bulk_remove_edges matched %d of the %d corroboration-commentary edges %s '
            'minted by episode %s in group %s',
            matched,
            len(requested),
            requested,
            episode_uuid,
            group_id,
        )
    for uuid, fact in commentary:
        logger.info(
            'Removed corroboration-commentary edge %s minted by episode %s in group %s: %r',
            uuid,
            episode_uuid,
            group_id,
            fact,
        )
    return tuple(requested)
