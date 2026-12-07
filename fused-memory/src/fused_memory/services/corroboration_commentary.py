"""Recognise extracted fact edges that comment on whether one of the system's own premises or findings is corroborated, and remove the ones a write minted."""

import re

from fused_memory.reconciliation.recon_prose_grammar import (
    STRICT_CLAUSE_BOUNDARY_RE,
    TASK_REF_RE,
)

CORROBORATION_RE: re.Pattern[str] = re.compile(
    r'\bcorroborat(?:e|es|ed|ing|ion|ions)\b', re.IGNORECASE
)
EPISTEMIC_OBJECT_RE: re.Pattern[str] = re.compile(r'\b(?:premises?|findings?)\b', re.IGNORECASE)
TASK_ID_FIELD_RE: re.Pattern[str] = re.compile(r"\btask_id\b\W{0,3}(\d+)", re.IGNORECASE)


def is_corroboration_commentary(fact: str | None) -> bool:
    """True when a clause of `fact` says a task's premise or finding is corroborated.

    Narrow by design: a false positive deletes a true edge, so precision comes
    before recall and the detector fails open on under-firing. Clauses split on
    ``STRICT_CLAUSE_BOUNDARY_RE`` because a longer clause is the unsafe
    direction on a path that deletes edges.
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
