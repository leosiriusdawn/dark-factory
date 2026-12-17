"""Which of a task's ``metadata.memory_hints.queries`` get executed.

Reconciliation attaches ``memory_hints`` to some tasks. Only the leading
``HINT_QUERIES_EXECUTED`` queries are ever run, and three readers must agree on
exactly that prefix:

- reconciliation's context assembler runs it
  (``fused-memory/src/fused_memory/reconciliation/context_assembler.py::ContextAssembler``,
  through :func:`executed_hint_queries`);
- audit-trail rotation never sheds it
  (``fused-memory/src/fused_memory/recon_state/audit_trail_rotation.py::_bounded_query_indexes``,
  over the list ``_hint_queries`` there reads through :func:`hint_query_list`);
- the dispatched-agent briefing relays it. For task-scoped roles
  ``shared/src/shared/briefing_queries.py::BriefingScope.from_task`` reads it;
  for the plan-scoped implementer and debugger
  ``orchestrator/src/orchestrator/workflow.py::TaskWorkflow`` reads it and
  passes it to the prompt builder. Memory recall then only fires
  ``BriefingScope.hint_queries``.

This module is that prefix's one home, and the one home of the shape parse
both execution and rotation start from. It imports nothing but the stdlib.
"""
from __future__ import annotations

from collections.abc import Mapping

__all__ = ['HINT_QUERIES_EXECUTED', 'executed_hint_queries', 'hint_query_list']

# How many leading memory_hints queries are executed; rotation never sheds this prefix.
HINT_QUERIES_EXECUTED = 3


def hint_query_list(metadata: object) -> list[object] | None:
    """The raw ``metadata.memory_hints.queries`` list, entries unchecked.

    None for every shape without a dict-shaped ``queries`` list: no
    metadata, no ``memory_hints``, the legacy list-shaped hints, or a
    ``queries`` value that is not a list. What to do with a bad entry is
    each caller's own rule: execution drops it, rotation leaves the whole
    list alone.
    """
    if not isinstance(metadata, Mapping):
        return None
    hints = metadata.get('memory_hints')
    if not isinstance(hints, Mapping):
        return None
    queries = hints.get('queries')
    return queries if isinstance(queries, list) else None


def executed_hint_queries(metadata: object) -> tuple[str, ...]:
    """The executed prefix of ``metadata.memory_hints.queries``.

    The raw list is sliced to ``HINT_QUERIES_EXECUTED`` first, then blank and
    non-string entries are dropped, so a bad entry inside the prefix is never
    back-filled from a later position. Any shape :func:`hint_query_list`
    refuses yields ``()``.
    """
    queries = hint_query_list(metadata)
    if queries is None:
        return ()
    return tuple(
        query
        for query in queries[:HINT_QUERIES_EXECUTED]
        if isinstance(query, str) and query.strip()
    )
