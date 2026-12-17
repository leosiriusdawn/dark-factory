"""Which of a task's ``metadata.memory_hints.queries`` get executed.

Reconciliation attaches ``memory_hints`` to some tasks. Only the leading
``HINT_QUERIES_EXECUTED`` queries are ever run, and three readers must agree on
exactly that prefix:

- reconciliation's context assembler runs it
  (``fused_memory/reconciliation/context_assembler.py``);
- audit-trail rotation never sheds it
  (``fused_memory/recon_state/audit_trail_rotation.py``);
- the dispatched-agent briefing relays it
  (``orchestrator/agents/memory_recall.py``).

This module is that prefix's one home. It imports nothing but the stdlib.
"""
from __future__ import annotations

from collections.abc import Mapping

__all__ = ['HINT_QUERIES_EXECUTED', 'executed_hint_queries']

# How many leading memory_hints queries are executed; rotation never sheds this prefix.
HINT_QUERIES_EXECUTED = 3


def executed_hint_queries(metadata: object) -> tuple[str, ...]:
    """The executed prefix of ``metadata.memory_hints.queries``.

    The raw list is sliced to ``HINT_QUERIES_EXECUTED`` first, then blank and
    non-string entries are dropped, so a bad entry inside the prefix is never
    back-filled from a later position. Any shape without a dict-shaped
    ``queries`` list (no metadata, the legacy list-shaped hints) yields ``()``.
    """
    if not isinstance(metadata, Mapping):
        return ()
    hints = metadata.get('memory_hints')
    if not isinstance(hints, Mapping):
        return ()
    queries = hints.get('queries')
    if not isinstance(queries, list):
        return ()
    return tuple(
        query
        for query in queries[:HINT_QUERIES_EXECUTED]
        if isinstance(query, str) and query.strip()
    )
