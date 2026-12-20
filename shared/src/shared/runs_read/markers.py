"""Queries for the dashboard's quality markers over runs.db (contract C5, S22 rho3).

dashboard/src/dashboard/data/quality_markers.py reads runs.db only through
these constructors, run with run_query on the caller's connection.

The records hand values back AS STORED (:data:`StoredValue`). Every
readability judgement (a naive timestamp, an unknown source layer, a
malformed reload entry) stays with the dashboard, which skips and counts such
rows; a strict decoder here would raise, and a decode error fails the whole
read (INV-11). Only an event payload that is not a JSON object is answered
here, as None fields.

:func:`model_id_first_uses` reads invocations in S20 C7 class
row-as-invocation: a model id is dated by the earliest attempt whose result
was used (shared/src/shared/invocation_attempts.py::returned_attempt_predicate).

Stdlib-only, plus shared.run_events for the event vocabulary and
shared.invocation_attempts for the returned-attempt filter.
"""
from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import TypeVar

from shared.invocation_attempts import returned_attempt_predicate
from shared.run_events import EventType
from shared.runs_read.query import RunsQuery

__all__ = [
    'ConfigReloadRow',
    'ModelIdFirstUse',
    'RoutingDecisionRow',
    'RunCodeSha',
    'StoredValue',
    'config_reloads',
    'model_id_first_uses',
    'routing_decisions',
    'run_code_shas',
]

T = TypeVar('T')

StoredValue = str | int | float | bytes | None
"""A value as SQLite hands it back."""


@dataclass(frozen=True)
class RoutingDecisionRow:
    """One routing_decision event: the role column (else the payload's) and the payload's route.

    Every payload field is None when the stored data is not a JSON object.
    """

    event_id: int
    timestamp: StoredValue
    role: StoredValue
    source_layer: StoredValue
    model: StoredValue
    effort: StoredValue
    budget_usd: StoredValue
    max_turns: StoredValue
    rule_id: StoredValue
    prompt_digest: StoredValue


@dataclass(frozen=True)
class ConfigReloadRow:
    """One config_reload event; *report* is its payload, None when not a JSON object.

    Only the top level of *report* is read-only: its nested sections stay plain parsed JSON.
    """

    event_id: int
    timestamp: StoredValue
    report: Mapping[str, object] | None


@dataclass(frozen=True)
class RunCodeSha:
    """One runs row that recorded the commit its process was imported from."""

    run_id: str
    started_at: StoredValue
    code_sha: StoredValue


@dataclass(frozen=True)
class ModelIdFirstUse:
    """The earliest returned invocation of model alias *alias* served by *model_id*."""

    alias: str
    first_started_at: StoredValue
    model_id: StoredValue


_OBJECT_DOC = "CASE WHEN json_valid(data) AND json_type(data) = 'object' THEN data END"
"""The event payload when it is a JSON object, else NULL."""


def _decode_routing(rows: Sequence[sqlite3.Row]) -> list[RoutingDecisionRow]:
    return [
        RoutingDecisionRow(
            event_id=int(row['id']), timestamp=row['timestamp'], role=row['role'],
            source_layer=row['source_layer'], model=row['model'], effort=row['effort'],
            budget_usd=row['budget_usd'], max_turns=row['max_turns'], rule_id=row['rule_id'],
            prompt_digest=row['prompt_digest'],
        )
        for row in rows
    ]


def routing_decisions(*, after: int, limit: int | None) -> RunsQuery[list[RoutingDecisionRow]]:
    """At most *limit* routing_decision events with id above *after* (None: all), by id."""
    if limit is not None and limit < 1:
        raise ValueError(f'limit must be at least 1 or None, got {limit!r}')
    return RunsQuery(
        sql=f"""
SELECT id, timestamp, COALESCE(role, json_extract(doc, '$.role')) AS role,
       json_extract(doc, '$.source_layer') AS source_layer,
       json_extract(doc, '$.model') AS model, json_extract(doc, '$.effort') AS effort,
       json_extract(doc, '$.budget_usd') AS budget_usd,
       json_extract(doc, '$.max_turns') AS max_turns,
       json_extract(doc, '$.rule_id') AS rule_id,
       json_extract(doc, '$.prompt_digest') AS prompt_digest
FROM (
    SELECT id, timestamp, role, {_OBJECT_DOC} AS doc
    FROM events
    WHERE event_type = ? AND id > ?
    ORDER BY id
    LIMIT ?
)
ORDER BY id
""",
        params=(EventType.routing_decision.value, after, -1 if limit is None else limit),
        decode=_decode_routing,
    )


def _decode_reloads(rows: Sequence[sqlite3.Row]) -> list[ConfigReloadRow]:
    return [
        ConfigReloadRow(
            event_id=int(row['id']), timestamp=row['timestamp'],
            report=None if row['doc'] is None else MappingProxyType(json.loads(row['doc'])),
        )
        for row in rows
    ]


def config_reloads() -> RunsQuery[list[ConfigReloadRow]]:
    """Every config_reload event, by id."""
    return RunsQuery(
        sql=f'SELECT id, timestamp, {_OBJECT_DOC} AS doc FROM events WHERE event_type = ? ORDER BY id',
        params=(EventType.config_reload.value,),
        decode=_decode_reloads,
    )


def _no_rows(decode: Callable[[Sequence[sqlite3.Row]], T]) -> RunsQuery[T]:
    """The last fallback of a query an older store cannot answer: no rows, the same decoder."""
    return RunsQuery(sql='SELECT NULL WHERE 0', params=(), decode=decode)


def _decode_code_shas(rows: Sequence[sqlite3.Row]) -> list[RunCodeSha]:
    return [
        RunCodeSha(str(row['run_id']), row['started_at'], row['code_sha']) for row in rows
    ]


def run_code_shas() -> RunsQuery[list[RunCodeSha]]:
    """The runs rows that recorded a code_sha; no rows on a store older than runs.code_sha."""
    return RunsQuery(
        sql='SELECT run_id, started_at, code_sha FROM runs WHERE code_sha IS NOT NULL',
        params=(),
        decode=_decode_code_shas,
        requires_columns={'runs': frozenset({'run_id', 'started_at', 'code_sha'})},
        fallback=_no_rows(_decode_code_shas),
    )


def _decode_first_uses(rows: Sequence[sqlite3.Row]) -> list[ModelIdFirstUse]:
    return [
        ModelIdFirstUse(str(row['model']), row['first_started_at'], row['model_id'])
        for row in rows
    ]


_FIRST_USE_COLUMNS = frozenset({'model', 'model_id', 'started_at'})
_RETURNED_REQUIRES = frozenset({'returned'})


def model_id_first_uses() -> RunsQuery[list[ModelIdFirstUse]]:
    """Per (alias, model id), its earliest returned invocation: S20 C7 class row-as-invocation.

    A store older than invocations.returned holds only returned attempts, so
    there every row counts; one older than invocations.model_id answers no rows.
    """

    def variant(columns: frozenset[str]) -> str:
        return (
            'SELECT model, MIN(started_at) AS first_started_at, model_id FROM invocations'
            f' WHERE model_id IS NOT NULL AND {returned_attempt_predicate(columns)}'
            ' GROUP BY model, model_id'
        )

    every_row = RunsQuery(
        sql=variant(frozenset()),
        params=(),
        decode=_decode_first_uses,
        requires_columns={'invocations': _FIRST_USE_COLUMNS},
        fallback=_no_rows(_decode_first_uses),
    )
    return RunsQuery(
        sql=variant(_RETURNED_REQUIRES),
        params=(),
        decode=_decode_first_uses,
        requires_columns={'invocations': _FIRST_USE_COLUMNS | _RETURNED_REQUIRES},
        fallback=every_row,
    )
