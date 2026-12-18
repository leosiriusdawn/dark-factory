"""The FalkorDB re-soak's probes against one private soak server (task 14521, PRD D6).

The PRD is plans/falkordb-replica-route-resoak-prd.md. ``stopwords`` (R1)
shows by query, not from the catalog, whether each node label's fulltext
stopword list is applied. For each word of the label's catalog list it runs a
fulltext query for the word alone, and an evidence read that counts the nodes
whose indexed properties hold the word as a whole token. A hit on any word
means the list is not applied. No hit while some node holds a word means it
is applied. With no such node, or no list, the probe has measured nothing.

``in-list`` (K7, R8) runs the #3348 crash shape, ``MATCH (n:Entity) WHERE
n.uuid IN [...] RETURN count(n)`` with a stopword first in the list, through
GRAPH.RO_QUERY, after a stopword-free control query that must answer.
``--fresh`` runs it on a scratch graph this run creates, provisioned with
production's own index statements (falkor_indices.plan_index_statements) and
shown by ``stopwords``' read to apply its stopword list. ``--graph G`` runs it
on a migrated graph and writes nothing. A server that drops the connection and
then fails a PING is recorded as ``server lost``: that is the probe's result,
and the command exits 0. Never run it in a live test: on 4.x it kills the
server.

Every subcommand that connects refuses production and the shared scratch
server through _falkordb_soak_common.require_soak_endpoint before it connects.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

from graphiti_core.driver.falkordb import STOPWORDS
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError
from shared.cli_boundary import LoudArgumentParser, run_cli
from shared.safe_io import atomic_write_text

from fused_memory.backends.falkor_indices import (
    INDEX_CATALOG_QUERY,
    expected_index_set,
    plan_index_statements,
    resolve_header_positions,
)
from fused_memory.config.falkordb_endpoints import FalkorEndpoint

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _falkordb_soak_common import (
    EXIT_REFUSED,
    REFUSED_TARGETS,
    open_client,
    require_soak_endpoint,
    text,
)

STOPWORD_CATALOG_COLUMNS = {'label': 'label', 'types': 'types', 'stopwords': 'stopwords', 'entity_type': 'entitytype'}
FULLTEXT_HITS_QUERY = 'CALL db.idx.fulltext.queryNodes($label, $word) YIELD node RETURN count(node)'

INLIST_GRAPH = 'soak_probe_inlist'
INLIST_ENTITY_UUID = 'soak-probe-inlist-zebra'
INLIST_ENTITY_NAME = 'the zebra'
INLIST_LABEL = 'Entity'
INLIST_STOPWORD = STOPWORDS[0]
INLIST_INSERT = 'CREATE (:Entity {uuid: $uuid, name: $name, group_id: $group_id})'
# Literal lists, not parameters: the literal IN-list is the shape that crashed (task 7794).
INLIST_CONTROL_QUERY = f"MATCH (n:Entity) WHERE n.uuid IN ['{INLIST_ENTITY_UUID}'] RETURN count(n)"
INLIST_QUERY = f"MATCH (n:Entity) WHERE n.uuid IN ['{INLIST_STOPWORD}', '{INLIST_ENTITY_UUID}'] RETURN count(n)"
CONNECTION_LOST = (RedisConnectionError, RedisTimeoutError)


class StopwordState(StrEnum):
    APPLIED = 'applied'
    NOT_APPLIED = 'not applied'
    NOT_MEASURED = 'not measured'


@dataclass(frozen=True)
class WordEvidence:
    word: str
    fulltext_hits: int
    evidence_nodes: int


@dataclass(frozen=True)
class LabelStopwords:
    label: str
    properties: tuple[str, ...]
    stopwords: tuple[str, ...]
    words: tuple[WordEvidence, ...]
    state: StopwordState
    reason: str | None

    def to_json(self) -> dict[str, Any]:
        return {**asdict(self), 'state': str(self.state)}


@dataclass(frozen=True)
class _FulltextLabel:
    label: str
    properties: tuple[str, ...]
    stopwords: tuple[str, ...]


def _fulltext_node_labels(header: Any, rows: Sequence[Sequence[Any]]) -> list[_FulltextLabel]:
    """Each NODE label carrying a fulltext index, with its fulltext properties and its catalog stopword list."""
    at = resolve_header_positions(header, STOPWORD_CATALOG_COLUMNS)
    labels = []
    for row in rows:
        if text(row[at['entity_type']]) != 'NODE':
            continue
        fulltext = tuple(sorted(text(field) for field, types in row[at['types']].items()
                                if 'FULLTEXT' in {text(t) for t in types}))
        if fulltext:
            labels.append(_FulltextLabel(text(row[at['label']]), fulltext,
                                         tuple(text(word) for word in row[at['stopwords']] or ())))
    return sorted(labels, key=lambda label: label.label)


def token_evidence_query(label: str, properties: Sequence[str]) -> str:
    """Count *label* nodes holding ``$padded`` (a word padded with spaces) as a whole token of any property."""
    held = ' OR '.join(f"(' ' + toLower(n.`{field}`) + ' ') CONTAINS $padded" for field in properties)
    return f'MATCH (n:`{label}`) WHERE {held} RETURN count(n)'


async def _count(graph: Any, query: str, params: dict[str, Any]) -> int:
    result = await graph.ro_query(query, params)
    return int(result.result_set[0][0])


async def _label_stopwords(graph: Any, label: _FulltextLabel) -> LabelStopwords:
    if not label.stopwords:
        return LabelStopwords(label.label, label.properties, (), (), StopwordState.NOT_MEASURED, 'no stopword list')
    evidence_query = token_evidence_query(label.label, label.properties)
    words = []
    for word in label.stopwords:
        hits = await _count(graph, FULLTEXT_HITS_QUERY, {'label': label.label, 'word': word})
        held = await _count(graph, evidence_query, {'padded': f' {word.lower()} '})
        words.append(WordEvidence(word, hits, held))
    if any(word.fulltext_hits for word in words):
        state, reason = StopwordState.NOT_APPLIED, None
    elif any(word.evidence_nodes for word in words):
        state, reason = StopwordState.APPLIED, None
    else:
        state, reason = StopwordState.NOT_MEASURED, 'no node holds a stopword as a token'
    return LabelStopwords(label.label, label.properties, label.stopwords, tuple(words), state, reason)


async def read_stopword_application(graph: Any) -> tuple[LabelStopwords, ...]:
    """Whether each fulltext node label's stopword list is applied, shown by read-only queries."""
    catalog = await graph.ro_query(INDEX_CATALOG_QUERY)
    labels = _fulltext_node_labels(catalog.header, catalog.result_set)
    return tuple([await _label_stopwords(graph, label) for label in labels])


class InListOutcome(StrEnum):
    ANSWERED = 'answered'
    ERROR_REPLY = 'error reply'
    SERVER_LOST = 'server lost'
    NOT_MEASURED = 'not measured'


class InListGraphExists(RuntimeError):
    """The fresh probe's scratch graph name is already on the server, so nothing was written."""


@dataclass(frozen=True)
class InListResult:
    outcome: InListOutcome
    count: int | None = None
    message: str | None = None
    reason: str | None = None


async def _provision_fresh(graph: Any) -> tuple[list[str], str | None, LabelStopwords | None]:
    """Production's index statements, one Entity, then the stopword read; a refusal reason stops it."""
    issued = []
    for statement, _ in plan_index_statements(expected_index_set()):
        try:
            await graph.query(statement)
        except ResponseError as exc:
            return issued, f'index statement {statement!r} was refused: {exc}', None
        issued.append(statement)
    await graph.query(INLIST_INSERT, {'uuid': INLIST_ENTITY_UUID, 'name': INLIST_ENTITY_NAME,
                                      'group_id': INLIST_GRAPH})
    entity = next((state for state in await read_stopword_application(graph) if state.label == INLIST_LABEL), None)
    if entity is None or entity.state is not StopwordState.APPLIED:
        shown = 'no fulltext index' if entity is None else f'{entity.state} ({entity.reason})'
        return issued, f'the {INLIST_LABEL} stopword list is not shown applied on the fresh graph: {shown}', entity
    return issued, None, entity


async def _server_answers(client: Any) -> bool:
    try:
        await client.connection.ping()
    except CONNECTION_LOST:
        return False
    return True


async def run_in_list(client: Any, graph: Any) -> InListResult:
    """The control query, then the stopword IN-list; only the redis connection-error family is caught."""
    try:
        await graph.ro_query(INLIST_CONTROL_QUERY)
    except (ResponseError, *CONNECTION_LOST) as exc:
        return InListResult(InListOutcome.NOT_MEASURED, reason=f'the control query failed: {type(exc).__name__}: {exc}')
    try:
        result = await graph.ro_query(INLIST_QUERY)
    except ResponseError as exc:
        return InListResult(InListOutcome.ERROR_REPLY, message=str(exc))
    except CONNECTION_LOST as exc:
        if await _server_answers(client):
            return InListResult(InListOutcome.NOT_MEASURED, message=str(exc),
                                reason='the connection dropped but PING still answers')
        return InListResult(InListOutcome.SERVER_LOST, message=str(exc))
    return InListResult(InListOutcome.ANSWERED, count=int(result.result_set[0][0]))


async def probe_in_list(client: Any, graph_name: str | None) -> dict[str, Any]:
    """``graph_name`` None runs fresh on INLIST_GRAPH, created and deleted here; else on that graph, read-only."""
    record: dict[str, Any] = {'mode': 'migrated' if graph_name else 'fresh', 'graph': graph_name or INLIST_GRAPH,
                              'control_query': INLIST_CONTROL_QUERY, 'query': INLIST_QUERY}
    if graph_name:
        result = await run_in_list(client, client.select_graph(graph_name))
        return {**record, **_result_json(result), 'deleted': None}
    if INLIST_GRAPH in {text(name) for name in await client.list_graphs()}:
        raise InListGraphExists(f'graph {INLIST_GRAPH!r} already exists on this server; the probe must create it, '
                                'so nothing was written')
    graph = client.select_graph(INLIST_GRAPH)
    issued, refusal, entity = await _provision_fresh(graph)
    record.update(index_statements=issued, stopwords=entity.to_json() if entity else None)
    result = (InListResult(InListOutcome.NOT_MEASURED, reason=refusal) if refusal
              else await run_in_list(client, graph))
    deleted = result.outcome is not InListOutcome.SERVER_LOST and await _server_answers(client)
    if deleted:
        await graph.delete()
    return {**record, **_result_json(result), 'deleted': deleted}


def _result_json(result: InListResult) -> dict[str, Any]:
    return {**asdict(result), 'outcome': str(result.outcome)}


async def _in_list_and_close(client: Any, graph_name: str | None) -> dict[str, Any]:
    try:
        return await probe_in_list(client, graph_name)
    finally:
        await client.aclose()


async def _stopwords_and_close(client: Any, graphs: Sequence[str] | None) -> dict[str, Any]:
    try:
        names = list(graphs) if graphs else sorted(text(name) for name in await client.list_graphs())
        return {name: [state.to_json() for state in await read_stopword_application(client.select_graph(name))]
                for name in names}
    finally:
        await client.aclose()


def _build_parser() -> argparse.ArgumentParser:
    parser = LoudArgumentParser(description='Probes of the FalkorDB re-soak against one private soak server.')
    endpoint = LoudArgumentParser(add_help=False)
    endpoint.add_argument('--host', required=True)
    endpoint.add_argument('--port', type=int, required=True)
    endpoint.add_argument('--out', type=Path, required=True)
    commands = parser.add_subparsers(dest='command', required=True)
    stopwords = commands.add_parser('stopwords', parents=[endpoint],
                                    help="whether each node label's stopword list is applied (R1), read-only")
    stopwords.add_argument('--graph', action='append', default=None, help='repeatable; default: every graph')
    in_list = commands.add_parser('in-list', parents=[endpoint],
                                  help='the stopword IN-list query (K7, R8); can kill a 4.x server')
    target = in_list.add_mutually_exclusive_group(required=True)
    target.add_argument('--fresh', action='store_true', help=f'on a scratch graph {INLIST_GRAPH} created here')
    target.add_argument('--graph', default=None, help='on this migrated graph, read-only')
    return parser


def _write_json(path: Path, record: Any) -> None:
    atomic_write_text(path, json.dumps(record, indent=2) + '\n', mkdir=True)


def main(argv: list[str] | None = None, *, connect: Callable[[FalkorEndpoint], Any] = open_client) -> int:
    args = _build_parser().parse_args(argv)
    try:
        endpoint = require_soak_endpoint(args.host, args.port)
    except REFUSED_TARGETS as exc:
        print(f'REFUSED: {exc}', file=sys.stderr)
        return EXIT_REFUSED
    read_at = datetime.now(UTC).isoformat(timespec='seconds')
    if args.command == 'in-list':
        try:
            record = asyncio.run(_in_list_and_close(connect(endpoint), args.graph))
        except InListGraphExists as exc:
            print(f'REFUSED: {exc}', file=sys.stderr)
            return EXIT_REFUSED
        _write_json(args.out, {'endpoint': endpoint.uri, 'read_at': read_at, **record})
        print(f'in-list on {endpoint.uri}: {record["outcome"]}, written to {args.out}')
        return 0
    graphs = asyncio.run(_stopwords_and_close(connect(endpoint), args.graph))
    _write_json(args.out, {'endpoint': endpoint.uri, 'read_at': read_at, 'graphs': graphs})
    print(f'stopwords on {endpoint.uri}: {len(graphs)} graph(s), written to {args.out}')
    return 0


if __name__ == '__main__':
    sys.exit(run_cli(main))
