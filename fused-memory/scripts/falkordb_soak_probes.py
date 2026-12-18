"""The FalkorDB re-soak's probes against one private soak server (task 14521, PRD D6).

The PRD is plans/falkordb-replica-route-resoak-prd.md. ``stopwords`` (R1)
shows by query, not from the catalog, whether each node label's fulltext
stopword list is applied. For each word of the label's catalog list it runs a
fulltext query for the word alone, and an evidence read that counts the nodes
whose indexed properties hold the word as a whole token. A hit on any word
means the list is not applied. No hit while some node holds a word means it
is applied. With no such node, or no list, or a read the server refused or
timed out (each read is bounded by COUNT_READ_TIMEOUT_MS), the probe has
measured nothing for that label.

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

``search-results`` (R1) records, for every item of the workload's sample, the
uuids production's ``search`` (per sampled fact) and ``search_nodes`` (per
sampled entity name) return, top SEARCH_RESULTS, through the sampled graphiti
backend. A server-side failure (an error reply, a dropped connection or a
timeout) is recorded on its item; any other exception is a tool defect and
fails the command. ``overlap`` compares two such files, control and candidate, without
connecting: per item the intersection, union and Jaccard of the two lists, and
per kind the mean and minimum Jaccard, the identical lists and the changed top
results. An item that errored on either side is counted, not scored.

``relationship-reads`` (R9) runs, per sampled edge uuid, production's own two
undirected RELATES_TO reads, imported from cross_graph_move so a renamed or
changed statement is measured as production issues it: the ``--compact``
fact_embedding read and the presence probe, through a BudgetedGraph. It
records presence, and the embedding reply's length, width and sha256, never
its text, and records a server-side failure per read as ``search-results``
does, plus the ValueError production's embedding read raises on a reply with
no row or no vector. ``compare-reads`` lists the uuids whose presence, digest or errors
differ between two such files, without connecting.

Every subcommand that connects refuses production and the shared scratch
server through _falkordb_soak_common.require_soak_endpoint before it connects.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import sys
from collections.abc import Callable, Mapping, Sequence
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
from fused_memory.backends.graph_access import BudgetedGraph
from fused_memory.config.falkordb_endpoints import FalkorEndpoint
from fused_memory.maintenance.cross_graph_move import (
    _read_edge_fact_embedding,
    _relates_to_edge_already_in_target,
)

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _falkordb_soak_common import (
    COUNT_READ_TIMEOUT_MS,
    EXIT_REFUSED,
    REFUSED_TARGETS,
    open_client,
    require_soak_endpoint,
    text,
)
from _falkordb_soak_sampled_backend import SEARCH_RESULTS, Sample, sampled_backend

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
#: What the server, not the tool, can make a read fail with: an error reply, a lost connection, or the
#: TimeoutError a BudgetedGraph read raises when its budget runs out (timeout_budget.await_within).
SERVER_FAILURES = (ResponseError, *CONNECTION_LOST, TimeoutError)
#: Production's fact_embedding read also raises ValueError on the server's reply: zero rows (an edge the
#: server does not hold) or a non-vector cell (cross_graph_move.py::_read_compact_vector). That is measured.
FACT_EMBEDDING_READ_FAILURES = (*SERVER_FAILURES, ValueError)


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
    result = await graph.ro_query(query, params, timeout=COUNT_READ_TIMEOUT_MS)
    return int(result.result_set[0][0])


async def _label_stopwords(graph: Any, label: _FulltextLabel) -> LabelStopwords:
    if not label.stopwords:
        return LabelStopwords(label.label, label.properties, (), (), StopwordState.NOT_MEASURED, 'no stopword list')
    evidence_query = token_evidence_query(label.label, label.properties)
    words = []
    for word in label.stopwords:
        try:
            hits = await _count(graph, FULLTEXT_HITS_QUERY, {'label': label.label, 'word': word})
            held = await _count(graph, evidence_query, {'padded': f' {word.lower()} '})
        except ResponseError as exc:
            return LabelStopwords(label.label, label.properties, label.stopwords, tuple(words),
                                  StopwordState.NOT_MEASURED, f'a read of {word!r} was refused: {exc}')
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


class InListMode(StrEnum):
    FRESH = 'fresh'
    MIGRATED = 'migrated'


class InListGraphExists(RuntimeError):
    """The fresh probe's scratch graph name is already on the server, so nothing was written."""


@dataclass(frozen=True)
class InListResult:
    outcome: InListOutcome
    count: int | None = None
    message: str | None = None
    reason: str | None = None


async def _provision_fresh(graph: Any) -> tuple[list[str], str | None, LabelStopwords | None]:
    """Production's index statements, one Entity, then the stopword read; a refusal reason stops it.

    A server-side failure on any of them is that reason, so the caller still records the run and
    deletes the scratch graph when the server answers, rather than leaving it to refuse the next run.
    """
    issued = []
    for statement, _ in plan_index_statements(expected_index_set()):
        try:
            await graph.query(statement)
        except (ResponseError, *CONNECTION_LOST) as exc:
            return issued, f'index statement {statement!r} failed: {type(exc).__name__}: {exc}', None
        issued.append(statement)
    try:
        await graph.query(INLIST_INSERT, {'uuid': INLIST_ENTITY_UUID, 'name': INLIST_ENTITY_NAME,
                                          'group_id': INLIST_GRAPH})
        states = await read_stopword_application(graph)
    except (ResponseError, *CONNECTION_LOST) as exc:
        return issued, f'provisioning the {INLIST_LABEL} failed: {type(exc).__name__}: {exc}', None
    entity = next((state for state in states if state.label == INLIST_LABEL), None)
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
    mode = InListMode.FRESH if graph_name is None else InListMode.MIGRATED
    record: dict[str, Any] = {'mode': str(mode), 'graph': INLIST_GRAPH if graph_name is None else graph_name,
                              'control_query': INLIST_CONTROL_QUERY, 'query': INLIST_QUERY}
    if graph_name is not None:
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


SEARCH_KINDS = ('search', 'search_nodes')
BackendFactory = Callable[[Any, Sample], Any]


def sampled_search_backend(client: Any, sample: Sample) -> Any:
    backend, _graphiti = sampled_backend(client, sample)
    return backend


async def _result_uuids(call: Callable[[], Any]) -> dict[str, Any]:
    try:
        found = await call()
    except SERVER_FAILURES as exc:
        return {'results': None, 'error': {'type': type(exc).__name__, 'message': str(exc)}}
    return {'results': [item.uuid for item in found], 'error': None}


async def read_search_results(backend: Any, sample: Sample) -> dict[str, Any]:
    """Per sampled edge the ``search`` result uuids for its fact; per sampled entity the ``search_nodes`` ones."""
    groups = [sample.graph]
    edges = [{'uuid': edge.uuid, **await _result_uuids(
        lambda edge=edge: backend.search(edge.fact, group_ids=groups, num_results=SEARCH_RESULTS))}
        for edge in sample.edges]
    entities = [{'uuid': entity.uuid, **await _result_uuids(
        lambda entity=entity: backend.search_nodes(entity.name, group_ids=groups, max_nodes=SEARCH_RESULTS))}
        for entity in sample.entities]
    return {'graph': sample.graph, 'seed': sample.seed, 'top_n': SEARCH_RESULTS,
            'search': edges, 'search_nodes': entities}


async def _search_and_close(backend: Any, sample: Sample) -> dict[str, Any]:
    try:
        return await read_search_results(backend, sample)
    finally:
        await backend.close()


class SampleMismatch(ValueError):
    """Two result files that were not read from the same sample, so their items cannot be paired."""


@dataclass(frozen=True)
class ItemOverlap:
    uuid: str
    intersection: int
    union: int
    jaccard: float
    top_changed: bool


@dataclass(frozen=True)
class KindOverlap:
    kind: str
    items: tuple[ItemOverlap, ...]
    errored: tuple[str, ...]
    identical: int

    @property
    def mean_jaccard(self) -> float | None:
        return sum(item.jaccard for item in self.items) / len(self.items) if self.items else None

    @property
    def min_jaccard(self) -> float | None:
        return min((item.jaccard for item in self.items), default=None)

    @property
    def top_changed(self) -> int:
        return sum(item.top_changed for item in self.items)

    def to_json(self) -> dict[str, Any]:
        return {'items': [asdict(item) for item in self.items], 'errored': list(self.errored),
                'scored': len(self.items), 'identical': self.identical, 'top_changed': self.top_changed,
                'mean_jaccard': self.mean_jaccard, 'min_jaccard': self.min_jaccard}


def _same_sample(control: Mapping[str, Any], candidate: Mapping[str, Any], kinds: Sequence[str]) -> None:
    for field in ('graph', 'seed'):
        if control[field] != candidate[field]:
            raise SampleMismatch(f'the files are of different {field}s: {control[field]!r} and {candidate[field]!r}')
    for kind in kinds:
        if [item['uuid'] for item in control[kind]] != [item['uuid'] for item in candidate[kind]]:
            raise SampleMismatch(f'the files hold different {kind} item sets')


def _item_overlap(uuid: str, control: Sequence[str], candidate: Sequence[str]) -> ItemOverlap:
    union = len(set(control) | set(candidate))
    intersection = len(set(control) & set(candidate))
    top_changed = (control[0] if control else None) != (candidate[0] if candidate else None)
    return ItemOverlap(uuid, intersection, union, intersection / union if union else 1.0, top_changed)


def overlap(control: Mapping[str, Any], candidate: Mapping[str, Any]) -> tuple[KindOverlap, ...]:
    """Per search kind, how far the candidate's result lists moved from the control's, item by item."""
    _same_sample(control, candidate, SEARCH_KINDS)
    kinds = []
    for kind in SEARCH_KINDS:
        items, errored, identical = [], [], 0
        for left, right in zip(control[kind], candidate[kind], strict=True):
            if left['error'] is not None or right['error'] is not None:
                errored.append(left['uuid'])
                continue
            items.append(_item_overlap(left['uuid'], left['results'], right['results']))
            identical += left['results'] == right['results']
        kinds.append(KindOverlap(kind, tuple(items), tuple(errored), identical))
    return tuple(kinds)


#: Generous: each read is a one-row lookup by uuid, and relationship-reads issues no write.
RELATIONSHIP_READ_BUDGET_S = 300.0
RELATIONSHIP_WRITE_BUDGET_S = 300.0
RELATIONSHIP_READS_OP = 'soak_relationship_reads'
COMPARED_READ_FIELDS = ('edge_present', 'embedding_present', 'embedding_sha256', 'errors')


def _embedding_facts(reply: str | None) -> dict[str, Any]:
    """What is recorded of a ``--compact`` fact_embedding reply: never its text, only its size and digest."""
    if reply is None:
        return {'embedding_present': False}
    inner = reply[1:-1].strip()
    return {'embedding_present': True, 'embedding_length': len(reply),
            'embedding_width': len(inner.split(',')) if inner else 0,
            'embedding_sha256': hashlib.sha256(reply.encode()).hexdigest()}


def _read_error(read: str, exc: Exception) -> dict[str, str]:
    return {'read': read, 'type': type(exc).__name__, 'message': str(exc)}


async def read_relationship_reads(raw_graph: Any, sample: Sample) -> list[dict[str, Any]]:
    """Per sampled edge uuid, production's undirected fact_embedding read and RELATES_TO presence probe."""
    graph = BudgetedGraph(raw_graph, name=sample.graph, read_budget_s=RELATIONSHIP_READ_BUDGET_S,
                          write_budget_s=RELATIONSHIP_WRITE_BUDGET_S)
    edges = []
    for edge in sample.edges:
        entry: dict[str, Any] = {'uuid': edge.uuid, 'edge_present': None, 'embedding_present': None,
                                 'embedding_length': None, 'embedding_width': None, 'embedding_sha256': None,
                                 'errors': []}
        try:
            entry.update(_embedding_facts(
                await _read_edge_fact_embedding(graph, edge.uuid, op=RELATIONSHIP_READS_OP)))
        except FACT_EMBEDDING_READ_FAILURES as exc:
            entry['errors'].append(_read_error('fact_embedding', exc))
        try:
            entry['edge_present'] = await _relates_to_edge_already_in_target(graph, edge.uuid,
                                                                             op=RELATIONSHIP_READS_OP)
        except SERVER_FAILURES as exc:
            entry['errors'].append(_read_error('presence', exc))
        edges.append(entry)
    return edges


async def _relationship_reads_and_close(client: Any, sample: Sample) -> dict[str, Any]:
    try:
        edges = await read_relationship_reads(client.select_graph(sample.graph), sample)
    finally:
        await client.aclose()
    return {'graph': sample.graph, 'seed': sample.seed, 'edges': edges}


@dataclass(frozen=True)
class ReadDifference:
    uuid: str
    fields: tuple[str, ...]


@dataclass(frozen=True)
class ReadsComparison:
    differing: tuple[ReadDifference, ...]
    equal: int


def compare_reads(control: Mapping[str, Any], candidate: Mapping[str, Any]) -> ReadsComparison:
    """The uuids whose presence, embedding digest or errors differ between two relationship-reads files."""
    _same_sample(control, candidate, ('edges',))
    differing = []
    for left, right in zip(control['edges'], candidate['edges'], strict=True):
        fields = tuple(field for field in COMPARED_READ_FIELDS if left[field] != right[field])
        if fields:
            differing.append(ReadDifference(left['uuid'], fields))
    return ReadsComparison(tuple(differing), len(control['edges']) - len(differing))


def _graph_name(value: str) -> str:
    if not value:
        raise argparse.ArgumentTypeError('a graph name must not be empty')
    return value


def _build_parser() -> argparse.ArgumentParser:
    """Each subcommand names its handler: ``handler`` connects to nothing, ``connected`` runs past the refusal."""
    parser = LoudArgumentParser(description='Probes of the FalkorDB re-soak against one private soak server.')
    endpoint = LoudArgumentParser(add_help=False)
    endpoint.add_argument('--host', required=True)
    endpoint.add_argument('--port', type=int, required=True)
    endpoint.add_argument('--out', type=Path, required=True)
    commands = parser.add_subparsers(dest='command', required=True)
    stopwords = commands.add_parser('stopwords', parents=[endpoint],
                                    help="whether each node label's stopword list is applied (R1), read-only")
    stopwords.add_argument('--graph', type=_graph_name, action='append', default=None,
                           help='repeatable; default: every graph')
    stopwords.set_defaults(connected=_stopwords_command)
    in_list = commands.add_parser('in-list', parents=[endpoint],
                                  help='the stopword IN-list query (K7, R8); can kill a 4.x server')
    target = in_list.add_mutually_exclusive_group(required=True)
    target.add_argument('--fresh', action='store_true', help=f'on a scratch graph {INLIST_GRAPH} created here')
    target.add_argument('--graph', type=_graph_name, default=None, help='on this migrated graph, read-only')
    in_list.set_defaults(connected=_in_list_command)
    for name, handler, help_text in (
            ('search-results', _search_results_command, "each sampled item's search / search_nodes result uuids (R1)"),
            ('relationship-reads', _relationship_reads_command,
             "production's two undirected RELATES_TO reads per sampled edge (R9)")):
        sampled = commands.add_parser(name, parents=[endpoint], help=help_text)
        sampled.add_argument('--graph', type=_graph_name, required=True)
        sampled.add_argument('--sample', type=Path, required=True, help="a falkordb_soak_workload.py 'sample' file")
        sampled.set_defaults(connected=handler)
    for name, handler, compared in (('overlap', _overlap_command, 'search-results'),
                                    ('compare-reads', _compare_reads_command, 'relationship-reads')):
        compare = commands.add_parser(name, help=f'compare two {compared} files; connects to nothing')
        compare.add_argument('control', type=Path)
        compare.add_argument('candidate', type=Path)
        compare.add_argument('--out', type=Path, required=True)
        compare.set_defaults(handler=handler)
    return parser


def _write_json(path: Path, record: Any) -> None:
    atomic_write_text(path, json.dumps(record, indent=2) + '\n', mkdir=True)


def _refused(message: object) -> int:
    print(f'REFUSED: {message}', file=sys.stderr)
    return EXIT_REFUSED


def _overlap_command(args: argparse.Namespace) -> int:
    control, candidate = (json.loads(path.read_text()) for path in (args.control, args.candidate))
    try:
        kinds = overlap(control, candidate)
    except SampleMismatch as exc:
        return _refused(exc)
    _write_json(args.out, {'control': str(args.control), 'candidate': str(args.candidate), 'graph': control['graph'],
                           'seed': control['seed'], 'top_n': control['top_n'],
                           'kinds': {kind.kind: kind.to_json() for kind in kinds}})
    print(f'overlap written to {args.out}')
    return 0


def _compare_reads_command(args: argparse.Namespace) -> int:
    control, candidate = (json.loads(path.read_text()) for path in (args.control, args.candidate))
    try:
        comparison = compare_reads(control, candidate)
    except SampleMismatch as exc:
        return _refused(exc)
    _write_json(args.out, {'control': str(args.control), 'candidate': str(args.candidate),
                           'graph': control['graph'], 'seed': control['seed'], **asdict(comparison)})
    print(f'{len(comparison.differing)} differing, {comparison.equal} equal: written to {args.out}')
    return 0


class _Refusal(Exception):
    """A connected subcommand's refusal after the endpoint check: nothing is written."""


#: A connected handler reads the server and returns what it adds to the record, or raises _Refusal.
ConnectedHandler = Callable[[argparse.Namespace, FalkorEndpoint, Callable[[FalkorEndpoint], Any], BackendFactory],
                            dict[str, Any]]


def _read_sample(args: argparse.Namespace) -> Sample:
    sample = Sample.from_json(json.loads(args.sample.read_text()))
    if sample.graph != args.graph:
        raise _Refusal(f'the sample in {args.sample} is not of graph {args.graph!r}')
    return sample


def _stopwords_command(args: argparse.Namespace, endpoint: FalkorEndpoint, connect: Callable[[FalkorEndpoint], Any],
                       backend_factory: BackendFactory) -> dict[str, Any]:
    return {'graphs': asyncio.run(_stopwords_and_close(connect(endpoint), args.graph))}


def _in_list_command(args: argparse.Namespace, endpoint: FalkorEndpoint, connect: Callable[[FalkorEndpoint], Any],
                     backend_factory: BackendFactory) -> dict[str, Any]:
    try:
        return asyncio.run(_in_list_and_close(connect(endpoint), args.graph))
    except InListGraphExists as exc:
        raise _Refusal(exc) from exc


def _search_results_command(args: argparse.Namespace, endpoint: FalkorEndpoint,
                            connect: Callable[[FalkorEndpoint], Any], backend_factory: BackendFactory) -> dict[str, Any]:
    sample = _read_sample(args)
    return asyncio.run(_search_and_close(backend_factory(connect(endpoint), sample), sample))


def _relationship_reads_command(args: argparse.Namespace, endpoint: FalkorEndpoint,
                                connect: Callable[[FalkorEndpoint], Any],
                                backend_factory: BackendFactory) -> dict[str, Any]:
    sample = _read_sample(args)
    return asyncio.run(_relationship_reads_and_close(connect(endpoint), sample))


def main(argv: list[str] | None = None, *, connect: Callable[[FalkorEndpoint], Any] = open_client,
         backend_factory: BackendFactory = sampled_search_backend) -> int:
    args = _build_parser().parse_args(argv)
    if 'handler' in args:
        return args.handler(args)
    try:
        endpoint = require_soak_endpoint(args.host, args.port)
    except REFUSED_TARGETS as exc:
        return _refused(exc)
    handler: ConnectedHandler = args.connected
    record: dict[str, Any] = {'endpoint': endpoint.uri, 'read_at': datetime.now(UTC).isoformat(timespec='seconds')}
    try:
        record.update(handler(args, endpoint, connect, backend_factory))
    except _Refusal as exc:
        return _refused(exc)
    _write_json(args.out, record)
    print(f'{args.command} on {endpoint.uri}: written to {args.out}')
    return 0


if __name__ == '__main__':
    sys.exit(run_cli(main))
