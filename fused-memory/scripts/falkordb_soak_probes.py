"""The FalkorDB re-soak's probes against one private soak server (task 14521, PRD D6).

The PRD is plans/falkordb-replica-route-resoak-prd.md. ``stopwords`` (R1)
shows by query, not from the catalog, whether each node label's fulltext
stopword list is applied. For each word of the label's catalog list it runs a
fulltext query for the word alone, and an evidence read that counts the nodes
whose indexed properties hold the word as a whole token. A hit on any word
means the list is not applied. No hit while some node holds a word means it
is applied. With no such node, or no list, the probe has measured nothing.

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

from shared.cli_boundary import LoudArgumentParser, run_cli
from shared.safe_io import atomic_write_text

from fused_memory.backends.falkor_indices import INDEX_CATALOG_QUERY, resolve_header_positions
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
    graphs = asyncio.run(_stopwords_and_close(connect(endpoint), args.graph))
    _write_json(args.out, {'endpoint': endpoint.uri, 'read_at': read_at, 'graphs': graphs})
    print(f'stopwords on {endpoint.uri}: {len(graphs)} graph(s), written to {args.out}')
    return 0


if __name__ == '__main__':
    sys.exit(run_cli(main))
