#!/usr/bin/env python3
"""Which edges that an episode lists in ``entity_edges`` are gone from the graph, and which did episode dedup delete by mistake?

A lost edge is a RELATES_TO uuid some Episodic node still lists although its
graph stores neither that edge nor a ``superseded_edge_uuid`` stamp naming it.

The defect leaves a trace. Until task 15596, fused_memory/services/
episode_identity.py::EpisodeIdentityReconciler._dedup_episode_edges took the
second mention of one edge within an episode for a duplicate and deleted the
edge itself. The episode node keeps both mentions, so a missing uuid that one
episode lists TWICE was deleted by that write. A missing uuid never listed
twice had another cause. Evidence and controls:
plans/lost-episode-edges-census-2026-12-30/report.md.

Reads a COPY of the graphs only: load a dump into a throwaway FalkorDB and name
its localhost port. The production port is refused before anything is opened.

Usage::

    python scripts/census_lost_episode_edges.py --port 6391 [--older-port 6392] \\
        [--write-journal write_journal.db] [--graph NAME ...] --out-dir DIR

Exit codes: 0 ran; 1 nothing was written, because a source was unavailable, a
read was incomplete, or --out-dir holds a .tsv this run would not replace; 2 bad
arguments, or a port that is production's; 3 writing failed, so --out-dir may
hold only part of the census.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import io
import json
import logging
import os
import sqlite3
import sys
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from contextlib import aclosing, closing
from dataclasses import asdict, dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, Protocol

from falkordb.asyncio import FalkorDB

from fused_memory.backends.falkor_read_only import PagedQuery, ReadOnlyGraphReader
from fused_memory.backends.paged_read import PagedRead
from fused_memory.config.falkordb_endpoints import (
    FalkorEndpoint,
    ProductionFalkorDBTarget,
    is_production_falkordb,
)

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _graph_script_cli import GRAPH_UNAVAILABLE, write_files_atomically

logger = logging.getLogger('census_lost_episode_edges')

EDGE_READ = PagedQuery(
    match='MATCH ()-[r:RELATES_TO]->()', row='r', returns=('r.uuid', 'r.superseded_edge_uuid'),
)
EPISODE_READ = PagedQuery(
    match='MATCH (e:Episodic)', row='e',
    returns=('e.uuid', 'e.created_at', 'size(e.content)', 'e.entity_edges'),
)


@dataclass(frozen=True)
class EpisodeListing:
    """One Episodic node and the edge uuids it lists, repeats included."""

    uuid: str
    created_at: str
    content_chars: int
    edge_uuids: tuple[str, ...]

    @classmethod
    def from_row(cls, row: Sequence[Any]) -> EpisodeListing:
        uuid, created_at, content_chars, entity_edges = row
        return cls(uuid, created_at or '', content_chars or 0, tuple(entity_edges or ()))

    def listed_twice(self) -> frozenset[str]:
        return frozenset(uuid for uuid, mentions in Counter(self.edge_uuids).items() if mentions > 1)


@dataclass(frozen=True)
class GraphSnapshot:
    graph: str
    edge_uuids: frozenset[str]
    superseded_uuids: frozenset[str]
    episodes: tuple[EpisodeListing, ...]


class EdgeFate(StrEnum):
    RELOCATED = 'relocated'
    DELETED_ON_REQUEST = 'deleted_on_request'
    LOST_TO_DEDUP = 'lost_to_dedup'
    UNATTRIBUTED = 'unattributed'


@dataclass(frozen=True)
class MissingEdge:
    """``carriers`` are the episodes listing the edge, oldest first; ``deleting_episode`` is known only for LOST_TO_DEDUP."""

    uuid: str
    fate: EdgeFate
    carriers: tuple[str, ...]
    minting_episode: str
    deleting_episode: str | None


def classify_missing_edges(
    snapshot: GraphSnapshot, *, living_elsewhere: frozenset[str], deleted_on_request: frozenset[str],
) -> tuple[MissingEdge, ...]:
    accounted_for = snapshot.edge_uuids | snapshot.superseded_uuids
    carriers: defaultdict[str, list[str]] = defaultdict(list)
    last_listed_twice_by: dict[str, str] = {}
    for episode in sorted(snapshot.episodes, key=lambda episode: (episode.created_at, episode.uuid)):
        for uuid in frozenset(episode.edge_uuids) - accounted_for:
            carriers[uuid].append(episode.uuid)
        for uuid in episode.listed_twice() - accounted_for:
            last_listed_twice_by[uuid] = episode.uuid

    def fate_of(uuid: str) -> EdgeFate:
        if uuid in living_elsewhere:
            return EdgeFate.RELOCATED
        if uuid in deleted_on_request:
            return EdgeFate.DELETED_ON_REQUEST
        if uuid in last_listed_twice_by:
            return EdgeFate.LOST_TO_DEDUP
        return EdgeFate.UNATTRIBUTED

    def missing(uuid: str) -> MissingEdge:
        fate = fate_of(uuid)
        return MissingEdge(
            uuid=uuid,
            fate=fate,
            carriers=tuple(carriers[uuid]),
            minting_episode=carriers[uuid][0],
            deleting_episode=last_listed_twice_by[uuid] if fate is EdgeFate.LOST_TO_DEDUP else None,
        )

    return tuple(missing(uuid) for uuid in sorted(carriers))


@dataclass(frozen=True)
class GraphTally:
    """``listed_twice_present`` counts stored edges carrying the loss signature, its false-positive control.

    ``minting_*`` is the re-ingest unit of the LOST_TO_DEDUP edges: their
    oldest carriers, each counted once. ``lost_held_by_older`` is None when no
    older copy was read.
    """

    graph: str
    episodes: int
    stored_edges: int
    listed_uuids: int
    relocated: int
    deleted_on_request: int
    lost_to_dedup: int
    unattributed: int
    listed_twice_present: int
    lost_held_by_older: int | None
    minting_episodes: int
    minting_content_chars: int


def tally_graph(
    snapshot: GraphSnapshot, missing: Sequence[MissingEdge], *, held_by_older: frozenset[str] | None,
) -> GraphTally:
    fates = Counter(edge.fate for edge in missing)
    lost = [edge for edge in missing if edge.fate is EdgeFate.LOST_TO_DEDUP]
    minting = {edge.minting_episode for edge in lost}
    listed_twice = frozenset[str]().union(*(episode.listed_twice() for episode in snapshot.episodes))
    return GraphTally(
        graph=snapshot.graph,
        episodes=len(snapshot.episodes),
        stored_edges=len(snapshot.edge_uuids),
        listed_uuids=len(frozenset[str]().union(*(episode.edge_uuids for episode in snapshot.episodes))),
        relocated=fates[EdgeFate.RELOCATED],
        deleted_on_request=fates[EdgeFate.DELETED_ON_REQUEST],
        lost_to_dedup=len(lost),
        unattributed=fates[EdgeFate.UNATTRIBUTED],
        listed_twice_present=len(listed_twice & snapshot.edge_uuids),
        lost_held_by_older=None if held_by_older is None else sum(edge.uuid in held_by_older for edge in lost),
        minting_episodes=len(minting),
        minting_content_chars=sum(
            episode.content_chars for episode in snapshot.episodes if episode.uuid in minting
        ),
    )


def requested_deletions(journal_path: Path) -> frozenset[str]:
    """The edges a caller deleted by uuid, from fused_memory/services/write_journal.py's ``write_ops``."""
    with closing(sqlite3.connect(f'{journal_path.resolve().as_uri()}?mode=ro', uri=True)) as journal:
        rows = journal.execute(
            'SELECT operation, params FROM write_ops INDEXED BY idx_wo_operation '
            "WHERE operation IN ('delete_memory', 'remove_edges') AND success = 1"
        ).fetchall()
    deleted: set[str] = set()
    for operation, raw_params in rows:
        params = json.loads(raw_params)
        if operation == 'remove_edges':
            deleted.update(params['uuids'])
        elif params['store'] == 'graphiti':
            deleted.add(params['memory_id'])
    return frozenset(deleted)


class CensusAborted(RuntimeError):
    """The census cannot be complete, or cannot stand alone in its directory, so nothing may be written."""


class GraphReader(Protocol):
    async def read_paged(self, query: PagedQuery) -> PagedRead: ...

    async def aclose(self) -> None: ...


class GraphServer(Protocol):
    async def graph_names(self) -> list[str]: ...

    def reader(self, graph: str) -> GraphReader: ...


ServerOpener = Callable[[FalkorEndpoint], GraphServer]


class FalkorGraphServer:
    def __init__(self, endpoint: FalkorEndpoint) -> None:
        self._endpoint = endpoint

    async def graph_names(self) -> list[str]:
        async with aclosing(FalkorDB(host=self._endpoint.host, port=self._endpoint.port)) as client:
            return list(await client.list_graphs())

    def reader(self, graph: str) -> GraphReader:
        return ReadOnlyGraphReader(graph_name=graph, host=self._endpoint.host, port=self._endpoint.port)


def copy_endpoint(port: int) -> FalkorEndpoint:
    endpoint = FalkorEndpoint('127.0.0.1', port)
    if is_production_falkordb(endpoint):
        raise ProductionFalkorDBTarget(f'{endpoint.uri} is the production FalkorDB; load a copy on another port')
    return endpoint


async def read_whole(server: GraphServer, graph: str, query: PagedQuery) -> PagedRead:
    async with aclosing(server.reader(graph)) as reader:
        read = await reader.read_paged(query)
    if not read.complete:
        raise CensusAborted(f'incomplete read of {graph}: {read.reason}')
    return read


@dataclass(frozen=True)
class ServerEdges:
    """Every RELATES_TO edge on one server, by graph."""

    reads: Mapping[str, PagedRead]

    @classmethod
    async def read(cls, server: GraphServer) -> ServerEdges:
        return cls({graph: await read_whole(server, graph, EDGE_READ) for graph in await server.graph_names()})

    def stored_in(self, graph: str) -> frozenset[str]:
        return frozenset(uuid for uuid, _ in self.reads[graph].rows)

    def superseded_in(self, graph: str) -> frozenset[str]:
        return frozenset(superseded for _, superseded in self.reads[graph].rows if superseded)

    def stored_anywhere(self, *, except_in: str | None = None) -> frozenset[str]:
        return frozenset[str]().union(*(self.stored_in(graph) for graph in self.reads if graph != except_in))


@dataclass(frozen=True)
class GraphCensus:
    episodes_read: PagedRead
    missing: tuple[MissingEdge, ...]
    tally: GraphTally


async def take_census(
    server: GraphServer, edges: ServerEdges, graph: str, *,
    deleted_on_request: frozenset[str], held_by_older: frozenset[str] | None,
) -> GraphCensus:
    episodes_read = await read_whole(server, graph, EPISODE_READ)
    snapshot = GraphSnapshot(
        graph=graph,
        edge_uuids=edges.stored_in(graph),
        superseded_uuids=edges.superseded_in(graph),
        episodes=tuple(EpisodeListing.from_row(row) for row in episodes_read.rows),
    )
    missing = classify_missing_edges(
        snapshot, living_elsewhere=edges.stored_anywhere(except_in=graph), deleted_on_request=deleted_on_request,
    )
    return GraphCensus(episodes_read, missing, tally_graph(snapshot, missing, held_by_older=held_by_older))


TSV_COLUMNS = ('edge_uuid', 'fate', 'minting_episode', 'deleting_episode', 'carriers')


def render_tsv(edges: Sequence[MissingEdge]) -> str:
    text = io.StringIO()
    writer = csv.writer(text, dialect='excel-tab', lineterminator='\n')
    writer.writerow(TSV_COLUMNS)
    writer.writerows(
        (edge.uuid, edge.fate, edge.minting_episode, edge.deleting_episode or '', ' '.join(edge.carriers))
        for edge in edges
    )
    return text.getvalue()


def _counts(tally: GraphTally) -> dict[str, int | None]:
    return {name: value for name, value in asdict(tally).items() if name != 'graph'}


def _totals(tallies: Sequence[GraphTally]) -> dict[str, int | None]:
    columns = defaultdict(list)
    for tally in tallies:
        for name, value in _counts(tally).items():
            columns[name].append(value)
    return {name: None if None in values else sum(values) for name, values in columns.items()}


def _population(read: PagedRead) -> dict[str, Any]:
    return {'rows_seen': read.rows_seen, 'complete': read.complete}


def _edge_populations(edges: ServerEdges) -> dict[str, dict[str, Any]]:
    return {graph: {'edges': _population(read)} for graph, read in edges.reads.items()}


def build_summary(
    *, snapshot: FalkorEndpoint, older: FalkorEndpoint | None, write_journal: Path | None,
    edges: ServerEdges, older_edges: ServerEdges | None, censuses: Mapping[str, GraphCensus],
) -> dict[str, Any]:
    populations = _edge_populations(edges)
    for graph, census in censuses.items():
        populations[graph]['episodes'] = _population(census.episodes_read)
    return {
        'snapshot': snapshot.uri,
        'older': older.uri if older else None,
        'write_journal': str(write_journal) if write_journal else None,
        'graphs': {graph: _counts(census.tally) for graph, census in censuses.items()},
        'totals': _totals([census.tally for census in censuses.values()]),
        'read_population': populations,
        'older_read_population': _edge_populations(older_edges) if older_edges else None,
    }


def render_outputs(out_dir: Path, summary: Mapping[str, Any], censuses: Mapping[str, GraphCensus]) -> dict[Path, str]:
    outputs = {out_dir / 'summary.json': json.dumps(summary, indent=2) + '\n'}
    for graph, census in censuses.items():
        unexplained = [
            edge for edge in census.missing if edge.fate in (EdgeFate.LOST_TO_DEDUP, EdgeFate.UNATTRIBUTED)
        ]
        if unexplained:
            outputs[out_dir / f'{graph}.tsv'] = render_tsv(unexplained)
    return outputs


def refuse_leftover_tsvs(out_dir: Path, outputs: Mapping[Path, str]) -> None:
    if leftover := sorted(path.name for path in out_dir.glob('*.tsv') if path not in outputs):
        raise CensusAborted(f'{out_dir} holds {leftover}, which this run would not replace; use an empty --out-dir')


def _print_tally(tally: GraphTally) -> None:
    held = '' if tally.lost_held_by_older is None else f' ({tally.lost_held_by_older} held by the older copy)'
    print(
        f'{tally.graph}: {tally.stored_edges} stored edges; {tally.lost_to_dedup} lost to dedup{held} '
        f'from {tally.minting_episodes} minting episodes; {tally.unattributed} unattributed; '
        f'{tally.relocated} relocated; {tally.deleted_on_request} deleted on request'
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--port', type=int, required=True, help='Localhost port of the FalkorDB holding the copy.')
    parser.add_argument('--older-port', type=int, default=None,
                        help='Localhost port of an older copy, to count the lost edges it still holds.')
    parser.add_argument('--graph', action='append', default=None,
                        help='Graph to census; repeatable. Default: every graph on the server.')
    parser.add_argument('--write-journal', type=Path, default=None,
                        help='write_journal.db, to recognise edges a caller deleted. Opened read-only.')
    parser.add_argument('--out-dir', type=Path, required=True,
                        help='Directory for summary.json and one <graph>.tsv per graph with a loss.')
    return parser


async def _census_copies(
    args: argparse.Namespace, snapshot: FalkorEndpoint, older: FalkorEndpoint | None, open_server: ServerOpener,
) -> tuple[dict[str, Any], dict[str, GraphCensus]]:
    deleted_on_request = requested_deletions(args.write_journal) if args.write_journal else frozenset[str]()
    server = open_server(snapshot)
    edges = await ServerEdges.read(server)
    graphs = list(dict.fromkeys(args.graph or edges.reads))
    if unknown := [graph for graph in graphs if graph not in edges.reads]:
        raise CensusAborted(f'{snapshot.uri} holds no graph named {unknown}')
    older_edges = await ServerEdges.read(open_server(older)) if older else None
    held_by_older = older_edges.stored_anywhere() if older_edges else None
    censuses = {
        graph: await take_census(
            server, edges, graph, deleted_on_request=deleted_on_request, held_by_older=held_by_older,
        )
        for graph in graphs
    }
    summary = build_summary(
        snapshot=snapshot, older=older, write_journal=args.write_journal,
        edges=edges, older_edges=older_edges, censuses=censuses,
    )
    return summary, censuses


async def run(args: argparse.Namespace, open_server: ServerOpener) -> int:
    try:
        snapshot = copy_endpoint(args.port)
        older = None if args.older_port is None else copy_endpoint(args.older_port)
    except ProductionFalkorDBTarget as exc:
        logger.error('refused: %s', exc)
        return 2
    try:
        summary, censuses = await _census_copies(args, snapshot, older, open_server)
        outputs = render_outputs(args.out_dir, summary, censuses)
        refuse_leftover_tsvs(args.out_dir, outputs)
    except (*GRAPH_UNAVAILABLE, sqlite3.Error, CensusAborted) as exc:
        logger.error('nothing written: %s', exc)
        return 1
    try:
        write_files_atomically(outputs)
    except OSError as exc:
        logger.error('writing failed, so %s may hold only part of this census: %s', args.out_dir, exc)
        return 3
    for census in censuses.values():
        _print_tally(census.tally)
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr, format='%(levelname)s %(name)s: %(message)s')
    return asyncio.run(run(build_parser().parse_args(argv), FalkorGraphServer))


if __name__ == '__main__':
    sys.exit(main())
