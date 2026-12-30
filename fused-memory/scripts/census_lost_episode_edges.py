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

Exit codes: 0 ran; 1 a source was unavailable or a read was incomplete, and
nothing was written; 2 bad arguments, or a port that is production's.
"""

from __future__ import annotations

import json
import sqlite3
from collections import Counter, defaultdict
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any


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
