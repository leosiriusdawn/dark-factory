"""Cross-graph entity move + foreign-duplicate-merge primitives (CGL-ε, task 2271).

Delivers the cross-graph re-key/move primitive that does not exist anywhere
else in this codebase today: ``GraphitiBackend.merge_entities``
(backends/graphiti_client.py:1013) only merges nodes within a single graph,
and ``scripts/purge_knowlive_namespace.py``'s docstring states outright that
there is no clean re-key/cross-graph-move primitive to re-home orphaned data.

Validated approach (``plans/cross-graph-entity-leak-rca.md`` §6 Phase 1,
RCA-validated 2026-07-06 experiment): FalkorDB's decoded/textual float form
for a ``vecf32`` property truncates to 6 decimal places and is LOSSY. Reading
via the raw ``GRAPH.RO_QUERY ... --compact`` transport instead yields the
EXACT float32 decimal string as it exists on the wire. This module therefore
never calls ``float()`` on a vector component -- embeddings are carried as
opaque strings from read straight through to the recreated node/edge's
``vecf32([...])`` Cypher literal (see ``parse_compact_vector_reply`` /
``format_vecf32_literal``).

Scope (Phase-1 foundation only, per ``plans/cross-graph-entity-leak-prd.md``
contract seams S5+S6): primitives only -- no CLI/``run_*`` entrypoint, no
live-data run. Consumed by the migration (ζ) and consolidation (θ) scripts,
which are separate tasks. Byte-fidelity against a REAL FalkorDB is
deliberately NOT asserted by this module's test suite (mock-only, per
project convention) -- that is mandated in the η live throwaway-graph
rehearsal (PRD decision 5).

All Cypher and the raw-embedding transport live in this module (reached via
``graphiti.graph_access.graph(name)``, whose handles budget every call)
rather than as new ``GraphitiBackend`` methods, to avoid file-lock
contention with the γ/W6 normalization work landing in graphiti_client.py
concurrently (PRD G4). Every budget's ``op`` names the public function that
was running; a private helper takes it from its caller.

Every public mutator holds each project graph it touches, in-process and
host-wide, through ``GraphitiBackend.bounded_identity_locks`` as a MAINTENANCE
caller, bounded by ``identity_lock.maintenance_acquire_timeout_seconds``.
"""

from __future__ import annotations

import asyncio
import logging
import types
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from fused_memory.backends.graph_access import GraphHandle, paged_ro_query
from fused_memory.backends.graphiti_client import IdentityCaller, NodeNotFoundError
from fused_memory.backends.identity_lock import HANDOFF_GAP_S
from fused_memory.backends.relates_to_schema import (
    CROSS_GRAPH_REASSERTED_PROPERTIES,
    cross_graph_property_map,
)
from fused_memory.embedder.width import ContainerFamily, require_vector_width

logger = logging.getLogger(__name__)


# falkordb.query_result.ResultSetScalarTypes.VALUE_VECTORF32 -- the compact-
# reply scalar-type tag for a vecf32 column (see _read_compact_vector).
_VALUE_VECTORF32 = 12

# falkordb.query_result.ResultSetScalarTypes.VALUE_NULL -- the compact-reply
# scalar-type tag for a NULL/absent property (see _read_compact_vector).
_VALUE_NULL = 1


# ---------------------------------------------------------------------------
# Byte-exact vecf32 passthrough (pure functions -- never call float() here)
# ---------------------------------------------------------------------------

def parse_compact_vector_reply(reply: str) -> list[str]:
    """Parse a ``GRAPH.RO_QUERY ... --compact`` vector reply into exact tokens.

    *reply* is the bracketed, comma-separated vector text as read from the
    raw compact transport (e.g. ``'[0.5, -0.25]'``). Returns each element as
    its verbatim string token -- whitespace-stripped, but otherwise untouched.

    Never calls ``float()`` (or any other numeric coercion) on a token: the
    whole point of this function is to preserve the exact float32 decimal
    string as it existed on the wire, since the alternative (decoded/textual)
    read path is lossy (see module docstring).
    """
    text = reply.strip()
    if text.startswith('[') and text.endswith(']'):
        text = text[1:-1]
    text = text.strip()
    if not text:
        return []
    return [token.strip() for token in text.split(',')]


def format_vecf32_literal(tokens: list[str]) -> str:
    """Render exact float32 string tokens as a ``vecf32([...])`` Cypher literal.

    *tokens* are embedded verbatim (comma-space joined) -- never re-parsed or
    reformatted -- so that the exact decimal strings read via the raw
    ``--compact`` transport survive untouched into the Cypher literal used to
    recreate the node/edge's vector property on the target/home graph.
    """
    return f"vecf32([{', '.join(tokens)}])"


def _embedding_set_clause(
    assignment_target: str, reply: str | None, *, expected_width: int, graph: str,
) -> str:
    """Render an optional, comma-prefixed embedding SET fragment.

    This is the single seam that makes the embedding property optional at
    every recreate site (node ``name_embedding`` / edge ``fact_embedding``):
    when *reply* is ``None`` (a null/absent source embedding -- see
    ``_read_compact_vector``), returns ``''`` so the caller's CREATE omits
    the embedding property entirely, preserving every other property on the
    recreated node/edge. When *reply* is a real ``--compact`` vector reply,
    returns ``f', {assignment_target} = {vecf32([...])}'`` -- reusing the
    UNCHANGED byte-exact ``format_vecf32_literal(parse_compact_vector_reply(
    ...))`` passthrough, so the non-null path stays byte-identical to before
    this helper existed.

    A reply whose token count is not *expected_width* raises
    ``EmbedderWidthMismatch`` naming *graph*, so a copy cannot introduce a new
    width into the target graph. The tokens are counted, never ``float()``-ed.
    """
    tokens = _width_checked_tokens(reply, expected_width=expected_width, graph=graph)
    if tokens is None:
        return ''
    return f', {assignment_target} = {format_vecf32_literal(tokens)}'


def _width_checked_tokens(reply: str | None, *, expected_width: int, graph: str) -> list[str] | None:
    """*reply*'s exact tokens, or None for an absent embedding; EmbedderWidthMismatch unless *expected_width* long."""
    if reply is None:
        return None
    tokens = parse_compact_vector_reply(reply)
    require_vector_width(
        len(tokens), expected=expected_width, family=ContainerFamily.GRAPH, container=graph,
    )
    return tokens


def _quote_cypher_string(value: str) -> str:
    """Inline *value* as a single-quoted Cypher string literal, escaping ``\\``/``'``.

    Used only for uuids (program-generated, low-risk) in the hand-rolled
    Cypher issued through the raw ``--compact`` transport, which bypasses the
    normal ``graph.query(cypher, params)`` parameter-binding path (see
    ``_read_compact_vector``).
    """
    escaped = value.replace('\\', '\\\\').replace("'", "\\'")
    return f"'{escaped}'"


async def _read_compact_vector(
    graph: GraphHandle, *, cypher: str, op: str,
) -> str | None:
    """Injectable raw ``--compact`` transport seam for a single vecf32 column.

    Issues *cypher* (expected to ``RETURN`` exactly one vecf32-typed value)
    against *graph* through its raw compact transport, under *op* (bypassing
    ``falkordb.Graph.query()``/``.ro_query()``, whose ``QueryResult.parse()``
    -- specifically ``__parse_vectorf32``/``__parse_double`` -- calls
    ``float()`` on each component and so silently adopts FalkorDB's lossy
    textual double representation; this is the RCA-validated truncation this
    module exists to avoid). Returns the raw bracketed, comma-separated
    vector text (the same shape ``parse_compact_vector_reply`` consumes),
    extracted from the reply WITHOUT ever calling ``float()`` -- or ``None``
    when the source property is null/absent (see below).

    This default implementation reads the ``falkordb`` package's own
    (already-parsed-elsewhere) reply-shape convention
    (``falkordb.query_result.parse_scalar``: ``[scalar_type, value]`` cells,
    scalar_type 12 == VECTORF32). ``TestReadCompactVectorTransport`` (in the
    test suite) exercises this parsing directly against a recorded/
    representative raw reply structure -- every OTHER test in this module
    monkeypatches this function away. Byte-fidelity against a REAL FalkorDB
    remains validated separately, in the η live throwaway-graph rehearsal
    (see ``plans/cross-graph-entity-leak-prd.md`` decision 5).

    A null/absent embedding (e.g. an Entity/RELATES_TO row that was
    persisted without its embedding property -- confirmed live: ~10% of
    RELATES_TO edges) surfaces as a ``scalar_type`` of ``_VALUE_NULL`` (1).
    This is now recognized as valid real data, not corruption: this function
    returns ``None`` for exactly that tag, letting callers recreate the
    node/edge embedding-less instead of failing. Any OTHER non-VECTORF32
    ``scalar_type`` (a genuinely wrong-typed column -- e.g. VALUE_ARRAY) is
    still a hard, descriptively-messaged failure (naming the graph and
    *cypher*) that surfaces a corrupt/unexpected source row immediately,
    rather than silently proceeding without it (which would produce a
    differently-shaped, harder-to-diagnose gap later -- e.g. a moved node
    that can no longer be found by semantic search). A reply with zero rows
    (e.g. a transient race where the source row was deleted between an
    earlier existence check and this read, or an unexpected reply shape)
    raises the same kind of descriptive ``ValueError`` rather than a bare
    ``IndexError``.

    CAVEAT (reviewer follow-up, task 2451 amendment): the ``scalar_type ==
    _VALUE_NULL`` (1) tag match immediately below is exercised only by a
    hand-built mock reply (``TestReadCompactVectorTransport::
    test_null_absent_embedding_returns_none_sentinel``'s
    ``_compact_reply([_VALUE_NULL_TAG, None])``). The live incident that
    motivated this fix (edge f0fc1aba in reify, 2026-07-11) confirms that
    null/absent embeddings EXIST at ~10% prevalence in production -- it
    does not, by itself, confirm this exact compact-reply cell shape for a
    null property against a real FalkorDB. If the live shape ever differs
    (a different tag or a wrapped cell), this function falls through to the
    ValueError branch below instead -- safe (matches the pre-fix behaviour,
    no data corruption) but silently non-fixing for the ~10% scenario this
    task targets, with every unit test still green.

    TRACKED (not just this comment): filed as a fused-memory follow-up via
    submit_task; the curator confirmed it as a duplicate of, and folded it
    into, task 2273 (CGL-η Phase-1 live migration gate -- ``dark_factory``
    project, currently ``blocked`` pending a human/L2 session) rather than
    creating a new task, because task 2273's own RUNBOOK step 1 ("LIVE
    REHEARSAL... on the LIVE FalkorDB") already mandates exactly this kind
    of probe before the census apply. Whoever resolves task 2273's
    escalation MUST extend that rehearsal with one additional probe case --
    seed a ``_probe``-prefixed edge with a persisted-null ``fact_embedding``
    and assert this function returns ``None`` against that real row --
    before the null-tolerance path added here is trusted at full-census
    scale. Editing task 2273's runbook text or ``plans/cross-graph-entity-
    leak-prd.md`` itself is outside ``fused_memory/maintenance``'s locked
    scope for this amendment pass and is not done here.
    """
    reply = await graph.ro_query_compact(cypher, op=op)
    rows = reply[1]
    if not rows:
        raise ValueError(
            f'_read_compact_vector: expected exactly one row for '
            f'group_id={graph.name!r} (cypher={cypher!r}), got zero rows -- '
            'the source row may have been deleted between an existence '
            'check and this read, or the reply shape is unexpected.'
        )
    cell = rows[0][0]
    scalar_type, value = int(cell[0]), cell[1]
    if scalar_type == _VALUE_NULL:
        # Mock-verified only -- see this function's "CAVEAT" docstring
        # paragraph: tracked as part of task 2273's (CGL-η) live rehearsal,
        # which must confirm this tag against a real FalkorDB null property
        # before full-census trust.
        return None
    if scalar_type != _VALUE_VECTORF32:
        raise ValueError(
            f'_read_compact_vector: expected a VECTORF32 (12) cell for '
            f'group_id={graph.name!r}, got scalar_type={scalar_type} '
            f'(cypher={cypher!r}). A null/absent embedding on the source row '
            f'surfaces as scalar_type={_VALUE_NULL} (VALUE_NULL) and is '
            "returned as None instead -- see this function's docstring."
        )
    tokens = [v.decode() if isinstance(v, bytes) else str(v) for v in value]
    return '[' + ', '.join(tokens) + ']'


class ForeignDuplicateSuspectedError(Exception):
    """Raised when a uuid present in both graphs looks like a genuine duplicate.

    ``move_entity_across_graphs``'s target-presence probe (see its docstring's
    "Idempotency" section) treats any uuid already present in *both*
    source_graph and target_graph as a partially-completed move ("resume"):
    a prior run crashed strictly between the node CREATE and the source
    DETACH DELETE. But this problem domain is cross-graph duplication, so the
    uuid may instead legitimately name a genuine, DIVERGENT duplicate in
    target_graph -- exactly the scenario ``merge_foreign_duplicate`` (S6)
    exists to handle -- rather than a resumable remnant of the SAME node.

    The cheap divergence guard (name + created_at mismatch between the
    source and target copies) raises this error instead of silently treating
    a genuine duplicate as a resume, which would otherwise overwrite the
    target's relationship topology and delete the source copy with no
    signal. Callers hitting this should route the uuid through
    ``merge_foreign_duplicate`` instead of ``move_entity_across_graphs``.
    """


@dataclass
class _NodeCreateOutcome:
    """Internal result of ``_create_entity_in_target`` -- shared by
    ``create_moved_node`` and ``move_entity_across_graphs``.

    Attributes:
        already_moved: True ONLY for the fully-idempotent short-circuit case
            (absent from source, present in target) -- a caller processing
            edges/mentions/delete (``move_entity_across_graphs``) MUST do NO
            further work at all when this is True; the whole move already
            happened.
        created: True when this call issued a fresh node CREATE in target.
            False covers both ``already_moved`` and the matching-resume
            case (present in both graphs, name/created_at match -- CREATE
            is skipped because the node is already there, but a caller
            processing edges/mentions/delete still proceeds to do so).
        node_uuid: The node's own uuid, as read from source (or the probed
            uuid when ``already_moved`` short-circuited before any source
            row was read).
        new_group_id: ``rewrite_group_id`` if given, else the source node's
            own group_id -- None when ``already_moved`` (no further group_id
            use is possible; the caller returns immediately).
        source: The resolved source-graph handle (``graphiti.graph_access``),
            so callers continuing past the node-create step don't need to
            re-resolve it; its compact transport reads the embeddings.
        target: The resolved target-graph handle, likewise.
        edge_sources: What *read_edges_before_target_writes* returned, on
            every path that did not short-circuit as ``already_moved``;
            None when no reader was given or the move short-circuited.
    """

    already_moved: bool
    created: bool
    node_uuid: str | None
    new_group_id: str | None
    source: GraphHandle
    target: GraphHandle
    edge_sources: tuple[_EdgeCopySource, ...] | None = None


async def _create_entity_in_target(
    graphiti: Any,
    uuid: str,
    source_graph: str,
    target_graph: str,
    *,
    op: str,
    rewrite_group_id: str | None = None,
    read_edges_before_target_writes: Callable[[], Awaitable[tuple[_EdgeCopySource, ...]]] | None = None,
) -> _NodeCreateOutcome:
    """Node-core read+CREATE shared by ``create_moved_node`` (Phase A) and
    ``move_entity_across_graphs`` (S5, still a single-call primitive).

    Reads the node's scalar props from source (plain ``ro_query``) and runs
    the unconditional target-presence probe, then either: short-circuits as
    already-fully-moved (absent from source, present in target); raises
    ``NodeNotFoundError`` (absent from both); raises
    ``ForeignDuplicateSuspectedError`` (present in both, diverging
    name/created_at); skips the CREATE as a genuine resume (present in both,
    matching); or reads the exact ``name_embedding`` via the raw
    ``--compact`` transport and CREATEs the node in target. See
    ``move_entity_across_graphs``'s docstring "Idempotency" section for the
    full case analysis -- this helper implements exactly that analysis, up
    to (but not including) edges/mentions/delete, which remain the caller's
    responsibility.

    *read_edges_before_target_writes*, when given, reads the edges the
    caller will copy. It is awaited on BOTH paths that leave work for the
    caller -- the fresh CREATE and the genuine resume -- before any target
    write, so a refusal it raises leaves both graphs untouched. Its result is
    returned as ``edge_sources``; the caller copies exactly those edges before
    deleting the source, so a path that skipped the reader would lose them.
    """
    source = graphiti.graph_access.graph(source_graph)
    target = graphiti.graph_access.graph(target_graph)

    node_result = await source.ro_query(
        'MATCH (n:Entity {uuid: $uuid}) '
        'RETURN n.uuid, n.name, n.group_id, n.summary, n.created_at',
        {'uuid': uuid},
        op=op,
    )

    # --- unconditional target-presence probe ---
    # Always read target presence before any mutation, regardless of
    # whether the node is still present in source. This one probe backs
    # BOTH the fully-idempotent no-op (absent from source, present in
    # target) AND detecting a crash that happened strictly between the node
    # CREATE and the source DETACH DELETE (present in BOTH graphs).
    target_probe = await target.ro_query(
        'MATCH (n:Entity {uuid: $uuid}) RETURN n.uuid, n.name, n.created_at',
        {'uuid': uuid},
        op=op,
    )
    node_already_in_target = bool(target_probe.result_set)

    if not node_result.result_set:
        if node_already_in_target:
            logger.info(
                '_create_entity_in_target: already moved, no-op uuid=%s '
                'source=%s target=%s',
                uuid, source_graph, target_graph,
            )
            return _NodeCreateOutcome(
                already_moved=True,
                created=False,
                node_uuid=uuid,
                new_group_id=None,
                source=source,
                target=target,
            )
        raise NodeNotFoundError(f'Entity node not found in source_graph {source_graph!r}: {uuid}')
    node_uuid, name, group_id, summary, created_at = node_result.result_set[0]

    new_group_id = group_id if rewrite_group_id is None else rewrite_group_id

    if node_already_in_target:
        # Present in BOTH graphs: distinguish a genuine resume (this SAME
        # node, recreated by a prior run that crashed strictly between the
        # node CREATE and the source DETACH DELETE) from a genuine foreign
        # duplicate (a DIFFERENT, divergent Entity that happens to share
        # this uuid in target_graph -- merge_foreign_duplicate's territory,
        # not this function's). This is a cheap heuristic (name +
        # created_at), not a full deep-equality check.
        _target_uuid, target_name, target_created_at = target_probe.result_set[0]
        if target_name != name or target_created_at != created_at:
            raise ForeignDuplicateSuspectedError(
                f'_create_entity_in_target: uuid={uuid} exists in target_graph '
                f'{target_graph!r} with a diverging name/created_at from the '
                f'source_graph {source_graph!r} copy (target name={target_name!r} '
                f'created_at={target_created_at!r}; source name={name!r} '
                f'created_at={created_at!r}) -- this looks like a genuine '
                'cross-graph duplicate, not a partially-completed move. Route '
                'it through merge_foreign_duplicate instead.'
            )
        edge_sources = await _read_edges_if_asked(read_edges_before_target_writes)
        # Resuming after a crash strictly between the node CREATE and the
        # source DETACH DELETE: skip re-CREATE-ing the node (it's already
        # there) and let the caller fall straight through to (re-)attempting
        # edges/mentions + delete.
        logger.warning(
            '_create_entity_in_target: resuming partially-completed move '
            '(node already present in target, skipping node CREATE) uuid=%s '
            'source=%s target=%s',
            uuid, source_graph, target_graph,
        )
        return _NodeCreateOutcome(
            already_moved=False,
            created=False,
            node_uuid=node_uuid,
            new_group_id=new_group_id,
            source=source,
            target=target,
            edge_sources=edge_sources,
        )

    embedding_cypher = (
        f'MATCH (n:Entity {{uuid: {_quote_cypher_string(uuid)}}}) RETURN n.name_embedding'
    )
    embedding_reply = await _read_compact_vector(
        source, cypher=embedding_cypher, op=op,
    )
    embedding_clause = _embedding_set_clause(
        'n.name_embedding', embedding_reply,
        expected_width=graphiti.config.embedder.dimensions, graph=target_graph,
    )
    edge_sources = await _read_edges_if_asked(read_edges_before_target_writes)

    await target.query(
        'CREATE (n:Entity {uuid: $uuid}) '
        'SET n.name = $name, '
        '    n.group_id = $group_id, '
        '    n.summary = $summary, '
        '    n.created_at = $created_at'
        f'{embedding_clause}',
        {
            'uuid': node_uuid,
            'name': name,
            'group_id': new_group_id,
            'summary': summary,
            'created_at': created_at,
        },
        op=op,
    )
    return _NodeCreateOutcome(
        already_moved=False,
        created=True,
        node_uuid=node_uuid,
        new_group_id=new_group_id,
        source=source,
        target=target,
        edge_sources=edge_sources,
    )


async def _read_edges_if_asked(
    reader: Callable[[], Awaitable[tuple[_EdgeCopySource, ...]]] | None,
) -> tuple[_EdgeCopySource, ...] | None:
    return None if reader is None else await reader()


@dataclass
class CreateResult:
    """Result of a ``create_moved_node`` call (Phase A: node-only create).

    Attributes:
        uuid: UUID of the created (or already-present) Entity node.
        source_graph: Graph the node is being moved from -- read-only in
            this phase; ``create_moved_node`` never mutates source_graph.
        target_graph: Graph the node was (or already is) created in.
        already_created: True when the node was already present in
            target_graph, so no CREATE was (re-)issued -- covers BOTH the
            fully-idempotent no-op (absent from source, present in target)
            and the matching-resume case (present in both, name/created_at
            match). False when this call issued a fresh node CREATE.
    """

    uuid: str
    source_graph: str
    target_graph: str
    already_created: bool = False


async def create_moved_node(
    graphiti: Any,
    uuid: str,
    source_graph: str,
    target_graph: str,
    *,
    rewrite_group_id: str | None = None,
) -> CreateResult:
    """Phase A of the three-phase barrier-ordered apply (CGL-η follow-up,
    task 2415): CREATE *uuid*'s Entity node in *target_graph* -- and ONLY
    the node.

    Issues NO RELATES_TO/MENTIONS recreate and NO source DETACH DELETE --
    those are ``recreate_subgraph_relationships`` (Phase B) and
    ``delete_source_node`` (Phase C) respectively. Running Phase A for
    every MOVE node in a batch BEFORE any Phase B/C call is what guarantees
    both endpoints of a co-moving RELATES_TO edge are present in their
    targets before that edge is recreated -- the barrier ordering that
    closes the edge-loss bug in the old single-call recreate-then-delete
    loop (see ``move_entity_across_graphs``'s "Residual hazard" note and
    this module's ``run()`` caller in ``scripts/migrate_cross_graph_leak.py``).

    Delegates the full read+probe+guard+create case analysis to
    ``_create_entity_in_target`` (shared with ``move_entity_across_graphs``,
    whose external behavior/Cypher/call-sequence is unchanged by this
    delegation) and reports the outcome as a ``CreateResult``.

    Args:
        graphiti: An initialized GraphitiBackend (or compatible object
            exposing ``graph_access``).
        uuid: UUID of the Entity node to create in target_graph.
        source_graph: Graph the node currently lives in (read-only).
        target_graph: Graph to CREATE the node into.
        rewrite_group_id: When given, substituted for the node's
            ``group_id`` property on recreate; when None, the source node's
            own group_id is carried through unchanged.

    Returns:
        CreateResult describing the create (or no-op).

    Raises:
        NodeNotFoundError: if no Entity node with *uuid* exists in
            *source_graph* (and it is also absent from *target_graph*).
        ForeignDuplicateSuspectedError: if *uuid* is present in BOTH graphs
            but target's name/created_at diverge from source's -- callers
            hitting this should route *uuid* through ``merge_foreign_duplicate``
            instead.
    """
    async with graphiti.bounded_identity_locks(
        (source_graph, target_graph), caller=IdentityCaller.MAINTENANCE,
    ):
        outcome = await _create_entity_in_target(
            graphiti, uuid, source_graph, target_graph,
            op='create_moved_node', rewrite_group_id=rewrite_group_id,
        )
        return CreateResult(
            uuid=uuid,
            source_graph=source_graph,
            target_graph=target_graph,
            already_created=not outcome.created,
        )


# ---------------------------------------------------------------------------
# RELATES_TO edge carry (shared by S5, Phase B and S6)
# ---------------------------------------------------------------------------

# A recreate carries every stored property of the source edge, read as
# properties(e). What it cannot carry in a parameter map is declared in
# fused_memory/backends/relates_to_schema.py::CROSS_GRAPH_REASSERTED_PROPERTIES
# and re-asserted by cross_graph_embedding_reassert.


def _sole_cross_graph_reasserted_property() -> str:
    if len(CROSS_GRAPH_REASSERTED_PROPERTIES) != 1:
        raise RuntimeError(
            'cross_graph_embedding_reassert re-asserts exactly one vector property, but a '
            f'cross-graph copy strips {CROSS_GRAPH_REASSERTED_PROPERTIES!r}'
        )
    [reasserted] = CROSS_GRAPH_REASSERTED_PROPERTIES
    return reasserted


_REASSERTED_EDGE_EMBEDDING = _sole_cross_graph_reasserted_property()


def cross_graph_embedding_reassert(
    compact_reply: str | None, *, expected_width: int, graph: str,
) -> str:
    """The comma-prefixed SET fragment re-asserting a copied edge's ``fact_embedding`` as ``r``.

    Renders the byte-exact ``--compact`` tokens of *compact_reply* (never
    ``float()``, never ``vecf32($props.fact_embedding)``), or ``''`` when the
    source edge stores no embedding. Node ``name_embedding`` uses the same
    transport, ``_embedding_set_clause``. Why the embedding is not carried in
    the property map: ``relates_to_schema.py::CROSS_GRAPH_REASSERTED_PROPERTIES``.
    """
    return _embedding_set_clause(
        f'r.{_REASSERTED_EDGE_EMBEDDING}', compact_reply, expected_width=expected_width, graph=graph,
    )


@dataclass(frozen=True)
class _SourceEdge:
    """A RELATES_TO edge as read from its source graph: its carried properties
    plus its TRUE direction (``startNode``/``endNode``)."""

    properties: Mapping[str, Any]
    src_uuid: str
    dst_uuid: str

    @property
    def uuid(self) -> str:
        return self.properties['uuid']

    @property
    def group_id(self) -> str | None:
        return self.properties.get('group_id')

    @classmethod
    def from_row(cls, row: Sequence[Any]) -> _SourceEdge:
        """Parse a ``properties(e), s.uuid, t.uuid`` row, dropping what a copy re-asserts."""
        if len(row) != 3 or not isinstance(row[0], Mapping) or 'uuid' not in row[0]:
            raise ValueError(
                'RELATES_TO edge read must return [properties(e) carrying a uuid, '
                f's.uuid, t.uuid], got: {list(row)!r}'
            )
        properties, src_uuid, dst_uuid = row
        return cls(
            properties=types.MappingProxyType(cross_graph_property_map(properties)),
            src_uuid=src_uuid,
            dst_uuid=dst_uuid,
        )


@dataclass(frozen=True)
class _SourceMention:
    """A MENTIONS link as read from its source graph: every stored property, plus
    its episode's uuid, which a damaged graph can leave null."""

    properties: Mapping[str, Any]
    episode_uuid: str | None

    @property
    def uuid(self) -> str | None:
        return self.properties.get('uuid')

    @classmethod
    def from_row(cls, row: Sequence[Any]) -> _SourceMention:
        """Parse a ``properties(m), ep.uuid`` row."""
        if len(row) != 2 or not isinstance(row[0], Mapping):
            raise ValueError(
                f'MENTIONS link read must return [properties(m), ep.uuid], got: {list(row)!r}'
            )
        properties, episode_uuid = row
        return cls(properties=types.MappingProxyType(dict(properties)), episode_uuid=episode_uuid)


async def _read_incident_edges(
    graph: GraphHandle, entity_uuid: str, *, op: str,
) -> list[_SourceEdge]:
    """Every RELATES_TO edge incident to Entity *entity_uuid* in *graph*, either direction."""
    # Undirected match + WITH DISTINCT e mirrors GraphitiBackend.get_valid_edges_for_node's
    # established self-loop dedup idiom; startNode()/endNode() recover the edge's TRUE
    # direction regardless of which side matched $uuid, so it can be preserved on recreate.
    result = await graph.ro_query(
        'MATCH (n:Entity {uuid: $uuid})-[e:RELATES_TO]-(m:Entity) '
        'WITH DISTINCT e, startNode(e) AS s, endNode(e) AS t '
        'RETURN properties(e), s.uuid, t.uuid',
        {'uuid': entity_uuid},
        op=op,
    )
    return [_SourceEdge.from_row(row) for row in result.result_set or []]


async def _read_edge_fact_embedding(graph: GraphHandle, edge_uuid: str, *, op: str) -> str | None:
    """The ``--compact`` reply carrying edge *edge_uuid*'s ``fact_embedding``, or None when it stores none."""
    return await _read_compact_vector(
        graph,
        cypher=(
            f'MATCH ()-[e:RELATES_TO {{uuid: {_quote_cypher_string(edge_uuid)}}}]-() '
            f'RETURN e.{_REASSERTED_EDGE_EMBEDDING}'
        ),
        op=op,
    )


@dataclass(frozen=True)
class _EdgeCopySource:
    """An incident edge and its ``--compact`` fact_embedding reply, already width-checked for its target."""

    edge: _SourceEdge
    embedding_reply: str | None


async def _read_width_checked_edges(
    graph: GraphHandle, entity_uuid: str, *, op: str, expected_width: int, target_graph: str,
) -> list[_EdgeCopySource]:
    """Every RELATES_TO edge incident to *entity_uuid*, with its fact_embedding reply.

    Raises EmbedderWidthMismatch naming *target_graph* if any reply is not
    *expected_width* long, before the caller writes any of them.
    """
    sources = []
    for edge in await _read_incident_edges(graph, entity_uuid, op=op):
        reply = await _read_edge_fact_embedding(graph, edge.uuid, op=op)
        _width_checked_tokens(reply, expected_width=expected_width, graph=target_graph)
        sources.append(_EdgeCopySource(edge, reply))
    return sources


async def _create_edge_copy(
    graph: GraphHandle,
    edge: _SourceEdge,
    *,
    group_id: str | None,
    embedding_reply: str | None,
    op: str,
    expected_width: int,
) -> Any:
    """CREATE a copy of *edge* in *graph*, carrying every stored property verbatim
    except ``group_id``, re-assert its embedding from *embedding_reply*, and
    return the query result.

    Both endpoints are MATCHed, never CREATEd: if either is absent from
    *graph* the MATCH yields no rows, nothing is created, and the result's
    ``relationships_created`` stat reads 0.
    """
    reassert = cross_graph_embedding_reassert(
        embedding_reply, expected_width=expected_width, graph=graph.name,
    )
    return await graph.query(
        'MATCH (a:Entity {uuid: $src_uuid}), (b:Entity {uuid: $dst_uuid}) '
        'CREATE (a)-[r:RELATES_TO]->(b) '
        f'SET r += $props{reassert}',
        {
            'props': {**edge.properties, 'group_id': group_id},
            'src_uuid': edge.src_uuid,
            'dst_uuid': edge.dst_uuid,
        },
        op=op,
    )


@dataclass
class MoveResult:
    """Result of a ``move_entity_across_graphs`` call.

    Attributes:
        uuid: UUID of the moved (or already-moved) Entity node.
        source_graph: Graph the node was moved from.
        target_graph: Graph the node was moved to.
        already_moved: True when the idempotency probe short-circuited the
            call as a no-op (uuid already present in target, absent from
            source). Defaults to False.
        edges_moved: Count of RELATES_TO edges actually reattached to the
            moved node -- verified via the target CREATE's own
            ``relationships_created`` stat, NOT merely attempted. An edge
            whose CREATE silently matched no endpoint in target_graph is
            excluded from this count (see edges_skipped).
        edges_skipped: Count of RELATES_TO edges whose target CREATE
            matched no endpoint (the edge's other endpoint not yet present
            in target_graph) and was therefore silently skipped by
            FalkorDB. Exposed so callers can detect the drop from the
            returned MoveResult alone, without independently re-querying
            either graph.
        mentions_moved: Count of Episodic MENTIONS links actually
            reattached (same relationships_created verification as
            edges_moved).
        mentions_skipped: Count of MENTIONS links silently skipped (same
            cause as edges_skipped -- the episode node not yet present in
            target_graph).
    """

    uuid: str
    source_graph: str
    target_graph: str
    already_moved: bool = False
    edges_moved: int = 0
    edges_skipped: int = 0
    mentions_moved: int = 0
    mentions_skipped: int = 0


async def move_entity_across_graphs(
    graphiti: Any,
    uuid: str,
    source_graph: str,
    target_graph: str,
    *,
    rewrite_group_id: str | None = None,
) -> MoveResult:
    """Move the Entity node *uuid* from *source_graph* to *target_graph*.

    Node-core (step-5/6): reads the node's scalar props from source via the
    normal (non-lossy) ``ro_query`` path, reads its exact ``name_embedding``
    via the raw ``--compact`` transport, and ``CREATE``s the node in target
    with a byte-exact ``vecf32([...])`` literal.

    Edges (step-7/8, amended): every RELATES_TO edge incident to the node
    (either direction) is recreated on the corresponding target-graph node
    with a byte-exact ``fact_embedding``, provided the OTHER endpoint
    already exists in target_graph. FalkorDB silently matches nothing (and
    creates nothing) when that endpoint is absent -- this is detected via
    the CREATE's own ``relationships_created`` stat, so it is counted in
    ``MoveResult.edges_skipped`` rather than being miscounted as moved.
    Every incident edge's ``fact_embedding`` is read and width-checked
    before the first target write, so an ``EmbedderWidthMismatch`` leaves
    target_graph untouched rather than half-moved.

    Mentions (step-9/10, amended): every Episodic MENTIONS link onto the
    node is recreated in target_graph, provided the episode node already
    exists there (same silent-skip detection as edges, via
    ``relationships_created``; MENTIONS carries no embedding). Skips are
    counted in ``MoveResult.mentions_skipped``.

    Delete (step-11/12): once every target CREATE above has been awaited,
    the source node is ``DETACH DELETE``d -- always the LAST mutation, so a
    crash mid-move still leaves a recoverable duplicate rather than losing
    the only copy.

    Idempotency (step-13/14, amended): a single, unconditional probe reads
    whether the node is present in target_graph, run BEFORE any mutation
    regardless of whether the node is still present in source_graph.
    Combined with the source read above, this yields three cases:

    - Absent from source, present in target: the move already completed
      (e.g. a prior run finished, or crashed strictly after the source
      DETACH DELETE below). No-op: MoveResult is returned with
      ``already_moved=True`` and neither graph is touched again.
    - Absent from source, absent from target: genuinely not found --
      raises NodeNotFoundError.
    - Present in BOTH source and target: EITHER a prior run crashed
      strictly BETWEEN the node CREATE and the source DETACH DELETE
      (genuine resume), OR target_graph happens to hold a genuine,
      divergent duplicate of this uuid (this problem domain is cross-graph
      duplication, so that is not a remote possibility -- see
      ``merge_foreign_duplicate``). A cheap divergence guard (amended)
      distinguishes the two: target's ``name``/``created_at`` are compared
      against source's. On a match (genuine resume), the node CREATE is
      skipped (target already has it -- re-issuing CREATE here would
      duplicate it, since multi-tenant FalkorDB builds no uniqueness
      constraint on Entity.uuid), and the call proceeds straight to
      (re-)attempting the edge/mention reattachment and the source delete,
      so a retry converges on a single target copy instead of a duplicate.
      On a mismatch, ``ForeignDuplicateSuspectedError`` is raised instead --
      before any edge/mention read or mutation on either graph -- rather
      than silently overwriting the target's divergent topology and
      deleting the source copy.

    Residual hazard (NOT closed by the above): a resumed move does not
    itself deduplicate RELATES_TO/MENTIONS rows that were already recreated
    in target during the crashed attempt -- only the Entity node recreate
    is guarded this way; edges/mentions have no MERGE-keyed or presence-
    checked-against-target write of their own uuid. A retry after a crash
    that got partway through the edges/mentions loops may therefore
    recreate (and thus duplicate) rows it already created before crashing.
    Fully closing this would need per-edge/mention idempotent writes, which
    is out of scope here; callers needing exact-once edge/mention semantics
    across crash-recovery should independently verify post-move counts
    (distinct from the silent-endpoint-missing skips that edges_skipped/
    mentions_skipped already surface directly on the returned MoveResult).

    Group-id rewrite (step-15/16): ``new_group_id`` (rewrite_group_id if
    given, else the source node's own group_id) is applied uniformly to the
    recreated node's ``group_id`` property AND to every recreated edge's/
    mention's ``group_id`` property -- so a caller rewriting the node's home
    graph gets a consistent group_id across the whole moved subgraph, not
    just the node itself. When ``rewrite_group_id`` is None (the Phase-1
    default), this is a no-op: every group_id is carried through unchanged.

    Args:
        graphiti: An initialized GraphitiBackend (or compatible object
            exposing ``graph_access``).
        uuid: UUID of the Entity node to move.
        source_graph: Graph the node currently lives in.
        target_graph: Graph to move the node into.
        rewrite_group_id: When given, substituted for the node's ``group_id``
            property on recreate; when None (Phase-1 default), the source
            node's own group_id is carried through unchanged.

    Returns:
        MoveResult describing the move.

    Raises:
        NodeNotFoundError: if no Entity node with *uuid* exists in
            *source_graph* (and it is also absent from *target_graph* --
            otherwise the idempotency no-op above applies instead).
        ForeignDuplicateSuspectedError: if *uuid* is present in BOTH graphs
            but target's name/created_at diverge from source's -- see the
            "Idempotency" section above. Callers hitting this should route
            *uuid* through ``merge_foreign_duplicate`` instead.
    """
    expected_width = graphiti.config.embedder.dimensions

    async def read_width_checked_edges() -> tuple[_EdgeCopySource, ...]:
        return tuple(await _read_width_checked_edges(
            graphiti.graph_access.graph(source_graph), uuid,
            op='move_entity_across_graphs', expected_width=expected_width, target_graph=target_graph,
        ))

    async with graphiti.bounded_identity_locks(
        (source_graph, target_graph), caller=IdentityCaller.MAINTENANCE,
    ):
        outcome = await _create_entity_in_target(
            graphiti, uuid, source_graph, target_graph,
            op='move_entity_across_graphs', rewrite_group_id=rewrite_group_id,
            read_edges_before_target_writes=read_width_checked_edges,
        )
        if outcome.already_moved:
            return MoveResult(
                uuid=uuid,
                source_graph=source_graph,
                target_graph=target_graph,
                already_moved=True,
            )
        edge_sources = outcome.edge_sources
        if edge_sources is None:
            raise RuntimeError(
                f'move_entity_across_graphs: uuid={uuid} {source_graph!r} -> '
                f'{target_graph!r}: the node step returned without reading the '
                'incident edges; refusing to delete the source, which would '
                'destroy them'
            )

        source = outcome.source
        target = outcome.target
        node_uuid = outcome.node_uuid
        new_group_id = outcome.new_group_id

        # --- RELATES_TO edges (step-7/8) ---
        edges_moved = 0
        edges_skipped = 0
        for edge_source in edge_sources:
            edge = edge_source.edge
            # The other endpoint must already exist in target_graph for the
            # edge to be recreated -- otherwise it is silently skipped (left for
            # the caller to move the other endpoint too, or accept the drop; see
            # the docstring's "Residual hazard" note). relationships_created
            # (FalkorDB's own CREATE stat) distinguishes the two outcomes --
            # edges_moved only counts a genuine create, never a silent no-op MATCH.
            edge_create_result = await _create_edge_copy(
                target, edge, group_id=new_group_id,
                embedding_reply=edge_source.embedding_reply,
                op='move_entity_across_graphs',
                expected_width=expected_width,
            )
            if edge_create_result.relationships_created:
                edges_moved += 1
            else:
                edges_skipped += 1
                logger.warning(
                    'move_entity_across_graphs: RELATES_TO edge uuid=%s silently '
                    'skipped -- other endpoint uuid=%s not present in '
                    'target_graph=%s (uuid=%s source=%s)',
                    edge.uuid, edge.dst_uuid, target_graph, uuid, source_graph,
                )

        # --- Episodic MENTIONS links (step-9/10) ---
        # MENTIONS carries no embedding (graphiti_core's own save query, see
        # models/edges/edge_db_queries.py EPISODIC_EDGE_SAVE, only ever sets
        # uuid/group_id/created_at) -- no raw-transport read needed here.
        mentions_result = await source.ro_query(
            'MATCH (ep:Episodic)-[e:MENTIONS]->(n:Entity {uuid: $uuid}) '
            'RETURN e.uuid, e.group_id, e.created_at, ep.uuid',
            {'uuid': uuid},
            op='move_entity_across_graphs',
        )
        mentions_moved = 0
        mentions_skipped = 0
        for row in mentions_result.result_set or []:
            mention_uuid, _mention_group_id, mention_created_at, episode_uuid = row
            # As with RELATES_TO's other endpoint: the Episodic node is not moved
            # by this primitive and must already exist in target_graph, or this
            # MATCH yields no rows and the mention is silently skipped --
            # relationships_created distinguishes the two outcomes, same as the
            # RELATES_TO loop above.
            mention_create_result = await target.query(
                'MATCH (ep:Episodic {uuid: $episode_uuid}), (n:Entity {uuid: $entity_uuid}) '
                'CREATE (ep)-[e:MENTIONS]->(n) '
                'SET e.uuid = $edge_uuid, '
                '    e.group_id = $group_id, '
                '    e.created_at = $created_at',
                {
                    'episode_uuid': episode_uuid,
                    'entity_uuid': node_uuid,
                    'edge_uuid': mention_uuid,
                    'group_id': new_group_id,
                    'created_at': mention_created_at,
                },
                op='move_entity_across_graphs',
            )
            if mention_create_result.relationships_created:
                mentions_moved += 1
            else:
                mentions_skipped += 1
                logger.warning(
                    'move_entity_across_graphs: MENTIONS link uuid=%s silently '
                    'skipped -- episode uuid=%s not present in target_graph=%s '
                    '(uuid=%s source=%s)',
                    mention_uuid, episode_uuid, target_graph, uuid, source_graph,
                )

        # --- source DETACH DELETE (step-11/12) ---
        # Always the LAST mutation: every target CREATE (node, edges, mentions)
        # above has already been awaited, so a crash here still leaves a
        # recoverable duplicate in target_graph rather than losing the only
        # copy. Never touches target_graph.
        await source.query(
            'MATCH (n:Entity {uuid: $uuid}) DETACH DELETE n',
            {'uuid': uuid},
            op='move_entity_across_graphs',
        )

        logger.info(
            'move_entity_across_graphs: node moved uuid=%s source=%s target=%s '
            'edges_moved=%d edges_skipped=%d mentions_moved=%d mentions_skipped=%d',
            uuid, source_graph, target_graph, edges_moved, edges_skipped,
            mentions_moved, mentions_skipped,
        )
        return MoveResult(
            uuid=uuid,
            source_graph=source_graph,
            target_graph=target_graph,
            edges_moved=edges_moved,
            edges_skipped=edges_skipped,
            mentions_moved=mentions_moved,
            mentions_skipped=mentions_skipped,
        )


@dataclass
class SubgraphEdgeResult:
    """Result of a ``recreate_subgraph_relationships`` call (Phase B: batch
    edge/mention recreate of the three-phase barrier-ordered apply).

    Attributes:
        edges_recreated: Count of RELATES_TO edges actually recreated across
            the WHOLE batch -- verified via the target CREATE's own
            ``relationships_created`` stat, same convention as
            ``MoveResult.edges_moved``. Each distinct edge (keyed by edge
            uuid) is counted at most once, however many specs it is incident
            to (see the module's co-moving-pair fix).
        edges_skipped: Count of RELATES_TO edges whose target CREATE
            matched no endpoint (the edge's other endpoint not present in
            the resolved target graph) and was therefore silently skipped by
            FalkorDB -- same meaning as ``MoveResult.edges_skipped``. Does
            NOT include an edge that was skipped because it was already
            present in target (a genuine idempotent no-op, not a loss).
        mentions_recreated: Count of Episodic MENTIONS links actually
            recreated (same ``relationships_created`` verification): a MOVE
            spec's links in its target, and a MERGE spec's links carried onto
            the home copy because their episode is already in home.
        mentions_skipped: Count of MENTIONS links whose CREATE matched
            nothing and was silently skipped, because the episode node was
            not present in the resolved target graph when it ran.
        dropped_cross_target: Records for edges whose two endpoints resolve
            to two DIFFERENT target graphs (FalkorDB RELATES_TO edges are
            single-graph, so such an edge cannot be recreated in EITHER
            graph) -- each a dict carrying the edge uuid, both endpoint
            uuids, both resolved targets, and a human-readable reason.
            Reported for human review, never silently lost. Populated by
            the cross-target detection extension (task 2415 step-8) --
            always empty for a batch with no such edges.
        blocked: Records for individual edges/mentions whose embedding read
            or CREATE raised (e.g. a transient FalkorDB error) -- each a
            dict with ``kind`` (``'edge'`` or ``'mention'``), the item's own
            ``uuid``, a human-readable ``reason`` (``str(exc)``), and
            ``node_uuids`` (the incident node uuid(s): both endpoints for a
            RELATES_TO edge, the entity uuid for a MENTIONS link). A
            ``'mention'``-kind item ADDITIONALLY carries ``episode_uuid`` --
            the source-resident Episodic node whose MENTIONS link was not
            recreated -- so a caller MUST withhold THAT episode's Phase-C
            deletion too, not just the mentioned entity's (a ``'edge'``-kind
            item never carries this key -- only a MENTIONS link involves an
            episode). Per-item isolation (CGL-η follow-up, task 2451) means a
            single bad edge/mention costs only itself -- the batch continues
            and this item is surfaced here for human review, same "never
            silently lost" convention as ``dropped_cross_target``, rather
            than aborting the whole batch the way it used to (see this
            function's docstring). A caller MUST withhold Phase C
            source-deletion for every uuid named here, or the un-recreated
            edge/mention -- which still exists only in source -- would be
            destroyed (see ``scripts/migrate_cross_graph_leak.py``'s
            ``run()``). Always empty for a batch with no such failures.
        embedding_omitted: Count of RELATES_TO edges counted in
            ``edges_recreated`` (a subset of it, never mentions -- MENTIONS
            links carry no embedding property) whose source
            ``fact_embedding`` read null/absent, so the recreated edge
            landed WITHOUT that property (see ``_embedding_set_clause`` /
            ``_read_compact_vector``'s null-tolerance, CGL-η follow-up
            reviewer amendment, task 2451). An embedding-less RELATES_TO
            edge is invisible to vector/semantic search, so this is a
            quality signal surfaced for operator visibility -- purely
            informational, it does NOT gate ``blocked``/exit_code the way
            ``dropped_cross_target``/``blocked`` do, since a null embedding
            is valid data, not a failure. Always 0 for a batch where every
            recreated edge carried a real embedding.
        merge_mentions_dropped: CENSUS (task 4183) of the incoming Episodic
            ``MENTIONS`` LINKS onto a MERGE spec's wrong copy that the fold
            cannot carry, because their mentioning episode is not in the
            home graph (or its uuid is null), and that are therefore AT RISK
            from the caller's Phase C: deleting that wrong copy with
            ``DETACH DELETE`` destroys them. A link whose episode IS in home
            is carried onto the home copy instead (``mentions_recreated``),
            or is already there. AT RISK, not confirmed destroyed -- this is
            a Phase-B census, taken before Phase C runs and blind to whether
            it runs at all, so a link counted here SURVIVES whenever the
            caller withholds that node's deletion (e.g.
            ``migrate_cross_graph_leak.run()`` withholds every source
            deletion on a Phase-B error, and any node named in ``blocked``).
            Read the number as an upper bound on the loss if Phase C
            proceeds for every censused node. Counted here so the loss is
            reviewable rather than silent. Counts LINKS, not episodes -- see
            ``merge_mentions_dropped_uuids``. Always 0 for a batch with no
            MERGE specs, and for a MERGE spec whose wrong copy carries no
            MENTIONS from outside home.
        relationships_seen: Per spec uuid, the uuids of every relationship
            (any type, either direction) incident to that spec's source copy
            when Phase B read it, under Phase B's hold. Read it through
            ``seen_relationships``, and hand it to ``delete_source_node``.
        merge_mentions_dropped_uuids: The DISTINCT mentioning-Episodic uuids
            behind ``merge_mentions_dropped``, in first-seen order, deduped
            across the WHOLE batch (same cross-spec dedup convention as
            ``edges_by_uuid``). Because one episode can mention two
            merged-away entities, ``merge_mentions_dropped >=
            len(merge_mentions_dropped_uuids)`` -- the count counts links
            destroyed, this list holds distinct episodes; that is
            deliberate, not an off-by-one. Order is first-seen (never a
            ``set``) so two runs over identical data produce diffable
            reports. The entity<->episode association this flat list cannot
            carry is preserved by a per-spec ``logger.warning``. Like
            ``embedding_omitted`` and UNLIKE
            ``dropped_cross_target``/``blocked``, both census fields are
            purely informational: they do NOT gate a caller's exit_code and
            do NOT require withholding Phase C (task 4183, operator ruling
            2026-08-12: visibility only -- an operator who wants to withhold
            on a non-zero count acts on the report). Always empty for a
            batch with no such links.
    """

    edges_recreated: int = 0
    edges_skipped: int = 0
    mentions_recreated: int = 0
    mentions_skipped: int = 0
    dropped_cross_target: list = field(default_factory=list)
    blocked: list = field(default_factory=list)
    embedding_omitted: int = 0
    merge_mentions_dropped: int = 0
    merge_mentions_dropped_uuids: list = field(default_factory=list)
    relationships_seen: dict[str, frozenset[str]] = field(default_factory=dict)

    def seen_relationships(self, uuid: str) -> frozenset[str]:
        """The relationship uuids Phase B recorded on *uuid*'s source copy; empty when it recorded none."""
        return self.relationships_seen.get(uuid, frozenset())


# A node's incident relationships: any type, either direction. The one
# definition both the Phase B snapshot and the Phase C re-check read.
_INCIDENT_RELATIONSHIPS = 'MATCH (n:Entity {uuid: $uuid})-[r]-()'
_APPEARED_REPORT_LIMIT = 100
#: How SourceRelationshipsAppeared names a relationship that has no uuid property.
UUIDLESS_RELATIONSHIP = '<no uuid>'


async def _read_incident_relationship_uuids(
    graph: GraphHandle, uuid: str, *, op: str,
) -> frozenset[str]:
    """Every relationship uuid incident to Entity *uuid*, paged past the server's row cap.

    A short read only shrinks the snapshot, which makes Phase C refuse: it fails safe.
    A relationship with no uuid is left out; the re-check refuses on it whatever the snapshot holds.
    """
    read = await paged_ro_query(
        graph,
        f'{_INCIDENT_RELATIONSHIPS} WITH DISTINCT r RETURN r.uuid ORDER BY r.uuid '
        'SKIP {skip} LIMIT {limit}',
        f'{_INCIDENT_RELATIONSHIPS} RETURN count(DISTINCT r)',
        op=op,
        params={'uuid': uuid},
    )
    return frozenset(row[0] for row in read.rows if row[0] is not None)


async def _relationships_appeared_since(
    graph: GraphHandle, uuid: str, seen: frozenset[str], *, op: str,
) -> tuple[str, ...]:
    """Relationship uuids incident to Entity *uuid* that are not in *seen*, sorted.

    A relationship with no uuid cannot be shown to be in *seen*, so it counts
    as appeared, reported as UUIDLESS_RELATIONSHIP; ``IS NULL`` is spelled out
    because ``NOT null IN $seen`` is null, which WHERE drops. The difference is
    taken on the server, so the reply is bounded by what appeared rather than
    by the node's degree.
    """
    result = await graph.ro_query(
        f'{_INCIDENT_RELATIONSHIPS} WHERE r.uuid IS NULL OR NOT r.uuid IN $seen '
        f'RETURN DISTINCT r.uuid LIMIT {_APPEARED_REPORT_LIMIT}',
        {'uuid': uuid, 'seen': sorted(seen)},
        op=op,
    )
    return tuple(sorted(
        UUIDLESS_RELATIONSHIP if row[0] is None else row[0]
        for row in result.result_set or []
    ))


async def _entity_present_in_graph(graph: GraphHandle, uuid: str, *, op: str) -> bool:
    """Read-only presence probe: True iff an ``:Entity`` node with *uuid*
    exists in *graph*.

    Used by ``recreate_subgraph_relationships`` to decide whether a
    RELATES_TO edge's non-migrating endpoint (one with no spec of its own in
    this batch, so it has no ``target_of`` entry) is deliverable into the
    OTHER, migrating endpoint's resolved target -- i.e. whether it is
    already a home-resident there. Scoped to ``:Entity`` (unlike
    ``scripts/migrate_cross_graph_leak.py``'s broader, any-label
    ``node_present_in_graph``) because RELATES_TO only ever connects
    Entity<->Entity, matching this module's Entity-only scope.
    """
    result = await graph.ro_query(
        'MATCH (n:Entity {uuid: $uuid}) RETURN n.uuid LIMIT 1',
        {'uuid': uuid},
        op=op,
    )
    return bool(result.result_set)


async def _relates_to_edge_already_in_target(
    graph: GraphHandle, edge_uuid: str, *, op: str,
) -> bool:
    """Read-only presence probe: True iff a RELATES_TO edge with *edge_uuid*
    already exists in *graph* (either direction).

    Unlike an Entity node's uuid (guarded by ``_create_entity_in_target``'s
    unconditional target-presence probe), FalkorDB enforces no uniqueness
    constraint on a relationship's ``uuid`` property -- a blind re-``CREATE``
    on a crash-resumed or fully-idempotent re-run of
    ``recreate_subgraph_relationships`` would duplicate an edge it already
    recreated in a prior pass, rather than silently no-op the way the node
    CREATE does. This probe is what lets a re-run skip an edge instead.
    """
    result = await graph.ro_query(
        'MATCH ()-[e:RELATES_TO {uuid: $uuid}]-() RETURN e.uuid LIMIT 1',
        {'uuid': edge_uuid},
        op=op,
    )
    return bool(result.result_set)


async def _mentions_link_already_in_target(
    graph: GraphHandle, mention_uuid: str, *, op: str,
) -> bool:
    """Read-only presence probe: True iff a MENTIONS link with *mention_uuid*
    already exists in *graph*.

    Mirrors ``_relates_to_edge_already_in_target``: FalkorDB enforces no
    uniqueness constraint on a relationship's ``uuid`` property either, so a
    blind re-``CREATE`` on a crash-resumed or fully-idempotent re-run of
    ``recreate_subgraph_relationships`` would duplicate a MENTIONS link it
    already recreated in a prior pass -- the exact same hazard already
    guarded for RELATES_TO. This probe is what lets a re-run skip a MENTIONS
    link instead.
    """
    result = await graph.ro_query(
        'MATCH ()-[e:MENTIONS]->() WHERE e.uuid = $uuid RETURN e.uuid LIMIT 1',
        {'uuid': mention_uuid},
        op=op,
    )
    return bool(result.result_set)


async def recreate_subgraph_relationships(graphiti: Any, specs: list[dict]) -> SubgraphEdgeResult:
    """Phase B of the three-phase apply: recreate in each spec's target every
    RELATES_TO edge and Episodic MENTIONS link incident to *specs*, and record
    each source copy's relationships for Phase C.

    *specs* are manifest-node-shaped dicts (``uuid``, ``disposition``,
    ``source_graph``, ``target_graph``). Call it only after Phase A
    (``create_moved_node``) has run for every MOVE spec, so both endpoints of
    an edge between two migrating nodes already exist in their targets.

    MOVE specs: each incident RELATES_TO edge and MENTIONS link is recreated
    once per batch, by the first spec to read it, however many specs it is
    incident to. An edge goes to the one graph both endpoints resolve to: a
    spec's own ``target_graph``, or, for an endpoint with no spec, the other
    endpoint's target when the node is already there. Its ``group_id`` is
    rewritten to that graph and its ``fact_embedding`` carried byte-exact. An
    edge whose endpoints resolve to no single graph is recreated nowhere and
    reported in ``dropped_cross_target``. A MENTIONS link goes to its entity's
    target.

    MERGE specs, after every MOVE spec: each RELATES_TO edge on the wrong copy
    (``source_graph``) that the home copy (``target_graph``) lacks is recreated
    on the home copy with its own ``group_id``. Each incoming MENTIONS link
    whose episode is already in the home graph is recreated on the home copy
    with its stored properties verbatim, once per episode, unless that
    episode already mentions the home copy. The links whose episode is not in
    home are censused into ``merge_mentions_dropped`` and
    ``merge_mentions_dropped_uuids``.

    Each spec's source-copy relationship uuids (any type, either direction)
    are recorded in ``relationships_seen`` under the same hold as its reads.
    No DETACH DELETE is issued here.

    Specs run one at a time, MOVE before MERGE and otherwise in input order,
    in chunks. Each chunk holds every graph the batch touches as a MAINTENANCE
    caller, and starts its next spec only while loop elapsed plus the slowest
    spec so far is within ``identity_lock.maintenance_max_hold_seconds``, read
    live. A chunk's first spec always runs, so a single spec slower than the
    budget still overruns, and the release reports it.

    Between chunks Phase B holds nothing for ``identity_lock.HANDOFF_GAP_S``,
    so a caller waiting on the host-wide holds gets in at the boundary:
    another process's INTERACTIVE or reconciliation caller, or its queue
    worker's acquire. The gap does not serve the γ claim gate of
    plans/fm-cross-process-identity-exclusion-prd.md, which polls at
    ``queue.foreign_hold_poll_seconds``, so a gated worker defers through a
    whole Phase B (PRD D4). Releasing between chunks is safe: the dedupe
    spans the whole batch, every write is guarded by a presence probe in its
    target graph (so a re-run recreates nothing twice either), and a
    relationship a writer adds to an already-processed source copy is caught
    by ``delete_source_node``'s re-check.

    Raises:
        A single edge's or link's embedding read or CREATE failing is
        recorded on ``blocked`` and the batch continues. A per-spec read
        failing (the snapshot, the incident reads, a MERGE spec's link,
        home-episode or edge sets) is systemic and raises before that spec writes anything,
        with the tally so far, earlier specs' writes included, attached as
        ``exc.partial_result``.
    """
    result = SubgraphEdgeResult()
    batch = _PhaseBBatch(target_of={spec['uuid']: spec['target_graph'] for spec in specs})
    pending = deque(_moves_then_merges(specs))
    touched = [spec[end] for spec in specs for end in ('source_graph', 'target_graph')]
    try:
        while pending:
            async with graphiti.bounded_identity_locks(
                touched, caller=IdentityCaller.MAINTENANCE,
            ):
                await _recreate_chunk(graphiti, pending, batch, result)
            if pending:
                await asyncio.sleep(HANDOFF_GAP_S)
    except Exception as exc:
        exc.partial_result = result  # type: ignore[attr-defined]
        raise
    return result


# Compared as a literal: this module must not import from its script consumers.
_MERGE = 'MERGE'
_PHASE_B_OP = 'recreate_subgraph_relationships'


@dataclass
class _PhaseBBatch:
    """What one Phase B call carries from spec to spec and chunk to chunk.

    ``target_of`` maps every spec's uuid to its target graph. The seen sets
    make the first spec to read an edge, a MENTIONS link or a censused
    episode the one that handles it. ``slowest_spec_s`` is the longest any
    one spec has taken so far, on the loop clock.
    """

    target_of: dict[str, str]
    seen_edges: set[str] = field(default_factory=set)
    seen_mentions: set[str] = field(default_factory=set)
    seen_episodes: set[str] = field(default_factory=set)
    slowest_spec_s: float = 0.0


def _moves_then_merges(specs: list[dict]) -> list[dict]:
    """*specs* with every MOVE spec before every MERGE spec, each kind in input order."""
    return (
        [spec for spec in specs if spec.get('disposition') != _MERGE]
        + [spec for spec in specs if spec.get('disposition') == _MERGE]
    )


def _first_sightings(items: Sequence[Any], seen: set[str], key: Callable[[Any], str]) -> list[Any]:
    """The *items* whose key is not yet in *seen*, adding each key as it is taken."""
    fresh = []
    for item in items:
        if key(item) not in seen:
            seen.add(key(item))
            fresh.append(item)
    return fresh


async def _recreate_chunk(
    graphiti: Any, pending: deque[dict], batch: _PhaseBBatch, result: SubgraphEdgeResult,
) -> None:
    """Run specs off the front of *pending* under the caller's hold.

    The first always runs. Each further spec starts only while loop elapsed
    plus ``batch.slowest_spec_s`` is within
    ``identity_lock.maintenance_max_hold_seconds``, read live: the clock and
    the leaf the ``identity_hold_overrun`` report measures against.
    """
    loop = asyncio.get_running_loop()
    started = loop.time()
    while True:
        spec_started = loop.time()
        spec = pending.popleft()
        if spec.get('disposition') == _MERGE:
            await _fold_merge_spec(graphiti, spec, batch, result)
        else:
            await _recreate_move_spec(graphiti, spec, batch, result)
        batch.slowest_spec_s = max(batch.slowest_spec_s, loop.time() - spec_started)
        budget_s = graphiti.config.identity_lock.maintenance_max_hold_seconds
        if not pending or loop.time() - started + batch.slowest_spec_s > budget_s:
            return


async def _recreate_move_spec(
    graphiti: Any, spec: dict, batch: _PhaseBBatch, result: SubgraphEdgeResult,
) -> None:
    """Recreate a MOVE spec's incident edges and MENTIONS links that no earlier spec read.

    Every read precedes the spec's first write, so a failing read raises
    before this spec writes anything.
    """
    uuid, source_graph = spec['uuid'], spec['source_graph']
    source = graphiti.graph_access.graph(source_graph)
    result.relationships_seen[uuid] = await _read_incident_relationship_uuids(
        source, uuid, op=_PHASE_B_OP,
    )
    edges = _first_sightings(
        await _read_incident_edges(source, uuid, op=_PHASE_B_OP), batch.seen_edges,
        key=lambda edge: edge.uuid,
    )
    mentions = await source.ro_query(
        'MATCH (ep:Episodic)-[e:MENTIONS]->(n:Entity {uuid: $uuid}) '
        'RETURN e.uuid, e.group_id, e.created_at, ep.uuid',
        {'uuid': uuid},
        op=_PHASE_B_OP,
    )
    mention_rows = _first_sightings(
        mentions.result_set or [], batch.seen_mentions, key=lambda row: row[0],
    )
    for edge in edges:
        await _recreate_move_edge(graphiti, edge, source_graph, batch.target_of, result)
    for row in mention_rows:
        await _recreate_mention(graphiti, row, uuid, batch.target_of[uuid], result)


async def _recreate_move_edge(
    graphiti: Any, edge: _SourceEdge, source_graph: str, target_of: Mapping[str, str],
    result: SubgraphEdgeResult,
) -> None:
    """Recreate one MOVE edge where both endpoints land, or report why it cannot be."""
    src_target = target_of.get(edge.src_uuid)
    dst_target = target_of.get(edge.dst_uuid)

    # An endpoint with no spec is deliverable only if it already lives in the
    # other endpoint's target. At least one endpoint is always a spec's node.
    if src_target is None and dst_target is not None:
        if await _entity_present_in_graph(
            graphiti.graph_access.graph(dst_target), edge.src_uuid, op=_PHASE_B_OP,
        ):
            src_target = dst_target
    elif (
        dst_target is None and src_target is not None
        and await _entity_present_in_graph(
            graphiti.graph_access.graph(src_target), edge.dst_uuid, op=_PHASE_B_OP,
        )
    ):
        dst_target = src_target

    if src_target is None or dst_target is None or src_target != dst_target:
        result.dropped_cross_target.append({
            'edge_uuid': edge.uuid,
            'src_uuid': edge.src_uuid,
            'dst_uuid': edge.dst_uuid,
            'src_target': src_target,
            'dst_target': dst_target,
            'reason': (
                'edge endpoints resolve to different target graphs (or '
                'an undeliverable non-migrating endpoint) -- cross-graph '
                'RELATES_TO edges are unsupported; needs manual review'
            ),
        })
        return

    target = graphiti.graph_access.graph(src_target)
    if await _relates_to_edge_already_in_target(target, edge.uuid, op=_PHASE_B_OP):
        return

    try:
        embedding_reply = await _read_edge_fact_embedding(
            graphiti.graph_access.graph(source_graph), edge.uuid, op=_PHASE_B_OP,
        )
        created = await _create_edge_copy(
            target, edge, group_id=src_target, embedding_reply=embedding_reply,
            op=_PHASE_B_OP, expected_width=graphiti.config.embedder.dimensions,
        )
        _tally_edge_copy(result, created, embedding_reply, edge, graph=src_target)
    except Exception as exc:
        _block_edge(result, edge, exc, graph=src_target)


async def _recreate_mention(
    graphiti: Any, row: Sequence[Any], entity_uuid: str, target_graph: str,
    result: SubgraphEdgeResult,
) -> None:
    """Recreate one MENTIONS link onto *entity_uuid* in *target_graph*, unless it is already there."""
    mention_uuid, _group_id, created_at, episode_uuid = row
    target = graphiti.graph_access.graph(target_graph)
    if await _mentions_link_already_in_target(target, mention_uuid, op=_PHASE_B_OP):
        return

    try:
        created = await target.query(
            'MATCH (ep:Episodic {uuid: $episode_uuid}), (n:Entity {uuid: $entity_uuid}) '
            'CREATE (ep)-[e:MENTIONS]->(n) '
            'SET e.uuid = $edge_uuid, '
            '    e.group_id = $group_id, '
            '    e.created_at = $created_at',
            {
                'episode_uuid': episode_uuid,
                'entity_uuid': entity_uuid,
                'edge_uuid': mention_uuid,
                'group_id': target_graph,
                'created_at': created_at,
            },
            op=_PHASE_B_OP,
        )
        _tally_mention_copy(
            result, created, mention_uuid=mention_uuid, episode_uuid=episode_uuid,
            entity_uuid=entity_uuid, graph=target_graph,
        )
    except Exception as exc:
        _block_mention(
            result, exc, mention_uuid=mention_uuid, episode_uuid=episode_uuid,
            entity_uuid=entity_uuid, graph=target_graph,
        )


def _tally_mention_copy(
    result: SubgraphEdgeResult, created: Any, *,
    mention_uuid: str | None, episode_uuid: str | None, entity_uuid: str, graph: str,
) -> None:
    """Count one MENTIONS CREATE: recreated when it created a relationship, else silently skipped."""
    if created.relationships_created:
        result.mentions_recreated += 1
        return
    result.mentions_skipped += 1
    logger.warning(
        'recreate_subgraph_relationships: MENTIONS link uuid=%s '
        'silently skipped -- episode uuid=%s or entity uuid=%s not '
        'matched in graph=%s',
        mention_uuid, episode_uuid, entity_uuid, graph,
    )


def _block_mention(
    result: SubgraphEdgeResult, exc: Exception, *,
    mention_uuid: str | None, episode_uuid: str | None, entity_uuid: str, graph: str,
) -> None:
    """Record one MENTIONS link whose CREATE raised; the batch continues.

    The entity and the episode are named so the caller withholds their Phase C
    deletion. The error log keeps a programming error's traceback visible.
    """
    result.blocked.append({
        'kind': 'mention',
        'uuid': mention_uuid,
        'reason': str(exc),
        'node_uuids': [entity_uuid],
        'episode_uuid': episode_uuid,
    })
    logger.error(
        'recreate_subgraph_relationships: MENTIONS link uuid=%s '
        'blocked -- %s: %s (entity_uuid=%s target_graph=%s); batch '
        'continues',
        mention_uuid, type(exc).__name__, exc, entity_uuid, graph,
        exc_info=True,
    )


def _tally_edge_copy(
    result: SubgraphEdgeResult, created: Any, embedding_reply: str | None, edge: _SourceEdge,
    *, graph: str,
) -> None:
    """Count one edge CREATE: recreated when it created a relationship, else silently skipped."""
    if created.relationships_created:
        result.edges_recreated += 1
        if embedding_reply is None:
            result.embedding_omitted += 1
        return
    result.edges_skipped += 1
    logger.warning(
        'recreate_subgraph_relationships: RELATES_TO edge uuid=%s silently '
        'skipped -- other endpoint (src=%s dst=%s) not present in graph=%s',
        edge.uuid, edge.src_uuid, edge.dst_uuid, graph,
    )


def _block_edge(result: SubgraphEdgeResult, edge: _SourceEdge, exc: Exception, *, graph: str) -> None:
    """Record one edge whose embedding read or CREATE raised; the batch continues.

    Both endpoints are named so the caller withholds their Phase C deletion.
    The error log keeps a programming error's traceback visible.
    """
    result.blocked.append({
        'kind': 'edge',
        'uuid': edge.uuid,
        'reason': str(exc),
        'node_uuids': [edge.src_uuid, edge.dst_uuid],
    })
    logger.error(
        'recreate_subgraph_relationships: RELATES_TO edge uuid=%s blocked -- '
        '%s: %s (src=%s dst=%s graph=%s); batch continues',
        edge.uuid, type(exc).__name__, exc, edge.src_uuid, edge.dst_uuid, graph,
        exc_info=True,
    )


async def _fold_merge_spec(
    graphiti: Any, spec: dict, batch: _PhaseBBatch, result: SubgraphEdgeResult,
) -> None:
    """Fold a MERGE spec's wrong copy onto its home copy.

    Each wrong-copy RELATES_TO edge home lacks is recreated on home. Each
    incoming MENTIONS link whose episode is already in home is carried onto
    the home copy, one per episode, unless that episode already mentions it.
    The links whose episode is not in home are censused: Phase C's DETACH
    DELETE of the wrong copy would destroy them, so they are counted and
    listed (an upper bound -- a withheld deletion keeps them) with one
    warning per spec. Every read precedes the spec's first write, and home is
    read fresh, so nothing an earlier spec or run landed there is created twice.
    """
    uuid, wrong_graph, home_graph = spec['uuid'], spec['source_graph'], spec['target_graph']
    wrong = graphiti.graph_access.graph(wrong_graph)
    home = graphiti.graph_access.graph(home_graph)
    result.relationships_seen[uuid] = await _read_incident_relationship_uuids(
        wrong, uuid, op=_PHASE_B_OP,
    )
    mentions = await _read_incoming_mentions(wrong, uuid, op=_PHASE_B_OP)
    known_episodes = [m.episode_uuid for m in mentions if m.episode_uuid is not None]
    home_state = await _home_mention_state(home, uuid, known_episodes, op=_PHASE_B_OP)
    partition = _partition_merge_mentions(mentions, home_state)
    wrong_edges_by_uuid = {
        edge.uuid: edge for edge in await _read_incident_edges(wrong, uuid, op=_PHASE_B_OP)
    }
    home_edge_uuids = await _read_relates_to_edge_uuids(home, uuid, op=_PHASE_B_OP)
    unique_edges = [
        wrong_edges_by_uuid[edge_uuid]
        for edge_uuid in classify_unique_wrong_edges(home_edge_uuids, set(wrong_edges_by_uuid))
    ]

    await _fold_merge_edges(graphiti, wrong, home, unique_edges, result)
    for mention in partition.to_fold:
        await _fold_mention(home, mention, uuid, result)
    _log_already_carried_mentions(partition.already_carried, uuid, wrong_graph, home_graph)
    _census_merge_mentions(
        result, batch, [m.episode_uuid for m in partition.dropped], uuid, wrong_graph, home_graph,
    )


async def _read_incoming_mentions(
    graph: GraphHandle, entity_uuid: str, *, op: str,
) -> list[_SourceMention]:
    """Every MENTIONS link onto Entity *entity_uuid* in *graph*, with its episode's uuid."""
    result = await graph.ro_query(
        'MATCH (ep:Episodic)-[m:MENTIONS]->(n:Entity {uuid: $uuid}) '
        'RETURN properties(m), ep.uuid',
        {'uuid': entity_uuid},
        op=op,
    )
    return [_SourceMention.from_row(row) for row in result.result_set or []]


async def _home_mention_state(
    home: GraphHandle, entity_uuid: str, episode_uuids: Sequence[str], *, op: str,
) -> dict[str, bool]:
    """For each of *episode_uuids* present in *home*: whether it already MENTIONS Entity *entity_uuid*."""
    if not episode_uuids:
        return {}
    result = await home.ro_query(
        'MATCH (ep:Episodic) WHERE ep.uuid IN $episode_uuids '
        'OPTIONAL MATCH (ep)-[m:MENTIONS]->(:Entity {uuid: $entity_uuid}) '
        'RETURN ep.uuid, count(m)',
        {'episode_uuids': list(dict.fromkeys(episode_uuids)), 'entity_uuid': entity_uuid},
        op=op,
    )
    return {episode_uuid: links > 0 for episode_uuid, links in result.result_set or []}


@dataclass(frozen=True)
class _MergeMentionPartition:
    """A MERGE wrong copy's incoming links, split by what the fold does with each."""

    to_fold: tuple[_SourceMention, ...]
    already_carried: tuple[_SourceMention, ...]
    dropped: tuple[_SourceMention, ...]


def _partition_merge_mentions(
    mentions: Sequence[_SourceMention], home_state: Mapping[str, bool],
) -> _MergeMentionPartition:
    """Split a wrong copy's links by what the fold does with each.

    A link folds when its episode is in home and does not mention the home
    copy yet; only the first link per episode does, as in
    ``fused_memory/backends/graphiti_client.py::GraphitiBackend.redirect_node_mentions``.
    A link is dropped when its episode is null or not in home. Any other link
    is already carried: its (episode, entity) pair is or will be linked in home.
    """
    to_fold: list[_SourceMention] = []
    already_carried: list[_SourceMention] = []
    dropped: list[_SourceMention] = []
    taken: set[str] = set()
    for mention in mentions:
        episode_uuid = mention.episode_uuid
        if episode_uuid is None or episode_uuid not in home_state:
            dropped.append(mention)
        elif not home_state[episode_uuid] and episode_uuid not in taken:
            taken.add(episode_uuid)
            to_fold.append(mention)
        else:
            already_carried.append(mention)
    return _MergeMentionPartition(tuple(to_fold), tuple(already_carried), tuple(dropped))


async def _fold_merge_edges(
    graphiti: Any, wrong: GraphHandle, home: GraphHandle, edges: Sequence[_SourceEdge],
    result: SubgraphEdgeResult,
) -> None:
    """Recreate each wrong-copy edge in *edges* on home, keeping its own ``group_id``."""
    for edge in edges:
        try:
            embedding_reply = await _read_edge_fact_embedding(wrong, edge.uuid, op=_PHASE_B_OP)
            created = await _create_edge_copy(
                home, edge, group_id=edge.group_id, embedding_reply=embedding_reply,
                op=_PHASE_B_OP, expected_width=graphiti.config.embedder.dimensions,
            )
            _tally_edge_copy(result, created, embedding_reply, edge, graph=home.name)
        except Exception as exc:
            _block_edge(result, edge, exc, graph=home.name)


async def _fold_mention(
    home: GraphHandle, mention: _SourceMention, entity_uuid: str, result: SubgraphEdgeResult,
) -> None:
    """CREATE *mention* onto the home copy *entity_uuid*, carrying its stored properties verbatim."""
    try:
        created = await home.query(
            'MATCH (ep:Episodic {uuid: $episode_uuid}), (n:Entity {uuid: $entity_uuid}) '
            'CREATE (ep)-[m:MENTIONS]->(n) SET m += $props',
            {
                'episode_uuid': mention.episode_uuid,
                'entity_uuid': entity_uuid,
                'props': dict(mention.properties),
            },
            op=_PHASE_B_OP,
        )
        _tally_mention_copy(
            result, created, mention_uuid=mention.uuid, episode_uuid=mention.episode_uuid,
            entity_uuid=entity_uuid, graph=home.name,
        )
    except Exception as exc:
        _block_mention(
            result, exc, mention_uuid=mention.uuid, episode_uuid=mention.episode_uuid,
            entity_uuid=entity_uuid, graph=home.name,
        )


def _log_already_carried_mentions(
    mentions: Sequence[_SourceMention], uuid: str, wrong_graph: str, home_graph: str,
) -> None:
    """Name the MERGE wrong copy's links whose (episode, entity) pair home keeps through another link.

    No provenance is lost, but Phase C destroys these link objects, so their
    uuids are logged rather than dropped silently.
    """
    if not mentions:
        return
    logger.info(
        'recreate_subgraph_relationships: MERGE fold -- %d incoming MENTIONS '
        'link(s) onto wrong copy uuid=%s in wrong_graph=%s not carried: their '
        'episode already mentions the home copy in home_graph=%s through '
        'another link. Link uuid(s): %s',
        len(mentions), uuid, wrong_graph, home_graph,
        ', '.join(str(mention.uuid) for mention in mentions),
    )


def _census_merge_mentions(
    result: SubgraphEdgeResult, batch: _PhaseBBatch, episode_uuids: Sequence[str | None],
    uuid: str, wrong_graph: str, home_graph: str,
) -> None:
    """Count the MERGE wrong copy's links the fold could not carry and list their episodes, deduped batch-wide.

    *episode_uuids* holds one entry per such link. A null one becomes
    ``'<unknown>'``: an informational census must never abort the fold on a
    damaged graph.
    """
    if not episode_uuids:
        return
    result.merge_mentions_dropped += len(episode_uuids)
    named = [episode_uuid or '<unknown>' for episode_uuid in episode_uuids]
    result.merge_mentions_dropped_uuids.extend(
        _first_sightings(named, batch.seen_episodes, key=str),
    )
    logger.warning(
        'recreate_subgraph_relationships: MERGE fold -- %d incoming '
        'MENTIONS link(s) onto wrong copy uuid=%s in wrong_graph=%s are AT '
        'RISK: their mentioning episode is not in home_graph=%s, so the fold '
        'cannot carry them, and Phase C\'s DETACH DELETE of that wrong copy '
        'destroys them. Withhold this node\'s Phase-C deletion and they '
        'survive; reported, not silently lost. Mentioning episode uuid(s): %s',
        len(episode_uuids), uuid, wrong_graph, home_graph,
        ', '.join(_first_sightings(named, set(), key=str)),
    )


class SourceRelationshipsAppeared(RuntimeError):
    """Phase C refused to delete a source copy: relationships appeared on it after Phase B recorded them."""

    def __init__(self, *, uuid: str, source_graph: str, appeared: Sequence[str]) -> None:
        self.uuid = uuid
        self.source_graph = source_graph
        self.appeared = tuple(sorted(appeared))
        super().__init__(
            'Phase C deletes a source copy only if no relationship appeared after Phase B '
            f'recorded them; Entity {uuid!r} in {source_graph!r} gained '
            f'{", ".join(self.appeared)}. Nothing was deleted.'
        )


async def delete_source_node(
    graphiti: Any, uuid: str, source_graph: str, *, relationships_seen: frozenset[str],
) -> None:
    """Phase C: DETACH DELETE Entity *uuid* from *source_graph* -- and only that --
    unless a relationship appeared on it after Phase B recorded *relationships_seen*.

    Under the source graph's MAINTENANCE hold, the node's incident
    relationships (any type, either direction) are compared with
    *relationships_seen*. One outside it, or one with no uuid, raises
    SourceRelationshipsAppeared and nothing is deleted, so a relationship
    written between the phases is never destroyed with the source copy. A
    recorded relationship removed since does not refuse.

    Call it after Phase B has run for the whole batch, with
    ``SubgraphEdgeResult.seen_relationships(uuid)``. Idempotent: an absent node
    matches nothing and deletes nothing.
    """
    async with graphiti.bounded_identity_locks(
        (source_graph,), caller=IdentityCaller.MAINTENANCE,
    ):
        source = graphiti.graph_access.graph(source_graph)
        appeared = await _relationships_appeared_since(
            source, uuid, relationships_seen, op='delete_source_node',
        )
        if appeared:
            raise SourceRelationshipsAppeared(
                uuid=uuid, source_graph=source_graph, appeared=appeared,
            )
        await source.query(
            'MATCH (n:Entity {uuid: $uuid}) DETACH DELETE n',
            {'uuid': uuid},
            op='delete_source_node',
        )
        logger.info(
            'delete_source_node: deleted uuid=%s source=%s', uuid, source_graph,
        )


async def rekey_node_in_place(
    graphiti: Any, uuid: str, source_graph: str, new_group_id: str,
) -> None:
    """Rewrite ``group_id`` to *new_group_id* on Entity *uuid* in *source_graph*,
    its incident RELATES_TO edges and its incoming MENTIONS links.

    Only ``SET``, never ``CREATE`` or ``DETACH DELETE``, so no window opens in
    which the node's only copy can be lost. Holds *source_graph*, the one graph
    it writes, as a MAINTENANCE caller; *new_group_id* is a property value.
    """
    async with graphiti.bounded_identity_locks(
        (source_graph,), caller=IdentityCaller.MAINTENANCE,
    ):
        graph = graphiti.graph_access.graph(source_graph)
        params = {'uuid': uuid, 'gid': new_group_id}
        await graph.query(
            'MATCH (n:Entity {uuid: $uuid}) SET n.group_id = $gid',
            params, op='rekey_node_in_place',
        )
        await graph.query(
            'MATCH (n:Entity {uuid: $uuid})-[e:RELATES_TO]-(m:Entity) SET e.group_id = $gid',
            params, op='rekey_node_in_place',
        )
        await graph.query(
            'MATCH (ep:Episodic)-[e:MENTIONS]->(n:Entity {uuid: $uuid}) SET e.group_id = $gid',
            params, op='rekey_node_in_place',
        )


@dataclass
class EpisodeCreateResult:
    """Result of a ``create_moved_episode`` call (Phase A: episode-only create).

    Mirrors ``CreateResult`` (the Entity/Phase-A counterpart), but for
    Episodic nodes -- see ``create_moved_episode``'s docstring.

    Attributes:
        uuid: UUID of the created (or already-present) Episodic node.
        source_graph: Graph the episode is being moved from -- read-only in
            this phase; ``create_moved_episode`` never mutates source_graph.
        target_graph: Graph the episode was (or already is) created in.
        already_created: True when the episode was already present in
            target_graph, so no CREATE was (re-)issued -- covers BOTH the
            fully-idempotent no-op (absent from source, present in target)
            and the matching-resume case (present in both graphs). False
            when this call issued a fresh episode CREATE.
    """

    uuid: str
    source_graph: str
    target_graph: str
    already_created: bool = False


async def create_moved_episode(
    graphiti: Any,
    uuid: str,
    source_graph: str,
    target_graph: str,
    *,
    rewrite_group_id: str | None = None,
) -> EpisodeCreateResult:
    """Phase A of the three-phase barrier-ordered apply (episode relocation,
    task 2502): CREATE *uuid*'s Episodic node in *target_graph* -- and ONLY
    the node.

    Mirrors ``create_moved_node`` (the Entity/Phase-A primitive), scoped to
    ``:Episodic`` instead of ``:Entity`` and WITHOUT any embedding read:
    Episodic nodes carry no embedding property at all (graphiti_core's own
    episode save query -- ``get_episode_node_save_query`` in
    ``models/nodes/node_db_queries.py`` -- never sets one, unlike the Entity
    save query's ``name_embedding``), so this is a plain, verbatim property
    copy (``entity_edges`` included byte-for-byte) via the normal
    (non-lossy) ``ro_query``/``query`` path -- no raw ``--compact``
    transport, no ``vecf32`` literal.

    Relocating every sibling Episodic node into the canonical graph in
    Phase A (before Phase B) is what lets ``recreate_subgraph_relationships``
    -- unchanged by this addition -- recreate a MENTIONS link that would
    otherwise be silently counted in ``mentions_skipped``: that function
    only recreates a MENTIONS link when the episode is already present in
    the entity's resolved target graph.

    Issues NO RELATES_TO/MENTIONS recreate and NO source DETACH DELETE --
    those are ``recreate_subgraph_relationships`` (Phase B) and
    ``delete_source_episode`` (Phase C) respectively.

    Idempotency: a single, unconditional probe reads whether the episode is
    present in target_graph, run BEFORE any mutation regardless of whether
    the episode is still present in source_graph -- mirrors
    ``create_moved_node``'s idempotency probe, but WITHOUT a divergence
    guard (no ``ForeignDuplicateSuspectedError`` analogue here: unlike
    Entity uuids, this module has no foreign-duplicate-merge primitive for
    Episodic nodes to route a divergent case to). Present in target --
    whether or not also present in source -- is always treated as an
    already-created no-op; absent from target AND source raises
    ``NodeNotFoundError``.

    Args:
        graphiti: An initialized GraphitiBackend (or compatible object
            exposing ``graph_access``).
        uuid: UUID of the Episodic node to create in target_graph.
        source_graph: Graph the episode currently lives in (read-only).
        target_graph: Graph to CREATE the episode into.
        rewrite_group_id: When given, substituted for the episode's
            ``group_id`` property on recreate; when None, the source
            episode's own group_id is carried through unchanged.

    Returns:
        EpisodeCreateResult describing the create (or no-op).

    Raises:
        NodeNotFoundError: if no Episodic node with *uuid* exists in
            *source_graph* (and it is also absent from *target_graph*).
    """
    async with graphiti.bounded_identity_locks(
        (source_graph, target_graph), caller=IdentityCaller.MAINTENANCE,
    ):
        source = graphiti.graph_access.graph(source_graph)
        target = graphiti.graph_access.graph(target_graph)

        node_result = await source.ro_query(
            'MATCH (n:Episodic {uuid: $uuid}) '
            'RETURN n.uuid, n.name, n.group_id, n.source_description, n.source, '
            '       n.content, n.entity_edges, n.created_at, n.valid_at',
            {'uuid': uuid},
            op='create_moved_episode',
        )

        # --- unconditional target-presence probe (mirrors create_moved_node) ---
        target_probe = await target.ro_query(
            'MATCH (n:Episodic {uuid: $uuid}) RETURN n.uuid',
            {'uuid': uuid},
            op='create_moved_episode',
        )
        episode_already_in_target = bool(target_probe.result_set)

        if not node_result.result_set:
            if episode_already_in_target:
                logger.info(
                    'create_moved_episode: already moved, no-op uuid=%s '
                    'source=%s target=%s',
                    uuid, source_graph, target_graph,
                )
                return EpisodeCreateResult(
                    uuid=uuid, source_graph=source_graph, target_graph=target_graph,
                    already_created=True,
                )
            raise NodeNotFoundError(f'Episodic node not found in source_graph {source_graph!r}: {uuid}')

        if episode_already_in_target:
            # Resuming after a crash strictly between the episode CREATE and the
            # source DETACH DELETE (Phase C): skip re-CREATE (no divergence
            # guard here -- unlike create_moved_node, this module has no
            # merge_foreign_duplicate analogue for Episodic nodes to route a
            # genuine foreign-duplicate case to).
            logger.warning(
                'create_moved_episode: resuming partially-completed move (episode '
                'already present in target, skipping CREATE) uuid=%s source=%s '
                'target=%s',
                uuid, source_graph, target_graph,
            )
            return EpisodeCreateResult(
                uuid=uuid, source_graph=source_graph, target_graph=target_graph,
                already_created=True,
            )

        (node_uuid, name, group_id, source_description, episode_source, content,
         entity_edges, created_at, valid_at) = node_result.result_set[0]
        new_group_id = group_id if rewrite_group_id is None else rewrite_group_id

        await target.query(
            'CREATE (n:Episodic {uuid: $uuid}) '
            'SET n.name = $name, '
            '    n.group_id = $group_id, '
            '    n.source_description = $source_description, '
            '    n.source = $source, '
            '    n.content = $content, '
            '    n.entity_edges = $entity_edges, '
            '    n.created_at = $created_at, '
            '    n.valid_at = $valid_at',
            {
                'uuid': node_uuid,
                'name': name,
                'group_id': new_group_id,
                'source_description': source_description,
                'source': episode_source,
                'content': content,
                'entity_edges': entity_edges,
                'created_at': created_at,
                'valid_at': valid_at,
            },
            op='create_moved_episode',
        )
        return EpisodeCreateResult(
            uuid=uuid, source_graph=source_graph, target_graph=target_graph,
            already_created=False,
        )


async def delete_source_episode(graphiti: Any, uuid: str, source_graph: str) -> None:
    """Phase C of the three-phase barrier-ordered apply (episode relocation,
    task 2502): ``DETACH DELETE`` *uuid*'s Episodic node from *source_graph*
    -- and ONLY that.

    Mirrors ``delete_source_node`` (the Entity/Phase-C primitive), scoped to
    ``:Episodic``. Callers driving the three-phase apply must call this ONLY
    after every ``create_moved_episode`` (Phase A) and
    ``recreate_subgraph_relationships`` (Phase B, unchanged by this
    addition) call for the WHOLE batch has completed -- so every MENTIONS
    link incident to this episode is already known-recreated in target
    before its source copy is removed here.

    Touches ONLY source_graph -- never resolves or queries target_graph.
    Idempotent: FalkorDB's ``MATCH ... DETACH DELETE`` matches (and deletes)
    nothing when the episode is already gone, so a re-run after a completed
    apply -- or a retry after Phase C partially completed -- is a safe
    no-op; this function performs no existence pre-check of its own.

    Args:
        graphiti: An initialized GraphitiBackend (or compatible object
            exposing ``graph_access``).
        uuid: UUID of the Episodic node to delete from source_graph.
        source_graph: Graph to delete the episode from.

    Returns:
        None.
    """
    async with graphiti.bounded_identity_locks(
        (source_graph,), caller=IdentityCaller.MAINTENANCE,
    ):
        source = graphiti.graph_access.graph(source_graph)
        await source.query(
            'MATCH (n:Episodic {uuid: $uuid}) DETACH DELETE n',
            {'uuid': uuid},
            op='delete_source_episode',
        )
        logger.info(
            'delete_source_episode: deleted uuid=%s source=%s', uuid, source_graph,
        )


# ---------------------------------------------------------------------------
# merge_foreign_duplicate (S6)
# ---------------------------------------------------------------------------

def classify_unique_wrong_edges(
    home_edge_uuids: set[str],
    wrong_edge_uuids: set[str],
) -> set[str]:
    """Return edge uuids present on the wrong-graph copy but absent from home.

    Pure set-diff (``wrong_edge_uuids - home_edge_uuids``) over edge UUIDS
    (not edge objects/rows) -- the classification ``merge_foreign_duplicate``
    uses to decide which of the wrong-graph copy's edges must be recreated
    on the home copy before the wrong-graph copy is deleted. Edges present on
    both copies are already accounted for on home and are left untouched.
    """
    return set(wrong_edge_uuids) - set(home_edge_uuids)


@dataclass
class MergeResult:
    """Result of a ``merge_foreign_duplicate`` call.

    Attributes:
        uuid: UUID of the Entity node whose wrong-graph duplicate was merged
            into its home-graph copy.
        wrong_graph: Graph the foreign (to-be-deleted) duplicate lived in.
        home_graph: Graph the canonical copy lives in.
        unique_wrong_edge_uuids: Edge uuids present on the wrong-graph copy
            but absent from the home copy (``classify_unique_wrong_edges``
            over both copies' edge-uuid sets).
        edges_recreated: Count of unique edges recreated on the home copy.
        home_edge_count_before: Home copy's RELATES_TO edge count before the
            merge.
        home_edge_count_after: Home copy's RELATES_TO edge count RE-READ from
            the home graph after the recreates (not derived arithmetically
            from ``home_edge_count_before + edges_recreated``) -- so
            comparing the two attributes is a genuine no-edge-lost /
            no-double-count check rather than a tautology: a recreate whose
            MATCH silently matched nothing would surface as a mismatch here.
    """

    uuid: str
    wrong_graph: str
    home_graph: str
    unique_wrong_edge_uuids: frozenset[str] = field(default_factory=frozenset)
    edges_recreated: int = 0
    home_edge_count_before: int = 0
    home_edge_count_after: int = 0


async def _read_relates_to_edge_uuids(graph: GraphHandle, uuid: str, *, op: str) -> set[str]:
    """Read the set of RELATES_TO edge uuids incident to Entity *uuid* (either direction).

    Lightweight uuid-only counterpart of ``_read_incident_edges`` -- used
    where only set-membership (not the edges' own properties) is needed.
    """
    result = await graph.ro_query(
        'MATCH (n:Entity {uuid: $uuid})-[e:RELATES_TO]-(m:Entity) '
        'WITH DISTINCT e '
        'RETURN e.uuid',
        {'uuid': uuid},
        op=op,
    )
    return {row[0] for row in (result.result_set or [])}


async def merge_foreign_duplicate(
    graphiti: Any,
    uuid: str,
    wrong_graph: str,
    home_graph: str,
) -> MergeResult:
    """Merge the *wrong_graph* duplicate of Entity *uuid* into its *home_graph* copy.

    Unique-edge classification (step-17/18): every RELATES_TO edge incident
    to the node is read (as full property rows) from *wrong_graph*, and (as a
    lightweight uuid set) from *home_graph*. ``classify_unique_wrong_edges``
    computes the set-diff -- the edges unique to the wrong-graph copy -- and
    that set is exposed on the returned ``MergeResult``.

    Recreate-then-delete (step-19/20): each unique edge is recreated on the
    home copy with a byte-exact ``fact_embedding`` (read via the same raw
    ``--compact`` transport ``move_entity_across_graphs`` uses -- see the
    module docstring), preserving every other property (including the
    edge's own ``group_id``) unchanged -- S6 has no ``rewrite_group_id``
    analogue, unlike S5. Only once every recreate has been awaited is the
    wrong-graph copy ``DETACH DELETE``d -- CREATE-BEFORE-DELETE, same
    crash-safety rationale as ``move_entity_across_graphs``: a crash
    mid-merge leaves a recoverable duplicate rather than losing an edge.
    Edges already shared between both copies are left untouched on home.

    Args:
        graphiti: An initialized GraphitiBackend (or compatible object
            exposing ``graph_access``).
        uuid: UUID of the Entity node whose duplicate is being merged.
        wrong_graph: Graph holding the foreign (to-be-deleted) duplicate.
        home_graph: Graph holding the canonical copy.

    Returns:
        MergeResult describing the merge -- ``home_edge_count_after`` is
        RE-READ from the home graph after the recreates, so comparing it
        against ``home_edge_count_before + edges_recreated`` is a genuine
        no-edge-lost / no-double-count check (a mismatch would indicate a
        recreate silently matched nothing -- see
        ``_read_relates_to_edge_uuids``) rather than a tautology.
    """
    async with graphiti.bounded_identity_locks(
        (wrong_graph, home_graph), caller=IdentityCaller.MAINTENANCE,
    ):
        wrong = graphiti.graph_access.graph(wrong_graph)
        home = graphiti.graph_access.graph(home_graph)

        wrong_edges_by_uuid = {
            edge.uuid: edge
            for edge in await _read_incident_edges(wrong, uuid, op='merge_foreign_duplicate')
        }

        home_edge_uuids = await _read_relates_to_edge_uuids(home, uuid, op='merge_foreign_duplicate')

        unique_wrong_edge_uuids = classify_unique_wrong_edges(
            home_edge_uuids, set(wrong_edges_by_uuid),
        )

        edges_recreated = 0
        for edge_uuid in unique_wrong_edge_uuids:
            edge = wrong_edges_by_uuid[edge_uuid]

            edge_embedding_reply = await _read_edge_fact_embedding(
                wrong, edge_uuid, op='merge_foreign_duplicate',
            )

            # The home copy of the moved-duplicate's node and the edge's other
            # endpoint must already exist in home_graph, or the edge is
            # silently skipped (same convention as move_entity_across_graphs).
            await _create_edge_copy(
                home, edge, group_id=edge.group_id,
                embedding_reply=edge_embedding_reply,
                op='merge_foreign_duplicate',
                expected_width=graphiti.config.embedder.dimensions,
            )
            edges_recreated += 1

        # --- independent re-read (step-21/22) ---
        # home_edge_count_after is a genuine re-read of home's RELATES_TO edge
        # set, taken after the recreate loop above -- NOT derived arithmetically
        # from home_edge_count_before + edges_recreated. A recreate whose CREATE
        # silently matched no endpoint (the documented silent-skip when the
        # edge's other endpoint is absent from home) would leave home's actual
        # edge count unchanged; only an independent re-read surfaces that
        # mismatch instead of masking it behind arithmetic.
        home_edge_uuids_after = await _read_relates_to_edge_uuids(
            home, uuid, op='merge_foreign_duplicate',
        )

        # --- wrong-graph-copy DETACH DELETE (step-19/20) ---
        # Always the LAST mutation: every home-copy recreate above has already
        # been awaited. Never touches home_graph.
        await wrong.query(
            'MATCH (n:Entity {uuid: $uuid}) DETACH DELETE n',
            {'uuid': uuid},
            op='merge_foreign_duplicate',
        )

        logger.info(
            'merge_foreign_duplicate: merged uuid=%s wrong=%s home=%s '
            'edges_recreated=%d',
            uuid, wrong_graph, home_graph, edges_recreated,
        )
        return MergeResult(
            uuid=uuid,
            wrong_graph=wrong_graph,
            home_graph=home_graph,
            unique_wrong_edge_uuids=frozenset(unique_wrong_edge_uuids),
            edges_recreated=edges_recreated,
            home_edge_count_before=len(home_edge_uuids),
            home_edge_count_after=len(home_edge_uuids_after),
        )
