"""Journaled Graphiti mutations: every in-process edge, episode and entity write, each journaled and announced on the shared event sink."""

from __future__ import annotations

import asyncio
import functools
import logging
import time
import uuid as uuid_mod
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from graphiti_core.errors import EdgeNotFoundError

from fused_memory.backends.edge_detail import EdgeUuidNotUniqueError
from fused_memory.backends.graphiti_client import (
    IdentityCaller,
    ReadCompleteness,
    read_all_valid_edges_checked,
    read_entity_nodes_checked,
)
from fused_memory.backends.identity_lock import IdentityLockOrder, IdentityLockReentry
from fused_memory.middleware.entity_mint_storm_escalator import (
    emit_entity_mint_storm_escalation,
)
from fused_memory.models.known_projects_remedy import KNOWN_PROJECTS_REMEDY
from fused_memory.models.reconciliation import (
    EventSource,
    EventType,
    ReconciliationEvent,
)
from fused_memory.recon_state.standing_decision_constants import (
    EXPIRY_REASON_MERGE,
    STATE_ACTIVE,
)
from fused_memory.reconciliation.standing_decision_writer import (
    expire_entity_standing_decision,
)
from fused_memory.services.agent_project_storm_counters import AgentProjectStormCounters
from fused_memory.services.entity_split import (
    EdgeMove,
    EdgeRejection,
    FailedMove,
    RejectedEdge,
    SplitDone,
    SplitRefused,
    plan_edge_move,
)
from fused_memory.services.journaled_ops import EventSink, journaled_backend_call, journaled_op
from fused_memory.utils.async_utils import gather_collect

if TYPE_CHECKING:
    from fused_memory.backends.graphiti_client import GraphitiBackend
    from fused_memory.config.schema import FusedMemoryConfig
    from fused_memory.recon_state.recon_ledger import ReconLedgerStore
    from fused_memory.services.write_journal import WriteJournal

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class RemoveEdgesResult:
    """How many edges a remove_edges call asked for, and how many existed and were removed."""

    requested: int
    removed: int


class GraphMutations:
    """The graph mutators: each journals one operation and reads only the collaborators it was built with."""

    def __init__(
        self,
        *,
        graphiti: GraphitiBackend,
        write_journal: WriteJournal,
        config: FusedMemoryConfig,
        known_projects: Mapping[str, str],
        events: EventSink,
        recon_ledger: ReconLedgerStore | None = None,
        mint_storm_clock: Callable[[], float] = time.time,
    ) -> None:
        """*config* is read live per call, so a reload that mutates it in place reaches every mutator."""
        self._graphiti = graphiti
        self._write_journal = write_journal
        self._config = config
        self._known_projects = known_projects
        self._events = events
        self._recon_ledger = recon_ledger
        # INV-4 storm escape for the minting MCP tools, ensure_entity_node
        # (task 4932) and split_entity (task 3010): entity_mint_storm_escalator.py::ENTITY_MINT_OPERATIONS,
        # keyed per `(agent_id, project_id)` for the same attribution reason as
        # the update_memory registry
        # (services/memory_mutations.py::MemoryMutations._mem0_update_storm_counters):
        # one agent's mints in another project cannot inflate the count filed
        # into this project's queue.
        # No escalator OBJECT beside it: `middleware/entity_mint_storm_escalator`
        # is a module FUNCTION taking project_root explicitly, so there is no
        # queue cache to own.
        self._entity_mint_storm_counters = AgentProjectStormCounters()
        # Warn-ONCE latch for a corrupt/absent `entity_mint.storm_*` leaf. The
        # corrupt-leaf branch of `_record_entity_mint` is reached on EVERY mint
        # (unlike the `_known_projects` miss beside it, which only fires at a
        # breach), so an unconditional WARN would put one line per mint in the
        # log and drown the operator it exists to reach. Cleared whenever the
        # leaves read back valid, so a green-tier hot reload that fixes and
        # later re-breaks them earns a second line.
        self._entity_mint_storm_config_warned = False
        # The burst alarm's 3600s window is exercised by advancing this clock, not by sleeping.
        self._mint_storm_clock = mint_storm_clock

    @property
    def entity_mint_storm_tracked_agents(self) -> frozenset[str]:
        """The ``agent_id`` labels holding an entity-mint storm window in any project.

        The window counts mints by every operation in
        ``middleware/entity_mint_storm_escalator.py::ENTITY_MINT_OPERATIONS``.

        The same bound as
        ``services/memory_mutations.py::MemoryMutations.mem0_update_storm_tracked_agents``,
        for the entity-mint burst alarm.
        """
        return self._entity_mint_storm_counters.tracked_agents

    @property
    def _journaled_op(self):
        """:func:`journaled_op` on this journal.

        Unannotated on purpose: pyright infers the partial's remaining
        signature, so every call site's keywords stay checked.
        """
        return functools.partial(journaled_op, self._write_journal)

    async def update_edge(
        self,
        edge_uuid: str,
        fact: str | None = None,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
        invalid_at: datetime | None = None,
        clear_invalid_at: bool = False,
    ) -> dict:
        """Update an existing Graphiti edge's fact text and/or invalidate it.

        At least one of ``fact``, ``invalid_at``, or ``clear_invalid_at`` must
        be supplied. Setting ``invalid_at`` marks the edge as superseded as of
        that moment (used by reconciliation to retire contradicted facts without
        destroying their audit trail). Setting ``clear_invalid_at=True`` resets
        ``invalid_at`` to ``None``, restoring the edge to active status.

        **Guard-2 verification (TOCTOU note):** when *fact* is supplied, a
        ``get_edge_text`` readback is performed after the save to confirm
        persistence. When *clear_invalid_at* is supplied, a separate
        ``get_edge_invalid_at`` readback confirms the edge was actually
        restored to active status — this is independent of the fact
        verdict, so a combined ``fact`` + ``clear_invalid_at`` call is
        ``verified`` only when *both* readbacks confirm. A pure
        ``invalid_at=<timestamp>`` supersede (no fact, no clear) is not
        readback-verified — it is the same targeted ``SET e.invalid_at``
        write the clear uses, only without a readback. There is a small
        TOCTOU window between each save and its readback — if a concurrent
        writer updates the same edge in that window (another reconciliation
        cycle, an interactive agent, or a retry) the readback may return a
        different value and ``verified`` will be ``False`` even though *our*
        save did persist.  This is a known false-negative mode; reconciliation
        is mostly single-writer per edge so it is rare in practice.
        Undercounting ``edges_updated`` (the conservative outcome) is safer
        than overcounting, so the behaviour is intentional.  Both readbacks
        (``get_edge_text`` and ``get_edge_invalid_at``) resolve their Cypher
        through the same per-``group_id`` graph object
        (``GraphitiBackend._graph_for``) that the backend's targeted
        ``invalid_at`` write uses, so read-after-write consistency for
        *our own* write is expected within that connection — the TOCTOU risk
        above is about a *different* writer racing us, not about our own
        write lagging its readback.
        """
        if fact is None and invalid_at is None and not clear_invalid_at:
            raise ValueError('update_edge requires fact, invalid_at, or clear_invalid_at to be set')

        params: dict[str, Any] = {'edge_uuid': edge_uuid}
        if fact is not None:
            # Truncated copy for journal/payload logging only.  The full fact
            # is passed to graphiti.update_edge and used for the Guard-2
            # readback comparison.  A verified=False journal entry will show
            # params['fact'] (truncated) as the 'expected' value — the actual
            # equality check was against the un-truncated string.
            params['fact'] = fact[:200]
        if invalid_at is not None:
            params['invalid_at'] = invalid_at.isoformat()
        if clear_invalid_at:
            params['clear_invalid_at'] = True

        async with self._journaled_op(
            'update_edge', params, source=_source, project_id=project_id,
            agent_id=agent_id, session_id=session_id, causation_id=causation_id,
        ) as op:
            result_data = await journaled_backend_call(
                self._write_journal,
                write_op_id=op.write_op_id,
                causation_id=causation_id,
                backend='graphiti',
                operation='update_edge',
                payload=params,
                coro=self._graphiti.update_edge(
                    edge_uuid, fact, group_id=project_id, invalid_at=invalid_at,
                    clear_invalid_at=clear_invalid_at,
                ),
            )
            result = {'status': 'updated', 'store': 'graphiti', **result_data}

            # Guard 2: post-write persistence verification.
            # Only when fact text was supplied — invalid_at-only updates have nothing to compare.
            if fact is not None:
                try:
                    _name, readback_fact = await self._graphiti.get_edge_text(
                        edge_uuid, group_id=project_id
                    )
                    result['verified'] = readback_fact == fact
                    if not result['verified']:
                        result['verification_error'] = (
                            f'Readback fact mismatch: expected {fact!r}, got {readback_fact!r}'
                        )
                except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
                    raise
                except Exception as e:
                    # Log unexpected exceptions (e.g. AttributeError from a future
                    # signature change) so they remain observable in logs even
                    # though we don't re-raise — the save succeeded and must be
                    # reported; only the verification signal is lost.
                    logger.exception(
                        'update_edge verification readback failed for edge %s',
                        edge_uuid,
                        exc_info=e,
                    )
                    result['verified'] = False
                    result['verification_error'] = f'{type(e).__name__}: {e}'
            else:
                # No fact supplied — nothing to compare yet. May be revised below
                # by the clear_invalid_at readback; a pure invalid_at=<timestamp>
                # supersede (no fact, no clear) stays trivially verified here.
                result['verified'] = True

            # Guard 2b: post-write clear_invalid_at verification, independent of
            # the fact verdict above. Combines via AND — a fact+clear call is
            # verified only when both readbacks confirm.
            if clear_invalid_at:
                try:
                    readback_invalid_at = await self._graphiti.get_edge_invalid_at(
                        edge_uuid, group_id=project_id
                    )
                    cleared = readback_invalid_at is None
                    result['verified'] = bool(result.get('verified', True)) and cleared
                    if not cleared:
                        error_msg = f'invalid_at not cleared: readback={readback_invalid_at!r}'
                        existing_error = result.get('verification_error')
                        result['verification_error'] = (
                            f'{existing_error}; {error_msg}' if existing_error else error_msg
                        )
                except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
                    raise
                except Exception as e:
                    logger.exception(
                        'update_edge clear_invalid_at verification readback failed for edge %s',
                        edge_uuid,
                        exc_info=e,
                    )
                    result['verified'] = False
                    error_msg = f'{type(e).__name__}: {e}'
                    existing_error = result.get('verification_error')
                    result['verification_error'] = (
                        f'{existing_error}; {error_msg}' if existing_error else error_msg
                    )
            op.result_summary = result

        await self._events.emit(ReconciliationEvent(
            id=str(uuid_mod.uuid4()),
            type=EventType.memory_updated,
            source=EventSource.agent,
            project_id=project_id,
            timestamp=datetime.now(UTC),
            payload={'edge_uuid': edge_uuid, 'store': 'graphiti'},
        ))

        return result

    async def reassign_edge(
        self,
        edge_uuid: str,
        new_endpoint_uuid: str,
        which_end: str,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
        *,
        expected_old_endpoint_uuid: str | None = None,
    ) -> dict:
        """Re-point one Graphiti edge's endpoint to a different Entity node, losslessly.

        Delegates to GraphitiBackend.reassign_edge(), which moves ONE end
        (``which_end='source'`` or ``'target'``) of the edge onto
        ``new_endpoint_uuid`` via an atomic uuid-preserving CREATE-new +
        DELETE-old, carrying every stored property by the relocation rule
        (``backends/relates_to_schema.py::relocation_set_clause``), then
        refreshes the two affected endpoint summaries. Journals the operation
        and emits a memory_updated event (mirroring update_edge).

        Args:
            edge_uuid: UUID of the RELATES_TO edge to reassign.
            new_endpoint_uuid: UUID of the Entity node the endpoint moves onto.
            which_end: Which end to move — ``'source'`` or ``'target'``.
            project_id: Project scope (graph key + journal logging).
            agent_id: Which agent is calling (optional).
            session_id: Session context (optional).
            causation_id: Reconciliation causation ID (optional).
            _source: Source label for the journal entry.
            expected_old_endpoint_uuid: Compare-and-swap guard passed to the
                backend: a real move whose end is another node raises
                ``EdgeEndpointChangedError`` before any write.

        Returns:
            ``{'status': 'reassigned', 'store': 'graphiti', **audit}`` where
            audit is the backend's dict (uuid, which_end, old/new/unchanged
            endpoint uuids, moved, refreshed_nodes).
        """
        params = {
            'edge_uuid': edge_uuid,
            'new_endpoint_uuid': new_endpoint_uuid,
            'which_end': which_end,
        }
        if expected_old_endpoint_uuid is not None:
            params['expected_old_endpoint_uuid'] = expected_old_endpoint_uuid
        async with self._journaled_op(
            'reassign_edge', params,
            source=_source, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id,
        ) as op:
            async with self._graphiti.bounded_identity_locks(
                [project_id], caller=IdentityCaller.INTERACTIVE,
            ):
                result = await self._graphiti.reassign_edge(
                    edge_uuid, new_endpoint_uuid, which_end=which_end, group_id=project_id,
                    expected_old_endpoint_uuid=expected_old_endpoint_uuid,
                )
            op.result_summary = result

        # Reached only on a SUCCESSFUL reassign (a backend failure re-raises
        # out of the journaled block above, never landing here). Emit the
        # memory_updated event ONLY when the edge actually moved: a no-op
        # reassign (moved=False — the new endpoint already equals the current
        # one) changed nothing in the graph, so emitting would trigger spurious
        # downstream reconciliation for an edge that did not change. The journal
        # still records the (successful) no-op call as an accurate audit trail.
        if result.get('moved'):
            await self._events.emit(ReconciliationEvent(
                id=str(uuid_mod.uuid4()),
                type=EventType.memory_updated,
                source=EventSource.agent,
                project_id=project_id,
                timestamp=datetime.now(UTC),
                payload={'edge_uuid': edge_uuid, 'store': 'graphiti'},
            ))

        return {'status': 'reassigned', 'store': 'graphiti', **result}

    async def ensure_entity_node(
        self,
        name: str,
        *,
        project_id: str,
        summary: str = '',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
    ) -> dict:
        """Resolve an Entity node by exact name, MINTING one if none exists.

        Composes three ``backends/graphiti_client.py::GraphitiBackend``
        primitives — ``bounded_identity_locks``, ``get_nodes_by_exact_name`` and
        ``_mint_entity_node`` — under the two guards an MCP-reachable mint needs
        and the backend deliberately does not carry.

        GUARD 1 — BOUNDED IDENTITY LOCK. The pre-read and the mint run under
        ``bounded_identity_locks`` as an INTERACTIVE caller, bounded by
        ``identity_lock.acquire_timeout_seconds``. On expiry ``IdentityLockBusy``
        propagates, journaled as a failed op, and the MCP layer renders it as a
        refusal. The mint makes an
        embedding round trip inside the lock, so its hold time matters too.

        GUARD 2 — EXACT-NAME PRE-READ under that lock, via the read-only
        ``get_nodes_by_exact_name``, in ``_resolve_or_mint``. It is the mint's
        ONLY identity read: on 0 matches it calls ``_mint_entity_node``, which has no resolve
        arm, so the irreversible >=2 COLLAPSE is unreachable from this tool by
        construction. The pre-read is therefore load-bearing — removing it
        would mint duplicates. 1 match short-circuits to a pure resolve with no
        backend write, and >=2 returns a structured refusal that merges NOTHING.

        The ambiguity refusal is a VALUE, not a raise, so an MCP caller gets the
        conflicting uuids an operator needs to adjudicate them.

        Args:
            name: The node name to resolve or mint. Callers are expected to have
                validated it with ``server/entity_mint_authz.py::validate_mint_name``;
                this layer does not re-parse it.
            project_id: Project scope (graph key, lock key, journal logging).
            summary: Optional summary for a newly minted node.
            agent_id: Which agent is calling (journal + storm attribution).
            session_id: Session context (optional).
            causation_id: Reconciliation causation ID (optional).
            _source: Source label for the journal entry.

        Returns:
            ``{'status': 'minted'|'resolved', 'store': 'graphiti', 'uuid': str,
            'minted': bool, 'name': str}`` on success, or
            ``{'status': 'refused', 'error': str, 'error_type': str, ...}`` on a
            refusal.

        Raises:
            IdentityLockBusy: the identity lock stayed held past the bound.
        """
        async with self._journaled_op(
            'ensure_entity_node', {'name': name, 'summary': summary},
            source=_source, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id,
        ) as op:
            async with self._graphiti.bounded_identity_locks(
                [project_id], caller=IdentityCaller.INTERACTIVE,
            ):
                result = await self._resolve_or_mint(name, project_id=project_id, summary=summary)
            if result['status'] == 'refused':
                op.fail(result['error_type'])
            op.result_summary = result

        # GUARD 7, the MINT branch only, and only once the lock is released. A
        # resolve created nothing and a refusal wrote nothing, so neither is
        # evidence of a mint storm.
        if result.get('minted'):
            await self._record_entity_mint(project_id, agent_id)

        return result

    async def _resolve_or_mint(self, name: str, *, project_id: str, summary: str) -> dict:
        """Resolve *name* to its one node, refuse on >=2, or mint it on 0; the caller holds the lock.

        GUARD 2 of ``ensure_entity_node``: the exact-name pre-read is the mint's
        ONLY identity read, so ``_mint_entity_node`` (which has no resolve arm)
        runs only after 0 matches were observed under the same hold, and the
        irreversible >=2 collapse is unreachable. >=2 returns a refusal value
        naming the conflicting uuids and merges nothing; 1 is a pure resolve
        with no write.

        Raises:
            RuntimeError: the caller does not hold *project_id*'s identity lock.
        """
        if not self._graphiti.identity_lock_held(project_id):
            raise RuntimeError(
                f'_resolve_or_mint: the identity lock of group {project_id!r} is not held; '
                'the exact-name pre-read and the mint must run under one hold'
            )
        existing = await self._graphiti.get_nodes_by_exact_name(name, group_id=project_id)
        if len(existing) >= 2:
            uuids = [n.get('uuid') for n in existing]
            return {
                'status': 'refused',
                'error_type': 'EntityMintAmbiguousName',
                'error': (
                    f'{len(existing)} Entity nodes already carry the name '
                    f'{name!r} in project {project_id!r}, so this tool '
                    'refuses to act. Collapsing them is irreversible and '
                    'is deliberately NOT done here — adjudicate the '
                    f'duplicates by hand. Conflicting uuids: {uuids!r}.'
                ),
                'name': name,
                'uuids': uuids,
            }
        if len(existing) == 1:
            # A pure resolve: no backend call, no write of any kind.
            return {
                'status': 'resolved',
                'store': 'graphiti',
                'uuid': existing[0].get('uuid'),
                'minted': False,
                'name': name,
            }
        # 0 matches observed under the lock we hold: the primitive's precondition.
        uuid = await self._graphiti._mint_entity_node(name, group_id=project_id, summary=summary)
        return {
            'status': 'minted',
            'store': 'graphiti',
            'uuid': uuid,
            'minted': True,
            'name': name,
        }

    async def split_entity(
        self,
        entity_uuid: str,
        new_name: str,
        edge_uuids: Iterable[str],
        *,
        project_id: str,
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
    ) -> dict:
        """Mint *new_name* and move *entity_uuid*'s end of each listed edge onto it, losslessly.

        One journaled ``split_entity`` op. The project's identity lock is held
        once, here, across three phases, so a refusal writes nothing and no
        other identity writer interleaves:

        1. Read every requested edge (deduplicated, first-seen order) and
           classify it with ``entity_split.py::plan_edge_move``. Any rejection
           (not_found, uuid_not_unique, not_incident, self_loop) refuses the
           whole split as ``SplitEntityInvalidEdges``, listing them all.
        2. Resolve or mint *new_name* through ``_resolve_or_mint``. A name that
           already resolves is refused (``SplitEntityNameExists``): a split
           always mints, and moving edges onto an existing node is
           reassign_edge's job. An ambiguous name passes the mint refusal on.
        3. Move each edge with the BACKEND reassign_edge, guarded by
           ``expected_old_endpoint_uuid=entity_uuid``. Inside the hold only
           lock-free backend primitives run; the locking GraphMutations
           wrappers would raise IdentityLockReentry, which (like
           IdentityLockOrder) escapes the split rather than being contained,
           because it is a code defect. A failed move is
           contained: the outcome is 'partial', journaled as
           ``SplitEntityPartial``, and ``failed_edges`` says what to finish
           with reassign_edge. Each move refreshes the summaries of the node
           the edge left and the node it joined.

        Returns:
            ``entity_split.py::SplitDone.to_dict`` or ``SplitRefused.to_dict``.

        Raises:
            ValueError: *edge_uuids* is empty; nothing is locked, read or journaled.
            IdentityLockBusy: the identity lock stayed held past the bound.
            IdentityLockReentry, IdentityLockOrder: a move took an identity
                lock; journaled as a failed op, never reported as 'partial'.
        """
        requested = list(dict.fromkeys(edge_uuids))
        if not requested:
            raise ValueError('split_entity: edge_uuids must name at least one edge')
        async with self._journaled_op(
            'split_entity',
            {'entity_uuid': entity_uuid, 'new_name': new_name, 'edge_uuids': requested},
            source=_source, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id,
        ) as op:
            async with self._graphiti.bounded_identity_locks(
                [project_id], caller=IdentityCaller.INTERACTIVE,
            ):
                outcome = await self._split_under_lock(
                    entity_uuid, new_name, requested, project_id=project_id,
                )
            op.result_summary = outcome.to_dict()
            if isinstance(outcome, SplitRefused):
                op.fail(outcome.error_type)
            elif outcome.failed:
                op.fail('SplitEntityPartial')

        # The lock is released: as in ensure_entity_node (guard 7) and
        # reassign_edge, the storm count and the event pushes run outside it.
        # Only a mint is counted, and only an edge that moved is announced.
        if isinstance(outcome, SplitDone):
            await self._record_entity_mint(project_id, agent_id)
            for move in outcome.moved:
                await self._events.emit(ReconciliationEvent(
                    id=str(uuid_mod.uuid4()),
                    type=EventType.memory_updated,
                    source=EventSource.agent,
                    project_id=project_id,
                    timestamp=datetime.now(UTC),
                    payload={'edge_uuid': move.edge_uuid, 'store': 'graphiti'},
                ))
        return outcome.to_dict()

    async def _split_under_lock(
        self, entity_uuid: str, new_name: str, edge_uuids: list[str], *, project_id: str,
    ) -> SplitDone | SplitRefused:
        """``split_entity``'s three phases; the caller holds *project_id*'s identity lock."""
        moves: list[EdgeMove] = []
        rejected: list[RejectedEdge] = []
        for edge_uuid in edge_uuids:
            try:
                detail = await self._graphiti.get_edge_detail(edge_uuid, group_id=project_id)
            except EdgeNotFoundError:
                rejected.append(RejectedEdge(edge_uuid, EdgeRejection.NOT_FOUND))
                continue
            except EdgeUuidNotUniqueError:
                rejected.append(RejectedEdge(edge_uuid, EdgeRejection.UUID_NOT_UNIQUE))
                continue
            planned = plan_edge_move(entity_uuid, detail)
            if isinstance(planned, RejectedEdge):
                rejected.append(planned)
            else:
                moves.append(planned)
        if rejected:
            return SplitRefused(
                'SplitEntityInvalidEdges',
                f'{len(rejected)} of {len(edge_uuids)} edges cannot be moved off entity '
                f'{entity_uuid}; nothing was written',
                {'invalid_edges': [r.to_dict() for r in rejected]},
            )

        minted = await self._resolve_or_mint(new_name, project_id=project_id, summary='')
        if minted['status'] == 'resolved':
            return SplitRefused(
                'SplitEntityNameExists',
                f'an Entity node named {new_name!r} already exists ({minted["uuid"]}); a split '
                'always mints a new node, so move edges onto an existing node with reassign_edge',
                {'name': new_name, 'existing_uuid': minted['uuid']},
            )
        if minted['status'] == 'refused':
            details = {k: v for k, v in minted.items() if k not in ('status', 'error', 'error_type')}
            return SplitRefused(minted['error_type'], minted['error'], details)

        new_uuid = minted['uuid']
        moved: list[EdgeMove] = []
        failed: list[FailedMove] = []
        for move in moves:
            try:
                await self._graphiti.reassign_edge(
                    move.edge_uuid, new_uuid, which_end=move.which_end, group_id=project_id,
                    expected_old_endpoint_uuid=entity_uuid,
                )
            except (IdentityLockReentry, IdentityLockOrder):
                # A lock-discipline bug, not a failed move: let it fail the split loudly.
                raise
            except Exception as exc:  # contained: the caller finishes it with reassign_edge
                logger.warning(
                    'split_entity: moving edge %s off %s failed: %s',
                    move.edge_uuid, entity_uuid, exc,
                )
                failed.append(FailedMove(move.edge_uuid, move.which_end, type(exc).__name__, str(exc)))
            else:
                moved.append(move)
        return SplitDone(entity_uuid, new_uuid, new_name, tuple(moved), tuple(failed))

    async def _record_entity_mint(
        self, project_id: str, agent_id: str | None,
    ) -> None:
        """Count one MINT; escalate on a burst (INV-4, guard 7).

        Post-write and never blocking: this is a monitoring alarm, not a rate
        limiter. Crossing the threshold must not reject the mint that crossed
        it, or a legitimate large repair batch would fail mid-run over its own
        success count — precisely when the batch is going well.

        Counts the MINT branch ONLY. A resolve makes no backend call at all and
        the two refusals write nothing, so counting them would measure tool
        TRAFFIC while the operator question is how many new nodes entered the
        identity graph. Nothing sweeps orphan minted nodes, which is what makes
        that the load-bearing number.

        Called AFTER the identity lock is released, and the emit is dispatched
        through ``asyncio.to_thread`` because ``EscalationQueue.submit`` is a
        synchronous filesystem write — holding the lock across it would extend
        exactly the hold time the bounded acquire in ``ensure_entity_node``
        exists to bound, and would stall the event loop besides.

        One counter per ``(agent_id, project_id)``. Two independently-busy
        agents cannot sum into a false alarm, and one agent's mints in another
        project cannot inflate the count filed into this project's queue, so
        the number is reproducible from this project's own journal rows for
        the operations in
        ``middleware/entity_mint_storm_escalator.py::ENTITY_MINT_OPERATIONS``
        (each caller journals one of them). Recon stage ids
        (``recon-stage-<stage>``) are project-independent, which is why the
        project is part of the key. The threshold and window are read LIVE off
        the shared config and passed INTO ``record()`` per call — captured
        once, they would make both green-tier leaves restart-only in disguise.
        """
        label = agent_id or '<unattributed>'
        cfg = getattr(self._config, 'entity_mint', None)
        threshold = getattr(cfg, 'storm_threshold', None)
        window_seconds = getattr(cfg, 'storm_window_seconds', None)
        if not isinstance(threshold, int) or isinstance(threshold, bool) \
                or not isinstance(window_seconds, int | float) \
                or isinstance(window_seconds, bool):
            # A corrupt or absent config leaf costs the ALARM, never the mint
            # that already landed — but it says so. Returning silently here
            # would disable the only signal a mint loop produces and tell
            # nobody, which is the same silent-degradation shape this alarm
            # exists to rule out; an operator who mistypes a leaf would lose
            # the alarm and never learn it. Deliberately LOUDER than the
            # services/memory_mutations.py::MemoryMutations._record_content_amend
            # branch this otherwise mirrors, and in
            # the same shape as the `_known_projects` miss below: name the
            # offending leaf, carry its value, say what it costs, and say that
            # minting continues.
            if not self._entity_mint_storm_config_warned:
                self._entity_mint_storm_config_warned = True
                logger.warning(
                    'entity mint storm alarm DISABLED by a malformed config '
                    'leaf: entity_mint.storm_threshold=%r (want a non-bool '
                    'int), entity_mint.storm_window_seconds=%r (want a '
                    'non-bool int/float). No mint burst can be escalated '
                    'until this is fixed; minting continues meanwhile. Both '
                    'leaves are green-tier, so reload_config repairs this '
                    'with no restart. Logged once per contiguous run of bad '
                    'config, not once per mint.',
                    threshold, window_seconds,
                )
            return
        self._entity_mint_storm_config_warned = False

        # agent_id is caller-supplied and unbounded; KeyedStormCounters sweeps
        # the dormant ones on every record.
        storm = self._entity_mint_storm_counters.record(
            label,
            project_id,
            threshold=threshold,
            window_seconds=float(window_seconds),
            now=self._mint_storm_clock(),
        )
        if storm is None:
            return

        # PROJECT ROOT resolution has NO FALLBACK. graphiti's ``group_id`` IS
        # the ``project_id``, so ``_known_projects`` is the correct and only
        # answer. Falling back to ``config.taskmaster.project_root`` is
        # forbidden: it defaults to ``'.'``, so the fallback files into the
        # server's cwd, where no operator watches, and reports success doing it
        # — a silent misfile is strictly worse than a logged refusal, because it
        # also destroys the evidence that the alarm ever fired.
        project_root = self._known_projects.get(project_id)
        if not project_root:
            logger.warning(
                'entity mint storm from agent_id=%r in project_id=%r '
                '(count=%s, threshold=%s, window_seconds=%s) could NOT be '
                'escalated: the project is absent from `_known_projects`, so '
                'no project queue can be resolved. %s to restore this alarm. '
                'Minting continues.',
                label, project_id, storm['count'], storm['threshold'],
                storm['window_seconds'], KNOWN_PROJECTS_REMEDY,
            )
            return

        # Never let the alarm's own failure reach the caller: the mint already
        # landed, and turning a completed mint into an exception would be
        # strictly worse than losing the signal. The escalator is itself
        # never-raise; this is the belt to its braces.
        try:
            await asyncio.to_thread(
                emit_entity_mint_storm_escalation,
                project_root,
                project_id=project_id,
                agent_id=label,
                count=storm['count'],
                threshold=storm['threshold'],
                window_seconds=storm['window_seconds'],
            )
        except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
            raise
        except Exception:
            logger.exception(
                'entity mint storm escalation failed for agent %r in project %r '
                '(count=%s); the mint itself succeeded',
                label, project_id, storm['count'],
            )

    async def delete_episode(
        self,
        episode_id: str,
        project_id: str = 'main',
        cascade: bool = True,
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
    ) -> dict:
        """Delete a Graphiti episode's node; no cascade is applied, whatever *cascade* asks.

        The entities and RELATES_TO edges extracted from it survive and keep
        citing its uuid in ``r.episodes``. The cascade policy is human-gated:
        docs/dangling-episode-refs-sweep-2026-12/investigation.md.
        """
        async with self._journaled_op(
            'delete_episode', {'episode_id': episode_id, 'cascade': cascade},
            source=_source, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id,
        ) as op:
            await journaled_backend_call(
                self._write_journal,
                write_op_id=op.write_op_id,
                causation_id=causation_id,
                backend='graphiti',
                operation='remove_episode',
                payload={'episode_id': episode_id},
                coro=self._graphiti.remove_episode(episode_id, group_id=project_id),
            )
            result = {
                'status': 'deleted', 'episode_id': episode_id,
                'cascade_requested': cascade, 'cascade_applied': False,
            }
            op.result_summary = result

        return result

    async def redact_episode_content(
        self,
        episode_uuid: str,
        new_content: str,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
    ) -> dict:
        """Replace one Graphiti episode's raw content in place, preserving its edges.

        The non-destructive counterpart to ``delete_episode`` for an episode
        whose text carries a leaked serialized tool-call fragment (task 3083).
        ``delete_episode`` would orphan its extracted edges' provenance, so the
        leak is neutralised in the raw text and the extracted knowledge is left alone.

        See ``GraphitiBackend.redact_episode_content`` for the full rationale
        and for the loud refusals (blank replacement, or a replacement that
        still carries a leak, or an absent episode uuid).

        Returns:
            ``{status, store, uuid, old_content, new_content}``.
        """
        # Truncated copies for the journal only — the full strings are
        # returned to the caller for audit.
        params = {'episode_uuid': episode_uuid, 'new_content': new_content[:200]}
        async with self._journaled_op(
            'redact_episode_content', params, source=_source, project_id=project_id,
            agent_id=agent_id, session_id=session_id, causation_id=causation_id,
        ) as op:
            result_data = await journaled_backend_call(
                self._write_journal,
                write_op_id=op.write_op_id,
                causation_id=causation_id,
                backend='graphiti',
                operation='redact_episode_content',
                payload={'episode_uuid': episode_uuid},
                coro=self._graphiti.redact_episode_content(
                    episode_uuid, group_id=project_id, new_content=new_content,
                ),
            )
            op.result_summary = {'status': 'redacted'}

        return {
            'status': 'redacted',
            'store': 'graphiti',
            **(result_data or {}),
        }

    async def refresh_entity_summary(
        self,
        entity_uuid: str | None = None,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
        entity_name: str | None = None,
    ) -> dict:
        """Regenerate a Graphiti entity node's summary from its valid edges.

        Accepts either *entity_uuid* (canonical identifier) or *entity_name*
        (resolved via an exact name lookup).  When both are supplied, entity_uuid
        takes precedence.  Raises ValueError if neither is provided.

        Delegates to GraphitiBackend.refresh_entity_summary(), which queries
        remaining valid edges, deduplicates their facts, and writes back a
        clean summary. Logs the operation via write journal if available.

        Args:
            entity_uuid: UUID of the Entity node to refresh (optional when entity_name is given).
            entity_name: Exact entity name to resolve to a UUID (optional when entity_uuid is given).
            project_id: Project scope (for journal logging).
            agent_id: Which agent is calling (optional).
            session_id: Session context (optional).
            causation_id: Reconciliation causation ID (optional).
            _source: Source label for journal entry.

        Returns:
            Dict from backend: {uuid, name, old_summary, new_summary, edge_count}.

        Raises:
            ValueError: if neither entity_uuid nor entity_name is provided.
        """
        if entity_uuid is None and entity_name is None:
            raise ValueError('Either entity_uuid or entity_name must be provided')

        # Resolve entity_name → UUID when UUID is not directly supplied
        if entity_uuid is None:
            assert entity_name is not None  # guaranteed by the ValueError check above
            entity_uuid = await self._graphiti.resolve_entity_by_name(
                entity_name, group_id=project_id
            )

        journal_params: dict = {'entity_uuid': entity_uuid}
        if entity_name is not None:
            journal_params['entity_name'] = entity_name
        async with self._journaled_op(
            'refresh_entity_summary', journal_params,
            source=_source, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id,
        ) as op:
            result = await self._graphiti.refresh_entity_summary(entity_uuid, group_id=project_id)
            op.result_summary = result

        return result

    async def set_entity_summary(
        self,
        entity_uuid: str | None = None,
        summary: str | None = None,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
        entity_name: str | None = None,
    ) -> dict:
        """Overwrite a Graphiti entity node's summary with explicit text, verbatim.

        Unlike refresh_entity_summary (which regenerates the summary from the
        entity's currently-valid edges), this writes *summary* exactly as given —
        it never reads or derives from edges. An empty string clears the summary
        entirely. This is the operator/reconciliation escape hatch for stale
        narrative text that edge-derived regeneration cannot remove.

        Accepts either *entity_uuid* (canonical identifier) or *entity_name*
        (resolved via an exact name lookup). When both are supplied, entity_uuid
        takes precedence. Raises ValueError if neither is provided, or if
        summary is not provided.

        Args:
            entity_uuid: UUID of the Entity node to overwrite (optional when entity_name is given).
            summary: Exact text to write as the new summary. May be '' to clear.
            entity_name: Exact entity name to resolve to a UUID (optional when entity_uuid is given).
            project_id: Project scope (for journal logging).
            agent_id: Which agent is calling (optional).
            session_id: Session context (optional).
            causation_id: Reconciliation causation ID (optional).
            _source: Source label for journal entry.

        Returns:
            Dict from backend: {uuid, name, old_summary, new_summary}.

        Raises:
            ValueError: if summary is None, or if neither entity_uuid nor entity_name is provided.
        """
        if summary is None:
            raise ValueError('summary must be provided')
        if entity_uuid is None and entity_name is None:
            raise ValueError('Either entity_uuid or entity_name must be provided')

        # Resolve entity_name → UUID when UUID is not directly supplied
        if entity_uuid is None:
            assert entity_name is not None  # guaranteed by the ValueError check above
            entity_uuid = await self._graphiti.resolve_entity_by_name(
                entity_name, group_id=project_id
            )

        journal_params: dict = {'entity_uuid': entity_uuid}
        if entity_name is not None:
            journal_params['entity_name'] = entity_name
        async with self._journaled_op(
            'set_entity_summary', journal_params,
            source=_source, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id,
        ) as op:
            result = await self._graphiti.set_entity_summary(entity_uuid, summary, group_id=project_id)
            op.result_summary = result

        return result

    async def rename_entity(
        self,
        new_name: str | None = None,
        entity_uuid: str | None = None,
        entity_name: str | None = None,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
    ) -> dict:
        """Rename a Graphiti entity node to *new_name*, verbatim.

        Operator-facing escape hatch that corrects a mis-cased/mis-pluralized
        task-entity node name (e.g. 'task 132' -> 'Task 132') minted by
        graphiti-core's LLM entity extraction, for pre-existing bad nodes an
        episode may never re-touch (task 2110). Mirrors set_entity_summary's
        identifier-resolution, validation, and journal-logging contract.

        Accepts either *entity_uuid* (canonical identifier) or *entity_name*
        (resolved via an exact name lookup). When both are supplied, entity_uuid
        takes precedence. Raises ValueError if neither is provided, or if
        new_name is not provided or is empty.

        Args:
            new_name: Exact new name to write. Must be non-empty.
            entity_uuid: UUID of the Entity node to rename (optional when entity_name is given).
            entity_name: Exact entity name to resolve to a UUID (optional when entity_uuid is given).
            project_id: Project scope (for journal logging and group_id).
            agent_id: Which agent is calling (optional).
            session_id: Session context (optional).
            causation_id: Reconciliation causation ID (optional).
            _source: Source label for journal entry.

        Returns:
            Dict from backend: {uuid, old_name, new_name}.

        Raises:
            ValueError: if new_name is None/empty, or if neither entity_uuid nor
                        entity_name is provided.
        """
        if not new_name:
            raise ValueError('new_name must be provided')
        if entity_uuid is None and entity_name is None:
            raise ValueError('Either entity_uuid or entity_name must be provided')

        # Resolve entity_name → UUID when UUID is not directly supplied
        if entity_uuid is None:
            assert entity_name is not None  # guaranteed by the ValueError check above
            entity_uuid = await self._graphiti.resolve_entity_by_name(
                entity_name, group_id=project_id
            )

        journal_params: dict = {'entity_uuid': entity_uuid, 'new_name': new_name}
        if entity_name is not None:
            journal_params['entity_name'] = entity_name
        async with self._journaled_op(
            'rename_entity', journal_params,
            source=_source, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id,
        ) as op:
            async with self._graphiti.bounded_identity_locks(
                [project_id], caller=IdentityCaller.INTERACTIVE,
            ):
                result = await self._graphiti.rename_entity_node(
                    entity_uuid, new_name, group_id=project_id,
                )
            op.result_summary = result

        return result

    async def rebuild_entity_summaries(
        self,
        project_id: str = 'main',
        force: bool = False,
        dry_run: bool = False,
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
        entity_uuids: list[str] | None = None,
    ) -> dict:
        """Batch-rebuild Entity node summaries from their current valid edges.

        Orchestrates the rebuild pipeline:
        1. Target selection — entity_uuids (targeted, bypasses detection) takes
           precedence over detect_stale_with_edges (force=False) or the
           whole node read (force=True).
        2. Fan-out — asyncio.Semaphore(20) + gather_collect (fused_memory.utils.async_utils)
           calling graphiti.rebuild_entity_from_edges for each target.
        3. Error accumulation — two-tier: gather_collect's Pass 1 (cancellation
           propagation) then per-entity dict accumulation (Pass 2).

        Logs the operation via write journal if available.

        Args:
            project_id: Project scope (determines FalkorDB graph).
            force: Rebuild every entity regardless of staleness.
            dry_run: Detect stale entities but do not write any summaries.
            agent_id: Which agent is calling (optional).
            session_id: Session context (optional).
            causation_id: Reconciliation causation ID (optional).
            _source: Source label for journal entry.
            entity_uuids: When provided (non-empty), force-regenerate exactly
                these entities from their currently-valid edges, bypassing
                staleness detection entirely (takes precedence over force).

        Returns:
            Dict with keys: total_entities, stale_entities, rebuilt, skipped,
            errors, details, and the tri-state read completeness
            entities_complete / entities_incomplete_kind / edges_complete /
            edges_incomplete_kind.  True: the read was proven complete.
            False: it was observed incomplete; the rebuild proceeded on what
            was fetched and the policy warned.  None: no verdict for that
            read on this path, because the read was not issued.  The
            force=False dry_run probe issues no whole-graph edge read, so its
            edges_* are None and its entities_* carry the probe's node-read
            verdict.  Gate on ``is True``.  The raise/warn split is
            fused-memory/src/fused_memory/backends/graphiti_client.py::apply_incompleteness_policy.
        """
        async with self._journaled_op(
            'rebuild_entity_summaries', {'force': force, 'dry_run': dry_run, 'entity_uuids': entity_uuids},
            source=_source, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id,
        ) as op:
            # --- Target selection ---
            targets: list[dict] = []
            all_edges: dict[str, list] = {}
            total_entities: int = 0
            not_found_details: list[dict] = []
            entities_completeness: ReadCompleteness | None = None
            edges_completeness: ReadCompleteness | None = None

            if entity_uuids is not None and len(entity_uuids) > 0:
                requested = list(dict.fromkeys(entity_uuids))  # dedupe, preserve order
                all_entities, entities_completeness = await read_entity_nodes_checked(
                    self._graphiti, group_id=project_id, log=logger
                )
                by_uuid = {e['uuid']: e for e in all_entities}
                targets = [
                    {'uuid': u, 'name': by_uuid[u]['name'], 'old_summary': by_uuid[u]['summary']}
                    for u in requested
                    if u in by_uuid
                ]
                not_found_details = [
                    {'uuid': u, 'name': None, 'status': 'not_found'}
                    for u in requested
                    if u not in by_uuid
                ]
                total_entities = len(targets)
                if not dry_run:
                    all_edges, edges_completeness = await read_all_valid_edges_checked(
                        self._graphiti, group_id=project_id, log=logger
                    )
            elif entity_uuids is not None:
                # entity_uuids == [] — explicit zero-count no-op, no backend calls.
                pass
            elif force:
                all_entities, entities_completeness = await read_entity_nodes_checked(
                    self._graphiti, group_id=project_id, log=logger
                )
                targets = [
                    {'uuid': e['uuid'], 'name': e['name'], 'old_summary': e['summary']}
                    for e in all_entities
                ]
                total_entities = len(all_entities)
                if not dry_run:
                    all_edges, edges_completeness = await read_all_valid_edges_checked(
                        self._graphiti, group_id=project_id, log=logger
                    )
            else:
                if dry_run:
                    probe = await self._graphiti.detect_stale_dry_run(
                        group_id=project_id, log=logger
                    )
                    stale = probe.stale
                    total_entities = probe.total_count
                    entities_completeness = probe.entities_completeness
                else:
                    detect_result = await self._graphiti.detect_stale_with_edges(
                        group_id=project_id, log=logger
                    )
                    stale = detect_result.stale
                    all_edges = detect_result.all_edges
                    total_entities = detect_result.total_count
                    entities_completeness = detect_result.entities_completeness
                    edges_completeness = detect_result.edges_completeness
                targets = [
                    {'uuid': s['uuid'], 'name': s['name'], 'old_summary': s['summary']}
                    for s in stale
                ]

            stale_entities = len(targets)
            rebuilt = 0
            skipped = 0
            errors = 0
            details: list[dict] = []

            if dry_run:
                skipped = stale_entities
                for t in targets:
                    details.append({
                        'uuid': t['uuid'],
                        'name': t['name'],
                        'status': 'skipped_dry_run',
                    })
            else:
                sem = asyncio.Semaphore(20)

                async def _rebuild_one(t: dict) -> dict:
                    async with sem:
                        edges = all_edges.get(t['uuid'], [])
                        return await self._graphiti.rebuild_entity_from_edges(
                            t['uuid'], t['name'], edges,
                            group_id=project_id,
                            old_summary=t['old_summary'],
                        )

                # Pass 1: propagate CancelledError before per-entity accumulation.
                try:
                    gather_results = await gather_collect(_rebuild_one(t) for t in targets)
                except BaseException as e:
                    if not isinstance(e, Exception):
                        logger.warning(
                            'rebuild_entity_summaries: cancellation signal received '
                            'group=%s rebuilt_so_far=%d errors_so_far=%d; propagating',
                            project_id, rebuilt, errors,
                        )
                    raise

                # Pass 2: per-entity accumulation.
                for t, r in zip(targets, gather_results, strict=True):
                    if isinstance(r, Exception):
                        errors += 1
                        logger.error(
                            'rebuild_entity_summaries: failed to rebuild node=%s name=%r: %s',
                            t['uuid'], t['name'], r,
                        )
                        details.append({
                            'uuid': t['uuid'],
                            'name': t['name'],
                            'status': 'error',
                            'error': str(r),
                        })
                    else:
                        if not isinstance(r, dict):
                            raise TypeError(
                                f'rebuild_entity_summaries: rebuild_entity_from_edges returned '
                                f'unexpected type {type(r).__name__!r} for node={t["uuid"]} '
                                f'name={t["name"]!r}'
                            )
                        rebuilt += 1
                        details.append({
                            'uuid': t['uuid'],
                            'name': t['name'],
                            'status': 'rebuilt',
                            'old_summary': r.get('old_summary', ''),
                            'new_summary': r.get('new_summary', ''),
                            'edge_count': r.get('edge_count', 0),
                        })

            # Requested UUIDs absent from the graph are reported alongside the
            # rebuilt/skipped/error details in both dry_run and write modes,
            # without affecting rebuilt/skipped/errors counts.
            details.extend(not_found_details)

            completeness = {
                **ReadCompleteness.result_keys('entities', entities_completeness),
                **ReadCompleteness.result_keys('edges', edges_completeness),
            }
            logger.info(
                'rebuild_entity_summaries: group=%s total=%d stale=%d rebuilt=%d '
                'skipped=%d errors=%d dry_run=%s force=%s entities_complete=%s '
                'edges_complete=%s',
                project_id, total_entities, stale_entities, rebuilt, skipped, errors,
                dry_run, force, completeness['entities_complete'],
                completeness['edges_complete'],
            )
            result = {
                'total_entities': total_entities,
                'stale_entities': stale_entities,
                'rebuilt': rebuilt,
                'skipped': skipped,
                'errors': errors,
                'details': details,
                **completeness,
            }
            op.result_summary = {
                key: result[key]
                for key in (
                    'total_entities', 'stale_entities', 'rebuilt', 'skipped', 'errors',
                    'entities_complete', 'edges_complete',
                )
            }

        return result

    async def merge_entities(
        self,
        deprecated_uuid: str,
        surviving_uuid: str,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
    ) -> dict:
        """Merge two Graphiti entity nodes by redirecting edges and deleting the deprecated.

        Delegates to GraphitiBackend.merge_entities(), which validates both nodes,
        redirects all RELATES_TO edges AND relocates Episodic MENTIONS provenance
        from the deprecated node onto the surviving node, deletes the deprecated
        node, and refreshes the surviving node's summary.
        Logs the operation via write journal if available.

        Args:
            deprecated_uuid: UUID of the entity node to be deleted.
            surviving_uuid: UUID of the entity node that absorbs the edges.
            project_id: Project scope (for journal logging).
            agent_id: Which agent is calling (optional).
            session_id: Session context (optional).
            causation_id: Reconciliation causation ID (optional).
            _source: Source label for journal entry.

        Returns:
            Audit dict from backend: {surviving_uuid, surviving_name, deprecated_uuid,
            deprecated_name, deprecated_summary, edges_redirected,
            mentions_redirected, residual_relationships_destroyed,
            duplicate_edges_removed, surviving_summary}.

            This dict is exactly what the journaled op persists as
            `result_summary` below, so the merge's provenance record — including
            the deprecated node's summary text, which nothing else preserves — is
            durable in the write journal and not only in the backend's log line.
        """
        async with self._journaled_op(
            'merge_entities', {'deprecated_uuid': deprecated_uuid, 'surviving_uuid': surviving_uuid},
            source=_source, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id,
        ) as op:
            async with self._graphiti.bounded_identity_locks(
                [project_id], caller=IdentityCaller.INTERACTIVE,
            ):
                result = await self._graphiti.merge_entities(
                    deprecated_uuid, surviving_uuid, group_id=project_id,
                )
            op.result_summary = result

        # ζ (task 2899) — best-effort standing-decision invalidation. Reached
        # only on a SUCCESSFUL merge (a backend failure re-raises out of the
        # journaled block above, never landing here). The post-merge entity is a new
        # subject, so any ACTIVE decision on either merged uuid no longer
        # applies and is flipped to expired/merge. merge_entities is the
        # authoritative operation; this secondary consequence must NEVER break
        # it — a hook failure is logged and swallowed (the row simply stays
        # ACTIVE, caught later by TTL or the growth sweep).
        try:
            await self._expire_standing_decisions_for_merge(
                project_id, deprecated_uuid, surviving_uuid
            )
        except Exception as hook_exc:
            logger.warning(
                'merge_entities: standing-decision invalidation hook failed for '
                'deprecated=%s surviving=%s project_id=%s (merge already '
                'committed; row left ACTIVE for TTL/growth sweep): %s',
                deprecated_uuid,
                surviving_uuid,
                project_id,
                hook_exc,
            )

        return result

    async def _expire_standing_decisions_for_merge(
        self,
        project_id: str,
        deprecated_uuid: str,
        surviving_uuid: str,
    ) -> int:
        """Expire ACTIVE ``entity_standing_decision`` rows on EITHER merged uuid.

        ζ's ``merge_entities`` invalidation hook (task 2899). A merge fuses two
        entity nodes into one new subject, so a prior "this class of complaint
        about entity X was dismissed" decision on either the deprecated or the
        surviving uuid no longer applies — re-deriving the complaint once
        against the merged entity is correct (PRD §Staleness; also the first fix
        for the dangling-uuid hazard, research fact 9).

        Enumerates ACTIVE standing rows via ``list_entity_standing_decisions``
        (state=active) and filters to those whose ``entity_uuid`` is one of the
        two merged uuids, flipping each through the single-source
        :func:`~fused_memory.reconciliation.standing_decision_writer.expire_entity_standing_decision`
        primitive with ``reason='merge'``. List+filter is used (NOT
        ``get_active_entity_standing_decision``, which raises on >1 active
        grounds for one entity) so this stays robust to the future
        multiple-active-grounds-per-entity case.

        Returns the number of rows expired. An unwired ledger
        (``self._recon_ledger is None``) is a no-op returning ``0`` (did-not-run,
        never a spurious miss) — matching the ledger-None-returns-0 convention
        of the ζ growth sweep and the writer's guard.
        """
        ledger = self._recon_ledger
        if ledger is None:
            return 0
        rows = await ledger.list_entity_standing_decisions(project_id, state=STATE_ACTIVE)
        merged_uuids = {deprecated_uuid, surviving_uuid}
        expired = 0
        for row in rows:
            if row.entity_uuid not in merged_uuids:
                continue
            # Per-row fail-safe: a single malformed row (e.g. a payload missing
            # edge_count_at_decision, which the flip helper reads directly) must
            # NOT block the sibling merged uuid's flip. Leave the bad row ACTIVE
            # (re-caught later by TTL or the growth sweep) and continue — the
            # same per-row guard _sweep_entity_standing_decision_growth uses.
            try:
                await expire_entity_standing_decision(
                    ledger, row, reason=EXPIRY_REASON_MERGE
                )
                expired += 1
            except Exception:
                logger.warning(
                    '_expire_standing_decisions_for_merge: flip to expired/merge '
                    'failed for entity_uuid=%s project_id=%s (left active for '
                    'TTL/growth sweep)',
                    row.entity_uuid,
                    project_id,
                    exc_info=True,
                )
        return expired

    async def delete_entity(
        self,
        entity_uuid: str,
        project_id: str = 'main',
        force: bool = False,
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
    ) -> dict:
        """Delete a Graphiti entity node by UUID, refreshing connected neighbours.

        Delegates to GraphitiBackend.delete_entity(), which validates the node
        exists, guards against accidental deletion of nodes with active edges
        (unless force=True), collects neighbours before deletion, performs
        DETACH DELETE, then refreshes each neighbour's summary.
        Logs the operation via write journal if available.

        Args:
            entity_uuid: UUID of the entity node to delete.
            project_id: Project scope (for Graphiti group_id and journal logging).
            force: When True, bypass the active-edges guard.
            agent_id: Which agent is calling (optional).
            session_id: Session context (optional).
            causation_id: Reconciliation causation ID (optional).
            _source: Source label for journal entry.

        Returns:
            Audit dict from backend: {deleted_uuid, deleted_name, active_edge_count,
            forced, connected_refreshed}.

        Raises:
            NodeNotFoundError: if the entity does not exist.
            ActiveEdgesError: if the node has valid active edges and force=False.
        """
        async with self._journaled_op(
            'delete_entity', {'entity_uuid': entity_uuid, 'force': force},
            source=_source, project_id=project_id, agent_id=agent_id,
            session_id=session_id, causation_id=causation_id,
        ) as op:
            async with self._graphiti.bounded_identity_locks(
                [project_id], caller=IdentityCaller.INTERACTIVE,
            ):
                result = await self._graphiti.delete_entity(
                    entity_uuid, group_id=project_id, force=force,
                )
            op.result_summary = result

        return result

    async def remove_edges(
        self,
        uuids: Iterable[str],
        *,
        project_id: str,
        reason: str,
        _source: str = 'maintenance',
    ) -> RemoveEdgesResult:
        """Delete RELATES_TO edges by uuid, journaling one ``remove_edges`` row with *reason*.

        Takes no identity lock, like update_edge. An empty *uuids* touches
        neither the graph nor the journal. The row carries every uuid, unbounded:
        it is the audit record of exactly which edges an operator run deleted,
        and its callers are operator runs bounded by their own window or list.
        """
        edge_uuids = list(uuids)
        if not edge_uuids:
            return RemoveEdgesResult(requested=0, removed=0)
        async with self._journaled_op(
            'remove_edges', {'uuids': edge_uuids, 'reason': reason},
            source=_source, project_id=project_id,
        ) as op:
            removed = await self._graphiti.bulk_remove_edges(edge_uuids, group_id=project_id)
            op.result_summary = {'requested': len(edge_uuids), 'removed': removed}
        return RemoveEdgesResult(requested=len(edge_uuids), removed=removed)
