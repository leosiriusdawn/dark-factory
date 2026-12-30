"""The Mem0 memory mutators, journaled and announced on the shared event sink, and their read-only parent-child hierarchy pre-flights."""

from __future__ import annotations

import functools
import logging
import time
import uuid as uuid_mod
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, NamedTuple

from graphiti_core.errors import EdgeNotFoundError

from fused_memory.backends.mem0_client import (
    _FUSED_MEMORY_OWNED_METADATA_KEYS,
    split_managed_metadata,
)
from fused_memory.content_amend_contract import (
    is_removal_only,
    parent_content_amend_refused,
    redaction_adds_text,
    removed_char_count,
)
from fused_memory.curator_retain import (
    CURATOR_RETAIN_KEY,
    CuratorRetainedError,
    is_curator_retained,
)
from fused_memory.escalators.mem0_update_storm_escalator import Mem0UpdateStormEscalator
from fused_memory.memory_metadata import SERVER_OWNED_KEYS, ParentHasChildrenError
from fused_memory.models.enums import SourceStore
from fused_memory.models.reconciliation import (
    EventSource,
    EventType,
    ReconciliationEvent,
)
from fused_memory.models.scope import Scope
from fused_memory.services.agent_project_storm_counters import AgentProjectStormCounters
from fused_memory.services.journaled_ops import EventSink, journaled_backend_call, journaled_op
from fused_memory.services.memory_metadata_census import UnknownKeyStormDetector
from fused_memory.services.memory_metadata_policy import apply_memory_metadata_validation
from fused_memory.services.store_records import (
    count_memories_by_metadata,
    get_memories_by_metadata,
    get_memory_by_id,
)
from fused_memory.utils.validation import require_full_uuid

if TYPE_CHECKING:
    from fused_memory.backends.graphiti_client import GraphitiBackend
    from fused_memory.backends.mem0_client import Mem0Backend
    from fused_memory.config.schema import FusedMemoryConfig
    from fused_memory.services.write_journal import WriteJournal

logger = logging.getLogger(__name__)

#: How many child ids :meth:`delete_memory` lists in one scroll.
#:
#: The refusal message has to be READABLE — an unbounded listing of a
#: pathological fan-out would produce an error string no agent or
#: operator can act on, and the scroll fetches full payloads.  When the
#: live count exceeds what the scroll returned, the listing is marked
#: ``truncated`` ("at least N") rather than silently reading as
#: exhaustive.  A CASCADE is not bounded by this: it re-scrolls until a
#: pass yields no unvisited children.
CHILD_SCAN_LIMIT = 100


class DescendantScan(NamedTuple):
    """What a cascade WOULD destroy — and whether that answer is complete.

    ``truncated`` is not decoration: a read-only walk cannot page past
    ``CHILD_SCAN_LIMIT``, so the id list can genuinely be a
    subset. Carrying that as data forces a caller gating an irreversible
    multi-record delete to decide what to do about "I could not see all of
    them" instead of reading a partial set as complete.
    """

    ids: list[str]
    truncated: bool


def memory_not_found(
    store: str, memory_id: str, project_id: str, *, nothing_was: str
) -> dict:
    """The RETURNED refusal for a mutation whose target id resolves to nothing."""
    return {
        'error': (
            f'Memory {memory_id!r} does not exist in {store} for project '
            f'{project_id!r}; nothing was {nothing_was}.'
        ),
        'error_type': 'MemoryNotFound',
        'store': store,
        'id': memory_id,
    }


def apply_metadata_delta(
    existing_custom: dict[str, Any],
    *,
    metadata_patch: dict | None,
    metadata_delete_keys: list[str] | None,
    metadata_mode: str,
) -> dict[str, Any]:
    """Apply an ``update_memory`` metadata delta to a record's CUSTOM subset.

    The single home for merge / replace / delete semantics (task 3088). Both
    the metadata-only routes and the combined content+metadata fold call
    this, so a caller gets the same resulting metadata whether or not it
    also amended the content — semantics that drifted between the two arms
    would be invisible to any test that exercised only one of them (INV-5).

    *existing_custom* is the mem0-owned-key-stripped subset from
    :func:`split_managed_metadata`; mem0-owned keys never reach here, which
    is why nothing below has to defend against clobbering them.

    ``metadata_mode='replace'`` replaces the custom subset with exactly what
    *metadata_patch* supplies, PLUS any ``_FUSED_MEMORY_OWNED_METADATA_KEYS``
    or ``memory_metadata.SERVER_OWNED_KEYS`` carried over from
    *existing_custom* — never the whole Qdrant payload. A note's declared
    links are written only by ``stamp_declaration`` and its related-note
    reference only by ``stamp_related_note``, so no re-tag may drop them by
    omission.
    The carry-through is what stops a routine re-tag from silently evicting
    the record from every category-scoped search (``category`` is a Qdrant
    payload filter, so losing it has no symptom at all); a *metadata_patch*
    that names the key explicitly still wins, so deliberate
    re-categorization needs no special case. Deletions apply after the
    merge. Returns a fresh dict; the input is not mutated.
    """
    if metadata_mode == 'replace':
        # Seed with the protected subset rather than {}: replace still means
        # replace for ordinary custom keys, but a key nothing restores must
        # not be destroyable by omission.
        new_custom = {
            k: v for k, v in existing_custom.items()
            if k in _FUSED_MEMORY_OWNED_METADATA_KEYS | SERVER_OWNED_KEYS
        }
    else:
        new_custom = dict(existing_custom)
    new_custom.update(metadata_patch or {})
    for key in metadata_delete_keys or ():
        new_custom.pop(key, None)
    return new_custom


def _without_server_owned_keys(
    metadata_patch: dict | None, metadata_delete_keys: list[str] | None,
) -> tuple[dict | None, list[str] | None, list[str]]:
    """The patch and delete keys minus every server-owned key, and the sorted keys removed.

    ``memory_metadata.SERVER_OWNED_KEYS`` holds the declared links
    (``DECLARED_LINK_KEYS``) and the related-note reference (``RELATED_NOTE``).
    """
    ignored = sorted(
        SERVER_OWNED_KEYS & (set(metadata_patch or ()) | set(metadata_delete_keys or ()))
    )
    if not ignored:
        return metadata_patch, metadata_delete_keys, []
    patch = {k: v for k, v in (metadata_patch or {}).items() if k not in SERVER_OWNED_KEYS}
    delete_keys = [k for k in metadata_delete_keys or () if k not in SERVER_OWNED_KEYS]
    return patch or None, delete_keys or None, ignored


def _with_ignored_keys(result: dict[str, Any], ignored_keys: list[str]) -> dict[str, Any]:
    return {**result, 'ignored_metadata_keys': ignored_keys} if ignored_keys else result


def _log_parent_redaction(
    memory_id: str,
    children: DescendantScan,
    *,
    removed_chars: int,
    agent_id: str | None,
    reason: str | None,
) -> None:
    """The WARNING audit line for an admitted redaction of a record that has children."""
    logger.warning(
        'update_memory: redaction of parent memory %s cutting %d character(s), '
        'with %s%d child record(s) %s, by agent %r: %s',
        memory_id, removed_chars, 'at least ' if children.truncated else '',
        len(children.ids), ', '.join(children.ids), agent_id, reason,
    )


class MemoryMutations:
    """The Mem0 memory mutators and their read-only hierarchy pre-flights; every write is journaled and announced, and reads only the collaborators it was built with."""

    def __init__(
        self,
        *,
        mem0: Mem0Backend,
        graphiti: GraphitiBackend,
        write_journal: WriteJournal,
        config: FusedMemoryConfig,
        known_projects: Mapping[str, str],
        events: EventSink,
        metadata_storm: UnknownKeyStormDetector,
        update_storm_clock: Callable[[], float] = time.time,
    ) -> None:
        """*config* is read live per call, so a reload that mutates it in place reaches every mutator."""
        self._mem0 = mem0
        self._graphiti = graphiti
        self._write_journal = write_journal
        self._config = config
        self._events = events
        self._metadata_storm = metadata_storm
        # INV-4 storm escape for update_memory's silent-rewrite primitive (task
        # 3088). Both are constructed UNCONDITIONALLY — never obtained from
        # ReconciliationHarness (built behind `if config.reconciliation ...
        # enabled:` in server/main.py) or curator_escalator (built after this
        # service). An alarm bound to either would vanish in exactly the
        # degraded configuration where an unattended rewrite loop is least
        # likely to be noticed any other way.
        self._mem0_update_storm_counters = AgentProjectStormCounters()
        self._mem0_update_storm_escalator = Mem0UpdateStormEscalator(
            known_projects=known_projects,
        )
        # The burst alarm's 3600s window is exercised by advancing this clock, not by sleeping.
        self._update_storm_clock = update_storm_clock

    @property
    def mem0_update_storm_tracked_agents(self) -> frozenset[str]:
        """The ``agent_id`` labels holding an ``update_memory`` storm window in any project.

        ``agent_id`` is caller-supplied and unbounded, so evicting dormant
        agents is a real memory bound on a long-lived server and belongs in the
        interface, as ``UnknownKeyStormDetector.tracked_writers`` argues.
        """
        return self._mem0_update_storm_counters.tracked_agents

    @property
    def _journaled_op(self):
        """:func:`journaled_op` on this journal.

        Unannotated on purpose: pyright infers the partial's remaining
        signature, so every call site's keywords stay checked.
        """
        return functools.partial(journaled_op, self._write_journal)

    async def _count_children(self, memory_id: str, *, project_id: str) -> int:
        """Live count of records whose ``metadata.parent_id`` is *memory_id*.

        The cheap exact primitive (Qdrant's count API), read fresh at every
        call — INV-3: corroborate against the store, never against
        remembered state.  A child can be written between two deletes, so a
        gate trusting a cached "childless" answer would be checking history.
        """
        return await count_memories_by_metadata(
            self._mem0, project_id, {'parent_id': memory_id}
        )

    async def _list_children(self, memory_id: str, *, project_id: str) -> list[str]:
        """Ids of *memory_id*'s children, bounded by ``CHILD_SCAN_LIMIT``."""
        rows = await get_memories_by_metadata(
            self._mem0, project_id, {'parent_id': memory_id}, limit=CHILD_SCAN_LIMIT
        )
        return [row['id'] for row in rows]

    async def list_descendant_ids(
        self, memory_id: str, *, project_id: str
    ) -> DescendantScan:
        """Every descendant of *memory_id*, deepest-first — WITHOUT deleting.

        The read-only twin of :meth:`_cascade_delete_children`: same
        primitives (:meth:`_count_children` / :meth:`_list_children`), same
        visited-set termination for self-parent records and cycles, same
        deepest-first order, no new backend call and no second tree-walk
        (INV-5).  The enumeration a caller GATES on and the traversal the
        cascade PERFORMS therefore cannot disagree about the shape of the
        tree — a disagreement would mean checking one set and destroying
        another.

        Public and side-effect-free on purpose.  The citation-repoint gate
        lives at the MCP tool layer, which needs to ask "what would this
        cascade destroy?" *before* anything is destroyed; a hook that
        mutated would turn look-before-you-leap into the leap.

        ONE deliberate divergence from the cascade, surfaced as data rather
        than hidden: ``truncated``.  ``_cascade_delete_children`` re-scrolls
        past ``CHILD_SCAN_LIMIT`` only because DELETING a page is what
        makes the next one visible; a non-mutating walk has no such lever,
        so a fan-out wider than the bound genuinely cannot be fully seen
        here.  Do not "fix" this by copying the cascade's ``while`` loop
        into this context — it would spin on the same page forever.  Say so
        instead, and let the caller refuse.

        Returns:
            DescendantScan: ``ids`` deepest-first (the order the cascade
            would destroy them in), excluding *memory_id* itself; and
            ``truncated``, true when any visited node reported more children
            than the bounded scroll returned.
        """
        # Seeded with the target so a record that is its own parent, or a
        # cycle leading back to the target, terminates instead of recursing.
        visited = {memory_id}
        ordered: list[str] = []
        truncated = False

        async def walk(node: str) -> None:
            nonlocal truncated
            # Count first, scroll only on a non-zero count — the same cheap
            # ordering the refusal gate uses, so a leaf costs one exact
            # count and no payload fetch.
            count = await self._count_children(node, project_id=project_id)
            if not count:
                return
            children = await self._list_children(node, project_id=project_id)
            if len(children) < count:
                truncated = True
            for child in children:
                if child in visited:
                    continue
                visited.add(child)
                await walk(child)
                # Appended AFTER its own subtree: post-order is what makes
                # the listing deepest-first.
                ordered.append(child)

        await walk(memory_id)
        return DescendantScan(ids=ordered, truncated=truncated)

    async def list_child_ids(
        self, memory_id: str, *, project_id: str
    ) -> DescendantScan:
        """*memory_id*'s DIRECT children — one level deep, WITHOUT deleting.

        Deliberately not :meth:`list_descendant_ids`' transitive post-order
        walk.  The consolidate op re-points a victim's immediate children
        onto the new canonical and then deletes only that victim; its
        grandchildren keep a living parent throughout and are never touched.
        Enumerating them here would invite reparenting records whose own
        parent is still alive — a pointer rewrite nothing asked for.

        Public and side-effect-free for the same reason
        :meth:`refuse_if_children` is: the tool layer has to pre-flight
        "what would I have to reparent?" BEFORE the destructive part of the
        operation starts.

        Built from the same :meth:`_count_children` / :meth:`_list_children`
        primitives as every other child read (INV-5) — no new scroll — so
        the count-then-scroll ordering, the ``CHILD_SCAN_LIMIT`` bound and
        the truncation semantics keep exactly one home.  Count first: the
        count is exact and cheap while the scroll fetches full payloads, and
        a childless victim (the common case) must not pay for a listing
        with nothing in it.

        Returns:
            DescendantScan: ``ids`` in scroll order, bounded by
            ``CHILD_SCAN_LIMIT``; and ``truncated``, true when the live
            count exceeds what the scroll returned — the bound above, or a
            concurrent write landing between the two reads.  A caller that
            reparents a truncated listing and then deletes the parent
            silently orphans everything it could not see, so the
            disagreement is carried as data rather than reconciled toward
            the smaller answer.
        """
        count = await self._count_children(memory_id, project_id=project_id)
        if not count:
            return DescendantScan(ids=[], truncated=False)
        ids = await self._list_children(memory_id, project_id=project_id)
        return DescendantScan(ids=ids, truncated=len(ids) < count)

    async def refuse_if_children(self, memory_id: str, *, project_id: str) -> None:
        """Raise ``ParentHasChildrenError`` if *memory_id* still has children.

        PUBLIC and side-effect-free (it either raises or returns), for the
        same reason :meth:`list_descendant_ids` is: the MCP tool layer needs
        to ask "would this delete be refused?" BEFORE it runs the citation
        gate, whose repoint pass mutates live task metadata.  Without that
        pre-flight a delete of a cited PARENT rewrote every citation to the
        replacement and only then hit this refusal — mutation left behind by
        an operation that reported failure, and the exact asymmetry the
        cascade path avoids by enumerating before it gates.  Exposing the
        one gate (rather than a count the caller re-wraps in its own error)
        keeps the refusal's construction — ids, count, ``truncated``,
        registry pointer — with exactly one home (INV-5).

        Count FIRST, scroll only on a non-zero count: the count is exact and
        cheap while the scroll fetches full payloads, and ``delete_memory``
        has six in-repo recon callers (including bulk pool GC) that would
        otherwise pay for a listing nobody reads.

        A scroll returning FEWER ids than the count — the bound above, or a
        concurrent write between the two reads — still refuses, marked
        ``truncated``.  Downgrading a disagreement to "no children" would be
        precisely the silent orphan this gate exists to prevent; presenting
        a partial list as exhaustive would understate it.
        """
        child_count = await self._count_children(memory_id, project_id=project_id)
        if child_count == 0:
            return
        child_ids = await self._list_children(memory_id, project_id=project_id)
        raise ParentHasChildrenError(
            parent_id=memory_id,
            child_ids=child_ids,
            truncated=len(child_ids) < child_count,
        )

    async def refuse_if_curator_retained(
        self, memory_ids: Sequence[str], *, project_id: str, cascade: bool = False
    ) -> None:
        """Raise one ``CuratorRetainedError`` naming every retained record among *memory_ids*.

        With *cascade*, each target's descendants are read too. A target that
        does not exist is skipped, descendants included: the delete reports
        ``MemoryNotFound`` itself. A raised read propagates, so an unknown
        refuses the delete.

        PUBLIC and side-effect-free for the reason :meth:`refuse_if_children`
        is: the MCP tool layer asks "would this be refused?" before a citation
        gate mutates task metadata. A descendant hidden by a truncated
        :meth:`list_descendant_ids` walk is still caught, because each record
        a cascade re-enters :meth:`_delete_memory` for checks itself; that
        late refusal names what the cascade had already deleted
        (``CuratorRetainedError.cascade_deleted``).
        """
        records: dict[str, dict] = {}
        for memory_id in memory_ids:
            record = await get_memory_by_id(self._mem0, project_id, memory_id)
            if record is not None:
                records[memory_id] = record
        await self._refuse_retained(records, project_id=project_id, cascade=cascade)

    async def _refuse_retained(
        self, records: Mapping[str, dict], *, project_id: str, cascade: bool
    ) -> None:
        """:meth:`refuse_if_curator_retained` over targets already read, as ``{memory_id: record}``.

        Lets :meth:`_delete_memory` gate on the record its existence check
        just fetched instead of reading the same point twice.
        """
        retained: dict[str, object] = {}

        def note(memory_id: str, record: Mapping[str, Any]) -> None:
            if is_curator_retained(record['metadata']):
                retained[memory_id] = record['metadata'][CURATOR_RETAIN_KEY]

        for memory_id, record in records.items():
            note(memory_id, record)
            if not cascade:
                continue
            scan = await self.list_descendant_ids(memory_id, project_id=project_id)
            for descendant_id in scan.ids:
                descendant = await get_memory_by_id(self._mem0, project_id, descendant_id)
                if descendant is not None:
                    note(descendant_id, descendant)
        if retained:
            raise CuratorRetainedError(retained=retained)

    async def _cascade_delete_children(
        self,
        memory_id: str,
        *,
        project_id: str,
        agent_id: str | None,
        session_id: str | None,
        causation_id: str | None,
        _source: str,
        visited: set[str] | None,
    ) -> list[str]:
        """Delete *memory_id*'s subtree, depth-first, and return EVERY id it took.

        The return value is the whole destroyed set — grandchildren
        included, deepest-first — not just the direct children.  It is what
        the caller reports as ``cascaded_child_ids`` on the result, the
        journal row and the ``memory_deleted`` event, and an MCP caller
        never sees the server's journal: naming only the direct children
        would tell them a SMALLER set was destroyed than actually was, and
        leave them to reconstruct the rest from a log they cannot read.

        CHILDREN FIRST, parent last — the caller deletes the parent only
        after this returns.  Parent-first would re-open precisely the orphan
        window this gate closes: a crash between the two leaves live
        children pointing at a dead uuid, still recognised as children,
        still suppressed from grouped search, content unreachable while
        remaining in Qdrant.  Children-first fails safe: the surviving state
        is "parent alive, some children gone", which the refusal gate still
        protects and an operator can retry.

        Each child is deleted by RE-ENTERING :meth:`delete_memory` rather
        than by a local ``mem0.delete`` loop, so every child gets its own
        write-journal row, its own reconciliation event and its own child
        gate for free — no second, unguarded delete implementation to drift
        (INV-5).

        The ``await`` loop is SEQUENTIAL on purpose: an ``asyncio.gather``
        would destroy the ordering the contract depends on (and trip the
        repo's gather-convention guard).

        *visited* terminates self-parent records and parent cycles: it is
        seeded with the parent id and carries every id the chain has
        committed to deleting, so a cycle's second visit is filtered out
        instead of recursing.  The loop re-scrolls until a pass yields
        nothing unvisited, so a fan-out wider than ``CHILD_SCAN_LIMIT`` is
        fully covered — the id LISTING is bounded, the cascade is not.
        :meth:`list_descendant_ids` walks the same tree read-only and
        therefore CANNOT re-scroll like this (deleting a page is what makes
        the next one visible), which is why it reports ``truncated`` where
        this loop simply keeps going.

        Then CORROBORATE (INV-3, after acting): re-count the children and
        raise rather than delete the parent if any survived.  Survivors are
        measured against the ENCLOSING frames' in-flight set only, never
        against the ids this frame just deleted — otherwise a child whose
        delete silently did not take would be filtered out as "already
        handled", which is exactly the partial-failure this re-read exists
        to catch.  Without it the operation reports success while leaving
        an orphan behind.
        """
        # Records an ENCLOSING frame is already committed to deleting. They
        # are excluded from the corroboration below — an ancestor still in
        # flight is not an orphan-to-be. Ids THIS frame deletes are
        # deliberately NOT added here, so a delete that silently did not
        # take resurfaces as a survivor instead of being explained away.
        in_flight = set(visited) if visited else set()
        in_flight.add(memory_id)
        visited = set(in_flight)
        deleted: list[str] = []

        while await self._count_children(memory_id, project_id=project_id):
            child_ids = await self._list_children(memory_id, project_id=project_id)
            fresh = [cid for cid in child_ids if cid not in visited]
            if not fresh:
                break
            for child_id in fresh:
                visited.add(child_id)
                try:
                    child_result = await self._delete_memory(
                        memory_id=child_id,
                        store='mem0',
                        project_id=project_id,
                        agent_id=agent_id,
                        session_id=session_id,
                        causation_id=causation_id,
                        _source=_source,
                        cascade=True,
                        visited=visited,
                        cascade_parent=memory_id,
                    )
                except CuratorRetainedError as refused:
                    # A retained record the top-level pre-flight could not
                    # see. Deletes already done stay done, so the refusal
                    # must name them rather than claim nothing happened;
                    # each enclosing frame prepends its own, earlier ones.
                    raise CuratorRetainedError(
                        retained=refused.retained,
                        cascade_deleted=[*deleted, *refused.cascade_deleted],
                    ) from None
                # The child's OWN subtree went first, so its ids precede it
                # here — the same deepest-first order the deletes actually
                # ran in. Dropping this frame's return value would report
                # A→B→C as having destroyed only B. A child that vanished
                # before its own delete (MemoryNotFound) was not destroyed by
                # this cascade, so it is not reported; one that genuinely
                # survived is still caught by the re-count below.
                if child_result.get('status') == 'deleted':
                    deleted.extend(child_result.get('cascaded_child_ids') or [])
                    deleted.append(child_id)

        if await self._count_children(memory_id, project_id=project_id):
            survivors = [
                cid
                for cid in await self._list_children(
                    memory_id, project_id=project_id
                )
                if cid not in in_flight
            ]
            if survivors:
                raise ParentHasChildrenError(
                    parent_id=memory_id, child_ids=survivors
                )

        return deleted

    async def memory_exists(
        self, memory_id: str, *, store: SourceStore, project_id: str
    ) -> bool:
        """Whether *memory_id* resolves in *store*; a read failure propagates.

        Only a definite miss answers False, so an unknown (a ``TimeoutError``
        included) is never mistaken for an absent record.

        PUBLIC and side-effect-free for the reason :meth:`refuse_if_children`
        is: the MCP tool layer settles the target's existence BEFORE its
        citation passes mutate task metadata, since the refusal below in
        :meth:`delete_memory` fires only after them.
        """
        if store == SourceStore.mem0:
            return await get_memory_by_id(self._mem0, project_id, memory_id) is not None
        try:
            await self._graphiti.get_edge_text(memory_id, group_id=project_id)
        except EdgeNotFoundError:
            return False
        return True

    async def delete_memory(
        self,
        memory_id: str,
        store: str,
        project_id: str = 'main',
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        _source: str = 'mcp_tool',
        *,
        cascade: bool = False,
    ) -> dict:
        """Delete a memory from the specified store.

        REFUSES to orphan children (task 3197, leaf δ; PRD V3's lifecycle
        contract — "no operation may silently orphan a child or dangle a
        pointer it could have seen").  Deleting a Mem0 record that other
        records point at via ``metadata.parent_id`` raises
        :class:`~fused_memory.memory_metadata.ParentHasChildrenError`
        listing the child ids, BEFORE any backend call, journal row or
        reconciliation event — so a refused delete leaves nothing claiming a
        deletion happened.  The caller's explicit way out is
        ``cascade=True``.

        The gate is UNCONDITIONAL — deliberately not behind
        ``memory_metadata.enforce``, unlike the V1 shape checks.  It is a
        lifecycle safety gate, not a vocabulary check: behind a default-off
        flag the orphan hole would stay open exactly as long as the flag
        stayed off, i.e. the machinery would ship and none of the
        protection.  Shipping it on is safe because leaf α measured
        ``metadata.parent_id`` at zero live corpus footprint — there are no
        existing children, so no live delete (including the six in-repo
        recon callers) can regress.

        The child check is a LIVE re-read per INV-3, never cached state, and
        it is charged only where the relationship can exist: ``parent_id``
        is a Mem0 payload key, so the graphiti arm keeps its current
        zero-extra-round-trip cost.  On the common childless path the cost
        is ONE exact Qdrant count and ZERO scrolls; the payload scroll is
        paid only when there is something to list, because the error
        contract needs the child *ids* and a count cannot supply them.

        REFUSES a curator-retained record too: a Mem0 record carrying
        ``curator_retain`` (see ``fused_memory/curator_retain.py``) raises
        ``CuratorRetainedError`` before any backend call, journal row or
        event, a top-level cascade's whole visible set included. That gate
        is unconditional as well, with no config flag and no per-call
        override: the marker itself is the brake, and only a curator sitting
        removing the key releases it. It reads the record the existence
        check already fetched, so it costs no extra read on a plain delete. A retained descendant hidden from the pre-flight is
        refused when the cascade reaches it, and that refusal names the
        records the cascade had already deleted.

        ``cascade=True`` is the caller's explicit opt-in: it deletes the
        CHILDREN FIRST and the parent last, then re-checks.  See
        :meth:`_cascade_delete_children`.  The result's
        ``cascaded_child_ids`` — and the journal row and ``memory_deleted``
        event that carry it — name EVERY record the cascade destroyed,
        grandchildren included, deepest-first.  ``cascade`` is Mem0-only:
        ``store='graphiti'`` with ``cascade=True`` raises ``ValueError``
        rather than performing a silent plain delete (see below).

        ``memory_id`` is validated for SHAPE ONLY: it must be a canonical
        36-character UUID. A truncated id (e.g. an 8-char hex prefix lifted out
        of a search-result snippet) raises rather than silently no-opping —
        both backends treat a miss as "already deleted", so without this guard
        such a call got a confirming ``{'status': 'deleted'}`` envelope, a
        ``success=True`` journal entry and a ``memory_deleted`` event while
        nothing was removed.

        EXISTENCE IS CHECKED next, in both stores, for the same backend reason:
        a well-formed UUID that resolves to nothing (a stale id from an old
        report, a survivor of an earlier consolidation) RETURNS
        ``MemoryNotFound`` and leaves no backend call, journal row or event. It
        returns rather than raises because every internal and script caller
        treats "did not raise" as success, and some delete one id twice by
        design. A raised read propagates, because an unknown is not a miss.
        ``GraphitiBackend.remove_edge`` stays idempotent for its other callers;
        the Graphiti read is ``get_edge_text``. In the mem0 arm the read runs
        before the child gate, so a ``cascade=True`` aimed at a missing parent
        destroys NOTHING: children still carrying its dead ``parent_id`` are
        not swept up. They are live records and the correct referents of
        whatever cites them; deleting them is a separate, explicit call.

        Both guards sit above the store branch so ONE check covers both the
        Graphiti and Mem0 paths, and above the journal write and event emission
        so a rejected delete leaves no false audit trail. The shape guard sits
        BELOW ``SourceStore(store)`` so a call that is wrong in both ways reports the
        bad store first — the same store-then-shape precedence the MCP boundary
        gives agents, rather than the inverse for internal callers.

        Raises:
            CuratorRetainedError: the target, or under ``cascade`` one of
                its descendants, carries ``curator_retain``.
            ParentHasChildrenError: the target still has children and
                ``cascade`` was not requested — or a child SURVIVED a
                requested cascade, in which case the parent is left in
                place too.
            ValueError: ``cascade=True`` was combined with a non-Mem0
                store, which no store branch can honour.
        """
        return await self._delete_memory(
            memory_id, store, project_id, agent_id, session_id, causation_id, _source,
            cascade=cascade, visited=None, cascade_parent=None,
        )

    async def _delete_memory(
        self,
        memory_id: str,
        store: str,
        project_id: str,
        agent_id: str | None,
        session_id: str | None,
        causation_id: str | None,
        _source: str,
        *,
        cascade: bool,
        visited: set[str] | None,
        cascade_parent: str | None,
    ) -> dict:
        """:meth:`delete_memory`, re-entered by :meth:`_cascade_delete_children` with its recursion state."""
        scope = Scope(project_id=project_id)
        source = SourceStore(store)
        # `cascade` is MEM0-ONLY, and an unhonourable request is refused
        # rather than dropped. The graphiti arm has no `metadata.parent_id`
        # to recurse on, so tolerating the flag there meant a plain delete
        # returning a bare {'status': 'deleted'} — while the `memory_deleted`
        # event still carried `cascade: True` with an empty child list,
        # recording a cascade as requested-and-satisfied when nothing
        # recursive ever ran. Refusing keeps the audit trail unable to lie
        # (loud-over-silent-degradation).
        #
        # Placed with the store check and BEFORE `require_full_uuid` so this
        # layer and the MCP boundary agree on precedence: store validity,
        # then store/cascade compatibility, then id shape.
        if cascade and source != SourceStore.mem0:
            raise ValueError(
                f'cascade=True is not supported for store={store!r}: parent/child '
                'links are the Mem0 payload key metadata.parent_id, so a '
                f'{store} record has no children to cascade to. Retry without '
                'cascade if a plain delete of this record is what was meant.'
            )
        require_full_uuid(memory_id, field_name='memory_id')
        # In the mem0 arm ONE read answers both the existence check and the
        # curator-retain gate below; `memory_exists` would read it again.
        mem0_record: dict | None = None
        if source == SourceStore.mem0:
            mem0_record = await get_memory_by_id(self._mem0, project_id, memory_id)
            exists = mem0_record is not None
        else:
            exists = await self.memory_exists(memory_id, store=source, project_id=project_id)
        if not exists:
            return memory_not_found(store, memory_id, project_id, nothing_was='deleted')

        # Curator-retain and child gates — BEFORE the backend call, the
        # journal row and the event, so a refused delete leaves no trace
        # claiming a deletion. Both read Mem0 payload keys, which is why only
        # the mem0 store (the only arm that read a record) is gated. A
        # top-level cascade pre-flights its whole visible set; a re-entered
        # child (`visited` set) checks only itself.
        cascaded_child_ids: list[str] = []
        if mem0_record is not None:
            await self._refuse_retained(
                {memory_id: mem0_record}, project_id=project_id,
                cascade=cascade and visited is None,
            )
            if cascade:
                cascaded_child_ids = await self._cascade_delete_children(
                    memory_id,
                    project_id=project_id,
                    agent_id=agent_id,
                    session_id=session_id,
                    causation_id=causation_id,
                    _source=_source,
                    visited=visited,
                )
            else:
                await self.refuse_if_children(memory_id, project_id=project_id)

        params = {
            'memory_id': memory_id,
            'store': store,
            'cascade': cascade,
            # Whose cascade took this record. Without it a cascaded
            # delete is indistinguishable from a direct one in the
            # journal, and the PRD's "children deleted too,
            # journalled" signal is only half legible.
            'cascade_parent_id': cascade_parent,
        }
        async with self._journaled_op(
            'delete_memory', params, source=_source, project_id=project_id,
            agent_id=agent_id, session_id=session_id, causation_id=causation_id,
        ) as op:
            if source == SourceStore.graphiti:
                await journaled_backend_call(
                    self._write_journal,
                    write_op_id=op.write_op_id,
                    causation_id=causation_id,
                    backend='graphiti',
                    operation='remove_edge',
                    payload={'memory_id': memory_id},
                    coro=self._graphiti.remove_edge(memory_id, group_id=project_id),
                )
                result = {'status': 'deleted', 'store': 'graphiti', 'id': memory_id}
            else:
                del_result = await journaled_backend_call(
                    self._write_journal,
                    write_op_id=op.write_op_id,
                    causation_id=causation_id,
                    backend='mem0',
                    operation='delete',
                    payload={'memory_id': memory_id},
                    coro=self._mem0.delete(memory_id, scope),
                )
                result = {'status': 'deleted', 'store': 'mem0', 'id': memory_id, **del_result}
                if cascaded_child_ids:
                    result['cascaded_child_ids'] = cascaded_child_ids
            op.result_summary = result

        await self._events.emit(ReconciliationEvent(
            id=str(uuid_mod.uuid4()),
            type=EventType.memory_deleted,
            source=EventSource.agent,
            project_id=project_id,
            timestamp=datetime.now(UTC),
            payload={
                'memory_id': memory_id,
                'store': store,
                'cascade': cascade,
                'cascade_parent_id': cascade_parent,
                'cascaded_child_ids': cascaded_child_ids,
            },
        ))

        return result

    def _record_content_amend(self, project_id: str, agent_id: str | None) -> None:
        """Count one in-place content amendment; escalate on a burst (INV-4).

        Post-write and never blocking: this is a monitoring alarm, not a rate
        limiter. Crossing the threshold must not reject the write that crossed
        it, or a legitimate large consolidation cycle would fail mid-run over
        its own success count.

        Counts the CONTENT arm only. A metadata patch is cheap to notice and
        cheap to correct; counting patches would drown the signal that a silent
        content-rewrite loop is running.

        One counter per ``(agent_id, project_id)``. Two independently-busy
        agents cannot sum into a false alarm, and one agent's amendments in
        another project cannot inflate the count filed into this project's
        queue, so the number is reproducible from this project's own journal
        rows. Recon stage ids (``recon-stage-<stage>``) are project-independent,
        which is why the project is part of the key. The threshold and window
        are read LIVE off the shared config and passed into ``record()`` per
        call — captured once, they would make both green-tier leaves
        restart-only in disguise.
        """
        label = agent_id or '<unattributed>'
        cfg = getattr(self._config, 'mem0_update', None)
        threshold = getattr(cfg, 'storm_threshold', None)
        window_seconds = getattr(cfg, 'storm_window_seconds', None)
        if not isinstance(threshold, int) or not isinstance(window_seconds, int | float):
            return

        # agent_id is caller-supplied and unbounded; KeyedStormCounters sweeps
        # the dormant ones on every record.
        storm = self._mem0_update_storm_counters.record(
            label,
            project_id,
            threshold=threshold,
            window_seconds=float(window_seconds),
            now=self._update_storm_clock(),
        )
        if storm is None:
            return

        # Never let the alarm's own failure reach the caller: the write already
        # landed, and turning a completed amendment into an exception would be
        # strictly worse than losing the signal. The escalator is itself
        # never-raise; this is the belt to its braces.
        try:
            self._mem0_update_storm_escalator.report_storm(
                project_id=project_id,
                agent_id=label,
                count=storm['count'],
                threshold=storm['threshold'],
                window_seconds=storm['window_seconds'],
            )
        except Exception:
            logger.exception(
                'update_memory storm escalation failed for agent %r in project %r '
                '(count=%s); the amendment itself succeeded',
                label, project_id, storm['count'],
            )

    async def _gate_content_amend(
        self,
        memory_id: str,
        *,
        project_id: str,
        before: str,
        after: str,
        redaction: bool,
        agent_id: str | None,
        reason: str | None,
    ) -> dict | None:
        """Gate a content amend of *memory_id*: the refusal it earns, or None to let it land.

        A redaction of a record that has children is admitted and audited.
        """
        if redaction and not is_removal_only(before, after):
            return redaction_adds_text(memory_id)
        children = await self.list_child_ids(memory_id, project_id=project_id)
        if not (children.ids or children.truncated):
            return None
        if not redaction:
            return parent_content_amend_refused(
                memory_id, children.ids, truncated=children.truncated,
            )
        _log_parent_redaction(
            memory_id, children, removed_chars=removed_char_count(before, after),
            agent_id=agent_id, reason=reason,
        )
        return None

    async def update_memory(
        self,
        memory_id: str,
        project_id: str = 'main',
        content: str | None = None,
        metadata_patch: dict | None = None,
        metadata_delete_keys: list[str] | None = None,
        metadata_mode: str = 'merge',
        reason: str | None = None,
        agent_id: str | None = None,
        session_id: str | None = None,
        causation_id: str | None = None,
        emit_event: bool = False,
        _source: str = 'mcp_tool',
        redaction: bool = False,
    ) -> dict:
        """Amend a Mem0 record's content and/or patch its metadata IN PLACE.

        Task 3088; contract in ``plans/mem0-in-place-update-decision.md`` §3.
        The Qdrant point id is preserved, so the record keeps its identity and
        every reference to it stays valid — which is the whole point, and also
        why the tool sits behind an authorization gate and a storm alarm: an
        in-place amendment is invisible to every downstream reader.

        Argument validation (arm presence, reserved-key rejection, contradictory
        key lists, ``metadata_mode`` values) belongs to the MCP tool layer, which
        fails those loud before dispatching here — mirroring how ``update_edge``
        splits its boundary checks from its write path.

        METADATA VOCABULARY is the exception, and belongs HERE (task 3523).  A
        patch runs :func:`apply_memory_metadata_validation` at this seam, the
        same one ``add_memory`` and ``add_system_record`` use, for the reason
        PRD D8 pins enforcement at the service layer: a tools-layer validator
        leaks past every additional write path, and this was the third one.
        Placed after the §5(c) existence check and before every journaled
        backend call, so a rejection cannot leave a journal row, a partial
        write, or a pending mem0 intent behind.

        Two properties of that check are deliberate and easy to "simplify" away:

        * It is DELTA-scoped — only violations and ``canonical`` claims NEW
          relative to the record's pre-image are judged.  Amending a record
          never re-validates the record.  See ``baseline`` on the seam.
        * A CONTENT-ONLY amend does not run it at all.  Such a write leaves the
          metadata byte-identical, so there is nothing it is responsible for.
          That reason stands unaided; the consequence of getting it wrong is
          that a legacy record's TEXT would become uncorrectable under
          ``enforce`` because of metadata the amend never touched.

        Returns the ``{'status': 'updated', 'store': 'mem0', 'id': memory_id,
        ...}`` envelope on success, or a structured ``{'error_type': ...}``
        rejection. The id is echoed so a caller can assert identity stability
        straight from the response instead of re-fetching.

        A vocabulary rejection is the one outcome that does NOT use that
        envelope: :class:`MemoryMetadataValidationError` and
        :class:`CanonicalUniquenessViolation` PROPAGATE from here, exactly as
        they do from ``add_memory``.  PRD V1 keeps the two deliberately
        distinguishable at an ``except`` (neither subclasses the other), and
        flattening them into ``error_type`` strings at this layer would discard
        their structured fields — the incumbent id a caller needs in order to
        act.  The MCP tool above converts every exception to an
        ``{'error', 'error_type'}`` envelope via ``@mcp_tool_errors()``, and
        does so identically for all three write paths.

        *emit_event* forces a ``memory_updated`` event on a metadata-only route,
        which is otherwise silent (a patch leaves the record saying the same
        thing). It is deliberately INTERNAL: no MCP-level argument surfaces it
        in this ship, because no concrete consumer needs it yet and an
        unexercised knob on the event channel is one more thing to get wrong.
        A content amend always emits, flag or not.

        SERVER-OWNED KEYS are never written here. The declared links
        (``task_links``, ``task_link_relations``, ``file_links``) have one
        writer, ``memory_metadata.stamp_declaration`` at add time, and the
        related-note reference one, ``memory_metadata.stamp_related_note``;
        so every ``memory_metadata.SERVER_OWNED_KEYS`` member is removed
        from *metadata_patch* and *metadata_delete_keys* before anything else
        reads them, and named under ``ignored_metadata_keys`` in the result. A
        call left with nothing to write returns ``status='unchanged'`` without
        a backend write.

        A PARENT'S TEXT IS FROZEN (task 7163). A content amend of a record
        that has children is refused before validation and journaling, and the
        refusal is RETURNED as ``ParentContentAmendRefused`` naming the
        children and the supersede remedy, like ``MemoryNotFound``. Metadata-only
        updates are unaffected. *redaction* is the one escape: content that only
        cuts text out of the stored text (``RedactionAddsText`` otherwise, on
        any record) lands even on a parent, logged at WARNING and journaled
        with ``redaction`` and ``redaction_removed_chars`` and without the
        ``content_before`` pre-image it removes. A redaction writes through
        ``Mem0Backend.redact``, which also erases the record's prior texts
        from mem0's history DB. Rationale: the "a parent's text is frozen"
        addendum in ``plans/mem0-in-place-update-decision.md``.
        """
        metadata_patch, metadata_delete_keys, ignored_keys = _without_server_owned_keys(
            metadata_patch, metadata_delete_keys,
        )
        # Journal params: truncated copies for the audit row only. The full
        # values go to the backend — same convention as update_edge's fact.
        params: dict[str, Any] = {'memory_id': memory_id, 'metadata_mode': metadata_mode}
        if content is not None:
            params['content'] = content[:200]
        if metadata_patch:
            params['metadata_patch'] = metadata_patch
        if metadata_delete_keys:
            params['metadata_delete_keys'] = list(metadata_delete_keys)
        if reason:
            params['reason'] = reason[:200]

        # §5(c) read leg — runs FIRST, in EVERY arm, before any write.
        #
        # Not merely a convenience read for the metadata-reforwarding dance: it
        # is the existence check. Qdrant's set_payload/delete_payload return
        # acknowledged/completed for an UNKNOWN point id rather than an error,
        # so the metadata-only fast paths would otherwise emit a success
        # envelope AND a journal row for a write that touched nothing.
        #
        # A TimeoutError from here PROPAGATES untouched — the uniform posture
        # of every Mem0Backend read since task 5265, get() included. That is
        # what keeps "genuinely absent" distinguishable from "backend timed
        # out"; catching both into one MemoryNotFound outcome would throw that
        # distinction away at the one layer that still has it.
        existing = await get_memory_by_id(self._mem0, project_id=project_id, memory_id=memory_id)
        if existing is None:
            return memory_not_found('mem0', memory_id, project_id, nothing_was='updated')
        if content is None and not metadata_patch and not metadata_delete_keys:
            return _with_ignored_keys({
                'status': 'unchanged',
                'store': 'mem0',
                'id': memory_id,
                'content_amended': False,
                'metadata_patched': False,
            }, ignored_keys)
        if content is not None:
            refusal = await self._gate_content_amend(
                memory_id, project_id=project_id, before=existing.get('content') or '',
                after=content, redaction=redaction, agent_id=agent_id, reason=reason,
            )
            if refusal is not None:
                return refusal

        # The FULL raw Qdrant payload — mem0-owned keys and custom provenance
        # keys alike. Copied so the arms below can compute a delta against it
        # without mutating the value the read leg returned.
        existing_payload: dict[str, Any] = dict(existing.get('metadata') or {})
        managed, existing_custom = split_managed_metadata(existing_payload)

        # ONE delta computation, consumed by the two routes that must construct
        # a full metadata dict themselves: the content arm's ``mem0.update``
        # (whose backend starts from a FRESH payload) and the metadata-only
        # ``overwrite_payload`` route. Sharing it is what keeps merge / replace
        # / delete semantics from drifting between the combined path and the
        # metadata-only path — a caller must get the same resulting metadata
        # whether or not it also amended the content.
        #
        # The set_payload / delete_payload fast paths read it for VALUES only
        # (task 3523 — so the seam's `supersedes` scalar→list normalization is
        # not lost on this route), never for merge / delete SEMANTICS: they
        # still name only the patch keys / key list and let Qdrant apply the
        # merge and the delete SERVER-side, which is the entire reason those
        # routes can skip a read-modify-write. So the INV-5 single-home claim is
        # narrower than "every arm calls apply_metadata_delta": merge and
        # delete semantics have two implementations that have to agree — this
        # one and Qdrant's primitives. ``TestMetadataFastPathEquivalence`` pins
        # that agreement, so a new rule added here (a second protected key,
        # say) fails a test instead of silently splitting the routes apart.
        new_custom = apply_metadata_delta(
            existing_custom,
            metadata_patch=metadata_patch,
            metadata_delete_keys=metadata_delete_keys,
            metadata_mode=metadata_mode,
        )

        # Mem0 metadata vocabulary validation on the THIRD write path (task
        # 3523). PRD D8/§2 pin enforcement at this seam precisely because a
        # second write path leaks past a tools-layer validator; update_memory
        # is a third one and reproduced exactly that leak.
        #
        # Placement mirrors add_memory's (see the note at its call site):
        # AFTER the §5(c) read leg's existence check and the delta, so the
        # EFFECTIVE post-patch custom subset is what gets judged; BEFORE
        # `scope` and every journaled_backend_call below, so a rejection can
        # never leave a journal row or a half-applied patch behind.
        #
        # GATED ON A METADATA DELTA EXISTING. A content-only amend leaves the
        # record's metadata byte-identical, so this write is responsible for
        # none of it; validating it anyway would be corpus re-validation by
        # another name. That first-principles reason is the whole
        # justification and stands unaided — do not prop it up with a named
        # repair sweep: no in-repo sweep drives this arm (grepped — the only
        # callers of MemoryService.update_memory are the MCP tool and
        # scripts/retro_stamp_topics.py, and the latter never amends
        # content). The consequence of getting it wrong is nonetheless real:
        # under `enforce` a legacy record's TEXT would become uncorrectable
        # because of unrelated legacy metadata, and `enforce` would quietly
        # restate from "rejects WRITES" to "re-validates the corpus", the
        # model task 3626's flip measurement depends on. It also keeps the
        # seam's cost off the one arm that already pays for a re-embed.
        if metadata_patch or metadata_delete_keys:
            await apply_memory_metadata_validation(
                new_custom,
                project_id=project_id,
                agent_id=agent_id,
                config=self._config.memory_metadata,
                storm_detector=self._metadata_storm,
                taskmaster=self._config.taskmaster,
                # `True` unconditionally (task 3508), as in add_system_record:
                # this amends a record that already lives in Mem0 and never
                # routes to Graphiti, and `category` in a patch is a metadata
                # TAG. Testing the patched category would wrongly refuse
                # canonical patches on Graphiti-tagged Mem0 records.
                reaches_mem0=True,
                parent_lookup=functools.partial(get_memory_by_id, self._mem0),
                count_canonical=functools.partial(count_memories_by_metadata, self._mem0),
                find_canonical=functools.partial(get_memories_by_metadata, self._mem0),
                # The record's PRE-IMAGE, free from the §5(c) read leg above.
                # Only violations NEW relative to it are this write's problem.
                baseline=existing_custom,
            )

        scope = Scope(project_id=project_id)

        if content is not None:
            # Journal the PRIOR text beside the new one, so the audit row is a
            # genuine before/after rather than a record of what the text was
            # rewritten TO. The read leg above already fetched it, so this costs
            # nothing; without it the storm escalation's "inspect the affected
            # records" instruction sends an operator to a journal with nothing
            # to diff against, which is exactly the forensic evidence a
            # silent-rewrite alarm exists to make reachable. Truncated at 200
            # like `content`, same convention update_edge uses for `fact`.
            # A redaction is the exception: its pre-image is the secret being
            # removed, and params is also the backend row payload. It journals
            # the scale of the cut instead, which carries none of the text,
            # and Mem0Backend.redact erases the prior texts from mem0's history DB.
            if redaction:
                params['redaction'] = True
                params['redaction_removed_chars'] = removed_char_count(
                    existing.get('content') or '', content,
                )
            else:
                params['content_before'] = (existing.get('content') or '')[:200]

        async with self._journaled_op(
            'update_memory', params, source=_source, project_id=project_id,
            agent_id=agent_id, session_id=session_id, causation_id=causation_id,
        ) as op:
            if content is not None:
                # Content-amend arm, folding in any metadata delta rather than
                # issuing a second write for it — a combined call must never leave
                # the record carrying new content with stale metadata.
                #
                # Forward ONLY the custom subset as metadata=: mem0's
                # _update_memory starts a FRESH payload from deepcopy(metadata) and
                # re-attaches just its own nine keys, so anything custom that is not
                # forwarded here is destroyed. This is the read-modify-forward dance
                # tag_cgl_eta_rehome_scope.apply_tags already had to solve; the
                # mem0-owned keys are deliberately NOT forwarded because mem0
                # restores or recomputes each of them itself.
                write = self._mem0.redact if redaction else self._mem0.update
                result_data = await journaled_backend_call(
                    self._write_journal,
                    write_op_id=op.write_op_id,
                    causation_id=causation_id,
                    backend='mem0',
                    operation='update_memory',
                    payload=params,
                    coro=write(memory_id, content, scope, metadata=new_custom),
                )
                result: dict[str, Any] = {
                    'status': 'updated',
                    'store': 'mem0',
                    'id': memory_id,
                    'content_amended': True,
                    'metadata_patched': bool(metadata_patch or metadata_delete_keys),
                }
                if isinstance(result_data, dict):
                    result.update(result_data)
                    # Re-stamp the envelope keys the backend response must not be
                    # able to overwrite — 'id' above all, since the whole contract
                    # is that the caller can read identity stability off it.
                    result['status'] = 'updated'
                    result['store'] = 'mem0'
                    result['id'] = memory_id
            else:
                # Metadata-only arm — §5(b)'s decision table. Deliberately routes
                # AROUND mem0's Memory.update, which would re-embed the content
                # and append a history row for what may be a purely cosmetic tag;
                # the payload primitives advance updated_at themselves
                # (backends/mem0_client.py::Mem0Backend.set_payload).
                #
                # The three primitives are not interchangeable: set_payload and
                # delete_payload are native PARTIAL operations, so the new payload
                # need not be computed from the old one; overwrite_payload replaces
                # the ENTIRE point payload and therefore requires the mem0-owned
                # subset re-attached underneath, or the point loses its own
                # data/hash/created_at and becomes unreadable by mem0's get/search.
                wants_replace = metadata_mode == 'replace'
                if (metadata_patch and metadata_delete_keys) or wants_replace:
                    # One read-modify-overwrite_payload write. Chosen over
                    # set_payload-then-delete_payload because two round-trips have
                    # no ordering guarantee, no atomicity and no rollback: a failed
                    # second call leaves the record half-patched while the journal
                    # row claims the whole edit landed.
                    #
                    # overwrite_payload replaces the ENTIRE point payload, so the
                    # mem0-owned subset rides along underneath — omit it and the
                    # point loses its own data/hash/created_at and stops being
                    # readable by mem0's own get/search.
                    new_payload = {**managed, **new_custom}
                    operation = 'update_memory_overwrite_payload'
                    coro = self._mem0.overwrite_payload(memory_id, new_payload, scope)
                elif metadata_patch:
                    # Qdrant merges server-side, so unlisted pre-existing keys
                    # survive without this layer reconstructing the whole payload.
                    #
                    # The VALIDATED values for the patch keys, not the raw patch
                    # (task 3523): the vocabulary seam normalizes in place —
                    # `supersedes` scalar→list, PRD D2 — and writing the raw patch
                    # here would persist the legacy scalar on this route while the
                    # overwrite and content arms persisted a list. Restricted to
                    # the patch keys, so the fast path keeps its whole point:
                    # Qdrant still merges server-side and no pre-image key the
                    # caller did not name is rewritten.
                    #
                    # UNFILTERED on purpose, and LOUD if that ever stops holding.
                    # This branch is reached only for `metadata_mode == 'merge'`
                    # with no delete keys, so `apply_metadata_delta`'s
                    # `new_custom.update(metadata_patch)` puts every patch key in
                    # and the seam only ever ASSIGNS (`meta['supersedes'] =
                    # members`), never pops — so `missing` is unreachable today.
                    # Were a future normalizer to drop a key, an `if k in
                    # new_custom` filter would silently skip it here while
                    # set_payload merged server-side and LEFT THE OLD VALUE in
                    # Qdrant, whereas the overwrite and content arms would drop
                    # it: the three-route split this whole change closed,
                    # reopened silently. Raising costs the write and names the
                    # divergence, which is the house's loud-over-silent norm; it
                    # happens before the coroutine is built, so no un-awaited
                    # coroutine is left behind, and the write_ops row records
                    # the write as failed (success=0).
                    missing = [k for k in metadata_patch if k not in new_custom]
                    if missing:
                        raise RuntimeError(
                            'update_memory: the metadata vocabulary seam removed '
                            f'patch key(s) {missing!r} from the effective metadata; '
                            'the set_payload fast path cannot express a key REMOVAL '
                            '(Qdrant merges server-side), so this write would leave '
                            'the stale value in place while the overwrite and '
                            'content arms would drop it. Route key-removing '
                            'normalization through the overwrite arm instead.'
                        )
                    operation = 'update_memory_set_payload'
                    coro = self._mem0.set_payload(
                        memory_id,
                        {k: new_custom[k] for k in metadata_patch},
                        scope,
                    )
                else:
                    operation = 'update_memory_delete_payload'
                    coro = self._mem0.delete_payload(
                        memory_id, list(metadata_delete_keys or ()), scope,
                    )

                await journaled_backend_call(
                    self._write_journal,
                    write_op_id=op.write_op_id,
                    causation_id=causation_id,
                    backend='mem0',
                    operation=operation,
                    payload=params,
                    coro=coro,
                )
                result = {
                    'status': 'updated',
                    'store': 'mem0',
                    'id': memory_id,
                    'content_amended': False,
                    'metadata_patched': True,
                }
            result = _with_ignored_keys(result, ignored_keys)
            op.result_summary = result

        # Event on the content arm always; on a metadata-only route only when a
        # caller explicitly opts in. A metadata patch leaves the record saying
        # exactly what it said before, so there is nothing for a downstream
        # consolidator to re-read — announcing it would be noise on a channel
        # whose consumers act on changed CONTENT.
        if content is not None or emit_event:
            await self._events.emit(ReconciliationEvent(
                id=str(uuid_mod.uuid4()),
                type=EventType.memory_updated,
                source=EventSource.agent,
                project_id=project_id,
                timestamp=datetime.now(UTC),
                payload={'memory_id': memory_id, 'store': 'mem0'},
            ))

        if content is not None:
            self._record_content_amend(project_id=project_id, agent_id=agent_id)

        return result
