"""Response and result models for the fused memory system."""

import contextlib
from collections.abc import Mapping, Sequence
from enum import StrEnum
from types import MappingProxyType
from typing import Annotated, Any, TypedDict

from pydantic import BaseModel, Field, model_validator

from fused_memory.models.enums import (
    ClassificationFallback,
    MemoryCategory,
    QueryType,
    SourceStore,
)
from fused_memory.utils.referent_resolution import DeclaredLink


class EpisodeStatus(StrEnum):
    """Processing status of an add_episode request."""

    queued = 'queued'
    processed = 'processed'
    error = 'error'


class ClassificationResult(BaseModel):
    """Result of write-path classification."""

    primary: MemoryCategory
    secondary: MemoryCategory | None = None
    confidence: float = Field(ge=0.0, le=1.0)
    reasoning: str = ''
    # None: primary is a real classification. A member names why primary is a default.
    fallback: ClassificationFallback | None = None


class MemoryResult(BaseModel):
    """Unified result returned from search across both stores."""

    id: str
    content: str
    category: MemoryCategory | None = None
    source_store: SourceStore
    relevance_score: float = Field(default=0.0, ge=0.0, le=1.0)
    provenance: list[str] = Field(default_factory=list)
    temporal: dict | None = None  # {valid_at, invalid_at}
    entities: list[str] = Field(default_factory=list)
    metadata: dict = Field(default_factory=dict)
    # When the record entered its store. Mem0 hits: the server-stamped write time, passed
    # through verbatim — typically offset-aware ISO-8601 (e.g. "2026-05-15T10:00:00+00:00"),
    # but the UTC offset is not guaranteed. Graphiti hits: EntityEdge.created_at, the edge's
    # BIRTH, not its last edit. None when the store supplies no stamp.
    created_at: str | None = None
    # Writer identity and the project scope the record is STORED under; None when the store
    # recorded none. project_id is read off the record, never copied from the query, and is
    # not metadata['project_id']: that key is a writer-supplied ORIGIN tag, one of
    # server/grouped_read.py::ORIGIN_PROJECT_TAG_KEYS. The two are never merged.
    agent_id: str | None = None
    task_id: str | None = None
    project_id: str | None = None
    # COMPUTED RETRIEVAL STATE, not stored metadata: never round-trips to a store, and is
    # never read back off a payload. True means this result was PROMOTED into the returned
    # window by the topic pin (services/topic_anchor.py, task 3111) rather than by its own
    # rank, so `relevance_score` is not meaningful for it. Always present in model_dump()
    # so consumers can read it unconditionally.
    topic_anchored: bool = False
    # COMPUTED RETRIEVAL STATE, never on the wire: the task links this hit's writer declared
    # (a note's stored declaration, or the union over a graph hit's provenance episodes).
    # Readers meet them once, as task_facts.tasks[].links keyed by result id.
    declared_links: tuple[DeclaredLink, ...] = Field(default=(), exclude=True)


class HitAttribution(TypedDict):
    """The MemoryResult kwargs naming who wrote a hit, for which task, under which scope."""

    agent_id: str | None
    task_id: str | None
    project_id: str | None


def _non_empty_str(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def _stored_task_id(value: object) -> str | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    return _non_empty_str(value)


def mem0_hit_attribution(managed: Mapping[str, Any], custom: Mapping[str, Any]) -> HitAttribution:
    """Attribution of a mem0 record: ``managed`` is mem0's processed search item or the managed half from backends/mem0_client.py::split_managed_metadata.

    project_id inverts models/scope.py::Scope.mem0_user_id, which stores the project id verbatim as user_id.
    """
    return HitAttribution(
        agent_id=_non_empty_str(managed.get('agent_id')),
        task_id=_stored_task_id(custom.get('task_id')),
        project_id=_non_empty_str(managed.get('user_id')),
    )


def mem0_category(meta: Mapping[str, Any]) -> MemoryCategory | None:
    """The MemoryCategory a raw Mem0 payload declares, or ``None``.

    ``None`` for an absent key AND for an unrecognised value: a payload's
    ``category`` is a plain string with no read-time schema enforcement, so an
    unknown value degrades to "no category" rather than raising mid-search.
    Shared by ``services/memory_reads.py::MemoryReads._search_mem0`` and the topic-anchored pin so both
    paths agree on what an unrecognised category means (INV-5).
    """
    if 'category' not in meta:
        return None
    with contextlib.suppress(ValueError):
        return MemoryCategory(meta['category'])
    return None


def graphiti_hit_attribution(group_id: object) -> HitAttribution:
    """Attribution of a Graphiti edge from its ``group_id`` partition; the graph stores no writer.

    project_id inverts models/scope.py::Scope.graphiti_group_id, which partitions by the project id verbatim.
    """
    return HitAttribution(agent_id=None, task_id=None, project_id=_non_empty_str(group_id))


class AddEpisodeResponse(BaseModel):
    """Response from add_episode."""

    # A CORRELATION id for the queued write — explicitly NOT a Graphiti episode
    # uuid (task 3561). add_episode returns synchronously at ENQUEUE time, so no
    # node exists yet; the real uuid is minted by graphiti_core when the queued
    # write executes, and _execute_graphiti_write logs the two together.
    #
    # The 'corr_' prefix is a LEGIBILITY aid, not an enforced guard — nothing
    # validates or rejects it. It makes the value self-describing in logs and
    # in error messages: a caller who copies it into delete_episode reads
    # `corr_...` back in the resulting NodeNotFoundError and can see at a
    # glance that it passed a correlation id where an episode uuid was needed.
    # The failure is loud either way — remove_episode's first statement is
    # EpisodicNode.get_by_uuid (backends/graphiti_client.py::GraphitiBackend.remove_episode),
    # which raises for ANY unresolvable uuid, prefixed or bare — so the bare
    # uuid4 this field used to return failed identically, just without saying
    # why. The prefix changes an opaque failure into a self-explaining one; it
    # does not change a silent one into a loud one.
    #
    # The field NAME stays `episode_id`: the key is on the wire in the
    # add_episode MCP tool's returned dict (server/tools.py returns
    # `result.model_dump()`), and in the write-journal `result_summary` shape
    # written by services/write_journal.py::WriteJournal.log_write_op and read
    # by reconciliation/journal.py, so renaming it is a breaking change. The
    # description below is a Field(...) rather than a comment for the source
    # reader's benefit only: that tool is annotated `-> dict[str, Any]`, so
    # this model's JSON schema is NOT published to MCP clients. The
    # caller-visible channel for the demotion is the `message` string
    # add_episode returns (services/memory_service.py::MemoryService.add_episode).
    episode_id: str | None = Field(
        default=None,
        description=(
            'Correlation id for the queued write (prefixed "corr_"), NOT a '
            'Graphiti episode uuid. The episode node does not exist until the '
            'queued write executes, so this value is not resolvable via '
            'delete_episode or any other uuid-keyed operation.'
        ),
    )
    status: EpisodeStatus
    message: str = ''


class Mem0WriteState(StrEnum):
    """Whether an add_memory write's Mem0 leg landed, is queued for retry, or did not land."""

    LANDED = 'landed'
    PENDING_RETRY = 'pending_retry'
    NOT_LANDED = 'not_landed'


class AddMemoryResponse(BaseModel):
    """Response from add_memory."""

    memory_ids: list[str] = Field(default_factory=list)
    stores_written: list[SourceStore] = Field(default_factory=list)
    # Stores whose leg is durably enqueued and lands asynchronously via the
    # queue; disjoint from stores_written.
    stores_queued: list[SourceStore] = Field(default_factory=list)
    # Stores whose leg hit a transient provider error and is durably queued for
    # server-side retry; disjoint from stores_written, ids assigned when it lands.
    stores_pending_retry: list[SourceStore] = Field(default_factory=list)
    # A failed leg's error text keyed by store, each entry non-empty; disjoint
    # from the three lists above, so a leg queued for retry is never an error.
    store_errors: dict[SourceStore, Annotated[str, Field(min_length=1)]] = Field(
        default_factory=dict
    )
    category: MemoryCategory | None = None
    message: str = ''
    # Set when category was not supplied and the classifier returned a default
    # rather than a classification.
    classification_fallback: ClassificationFallback | None = None
    # Declared file links the write could not keep: file links live only on a
    # note, and this write was classified to a store that keeps none.
    file_links_not_recorded: list[str] = Field(default_factory=list)

    @model_validator(mode='after')
    def _each_store_has_one_outcome(self) -> 'AddMemoryResponse':
        """A store is reported in at most one outcome: written, queued, pending retry or errored."""
        outcomes = {
            'stores_written': self.stores_written,
            'stores_queued': self.stores_queued,
            'stores_pending_retry': self.stores_pending_retry,
            'store_errors': self.store_errors,
        }
        for store in SourceStore:
            reported_in = [name for name, stores in outcomes.items() if store in stores]
            if len(reported_in) > 1:
                raise ValueError(
                    f'store {store.value!r} is reported in more than one outcome: '
                    f'{", ".join(reported_in)}'
                )
        return self

    @property
    def mem0_write_state(self) -> Mem0WriteState:
        """The one reading of whether this write's Mem0 leg landed; every consumer of memory_ids routes through it."""
        if self.memory_ids:
            return Mem0WriteState.LANDED
        if SourceStore.mem0 in self.stores_pending_retry:
            return Mem0WriteState.PENDING_RETRY
        return Mem0WriteState.NOT_LANDED

    @property
    def reached_a_store(self) -> bool:
        """Whether any store holds or durably owns this write, so re-running it would duplicate it."""
        return bool(
            self.memory_ids
            or self.stores_written
            or self.stores_queued
            or self.stores_pending_retry
        )


_NO_STORE_ERRORS: Mapping[SourceStore, str] = MappingProxyType({})


def render_add_memory_message(
    *,
    stores_written: Sequence[SourceStore],
    stores_queued: Sequence[SourceStore] = (),
    stores_pending_retry: Sequence[SourceStore] = (),
    store_errors: Mapping[SourceStore, str] = _NO_STORE_ERRORS,
    mem0_pending_retry: str | None = None,
    classification_fallback: ClassificationFallback | None = None,
    file_links_not_recorded: Sequence[str] = (),
) -> str:
    """The one renderer of add_memory's ``message`` from the reply's fields, ``store_errors`` included; no code should parse its output."""
    outcomes = [
        (label, stores)
        for label, stores in (
            ('written to', stores_written),
            ('queued for', stores_queued),
            ('pending retry for', stores_pending_retry),
        )
        if stores
    ]
    if outcomes:
        msg = 'Memory ' + '; '.join(
            f'{label} {[s.value for s in stores]}' for label, stores in outcomes
        )
    else:
        msg = 'Memory not written to any store'
    for store in SourceStore:
        if store in store_errors:
            msg += f' [{store.value}_error: {store_errors[store]}]'
    if mem0_pending_retry:
        msg += f' [mem0_pending_retry: {mem0_pending_retry}]'
    if classification_fallback is not None:
        msg += f' [classification_fallback: {classification_fallback.value}]'
    if file_links_not_recorded:
        msg += (
            f' [file links not recorded: {list(file_links_not_recorded)} — the write was '
            'classified to a store that keeps no note; pass a notes category or dual_write=True]'
        )
    return msg


class ReadRouteResult(BaseModel):
    """Result of read-path query routing."""

    query_type: QueryType
    stores: list[SourceStore]
    primary_store: SourceStore
