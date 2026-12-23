"""The deterministic Mem0 record reads, and how backend store records and store failures are rendered into fused-memory's dict and diagnostic shapes for ``services/memory_service.py::MemoryService``'s reads (``get_entity``, ``get_episodes``, ``search``)."""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from fused_memory.models.enums import SourceStore
from fused_memory.models.scope import Scope
from fused_memory.services.memory_metadata_policy import normalize_task_id_metadata
from fused_memory.services.provider_billing import billing_source_of, classify_billing_exhaustion
from fused_memory.utils.mem0_content_keys import mem0_payload_text

if TYPE_CHECKING:
    from fused_memory.backends.mem0_client import Mem0Backend

logger = logging.getLogger(__name__)


def metadata_row_text(row: Mapping[str, Any]) -> str:
    """The text of one ``get_memories_by_metadata`` row, or ``''``.

    That row is ``{'id', 'created_at', 'metadata'}``
    (``backends/mem0_client.py::Mem0Backend._normalise_point``) with no
    top-level text key: the text lives only inside the ``metadata`` payload,
    read by ``utils/mem0_content_keys.py::mem0_payload_text``.
    """
    payload = row.get('metadata')
    return mem0_payload_text(payload) if isinstance(payload, dict) else ''


def serialize_temporal(
    valid_at: Any,
    invalid_at: Any,
) -> dict[str, str | None] | None:
    """Serialize valid_at/invalid_at to an ISO 8601 dict or None.

    Returns None when both values are None (common case — no temporal context).
    Uses .isoformat() when available, falls back to str() for pre-serialized strings
    or other types.
    """
    if valid_at is None and invalid_at is None:
        return None

    def _to_iso(v: Any) -> str | None:
        if v is None:
            return None
        if hasattr(v, 'isoformat'):
            return v.isoformat()
        return str(v)

    return {
        'valid_at': _to_iso(valid_at),
        'invalid_at': _to_iso(invalid_at),
    }


def created_at_to_utc_iso(created_at: datetime | None) -> str | None:
    """Serialize an episode's or edge's created_at to canonical UTC ISO-8601, or None.

    str(created_at) preserves the stored UTC offset (and uses a space
    separator), so emitted-string order can diverge from instant order
    when episodes carry differing offsets. Normalizing to UTC ISO-8601
    makes the emitted strings sort lexically iff the instants do. Naive
    (tzinfo-less) values are assumed to already be UTC, matching
    retrieve_episodes' own naive-datetime handling.
    """
    if created_at is None:
        return None
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=UTC)
    return created_at.astimezone(UTC).isoformat()


def node_to_dict(n: Any) -> dict:
    """Normalize a Graphiti node into get_entity's node dict shape.

    Accepts either a dict (exact-match path, from graphiti.get_nodes_by_exact_name)
    or an object with attributes (fuzzy-match path, from graphiti.search_nodes).
    Missing/None 'labels' default to [] in both cases.
    """
    if isinstance(n, dict):
        uuid, name, summary, labels = n.get('uuid'), n.get('name'), n.get('summary'), n.get('labels')
    else:
        uuid = getattr(n, 'uuid', None)
        name = getattr(n, 'name', None)
        summary = getattr(n, 'summary', None)
        labels = getattr(n, 'labels', None)
    return {'uuid': uuid, 'name': name, 'summary': summary, 'labels': labels or []}


def edge_to_dict(e: Any) -> dict:
    """Normalize a Graphiti edge into get_entity's edge dict shape.

    Accepts either a dict (exact-match path, from graphiti.get_valid_edges_for_node —
    a DatedEdgeDict {uuid, fact, name, valid_at, invalid_at} carrying the stored
    ISO-8601 validity window) or an object with attributes (fuzzy-match path, from
    graphiti.search — a graphiti_core EntityEdge with valid_at/invalid_at). Both
    shapes map their window through serialize_temporal.
    """
    if isinstance(e, dict):
        return {
            'uuid': e.get('uuid'),
            'fact': e.get('fact', ''),
            'temporal': serialize_temporal(e.get('valid_at'), e.get('invalid_at')),
        }
    return {
        'uuid': getattr(e, 'uuid', None),
        'fact': getattr(e, 'fact', str(e)),
        'temporal': serialize_temporal(
            getattr(e, 'valid_at', None),
            getattr(e, 'invalid_at', None),
        ),
    }


# Defensive: resolve the embedding-provider's RateLimitError class at module
# load. If the openai SDK is absent or its exception hierarchy is renamed,
# is_rate_limit_or_quota_error still works via its duck-typed fallback checks
# below rather than raising an ImportError.
try:
    from openai import RateLimitError as _OpenAIRateLimitError
except Exception:
    _OpenAIRateLimitError = None


def is_rate_limit_or_quota_error(exc: BaseException) -> bool:
    """Return True if *exc* represents an embedding-provider rate-limit or quota error.

    Matches ANY ``openai.RateLimitError`` and any duck-typed
    ``status_code == 429``, so a transient too-many-requests rate limit and
    exhausted credits are deliberately ONE condition here. get_entity's
    degraded fallback is fine with that because it has no retry loop of its
    own: on a match it degrades immediately rather than retrying, for either
    cause. Callers that must tell the two apart ask
    ``provider_billing.py::classify_billing_exhaustion`` directly.

    The quota half is that classifier's verdict, so the rules for reading
    ``insufficient_quota`` (through a wrapper's ``__cause__``, structured
    fields over a message substring, task 2448) have one home.

    Never matches a bare BaseException (e.g. ``asyncio.CancelledError``,
    ``KeyboardInterrupt``, ``SystemExit``) — those are structured-concurrency
    shutdown signals, not application-level errors, and must always
    propagate unchanged.
    """
    if not isinstance(exc, Exception):
        return False
    if _OpenAIRateLimitError is not None and isinstance(exc, _OpenAIRateLimitError):
        return True
    if getattr(exc, 'status_code', None) == 429:
        return True
    return classify_billing_exhaustion(exc) is not None


def graphiti_degraded_entity_result() -> dict:
    """Return get_entity's degraded-fallback superset dict.

    Centralizes the {'nodes': [], 'edges': [], 'degraded': True,
    'failed_stores': [...]} shape so get_entity's exact-match and
    fuzzy-fallback degrade sites (see get_entity) cannot drift apart.
    Deliberately NOT shared with search()'s degraded convention
    (memory_service.py's SearchResults / search() failed_stores
    construction): that path returns a SearchResults list-subclass, not a
    plain dict, and the two shapes are intentionally different types.
    """
    return {
        'nodes': [],
        'edges': [],
        'degraded': True,
        'failed_stores': [SourceStore.graphiti.value],
    }


def degrade_or_reraise(exc: Exception, name: str) -> dict:
    """Classify *exc*: return get_entity's degraded superset dict, or re-raise.

    Shared by get_entity's exact-match and fuzzy-fallback ``except`` blocks
    (task 2448 review) so the classification guard, warning log, and
    degraded-dict return can't drift apart between the two call sites.
    Re-raises *exc* unchanged (same object, so callers still see the
    original type/traceback) when ``is_rate_limit_or_quota_error(exc)`` is
    False.

    The warning log deliberately does not hardcode "429": the
    message-substring fallback branch of ``is_rate_limit_or_quota_error``
    can match an error that carries no ``status_code`` attribute at all, so
    asserting 429 unconditionally would misdescribe that classification path
    (task 2448 review). It logs the exception's actual
    ``getattr(exc, 'status_code', None)`` instead.
    """
    if not is_rate_limit_or_quota_error(exc):
        raise exc
    logger.warning(
        'get_entity degraded: rate-limit/quota error for %r (status_code=%s): %s',
        name,
        getattr(exc, 'status_code', None),
        exc,
    )
    return graphiti_degraded_entity_result()


def store_failure_diagnostics(
    store: SourceStore,
    exc: BaseException | None,
    *,
    query: str,
    project_id: str,
    reason: str,
) -> dict:
    """Build a structured failure-diagnostics dict for a degraded search() store.

    Called from search() for both root-cause variants a selected store can hit:
    ``reason='exception'`` when the store's search task raised (see search()'s
    per-task except block), and ``reason='timeout'`` when the store's task was
    still pending when the OUTER ``search_timeout_seconds`` asyncio.wait deadline
    elapsed and was cancelled (there, *exc* is None — there is no exception object,
    only the fact of the timeout).

    INNER vs OUTER TIMEOUT, and why ``reason`` is the only discriminator.  A
    BACKEND read timeout from either store (``Mem0Backend.search`` or
    ``GraphitiBackend.search`` exceeding ``backend_read_timeout_seconds``, tasks
    5265 / 5699) arrives at the ``'exception'`` branch, where it used to be
    swallowed into an empty response and never reach here at all.  Both
    variants carry ``error_type='TimeoutError'``, so they are told apart ONLY by
    ``reason``: inner backend read timeout → ``'exception'``; outer fan-out
    deadline → ``'timeout'``.  The inner one additionally carries a non-empty
    ``error`` naming the store, operation and budget, because both backends
    raise through ``backends/timeout_budget.py::await_within`` rather than
    letting ``asyncio.wait_for``'s empty-stringifying ``TimeoutError`` through.

    This is the diagnosability fix for task 2653: search()'s prior degraded-path
    WARNING carried only ``{'store': ..., 'error': str(e)}`` — no exception type, no
    query shape, no rate-limit/quota classification — which left a recurring
    degradation unattributable even though get_status/`/health` reported the store
    as connected (a query-execution failure, not a connectivity loss). Returns a
    plain dict (not raised, not logged) so callers can both log it and collect it
    into SearchResults.failure_diagnostics without doing either twice.

    Args:
        store: Which store failed.
        exc: The raised exception, or None for the outer-timeout variant (there,
            error_type/error describe the timeout itself rather than a real
            exception object).
        query: The search query text — only its length is recorded (``query_len``),
            never its content.  Diagnostics are logged and shipped off-box, so
            they stay content-free by design; this is deliberately NOT the
            write journal's rule, which since task 3212 records the query text
            (bounded by ``read_telemetry.SEARCH_TELEMETRY_MAX_QUERY_CHARS``)
            into a local SQLite file that nothing ships.
        project_id: The project scope the search ran under. Deliberately embedded
            in every per-store dict (even though one search() call shares a single
            project_id across all its diagnostics) so each entry is independently
            self-describing — a log shipper or downstream consumer reading one
            failure_diagnostics entry (e.g. off a WARNING's ``extra``) never needs
            to join back against the parent SearchResults or the enclosing
            search() call's scope to know which project it came from.
        reason: ``'exception'`` or ``'timeout'`` — which degrade variant produced
            this diagnostic.

    Returns:
        dict with keys: store, reason, error_type, error, rate_limit_or_quota,
        billing_exhausted (the exhausted ``BillingSource`` value, or None),
        query_len, project_id.
    """
    return {
        'store': store.value,
        'reason': reason,
        'error_type': type(exc).__name__ if exc is not None else 'TimeoutError',
        'error': (str(exc)[:500] if exc is not None else 'search_timeout'),
        'rate_limit_or_quota': is_rate_limit_or_quota_error(exc) if exc is not None else False,
        'billing_exhausted': billing_source_of(exc),
        'query_len': len(query),
        # Intentionally repeated per-entry (not deduped onto SearchResults) so
        # each diagnostic stays self-contained for independent log consumption —
        # see the `project_id` Args note above.
        'project_id': project_id,
    }


async def count_memories_by_metadata(
    mem0: Mem0Backend,
    project_id: str,
    filters: dict,
) -> int:
    """Deterministic Mem0 count for the given metadata equality filters.

    Use this when you need a reliable key-equality lookup instead of
    semantic search — e.g. counting persistence markers or escalation
    markers keyed by ``flag_id``.  Goes through ``Mem0Backend.count_by_metadata``
    which talks to Qdrant's count API directly with a payload filter, so
    the result is exact rather than top-N-bounded.

    A ``task_id`` filter is normalized to str here too (task 2620
    amendment), symmetric with the add_memory/add_system_record
    write-side coercion — see ``normalize_task_id_metadata``'s
    docstring. This protects a caller that queries with an int-typed
    task_id filter (forgetting the str convention) against the
    now-str-normalized data those write paths produce — it does NOT
    retroactively make historical int-typed task_id values, or
    anything written by a path that bypasses add_memory/
    add_system_record, matchable. Qdrant's payload filter is
    type-sensitive, so a str-coerced query can only ever match
    str-typed stored data; reaching legacy int-typed rows needs a
    separate backfill/migration, not this read-side coercion.
    """
    scope = Scope(project_id=project_id)
    filters = dict(filters)
    normalize_task_id_metadata(filters)
    return await mem0.count_by_metadata(scope, filters)


async def get_memories_by_metadata(
    mem0: Mem0Backend,
    project_id: str,
    filters: dict,
    limit: int = 1000,
) -> list[dict]:
    """Deterministic (non-semantic) enumeration of Mem0 memories matching *filters*.

    Counterpart to ``count_memories_by_metadata``: where that returns only
    an int, this returns the full list of matching memory dicts so callers
    can inspect IDs, timestamps, and metadata for GC or pool-cap enforcement.

    Goes through ``Mem0Backend.scroll_by_metadata`` which talks to Qdrant's
    scroll API directly with a payload filter — NOT semantic search.  Using
    semantic search for pool GC is the failure mode that caused the
    stage2_cycle_summary pool to grow unboundedly (tasks 20e8c2f1, 45489c2b,
    db2ea69e).

    Returns a list of ``{'id', 'created_at', 'metadata'}`` dicts.

    A ``task_id`` filter is normalized to str here too — see
    ``count_memories_by_metadata`` above and ``normalize_task_id_metadata``'s
    docstring (task 2620 amendment).

    A Qdrant read-timeout is PROPAGATED (raises ``TimeoutError``), not
    returned as ``[]`` — aligning with ``count_memories_by_metadata`` — and
    is surfaced at the MCP boundary as ``{'error', 'error_type':
    'TimeoutError'}`` via the ``@mcp_tool_errors`` decorator.
    """
    scope = Scope(project_id=project_id)
    filters = dict(filters)
    normalize_task_id_metadata(filters)
    return await mem0.scroll_by_metadata(scope, filters, limit)


async def get_memory_by_id(
    mem0: Mem0Backend,
    project_id: str,
    memory_id: str,
) -> dict | None:
    """Raw Mem0 point-id read (content + full payload), non-semantic.

    Fetches a single Mem0 record by its raw Qdrant point-id (the memory
    UUID) via ``Mem0Backend.get_point_by_id`` — bypassing BOTH semantic
    ranking (``search``) and metadata-equality filtering
    (``count_memories_by_metadata`` / ``get_memories_by_metadata``). Distinct
    from the fingerprint-only ``MemoryService.get_memory`` (which returns only
    {category, agent_id, created_at} through the mem0 layer and raises on a
    miss): this returns the full raw payload plus a ready-to-read content
    string.

    Returns ``{'id', 'content', 'metadata'}`` — where ``content`` is the
    first non-empty string among the canonical
    ``utils/mem0_content_keys.py::MEM0_CONTENT_KEYS``
    (``data`` → ``memory`` → ``content``) and ``metadata`` is the FULL
    unprocessed Qdrant payload — or ``None`` on a genuine not-found.

    A Qdrant read-timeout is PROPAGATED (raises ``TimeoutError``), NOT
    collapsed into ``None`` — so the caller can distinguish "memory
    genuinely absent" from "backend timed out" (no-silent-fail invariant);
    surfaced at the MCP boundary as ``{'error', 'error_type': 'TimeoutError'}``.
    """
    scope = Scope(project_id=project_id)
    payload = await mem0.get_point_by_id(memory_id, scope)
    if payload is None:
        return None
    return {'id': memory_id, 'content': mem0_payload_text(payload), 'metadata': payload}


async def get_memories_by_ids(
    mem0: Mem0Backend,
    project_id: str,
    memory_ids: Sequence[str],
) -> dict[str, dict]:
    """Several raw Mem0 point-id reads in ONE batched retrieve: ``{id: record}``.

    The batched sibling of :func:`get_memory_by_id`: each record has the same
    ``{'id', 'content', 'metadata'}`` shape, an absent id is omitted, no ids
    is no read, and a backend fault propagates.
    """
    unique = list(dict.fromkeys(memory_ids))
    if not unique:
        return {}
    payloads = await mem0.get_points_by_ids(unique, Scope(project_id=project_id))
    return {
        memory_id: {'id': memory_id, 'content': mem0_payload_text(payload), 'metadata': payload}
        for memory_id, payload in payloads.items()
    }
