"""Unit tests for the topic-anchored canonical recall transform (task 3111).

Covers the ``MemoryResult.topic_anchored`` retrieval-state field, the pure,
synchronous selectors in ``services/topic_anchor.py``, and ``apply_topic_anchor``,
the pin itself, driven directly over real post-RRF hits and a fake lookup.  The
service-seam composition lives in ``test_memory_service_topic_anchored_recall.py``;
the MCP composition proof lives in ``tests/server/test_topic_anchored_recall_mcp.py``.
"""

from __future__ import annotations

import asyncio
import copy
import logging
import types
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _child_rule_cases import NOT_A_CHILD
from _topic_anchor_payloads import CANONICAL_BODY, CANONICAL_ID, TOPIC, canonical_payload
from shared.testing_virtual_clock import virtual_clock_test

from fused_memory.memory_metadata import CHILD_KINDS
from fused_memory.models.enums import MemoryCategory, SourceStore
from fused_memory.models.memory import MemoryResult
from fused_memory.services.topic_anchor import (
    _DEFAULT_TOPIC_ANCHOR_ENABLED,
    _MAX_ANCHOR_TOPICS,
    apply_topic_anchor,
    extract_anchor_topics,
    resolve_topic_anchor_enabled,
    select_canonical_payload,
)

# Only a mapping can stand as a scroll payload's metadata; the non-mapping
# rows are pinned by memory_metadata's own TestChildParentId.
_NOT_A_CHILD_MAPPINGS = tuple(
    (label, meta) for label, meta in NOT_A_CHILD if isinstance(meta, dict)
)


def _result(
    id_: str = 'm1',
    *,
    topic: object = 'harness-layout-gate-decision-rule',
    source_store: SourceStore = SourceStore.mem0,
    category: MemoryCategory | None = MemoryCategory.procedural_knowledge,
    content: str = 'a sibling record on the consolidated topic',
    store_score: float | None = None,
    store_rank: int | None = None,
    relevance_score: float = 0.0,
) -> MemoryResult:
    """Build a real post-RRF MemoryResult, mirroring
    ``tests/server/write_triage_harness.py::search_candidate``.

    *topic* is placed in ``metadata['topic']`` verbatim — including sentinel
    ``...`` to mean "omit the key entirely" — so the selector's defensive
    type handling is exercised against real Pydantic objects, not dicts.
    *store_score* and *store_rank*, when given, are stamped into metadata as
    ``MemoryReads._search_mem0`` stamps them.
    """
    metadata: dict = {}
    if topic is not ...:
        metadata['topic'] = topic
    if store_rank is not None:
        metadata['store_rank'] = store_rank
    if store_score is not None:
        metadata['store_score'] = store_score
    return MemoryResult(
        id=id_,
        content=content,
        category=category,
        source_store=source_store,
        relevance_score=relevance_score,
        metadata=metadata,
    )


class TestMemoryResultTopicAnchoredField:
    """Pin ``topic_anchored`` as a real, always-present field on MemoryResult."""

    def test_defaults_to_false_when_not_supplied(self):
        """An ordinary search result is not topic-anchored unless the pin says so."""
        result = MemoryResult(
            id='m1',
            content='an ordinary ranked result',
            category=MemoryCategory.procedural_knowledge,
            source_store=SourceStore.mem0,
        )

        assert result.topic_anchored is False

    def test_true_round_trips_through_model_dump(self):
        """The search MCP tool surfaces results via model_dump(), so the flag must survive it."""
        result = MemoryResult(
            id='m1',
            content='the canonical, promoted into the window by rule',
            category=MemoryCategory.procedural_knowledge,
            source_store=SourceStore.mem0,
            topic_anchored=True,
        )

        assert result.topic_anchored is True
        assert result.model_dump()['topic_anchored'] is True

    def test_key_present_in_model_dump_even_when_false(self):
        """Consumers may read the key unconditionally — it is never omitted."""
        result = MemoryResult(
            id='m1',
            content='an ordinary ranked result',
            category=MemoryCategory.procedural_knowledge,
            source_store=SourceStore.mem0,
        )

        dumped = result.model_dump()
        assert 'topic_anchored' in dumped
        assert dumped['topic_anchored'] is False


class TestExtractAnchorTopics:
    """The pure, synchronous topic selector that decides what to look up."""

    def test_returns_distinct_mem0_topics_in_rank_order(self):
        """First-seen (rank) order is the contract — results arrive already sorted."""
        results = [
            _result('m1', topic='topic-a'),
            _result('m2', topic='topic-b'),
            _result('m3', topic='topic-c'),
        ]

        assert extract_anchor_topics(results, max_topics=3) == ['topic-a', 'topic-b', 'topic-c']

    def test_ignores_graphiti_sourced_results(self):
        """metadata.topic is a Mem0 vocabulary key; a Graphiti row can never anchor."""
        results = [
            _result('g1', topic='graphiti-topic', source_store=SourceStore.graphiti),
            _result('m1', topic='mem0-topic'),
        ]

        assert extract_anchor_topics(results, max_topics=3) == ['mem0-topic']

    def test_ignores_missing_empty_and_non_str_topics(self):
        """Raw payload values are not schema-enforced at read time — degrade, never raise."""
        results = [
            _result('m1', topic=...),
            _result('m2', topic=''),
            _result('m3', topic=7),
            _result('m4', topic=['topic-a']),
            _result('m5', topic=None),
            _result('m6', topic=True),
            _result('m7', topic='real-topic'),
        ]

        assert extract_anchor_topics(results, max_topics=5) == ['real-topic']

    def test_deduplicates_repeats_preserving_first_seen_order(self):
        """Nine siblings on one topic must cost ONE lookup, not nine."""
        results = [
            _result('m1', topic='topic-a'),
            _result('m2', topic='topic-b'),
            _result('m3', topic='topic-a'),
            _result('m4', topic='topic-b'),
            _result('m5', topic='topic-c'),
        ]

        assert extract_anchor_topics(results, max_topics=5) == ['topic-a', 'topic-b', 'topic-c']

    def test_truncates_to_max_topics(self):
        """The cap is a blast-radius bound on backend round-trips per search."""
        results = [_result(f'm{i}', topic=f'topic-{i}') for i in range(10)]

        assert extract_anchor_topics(results, max_topics=3) == ['topic-0', 'topic-1', 'topic-2']

    def test_empty_input_returns_empty_list(self):
        """The zero-cost path: no results means no topics means no I/O."""
        assert extract_anchor_topics([], max_topics=3) == []

    def test_no_topics_returns_empty_list(self):
        """The common case on the live corpus today — must short-circuit to no I/O."""
        results = [_result('m1', topic=...), _result('m2', topic=...)]

        assert extract_anchor_topics(results, max_topics=3) == []


def _payload(
    id_: str = 'c1',
    *,
    created_at: object = '2026-08-01T00:00:00+00:00',
    metadata: object = ...,
    **meta_overrides: object,
) -> dict:
    """Build a raw scroll dict of the shape get_memories_by_metadata returns.

    ``{'id', 'created_at', 'metadata': <FULL raw Qdrant payload>}`` — note the
    metadata is the unprocessed payload, so its keys and value types are NOT
    schema-enforced here.  Pass ``metadata=`` explicitly to inject a malformed
    (absent/non-dict) payload; otherwise *meta_overrides* build a well-formed
    one, with ``...`` meaning "omit this key".
    """
    if metadata is ...:
        base: dict = {
            'canonical': True,
            'topic': 'harness-layout-gate-decision-rule',
            'category': 'procedural_knowledge',
            'data': 'the consolidated canonical body',
        }
        for key, value in meta_overrides.items():
            if value is ...:
                base.pop(key, None)
            else:
                base[key] = value
        metadata = base
    return {'id': id_, 'created_at': created_at, 'metadata': metadata}


class TestSelectCanonicalPayload:
    """The pure selector that picks WHICH scrolled payload gets pinned."""

    def test_selects_the_strictly_canonical_payload(self):
        """canonical is a validated bool; the read side matches on identity."""
        payloads = [
            _payload('c0', canonical=...),
            _payload('c1', canonical=True),
        ]

        selected = select_canonical_payload(payloads, allowed_categories=None,
                                            include_planned=False)

        assert selected is not None
        assert selected['id'] == 'c1'

    def test_truthy_non_bools_are_rejected(self):
        """`1 == True` in Python, so truthiness would admit an int as canonical.

        Mirrors the write-side predicate at memory_service.py:940
        (``meta.get('canonical') is not True``) so both sides of the vocabulary
        agree on what "canonical" means.
        """
        for truthy in (1, 'true', 'True', 'yes', [1], 1.0):
            payloads = [_payload('c1', canonical=truthy)]

            assert select_canonical_payload(
                payloads, allowed_categories=None, include_planned=False
            ) is None, f'{truthy!r} must not read as canonical'

    def test_returns_none_when_nothing_is_canonical(self):
        payloads = [_payload('c1', canonical=False), _payload('c2', canonical=...)]

        assert select_canonical_payload(
            payloads, allowed_categories=None, include_planned=False
        ) is None

    def test_returns_none_for_empty_input(self):
        assert select_canonical_payload(
            [], allowed_categories=None, include_planned=False
        ) is None

    def test_allowed_categories_excludes_out_of_scope_canonicals(self):
        """Anchoring may change WHICH member of the permitted set is returned, never widen it."""
        payloads = [_payload('c1', category='observations_and_summaries')]

        assert select_canonical_payload(
            payloads,
            allowed_categories={'procedural_knowledge'},
            include_planned=False,
        ) is None

    def test_allowed_categories_none_permits_any_category(self):
        """An unscoped search filters nothing, so neither does the pin."""
        payloads = [_payload('c1', category='observations_and_summaries')]

        selected = select_canonical_payload(payloads, allowed_categories=None,
                                            include_planned=False)

        assert selected is not None and selected['id'] == 'c1'

    def test_planned_payloads_excluded_unless_include_planned(self):
        payloads = [_payload('c1', planned=True)]

        assert select_canonical_payload(
            payloads, allowed_categories=None, include_planned=False
        ) is None
        included = select_canonical_payload(
            payloads, allowed_categories=None, include_planned=True
        )
        assert included is not None and included['id'] == 'c1'

    def test_child_shaped_payloads_excluded_even_when_canonical(self):
        """A child would be folded into its PARENT at index 0 by grouped_read.

        ``grouped_read._suppress_child`` (:685-691) runs AFTER
        ``MemoryService.search``, so pinning a child-shaped record would let
        the boundary silently swap slot 0 for that record's parent — a
        different record than the one the pin selected.  Exclude at selection
        time rather than relying on well-formed writes.
        """
        for kind in sorted(CHILD_KINDS):
            payloads = [_payload('c1', kind=kind, parent_id='parent-uuid-0001')]

            assert select_canonical_payload(
                payloads, allowed_categories=None, include_planned=False
            ) is None, f'child-shaped {kind} must not be pinned'

    @pytest.mark.parametrize(
        ('label', 'meta'),
        _NOT_A_CHILD_MAPPINGS,
        ids=[label for label, _ in _NOT_A_CHILD_MAPPINGS],
    )
    def test_the_shared_not_a_child_table_is_pinnable(self, label, meta):
        """Every mapping shape the child rule calls 'not a child' stays pinnable."""
        payloads = [_payload('c1', **meta)]

        selected = select_canonical_payload(
            payloads, allowed_categories=None, include_planned=False
        )

        assert selected is not None, label
        assert selected['id'] == 'c1', label

    def test_child_kind_without_parent_id_is_not_child_shaped(self):
        """BOTH halves are required — a kind alone cannot be suppressed upward."""
        for parent_id in (..., '', None, 7, []):
            payloads = [_payload('c1', kind='amendment', parent_id=parent_id)]

            selected = select_canonical_payload(
                payloads, allowed_categories=None, include_planned=False
            )
            assert selected is not None, f'parent_id={parent_id!r} is not a real parent link'
            assert selected['id'] == 'c1'

    def test_parent_id_without_child_kind_is_not_child_shaped(self):
        """Ditto the other half — a non-child kind is never suppressed."""
        for kind in (..., '', None, 7, 'decision'):
            payloads = [_payload('c1', kind=kind, parent_id='parent-uuid-0001')]

            selected = select_canonical_payload(
                payloads, allowed_categories=None, include_planned=False
            )
            assert selected is not None, f'kind={kind!r} is not a child kind'

    def test_tie_break_is_most_recent_then_lowest_id(self):
        """Duplicate canonicals are REACHABLE, not theoretical.

        3198's per-(project, topic) uniqueness enforcement ships warn-mode
        first (``memory_metadata.enforce`` defaults false), so two canonicals
        on one topic can land via ordinary writes. The selector must still
        return ONE record, deterministically.
        """
        older = _payload('a-old', created_at='2026-08-01T00:00:00+00:00')
        newer = _payload('b-new', created_at='2026-08-09T00:00:00+00:00')

        selected = select_canonical_payload([older, newer], allowed_categories=None,
                                            include_planned=False)

        assert selected is not None and selected['id'] == 'b-new'

    def test_tie_break_falls_through_to_lowest_id(self):
        """Same timestamp: the id is the total-order tiebreak."""
        same_time = '2026-08-09T00:00:00+00:00'
        payloads = [
            _payload('zzz', created_at=same_time),
            _payload('aaa', created_at=same_time),
            _payload('mmm', created_at=same_time),
        ]

        selected = select_canonical_payload(payloads, allowed_categories=None,
                                            include_planned=False)

        assert selected is not None and selected['id'] == 'aaa'

    def test_tie_break_is_stable_across_input_permutations(self):
        """Order-independence is the point — scroll order is not guaranteed."""
        import itertools

        payloads = [
            _payload('a-old', created_at='2026-08-01T00:00:00+00:00'),
            _payload('b-new', created_at='2026-08-09T00:00:00+00:00'),
            _payload('c-new', created_at='2026-08-09T00:00:00+00:00'),
        ]

        selections = [
            select_canonical_payload(list(perm), allowed_categories=None,
                                     include_planned=False)
            for perm in itertools.permutations(payloads)
        ]
        assert all(s is not None for s in selections)
        picks = {s['id'] for s in selections if s is not None}

        assert picks == {'b-new'}

    def test_missing_or_non_str_created_at_sorts_oldest_and_never_raises(self):
        """An absent timestamp must not win the recency tie-break, nor crash the sort."""
        payloads = [
            _payload('a-undated', created_at=None),
            _payload('b-dated', created_at='2026-01-01T00:00:00+00:00'),
        ]

        selected = select_canonical_payload(payloads, allowed_categories=None,
                                            include_planned=False)

        assert selected is not None and selected['id'] == 'b-dated'

    def test_malformed_payloads_degrade_to_not_canonical(self):
        """Raw payloads are not schema-enforced at read time — degrade, never raise."""
        malformed = [
            {'id': 'c1', 'created_at': None},                       # no metadata key at all
            {'id': 'c2', 'created_at': None, 'metadata': None},     # metadata None
            {'id': 'c3', 'created_at': None, 'metadata': 'nope'},   # metadata not a dict
            {'id': 'c4', 'created_at': None, 'metadata': []},       # metadata wrong container
            'not-a-dict-at-all',                                    # payload itself malformed
            None,
        ]

        assert select_canonical_payload(
            malformed, allowed_categories=None, include_planned=False
        ) is None

    def test_malformed_payloads_do_not_shadow_a_real_canonical(self):
        """Junk in the scroll result must not suppress the record that IS canonical."""
        payloads = [
            {'id': 'junk', 'metadata': 'nope'},
            None,
            _payload('c1', canonical=True),
        ]

        selected = select_canonical_payload(payloads, allowed_categories=None,
                                            include_planned=False)

        assert selected is not None and selected['id'] == 'c1'

    def test_unhashable_category_under_a_scope_degrades_instead_of_raising(self):
        """`x in some_set` evaluates hash(x) — an unhashable payload value RAISES.

        The metadata here is a FULL raw Qdrant payload with no read-time schema
        enforcement, so a list/dict under the ``category`` key is reachable.  A
        raise is not a fail-open at this seam: MemoryService.search's band is
        ``except (TypeError, AttributeError, NameError): raise``, and the
        near-duplicate pre-check at server/tools.py:3102 re-raises identically —
        so ONE malformed record would hard-fail every category-scoped search
        AND every procedural_knowledge write on that topic.

        ``test_malformed_payloads_degrade_to_not_canonical`` misses this because
        it only ever passes ``allowed_categories=None``, which short-circuits
        the membership test before it can hash anything.
        """
        for unhashable in (['procedural_knowledge'], {'name': 'procedural_knowledge'}):
            payloads = [_payload('c1', category=unhashable)]

            assert select_canonical_payload(
                payloads,
                allowed_categories={'procedural_knowledge'},
                include_planned=False,
            ) is None, f'{unhashable!r} must degrade, not raise'

    def test_hashable_non_str_categories_are_excluded(self):
        """allowed_categories holds category STRINGS, so a non-str never matches.

        ``True`` is called out deliberately: ``True == 1`` in Python, so a
        truthiness- or equality-based guard could admit it.  Exclusion — never
        admission — is the only safe degradation, since allowed_categories is a
        NARROWING the caller asked for.
        """
        for non_str in (1, None, True):
            payloads = [_payload('c1', category=non_str)]

            assert select_canonical_payload(
                payloads,
                allowed_categories={'procedural_knowledge'},
                include_planned=False,
            ) is None, f'{non_str!r} must not read as an allowed category'

    def test_unhashable_category_does_not_shadow_a_real_canonical(self):
        """NO-SHADOW: the guard degrades the junk row only, never the real one.

        Mirrors ``test_malformed_payloads_do_not_shadow_a_real_canonical`` for
        the scoped path — a fix that bailed out of the whole selection on the
        first unreadable category would silently suppress a canonical the
        caller is entitled to.
        """
        payloads = [
            _payload('junk', category=['procedural_knowledge']),
            _payload('c1', category='procedural_knowledge'),
        ]

        selected = select_canonical_payload(
            payloads,
            allowed_categories={'procedural_knowledge'},
            include_planned=False,
        )

        assert selected is not None and selected['id'] == 'c1'

    def test_non_list_payloads_argument_degrades_instead_of_raising(self):
        """The ARGUMENT is guarded too, not just the payload metadata.

        ``get_memories_by_metadata`` is declared to return a list, but the
        docstring's "raises nothing on malformed input" promise is only
        checkable if a non-list argument degrades as well; ``None`` currently
        raises ``TypeError: 'NoneType' object is not iterable`` straight through
        the caller's re-raising band.  Typed ``Any`` on purpose — passing a
        wrongly-typed argument IS the scenario under test.
        """
        malformed_args: list[Any] = [None, {'id': 'c1', 'metadata': {'canonical': True}}]

        for arg in malformed_args:
            assert select_canonical_payload(
                arg, allowed_categories=None, include_planned=False
            ) is None, f'{arg!r} must degrade, not raise'


def _reconciliation(**leaves: object) -> types.SimpleNamespace:
    """A reconciliation-config double built from SimpleNamespace, never MagicMock.

    scripts/check_bare_magicmock_config.py rejects a bare MagicMock config: an
    auto-generated attribute reads as a configured value, so a typo'd knob name
    silently "works" in the test and is inert in production.
    """
    return types.SimpleNamespace(**leaves)


class TestTopicAnchorConfigResolver:
    """The single enable knob, resolved LIVE off the reconciliation config object.

    There is exactly ONE knob here.  The amended task text item (1) explicitly
    DROPS the planned ``topic_anchored_canonical_kinds`` kind-prefix knob and
    the non-empty-``supersedes`` fallback, because ``metadata.canonical`` is now
    the single marker vocabulary — do not add a second resolver.
    """

    def test_returns_config_value_when_present_and_valid(self):
        assert resolve_topic_anchor_enabled(
            _reconciliation(topic_anchored_recall_enabled=False)
        ) is False

    def test_returns_true_when_configured_true(self):
        assert resolve_topic_anchor_enabled(
            _reconciliation(topic_anchored_recall_enabled=True)
        ) is True

    def test_falls_back_to_default_when_reconciliation_is_none(self):
        assert resolve_topic_anchor_enabled(None) == _DEFAULT_TOPIC_ANCHOR_ENABLED

    def test_falls_back_to_default_when_leaf_is_missing(self):
        assert resolve_topic_anchor_enabled(_reconciliation()) == _DEFAULT_TOPIC_ANCHOR_ENABLED

    def test_falls_back_to_default_when_leaf_is_non_bool(self):
        """int 1 and str 'true' are NOT bools — a non-measurement must not gate I/O."""
        for non_bool in (1, 0, 'true', 'false', None, [], {}):
            reconciliation = _reconciliation(topic_anchored_recall_enabled=non_bool)

            assert resolve_topic_anchor_enabled(reconciliation) == _DEFAULT_TOPIC_ANCHOR_ENABLED, (
                f'{non_bool!r} must not read as a configured flag'
            )

    def test_falls_back_to_default_for_unspecced_async_mock(self):
        """An unspecced mock's attributes are Mocks, not bools."""
        assert resolve_topic_anchor_enabled(AsyncMock()) == _DEFAULT_TOPIC_ANCHOR_ENABLED

    def test_falls_back_to_default_for_unspecced_magic_mock(self):
        assert resolve_topic_anchor_enabled(MagicMock()) == _DEFAULT_TOPIC_ANCHOR_ENABLED

    def test_default_is_enabled(self):
        """The transform ships ON — it is a no-op wherever coverage is absent."""
        assert _DEFAULT_TOPIC_ANCHOR_ENABLED is True


# ---------------------------------------------------------------------------
# apply_topic_anchor: the pin, driven directly
# ---------------------------------------------------------------------------

_ANCHOR_LOGGER = 'fused_memory.services.topic_anchor'


def _hit(n: int, *, topic: object = TOPIC, id_: str | None = None,
         content: str | None = None, store_score: float | None = None) -> MemoryResult:
    """The rank-*n* Mem0 hit as ``MemoryReads._search_mem0`` returns it: cosine, rank and RRF value."""
    return _result(
        id_ or f'sibling-{n}',
        topic=topic,
        content=content or f'narrow sibling {n} on the harness layout gate',
        store_score=round(0.89 - 0.01 * n, 4) if store_score is None else store_score,
        store_rank=n,
        relevance_score=1 / (60 + n),
    )


def _canonical_hit(n: int, *, id_: str = CANONICAL_ID, topic: str = TOPIC,
                   store_score: float | None = None) -> MemoryResult:
    """The canonical reached by its own cosine — ranked LAST in its own cluster."""
    hit = _hit(n, topic=topic, id_=id_, content=CANONICAL_BODY, store_score=store_score)
    hit.metadata['canonical'] = True
    return hit


class _FakeLookup:
    """A ``CanonicalLookup`` double recording every call.

    Answers each topic from *by_topic*, else *default*; an exception in either
    place is raised instead of returned.
    """

    def __init__(self, by_topic: dict[str, list[dict] | Exception] | None = None, *,
                 default: list[dict] | Exception | None = None) -> None:
        self.by_topic = by_topic or {}
        self.default = [] if default is None else default
        self.calls: list[tuple[dict, int]] = []

    async def __call__(self, filters: dict, *, limit: int) -> list[dict]:
        self.calls.append((dict(filters), limit))
        outcome = self.by_topic.get(filters['topic'], self.default)
        if isinstance(outcome, Exception):
            raise outcome
        return list(outcome)

    @property
    def filters(self) -> list[dict]:
        return [filters for filters, _ in self.calls]


async def _anchor(hits: list[MemoryResult], lookup: _FakeLookup, *,
                  limit: int = 5) -> list[MemoryResult]:
    return await apply_topic_anchor(
        hits, limit=limit, lookup=lookup, include_planned=False,
        categories=['procedural_knowledge'],
    )


def _ids(results: list[MemoryResult]) -> list[str]:
    return [r.id for r in results]


def _siblings(count: int, **kwargs: Any) -> list[MemoryResult]:
    return [_hit(n, **kwargs) for n in range(1, count + 1)]


class TestApplyTopicAnchor:
    """Boundary row 11: the pin is a function of its arguments, and nothing else."""

    @pytest.mark.asyncio
    async def test_pin_displaces_the_lowest_hit(self):
        lookup = _FakeLookup({TOPIC: [canonical_payload()]})

        pinned = await _anchor(_siblings(9), lookup, limit=5)

        assert len(pinned) == 5
        anchor = pinned[0]
        assert anchor.id == CANONICAL_ID
        assert anchor.topic_anchored is True
        assert anchor.relevance_score == 0.0
        assert 'store_score' not in anchor.metadata
        assert 'store_rank' not in anchor.metadata
        assert _ids(pinned[1:]) == ['sibling-1', 'sibling-2', 'sibling-3', 'sibling-4']

    @pytest.mark.asyncio
    async def test_same_input_gives_same_output_and_never_mutates_it(self):
        """RED against flagging the shared hit in place: the input must stay as given."""
        hits = [*_siblings(8), _canonical_hit(9)]
        snapshot = copy.deepcopy(hits)
        lookup = _FakeLookup({TOPIC: [canonical_payload()]})

        first = await _anchor(hits, lookup, limit=10)
        second = await _anchor(hits, lookup, limit=10)

        assert first[0].id == CANONICAL_ID and first[0].topic_anchored is True
        assert first == second
        assert hits == snapshot
        assert not any(h.topic_anchored for h in hits)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('wiring_bug', [TypeError, AttributeError, NameError])
    async def test_wiring_bugs_propagate(self, wiring_bug):
        """A signature drift must not silently disable the pin behind a WARNING."""
        lookup = _FakeLookup(default=wiring_bug('signature drift'))

        with pytest.raises(wiring_bug):
            await _anchor(_siblings(9), lookup)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('failure', [RuntimeError('qdrant down'), TimeoutError('qdrant scroll')])
    async def test_backend_failure_fails_open_and_names_the_topics(self, failure, caplog):
        """Anchoring is an ENRICHMENT: a failure to enrich is never a failure to retrieve."""
        hits = [_hit(1, topic='topic-a'), _hit(2, topic='topic-b'), *_siblings(7)[2:]]
        lookup = _FakeLookup(default=failure)

        with caplog.at_level(logging.WARNING, logger=_ANCHOR_LOGGER):
            pinned = await _anchor(hits, lookup, limit=5)

        assert pinned == hits[:5]
        assert not any(r.topic_anchored for r in pinned)
        warnings = [r for r in caplog.records
                    if r.name == _ANCHOR_LOGGER and r.levelno == logging.WARNING]
        assert any(
            all(topic in record.getMessage() for topic in ('topic-a', 'topic-b', TOPIC))
            for record in warnings
        )

    @pytest.mark.asyncio
    async def test_no_topic_in_the_window_means_no_lookup(self):
        hits = _siblings(6, topic=...)
        lookup = _FakeLookup({TOPIC: [canonical_payload()]})

        pinned = await _anchor(hits, lookup, limit=5)

        assert lookup.calls == []
        assert pinned == hits[:5]

    @pytest.mark.asyncio
    async def test_lookup_gets_the_canonical_filter_once_per_in_window_topic(self):
        hits = [*_siblings(3), _hit(4, topic='topic-b'), *_siblings(9)[4:]]
        lookup = _FakeLookup()

        await _anchor(hits, lookup, limit=5)

        assert sorted(lookup.filters, key=lambda f: f['topic']) == [
            {'topic': TOPIC, 'canonical': True},
            {'topic': 'topic-b', 'canonical': True},
        ]


class TestTopicPinDedupeAndMoveToFront:
    """The canonical is pinned ONCE, and never rebuilt when it is already present."""

    @pytest.mark.asyncio
    async def test_already_present_canonical_is_moved_not_duplicated(self):
        """limit=10 deliberately: at limit=5 a duplicate at rank 9 would be cut off anyway."""
        lookup = _FakeLookup({TOPIC: [canonical_payload()]})

        pinned = await _anchor([*_siblings(8), _canonical_hit(9)], lookup, limit=10)

        assert _ids(pinned).count(CANONICAL_ID) == 1
        assert len(pinned) == 9, 'a duplicate insert would make this 10'
        assert pinned[0].id == CANONICAL_ID
        assert pinned[0].topic_anchored is True

    @pytest.mark.asyncio
    async def test_moved_result_keeps_its_original_score_and_metadata(self):
        """Move, do not REBUILD: the record's own measured cosine is real data."""
        lookup = _FakeLookup({TOPIC: [canonical_payload()]})

        pinned = (await _anchor([*_siblings(8), _canonical_hit(9)], lookup, limit=5))[0]

        assert pinned.metadata['store_score'] == pytest.approx(0.80)
        assert pinned.metadata['store_rank'] == 9
        assert pinned.relevance_score > 0.0

    @pytest.mark.asyncio
    async def test_nothing_is_displaced_when_anchor_was_already_inside_the_window(self):
        """A move-to-front costs no sibling its slot — only a fresh insert does."""
        hits = [_hit(1), _hit(2), _canonical_hit(3), _hit(4), _hit(5)]
        lookup = _FakeLookup({TOPIC: [canonical_payload()]})

        pinned = await _anchor(hits, lookup, limit=5)

        assert _ids(pinned) == [CANONICAL_ID, 'sibling-1', 'sibling-2', 'sibling-4', 'sibling-5']

    @pytest.mark.asyncio
    async def test_non_pinned_remainder_keeps_relative_order(self):
        """A move-to-front must not otherwise perturb the ranking."""
        lookup = _FakeLookup({TOPIC: [canonical_payload()]})

        pinned = await _anchor([*_siblings(3), _canonical_hit(4)], lookup, limit=10)

        assert _ids(pinned) == [CANONICAL_ID, 'sibling-1', 'sibling-2', 'sibling-3']

    @pytest.mark.asyncio
    async def test_two_topics_resolving_to_one_canonical_pin_it_once(self):
        """Distinct topics may legitimately share a canonical; it is still ONE pin."""
        hits = [_hit(1, topic='topic-a'), _hit(2, topic='topic-b'), _hit(3, topic='topic-a')]
        lookup = _FakeLookup(default=[canonical_payload()])

        pinned = await _anchor(hits, lookup, limit=10)

        assert len(lookup.calls) == 2
        assert _ids(pinned).count(CANONICAL_ID) == 1
        assert pinned[0].id == CANONICAL_ID

    @pytest.mark.asyncio
    async def test_two_topics_with_distinct_canonicals_pin_both(self):
        """The cap is on TOPICS, not on pins; pins land in TOPIC-RANK order."""
        hits = [_hit(1, topic='topic-a'), _hit(2, topic='topic-b')]
        lookup = _FakeLookup({
            'topic-a': [canonical_payload('canonical-a', topic='topic-a')],
            'topic-b': [canonical_payload('canonical-b', topic='topic-b')],
        })

        pinned = await _anchor(hits, lookup, limit=10)

        assert _ids(pinned[:2]) == ['canonical-a', 'canonical-b']
        assert all(r.topic_anchored for r in pinned[:2])


class TestTopicPinScoreContract:
    """The pin must not create — or suppress — a near-duplicate write block.

    ``relevance_score`` is an ordinal RRF value (task 3658); the honest cosine
    is ``metadata['store_score']``, which ``find_near_duplicate_memory`` reads
    and qualifies on ``>= threshold``.  An anchor carrying a synthetic
    ``store_score`` would hard-block every ``procedural_knowledge`` write on a
    consolidated topic, so these tests use the production selector as the
    oracle rather than an implementation detail.
    """

    @staticmethod
    async def _anchored_results(*, hot_sibling: bool = False) -> list[MemoryResult]:
        hits = _siblings(9)
        if hot_sibling:
            # A sibling that IS a genuine near-duplicate of the pending write.
            hits[0] = _hit(1, store_score=0.97)
        return await _anchor(hits, _FakeLookup({TOPIC: [canonical_payload()]}), limit=5)

    @pytest.mark.asyncio
    async def test_pin_does_not_create_a_near_duplicate_match(self):
        from fused_memory.server.near_duplicate_guard import find_near_duplicate_memory

        assert find_near_duplicate_memory(await self._anchored_results(), 0.92) is None

    @pytest.mark.asyncio
    async def test_pin_does_not_suppress_a_real_near_duplicate_match(self):
        from fused_memory.server.near_duplicate_guard import find_near_duplicate_memory

        match = find_near_duplicate_memory(await self._anchored_results(hot_sibling=True), 0.92)

        assert match is not None
        assert match.id == 'sibling-1'

    @pytest.mark.asyncio
    async def test_injected_anchor_carries_no_store_score_at_all(self):
        """ABSENT is not the same as 0.0 — only absent can never qualify."""
        anchor = (await self._anchored_results())[0]

        assert anchor.topic_anchored is True
        assert 'store_score' not in anchor.metadata
        assert 'store_rank' not in anchor.metadata

    @pytest.mark.asyncio
    async def test_injected_anchor_relevance_score_is_zero(self):
        """The pin is by ORDER ONLY — never by an inflated score."""
        assert (await self._anchored_results())[0].relevance_score == 0.0


class TestAnchorTopicsComeFromTheReturnedWindow:
    """Harvest topics from the window the CALLER sees, not from every merged hit.

    A topic carried ONLY by an out-of-window record must not pull in a
    canonical that then displaces an in-window record the caller would have
    been shown.
    """

    @pytest.mark.asyncio
    async def test_out_of_window_topic_does_not_fire_the_pin(self):
        hits = [*_siblings(5, topic=...), _hit(6, topic='topic-b')]
        lookup = _FakeLookup({'topic-b': [canonical_payload('canonical-b', topic='topic-b')]})

        pinned = await _anchor(hits, lookup, limit=5)

        assert lookup.calls == []
        assert _ids(pinned) == [f'sibling-{n}' for n in range(1, 6)]
        assert not any(r.topic_anchored for r in pinned)

    @pytest.mark.asyncio
    async def test_in_window_topic_still_fires(self):
        """The paired positive, so the test above cannot pass by pinning nothing ever."""
        hits = [_hit(1, topic='topic-b'), *_siblings(6, topic=...)[1:]]
        lookup = _FakeLookup({'topic-b': [canonical_payload('canonical-b', topic='topic-b')]})

        pinned = await _anchor(hits, lookup, limit=5)

        assert len(lookup.calls) == 1
        assert pinned[0].id == 'canonical-b'
        assert pinned[0].topic_anchored is True


class TestAnchorLookupsAreConcurrent:
    """The per-topic lookups fan OUT; serialized, the topic cap would cost up to
    ``_MAX_ANCHOR_TOPICS`` round-trips of latency on the hottest read path.
    """

    @virtual_clock_test
    async def test_lookups_overlap_in_flight(self):
        """A barrier only every lookup in flight at once can release.

        On the virtual clock a serialized implementation deadlocks at the
        barrier, the idle loop jumps to the ``wait_for`` deadline, and the test
        fails with a TimeoutError instead of hanging the suite.
        """
        topics = ['topic-a', 'topic-b', 'topic-c']
        barrier = asyncio.Barrier(len(topics))
        calls: list[str] = []

        async def blocking_lookup(filters: dict, *, limit: int) -> list[dict]:
            calls.append(filters['topic'])
            await barrier.wait()
            topic = filters['topic']
            return [canonical_payload(f'canonical-{topic}', topic=topic)]

        hits = [_hit(n, topic=t) for n, t in enumerate(topics, start=1)]
        pinned = await asyncio.wait_for(
            apply_topic_anchor(hits, limit=10, lookup=blocking_lookup, include_planned=False,
                               categories=['procedural_knowledge']),
            timeout=10,
        )

        assert len(calls) == 3
        assert _ids(pinned[:3]) == [f'canonical-{t}' for t in topics]


class TestFailOpenLeavesNoPartialPin:
    """Fail-open is ALL-OR-NOTHING: a failure resolving the second topic must not
    leave the first topic's pin, or its flag, applied anywhere.
    """

    @pytest.mark.asyncio
    async def test_second_topic_failing_reverts_the_first_topics_pin(self, caplog):
        hits = [
            _hit(1, topic='topic-a'),
            _hit(2, topic='topic-b'),
            _canonical_hit(3, id_='canonical-a', topic='topic-a', store_score=0.60),
        ]
        lookup = _FakeLookup({
            'topic-a': [canonical_payload('canonical-a', topic='topic-a')],
            'topic-b': TimeoutError('qdrant scroll'),
        })

        with caplog.at_level(logging.WARNING, logger=_ANCHOR_LOGGER):
            pinned = await _anchor(hits, lookup, limit=10)

        assert _ids(pinned) == ['sibling-1', 'sibling-2', 'canonical-a']
        assert not any(r.topic_anchored for r in [*pinned, *hits])
        assert any('topic-anchored' in record.getMessage() for record in caplog.records)


class TestPinDegradesAndIsBounded:
    """A malformed payload degrades, an untopiced window costs nothing, and the
    topic cap bounds the round-trips.
    """

    @pytest.mark.asyncio
    async def test_malformed_scrolled_category_degrades_rather_than_raising(self):
        """A MALFORMED PAYLOAD IS NOT A WIRING BUG.

        An unhashable ``category`` would raise TypeError on a membership test,
        which the band re-raises; the selector must instead DEGRADE (return
        None), so the pin is skipped like any other non-canonical scroll row.
        """
        malformed = canonical_payload()
        malformed['metadata']['category'] = ['procedural_knowledge']
        lookup = _FakeLookup({TOPIC: [malformed]})

        pinned = await _anchor(_siblings(9), lookup, limit=5)

        assert _ids(pinned) == [f'sibling-{n}' for n in range(1, 6)]
        assert not any(r.topic_anchored for r in pinned)

    @pytest.mark.asyncio
    async def test_a_canonical_that_fails_to_build_fails_open(self, caplog):
        """THE BAND COVERS BUILDING THE PIN, NOT ONLY THE LOOKUP.

        An integer ``id`` passes the selector, then fails MemoryResult
        validation while the anchor is built.  That ValidationError is not a
        wiring bug: one malformed canonical must not fail every search whose
        window carries its topic.
        """
        malformed = canonical_payload()
        malformed['id'] = 123
        hits = _siblings(9)

        with caplog.at_level(logging.WARNING, logger=_ANCHOR_LOGGER):
            pinned = await _anchor(hits, _FakeLookup({TOPIC: [malformed]}), limit=5)

        assert pinned == hits[:5]
        assert not any(r.topic_anchored for r in pinned)
        assert any(r.name == _ANCHOR_LOGGER and r.levelno == logging.WARNING
                   for r in caplog.records)

    @pytest.mark.asyncio
    async def test_no_topics_means_no_lookup(self):
        """THE ZERO-COST PATH, and the common case on the live corpus today."""
        lookup = _FakeLookup()

        await _anchor(_siblings(5, topic=...), lookup, limit=5)

        assert lookup.calls == []

    @pytest.mark.asyncio
    async def test_topic_cap_bounds_the_number_of_lookups(self):
        """More distinct topics than the cap => at most _MAX_ANCHOR_TOPICS round-trips."""
        hits = [_hit(n, topic=f'topic-{n}') for n in range(1, 10)]
        lookup = _FakeLookup()

        await _anchor(hits, lookup, limit=5)

        assert len(lookup.calls) == _MAX_ANCHOR_TOPICS
