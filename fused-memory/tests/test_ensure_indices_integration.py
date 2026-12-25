"""Live FalkorDB boundary tests for ``ensure_indices`` (task 3707, β).

Requires a running FalkorDB; skipped automatically when one is not reachable.

What only a live graph can show
-------------------------------
``tests/test_ensure_indices.py`` pins the algorithm against mocks, but the whole
reason this PRD exists is that the mocked belief and the real graph disagreed:
upstream's composite ``CREATE INDEX FOR (n:Entity) ON (n.uuid, n.group_id,
n.name, n.created_at)`` is rejected WHOLESALE when any listed property is already
indexed, and ``falkordb_driver.py``'s ``execute_query`` swallows the rejection.
Nothing short of a real FalkorDB proves the per-property form converges where the
composite silently did not.

The three boundary tests, all MEASURED 2026-08-09 before implementation:

1. **Trap state** (an ``Entity(uuid)`` and a ``RELATES_TO(uuid)`` range index, the
   state esc-3375-1 protected as evidence) → 28 statements, 0 failures, and all
   11 previously-lost range fields present afterwards, with ZERO composite range
   statements issued.
2. **Virgin graph** → 30 statements creating all 38 specs, and the full round-trip
   ``normalize_index_records(list_indices(g)) == expected_index_set()`` EXACTLY —
   no missing, no extra.  That exactness is what makes ``already_present ==
   expected_total`` reachable on a re-run; it was not safe to assume, since this
   PRD exists because that round-trip was silently wrong.
3. **Idempotent re-run** → 0 statements, ``created == ()``,
   ``already_present == expected_total``, ``failed == ()``.

Plus the absent-graph case: ``CALL db.indexes()`` against a graph KEY that was
never written raises ``Invalid graph operation on empty key``, and the CREATE
statements auto-create the key — so provisioning from absent is self-healing.

Counts are asserted as DERIVED quantities, never as the literal 28/30/38, so a
graphiti upgrade moves them instead of leaving a stale magic number passing.

Node fulltext indexes are created by ``CREATE FULLTEXT INDEX`` (task 14520, PRD
``plans/falkordb-replica-route-resoak-prd.md`` D5): stopwords are checked by
querying the index, because the catalog's stopwords column is not evidence that
the list is applied.

Graphs and backends come only from ``_falkor_index_live``, which enforces the
live-FalkorDB HAZARD rules.  No test names a real project graph, and there is no
DUMP/RESTORE anywhere.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence

import pytest
import pytest_asyncio
from _falkor_index_live import listed_index_specs, live_backends, scratch_graphs
from _fm_falkor_live import await_index_operational, falkor_skipif

from fused_memory.backends.falkor_indices import expected_index_set, parse_index_statement

pytestmark = [
    falkor_skipif(),
    pytest.mark.integration,
]

#: The 11 range fields the composite form loses silently against the trap state.
#: Named explicitly because "all 11 restored" is the task's user-observable signal.
_TRAP_LOST_RANGE_FIELDS = [
    ('Entity', 'NODE', field) for field in ('uuid', 'group_id', 'name', 'created_at')
] + [
    ('RELATES_TO', 'RELATIONSHIP', field)
    for field in ('uuid', 'group_id', 'name', 'created_at', 'expired_at',
                  'valid_at', 'invalid_at')
]


@pytest_asyncio.fixture
async def scratch():
    """One graph per test: under ``-n auto --dist loadgroup`` a shared one cross-contaminates."""
    async with scratch_graphs('3707_ensure_indices') as make:
        yield make


@pytest_asyncio.fixture
async def live_backend(mock_config):
    """An EMPTY registry is safe: ``ensure_indices`` never consults ``registered_graph_ids``."""
    async with live_backends(mock_config) as make:
        yield make(set())


def _range_statements(statements: list[str]) -> list[str]:
    return [s for s in statements if parse_index_statement(s)[0][3] == 'RANGE']


def _node_fulltext_text_fields() -> dict[str, tuple[str, ...]]:
    """Each node label graphiti indexes for fulltext, mapped to its indexed fields other than group_id."""
    fields: dict[str, set[str]] = defaultdict(set)
    for label, entity_type, field, index_type in expected_index_set():
        if (entity_type, index_type) == ('NODE', 'FULLTEXT') and field != 'group_id':
            fields[label].add(field)
    return {label: tuple(sorted(names)) for label, names in sorted(fields.items())}


#: A stopword and a content word; ``(hits for 'zebra', hits for 'the')``
#: reads ``(1, 0)`` exactly when the label's stopword list is applied.
STOPWORD_PROBE_TEXT = 'the zebra'
STOPWORD_APPLIED = (1, 0)


async def _seed_stopword_probes(graph, group_id: str, fields_by_label: Mapping[str, Sequence[str]]) -> None:
    """One node per label carrying ``STOPWORD_PROBE_TEXT`` in each of its fields."""
    for label, fields in fields_by_label.items():
        props = dict.fromkeys(fields, STOPWORD_PROBE_TEXT) | {'group_id': group_id}
        await graph.query(f'CREATE (x:{label}) SET x += $props', {'props': props})


async def _fulltext_hits(graph, label: str, term: str) -> int:
    result = await graph.query(
        'CALL db.idx.fulltext.queryNodes($label, $term) YIELD node RETURN count(node)',
        {'label': label, 'term': term},
    )
    return result.result_set[0][0]


async def _stopword_readings(graph, labels) -> dict[str, tuple[int, int]]:
    return {
        label: (await _fulltext_hits(graph, label, 'zebra'), await _fulltext_hits(graph, label, 'the'))
        for label in labels
    }


class TestBoundary1TrapState:
    """The state esc-3375-1 protected: two uuid range indices and nothing else.

    MEASURED: upstream's composite ``Entity`` statement is rejected verbatim
    against this state with ``Attribute 'uuid' is already indexed`` — one
    already-present property costs all four.
    """

    @pytest.mark.asyncio
    async def test_all_eleven_lost_range_fields_are_restored(self, scratch, live_backend):
        name, graph = scratch('trap')
        await graph.query('CREATE INDEX FOR (n:Entity) ON (n.uuid)')
        await graph.query('CREATE INDEX FOR ()-[e:RELATES_TO]-() ON (e.uuid)')
        await await_index_operational(graph)

        result = await live_backend.ensure_indices(group_id=name)
        await await_index_operational(graph)

        assert result.failed == (), f'provisioning the trap state failed: {result.failed}'

        actual = await listed_index_specs(live_backend, name)
        missing_after = [
            (label, entity_type, field)
            for label, entity_type, field in _TRAP_LOST_RANGE_FIELDS
            if (label, entity_type, field, 'RANGE') not in actual
        ]
        assert missing_after == [], (
            f'range fields still missing after provisioning: {missing_after}'
        )

    @pytest.mark.asyncio
    async def test_no_composite_range_statement_is_ever_issued(self, scratch, live_backend):
        """Boundary test 1's negative half, observed live rather than inferred.

        Each issued RANGE statement is parsed back through α's own parser and must
        fan out to exactly ONE spec.  Upstream's ``Entity`` statement fans out to
        4 and its ``RELATES_TO`` one to 7.
        """
        name, graph = scratch('no_composite')
        await graph.query('CREATE INDEX FOR (n:Entity) ON (n.uuid)')
        await graph.query('CREATE INDEX FOR ()-[e:RELATES_TO]-() ON (e.uuid)')
        await await_index_operational(graph)

        result = await live_backend.ensure_indices(group_id=name)
        await await_index_operational(graph)

        assert result.statements, 'the trap state must have produced work to do'
        for statement in _range_statements(result.statements):
            specs = parse_index_statement(statement)
            assert len(specs) == 1, f'composite RANGE statement issued: {statement}'


class TestBoundary2VirginGraph:
    """A graph that exists but carries no indices."""

    @pytest.mark.asyncio
    async def test_creates_the_whole_expected_set_and_round_trips_exactly(
        self, scratch, live_backend,
    ):
        """The EXACTNESS half was verified, not assumed.

        ``normalize_index_records(list_indices(g)) == expected_index_set()`` with
        nothing missing AND nothing extra is what makes ``already_present ==
        expected_total`` reachable on the re-run.  Assuming it would have been
        exactly the mistake this PRD exists to correct — that round-trip was
        silently wrong before task 3706.
        """
        expected = expected_index_set()
        name, graph = scratch('virgin')
        await graph.query('CREATE (:Probe {seed: 1})')  # make the KEY exist, no indices

        result = await live_backend.ensure_indices(group_id=name)
        await await_index_operational(graph)

        assert result.failed == (), f'provisioning a virgin graph failed: {result.failed}'
        assert result.already_present == 0
        assert len(result.created) == result.expected_total == len(expected)
        assert [s for s in result.statements if 'createNodeIndex' in s] == [], (
            'FalkorDB 6.x refuses the createNodeIndex procedure (FalkorDB#2540)'
        )

        actual = await listed_index_specs(live_backend, name)
        assert expected - actual == set(), f'missing after provisioning: {expected - actual}'
        assert actual - expected == set(), f'unexpected after provisioning: {actual - expected}'


class TestNodeFulltextStopwords:
    """A node fulltext index created by DDL applies graphiti's stopwords, and stays repairable."""

    @pytest.mark.asyncio
    async def test_the_probe_finds_a_stopword_where_no_list_applies(self, scratch):
        """The control: without it, 'the' finding nothing could mean the probe never finds anything."""
        _name, graph = scratch('stopword_control')
        await _seed_stopword_probes(graph, 'control', {'StopwordControl': ('name',)})
        await graph.query('CREATE FULLTEXT INDEX FOR (n:StopwordControl) ON (n.name)')
        await await_index_operational(graph)

        assert await _stopword_readings(graph, ['StopwordControl']) == {'StopwordControl': (1, 1)}

    @pytest.mark.asyncio
    async def test_stopwords_apply_on_every_node_fulltext_label(self, scratch, live_backend):
        labels = _node_fulltext_text_fields()
        assert {'Entity', 'Episodic', 'Community'} <= set(labels)
        name, graph = scratch('stopwords')
        await _seed_stopword_probes(graph, name, labels)

        result = await live_backend.ensure_indices(group_id=name)
        await await_index_operational(graph)

        assert result.failed == (), f'provisioning failed: {result.failed}'
        assert await _stopword_readings(graph, labels) == dict.fromkeys(labels, STOPWORD_APPLIED)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('label', list(_node_fulltext_text_fields()))
    async def test_a_dropped_property_is_recreated_alone_and_stopwords_still_apply(
        self, scratch, live_backend, label,
    ):
        """Every whole-label form is refused on a partly covered label (measured), so this needs the bare DDL."""
        labels = _node_fulltext_text_fields()
        field = labels[label][0]
        dropped = (label, 'NODE', field, 'FULLTEXT')
        name, graph = scratch('repair')
        await _seed_stopword_probes(graph, name, labels)
        first = await live_backend.ensure_indices(group_id=name)
        await await_index_operational(graph)
        assert first.failed == (), f'first provisioning failed: {first.failed}'

        await graph.query(f'DROP FULLTEXT INDEX FOR (n:{label}) ON (n.{field})')
        await await_index_operational(graph)
        assert dropped not in await listed_index_specs(live_backend, name)

        second = await live_backend.ensure_indices(group_id=name)
        await await_index_operational(graph)

        assert second.failed == (), f'repair failed: {second.failed}'
        assert second.created == (dropped,)
        assert await listed_index_specs(live_backend, name) == expected_index_set()
        assert await _stopword_readings(graph, labels) == dict.fromkeys(labels, STOPWORD_APPLIED)


class TestBoundary3IdempotentRerun:
    """Running twice writes nothing the second time."""

    @pytest.mark.asyncio
    async def test_second_run_issues_no_statements_at_all(self, scratch, live_backend):
        name, graph = scratch('idempotent')
        await graph.query('CREATE (:Probe {seed: 1})')

        first = await live_backend.ensure_indices(group_id=name)
        await await_index_operational(graph)
        assert first.failed == ()

        second = await live_backend.ensure_indices(group_id=name)

        assert second.created == ()
        assert second.failed == ()
        assert second.statements == ()
        assert second.already_present == second.expected_total
        assert second.changed is False


class TestAbsentGraphLive:
    """A registered project whose graph key was never written.

    PRD D6 names ``autotrade`` and ``mission_control`` as exactly this, and γ's
    first-write choke point hits it — so the measured ``Invalid graph operation on
    empty key`` from ``CALL db.indexes()`` must not escape.
    """

    @pytest.mark.asyncio
    async def test_provisions_from_absent_rather_than_raising(self, scratch, live_backend):
        expected = expected_index_set()
        # Deliberately never written to: select_graph alone creates no KEY.
        name, graph = scratch('absent')

        result = await live_backend.ensure_indices(group_id=name)
        await await_index_operational(graph)

        assert result.failed == (), f'provisioning an absent graph failed: {result.failed}'
        assert result.already_present == 0
        assert len(result.created) == result.expected_total == len(expected)
