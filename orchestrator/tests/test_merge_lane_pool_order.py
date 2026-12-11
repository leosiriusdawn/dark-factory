"""The merge pool's take order and its pick rule, through pool_order's public names.

``order_pool`` lists every buffered request in the order the pool will take
them; ``pick_next`` takes the first one the pick filter admits, applying the
same-files rule only under ``'arrival'``. Requests are plain
``MergeRequest`` objects with explicit ages, the lookup is a table, and the
conflict graphs are built by hand.
"""
from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path

from _merge_intake_fixtures import INTAKE_GIT

from orchestrator.config import OrchestratorConfig
from orchestrator.merge_lane.intake import MERGE_LANES
from orchestrator.merge_lane.pool_order import (
    PoolEntry,
    PoolRanker,
    PoolStanding,
    order_pool,
    pick_next,
)
from orchestrator.merge_lane.types import MergeRequest, QueuedBranch
from orchestrator.suffix_graph import EMPTY_SUFFIX_CONFLICT_GRAPH, SuffixConflictGraph
from orchestrator.task_priority import PINNED, TaskPriority

NOW = 1_800_000_000.0
HOUR = 3600.0


def _request(
    task_id: str, *, lane: str = 'normal', enqueued_at: float = NOW - 10.0,
    first_enqueued_at: float | None = None, request_id: str | None = None,
) -> MergeRequest:
    root = Path('/nonexistent/pool-order')
    return MergeRequest(
        task_id=task_id,
        branch=QueuedBranch.parse(task_id, INTAKE_GIT.branch_prefix),
        worktree=root,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=OrchestratorConfig(project_root=root),
        result=asyncio.get_running_loop().create_future(),
        enqueued_at=enqueued_at,
        merge_first_enqueued_at=first_enqueued_at,
        request_id=request_id or f'mr-{task_id}',
        lane=lane,  # type: ignore[arg-type]
    )


class _Table:
    """A TaskPriorityLookup over a dict, recording every task id it is asked about."""

    def __init__(self, rows: dict[str, TaskPriority] | None = None) -> None:
        self.rows = dict(rows or {})
        self.asked: list[str] = []

    def __call__(self, task_id: str, /) -> TaskPriority:
        self.asked.append(task_id)
        return self.rows.get(task_id, TaskPriority())


def _at(epoch: float) -> datetime:
    return datetime.fromtimestamp(epoch, UTC)


def _ranker(table: _Table, *, promote_after_secs: float | None = None) -> PoolRanker:
    return PoolRanker(lookup=table, promote_after_secs=promote_after_secs, now=NOW)


def _buffers(*requests: MergeRequest) -> dict[str, list[MergeRequest]]:
    lanes: dict[str, list[MergeRequest]] = {lane: [] for lane in MERGE_LANES}
    for req in requests:
        lanes[req.lane].append(req)
    return lanes


def _ids(entries: tuple[PoolEntry, ...]) -> list[str]:
    return [e.request.task_id for e in entries]


def _footprint_graph(*pairs: tuple[str, str]) -> SuffixConflictGraph:
    nodes = tuple(dict.fromkeys(rid for pair in pairs for rid in pair))
    return SuffixConflictGraph(
        nodes=nodes,
        textual_edges=frozenset(),
        footprint_edges=frozenset(frozenset(pair) for pair in pairs),
        conflicts_with_main=frozenset(),
    )


def _everything(entry: PoolEntry) -> bool:
    return True


class TestArrivalOrder:
    async def test_buffer_order_lane_by_lane_without_a_lookup(self):
        normal_1 = _request('n1', lane='normal')
        high_1 = _request('h1', lane='high')
        docs_1 = _request('d1', lane='docs')
        normal_2 = _request('n2', lane='normal')
        high_2 = _request('h2', lane='high')
        table = _Table({'n2': TaskPriority(tier='critical')})

        entries = order_pool(
            _buffers(normal_1, high_1, docs_1, normal_2, high_2), MERGE_LANES,
            order='arrival', ranker=_ranker(table),
        )

        assert entries == (
            PoolEntry('high', high_1), PoolEntry('high', high_2),
            PoolEntry('docs', docs_1),
            PoolEntry('normal', normal_1), PoolEntry('normal', normal_2),
        )
        assert table.asked == []


class TestPriorityOrder:
    async def test_lanes_stay_ahead_of_tiers(self):
        """Boundary row 4: a pinned normal request follows a low-tier high-lane one."""
        pinned = _request('pinned', lane='normal')
        low_high_lane = _request('low', lane='high')
        table = _Table({
            'pinned': TaskPriority(tier=PINNED, pin_order=0),
            'low': TaskPriority(tier='low'),
        })

        entries = order_pool(
            _buffers(pinned, low_high_lane), MERGE_LANES, order='priority', ranker=_ranker(table),
        )

        assert _ids(entries) == ['low', 'pinned']

    async def test_each_lane_sorts_by_tier(self):
        low = _request('low')
        critical = _request('critical')
        medium = _request('medium')
        table = _Table({
            'low': TaskPriority(tier='low'),
            'critical': TaskPriority(tier='critical'),
            'medium': TaskPriority(tier='medium'),
        })

        entries = order_pool(
            _buffers(low, medium, critical), MERGE_LANES, order='priority', ranker=_ranker(table),
        )

        assert _ids(entries) == ['critical', 'medium', 'low']

    async def test_equal_keys_break_on_request_id(self):
        anchor = _at(NOW - HOUR)
        later = _request('t-later', request_id='mr-b')
        sooner = _request('t-sooner', request_id='mr-a')
        table = _Table({
            't-later': TaskPriority(tier='high', age_anchor=anchor),
            't-sooner': TaskPriority(tier='high', age_anchor=anchor),
        })

        entries = order_pool(
            _buffers(later, sooner), MERGE_LANES, order='priority', ranker=_ranker(table),
        )

        assert [e.request.request_id for e in entries] == ['mr-a', 'mr-b']

    async def test_unknown_tier_sorts_as_medium_by_first_submission(self):
        """Row 9: no tier and no anchor reads as medium, aged from first_enqueued_at."""
        older = _request('older')
        unknown = _request('unknown', first_enqueued_at=NOW - 2 * HOUR)
        younger = _request('younger')
        table = _Table({
            'older': TaskPriority(tier='medium', age_anchor=_at(NOW - 3 * HOUR)),
            'younger': TaskPriority(tier='medium', age_anchor=_at(NOW - HOUR)),
        })

        entries = order_pool(
            _buffers(younger, unknown, older), MERGE_LANES, order='priority', ranker=_ranker(table),
        )

        assert _ids(entries) == ['older', 'unknown', 'younger']


class TestPromotion:
    """Row 3, with promote_after_secs of one hour and an injected now."""

    async def test_a_long_waiting_low_request_passes_fresh_medium_ones(self):
        waited = _request('waited', enqueued_at=NOW - HOUR - 60)
        fresh_1 = _request('fresh-1')
        fresh_2 = _request('fresh-2')
        table = _Table({
            'waited': TaskPriority(tier='low'),
            'fresh-1': TaskPriority(tier='medium'),
            'fresh-2': TaskPriority(tier='medium'),
        })

        entries = order_pool(
            _buffers(fresh_1, fresh_2, waited), MERGE_LANES,
            order='priority', ranker=_ranker(table, promote_after_secs=HOUR),
        )

        assert _ids(entries)[0] == 'waited'

    async def test_a_fresh_high_request_still_leads_after_one_period(self):
        waited = _request('waited', enqueued_at=NOW - HOUR - 60)
        high = _request('high')
        table = _Table({'waited': TaskPriority(tier='low'), 'high': TaskPriority(tier='high')})

        entries = order_pool(
            _buffers(waited, high), MERGE_LANES,
            order='priority', ranker=_ranker(table, promote_after_secs=HOUR),
        )

        assert _ids(entries) == ['high', 'waited']

    async def test_promotion_stops_below_critical(self):
        waited = _request('waited', enqueued_at=NOW - 3 * HOUR - 60)
        critical = _request('critical')
        table = _Table({'waited': TaskPriority(tier='low'), 'critical': TaskPriority(tier='critical')})

        entries = order_pool(
            _buffers(waited, critical), MERGE_LANES,
            order='priority', ranker=_ranker(table, promote_after_secs=HOUR),
        )

        assert _ids(entries) == ['critical', 'waited']

    async def test_record_fields_name_the_promoted_rank_and_its_base(self):
        waited = _request('waited', enqueued_at=NOW - HOUR - 60)
        table = _Table({'waited': TaskPriority(tier='low', age_anchor=_at(NOW - 2 * HOUR))})

        standing = _ranker(table, promote_after_secs=HOUR).standing(waited)

        assert isinstance(standing, PoolStanding)
        assert standing.record_fields() == {'rank': 3, 'age_secs': 2 * HOUR, 'base_rank': 4}

    async def test_record_fields_omit_base_rank_when_nothing_was_promoted(self):
        fresh = _request('fresh', first_enqueued_at=NOW - 90.5)
        table = _Table({'fresh': TaskPriority(tier='low')})

        standing = _ranker(table, promote_after_secs=HOUR).standing(fresh)

        assert standing.record_fields() == {'rank': 4, 'age_secs': 90.5}

    async def test_priority_reads_the_lookup(self):
        table = _Table({'t': TaskPriority(tier='high')})

        assert _ranker(table).priority(_request('t')) == TaskPriority(tier='high')
        assert table.asked == ['t']


class TestPickNext:
    async def test_arrival_takes_the_older_footprint_neighbour(self):
        head = _request('young', first_enqueued_at=300.0, request_id='mr-young')
        older = _request('old', first_enqueued_at=100.0, request_id='mr-old')
        entries = (PoolEntry('normal', head), PoolEntry('normal', older))

        picked = pick_next(
            entries, order='arrival', pickable=_everything,
            graph=_footprint_graph(('mr-young', 'mr-old')),
        )

        assert picked == PoolEntry('normal', older)

    async def test_arrival_takes_disjoint_requests_fifo(self):
        head = _request('young', first_enqueued_at=300.0, request_id='mr-young')
        older = _request('old', first_enqueued_at=100.0, request_id='mr-old')
        entries = (PoolEntry('normal', head), PoolEntry('normal', older))

        picked = pick_next(
            entries, order='arrival', pickable=_everything, graph=EMPTY_SUFFIX_CONFLICT_GRAPH,
        )

        assert picked == PoolEntry('normal', head)

    async def test_arrival_ignores_a_refused_neighbour(self):
        head = _request('young', first_enqueued_at=300.0, request_id='mr-young')
        disjoint = _request('other', first_enqueued_at=400.0, request_id='mr-other')
        older = _request('old', first_enqueued_at=100.0, request_id='mr-old')
        entries = tuple(PoolEntry('normal', r) for r in (head, disjoint, older))

        picked = pick_next(
            entries, order='arrival',
            pickable=lambda e: e.request is not older,
            graph=_footprint_graph(('mr-young', 'mr-old')),
        )

        assert picked == PoolEntry('normal', head)

    async def test_priority_ignores_an_older_footprint_neighbour(self):
        head = _request('young', first_enqueued_at=300.0, request_id='mr-young')
        older = _request('old', first_enqueued_at=100.0, request_id='mr-old')
        entries = (PoolEntry('normal', head), PoolEntry('normal', older))

        picked = pick_next(
            entries, order='priority', pickable=_everything,
            graph=_footprint_graph(('mr-young', 'mr-old')),
        )

        assert picked == PoolEntry('normal', head)

    async def test_refused_entries_are_skipped(self):
        refused = _request('refused')
        taken = _request('taken')
        entries = (PoolEntry('normal', refused), PoolEntry('normal', taken))

        for order in ('arrival', 'priority'):
            picked = pick_next(
                entries, order=order, pickable=lambda e: e.request is not refused,
                graph=EMPTY_SUFFIX_CONFLICT_GRAPH,
            )
            assert picked == PoolEntry('normal', taken)

    async def test_a_lane_of_refused_entries_falls_through(self):
        held = _request('held', lane='high')
        waiting = _request('waiting')
        entries = (PoolEntry('high', held), PoolEntry('normal', waiting))

        for order in ('arrival', 'priority'):
            picked = pick_next(
                entries, order=order, pickable=lambda e: e.lane != 'high',
                graph=EMPTY_SUFFIX_CONFLICT_GRAPH,
            )
            assert picked == PoolEntry('normal', waiting)

    async def test_nothing_pickable_is_none(self):
        entries = (PoolEntry('normal', _request('a')), PoolEntry('high', _request('b', lane='high')))

        for order in ('arrival', 'priority'):
            assert pick_next(
                entries, order=order, pickable=lambda e: False, graph=EMPTY_SUFFIX_CONFLICT_GRAPH,
            ) is None
        assert pick_next((), order='arrival', pickable=_everything, graph=EMPTY_SUFFIX_CONFLICT_GRAPH) is None
