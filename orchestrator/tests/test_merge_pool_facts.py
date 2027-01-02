"""The bounds of the merge lane's pick records (task 9908), the standing
each one carries (task 9935), and what a verify's chain built (task 7259).

A pick record is capped in what it lists and how many are held, says how many
waiting requests it left out, and never lets a failure reach the pick. The
pick passes each request's standing (``rank``, ``age_secs`` and, when
promotion moved it, ``base_rank``) as ``rank_fields``.
"""
from __future__ import annotations

import dataclasses
import logging
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from orchestrator.merge_lane.pipeline_items import ChainResult
from orchestrator.merge_pool_facts import (
    PICK_RECORD_CAP,
    WAITING_CAP,
    PickRecords,
    queued_request_fields,
    with_chain_as_built,
)
from orchestrator.merge_verify_facts import (
    ChainMembers,
    ChainTruncation,
    ChainTruncationReason,
    MergeVerifyDispatchFacts,
    RunnerReason,
)
from orchestrator.suffix_graph import EMPTY_SUFFIX_CONFLICT_GRAPH
from orchestrator.task_priority import TaskPriority

_NOW = datetime(2026, 11, 21, 12, 0, tzinfo=UTC)


def _req(n: int) -> Any:
    return SimpleNamespace(
        request_id=f'mr-{n}', task_id=str(n), lane='normal',
        first_enqueued_at=float(n),
    )


def _records() -> PickRecords:
    return PickRecords(
        lanes=('high', 'normal'), is_chain_reserved=lambda rid: False,
        is_in_scan=lambda rid: False, is_lane_halted=lambda lane: False, task_priority=None,
    )


def test_a_long_waiting_list_is_capped_and_counts_what_it_left_out() -> None:
    records = _records()
    waiting = [_req(n) for n in range(1, WAITING_CAP + 6)]

    records.record(_req(0), 'normal', {'high': [], 'normal': waiting}, EMPTY_SUFFIX_CONFLICT_GRAPH)

    record: dict[str, Any] = records.take('mr-0')
    assert len(record['waiting']) == WAITING_CAP
    assert record['waiting_dropped'] == 5
    assert record['waiting'][0]['first_enqueued_at'] == 1.0


def test_unclaimed_records_are_forgotten_oldest_first() -> None:
    records = _records()
    for n in range(PICK_RECORD_CAP + 1):
        records.record(_req(n), 'normal', {'high': [], 'normal': []}, EMPTY_SUFFIX_CONFLICT_GRAPH)

    assert records.take('mr-0') == {}
    assert records.take(f'mr-{PICK_RECORD_CAP}')['request_id'] == f'mr-{PICK_RECORD_CAP}'


def test_a_record_is_taken_once() -> None:
    records = _records()
    records.record(_req(1), 'high', {'high': [], 'normal': []}, EMPTY_SUFFIX_CONFLICT_GRAPH)

    assert records.take('mr-1')['lane'] == 'high'
    assert records.take('mr-1') == {}


def test_a_chain_reservation_and_a_culprit_scan_are_recorded_apart() -> None:
    records = PickRecords(
        lanes=('high', 'normal'), is_chain_reserved=lambda rid: rid == 'mr-1',
        is_in_scan=lambda rid: rid == 'mr-2', is_lane_halted=lambda lane: False,
        task_priority=None,
    )

    records.record(
        _req(0), 'normal', {'high': [], 'normal': [_req(1), _req(2), _req(3)]},
        EMPTY_SUFFIX_CONFLICT_GRAPH,
    )

    record: dict[str, Any] = records.take('mr-0')
    assert [(w['request_id'], w['reserved'], w['in_scan']) for w in record['waiting']] == [
        ('mr-1', True, False), ('mr-2', False, True), ('mr-3', False, False),
    ]


def test_a_failure_while_recording_leaves_no_record_and_does_not_raise() -> None:
    records = _records()
    broken_graph: Any = SimpleNamespace()

    records.record(_req(1), 'normal', {'high': [], 'normal': [_req(2)]}, broken_graph)

    assert records.take('mr-1') == {}


_TODAYS_PICK_KEYS = {
    'request_id', 'lane', 'tier', 'pinned', 'in_graph', 'waiting', 'waiting_dropped',
    'halted_lanes', 'textual_conflict_pairs', 'footprint_pair_count',
}
_TODAYS_WAITING_KEYS = {
    'request_id', 'task_id', 'lane', 'tier', 'pinned', 'first_enqueued_at', 'reserved', 'in_scan',
    'in_graph',
}


def _standing(req: Any) -> dict[str, object]:
    fields: dict[str, object] = {'rank': int(req.task_id), 'age_secs': 10.0 * int(req.task_id)}
    if req.task_id == '2':
        fields['base_rank'] = 4
    return fields


def test_rank_fields_are_merged_into_the_pick_and_each_waiting_entry() -> None:
    records = _records()

    records.record(
        _req(1), 'normal', {'high': [_req(2)], 'normal': [_req(3)]},
        EMPTY_SUFFIX_CONFLICT_GRAPH, rank_fields=_standing,
    )

    record: dict[str, Any] = records.take('mr-1')
    assert (record['rank'], record['age_secs']) == (1, 10.0)
    assert [(w['task_id'], w['rank'], w['age_secs']) for w in record['waiting']] == [
        ('2', 2, 20.0), ('3', 3, 30.0),
    ]
    assert set(record) == _TODAYS_PICK_KEYS | {'rank', 'age_secs'}


def test_base_rank_appears_only_where_rank_fields_supplies_it() -> None:
    records = _records()

    records.record(
        _req(1), 'normal', {'high': [_req(2)], 'normal': [_req(3)]},
        EMPTY_SUFFIX_CONFLICT_GRAPH, rank_fields=_standing,
    )

    record: dict[str, Any] = records.take('mr-1')
    assert 'base_rank' not in record
    assert [w.get('base_rank') for w in record['waiting']] == [4, None]
    assert 'base_rank' not in record['waiting'][1]


def test_a_raising_rank_fields_leaves_no_record_and_does_not_raise() -> None:
    records = _records()

    def broken(req: Any) -> dict[str, object]:
        raise RuntimeError(f'no standing for {req.request_id}')

    records.record(
        _req(1), 'normal', {'high': [], 'normal': [_req(2)]},
        EMPTY_SUFFIX_CONFLICT_GRAPH, rank_fields=broken,
    )

    assert records.take('mr-1') == {}


def test_a_record_without_rank_fields_keeps_todays_keys() -> None:
    records = _records()

    records.record(_req(1), 'normal', {'high': [], 'normal': [_req(2)]}, EMPTY_SUFFIX_CONFLICT_GRAPH)

    record: dict[str, Any] = records.take('mr-1')
    assert set(record) == _TODAYS_PICK_KEYS
    assert [set(w) for w in record['waiting']] == [_TODAYS_WAITING_KEYS]


@dataclasses.dataclass(frozen=True)
class _QueuedReq:
    first_enqueued_at: float
    request_id: str = 'mr-q'
    lane: str = 'normal'
    snapshot_tip: str | None = 'abc123'


def _queued_req(*, waited: timedelta) -> _QueuedReq:
    return _QueuedReq(first_enqueued_at=(_NOW - waited).timestamp())


def test_merge_queued_keeps_the_keys_it_had() -> None:
    req = _queued_req(waited=timedelta(seconds=5))

    fields = queued_request_fields(req, TaskPriority(tier='high', pinned=False), now=_NOW)

    assert {k: fields[k] for k in (
        'request_id', 'lane', 'tier', 'pinned', 'head_sha', 'first_enqueued_at',
    )} == {
        'request_id': 'mr-q', 'lane': 'normal', 'tier': 'high', 'pinned': False,
        'head_sha': 'abc123', 'first_enqueued_at': req.first_enqueued_at,
    }


def test_without_an_anchor_the_age_is_from_the_first_enqueue() -> None:
    req = _queued_req(waited=timedelta(seconds=3600.5))
    priority = TaskPriority(tier='pinned', pinned=True, base_tier='low', pin_order=1)

    fields = queued_request_fields(req, priority, now=_NOW)

    assert (fields['base_tier'], fields['age_from'], fields['age_secs']) == (
        'low', 'enqueue', 3600.5,
    )


def test_an_anchor_measures_the_age_from_the_anchor() -> None:
    req = _queued_req(waited=timedelta(seconds=5))
    priority = TaskPriority(tier='low', base_tier='low', age_anchor=_NOW - timedelta(hours=2))

    fields = queued_request_fields(req, priority, now=_NOW)

    assert (fields['age_from'], fields['age_secs']) == ('anchor', 7200.0)


@pytest.mark.parametrize('epoch', [float('nan'), float('inf'), 1.7e12])
def test_an_epoch_naming_no_instant_still_records_the_keys(epoch: float) -> None:
    req = _QueuedReq(first_enqueued_at=epoch)

    fields = queued_request_fields(req, TaskPriority(tier='low', base_tier='low'), now=_NOW)

    assert {k: fields[k] for k in (
        'request_id', 'tier', 'base_tier', 'age_from', 'age_secs',
    )} == {
        'request_id': 'mr-q', 'tier': 'low', 'base_tier': 'low',
        'age_from': 'enqueue', 'age_secs': 0.0,
    }


def test_an_anchor_still_measures_when_the_epoch_names_no_instant() -> None:
    req = _QueuedReq(first_enqueued_at=float('nan'))
    priority = TaskPriority(tier='low', base_tier='low', age_anchor=_NOW - timedelta(hours=2))

    fields = queued_request_fields(req, priority, now=_NOW)

    assert (fields['age_from'], fields['age_secs']) == ('anchor', 7200.0)


def _chain(
    *link_ns: int, truncated_reason: ChainTruncationReason | None = None,
    truncated_at: str | None = None,
) -> ChainResult:
    return ChainResult(
        links=[(str(n), f'merge-{n}') for n in link_ns], tip='t' * 40,
        truncated_reason=truncated_reason, truncated_at=truncated_at,
        link_request_ids=tuple(f'mr-{n}' for n in link_ns),
    )


class TestWithChainAsBuilt:

    def test_no_chain_covers_the_request_alone_untruncated(self) -> None:
        facts = with_chain_as_built(None, _req(1), None)

        assert facts.members == ChainMembers(('mr-1',), ('1',))
        assert facts.truncation is None

    def test_a_whole_chain_covers_the_request_then_each_link_untruncated(self) -> None:
        facts = with_chain_as_built(None, _req(1), _chain(2, 3))

        assert facts.members == ChainMembers(('mr-1', 'mr-2', 'mr-3'), ('1', '2', '3'))
        assert facts.truncation is None

    def test_a_truncated_chain_records_where_it_stopped_and_why(self) -> None:
        facts = with_chain_as_built(
            None, _req(1), _chain(2, truncated_reason='conflict', truncated_at='3'),
        )

        assert facts.members == ChainMembers(('mr-1', 'mr-2'), ('1', '2'))
        assert facts.truncation == ChainTruncation('conflict', '3')

    def test_a_half_recorded_truncation_is_logged_and_the_members_still_recorded(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        caplog.set_level(logging.WARNING, logger='orchestrator.merge_lane')

        facts = with_chain_as_built(None, _req(1), _chain(2, truncated_reason='conflict'))

        assert facts.members == ChainMembers(('mr-1', 'mr-2'), ('1', '2'))
        assert facts.truncation is None
        warnings = [
            r for r in caplog.records
            if r.name == 'orchestrator.merge_lane' and r.levelno == logging.WARNING
        ]
        assert len(warnings) == 1
        assert 'mr-1' in warnings[0].getMessage()

    def test_unnameable_members_still_leave_the_truncation_recorded(self) -> None:
        chain = ChainResult(
            links=[('2', 'merge-2'), ('3', 'merge-3')], tip='t' * 40,
            truncated_reason='conflict', truncated_at='4', link_request_ids=('mr-2',),
        )

        facts = with_chain_as_built(None, _req(1), chain)

        assert facts.members is None
        assert facts.truncation == ChainTruncation('conflict', '4')

    def test_the_given_facts_are_kept(self) -> None:
        given = MergeVerifyDispatchFacts(runner_reason=RunnerReason.REMOTE_BUSY)

        facts = with_chain_as_built(
            given, _req(1), _chain(2, truncated_reason='already_merged', truncated_at='3'),
        )

        assert facts.runner_reason is RunnerReason.REMOTE_BUSY
        assert facts.truncation == ChainTruncation('already_merged', '3')
