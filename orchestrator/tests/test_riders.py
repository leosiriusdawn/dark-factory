"""The pure rider selector, ``orchestrator.riders`` (plans/followup-riders-prd.md §4.1).

Rows are plain dicts shaped like ``Scheduler.get_tasks`` output: id, title,
status, priority, dependencies and metadata. Keys are compared at lock depth 12,
where a key is the whole file path.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any

import pytest
from _orch_helpers import mcp_tool_envelope

from orchestrator.module_charter import derive_modules
from orchestrator.riders import (
    HostView,
    RiderLedgerWriteFailed,
    RiderOffer,
    SkipReason,
    host_view,
    offerable,
    pending_host_views,
    recorded_rider_ids,
    select_rider_offers,
)

LOCK_DEPTH = 12
HOLDER = 900
HOST = 500
_AT = '2026-12-20T10:00:00+00:00'

A = 'pkg/src/pkg/a.py'
B = 'pkg/src/pkg/b.py'
C = 'pkg/src/pkg/c.py'


def _keys(*files: str) -> frozenset[str]:
    return frozenset(derive_modules(list(files), LOCK_DEPTH))


def _row(
    task_id: int,
    *,
    status: str = 'pending',
    priority: str | None = 'low',
    dependencies: object = (),
    title: str | None = None,
    **metadata: Any,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        'id': task_id,
        'title': title or f'task {task_id}',
        'status': status,
        'dependencies': list(dependencies) if isinstance(dependencies, (list, tuple)) else dependencies,
        'metadata': metadata,
    }
    if priority is not None:
        row['priority'] = priority
    return row


def held_row(task_id: int, files: Sequence[str], holder: int = HOLDER, **metadata: Any) -> dict[str, Any]:
    """A pending low follow-up parked behind *holder*: its record and the holder edge."""
    extra_dependencies = metadata.pop('extra_dependencies', ())
    status = metadata.pop('status', 'pending')
    metadata.setdefault('followup_hold', {'holder': holder, 'held_at': _AT})
    return _row(
        task_id,
        status=status,
        dependencies=[holder, *extra_dependencies],
        files=list(files),
        **metadata,
    )


def _host(task_id: int = HOST, *files: str, is_prd: bool = False, spawned_from: str | None = None) -> HostView:
    return HostView(task_id=str(task_id), keys=_keys(*(files or (A, B))), is_prd=is_prd, spawned_from=spawned_from)


def _select(
    host: HostView,
    pool: Sequence[Mapping[str, Any]],
    pending_hosts: Sequence[HostView] = (),
    *,
    max_offers: int = 5,
    exclude_prd_hosts: bool = False,
) -> tuple[RiderOffer, ...]:
    return select_rider_offers(
        host,
        pool,
        pending_hosts,
        lock_depth=LOCK_DEPTH,
        max_offers=max_offers,
        exclude_prd_hosts=exclude_prd_hosts,
    )


def _ids(offers: Sequence[RiderOffer]) -> list[int]:
    return [offer.rider_id for offer in offers]


def _item(key: str, files: Sequence[str]) -> dict[str, Any]:
    return {'key': key, 'summary': f'observation {key}', 'files': list(files), 'origin_task': '42'}


class TestOfferable:
    def test_a_held_pending_row_with_its_holder_edge_is_offerable(self) -> None:
        assert offerable(held_row(1, [A]), depended_on=frozenset()) is True

    @pytest.mark.parametrize(
        'dependencies',
        [[HOLDER], [{'id': HOLDER}], f'{HOLDER}, 77', [str(HOLDER)]],
        ids=['int', 'id-dict', 'csv', 'str'],
    )
    def test_every_dependency_wire_shape_counts_as_the_holder_edge(self, dependencies: object) -> None:
        row = held_row(1, [A])
        row['dependencies'] = dependencies

        assert offerable(row, depended_on=frozenset()) is True

    def test_metadata_may_arrive_as_a_json_string(self) -> None:
        row = held_row(1, [A])
        row['metadata'] = json.dumps(row['metadata'])

        assert offerable(row, depended_on=frozenset()) is True

    def test_a_promoted_record_is_not_offerable(self) -> None:
        row = held_row(
            1, [A], followup_hold={'holder': HOLDER, 'held_at': _AT, 'promoted': {'by': 'human', 'at': _AT}},
        )

        assert offerable(row, depended_on=frozenset()) is False

    def test_a_record_without_its_holder_edge_is_not_offerable(self) -> None:
        row = held_row(1, [A])
        row['dependencies'] = [77]

        assert offerable(row, depended_on=frozenset()) is False

    def test_a_row_with_no_hold_record_is_not_offerable(self) -> None:
        row = _row(1, dependencies=[HOLDER], files=[A])

        assert offerable(row, depended_on=frozenset()) is False

    def test_a_malformed_hold_record_is_not_offerable(self) -> None:
        row = held_row(1, [A], followup_hold={'holder': 'the-holder', 'held_at': _AT})

        assert offerable(row, depended_on=frozenset()) is False

    @pytest.mark.parametrize('status', ['in-progress', 'blocked', 'deferred', 'done'])
    def test_a_row_that_is_not_pending_is_not_offerable(self, status: str) -> None:
        assert offerable(held_row(1, [A], status=status), depended_on=frozenset()) is False

    @pytest.mark.parametrize('files', [[], None], ids=['empty', 'absent'])
    def test_a_row_with_no_declared_files_is_not_offerable(self, files: list[str] | None) -> None:
        row = held_row(1, [A])
        if files is None:
            del row['metadata']['files']
        else:
            row['metadata']['files'] = files

        assert offerable(row, depended_on=frozenset()) is False

    def test_a_row_already_riding_is_not_offerable(self) -> None:
        assert offerable(held_row(1, [A], rider_of=HOST), depended_on=frozenset()) is False

    def test_a_row_some_task_depends_on_is_not_offerable(self) -> None:
        assert offerable(held_row(1, [A]), depended_on=frozenset({'1'})) is False

    def test_a_malformed_followup_items_bundle_is_not_offerable(self) -> None:
        assert offerable(held_row(1, [A], followup_items={'key': 'x'}), depended_on=frozenset()) is False

    def test_a_malformed_rider_ledger_is_not_offerable(self) -> None:
        assert offerable(held_row(1, [A], rider_ledger={'offers': 'x'}), depended_on=frozenset()) is False

    def test_the_holder_row_itself_is_not_offerable(self) -> None:
        holder = _row(
            HOLDER,
            files=[A],
            followup_holder={'project_id': 'dark_factory', 'minted_at': _AT},
            followup_hold={'holder': HOLDER, 'held_at': _AT},
            dependencies=[HOLDER],
        )

        assert offerable(holder, depended_on=frozenset()) is False


class TestSubsetRule:
    def test_sketch_row_1_offers_only_the_riders_inside_the_host_keys(self) -> None:
        pool = [
            held_row(1, [A]),
            held_row(2, [A, B]),
            held_row(3, [A, C]),
            held_row(4, []),
        ]

        offers = _select(_host(HOST, A, B), pool)

        assert sorted(_ids(offers)) == [1, 2]

    def test_a_rider_another_pool_row_depends_on_is_not_offered(self) -> None:
        pool = [held_row(1, [A]), held_row(2, [B], extra_dependencies=[1])]

        assert _ids(_select(_host(HOST, A, B), pool)) == [2]

    def test_a_non_held_pool_row_is_not_offered(self) -> None:
        pool = [_row(1, files=[A]), held_row(2, [A])]

        assert _ids(_select(_host(HOST, A, B), pool)) == [2]


class TestPrdHosts:
    def test_a_prd_host_does_not_offer_a_rider_a_non_prd_pending_host_covers(self) -> None:
        pool = [held_row(1, [A]), held_row(2, [B])]
        cover = _host(600, A)

        offers = _select(_host(HOST, A, B, is_prd=True), pool, [cover])

        assert _ids(offers) == [2]

    def test_a_prd_host_offers_a_rider_no_non_prd_pending_host_covers(self) -> None:
        pool = [held_row(1, [A])]
        prd_cover = _host(600, A, is_prd=True)
        partial = _host(601, B)

        assert _ids(_select(_host(HOST, A, B, is_prd=True), pool, [prd_cover, partial])) == [1]

    def test_the_host_itself_in_the_pending_hosts_does_not_cover(self) -> None:
        pool = [held_row(1, [A])]
        host = _host(HOST, A, B, is_prd=True)
        itself = _host(HOST, A, B, is_prd=False)

        assert _ids(_select(host, pool, [itself])) == [1]

    def test_exclude_prd_hosts_gives_a_prd_host_no_offers(self) -> None:
        pool = [held_row(1, [A])]

        assert _select(_host(HOST, A, B, is_prd=True), pool, exclude_prd_hosts=True) == ()

    def test_exclude_prd_hosts_leaves_a_non_prd_host_alone(self) -> None:
        pool = [held_row(1, [A])]

        assert _ids(_select(_host(HOST, A, B), pool, exclude_prd_hosts=True)) == [1]

    def test_a_non_prd_host_offers_a_rider_another_host_covers(self) -> None:
        pool = [held_row(1, [A])]

        assert _ids(_select(_host(HOST, A, B), pool, [_host(600, A)])) == [1]


class TestRanking:
    def test_sibling_then_child_then_none(self) -> None:
        pool = [
            held_row(1, [A]),
            held_row(2, [A], spawned_from=HOST),
            held_row(3, [A], spawned_from='77'),
        ]

        offers = _select(_host(HOST, A, B, spawned_from='77'), pool)

        assert _ids(offers) == [3, 2, 1]
        assert [offer.relation for offer in offers] == ['sibling', 'child', 'none']

    def test_fewer_declines_rank_first_within_a_relation(self) -> None:
        pool = [
            held_row(1, [A], rider_ledger={'declines': 2}),
            held_row(2, [A], rider_ledger={'declines': 0}),
            held_row(3, [A]),
        ]

        offers = _select(_host(HOST, A, B), pool)

        assert _ids(offers) == [2, 3, 1]
        assert [offer.declines for offer in offers] == [0, 0, 2]

    def test_older_pending_since_ranks_first_and_absent_reads_as_oldest(self) -> None:
        pool = [
            held_row(1, [A], pending_since='2026-12-20T00:00:00+00:00'),
            held_row(2, [A], pending_since='2026-12-01T00:00:00+00:00'),
            held_row(3, [A]),
            held_row(4, [A], pending_since='2026-11-01T00:00:00'),
            held_row(5, [A], pending_since='not a date'),
        ]

        assert _ids(_select(_host(HOST, A, B), pool)) == [3, 4, 5, 2, 1]

    def test_the_lower_id_breaks_a_tie(self) -> None:
        pool = [held_row(9, [A]), held_row(3, [A]), held_row(5, [A])]

        assert _ids(_select(_host(HOST, A, B), pool)) == [3, 5, 9]

    def test_ranks_run_from_one_and_the_output_is_truncated(self) -> None:
        pool = [held_row(task_id, [A]) for task_id in range(1, 8)]

        offers = _select(_host(HOST, A, B), pool, max_offers=3)

        assert _ids(offers) == [1, 2, 3]
        assert [offer.rank for offer in offers] == [1, 2, 3]


class TestRiderOfferFields:
    def test_a_bundle_counts_its_items(self) -> None:
        row = held_row(1, [A, B], followup_items=[_item('k1', [A]), _item('k2', [B])])

        (offer,) = _select(_host(HOST, A, B), [row])

        assert offer == RiderOffer(
            rider_id=1, rank=1, keys=_keys(A, B), files=(A, B), item_count=2, relation='none', declines=0,
        )

    def test_a_legacy_single_counts_one_item(self) -> None:
        row = held_row(1, [A], suggestion_hash='abc123', rider_ledger={'declines': 1})

        (offer,) = _select(_host(HOST, A, B), [row])

        assert offer.item_count == 1
        assert offer.keys == _keys(A)
        assert offer.files == (A,)
        assert offer.declines == 1


class TestHostView:
    def test_a_plain_host(self) -> None:
        task = _row(HOST, status='in-progress', priority='high', files=[A, B])

        assert host_view(task, [A, B]) == HostView(task_id=str(HOST), keys=frozenset({A, B}), is_prd=False, spawned_from=None)

    def test_prd_path_and_spawned_from_are_read(self) -> None:
        task = _row(HOST, priority='medium', prd_path='plans/x-prd.md', spawned_from=77)

        view = host_view(task, [A])

        assert view is not None
        assert view.is_prd is True
        assert view.spawned_from == '77'

    def test_an_absent_priority_reads_as_medium(self) -> None:
        assert host_view(_row(HOST, priority=None), [A]) is not None

    @pytest.mark.parametrize('priority', ['low', 'polish'])
    def test_a_low_or_polish_task_cannot_host(self, priority: str) -> None:
        assert host_view(_row(HOST, priority=priority), [A]) is None

    def test_a_deterministic_task_cannot_host(self) -> None:
        assert host_view(_row(HOST, priority='high', task_kind='deterministic'), [A]) is None

    def test_metadata_may_arrive_as_a_json_string(self) -> None:
        task = _row(HOST, priority='high')
        task['metadata'] = json.dumps({'prd_path': 'plans/x-prd.md'})

        view = host_view(task, [A])

        assert view is not None
        assert view.is_prd is True

    @pytest.mark.parametrize('task_id', ['abc', None, True])
    def test_a_task_without_an_integer_id_cannot_host(self, task_id: object) -> None:
        task = _row(HOST, priority='high')
        task['id'] = task_id

        assert host_view(task, [A]) is None


class TestPendingHostViews:
    def test_only_pending_medium_plus_non_deterministic_rows_are_viewed_and_asked(self) -> None:
        rows = [
            _row(1, priority='high', files=[A]),
            _row(2, priority='medium', files=[B]),
            _row(3, priority=None, files=[C]),
            _row(4, priority='low', files=[A]),
            _row(5, priority='polish', files=[A]),
            _row(6, priority='high', task_kind='deterministic', files=[A]),
            _row(7, status='in-progress', priority='high', files=[A]),
        ]
        asked: list[Any] = []

        def lock_keys_for(task: Mapping[str, Any]) -> Sequence[str]:
            asked.append(task['id'])
            return derive_modules(list(task['metadata']['files']), LOCK_DEPTH)

        views = pending_host_views(rows, lock_keys_for)

        assert asked == [1, 2, 3]
        assert [view.task_id for view in views] == ['1', '2', '3']
        assert views[0].keys == _keys(A)


def test_the_skip_reasons_are_the_three_enumerated() -> None:
    assert {reason.value for reason in SkipReason} == {'pool_unreadable', 'selection_failed', 'ledger_write_failed'}


class TestRecordedRiderIds:
    """Reading the ``apply_rider_verdicts`` reply out of the JSON-RPC body ``dispatch_tool`` returns."""

    def test_the_offered_outcomes_are_the_recorded_riders(self) -> None:
        body = mcp_tool_envelope({
            'host_id': HOST,
            'outcomes': [
                {'rider_id': 7, 'applied': 'offered', 'reason': None},
                {'rider_id': '8', 'applied': 'offered', 'reason': None},
                {'rider_id': 9, 'applied': 'skipped', 'reason': 'not_found'},
            ],
        })

        assert recorded_rider_ids(body) == frozenset({7, 8})

    @pytest.mark.parametrize(
        'body',
        [
            mcp_tool_envelope({'error': 'store is down', 'error_type': 'TaskmasterError'}),
            mcp_tool_envelope({'host_id': HOST}),
            mcp_tool_envelope({'host_id': HOST, 'outcomes': 'all of them'}),
            {'host_id': HOST, 'outcomes': []},
            None,
        ],
        ids=['error-reply', 'no-outcomes', 'outcomes-not-a-list', 'no-envelope', 'none'],
    )
    def test_an_unsuccessful_reply_is_a_write_failure(self, body: object) -> None:
        with pytest.raises(RiderLedgerWriteFailed):
            recorded_rider_ids(body)
