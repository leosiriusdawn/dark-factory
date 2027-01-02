"""The pure rider selector, ``orchestrator.riders`` (plans/followup-riders-prd.md §4.1).

Rows are plain dicts shaped like ``Scheduler.get_tasks`` output: id, title,
status, priority, dependencies and metadata. Keys are compared at lock depth 12,
where a key is the whole file path.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Mapping, Sequence
from typing import Any

import pytest
from _orch_helpers import mcp_tool_envelope, metadata_page
from shared.declared_files import declared_files
from shared.followup_items import MAX_FOLLOWUP_ITEMS, FollowupItem, task_items
from shared.rider_ledger import (
    CarriedHost,
    RiderApplied,
    RiderApplyResult,
    RiderOutcome,
    RiderRelease,
    RiderSkip,
    RiderStamp,
)
from shared.task_metadata_wire import coerce_task_metadata

from orchestrator import riders as riders_module
from orchestrator.module_charter import derive_modules
from orchestrator.riders import (
    CarriedRidersUnreadable,
    HostView,
    RiderLedgerWriteFailed,
    RiderOffer,
    SkipReason,
    applied_outcomes,
    apply_result,
    carried_riders,
    host_item_count,
    host_view,
    may_take_riders,
    offerable,
    pending_host_views,
    release_result,
    select_rider_offers,
    stamp_result,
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


def _pending_host(task_id: int, *files: str, prd: bool = False) -> dict[str, Any]:
    """A pending medium pool row that may host, holding *files*' keys; a PRD task when *prd*."""
    metadata: dict[str, Any] = {'files': list(files)}
    if prd:
        metadata['prd_path'] = 'plans/x-prd.md'
    return _row(task_id, priority='medium', **metadata)


class _KeyReader:
    """A ``lock_keys_for`` deriving a row's keys from ``metadata.files``, recording every id it is asked for."""

    def __init__(self) -> None:
        self.asked: list[Any] = []

    def __call__(self, task: Mapping[str, Any]) -> Sequence[str]:
        self.asked.append(task['id'])
        return derive_modules(list(declared_files(coerce_task_metadata(task.get('metadata')))), LOCK_DEPTH)


def _select(
    host: HostView,
    pool: Sequence[Mapping[str, Any]],
    *,
    max_offers: int = 5,
    exclude_prd_hosts: bool = False,
    lock_keys_for: _KeyReader | None = None,
) -> tuple[RiderOffer, ...]:
    return select_rider_offers(
        host,
        pool,
        lock_keys_for if lock_keys_for is not None else _KeyReader(),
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
        pool = [held_row(1, [A]), held_row(2, [B]), _pending_host(600, A)]

        offers = _select(_host(HOST, A, B, is_prd=True), pool)

        assert _ids(offers) == [2]

    def test_a_prd_host_offers_a_rider_no_non_prd_pending_host_covers(self) -> None:
        pool = [held_row(1, [A]), _pending_host(600, A, prd=True), _pending_host(601, B)]

        assert _ids(_select(_host(HOST, A, B, is_prd=True), pool)) == [1]

    def test_the_host_itself_in_the_pending_pool_does_not_cover(self) -> None:
        pool = [held_row(1, [A]), _pending_host(HOST, A, B)]

        assert _ids(_select(_host(HOST, A, B, is_prd=True), pool)) == [1]

    def test_exclude_prd_hosts_gives_a_prd_host_no_offers(self) -> None:
        pool = [held_row(1, [A])]

        assert _select(_host(HOST, A, B, is_prd=True), pool, exclude_prd_hosts=True) == ()

    def test_exclude_prd_hosts_leaves_a_non_prd_host_alone(self) -> None:
        pool = [held_row(1, [A])]

        assert _ids(_select(_host(HOST, A, B), pool, exclude_prd_hosts=True)) == [1]

    def test_a_non_prd_host_offers_a_rider_another_host_covers(self) -> None:
        pool = [held_row(1, [A]), _pending_host(600, A)]

        assert _ids(_select(_host(HOST, A, B), pool)) == [1]


class TestLockKeysAreAskedOnlyWhenCoverageDecides:
    """``lock_keys_for`` costs a cache write and a derivation per row: the selector asks it only when coverage decides."""

    def test_a_non_prd_host_asks_for_no_lock_keys(self) -> None:
        reader = _KeyReader()

        offers = _select(_host(HOST, A, B), [held_row(1, [A]), _pending_host(600, A)], lock_keys_for=reader)

        assert _ids(offers) == [1]
        assert reader.asked == []

    def test_a_prd_host_with_no_subset_survivor_asks_for_no_lock_keys(self) -> None:
        reader = _KeyReader()

        offers = _select(_host(HOST, A, is_prd=True), [held_row(1, [B]), _pending_host(600, A)], lock_keys_for=reader)

        assert offers == ()
        assert reader.asked == []

    def test_a_prd_host_with_a_survivor_asks_only_for_the_rows_that_may_host(self) -> None:
        reader = _KeyReader()
        pool = [held_row(1, [A]), _pending_host(600, C), _pending_host(601, C, prd=True)]

        assert _ids(_select(_host(HOST, A, B, is_prd=True), pool, lock_keys_for=reader)) == [1]
        assert reader.asked == [600, 601]

    def test_an_excluded_prd_host_asks_for_no_lock_keys(self) -> None:
        reader = _KeyReader()

        _select(_host(HOST, A, B, is_prd=True), [held_row(1, [A]), _pending_host(600, A)], exclude_prd_hosts=True, lock_keys_for=reader)

        assert reader.asked == []


class TestMayTakeRiders:
    @pytest.mark.parametrize(
        ('is_prd', 'exclude_prd_hosts', 'expected'),
        [(False, False, True), (False, True, True), (True, False, True), (True, True, False)],
    )
    def test_only_a_prd_host_under_the_exclusion_takes_none(self, is_prd: bool, exclude_prd_hosts: bool, expected: bool) -> None:
        assert may_take_riders(_host(HOST, A, is_prd=is_prd), exclude_prd_hosts=exclude_prd_hosts) is expected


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
            rider_id=1, rank=1, keys=_keys(A, B), files=(A, B), relation='none', declines=0,
            title='task 1', description='', items=task_items(title='task 1', files=(A, B), metadata=row['metadata']),
        )
        assert [item.key for item in offer.items] == ['k1', 'k2']
        assert offer.item_count == 2

    def test_it_carries_the_riders_own_words(self) -> None:
        row = {**held_row(1, [A], suggestion_hash='abc123', title='Tidy a'), 'description': 'What a needs.'}

        (offer,) = _select(_host(HOST, A, B), [row])

        assert (offer.title, offer.description) == ('Tidy a', 'What a needs.')
        assert [item.summary for item in offer.items] == ['Tidy a']

    def test_a_rider_with_no_items_still_counts_one(self) -> None:
        (offer,) = _select(_host(HOST, A, B), [held_row(1, [A])])

        assert (offer.items, offer.item_count) == ((), 1)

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


class TestHostItemCount:
    @pytest.mark.parametrize(
        ('metadata', 'count'),
        [
            ({'followup_items': [_item('k1', [A]), _item('k2', [B])]}, 2),
            ({'suggestion_hash': 'abc123'}, 1),
            ({}, 0),
            ({'followup_items': [{'key': 'k1'}]}, MAX_FOLLOWUP_ITEMS),
        ],
        ids=['bundle', 'legacy-single', 'none', 'malformed-reads-full'],
    )
    def test_it_counts_the_hosts_own_items(self, metadata: dict[str, Any], count: int) -> None:
        assert host_item_count(_row(HOST, files=[A, B], **metadata)) == count


def _carried_reply() -> RiderApplyResult:
    return RiderApplyResult(
        host_id=HOST,
        outcomes=(
            RiderOutcome(rider_id=7, applied=RiderApplied.CARRIED, merged_keys=('k1',)),
            RiderOutcome(rider_id=8, applied=RiderApplied.DECLINED),
            RiderOutcome(rider_id=9, applied=RiderApplied.SKIPPED, reason=RiderSkip.NOT_FOUND),
        ),
        host=CarriedHost(
            text_fp_before='tfp:1', text_fp_after='tfp:2', details='Riders',
            followup_items=(FollowupItem(key='k1', summary='Tidy a', files=(A,), origin_task='501'),),
        ),
    )


class TestApplyResult:
    """Reading the ``apply_rider_verdicts`` reply out of the JSON-RPC body ``dispatch_tool`` returns."""

    def test_a_successful_reply_is_the_validated_result(self) -> None:
        result = _carried_reply()

        assert apply_result(mcp_tool_envelope(result.model_dump(mode='json'))) == result

    def test_the_applied_outcomes_leave_the_skipped_ones_out(self) -> None:
        result = _carried_reply()

        assert applied_outcomes(result) == {7: result.outcomes[0], 8: result.outcomes[1]}

    @pytest.mark.parametrize(
        'body',
        [
            mcp_tool_envelope({'error': 'store is down', 'error_type': 'TaskmasterError'}),
            mcp_tool_envelope({'host_id': HOST}),
            mcp_tool_envelope({'host_id': HOST, 'outcomes': 'all of them'}),
            mcp_tool_envelope({'host_id': HOST, 'outcomes': [{'rider_id': 7, 'applied': 'promoted', 'reason': None}]}),
            mcp_tool_envelope({'host_id': HOST, 'outcomes': [{'rider_id': 7, 'applied': 'skipped', 'reason': None}]}),
            mcp_tool_envelope({'host_id': HOST, 'outcomes': [{'rider_id': 7, 'applied': 'carried'}]}),
            mcp_tool_envelope({'host_id': HOST, 'outcomes': [{'applied': 'offered', 'reason': None}]}),
            {'host_id': HOST, 'outcomes': []},
            None,
        ],
        ids=[
            'error-reply', 'no-outcomes', 'outcomes-not-a-list', 'unknown-applied', 'skipped-without-reason',
            'carried-without-host', 'no-rider-id', 'no-envelope', 'none',
        ],
    )
    def test_an_unsuccessful_reply_is_a_write_failure(self, body: object) -> None:
        with pytest.raises(RiderLedgerWriteFailed):
            apply_result(body)


def _host_record() -> CarriedHost:
    return CarriedHost(text_fp_before='tfp:1', text_fp_after='tfp:2', details='Body', followup_items=())


_NOT_A_REPLY = [
    pytest.param(mcp_tool_envelope({'error': 'store is down', 'error_type': 'TaskmasterError'}), id='error-reply'),
    pytest.param(mcp_tool_envelope({'host_id': HOST}), id='off-model'),
    pytest.param({'host_id': HOST}, id='no-envelope'),
    pytest.param(None, id='none'),
]


class TestCarryReplies:
    """The three replies the carry reconcile reads."""

    @pytest.mark.parametrize('host', [None, _host_record()], ids=['no-host', 'host'])
    def test_a_release_is_the_validated_record(self, host: CarriedHost | None) -> None:
        release = RiderRelease(host_id=HOST, rider_id=7, released=host is not None, host=host)

        assert release_result(mcp_tool_envelope(release.model_dump(mode='json'))) == release

    def test_a_stamp_is_the_validated_record(self) -> None:
        stamp = RiderStamp(host_id=HOST, rider_id=7, stamped=True)

        assert stamp_result(mcp_tool_envelope(stamp.model_dump(mode='json'))) == stamp

    @pytest.mark.parametrize('body', _NOT_A_REPLY)
    @pytest.mark.parametrize(
        ('read', 'tool'), [(release_result, 'release_rider'), (stamp_result, 'stamp_rider_deliverability')],
    )
    def test_an_unsuccessful_reply_is_a_write_failure(self, read: Callable[[object], object], tool: str, body: object) -> None:
        with pytest.raises(RiderLedgerWriteFailed):
            read(body)

    def test_an_off_model_reply_names_its_tool(self) -> None:
        with pytest.raises(RiderLedgerWriteFailed, match='release_rider'):
            release_result(mcp_tool_envelope({'host_id': HOST}))


def _lookup_reply(**changes: object) -> dict[str, Any]:
    """An empty lookup page with *changes* to the server's reply; a None drops the key."""
    reply = metadata_page()['result']['structuredContent'] | changes
    return mcp_tool_envelope({key: value for key, value in reply.items() if value is not None})


class TestCarriedRiders:
    """``find_tasks_by_metadata`` on ``rider_of``, with rows: rider id to declared files."""

    def test_each_rider_comes_with_its_declared_files(self) -> None:
        body = metadata_page(
            {'task_id': 7, 'title': 'a', 'status': 'pending', 'metadata': {'files': [A, B], 'rider_of': HOST}},
            {'task_id': 8, 'title': 'b', 'status': 'pending', 'metadata': {'rider_of': HOST}},
        )

        assert carried_riders(body) == {7: (A, B), 8: ()}

    def test_an_empty_page_is_no_riders(self) -> None:
        assert carried_riders(metadata_page()) == {}

    def test_a_page_that_left_rows_out_is_unreadable(self) -> None:
        body = metadata_page({'task_id': 7, 'metadata': {'files': [A]}}, has_more=True)

        with pytest.raises(CarriedRidersUnreadable, match='1 of 2'):
            carried_riders(body)

    def test_a_row_the_server_elided_is_unreadable_and_named(self) -> None:
        """Read as a rider that declares no file, it would be released for a dropped file."""
        body = metadata_page({'task_id': 7, 'metadata': {'_elided': True, 'bytes': 50_000}, 'truncated_row': True})

        with pytest.raises(CarriedRidersUnreadable, match='7'):
            carried_riders(body)

    @pytest.mark.parametrize('body', [
        *_NOT_A_REPLY,
        pytest.param(_lookup_reply(pagination=None), id='no-pagination'),
        pytest.param(_lookup_reply(pagination={'total': 0}), id='no-has-more'),
        pytest.param(_lookup_reply(pagination={'total': 0, 'has_more': 'no'}), id='has-more-not-a-bool'),
        pytest.param(_lookup_reply(results='all of them'), id='results-not-a-list'),
        pytest.param(metadata_page({'title': 'a'}), id='row-without-id'),
    ])
    def test_an_unreadable_reply_is_never_no_riders(self, body: object) -> None:
        with pytest.raises(CarriedRidersUnreadable):
            carried_riders(body)


class TestMalformedRecordsWarnOnce:
    """A held row whose record does not parse is never offered, and is logged once per task and record per process."""

    @pytest.fixture(autouse=True)
    def _fresh_memo(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(riders_module, '_warned_malformed', set())

    @pytest.mark.parametrize(
        ('record', 'malformed'),
        [
            ('followup_hold', {'followup_hold': {'holder': 'the-holder', 'held_at': _AT}}),
            ('followup_items', {'followup_items': {'key': 'x'}}),
            ('rider_ledger', {'rider_ledger': {'offers': 'x'}}),
        ],
    )
    def test_each_malformed_record_warns_once_across_hosts(
        self, caplog: pytest.LogCaptureFixture, record: str, malformed: dict[str, Any],
    ) -> None:
        pool = [held_row(1, [A], **malformed), held_row(2, [A])]

        with caplog.at_level(logging.WARNING, logger='orchestrator.riders'):
            first = _select(_host(HOST, A, B), pool)
            second = _select(_host(HOST + 1, A, B), pool)

        assert _ids(first) == _ids(second) == [2]
        warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        assert len(warnings) == 1
        assert f'task 1 carries a malformed {record} record' in warnings[0]

    def test_another_task_with_the_same_malformed_record_warns_again(self, caplog: pytest.LogCaptureFixture) -> None:
        pool = [held_row(1, [A], rider_ledger={'offers': 'x'}), held_row(2, [A], rider_ledger={'offers': 'x'})]

        with caplog.at_level(logging.WARNING, logger='orchestrator.riders'):
            assert _select(_host(HOST, A, B), pool) == ()

        assert [r.getMessage().split(' carries')[0] for r in caplog.records] == ['riders: task 1', 'riders: task 2']

    def test_the_memo_is_capped_and_says_so_once(
        self, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(riders_module, '_MAX_WARNED_MALFORMED', 2)
        pool = [held_row(task_id, [A], rider_ledger={'offers': 'x'}) for task_id in (1, 2, 3)]

        with caplog.at_level(logging.WARNING, logger='orchestrator.riders'):
            _select(_host(HOST, A, B), pool)

        messages = [r.getMessage() for r in caplog.records]
        assert len(messages) == 3
        assert 'task 3' not in ' '.join(messages)
        assert 'reached its cap of 2' in messages[-1]
