"""Pure-function tests for redux_api.shape_memory, the /memory payload shaper."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from dashboard.data import redux_api
from dashboard.data.datum import DatumContractError, DatumInvariant, unknown_datum
from dashboard.data.memory import (
    GRAPHITI_NODES,
    MEMORY_FANOUT_FRESHNESS_BOUND_SECONDS,
    PLAN_ROUTE_FRESHNESS_BOUND_SECONDS,
    STORE_COUNTS,
    StoreCount,
    plan_route_datum,
    store_total_datum,
    write_queue_datum,
)

# ---------------------------------------------------------------------------
# shape_memory
# ---------------------------------------------------------------------------

_MEMORY_SERVED_AT = datetime(2026, 10, 3, 12, 0, 30, tzinfo=UTC)
_ONLINE_STATUS = {'graphiti': {}, 'mem0': {}, 'projects': {}}
_OFFLINE_STATUS = {'offline': True, 'error': 'unreachable'}


def _queue_datum(*, pending=0, retry=0, dead=0, oldest=None, measured_at=_MEMORY_SERVED_AT):
    """A reachable write-queue reading, built by its real producer."""
    return write_queue_datum(
        {
            'counts': {'pending': pending, 'retry': retry, 'dead': dead},
            'oldest_pending_age_seconds': oldest,
        },
        measured_at=measured_at,
    )


def _plan_route_reading(*, state='ok', measured_at=_MEMORY_SERVED_AT, **fields):
    """A reachable plan-route reading, built by its real producer."""
    return plan_route_datum(
        {**_ONLINE_STATUS, 'plan_route': {'state': state, **fields}}, measured_at=measured_at,
    )


def _store_totals(status, counts=STORE_COUNTS):
    """One total per store in *counts*, each built from *status* by its real producer."""
    return {count: store_total_datum(status, count, measured_at=_MEMORY_SERVED_AT) for count in counts}


def _shape_memory(status, queue=None, *, totals=None, **kwargs):
    """shape_memory with every store total built from *status*, bar those *totals* replaces."""
    kwargs.setdefault('plan_route', _plan_route_reading())
    return redux_api.shape_memory(
        status,
        _queue_datum() if queue is None else queue,
        store_totals={**_store_totals(status), **(totals or {})},
        **kwargs,
        served_at=_MEMORY_SERVED_AT,
    )


def test_shape_memory_offline_keeps_required_keys():
    """fused-memory unreachable means its stores went unmeasured: neither
    connected nor disconnected is honest, so ``connected`` is null."""
    body = _shape_memory(_OFFLINE_STATUS)
    ms = body['MEMORY_STATUS']
    assert ms['graphiti']['connected'] is None
    assert ms['mem0']['connected'] is None
    assert 'taskmaster' not in ms, 'get_status serves no taskmaster key; any value is invented'
    assert ms['queue']['stats']['value']['pending'] == 0
    assert ms['offline'] is True


def test_shape_memory_offline_status_still_renders_a_measured_queue():
    """get_status offline / get_queue_stats online: the queue's state, not zeros."""
    body = _shape_memory(_OFFLINE_STATUS, _queue_datum(pending=4, retry=1))
    stats = body['MEMORY_STATUS']['queue']['stats']
    assert stats['state'] == 'fresh'
    assert stats['value']['pending'] == 4
    assert stats['value']['retry'] == 1
    assert stats['as_of'] == _MEMORY_SERVED_AT.isoformat()


def test_shape_memory_online_status_renders_an_unmeasured_queue_as_unknown():
    queue = unknown_datum(
        'http://localhost:8002: ConnectError: refused', MEMORY_FANOUT_FRESHNESS_BOUND_SECONDS,
    )
    body = _shape_memory(_ONLINE_STATUS, queue)
    block = body['MEMORY_STATUS']['queue']
    assert block['stats']['state'] == 'unknown'
    assert block['stats']['value'] is None
    assert block['stats']['reason'] == 'http://localhost:8002: ConnectError: refused'
    assert 'counts' not in block
    assert 'offline' not in block, 'the Datum state carries the offline fact now'


@pytest.mark.parametrize('status', [_ONLINE_STATUS, _OFFLINE_STATUS], ids=['online', 'offline'])
def test_shape_memory_queue_block_is_one_normaliser_for_both_branches(status):
    queue = _queue_datum(pending=2, oldest=3.0)
    spark = {'labels': ['2026-10-03T11:00:00+00:00'], 'values': [2]}
    online = _shape_memory(_ONLINE_STATUS, queue, queue_spark=spark)
    shaped = _shape_memory(status, queue, queue_spark=spark)
    assert shaped['MEMORY_STATUS']['queue'] == online['MEMORY_STATUS']['queue']
    assert shaped['MEMORY_STATUS']['queue']['spark'] == spark


def test_shape_memory_refuses_a_queue_that_is_not_a_datum():
    with pytest.raises(DatumContractError) as raised:
        _shape_memory(_ONLINE_STATUS, {'counts': {'pending': 0}})
    assert raised.value.invariant is DatumInvariant.DATUM_REQUIRED


def test_shape_memory_ages_a_queue_reading_past_its_bound():
    measured_at = _MEMORY_SERVED_AT - timedelta(seconds=MEMORY_FANOUT_FRESHNESS_BOUND_SECONDS + 30)
    body = _shape_memory(_ONLINE_STATUS, _queue_datum(pending=1, measured_at=measured_at))
    stats = body['MEMORY_STATUS']['queue']['stats']
    assert stats['state'] == 'stale'
    assert stats['value']['pending'] == 1
    assert 'freshness bound' in stats['reason']


_CAPPED_ROUTE = {
    'state': 'capped',
    'capped_since': '2026-10-03T11:40:00+00:00',
    'resets_at': '2026-10-03T16:00:00+00:00',
    'next_probe_at': '2026-10-03T12:10:00+00:00',
    'parked_items': 3,
    'judge_fail_opens_since_latch': 2,
    'escalation_id': 'esc-plan-route-capped-1',
}


@pytest.mark.parametrize('status', [_ONLINE_STATUS, _OFFLINE_STATUS], ids=['online', 'offline'])
def test_shape_memory_serves_the_plan_route_on_both_branches(status):
    """get_status's plan_route is one Datum served the same whether the stores answered."""
    measured_at = _MEMORY_SERVED_AT - timedelta(seconds=5)
    plan_route = _plan_route_reading(measured_at=measured_at, **_CAPPED_ROUTE)
    body = _shape_memory(status, plan_route=plan_route)
    served = body['MEMORY_STATUS']['plan_route']
    assert served == plan_route.to_wire()
    assert served['state'] == 'fresh'
    assert served['value']['state'] == 'capped'
    assert served['value']['parked_items'] == 3
    assert served['as_of'] == measured_at.isoformat()


@pytest.mark.parametrize('status', [_ONLINE_STATUS, _OFFLINE_STATUS], ids=['online', 'offline'])
def test_shape_memory_serves_an_unmeasured_plan_route_as_unknown(status):
    plan_route = unknown_datum('get_status reports no plan_route', PLAN_ROUTE_FRESHNESS_BOUND_SECONDS)
    served = _shape_memory(status, plan_route=plan_route)['MEMORY_STATUS']['plan_route']
    assert served['state'] == 'unknown'
    assert served['value'] is None
    assert served['reason'] == 'get_status reports no plan_route'


def test_shape_memory_ages_a_plan_route_reading_past_its_bound():
    measured_at = _MEMORY_SERVED_AT - timedelta(seconds=PLAN_ROUTE_FRESHNESS_BOUND_SECONDS + 30)
    plan_route = _plan_route_reading(measured_at=measured_at, **_CAPPED_ROUTE)
    served = _shape_memory(_ONLINE_STATUS, plan_route=plan_route)['MEMORY_STATUS']['plan_route']
    assert served['state'] == 'stale'
    assert served['value']['state'] == 'capped'
    assert 'freshness bound' in served['reason']


def test_shape_memory_refuses_a_plan_route_that_is_not_a_datum():
    with pytest.raises(DatumContractError) as raised:
        _shape_memory(_ONLINE_STATUS, plan_route={'state': 'ok'})
    assert raised.value.invariant is DatumInvariant.DATUM_REQUIRED


def test_shape_memory_payload_carries_served_at():
    body = _shape_memory(_ONLINE_STATUS)
    assert body['served_at'] == _MEMORY_SERVED_AT.isoformat()


def test_shape_memory_uptime_threaded_when_present():
    """online status with uptime fields → both appear in MEMORY_STATUS."""
    body = _shape_memory(
        {
            'graphiti': {},
            'mem0': {},
            'uptime_seconds': 277020,
            'started_at': '2026-06-12T10:00:00+00:00',
        },
    )
    ms = body['MEMORY_STATUS']
    assert ms['uptime_seconds'] == 277020
    assert ms['started_at'] == '2026-06-12T10:00:00+00:00'


def test_shape_memory_uptime_none_when_absent():
    """online status missing uptime fields → keys present but None."""
    body = _shape_memory({'graphiti': {}, 'mem0': {}})
    ms = body['MEMORY_STATUS']
    assert ms['uptime_seconds'] is None
    assert ms['started_at'] is None


def test_shape_memory_offline_uptime_keys_none():
    """offline status → uptime_seconds and started_at present and None."""
    body = _shape_memory(_OFFLINE_STATUS)
    ms = body['MEMORY_STATUS']
    assert 'uptime_seconds' in ms
    assert ms['uptime_seconds'] is None
    assert 'started_at' in ms
    assert ms['started_at'] is None


def test_shape_memory_online_passes_the_queue_and_projects_through():
    body = _shape_memory(
        {'graphiti': {'connected': True}, 'mem0': {'connected': True},
         'projects': {'dark_factory': {'graphiti_nodes': 100, 'mem0_memories': 50}}},
        _queue_datum(pending=4, oldest=12.5),
    )
    ms = body['MEMORY_STATUS']
    assert ms['queue']['stats']['value']['pending'] == 4
    assert ms['queue']['stats']['value']['oldest_pending_age_seconds'] == 12.5
    assert ms['projects']['dark_factory']['graphiti_nodes'] == 100
    assert ms['projects']['dark_factory']['mem0_memories'] == 50


def test_shape_memory_offline_serves_the_store_totals_as_holes():
    ms = _shape_memory(_OFFLINE_STATUS)['MEMORY_STATUS']
    for total in (ms['graphiti']['node_count'], ms['mem0']['memory_count']):
        assert total['state'] == 'unknown'
        assert total['value'] is None
        assert total['reason'] == 'unreachable'
    assert 'edge_count' not in ms['graphiti'], 'nothing measures edges'
    assert 'episode_count' not in ms['graphiti'], 'nothing measures episodes'


def test_shape_memory_online_without_counts_derives_totals_from_projects():
    projects = {
        'a': {'graphiti_nodes': 10, 'mem0_memories': 5},
        'b': {'graphiti_nodes': 1, 'mem0_memories': 0},
    }
    ms = _shape_memory({
        'graphiti': {'connected': True}, 'mem0': {'connected': True}, 'projects': projects,
    })['MEMORY_STATUS']
    assert ms['graphiti']['node_count'] == {
        'value': 11,
        'as_of': _MEMORY_SERVED_AT.isoformat(),
        'state': 'fresh',
        'reason': None,
        'freshness_bound_seconds': MEMORY_FANOUT_FRESHNESS_BOUND_SECONDS,
    }
    assert ms['mem0']['memory_count']['value'] == 5
    assert ms['mem0']['memory_count']['state'] == 'fresh'
    assert 'edge_count' not in ms['graphiti']
    assert 'episode_count' not in ms['graphiti']
    for pid, counts in projects.items():
        assert ms['projects'][pid]['graphiti_nodes'] == counts['graphiti_nodes']
        assert ms['projects'][pid]['mem0_memories'] == counts['mem0_memories']


def test_shape_memory_a_failed_project_count_makes_the_total_a_lower_bound():
    ms = _shape_memory({
        'graphiti': {'connected': True},
        'mem0': {'connected': True},
        'projects': {
            'alpha': {'graphiti_nodes': 10, 'mem0_memories': 5},
            'bravo': {'graphiti_nodes': -1, 'mem0_memories': 0},
        },
    })['MEMORY_STATUS']
    node_count = ms['graphiti']['node_count']
    assert node_count['state'] == 'lower_bound'
    assert node_count['value'] == 10
    assert 'bravo' in node_count['reason']


@pytest.mark.parametrize('count', STORE_COUNTS, ids=lambda count: count.store)
def test_shape_memory_refuses_store_totals_that_are_not_datums(count):
    with pytest.raises(DatumContractError) as raised:
        _shape_memory(_ONLINE_STATUS, totals={count: 11})
    assert raised.value.invariant is DatumInvariant.DATUM_REQUIRED


@pytest.mark.parametrize('counts', [
    pytest.param(STORE_COUNTS[:1], id='a-store-missing'),
    pytest.param((*STORE_COUNTS, StoreCount('neo4j', 'neo4j_nodes')), id='a-store-it-does-not-serve'),
])
def test_shape_memory_refuses_anything_but_one_total_per_served_store(counts):
    with pytest.raises(ValueError, match='one total per store'):
        redux_api.shape_memory(
            _ONLINE_STATUS,
            _queue_datum(),
            store_totals=_store_totals(_ONLINE_STATUS, counts),
            plan_route=_plan_route_reading(),
            served_at=_MEMORY_SERVED_AT,
        )


def test_shape_memory_serves_each_store_the_spark_of_its_own_count():
    """metrics.py::get_memory_sparks keys each series by the per-project count it sums."""
    sparks = {
        'graphiti_nodes': {'labels': ['t0', 't1'], 'values': [10, 11]},
        'mem0_memories': {'labels': ['t0', 't1'], 'values': [4, 5]},
    }
    ms = _shape_memory(_ONLINE_STATUS, sparks=sparks)['MEMORY_STATUS']
    assert ms['graphiti']['spark'] == sparks['graphiti_nodes']
    assert ms['mem0']['spark'] == sparks['mem0_memories']


def test_shape_memory_ages_a_store_total_past_its_bound():
    measured_at = _MEMORY_SERVED_AT - timedelta(seconds=MEMORY_FANOUT_FRESHNESS_BOUND_SECONDS + 30)
    status = {'graphiti': {'connected': True}, 'mem0': {'connected': True}, 'projects': {}}
    body = _shape_memory(
        status, totals={GRAPHITI_NODES: store_total_datum(status, GRAPHITI_NODES, measured_at=measured_at)},
    )
    node_count = body['MEMORY_STATUS']['graphiti']['node_count']
    assert node_count['state'] == 'stale'
    assert node_count['value'] == 0
    assert 'freshness bound' in node_count['reason']


def test_shape_memory_online_serves_connectivity_as_get_status_measured_it():
    body = _shape_memory({
        'graphiti': {'connected': True},
        'mem0': {'connected': False, 'error': 'qdrant down'},
    })
    ms = body['MEMORY_STATUS']
    assert ms['graphiti']['connected'] is True
    assert ms['mem0']['connected'] is False
    assert ms['mem0']['error'] == 'qdrant down'


def test_shape_memory_online_never_invents_connectivity():
    """An absent flag is unmeasured (null), never True; and get_status serves
    no taskmaster key, so none is served."""
    body = _shape_memory({'graphiti': {}, 'mem0': {}})
    ms = body['MEMORY_STATUS']
    assert ms['graphiti']['connected'] is None
    assert ms['mem0']['connected'] is None
    assert 'taskmaster' not in ms


def test_shape_memory_a_store_block_that_is_not_an_object_is_unmeasured():
    """A block it cannot read is served as one unmeasured store, not a raise."""
    ms = _shape_memory({
        'graphiti': 'falkordb down',
        'mem0': {'connected': True},
        'projects': {'a': {'graphiti_nodes': 0, 'mem0_memories': 5}},
    })['MEMORY_STATUS']
    assert ms['graphiti']['connected'] is None
    assert ms['graphiti']['node_count']['state'] == 'unknown'
    assert ms['mem0']['connected'] is True
    assert ms['mem0']['memory_count']['value'] == 5


# ---------------------------------------------------------------------------
# shape_memory — WAL block
# ---------------------------------------------------------------------------


def _basic_status_and_queue():
    return {'graphiti': {}, 'mem0': {}, 'projects': {}}, _queue_datum()


def test_shape_memory_wal_offline_when_wal_missing():
    status, queue = _basic_status_and_queue()
    body = _shape_memory(status, queue, wal=None)
    wal = body['MEMORY_STATUS']['wal']
    assert wal['status'] == 'offline'
    assert wal['rows'] == []


def test_shape_memory_wal_offline_payload_propagates_error():
    status, queue = _basic_status_and_queue()
    body = _shape_memory(status, queue, wal={'offline': True, 'error': 'unreachable'})
    wal = body['MEMORY_STATUS']['wal']
    assert wal['status'] == 'offline'
    assert wal['reason'] == 'unreachable'


def test_shape_memory_wal_ok_when_all_rows_healthy():
    from datetime import UTC, datetime
    now_iso = datetime.now(UTC).isoformat()
    status, queue = _basic_status_and_queue()
    body = _shape_memory(status, queue, wal={
        'stores': {
            'http://srv': {
                'task_backend': {'ts': now_iso, 'busy': 0, 'log': 12, 'checkpointed': 12,
                                 'detail': '1 project(s)'},
                'recon_journal': {'ts': now_iso, 'busy': 0, 'log': 4, 'checkpointed': 4,
                                  'detail': None},
            },
        },
    })
    wal = body['MEMORY_STATUS']['wal']
    assert wal['status'] == 'ok'
    assert wal['reason'] is None
    assert {r['store'] for r in wal['rows']} == {'task_backend', 'recon_journal'}
    for row in wal['rows']:
        assert row['status'] == 'ok'


def test_shape_memory_wal_red_on_busy_row():
    from datetime import UTC, datetime
    now_iso = datetime.now(UTC).isoformat()
    status, queue = _basic_status_and_queue()
    body = _shape_memory(status, queue, wal={
        'stores': {'http://srv': {
            'recon_journal': {'ts': now_iso, 'busy': 1, 'log': 200, 'checkpointed': 0,
                              'detail': None},
        }},
    })
    wal = body['MEMORY_STATUS']['wal']
    assert wal['status'] == 'red'
    assert 'recon_journal' in (wal['reason'] or '')
    assert wal['rows'][0]['status'] == 'red'


def test_shape_memory_wal_warn_on_log_frames_overflow():
    from datetime import UTC, datetime
    now_iso = datetime.now(UTC).isoformat()
    status, queue = _basic_status_and_queue()
    body = _shape_memory(status, queue, wal={
        'stores': {'http://srv': {
            'event_buffer': {'ts': now_iso, 'busy': 0, 'log': 10_000, 'checkpointed': 10_000,
                             'detail': None},
        }},
    })
    wal = body['MEMORY_STATUS']['wal']
    assert wal['status'] == 'warn'
    assert 'log=' in (wal['reason'] or '')


def test_shape_memory_wal_red_on_stale_ts():
    from datetime import UTC, datetime, timedelta
    old_iso = (datetime.now(UTC) - timedelta(hours=2)).isoformat()
    status, queue = _basic_status_and_queue()
    body = _shape_memory(status, queue, wal={
        'stores': {'http://srv': {
            'write_journal': {'ts': old_iso, 'busy': 0, 'log': 5, 'checkpointed': 5,
                              'detail': None},
        }},
    })
    wal = body['MEMORY_STATUS']['wal']
    assert wal['status'] == 'red'
    assert 'stale' in (wal['reason'] or '')


def test_shape_wal_status_red_on_corrupt_ts(caplog):
    """A corrupt ts string causes row status='red' with reason 'corrupt ts',
    panel status escalates to 'red', and a WARNING is emitted (via parse_timestamp_or_warn).

    Fails today because the except-ValueError path sets ts_dt=None -> age_s=None ->
    stale guard skipped, so row stays 'ok' and no WARNING is emitted.
    """
    import logging

    status, queue = _basic_status_and_queue()
    with caplog.at_level(logging.WARNING):
        body = _shape_memory(status, queue, wal={
            'stores': {'http://srv': {
                'task_backend': {
                    'ts': 'not-a-date',
                    'busy': 0,
                    'log': 5,
                    'checkpointed': 5,
                    'detail': None,
                },
            }},
        })
    wal = body['MEMORY_STATUS']['wal']
    # Row must be red with a 'corrupt ts' reason.
    assert len(wal['rows']) == 1
    row = wal['rows'][0]
    assert row['status'] == 'red', (
        f"expected row status='red' for corrupt ts, got {row['status']!r}; "
        f"row reason: {row.get('reason')!r}"
    )
    assert 'corrupt' in (row['reason'] or '').lower(), (
        f"expected 'corrupt' in row reason, got {row.get('reason')!r}"
    )
    # Panel-level status must escalate.
    assert wal['status'] == 'red', (
        f"expected panel status='red', got {wal['status']!r}"
    )
    # A WARNING must have been emitted (from shared.timestamps.parse_timestamp_or_warn).
    warning_records = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert warning_records, (
        'expected at least one WARNING for corrupt ts, but no warnings were emitted'
    )


def test_shape_wal_status_ok_on_valid_recent_ts():
    """A store with a valid recent ts stays 'ok' — no regression from the fix."""
    from datetime import UTC, datetime
    now_iso = datetime.now(UTC).isoformat()
    status, queue = _basic_status_and_queue()
    body = _shape_memory(status, queue, wal={
        'stores': {'http://srv': {
            'task_backend': {'ts': now_iso, 'busy': 0, 'log': 0, 'checkpointed': 0,
                             'detail': None},
        }},
    })
    wal = body['MEMORY_STATUS']['wal']
    assert wal['status'] == 'ok'
    assert wal['rows'][0]['status'] == 'ok'


def test_shape_wal_status_benign_on_missing_ts(caplog):
    """A store where ts is None stays benign — missing ts is not an error."""
    import logging

    status, queue = _basic_status_and_queue()
    with caplog.at_level(logging.WARNING):
        body = _shape_memory(status, queue, wal={
            'stores': {'http://srv': {
                'task_backend': {'ts': None, 'busy': 0, 'log': 0, 'checkpointed': 0,
                                 'detail': None},
            }},
        })
    wal = body['MEMORY_STATUS']['wal']
    row = wal['rows'][0]
    assert row['status'] == 'ok', (
        f"expected row status='ok' for missing ts (benign), got {row['status']!r}"
    )
    warning_records = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert not warning_records, (
        f'expected no WARNINGs for missing ts, got: {[r.message for r in warning_records]}'
    )


# ---------------------------------------------------------------------------
# _shape_wal_status now-threading (task 2281)
# ---------------------------------------------------------------------------


def test_shape_wal_status_now_threading_age_seconds():
    """_shape_wal_status(wal, now=fixed) computes age_seconds against the passed now."""
    from datetime import UTC, datetime, timedelta

    fixed = datetime(2026, 4, 11, 12, 0, 0, tzinfo=UTC)
    ts = fixed - timedelta(minutes=10)
    wal = {'stores': {'http://srv': {
        'task_backend': {'ts': ts.isoformat(), 'busy': 0, 'log': 0, 'checkpointed': 0,
                          'detail': None},
    }}}

    body = redux_api._shape_wal_status(wal, now=fixed)

    assert body['rows'][0]['age_seconds'] == 600


def test_shape_wal_status_now_threading_stale_boundary():
    """Stale/red status flips exactly at _WAL_STALE_SECONDS relative to the passed now."""
    from datetime import UTC, datetime, timedelta

    fixed = datetime(2026, 4, 11, 12, 0, 0, tzinfo=UTC)
    just_inside = fixed - timedelta(seconds=redux_api._WAL_STALE_SECONDS)
    just_outside = fixed - timedelta(seconds=redux_api._WAL_STALE_SECONDS + 1)

    def _wal_at(ts):
        return {'stores': {'http://srv': {
            'task_backend': {'ts': ts.isoformat(), 'busy': 0, 'log': 0, 'checkpointed': 0,
                              'detail': None},
        }}}

    ok_body = redux_api._shape_wal_status(_wal_at(just_inside), now=fixed)
    red_body = redux_api._shape_wal_status(_wal_at(just_outside), now=fixed)

    assert ok_body['status'] == 'ok'
    assert red_body['status'] == 'red'
    assert 'stale' in (red_body['reason'] or '')


def test_shape_wal_status_no_now_brackets_real_clock():
    """Without now, _shape_wal_status still derives age_seconds from the current UTC clock.

    Brackets the real clock read with before/after captures (rather than patching
    a module-level ``datetime`` symbol) because the no-now branch resolves through
    ``resolve_now`` in ``dashboard.data.utils``.
    """
    from datetime import UTC, datetime, timedelta

    before = datetime.now(UTC)
    ts = before - timedelta(minutes=5)
    wal = {'stores': {'http://srv': {
        'task_backend': {'ts': ts.isoformat(), 'busy': 0, 'log': 0, 'checkpointed': 0,
                          'detail': None},
    }}}

    body = redux_api._shape_wal_status(wal)
    after = datetime.now(UTC)

    age = body['rows'][0]['age_seconds']
    lower = int((before - ts).total_seconds())
    upper = int((after - ts).total_seconds()) + 1
    assert lower <= age <= upper
