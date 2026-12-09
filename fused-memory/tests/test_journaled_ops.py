"""The journaled-operations layer: one Layer-1 row per ``journaled_op``, one
Layer-2 row per ``journaled_backend_call``, and ``EventSink``'s optional buffer."""

import asyncio
import contextlib
import inspect
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio

from fused_memory.models.reconciliation import EventSource, EventType, ReconciliationEvent
from fused_memory.services.journaled_ops import EventSink, journaled_backend_call, journaled_op
from fused_memory.services.write_journal import WriteJournal


@pytest_asyncio.fixture
async def journal(tmp_path):
    j = WriteJournal(tmp_path / 'wj_journaled_ops')
    await j.initialize()
    yield j
    await j.close()


def _op(journal, *, operation='update_edge', params=None, **overrides):
    kwargs = {
        'source': 'mcp_tool',
        'project_id': 'proj',
        'agent_id': 'agent-1',
        'session_id': 'sess-1',
        'causation_id': 'cid-1',
    }
    kwargs.update(overrides)
    return journaled_op(
        journal, operation, {'edge_uuid': 'e1'} if params is None else params, **kwargs
    )


async def _write_op_rows(journal, causation_id='cid-1'):
    return [o for o in await journal.get_ops_by_causation(causation_id) if o['layer'] == 'write_op']


@pytest.mark.asyncio
async def test_a_clean_body_writes_one_successful_row(journal):
    async with _op(journal, kind='write') as op:
        op.result_summary = {'status': 'updated'}

    assert isinstance(op.write_op_id, str) and op.write_op_id
    rows = await _write_op_rows(journal)
    assert len(rows) == 1
    row = rows[0]
    assert row['id'] == op.write_op_id
    assert row['success'] == 1
    assert row['error'] is None
    assert row['result_summary'] == '{"status": "updated"}'
    assert row['params'] == '{"edge_uuid": "e1"}'
    assert row['operation'] == 'update_edge'
    assert row['source'] == 'mcp_tool'
    assert row['kind'] == 'write'
    assert row['project_id'] == 'proj'
    assert row['agent_id'] == 'agent-1'
    assert row['session_id'] == 'sess-1'
    assert row['causation_id'] == 'cid-1'


@pytest.mark.asyncio
async def test_a_carried_write_op_id_is_used_verbatim(journal):
    async with _op(journal, write_op_id='W-carried') as op:
        pass

    assert op.write_op_id == 'W-carried'
    rows = await _write_op_rows(journal)
    assert [r['id'] for r in rows] == ['W-carried']


@pytest.mark.asyncio
async def test_a_raising_body_journals_the_class_and_message_then_reraises(journal):
    with pytest.raises(ValueError, match='boom'):
        async with _op(journal) as op:
            op.result_summary = {'partial': True}
            raise ValueError('boom')

    rows = await _write_op_rows(journal)
    assert len(rows) == 1
    assert rows[0]['success'] == 0
    assert rows[0]['error'] == 'ValueError: boom'
    assert rows[0]['result_summary'] is None


@pytest.mark.asyncio
async def test_a_cancelled_body_journals_a_failure_then_reraises(journal):
    with pytest.raises(asyncio.CancelledError):
        async with _op(journal):
            raise asyncio.CancelledError()

    rows = await _write_op_rows(journal)
    assert len(rows) == 1
    assert rows[0]['success'] == 0
    assert rows[0]['error'].startswith('CancelledError')


@pytest.mark.asyncio
async def test_fail_journals_its_reason_verbatim_and_keeps_the_summary(journal):
    async with _op(journal) as op:
        op.result_summary = {'graphiti': 'failed'}
        op.fail('degraded: graphiti')

    rows = await _write_op_rows(journal)
    assert len(rows) == 1
    assert rows[0]['success'] == 0
    assert rows[0]['error'] == 'degraded: graphiti'
    assert rows[0]['result_summary'] == '{"graphiti": "failed"}'


@pytest.mark.asyncio
async def test_a_retried_carried_id_converges_on_one_row_in_its_final_state(journal):
    with pytest.raises(RuntimeError):
        async with _op(journal, write_op_id='W-retry'):
            raise RuntimeError('transient')
    async with _op(journal, write_op_id='W-retry') as op:
        op.result_summary = 'landed'

    rows = await _write_op_rows(journal)
    assert len(rows) == 1
    assert rows[0]['id'] == 'W-retry'
    assert rows[0]['success'] == 1
    assert rows[0]['error'] is None
    assert rows[0]['result_summary'] == 'landed'


@pytest.mark.asyncio
async def test_provenance_defaults_to_the_journals_own_default(journal):
    async with _op(journal, causation_id='cid-default') as default_op:
        pass
    async with _op(journal, causation_id='cid-derived', provenance='derived') as derived_op:
        pass

    default_row = await journal.get_write_op(default_op.write_op_id)
    derived_row = await journal.get_write_op(derived_op.write_op_id)
    assert default_row is not None and derived_row is not None
    assert default_row['provenance'] == 'original'
    assert derived_row['provenance'] == 'derived'


@pytest.mark.asyncio
async def test_a_failed_read_is_stored_per_row_as_a_read(journal):
    async with _op(journal, operation='search', params={'query': 'q'}, kind='read') as op:
        op.fail('degraded: failed_stores=[graphiti]')

    rows = await _write_op_rows(journal)
    assert len(rows) == 1
    assert rows[0]['operation'] == 'search'
    assert rows[0]['kind'] == 'read'
    assert rows[0]['success'] == 0


@pytest.mark.asyncio
async def test_params_are_snapshotted_at_entry(journal):
    params = {'edge_uuid': 'e1'}
    async with _op(journal, params=params):
        params['grown_mid_body'] = 'late'

    rows = await _write_op_rows(journal)
    assert rows[0]['params'] == '{"edge_uuid": "e1"}'


async def _returns(value):
    return value


async def _raises(exc):
    raise exc


def _backend_call(journal, coro, **overrides):
    kwargs = {
        'write_op_id': 'W-backend',
        'causation_id': 'cid-backend',
        'backend': 'graphiti',
        'operation': 'update_edge',
        'payload': {'edge_uuid': 'e1'},
        'coro': coro,
    }
    kwargs.update(overrides)
    return journaled_backend_call(journal, **kwargs)


@pytest.mark.asyncio
async def test_a_backend_call_returns_its_result_and_journals_one_success_row(journal):
    result = {'uuid': 'e1', 'fact': 'x' * 600}

    returned = await _backend_call(journal, _returns(result))

    assert returned is result
    rows = await journal.get_backend_ops_for_write_op('W-backend')
    assert len(rows) == 1
    row = rows[0]
    assert row['success'] == 1
    assert row['error'] is None
    assert row['backend'] == 'graphiti'
    assert row['operation'] == 'update_edge'
    assert row['causation_id'] == 'cid-backend'
    assert row['payload'] == '{"edge_uuid": "e1"}'
    assert row['result_summary'] == str(result)[:500]
    assert row['duration_ms'] >= 0


@pytest.mark.asyncio
async def test_a_raising_backend_call_propagates_and_journals_one_failure_row(journal):
    error = ValueError('edge vanished')

    with pytest.raises(ValueError) as raised:
        await _backend_call(journal, _raises(error))

    assert raised.value is error
    rows = await journal.get_backend_ops_for_write_op('W-backend')
    assert len(rows) == 1
    assert rows[0]['success'] == 0
    assert rows[0]['error'] == 'ValueError: edge vanished'
    assert rows[0]['duration_ms'] >= 0


@pytest.mark.asyncio
async def test_a_cancelled_backend_call_reraises_and_journals_one_failure_row(journal):
    with pytest.raises(asyncio.CancelledError):
        await _backend_call(journal, _raises(asyncio.CancelledError()))

    rows = await journal.get_backend_ops_for_write_op('W-backend')
    assert len(rows) == 1
    assert rows[0]['success'] == 0
    assert rows[0]['error'].startswith('CancelledError')


@pytest.mark.asyncio
async def test_on_landed_runs_once_after_the_call_and_before_its_success_row(
    journal, monkeypatch,
):
    order: list[str] = []
    log_backend_op = journal.log_backend_op

    async def recording_log_backend_op(**kwargs):
        order.append('success row' if kwargs['success'] else 'failure row')
        await log_backend_op(**kwargs)

    monkeypatch.setattr(journal, 'log_backend_op', recording_log_backend_op)

    async def backend():
        order.append('backend returned')
        return {'uuid': 'e1'}

    await _backend_call(journal, backend(), on_landed=lambda: order.append('landed'))

    assert order == ['backend returned', 'landed', 'success row']


@pytest.mark.asyncio
async def test_on_landed_never_runs_for_a_failed_call(journal):
    landed: list[str] = []

    with pytest.raises(RuntimeError):
        await _backend_call(
            journal, _raises(RuntimeError('down')), on_landed=lambda: landed.append('landed'),
        )

    assert landed == []


@pytest.mark.asyncio
async def test_a_probe_that_fails_to_open_is_journaled_and_closes_the_call_unawaited(journal):
    started: list[str] = []

    async def backend():
        started.append('started')
        return {'uuid': 'e1'}

    @contextlib.asynccontextmanager
    async def broken_probe():
        raise RuntimeError('probe down')
        yield

    coro = backend()
    with pytest.raises(RuntimeError, match='probe down'):
        await _backend_call(journal, coro, token_probe=broken_probe)

    assert inspect.getcoroutinestate(coro) == inspect.CORO_CLOSED
    assert started == []
    rows = await journal.get_backend_ops_for_write_op('W-backend')
    assert len(rows) == 1
    assert rows[0]['success'] == 0
    assert rows[0]['error'] == 'RuntimeError: probe down'


def _event() -> ReconciliationEvent:
    return ReconciliationEvent(
        id='ev-1',
        type=EventType.memory_updated,
        source=EventSource.agent,
        project_id='proj',
        timestamp=datetime.now(UTC),
        payload={'edge_uuid': 'e1', 'store': 'graphiti'},
    )


@pytest.mark.asyncio
async def test_an_unwired_sink_has_no_buffer_and_emits_nothing():
    sink = EventSink()

    await sink.emit(_event())

    assert sink.buffer is None


@pytest.mark.asyncio
async def test_a_wired_sink_pushes_the_same_event_to_its_buffer():
    sink = EventSink()
    buffer = MagicMock()
    buffer.push = AsyncMock()
    event = _event()

    sink.wire(buffer)
    await sink.emit(event)

    assert sink.buffer is buffer
    buffer.push.assert_awaited_once()
    assert buffer.push.await_args.args[0] is event
