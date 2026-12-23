"""One runs.db event per verify command run, carrying its C4 record (task 10459).

PRD ``plans/per-consumer-resource-recording-prd.md`` C4 and D8, leaf 5. The
payload is documented beside ``EventType.verify_command_resources`` in
``shared/src/shared/run_events.py``.
"""

from __future__ import annotations

import threading
from pathlib import Path

import pytest

from orchestrator.command_resources_event import (
    emit_command_resources,
    emit_command_resources_off_loop,
)
from orchestrator.config import LOCAL_VERIFY_HOST_NAME
from orchestrator.event_store import EventStore, EventType
from orchestrator.verify_command_resources import Capture, CommandResources
from orchestrator.verify_runner import HostAllocator, LocalRunner

_MERGE_SHA = 'm' * 40


def _store(tmp_path: Path) -> EventStore:
    return EventStore(tmp_path / 'runs.db', run_id='r')


def _rows(store: EventStore) -> list[dict]:
    return store.fetch_events_by_type(EventType.verify_command_resources)


_REC_A = CommandResources(
    capture=Capture.EXIT,
    capture_reason='read by the scope script after the command exited',
    cpu_usec=4200000,
    memory_peak_bytes=209715200,
    role='merge',
    task_id='9999',
    leg='test',
    module='orchestrator',
    host='laptop',
)
_REC_B = CommandResources(
    capture=Capture.RELOCATED,
    capture_reason='work also ran in run-u1.scope',
    relocated_scopes=('run-u1.scope',),
    cpu_usec=10,
    role='task',
    leg='lint',
    module='orchestrator',
)


class TestEmitCommandResources:
    def test_one_row_per_record_in_order_with_the_record_verbatim(self, tmp_path):
        store = _store(tmp_path)

        emit_command_resources(
            store, (_REC_A, _REC_B),
            runner='laptop', task_id='10459', merge_sha=_MERGE_SHA, request_id='req-1',
        )

        rows = _rows(store)
        assert len(rows) == 2
        for row, record in zip(rows, (_REC_A, _REC_B), strict=True):
            assert (row['task_id'], row['phase'], row['role']) == ('10459', 'verify', record.role)
            assert row['data'] == {
                'runner': 'laptop',
                'task_id': '10459',
                'merge_sha': _MERGE_SHA,
                'request_id': 'req-1',
                'record': record.to_dict(),
            }
            assert CommandResources.from_dict(row['data']['record']) == record

    def test_merge_sha_and_request_id_default_to_null(self, tmp_path):
        store = _store(tmp_path)

        emit_command_resources(store, (_REC_A,), runner=LOCAL_VERIFY_HOST_NAME, task_id=None)

        (row,) = _rows(store)
        assert row['task_id'] is None
        assert row['data']['merge_sha'] is None
        assert row['data']['request_id'] is None
        assert row['data']['task_id'] is None
        assert row['data']['runner'] == 'local'

    def test_no_records_write_no_row(self, tmp_path):
        store = _store(tmp_path)

        emit_command_resources(store, (), runner='laptop', task_id='10459')

        assert _rows(store) == []

    def test_no_store_is_a_no_op(self):
        emit_command_resources(None, (_REC_A,), runner='laptop', task_id='10459')


class TestEmitCommandResourcesOffLoop:
    @pytest.mark.asyncio
    async def test_every_row_is_written_before_it_returns(self, tmp_path):
        store = _store(tmp_path)

        await emit_command_resources_off_loop(
            store, iter((_REC_A, _REC_B)),
            runner='laptop', task_id='10459', merge_sha=_MERGE_SHA, request_id='req-1',
        )

        rows = _rows(store)
        assert [CommandResources.from_dict(row['data']['record']) for row in rows] == [_REC_A, _REC_B]
        assert {row['data']['request_id'] for row in rows} == {'req-1'}

    @pytest.mark.asyncio
    async def test_the_rows_are_written_off_the_event_loop_thread(self, tmp_path, monkeypatch):
        store = _store(tmp_path)
        written_on: list[threading.Thread] = []
        real_emit = store.emit

        def noting_emit(*args, **kwargs):
            written_on.append(threading.current_thread())
            return real_emit(*args, **kwargs)

        monkeypatch.setattr(store, 'emit', noting_emit)

        await emit_command_resources_off_loop(store, (_REC_A, _REC_B), runner='local', task_id='10459')

        assert len(_rows(store)) == 2
        assert len(written_on) == 2
        assert threading.current_thread() not in written_on

    @pytest.mark.asyncio
    async def test_no_store_and_no_records_are_no_ops(self, tmp_path):
        store = _store(tmp_path)

        await emit_command_resources_off_loop(None, (_REC_A,), runner='laptop', task_id='10459')
        await emit_command_resources_off_loop(store, (), runner='laptop', task_id='10459')

        assert _rows(store) == []


def test_the_local_runner_and_the_local_slot_share_one_name():
    assert LOCAL_VERIFY_HOST_NAME == 'local'
    assert LocalRunner.name == LOCAL_VERIFY_HOST_NAME
    assert HostAllocator([]).local_name == LOCAL_VERIFY_HOST_NAME
