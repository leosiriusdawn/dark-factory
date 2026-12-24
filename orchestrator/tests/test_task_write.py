"""MetadataWriteFailed and metadata_write_failure: when an update_task reply did not land.

The classifier reads the JSON-RPC body ``Scheduler.dispatch_tool`` returns, so
every case here is a hand-built body.
"""
from __future__ import annotations

import copy
import pickle
from collections.abc import MutableMapping
from typing import Any

import pytest
from _tool_reply_fixtures import (
    JSONRPC_ERROR_BODY,
    is_error_text_result,
    json_text_result,
    structured_result,
)
from shared.mcp_envelope import EnvelopeParseError, EnvelopeShape
from shared.task_metadata_wire import MetadataMode

from orchestrator.task_write import MetadataWriteFailed, TaskMetadataWriter, metadata_write_failure


def _body(result: dict[str, Any]) -> dict[str, Any]:
    return {'jsonrpc': '2.0', 'id': 1, 'result': result}


def _structured(payload: dict[str, Any]) -> dict[str, Any]:
    return _body(structured_result(payload))


def _text_only(payload: dict[str, Any]) -> dict[str, Any]:
    return _body(json_text_result(payload))


_DONE_PROVENANCE_REFUSAL = {
    'error': 'done_provenance_via_update_task',
    'error_type': 'DoneProvenanceWriteAuthorityError',
    'task_id': '7',
}


@pytest.mark.parametrize('body', [
    _structured({
        'id': '7', 'message': 'updated', 'updated': True,
        'updated_task': {'id': '7', 'metadata': {}},
    }),
    _text_only({'id': '7', 'title': 'T', 'description': 'D'}),
], ids=['structured', 'text-only'])
def test_a_landed_write_is_no_failure(body):
    assert metadata_write_failure('7', body) is None


@pytest.mark.parametrize('wrap', [_structured, _text_only], ids=['structured', 'text-only'])
def test_a_refusal_is_a_failure_carrying_the_reply_verbatim(wrap):
    payload = dict(_DONE_PROVENANCE_REFUSAL)
    failure = metadata_write_failure('7', wrap(payload))
    payload['error'] = 'rewritten'

    assert failure is not None
    assert failure.task_id == '7'
    assert failure.error_type == 'DoneProvenanceWriteAuthorityError'
    assert failure.transport is None
    assert failure.envelope is None
    assert 'DoneProvenanceWriteAuthorityError' in failure.reason
    assert not isinstance(failure.rejection, MutableMapping)
    assert failure.rejection == _DONE_PROVENANCE_REFUSAL


@pytest.mark.parametrize('payload', [
    {'success': False, 'error_type': 'X'},
    {},
], ids=['success-false', 'empty'])
def test_a_reply_without_a_positive_write_signal_is_a_refusal(payload):
    failure = metadata_write_failure('7', _structured(payload))

    assert failure is not None
    assert failure.rejection == payload


def test_an_is_error_envelope_is_an_unreadable_failure():
    failure = metadata_write_failure('7', _body(is_error_text_result('Error: backend refused')))

    assert failure is not None
    assert failure.envelope is not None
    assert failure.envelope.shape is EnvelopeShape.IS_ERROR
    assert 'IS_ERROR' in failure.reason
    assert 'backend refused' in failure.reason
    assert failure.rejection is None
    assert failure.transport is None
    assert failure.error_type is None


def test_a_json_rpc_error_body_is_an_unreadable_failure():
    failure = metadata_write_failure('7', JSONRPC_ERROR_BODY)

    assert failure is not None
    assert failure.envelope is not None
    assert failure.envelope.shape is EnvelopeShape.JSON_RPC_ERROR
    assert 'JSON_RPC_ERROR' in failure.reason
    assert failure.rejection is None
    assert failure.transport is None
    assert failure.error_type is None


def test_an_unreachable_backend_is_a_transport_failure():
    exc = ConnectionError('fused-memory is down')

    failure = MetadataWriteFailed.unreachable('7', exc)

    assert failure.transport is exc
    assert 'ConnectionError' in failure.reason
    assert 'fused-memory is down' in failure.reason
    assert failure.rejection is None
    assert failure.envelope is None
    assert failure.error_type is None


def test_str_names_the_task_and_the_reason():
    failure = MetadataWriteFailed.refused('7', _DONE_PROVENANCE_REFUSAL)

    rendered = str(failure)

    assert '7' in rendered
    assert failure.reason in rendered


def test_a_failure_with_no_cause_is_refused():
    with pytest.raises(ValueError, match='exactly one cause'):
        MetadataWriteFailed('7')


def test_a_failure_with_two_causes_is_refused_naming_them():
    exc = ConnectionError('down')

    with pytest.raises(ValueError, match='exactly one cause') as raised:
        MetadataWriteFailed('7', rejection=_DONE_PROVENANCE_REFUSAL, transport=exc)

    assert 'down' in str(raised.value)
    assert 'DoneProvenanceWriteAuthorityError' in str(raised.value)


def test_refused_will_not_wrap_a_reply_that_reads_as_a_landed_write():
    with pytest.raises(ValueError):
        MetadataWriteFailed.refused('7', {'id': '7', 'title': 'T'})


def test_the_constructor_itself_will_not_hold_a_reply_that_reads_as_a_landed_write():
    with pytest.raises(ValueError, match='reads as a landed write'):
        MetadataWriteFailed('7', rejection={'id': '7'})


@pytest.mark.parametrize('failure', [
    MetadataWriteFailed.refused('7', {'error': 'no', 'error_type': 'LockCharterViolation'}),
    MetadataWriteFailed.unreachable('7', ConnectionError('down')),
], ids=['refused', 'unreachable'])
def test_a_failure_survives_a_pickle_round_trip(failure):
    restored = pickle.loads(pickle.dumps(failure))

    assert (restored.task_id, restored.reason, restored.error_type) == (
        failure.task_id, failure.reason, failure.error_type,
    )
    assert restored.rejection == failure.rejection


def test_a_copied_failure_keeps_its_one_cause():
    envelope = EnvelopeParseError(EnvelopeShape.IS_ERROR, key=None, payload_prefix='boom')
    failure = MetadataWriteFailed.unreadable('7', envelope)

    copied = copy.copy(failure)

    assert copied.envelope is envelope
    assert copied.reason == failure.reason


class _SchedulerShapedRecorder:
    def __init__(self) -> None:
        self.writes: list[tuple[str, str | dict, MetadataMode]] = []

    async def update_task(
        self, task_id: str, metadata: str | dict, *, metadata_mode: MetadataMode,
    ) -> None:
        self.writes.append((task_id, metadata, metadata_mode))


@pytest.mark.asyncio
async def test_the_scheduler_update_task_shape_is_a_task_metadata_writer() -> None:
    recorder = _SchedulerShapedRecorder()
    writer: TaskMetadataWriter = recorder.update_task

    await writer('7', {'strand_converted': {'shape': 'x'}}, metadata_mode='merge')

    assert recorder.writes == [('7', {'strand_converted': {'shape': 'x'}}, 'merge')]
