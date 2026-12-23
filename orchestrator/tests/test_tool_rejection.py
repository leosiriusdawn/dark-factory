"""A fused-memory tool reply that refused the call is parsed once into a ToolRejection.

Pure-function tests over whole JSON-RPC bodies and CallToolResults: which
replies are rejections, which fields they carry, how they render, and that
transience is the structured ``error_type`` alone.
"""
from __future__ import annotations

from collections.abc import MutableMapping

import pytest
from _tool_reply_fixtures import (
    DONE_GATE_PAYLOAD,
    JSONRPC_ERROR_BODY,
    MESSAGELESS_TIMEOUT_PAYLOAD,
    TIMEOUT_ERROR_TEXT,
    VALIDATION_ERROR_TEXT,
    is_error_json_result,
    is_error_text_result,
    json_text_result,
    structured_result,
)

from orchestrator.tool_rejection import TRANSIENT_ERROR_TYPES, ToolRejection, parse_rejection

TRANSIENT_PAYLOAD = {'error': 'ensure_connected timed out', 'error_type': 'TimeoutError'}


def _body(result: dict) -> dict:
    return {'jsonrpc': '2.0', 'id': 3, 'result': result}


def _parsed(response: object) -> ToolRejection:
    rejection = parse_rejection(response)
    assert rejection is not None
    return rejection


# --- Business refusals -------------------------------------------------------


def test_structured_business_refusal_carries_its_code_hint_and_payload() -> None:
    rejection = _parsed(_body(structured_result(DONE_GATE_PAYLOAD)))

    assert rejection.error_code == 'done_gate_missing_files'
    assert rejection.error_type is None
    assert rejection.hint == 'metadata.files lists missing paths'
    assert rejection.payload == DONE_GATE_PAYLOAD
    assert rejection.is_transient is False


def test_business_refusal_in_a_text_block_parses_like_structured_content() -> None:
    from_text = _parsed(_body(json_text_result(DONE_GATE_PAYLOAD)))
    from_structured = _parsed(_body(structured_result(DONE_GATE_PAYLOAD)))

    assert from_text == from_structured


def test_business_refusal_whose_hint_names_a_timeout_is_not_transient() -> None:
    rejection = _parsed(_body(json_text_result({
        'error': 'done_provenance_invalid',
        'hint': "git rev-parse raised TimeoutError('timed out')",
    })))

    assert rejection.error_code == 'done_provenance_invalid'
    assert rejection.is_transient is False


def test_success_false_without_error_is_a_codeless_rejection() -> None:
    payload = {'success': False, 'message': 'ConnectionError while writing'}

    rejection = _parsed(_body(json_text_result(payload)))

    assert rejection.error_code is None
    assert rejection.error_type is None
    assert rejection.payload == payload
    assert rejection.is_transient is False


# --- Transience is the structured error_type ---------------------------------


def test_structured_timeout_is_transient() -> None:
    rejection = _parsed(_body(json_text_result(TRANSIENT_PAYLOAD)))

    assert rejection.error_code == 'ensure_connected timed out'
    assert rejection.error_type == 'TimeoutError'
    assert rejection.is_transient is True


def test_structured_timeout_carrying_a_hint_is_still_transient() -> None:
    payload = {**TRANSIENT_PAYLOAD, 'hint': 'taskmaster child restarting'}

    rejection = _parsed(_body(json_text_result(payload)))

    assert rejection.hint == 'taskmaster child restarting'
    assert rejection.is_transient is True


@pytest.mark.parametrize('error_type', sorted(TRANSIENT_ERROR_TYPES))
def test_every_transient_error_type_is_transient(error_type: str) -> None:
    rejection = _parsed(_body(json_text_result({'error': 'boom', 'error_type': error_type})))

    assert rejection.is_transient is True


@pytest.mark.parametrize(
    'error_type', ['ValidationError', 'TaskNotFoundError', 'ToolError', 'LockCharterViolation'],
)
def test_a_non_transient_error_type_is_not_transient(error_type: str) -> None:
    rejection = _parsed(_body(json_text_result({'error': 'boom', 'error_type': error_type})))

    assert rejection.is_transient is False


def test_a_timeout_without_a_message_is_a_transient_codeless_rejection() -> None:
    rejection = _parsed(_body(json_text_result(MESSAGELESS_TIMEOUT_PAYLOAD)))

    assert rejection.error_code is None
    assert rejection.error_type == 'TimeoutError'
    assert rejection.is_transient is True


def test_any_exception_without_a_message_is_still_a_rejection() -> None:
    rejection = _parsed(_body(json_text_result({'error': '', 'error_type': 'ValueError'})))

    assert rejection.error_type == 'ValueError'
    assert rejection.is_transient is False


# --- isError replies ---------------------------------------------------------


@pytest.mark.parametrize(
    'text', [VALIDATION_ERROR_TEXT, TIMEOUT_ERROR_TEXT], ids=['validation-prose', 'timeout-prose'],
)
def test_plain_text_is_error_is_a_non_transient_rejection_carrying_its_prose(text: str) -> None:
    rejection = _parsed(_body(is_error_text_result(text)))

    assert rejection.error_code == 'IS_ERROR'
    assert rejection.error_type is None
    assert rejection.hint == text
    assert rejection.is_transient is False


@pytest.mark.parametrize(
    'result',
    [
        {'isError': True, 'content': []},
        is_error_json_result({'message': 'nope'}),
    ],
    ids=['no-text-block', 'json-without-error-key'],
)
def test_is_error_without_a_structured_error_is_a_rejection(result: dict) -> None:
    assert _parsed(_body(result)).error_code == 'IS_ERROR'


def test_structured_error_code_survives_an_is_error_reply() -> None:
    payload = {'error': 'done_gate_missing_files', 'missing_files': ['a.py']}

    rejection = _parsed(_body(is_error_json_result(payload)))

    assert rejection.error_code == 'done_gate_missing_files'
    assert rejection.payload == payload


# --- JSON-RPC error bodies ---------------------------------------------------


def test_json_rpc_error_body_is_a_rejection_naming_code_and_message() -> None:
    rejection = _parsed(JSONRPC_ERROR_BODY)

    assert rejection.error_code == 'JSON_RPC_ERROR'
    assert rejection.hint == '-32602: Invalid params: unknown tool set_task_status'
    assert rejection.is_transient is False


# --- Landed writes -----------------------------------------------------------


@pytest.mark.parametrize(
    'response',
    [
        {},
        None,
        {'result': json_text_result({'id': '42', 'status': 'pending'})},
        {'result': {'isError': False, **json_text_result({'id': '42', 'status': 'pending'})}},
        _body(structured_result({'success': True, 'no_op': True})),
        _body(json_text_result({
            'id': '42',
            'message': 'updated',
            'updated': True,
            'updated_task': {'id': '42'},
        })),
    ],
    ids=['empty-dict', 'none', 'clean-body', 'is-error-false', 'no-op', 'update-task-success'],
)
def test_landed_write_is_not_a_rejection(response: dict | None) -> None:
    assert parse_rejection(response) is None


# --- describe() ----------------------------------------------------------------


@pytest.mark.parametrize(
    ('response', 'rendered'),
    [
        (
            _body(json_text_result(DONE_GATE_PAYLOAD)),
            'done_gate_missing_files — metadata.files lists missing paths',
        ),
        (_body(json_text_result(TRANSIENT_PAYLOAD)), 'ensure_connected timed out — TimeoutError'),
        (_body(json_text_result({'error': 'terminal_exit_rejected'})), 'terminal_exit_rejected'),
        (_body(json_text_result(MESSAGELESS_TIMEOUT_PAYLOAD)), 'TimeoutError'),
        (
            _body(json_text_result({**MESSAGELESS_TIMEOUT_PAYLOAD, 'hint': 'child restarting'})),
            'TimeoutError — child restarting',
        ),
        (_body(is_error_text_result(VALIDATION_ERROR_TEXT)), f'IS_ERROR — {VALIDATION_ERROR_TEXT}'),
        (
            JSONRPC_ERROR_BODY,
            'JSON_RPC_ERROR — -32602: Invalid params: unknown tool set_task_status',
        ),
    ],
    ids=[
        'code-and-hint',
        'code-and-error-type',
        'code-only',
        'error-type-only',
        'error-type-and-hint',
        'is-error',
        'json-rpc-error',
    ],
)
def test_describe_renders_code_then_hint_or_error_type(response: dict, rendered: str) -> None:
    assert _parsed(response).describe() == rendered


def test_describe_renders_a_codeless_rejection_as_its_payload() -> None:
    payload = {'success': False, 'message': 'nope'}

    assert _parsed(_body(json_text_result(payload))).describe() == f'success=False payload={payload!r}'


# --- Decoupled from its reply ---------------------------------------------------


def test_a_rejection_does_not_change_when_its_reply_does() -> None:
    payload = dict(DONE_GATE_PAYLOAD)
    rejection = _parsed(_body(structured_result(payload)))

    payload['error'] = 'other'

    assert rejection.payload['error'] == 'done_gate_missing_files'
    assert not isinstance(rejection.payload, MutableMapping)
