"""fused-memory tool replies as they arrive on the wire, for the rejection-parsing tests.

The builders return CallToolResult dicts; a test wraps one in a JSON-RPC body
itself. The constants are measured or contract-shaped replies.
"""
from __future__ import annotations

import json

# Measured FastMCP reply to a set_task_status call whose status failed validation.
VALIDATION_ERROR_TEXT = (
    'Error executing tool set_task_status: 1 validation error for '
    'set_task_statusArguments\nstatus\n  Input should be a valid string '
    '[type=string_type, input_value=None, input_type=NoneType]'
)

TIMEOUT_ERROR_TEXT = (
    "Error executing tool set_task_status: TimeoutError('ensure_connected timed out')"
)

# fused-memory's reply to an escaped exception
# (fused-memory/src/fused_memory/server/tool_errors.py::mcp_tool_errors) when that
# exception is the message-less TimeoutError an asyncio.wait_for expiry raises.
MESSAGELESS_TIMEOUT_PAYLOAD = {'error': str(TimeoutError()), 'error_type': TimeoutError.__name__}

DONE_GATE_PAYLOAD = {
    'error': 'done_gate_missing_files',
    'missing_files': ['a.py'],
    'hint': 'metadata.files lists missing paths',
}

# A whole JSON-RPC body with an error member and no result.
JSONRPC_ERROR_BODY = {
    'jsonrpc': '2.0',
    'id': 9,
    'error': {'code': -32602, 'message': 'Invalid params: unknown tool set_task_status'},
}


def text_block(text: str) -> dict:
    return {'type': 'text', 'text': text}


def json_text_result(payload: dict) -> dict:
    """A CallToolResult carrying *payload* as its one JSON text block, without isError."""
    return {'content': [text_block(json.dumps(payload))]}


def structured_result(payload: dict) -> dict:
    """A CallToolResult carrying *payload* as structuredContent and as a JSON text block."""
    return {'structuredContent': payload, 'content': [text_block(json.dumps(payload))]}


def is_error_text_result(text: str) -> dict:
    return {'isError': True, 'content': [text_block(text)]}


def is_error_json_result(payload: dict) -> dict:
    return is_error_text_result(json.dumps(payload))
