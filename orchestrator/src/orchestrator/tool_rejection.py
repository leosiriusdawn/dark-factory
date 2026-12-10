"""A fused-memory tool reply that refused the call, parsed once into a ToolRejection.

A refusal is a payload whose ``error`` is truthy or whose ``success`` is
False, an ``isError`` reply (its prose kept as the hint), or a JSON-RPC error
body; anything else is a landed write. Whether a refusal is worth retrying is
decided by the server exception class fused-memory reports in ``error_type``,
never by searching prose.
"""
from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from shared.mcp_envelope import EnvelopeShape, tool_error_text, tool_text_blocks

__all__ = ['TRANSIENT_ERROR_TYPES', 'ToolRejection', 'parse_rejection']

# ``type(e).__name__`` of the server exceptions that mean a backend blip
# (taskmaster child reconnecting, fused-memory restarting, network), not a refusal.
TRANSIENT_ERROR_TYPES: frozenset[str] = frozenset({
    'TimeoutError',
    'ConnectionError',
    'ConnectError',
    'ReadTimeout',
    'WriteTimeout',
})


@dataclass(frozen=True)
class ToolRejection:
    """One refused tool call.

    ``error_code`` is the payload's ``error``: a refusal code such as
    ``terminal_exit_rejected``, the escaped exception's message when
    ``error_type`` is set, or an EnvelopeShape value for an ``isError`` /
    JSON-RPC error reply; None for a bare ``success: False``. ``payload`` is
    the decoded payload verbatim, for the typed fields a refusal carries.
    """

    error_code: str | None
    error_type: str | None
    hint: str | None
    payload: Mapping[str, Any]

    @property
    def is_transient(self) -> bool:
        return self.error_type in TRANSIENT_ERROR_TYPES

    def describe(self) -> str:
        if self.error_code is None:
            return f'success=False payload={dict(self.payload)!r}'
        detail = self.hint or self.error_type
        return f'{self.error_code}{" — " + detail if detail else ""}'


def parse_rejection(response: Any) -> ToolRejection | None:
    """The refusal a fused-memory tool reply carries, or None when the call landed.

    *response* is the whole JSON-RPC body or its CallToolResult, never a bare
    tool payload.
    """
    payload = _rejection_payload(response)
    if payload is None:
        return None
    return ToolRejection(
        error_code=_text_field(payload, 'error'),
        error_type=_text_field(payload, 'error_type'),
        hint=_text_field(payload, 'hint'),
        payload=MappingProxyType(dict(payload)),
    )


def _text_field(payload: Mapping[str, Any], name: str) -> str | None:
    value = payload.get(name)
    return str(value) if value else None


def _rejection_payload(response: Any) -> Mapping[str, Any] | None:
    if not isinstance(response, dict):
        return None
    if isinstance(response.get('error'), Mapping):
        return _json_rpc_error_payload(response['error'])
    result = response.get('result', response)
    if not isinstance(result, dict):
        return None
    payload = _decoded_payload(result)
    if isinstance(payload, dict) and (payload.get('error') or payload.get('success') is False):
        return payload
    error_text = tool_error_text(result)
    if error_text is not None:
        return {'error': EnvelopeShape.IS_ERROR.value, 'hint': error_text}
    return None


def _json_rpc_error_payload(error: Mapping[str, Any]) -> Mapping[str, Any]:
    return {
        'error': EnvelopeShape.JSON_RPC_ERROR.value,
        'hint': f"{error.get('code')}: {error.get('message')}",
    }


def _decoded_payload(result: dict) -> Any:
    """The tool's payload: a dict ``structuredContent``, else the JSON of the first text block."""
    structured = result.get('structuredContent')
    if isinstance(structured, dict):
        return structured
    texts = tool_text_blocks(result)
    if not texts:
        return None
    try:
        return json.loads(texts[0])
    except (ValueError, TypeError):
        return None
