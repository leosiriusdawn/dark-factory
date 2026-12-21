"""A task's ``metadata`` wire value and the two ``update_task`` write axes, in every package.

THE VALUE. On the wire a task's ``metadata`` is a dict, a JSON-object string,
or absent. :func:`coerce_task_metadata` resolves it to a tri-state:

- ``{}``: absent. It declares nothing.
- a dict: readable.
- ``None``: present but unreadable. Whatever it carried cannot be seen.

Callers choose their own collapse of ``None`` and their own loudness; that
function never logs and never raises. It is wire-shape resolution only.
Schema validation with diagnoses (and its pydantic dependency) is
:func:`shared.task_metadata.parse_metadata`.

THE WRITE AXES. An ``update_task`` write states two independent modes:

- ``metadata_mode`` (:data:`MetadataMode`): how ``metadata`` lands on the
  stored blob. It is required when ``metadata`` is sent and refused when it
  is not.
- ``text_mode`` (:data:`TextMode`): whether ``details``/``prompt`` replace or
  append to the stored column. ``'append'`` is refused when neither is sent.

:func:`write_modes` is the one check of both axes; the task backend calls it
for every in-process write, and the MCP tool calls it through
:func:`resolve_wire_write_modes`, whose refusal carries a ``repaired_call``.
The retired ``append`` flag is refused there as ``append_retired``.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any, ClassVar, Literal, TypeGuard, get_args

from shared.mcp_envelope import McpErrorType, error_envelope

__all__ = [
    'METADATA_MODES',
    'TEXT_MODES',
    'MetadataMode',
    'TextMode',
    'WriteModeCode',
    'WriteModeError',
    'coerce_task_metadata',
    'resolve_wire_write_modes',
    'write_modes',
]

MetadataMode = Literal['merge', 'additive', 'replace']
"""``merge``: shallow last-write-wins per top-level key. ``additive``: recursive
union of nested lists and dicts. ``replace``: the incoming blob becomes the blob."""

TextMode = Literal['replace', 'append']
"""``replace`` overwrites ``details``/``prompt``; ``append`` adds to the stored column."""

METADATA_MODES: tuple[MetadataMode, ...] = get_args(MetadataMode)
TEXT_MODES: tuple[TextMode, ...] = get_args(TextMode)

WriteModeCode = Literal[
    'metadata_mode_required',
    'invalid_metadata_mode',
    'metadata_mode_without_metadata',
    'invalid_text_mode',
    'text_mode_without_text',
    'append_retired',
]

_FIELD: dict[WriteModeCode, str] = {
    'metadata_mode_required': 'metadata_mode',
    'invalid_metadata_mode': 'metadata_mode',
    'metadata_mode_without_metadata': 'metadata_mode',
    'invalid_text_mode': 'text_mode',
    'text_mode_without_text': 'text_mode',
    'append_retired': 'append',
}

_MODE_LIST = ', '.join(repr(mode) for mode in METADATA_MODES)
_TEXT_LIST = ', '.join(repr(mode) for mode in TEXT_MODES)

_HINT: dict[WriteModeCode, str] = {
    'metadata_mode_required': (
        f'metadata_mode is required when metadata is sent: pass one of {_MODE_LIST}. '
        "'merge' replaces each top-level key you send; 'additive' unions nested lists and dicts; "
        "'replace' makes the payload the whole blob."
    ),
    'invalid_metadata_mode': f'metadata_mode must be one of {_MODE_LIST}.',
    'metadata_mode_without_metadata': (
        'metadata_mode applies only to a metadata write: drop it, or send metadata with it.'
    ),
    'invalid_text_mode': f'text_mode must be one of {_TEXT_LIST}.',
    'text_mode_without_text': (
        "text_mode='append' applies only to details or prompt: drop it, or send the text it appends."
    ),
    'append_retired': (
        'The append parameter is retired. State each axis instead: metadata_mode '
        f'({_MODE_LIST}) for metadata, and text_mode (\'append\') for details or prompt. '
        'Resend the repaired_call.'
    ),
}


def _is_metadata_mode(value: object) -> TypeGuard[MetadataMode]:
    return value in METADATA_MODES


def _is_text_mode(value: object) -> TypeGuard[TextMode]:
    return value in TEXT_MODES


class WriteModeError(ValueError):
    """An ``update_task`` call whose write axes cannot be resolved.

    ``code`` names the refusal, ``field`` the parameter at fault, ``value``
    what was sent for it and ``allowed`` its legal values. Call
    :meth:`to_error_dict` for the wire shape.
    """

    error_type: ClassVar[McpErrorType] = McpErrorType.WRITE_MODE

    def __init__(self, code: WriteModeCode, *, value: object) -> None:
        self.code: WriteModeCode = code
        self.field = _FIELD[code]
        self.value = value
        self.allowed: tuple[str, ...] = {
            'metadata_mode': METADATA_MODES, 'text_mode': TEXT_MODES,
        }.get(self.field, ())
        self.hint = _HINT[code]
        super().__init__(f'{code}: {self.hint}')

    def to_error_dict(self, call: Mapping[str, object] | None = None) -> dict[str, Any]:
        """The refusal's wire dict; with *call* (the complete wire argument map) it adds ``repaired_call``."""
        payload: dict[str, Any] = {
            **error_envelope(self),
            'success': False,
            'error': self.code,
            'field': self.field,
            'value': self.value,
            'allowed': list(self.allowed),
            'hint': self.hint,
        }
        if call is not None:
            repaired = self._repaired_call(call)
            if repaired is not None:
                payload['repaired_call'] = repaired
        return payload

    def _repaired_call(self, call: Mapping[str, object]) -> dict[str, object] | None:
        repaired = dict(call)
        if self.code == 'metadata_mode_required':
            repaired['metadata_mode'] = 'merge'
        elif self.code == 'metadata_mode_without_metadata':
            repaired.pop('metadata_mode', None)
        elif self.code == 'text_mode_without_text':
            repaired.pop('text_mode', None)
        elif self.code == 'append_retired':
            appended = repaired.pop('append', None) is True
            if repaired.get('metadata') is not None and repaired.get('metadata_mode') is None:
                repaired['metadata_mode'] = 'additive' if appended else 'merge'
            if appended and _sends_text(repaired) and repaired.get('text_mode') is None:
                repaired['text_mode'] = 'append'
        else:
            return None
        return repaired


def _sends_text(call: Mapping[str, object]) -> bool:
    return call.get('details') is not None or call.get('prompt') is not None


def write_modes(
    *,
    metadata_present: bool,
    metadata_mode: str | None,
    text_present: bool,
    text_mode: str = 'replace',
) -> tuple[MetadataMode | None, TextMode]:
    """Resolve an ``update_task`` call's two write axes, or raise :class:`WriteModeError`.

    The resolved metadata mode is ``None`` exactly when no metadata is sent.
    A value outside its axis is refused first, whatever else the call sends.
    """
    if metadata_mode is not None and not _is_metadata_mode(metadata_mode):
        raise WriteModeError('invalid_metadata_mode', value=metadata_mode)
    if not _is_text_mode(text_mode):
        raise WriteModeError('invalid_text_mode', value=text_mode)
    if metadata_present and metadata_mode is None:
        raise WriteModeError('metadata_mode_required', value=None)
    if not metadata_present and metadata_mode is not None:
        raise WriteModeError('metadata_mode_without_metadata', value=metadata_mode)
    if text_mode == 'append' and not text_present:
        raise WriteModeError('text_mode_without_text', value=text_mode)
    return metadata_mode, text_mode


def resolve_wire_write_modes(
    call: Mapping[str, object],
) -> tuple[MetadataMode | None, TextMode] | dict[str, Any]:
    """Check an MCP ``update_task`` call's write axes at the wire.

    *call* is the complete wire argument map (the non-None arguments, under
    their wire names). Returns the refusal dict, with ``repaired_call``, when
    the call sends the retired ``append`` or :func:`write_modes` refuses its
    axes; otherwise the resolved ``(metadata_mode, text_mode)`` pair.
    """
    if call.get('append') is not None:
        return WriteModeError('append_retired', value=call['append']).to_error_dict(call)
    metadata_mode = call.get('metadata_mode')
    text_mode = call.get('text_mode', 'replace')
    try:
        return write_modes(
            metadata_present=call.get('metadata') is not None,
            metadata_mode=None if metadata_mode is None else str(metadata_mode),
            text_present=_sends_text(call),
            text_mode='replace' if text_mode is None else str(text_mode),
        )
    except WriteModeError as refused:
        return refused.to_error_dict(call)


def coerce_task_metadata(raw: object) -> dict[str, Any] | None:
    """Resolve a raw ``metadata`` value to ``{}`` / a dict / ``None``.

    - ``None`` or exactly ``''``: a fresh ``{}`` (absent).
    - a dict: that same object, not a copy.
    - a str that decodes to a JSON object: the decoded dict.
    - anything else, including a whitespace-only str: ``None`` (unreadable).
    """
    if raw is None or (isinstance(raw, str) and not raw):
        return {}
    if isinstance(raw, dict):
        return raw
    if not isinstance(raw, str):
        return None
    try:
        parsed = json.loads(raw)
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None
