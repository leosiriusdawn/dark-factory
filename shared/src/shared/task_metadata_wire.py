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
  The :data:`REPLACE_ONLY_FIELDS` (``title``, ``description``, ``priority``)
  are only ever replaced, so ``'append'`` alongside one of them is refused
  (:func:`replace_only_offenders`) and offered no repair.

:func:`write_modes` is the one check of both axes; the task backend calls it
for every in-process write, and the MCP tool calls it through
:func:`resolve_wire_write_modes`, whose refusal carries a ``repaired_call``.
The retired ``append`` flag is refused there as ``append_retired``.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping
from typing import Any, ClassVar, Literal, TypeGuard, get_args

from shared.mcp_envelope import McpErrorType, error_envelope

__all__ = [
    'METADATA_MODES',
    'MUTATING_UPDATE_FIELDS',
    'REPLACE_ONLY_FIELDS',
    'TEXT_MODES',
    'MetadataMode',
    'TextMode',
    'WriteModeCode',
    'WriteModeError',
    'coerce_task_metadata',
    'replace_only_offenders',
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

REPLACE_ONLY_FIELDS: tuple[str, ...] = ('title', 'description', 'priority')
"""Text columns ``text_mode`` never governs: a write always replaces them."""

MUTATING_UPDATE_FIELDS: tuple[str, ...] = (
    'prompt', 'metadata', 'title', 'description', 'details', 'priority',
    'dependencies',
)
"""The ``update_task`` arguments that make a call a write; a call sending none is refused.

``status`` is absent because it is refused unconditionally; the task id,
``project_root``, ``tag`` and the two write axes only steer how a write is applied.
"""


def replace_only_offenders(text_mode: str, sent: Collection[str]) -> tuple[str, ...]:
    """The :data:`REPLACE_ONLY_FIELDS` in *sent*, in that order, when *text_mode* is ``'append'``; else ``()``."""
    if text_mode != 'append':
        return ()
    return tuple(name for name in REPLACE_ONLY_FIELDS if name in sent)

WriteModeCode = Literal[
    'metadata_mode_required',
    'invalid_metadata_mode',
    'metadata_mode_without_metadata',
    'invalid_text_mode',
    'text_mode_without_text',
    'text_append_to_replace_only',
    'append_retired',
]

_FIELD: dict[WriteModeCode, str] = {
    'metadata_mode_required': 'metadata_mode',
    'invalid_metadata_mode': 'metadata_mode',
    'metadata_mode_without_metadata': 'metadata_mode',
    'invalid_text_mode': 'text_mode',
    'text_mode_without_text': 'text_mode',
    'text_append_to_replace_only': 'text_mode',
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
    'text_append_to_replace_only': (
        "text_mode='append' applies only to details or prompt; title, description and priority "
        'are replace-only. To extend one, read it with get_task, concatenate locally and resend '
        'the COMPLETE value with text_mode omitted; send a details append in its own call.'
    ),
    'append_retired': (
        'The append parameter is retired. State each axis instead: metadata_mode '
        f'({_MODE_LIST}) for metadata, and text_mode (\'append\') for details or prompt. '
        'Resend the repaired_call when one is offered. None is offered for an append aimed at '
        'title, description or priority: those are replace-only, so read the column with '
        'get_task, concatenate locally and resend the complete value. None is offered either '
        "for metadata sent with metadata_mode='merge' and append set to true: that pair "
        "contradicts itself, so choose: metadata_mode='additive' unions nested lists and dicts, "
        "while metadata_mode='merge' with append dropped replaces each top-level key you send."
    ),
}


def _is_metadata_mode(value: object) -> TypeGuard[MetadataMode]:
    return value in METADATA_MODES


def _is_text_mode(value: object) -> TypeGuard[TextMode]:
    return value in TEXT_MODES


class WriteModeError(ValueError):
    """An ``update_task`` call whose write axes cannot be resolved.

    ``code`` names the refusal, ``field`` the parameter at fault, ``value``
    what was sent for it and ``allowed`` its legal values. ``columns`` names
    the replace-only columns a ``text_append_to_replace_only`` refusal is
    about, and is ``()`` for every other code. Call :meth:`to_error_dict` for
    the wire shape.
    """

    error_type: ClassVar[McpErrorType] = McpErrorType.WRITE_MODE

    def __init__(
        self, code: WriteModeCode, *, value: object, columns: tuple[str, ...] = (),
    ) -> None:
        self.code: WriteModeCode = code
        self.field = _FIELD[code]
        self.value = value
        self.columns = columns
        self.allowed: tuple[str, ...] = {
            'metadata_mode': METADATA_MODES, 'text_mode': TEXT_MODES,
        }.get(self.field, ())
        self.hint = _HINT[code]
        named = f" (sent with text_mode='append': {', '.join(columns)})" if columns else ''
        super().__init__(f'{code}{named}: {self.hint}')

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
        if self.columns:
            payload['columns'] = list(self.columns)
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
            sends_metadata = repaired.get('metadata') is not None
            if appended and sends_metadata and repaired.get('metadata_mode') == 'merge':
                # Pre-α refused this pair as a contradiction (task 3581): honouring
                # 'merge' replaced an authored memory_hints blob with the stub.
                return None
            if not sends_metadata:
                # Pre-α a mode with no metadata was inert, so the call was a plain
                # details append; dropping it keeps that meaning.
                repaired.pop('metadata_mode', None)
            if sends_metadata and repaired.get('metadata_mode') is None:
                repaired['metadata_mode'] = 'additive' if appended else 'merge'
            sends_any_text = _sends_text(repaired) or bool(_replace_only_sent(repaired))
            if appended and sends_any_text and repaired.get('text_mode') is None:
                repaired['text_mode'] = 'append'
        else:
            return None
        if _wire_refusal(repaired) is not None or not _resendable(repaired):
            return None
        return repaired


def _resendable(call: Mapping[str, object]) -> bool:
    """Whether *call* clears the floors after the write axes, so a repair offering it is not a wasted round trip.

    It must send a mutating field (:data:`MUTATING_UPDATE_FIELDS`), no
    ``status`` (always refused), and any ``metadata`` must be a JSON object.
    """
    if call.get('status') is not None:
        return False
    if all(call.get(name) is None for name in MUTATING_UPDATE_FIELDS):
        return False
    metadata = call.get('metadata')
    return metadata is None or _is_json_object(metadata)


def _is_json_object(raw: object) -> bool:
    if isinstance(raw, dict):
        return True
    if not isinstance(raw, str):
        return False
    try:
        return isinstance(json.loads(raw), dict)
    except ValueError:
        return False


def _sends_text(call: Mapping[str, object]) -> bool:
    return call.get('details') is not None or call.get('prompt') is not None


def _replace_only_sent(call: Mapping[str, object]) -> tuple[str, ...]:
    return tuple(name for name in REPLACE_ONLY_FIELDS if call.get(name) is not None)


def write_modes(
    *,
    metadata_present: bool,
    metadata_mode: str | None,
    text_present: bool,
    text_mode: str = 'replace',
    replace_only_sent: Collection[str] = (),
) -> tuple[MetadataMode | None, TextMode]:
    """Resolve an ``update_task`` call's two write axes, or raise :class:`WriteModeError`.

    The resolved metadata mode is ``None`` exactly when no metadata is sent.
    A value outside its axis is refused first, whatever else the call sends;
    then ``text_mode='append'`` with any of *replace_only_sent* (the
    replace-only columns the call sends).
    """
    if metadata_mode is not None and not _is_metadata_mode(metadata_mode):
        raise WriteModeError('invalid_metadata_mode', value=metadata_mode)
    if not _is_text_mode(text_mode):
        raise WriteModeError('invalid_text_mode', value=text_mode)
    offenders = replace_only_offenders(text_mode, replace_only_sent)
    if offenders:
        raise WriteModeError('text_append_to_replace_only', value=text_mode, columns=offenders)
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
    their wire names). Returns the refusal dict when the call sends the
    retired ``append`` or :func:`write_modes` refuses its axes; otherwise the
    resolved ``(metadata_mode, text_mode)`` pair. A refusal carries a
    ``repaired_call`` only when resending it is safe and can land: never for
    an append aimed at a replace-only column, nor for a call the next floors
    refuse (one sending ``status``, no mutating field, or non-object metadata).
    """
    if call.get('append') is not None:
        return WriteModeError('append_retired', value=call['append']).to_error_dict(call)
    refused = _wire_refusal(call)
    if refused is not None:
        return refused.to_error_dict(call)
    return _wire_modes(call)


def _wire_modes(call: Mapping[str, object]) -> tuple[MetadataMode | None, TextMode]:
    metadata_mode = call.get('metadata_mode')
    text_mode = call.get('text_mode', 'replace')
    return write_modes(
        metadata_present=call.get('metadata') is not None,
        metadata_mode=None if metadata_mode is None else str(metadata_mode),
        text_present=_sends_text(call),
        text_mode='replace' if text_mode is None else str(text_mode),
        replace_only_sent=_replace_only_sent(call),
    )


def _wire_refusal(call: Mapping[str, object]) -> WriteModeError | None:
    """The :class:`WriteModeError` :func:`write_modes` raises for *call*'s axes, if any."""
    try:
        _wire_modes(call)
    except WriteModeError as refused:
        return refused
    return None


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
