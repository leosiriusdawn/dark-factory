"""A task's declared files: one key, one reader, in every package.

``metadata.files`` (:data:`DECLARED_FILES_KEY`) is the one key a task declares
the files it changes under, and :func:`declared_files` is its one reader. It
reads the value by :func:`declared_paths`, the one rule for what a path list
is, which a reader of another field that carries a path list (the curator's
own ``files`` field,
``fused_memory/middleware/curator_types.py::CURATOR_FILES_FIELD``) applies too:

- a ``str`` is one path, never shredded into characters;
- a list or tuple keeps its non-blank ``str`` entries, in order, with no
  dedupe and no ``str()`` coercion of other entries;
- any other value (a dict, a set, an int, ``None``) declares nothing, as does
  a non-mapping metadata.

The pre-δ ``metadata.files_to_modify`` (:data:`RETIRED_FILES_KEY`) is never
read. A caller sending it in its incoming metadata is refused by
:func:`refuse_retired_files_key` with a :class:`FilesToModifyRetiredError`,
whose ``repaired_call`` is the same write without the key; how it treats the
key's paths depends on how the write lands (the class names each rule). The
refusal judges incoming keys only: a write that does not resend the key is
never refused, even to a stored row that still carries it, which is simply
unread (PRD review-all-s10 C4, D4).

This module is a leaf: stdlib plus :mod:`shared.mcp_envelope`.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping, Sequence
from typing import Any, ClassVar, Final

from shared.mcp_envelope import McpErrorType, error_envelope

__all__ = [
    'DECLARED_FILES_KEY',
    'RETIRED_FILES_KEY',
    'FilesToModifyRetiredError',
    'declared_files',
    'declared_paths',
    'refuse_retired_files_key',
]

DECLARED_FILES_KEY: Final = 'files'
"""The one metadata key a task declares its files under."""

RETIRED_FILES_KEY: Final = 'files_to_modify'
"""The retired metadata key: refused on the way in, never read."""


def declared_paths(value: object) -> tuple[str, ...]:
    """The paths one path-list *value* names: a str is one path, a list or tuple its non-blank str entries.

    Any other value names none. Pure, like :func:`declared_files`.
    """
    if isinstance(value, str):
        return (value,) if value.strip() else ()
    if isinstance(value, (list, tuple)):
        return tuple(entry for entry in value if isinstance(entry, str) and entry.strip())
    return ()


def declared_files(metadata: Mapping[str, Any] | None) -> tuple[str, ...]:
    """The files *metadata* declares under :data:`DECLARED_FILES_KEY`; ``()`` for a non-mapping.

    Pure: it never logs, never raises and never mutates *metadata*.
    """
    if not isinstance(metadata, Mapping):
        return ()
    return declared_paths(metadata.get(DECLARED_FILES_KEY))


_RETIRED_NOTICE: Final = (
    f'metadata.{RETIRED_FILES_KEY} is retired: declare the files a task changes in '
    f'metadata.{DECLARED_FILES_KEY} only.'
)
_MOVE_HINT: Final = (
    f'{_RETIRED_NOTICE} Resend your call with repaired_call, whose metadata moves the paths '
    f'into metadata.{DECLARED_FILES_KEY}.'
)
_MERGE_HINT: Final = (
    f'{_RETIRED_NOTICE} Resend your call with repaired_call, whose metadata moves the paths '
    f"into metadata.{DECLARED_FILES_KEY} after the task's stored files: a merge write replaces "
    f'the stored metadata.{DECLARED_FILES_KEY} list with the one it sends, so the repair '
    'carries the stored list forward.'
)
_DROP_HINT: Final = (
    f'{_RETIRED_NOTICE} Nothing reads metadata.{RETIRED_FILES_KEY}, so a replace write that '
    "echoes a stored row's copy loses nothing without it. Resend your call with repaired_call, "
    'whose metadata drops the key and changes nothing else. To declare those paths, list them '
    f'in metadata.{DECLARED_FILES_KEY}.'
)


class FilesToModifyRetiredError(ValueError):
    """A write whose incoming metadata carries the retired ``files_to_modify`` key.

    The repaired metadata is computed once, at construction, from a copy of
    the incoming mapping, which is never mutated. The retired key is dropped
    and every other key is kept. What happens to the key's paths depends on
    *metadata_mode*, ``update_task``'s write axis (``None`` for
    ``submit_task``):

    - ``None``, ``'additive'``, or ``'merge'`` with ``files`` in the incoming
      metadata: ``files`` becomes the incoming declared files followed by
      each retired path not already among them. An additive write unions
      that with the stored list; a merge write that sends ``files`` already
      replaces the stored list by the caller's own choice.
    - ``'merge'`` without ``files``: the same, but after *stored_files*, the
      task's stored declared files, because a merge write replaces the stored
      list with whatever ``files`` it sends.
    - ``'replace'``: nothing else changes. A replace write is the
      read-modify-write shape, which echoes a stored legacy key that nothing
      reads; moving its paths into ``files`` would re-key the task's
      ``candidate_key`` and widen its lock charter.

    The repaired call carries *metadata_mode* when it is given. Call
    :meth:`to_error_dict` for the wire shape.
    """

    error_type: ClassVar[McpErrorType] = McpErrorType.FILES_TO_MODIFY_RETIRED
    code: ClassVar[str] = 'files_to_modify_retired'
    field: ClassVar[str] = RETIRED_FILES_KEY

    def __init__(
        self,
        incoming: Mapping[str, Any],
        *,
        metadata_mode: str | None = None,
        stored_files: Sequence[str] = (),
    ) -> None:
        repaired = {
            key: copy.deepcopy(value) for key, value in incoming.items() if key != RETIRED_FILES_KEY
        }
        if metadata_mode == 'replace':
            hint = _DROP_HINT
        else:
            keeps_stored = metadata_mode == 'merge' and DECLARED_FILES_KEY not in incoming
            merged = list(stored_files if keeps_stored else declared_files(incoming))
            merged += [path for path in declared_paths(incoming.get(RETIRED_FILES_KEY)) if path not in merged]
            repaired[DECLARED_FILES_KEY] = merged
            hint = _MERGE_HINT if keeps_stored else _MOVE_HINT
        self.hint: str = hint
        self._repaired_call: dict[str, Any] = {'metadata': repaired}
        if metadata_mode is not None:
            self._repaired_call['metadata_mode'] = metadata_mode
        super().__init__(f'{self.code}: {self.hint}')

    def to_error_dict(self) -> dict[str, Any]:
        """The refusal's wire dict, with ``repaired_call`` carrying the repaired ``metadata``."""
        return {
            **error_envelope(self),
            'success': False,
            'error': self.code,
            'field': self.field,
            'hint': self.hint,
            'repaired_call': copy.deepcopy(self._repaired_call),
        }


def refuse_retired_files_key(
    incoming: Mapping[str, Any] | None,
    *,
    metadata_mode: str | None = None,
    stored_files: Sequence[str] = (),
) -> None:
    """Raise :class:`FilesToModifyRetiredError` when *incoming* is a mapping carrying :data:`RETIRED_FILES_KEY`.

    Key presence is the refusal, whatever its value. Pass a caller's incoming
    metadata only, never a stored blob. *metadata_mode* and *stored_files*
    shape only the repair, never the judgement (see the error class).
    """
    if isinstance(incoming, Mapping) and RETIRED_FILES_KEY in incoming:
        raise FilesToModifyRetiredError(
            incoming, metadata_mode=metadata_mode, stored_files=stored_files,
        )
