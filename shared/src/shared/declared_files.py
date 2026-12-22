"""A task's declared files: one key, one reader, in every package.

``metadata.files`` (:data:`DECLARED_FILES_KEY`) is the one key a task declares
the files it changes under, and :func:`declared_files` is its one reader. It
reads the value by :func:`declared_paths`, the one rule for what a path list
is, which a reader of another field that carries a path list (the curator's
own ``files_to_modify`` field) applies too:

- a ``str`` is one path, never shredded into characters;
- a list or tuple keeps its non-blank ``str`` entries, in order, with no
  dedupe and no ``str()`` coercion of other entries;
- any other value (a dict, a set, an int, ``None``) declares nothing, as does
  a non-mapping metadata.

The pre-δ ``metadata.files_to_modify`` (:data:`RETIRED_FILES_KEY`) is never
read. A caller sending it in its incoming metadata is refused by
:func:`refuse_retired_files_key` with a :class:`FilesToModifyRetiredError`,
whose ``repaired_call`` moves its paths into ``files``. The refusal judges
incoming keys only: a stored row that still carries the key is never refused,
it is simply unread (PRD review-all-s10 C4, D4).

This module is a leaf: stdlib plus :mod:`shared.mcp_envelope`.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping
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


class FilesToModifyRetiredError(ValueError):
    """A write whose incoming metadata carries the retired ``files_to_modify`` key.

    The repaired metadata is computed once, at construction, from a copy of
    the incoming mapping, which is never mutated: the retired key is dropped,
    every other key is kept, and ``files`` becomes the declared files followed
    by each retired path not already among them. Call :meth:`to_error_dict`
    for the wire shape.
    """

    error_type: ClassVar[McpErrorType] = McpErrorType.FILES_TO_MODIFY_RETIRED
    code: ClassVar[str] = 'files_to_modify_retired'
    field: ClassVar[str] = RETIRED_FILES_KEY
    hint: ClassVar[str] = (
        f'metadata.{RETIRED_FILES_KEY} is retired: declare the files a task changes in '
        f'metadata.{DECLARED_FILES_KEY} only. Resend your call with repaired_call\'s metadata, '
        f'which moves the paths into metadata.{DECLARED_FILES_KEY}.'
    )

    def __init__(self, incoming: Mapping[str, Any]) -> None:
        merged = list(declared_files(incoming))
        merged += [path for path in declared_paths(incoming.get(RETIRED_FILES_KEY)) if path not in merged]
        repaired = {
            key: copy.deepcopy(value) for key, value in incoming.items() if key != RETIRED_FILES_KEY
        }
        repaired[DECLARED_FILES_KEY] = merged
        self._repaired: dict[str, Any] = repaired
        super().__init__(f'{self.code}: {self.hint}')

    def to_error_dict(self) -> dict[str, Any]:
        """The refusal's wire dict, with ``repaired_call`` carrying the repaired ``metadata``."""
        return {
            **error_envelope(self),
            'success': False,
            'error': self.code,
            'field': self.field,
            'hint': self.hint,
            'repaired_call': {'metadata': copy.deepcopy(self._repaired)},
        }


def refuse_retired_files_key(incoming: Mapping[str, Any] | None) -> None:
    """Raise :class:`FilesToModifyRetiredError` when *incoming* is a mapping carrying :data:`RETIRED_FILES_KEY`.

    Key presence is the refusal, whatever its value. Pass a caller's incoming
    metadata only, never a stored blob.
    """
    if isinstance(incoming, Mapping) and RETIRED_FILES_KEY in incoming:
        raise FilesToModifyRetiredError(incoming)
