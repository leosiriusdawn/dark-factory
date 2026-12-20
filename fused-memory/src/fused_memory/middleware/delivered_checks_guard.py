"""metadata.delivered_checks shape guard (task 4700).

Enforces the descriptor contract at the write boundary (INV-1), synchronously,
at ``submit_task`` and ``update_task``: on the curator path the backend's
enforced ``parse_metadata`` gate runs only later, in the worker, after a ticket
has already been returned. It validates with the same registered
``DeliveredCheckMeta`` model that gate applies, so the two cannot disagree.
"""

from __future__ import annotations

from typing import Any

from pydantic import ValidationError
from shared.capability_manifest import DeliveredCheckMeta
from shared.declared_checks import DELIVERED_CHECKS_METADATA_KEY

from fused_memory.middleware.metadata_dict import raw_metadata_dict

__all__ = ['delivered_checks_error']

_SLICE = f'metadata.{DELIVERED_CHECKS_METADATA_KEY}'
_HINT = (
    f'Each {_SLICE} entry must be a valid descriptor (docs/task-authoring.md §3.3). '
    "An optional premise is {'stated': '<claim>', 'as_of': 'YYYY-MM-DD'}."
)


def delivered_checks_error(metadata: str | dict[str, Any] | None) -> dict[str, Any] | None:
    """A structured ``ValidationError`` dict when ``metadata.delivered_checks`` is malformed, else None."""
    checks = raw_metadata_dict(metadata, source='delivered_checks_guard').get(
        DELIVERED_CHECKS_METADATA_KEY
    )
    if checks is None or checks == []:
        return None
    if not isinstance(checks, list):
        return {
            'error': f'{_SLICE} must be a list of check descriptors, got {type(checks).__name__}.',
            'error_type': 'ValidationError',
            'hint': _HINT,
        }
    invalid = [
        problem for index, entry in enumerate(checks) for problem in _entry_problems(index, entry)
    ]
    if not invalid:
        return None
    first = invalid[0]
    named = f' ({first["name"]!r})' if first['name'] is not None else ''
    at = f' at {first["loc"]}' if first['loc'] else ''
    return {
        'error': (
            f'{_SLICE}[{first["index"]}]{named} is invalid{at}: {first["msg"]}'
            f' ({len(invalid)} problem(s) in all; see invalid_entries).'
        ),
        'error_type': 'ValidationError',
        'hint': _HINT,
        'invalid_entries': invalid,
    }


def _entry_problems(index: int, entry: object) -> list[dict[str, Any]]:
    try:
        DeliveredCheckMeta.model_validate(entry)
    except ValidationError as exc:
        name = entry.get('name') if isinstance(entry, dict) else None
        return [
            {
                'index': index,
                'name': name if isinstance(name, str) else None,
                'loc': '.'.join(str(part) for part in error['loc']),
                'msg': error['msg'],
            }
            for error in exc.errors()
        ]
    return []
