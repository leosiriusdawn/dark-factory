"""Render an IntEnum exit-code ladder as the one-line exit table a --help
epilog carries, and spell the "never treat N as a clean run" clause.

This module stays a flat sibling in ``scripts/`` under the import-resolution
contract in ``scripts/_task_db_scan.py``'s module docstring, as
``scripts/_plan_scope.py`` does. It is stdlib-only and imports nothing from
``scripts/``.
"""
from __future__ import annotations

from collections.abc import Mapping
from enum import IntEnum
from typing import TypeVar

E = TypeVar('E', bound=IntEnum)


def render_exit_table(meanings: Mapping[E, str]) -> str:
    """Render ``meanings`` as ``'exit codes: 0 = ...; 1 = ....'``.

    The keys must be exactly the full member set of ONE IntEnum class; they
    render in ascending value order whatever the mapping's insertion order.
    Raises ValueError naming the gap: an empty mapping, members of more than
    one class, or the class's missing members.
    """
    if not meanings:
        raise ValueError('render_exit_table: empty meanings mapping')
    classes = sorted({type(member) for member in meanings}, key=lambda c: c.__name__)
    if len(classes) != 1:
        names = ', '.join(cls.__name__ for cls in classes)
        raise ValueError(
            f'render_exit_table: meanings mix members of several enum classes: {names}'
        )
    enum_cls = classes[0]
    missing = [member.name for member in enum_cls if member not in meanings]
    if missing:
        raise ValueError(
            f'render_exit_table: meanings for {enum_cls.__name__} lack member(s): '
            + ', '.join(missing)
        )
    ordered = sorted(meanings, key=int)
    body = '; '.join(f'{int(member)} = {meanings[member]}' for member in ordered)
    return f'exit codes: {body}.'


def never_clean(*codes: IntEnum) -> str:
    """Return ``'never treat N as a clean run'`` for ``codes``, ascending.

    Two codes join as ``'a or b'``, more as ``'a, b or c'``. Raises
    ValueError when no code is given.
    """
    if not codes:
        raise ValueError('never_clean: at least one exit code is required')
    numbers = [str(int(code)) for code in sorted(codes, key=int)]
    spelled = numbers[0] if len(numbers) == 1 else f'{", ".join(numbers[:-1])} or {numbers[-1]}'
    return f'never treat {spelled} as a clean run'
