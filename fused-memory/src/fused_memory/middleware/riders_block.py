"""The ``Riders:`` block of a host task's ``details``: which held follow-ups the host carries.

Contract: plans/followup-riders-prd.md §4.4. The block is derived text, rendered whole from the
carried set on every write; nothing parses it back. The store writer is
fused-memory/src/fused_memory/middleware/rider_carry.py.
"""

from __future__ import annotations

import re
from collections.abc import Collection
from dataclasses import dataclass
from typing import Final

__all__ = ['CarriedRider', 'with_riders_block']

_BEGIN: Final = '<!-- riders:begin -->'
_END: Final = '<!-- riders:end -->'
_BLOCK: Final = re.compile(rf'{re.escape(_BEGIN)}(?:(?!{re.escape(_BEGIN)}).)*?{re.escape(_END)}', re.DOTALL)
_SEPARATED_BLOCK: Final = re.compile(rf'\n*{_BLOCK.pattern}', re.DOTALL)
_COMMENT_DELIMITER: Final = re.compile('<!--|-->')


@dataclass(frozen=True)
class CarriedRider:
    """One rider a host carries, as its line in the block names it."""

    rider_id: int
    title: str
    item_keys: tuple[str, ...]


def with_riders_block(details: str | None, carried: Collection[CarriedRider]) -> str:
    """*details* with its ``Riders:`` block naming exactly *carried*, and no block when that is empty.

    A block already there is replaced where it stands; otherwise the block goes last.
    """
    text = details or ''
    if not carried:
        return _SEPARATED_BLOCK.sub('', text)
    block = _render(carried)
    if _BLOCK.search(text):
        return _BLOCK.sub(lambda _: block, text, count=1)
    kept = text.rstrip('\n')
    return f'{kept}\n\n{block}' if kept else block


def _render(carried: Collection[CarriedRider]) -> str:
    lines = [_line(rider) for rider in sorted(carried, key=lambda rider: rider.rider_id)]
    return '\n'.join([_BEGIN, 'Riders:', *lines, _END])


def _line(rider: CarriedRider) -> str:
    # The delimiters become a space, never nothing, so what surrounds one cannot join into another.
    title = ' '.join(_COMMENT_DELIMITER.sub(' ', rider.title).split())
    return f'- rider {rider.rider_id}: {title} — items {", ".join(rider.item_keys) or "none"}'
