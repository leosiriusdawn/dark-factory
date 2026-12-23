"""Task priority tier vocabulary — the one declaration of the tiers and their order.

``PriorityTier`` lists the task priority tiers best first; a tier's rank is its
position in that order (``critical`` is rank 0). ``PRIORITY_TIERS``,
``PRIORITY_RANK`` and ``DEFAULT_TIER`` are plain-``str`` views derived from the
enum, so error messages, log lines and JSON payloads that format them stay
plain. ``DEFAULT_TIER`` is the tier an absent priority means. ``tier_table``
builds a per-tier policy table (its values stay with the policy that owns them)
and refuses it unless its keys are exactly this vocabulary, so a tier added
here fails loudly at every table that has not been taught it.

``PINNED`` is the effective-only tier: a pin in force, ranked above every
stored tier, and never a stored priority (``pinned_storage_refusal`` is the one
text every store refuses it with). ``GATE_RANK`` is the order the later gates
rank by, ``PINNED`` first. Neither is part of the stored vocabulary that
``tier_table`` enforces, so no per-tier policy table carries a ``pinned`` key.

The module is intentionally NOT re-exported from ``shared/__init__.py``;
consumers import it by its fully-qualified path, as with ``shared.task_statuses``.
"""

from __future__ import annotations

import enum
from collections.abc import Mapping
from types import MappingProxyType
from typing import Final, TypeVar

__all__ = [
    'DEFAULT_TIER',
    'GATE_RANK',
    'PINNED',
    'PRIORITY_RANK',
    'PRIORITY_TIERS',
    'PriorityTier',
    'pinned_storage_refusal',
    'tier_table',
]

V = TypeVar('V')


class PriorityTier(enum.StrEnum):
    """Task priority tiers, declared best first."""

    CRITICAL = 'critical'
    HIGH = 'high'
    MEDIUM = 'medium'
    LOW = 'low'
    POLISH = 'polish'


PRIORITY_TIERS: Final[tuple[str, ...]] = tuple(tier.value for tier in PriorityTier)

PRIORITY_RANK: Final[Mapping[str, int]] = MappingProxyType(
    {tier: rank for rank, tier in enumerate(PRIORITY_TIERS)}
)

DEFAULT_TIER: Final[str] = PriorityTier.MEDIUM.value

PINNED: Final[str] = 'pinned'

GATE_RANK: Final[tuple[str, ...]] = (PINNED, *PRIORITY_TIERS)


def pinned_storage_refusal(field: str, value: object) -> str | None:
    """The refusal text for storing ``PINNED`` in *field*, or ``None``.

    Judges only ``PINNED``: every other *value*, valid or not, answers
    ``None``, so a caller keeps its own validation for the rest.
    """
    if value != PINNED:
        return None
    return (
        f'{field}={PINNED!r} is refused: {PINNED!r} is an effective-only tier '
        f'(a pin in force), never a stored priority. To pin a task, call '
        f'set_task_priority_override(pinned=True).'
    )


def tier_table(name: str, table: Mapping[str, V]) -> Mapping[str, V]:
    """Return *table* as a read-only mapping in tier order.

    Raises ``ValueError`` naming *name*, the tiers *table* lacks and the keys it
    has that are not tiers, unless its keys are exactly ``PRIORITY_TIERS``.
    """
    missing = [tier for tier in PRIORITY_TIERS if tier not in table]
    unknown = sorted(key for key in table if key not in PRIORITY_RANK)
    if missing or unknown:
        raise ValueError(
            f'{name} must have exactly one entry per priority tier '
            f'{list(PRIORITY_TIERS)}; missing {missing}, unknown {unknown}'
        )
    return MappingProxyType({tier: table[tier] for tier in PRIORITY_TIERS})
