"""Outcome-family colour assignment for the merge-queue doughnut chart.

Colours are resolved server-side and shipped in the MERGE_QUEUE payload as
``outcomes.colors``, parallel to ``outcomes.labels``. All colour logic stays in
tested Python rather than the JS layer, so the doughnut slice and its legend
swatch in dashboard/src/dashboard/static/redux/tabs.jsx always agree.

Families
--------
Every merge outcome belongs to an :class:`OutcomeFamily`. :data:`OUTCOME_FAMILY`
is keyed by the members of shared/src/shared/merge_outcomes.py::OutcomeKind
themselves, the vocabulary the merge lane records, so it holds no second copy
of that vocabulary. It is total over the enum: :func:`untabled_members` names
any member it lacks, and the test suite requires that list to be empty, so a
member added to OutcomeKind fails the suite until it is given a family.

A recorded outcome string that names no member is a *retired* code: one an
older orchestrator wrote (for example ``superseded``). :func:`family_of`
answers None for it, :func:`served_family` serves it as
:data:`RETIRED_FAMILY`, and it is painted from the neutral retired ramp.

Each family's shade ramp shares one oklch hue, mirroring ``charts.jsx``
PALETTE conventions:

  terminal_success  green   ~155
  post_merge        yellow  ~80
  terminal_failure  red     ~25
  train             violet  ~305
  cas               crimson ~15   (distinct from terminal_failure red)
  plan              orange  ~55
  retired           neutral ~250

Within a family, shades differ in lightness, and every family's ramp holds at
least as many shades as the family has members, so same-family slices never
share a colour. Cross-family slices differ by hue. Together that guarantees no
two adjacent slices share a colour.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from enum import StrEnum
from types import MappingProxyType

from shared.merge_outcomes import OutcomeKind


class OutcomeFamily(StrEnum):
    """The semantic family a merge outcome is painted in."""

    terminal_success = 'terminal_success'
    cas = 'cas'
    plan = 'plan'
    post_merge = 'post_merge'
    train = 'train'
    terminal_failure = 'terminal_failure'


_K = OutcomeKind
_F = OutcomeFamily

OUTCOME_FAMILY: Mapping[OutcomeKind, OutcomeFamily] = MappingProxyType({
    _K.done: _F.terminal_success,
    _K.already_merged: _F.terminal_success,
    # Re-attempts: both are non-terminal (shared.merge_outcomes.NON_TERMINAL_OUTCOMES).
    _K.cas_retry: _F.cas,
    _K.gate_retry: _F.cas,
    _K.cas_exhausted: _F.cas,
    _K.dropped_plan_targets: _F.plan,
    _K.plan_files_not_touched: _F.plan,
    _K.plan_files_narrowed: _F.plan,
    _K.plan_files_cross_repo: _F.plan,
    _K.plan_files_already_landed: _F.plan,
    _K.plan_files_unmeasured: _F.plan,
    _K.post_merge_equivalence_failed: _F.post_merge,
    _K.post_merge_pyright_broken: _F.post_merge,
    _K.post_merge_generation_chained: _F.post_merge,
    _K.screen_failed: _F.post_merge,
    _K.train_incomplete: _F.train,
    _K.train_rebase_conflict: _F.train,
    _K.train_partial_flip: _F.train,
    _K.unknown_branch: _F.terminal_failure,
    _K.degenerate_branch: _F.terminal_failure,
    _K.conflict: _F.terminal_failure,
    _K.merge_failed: _F.terminal_failure,
    _K.verify_failed: _F.terminal_failure,
    _K.advance_failed: _F.terminal_failure,
    _K.abandoned_verify_timeouts: _F.terminal_failure,
    # Refuses the merge: main is red.
    _K.main_health_red: _F.terminal_failure,
})
"""Each OutcomeKind member's family; total over the enum (see :func:`untabled_members`)."""

_OUTCOME_VALUES = frozenset(member.value for member in OutcomeKind)


def untabled_members(table: Mapping[OutcomeKind, OutcomeFamily]) -> list[OutcomeKind]:
    """The OutcomeKind members *table* has no family for, in enum order."""
    return [member for member in OutcomeKind if member not in table]


def family_of(recorded: str) -> OutcomeFamily | None:
    """The family of a *recorded* outcome string; None for a retired code that names no member."""
    if recorded not in _OUTCOME_VALUES:
        return None
    return OUTCOME_FAMILY[OutcomeKind(recorded)]


RETIRED_FAMILY = 'retired'
"""The family a retired code is served under: no :class:`OutcomeFamily` value.

The Outcomes legend in dashboard/src/dashboard/static/redux/tabs.jsx marks a
row served this family.
"""


def served_family(recorded: str) -> str:
    """The family a *recorded* outcome string is served under.

    Its :func:`family_of` value, or :data:`RETIRED_FAMILY` for a retired code.
    """
    family = family_of(recorded)
    return RETIRED_FAMILY if family is None else family.value


# One oklch string per ordinal within each family; lightness (and occasionally
# chroma) varies so consecutive shades always differ.
_FAMILY_SHADES: Mapping[OutcomeFamily, tuple[str, ...]] = MappingProxyType({
    _F.terminal_success: (
        'oklch(0.74 0.14 155)',
        'oklch(0.65 0.17 155)',
        'oklch(0.82 0.11 155)',
        'oklch(0.56 0.19 155)',
        'oklch(0.88 0.09 155)',
        'oklch(0.48 0.21 155)',
    ),
    _F.cas: (
        'oklch(0.70 0.20 15)',
        'oklch(0.61 0.22 15)',
        'oklch(0.79 0.17 15)',
    ),
    _F.plan: (
        'oklch(0.78 0.16 55)',
        'oklch(0.68 0.19 55)',
        'oklch(0.86 0.13 55)',
        'oklch(0.58 0.21 55)',
        'oklch(0.92 0.10 55)',
        'oklch(0.50 0.22 55)',
    ),
    _F.post_merge: (
        'oklch(0.82 0.14 80)',
        'oklch(0.72 0.17 80)',
        'oklch(0.90 0.11 80)',
        'oklch(0.62 0.19 80)',
    ),
    _F.train: (
        'oklch(0.62 0.20 305)',
        'oklch(0.72 0.18 305)',
        'oklch(0.52 0.22 305)',
        'oklch(0.80 0.15 305)',
    ),
    _F.terminal_failure: (
        'oklch(0.68 0.18 25)',
        'oklch(0.58 0.21 25)',
        'oklch(0.76 0.16 25)',
        'oklch(0.50 0.23 25)',
        'oklch(0.84 0.13 25)',
        'oklch(0.45 0.25 25)',
        'oklch(0.78 0.20 25)',
        'oklch(0.42 0.26 25)',
    ),
})

# The retired ramp: neutral, and distinct from CP.accent 'oklch(0.72 0.14 230)'
# (different chroma and hue) and from every family's base shade. Multiple
# retired codes take successive shades, cycling past the sixth.
_RETIRED_SHADES: tuple[str, ...] = (
    'oklch(0.60 0.04 250)',
    'oklch(0.50 0.06 250)',
    'oklch(0.70 0.03 250)',
    'oklch(0.42 0.07 250)',
    'oklch(0.78 0.02 250)',
    'oklch(0.38 0.08 250)',
)


def assign_outcome_colors(labels: Sequence[str]) -> list[str]:
    """One oklch colour string for each recorded outcome label, in order.

    A pure, deterministic mapping of its input. Each label takes its
    :func:`family_of` family's ramp, or the retired ramp when it names no
    member; within a ramp, shades go by order of appearance.
    """
    ordinals: dict[OutcomeFamily | None, int] = {}
    colors: list[str] = []
    for label in labels:
        family = family_of(label)
        shades = _RETIRED_SHADES if family is None else _FAMILY_SHADES[family]
        ordinal = ordinals.get(family, 0)
        colors.append(shades[ordinal % len(shades)])
        ordinals[family] = ordinal + 1
    return colors
