"""How much of the tree a verdict ran: the one derivation behind VerifyResult's evidence properties.

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 and §6.13 K5. Stdlib only; verify.py reads it.
"""
from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from typing import Any


class Breadth(StrEnum):
    """What a verdict's suite covered."""

    WHOLE_TREE = 'whole_tree'
    SUBSET = 'subset'  # a full-breadth run that left scheduled files out
    NARROW = 'narrow'  # a narrow merge gate's command set (docs/narrow-merge-gate.md)
    TRIVIAL = 'trivial'  # nothing ran


def derive_breadth(*, trivial: bool, ran_narrow_gate: bool, plan: Mapping[str, Any] | None) -> Breadth:
    """The first of trivial, narrow, subset (a run of *plan*, VerifyPlan.to_dict()'s shape, left files out), whole tree."""
    if trivial:
        return Breadth.TRIVIAL
    if ran_narrow_gate:
        return Breadth.NARROW
    if plan is not None and any(run.get('excluded_targets') for run in plan.get('runs') or ()):
        return Breadth.SUBSET
    return Breadth.WHOLE_TREE
