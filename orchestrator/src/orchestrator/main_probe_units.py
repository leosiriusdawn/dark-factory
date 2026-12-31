"""Which red units of a failing verify its test ids can and cannot explain, and whether bare main reproduces the rest."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from enum import Enum

from shared.task_metadata import RetryLedger

from orchestrator.verify_categories import PREEXISTING_BREAK_SKIP_CATEGORIES
from orchestrator.verify_evidence import (
    GLOBAL_MODULE,
    Leg,
    UnitFailure,
    UnitOutcome,
    UnitTier,
    VerifyUnit,
    module_leg_of,
)

#: The legs whose failures leave no test id behind.
ID_BLIND_LEGS = frozenset({Leg.LINT, Leg.TYPE})


def _red_module_legs(units: Iterable[VerifyUnit]) -> Iterable[tuple[VerifyUnit, str, Leg]]:
    for unit in units:
        if unit.tier is not UnitTier.MODULE or unit.outcome is not UnitOutcome.RAN_RED:
            continue
        parsed = module_leg_of(unit.unit)
        if parsed is not None:
            yield unit, *parsed


def lint_type_reds(units: Iterable[VerifyUnit] | None, modules: Iterable[str]) -> Mapping[str, UnitFailure] | None:
    """Each red lint and type unit's failure, by unit name; None when there is none,
    or when one has no recorded failure or no module among *modules* to re-run."""
    if units is None:
        return None
    candidates = frozenset(modules) - {GLOBAL_MODULE}
    reds: dict[str, UnitFailure] = {}
    for unit, module, leg in _red_module_legs(units):
        if leg not in ID_BLIND_LEGS:
            continue
        if unit.failure is None or module not in candidates:
            return None
        reds[unit.unit] = unit.failure
    return reds or None


def red_test_modules_only(units: Iterable[VerifyUnit] | None) -> frozenset[str] | None:
    """The modules whose test leg ran red, when no other leg and no tree unit did; None otherwise.

    :func:`lint_type_reds` cannot answer this: its None also covers a lint or
    type red it cannot re-run. A red test-tier unit belongs to its module's leg.
    """
    reds = [unit for unit in units or () if unit.outcome is UnitOutcome.RAN_RED and unit.tier is not UnitTier.TEST]
    test_modules = [
        module for _, module, leg in _red_module_legs(reds) if leg not in ID_BLIND_LEGS and module != GLOBAL_MODULE
    ]
    return frozenset(test_modules) if test_modules and len(test_modules) == len(reds) else None


class IdCoverage(Enum):
    NOTHING_TO_EXPLAIN = 'nothing_to_explain'
    EXPLAINED = 'explained'
    UNEXPLAINED = 'unexplained'


def id_coverage(
    units: Iterable[VerifyUnit], failing_test_ids: Sequence[str] | None, id_modules: frozenset[str] | None,
) -> IdCoverage:
    """Whether *failing_test_ids*, attributed to *id_modules*, speak for every red test leg in *units*."""
    red_test_modules = {module for _, module, leg in _red_module_legs(units) if leg is Leg.TEST}
    if not red_test_modules and not failing_test_ids:
        return IdCoverage.NOTHING_TO_EXPLAIN
    if (
        failing_test_ids
        and id_modules is not None
        and GLOBAL_MODULE not in red_test_modules
        and red_test_modules <= id_modules
    ):
        return IdCoverage.EXPLAINED
    return IdCoverage.UNEXPLAINED


def probeable(reds: Mapping[str, UnitFailure]) -> bool:
    """False when a red failed in a category the preexisting-break probe skips."""
    return not any(failure.category in PREEXISTING_BREAK_SKIP_CATEGORIES for failure in reds.values())


def _signature(failure: UnitFailure) -> tuple[str, str]:
    return failure.category, RetryLedger.normalize_cause_hint(failure.cause_hint)


def reproduced_on_main(reds: Mapping[str, UnitFailure], main_units: Iterable[VerifyUnit] | None) -> bool:
    """True when every unit of *reds* ran red on main with the same category and normalised hint."""
    if main_units is None:
        return False
    on_main = {unit.unit: unit.failure for unit, _, _ in _red_module_legs(main_units)}
    return all(
        (main := on_main.get(name)) is not None and _signature(main) == _signature(failure)
        for name, failure in reds.items()
    )
