"""Passing a verdict over a known red: the subtraction, K4's refusals, and which module legs reported.

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 and §6.13 (K4, K7). Pure and stateless: it
reads a VerifyResult and a WireCover and returns a VerifyResult. verify_runner.py subtracts where the
worktree is; merge_lane reads reported_modules and without_checks.
"""
from __future__ import annotations

import dataclasses
from collections.abc import Iterable
from enum import StrEnum
from typing import Any

from orchestrator import verify
from orchestrator.known_red_wire import CoveredCheck, WireCover, covered_checks_field
from orchestrator.verify_evidence import (
    GLOBAL_MODULE,
    RAN_OUTCOMES,
    Leg,
    UnitOutcome,
    UnitTier,
    VerifyUnit,
    module_leg_of,
)

# The one failing-leg category a known red may be subtracted from.
_TEST_FAILURE = 'test_failure'


class SubtractionRefusal(StrEnum):
    """Why nothing may be subtracted from a red (K4): its failing ids are not a complete test verdict."""

    TIMED_OUT = 'timed_out'
    UNITS_UNRECORDED = 'units_unrecorded'
    IDS_UNRECORDED = 'ids_unrecorded'
    RED_NON_TEST_UNIT = 'red_non_test_unit'
    UNREPORTED_TEST_LEG = 'unreported_test_leg'
    WORKER_DEATH = 'worker_death'
    TRUNCATED_SESSION = 'truncated_session'
    INCOMPLETE = 'incomplete'
    LEG_CATEGORY = 'leg_category'


def _module(prefix: str) -> str:
    return prefix.strip('/')


def _shows_worker_death(result: verify.VerifyResult) -> bool:
    return verify.shows_xdist_worker_death(result.test_output)


def _truncated(result: verify.VerifyResult) -> bool:
    return verify.is_worker_death_truncated_session(result.test_output)


def _red_units_refusal(result: verify.VerifyResult) -> SubtractionRefusal | None:
    assert result.units is not None
    by_module = {_module(prefix) for prefix in (result.failing_test_ids_by_module or {})}
    for unit in result.units:
        if unit.outcome is not UnitOutcome.RAN_RED or unit.tier is UnitTier.TEST:
            continue
        leg = module_leg_of(unit.unit) if unit.tier is UnitTier.MODULE else None
        if leg is None or leg[1] is not Leg.TEST:
            return SubtractionRefusal.RED_NON_TEST_UNIT
        if leg[0] == GLOBAL_MODULE or _module(leg[0]) not in by_module:
            return SubtractionRefusal.UNREPORTED_TEST_LEG
    return None


def subtraction_refusal(result: verify.VerifyResult) -> SubtractionRefusal | None:
    """Why nothing may be subtracted from *result*, or None when its failing ids are a complete test verdict."""
    if result.timed_out:
        return SubtractionRefusal.TIMED_OUT
    if result.units is None:
        return SubtractionRefusal.UNITS_UNRECORDED
    if result.failing_test_ids is None or result.failing_test_ids_by_module is None:
        return SubtractionRefusal.IDS_UNRECORDED
    if (refusal := _red_units_refusal(result)) is not None:
        return refusal
    if _shows_worker_death(result):
        return SubtractionRefusal.WORKER_DEATH
    if _truncated(result):
        return SubtractionRefusal.TRUNCATED_SESSION
    if result.incomplete_causes:
        return SubtractionRefusal.INCOMPLETE
    categories = result.failing_leg_categories
    if categories is None or any(category != _TEST_FAILURE for category in categories):
        return SubtractionRefusal.LEG_CATEGORY
    return None


def spellings(check: CoveredCheck) -> frozenset[str]:
    """Every id a result may name *check* by: its printed ids, and their junit spellings, module- and repo-rooted."""
    return check.node_ids | {verify.junit_spelling(node_id) for node_id in check.node_ids}


def _matches(check: CoveredCheck, module_prefix: str, test_id: str) -> bool:
    return '::' in test_id and (check.module or '') == _module(module_prefix) and test_id in spellings(check)


def _covered(result: verify.VerifyResult, checks: Iterable[CoveredCheck]) -> tuple[CoveredCheck, ...]:
    """The checks of *checks* that *result* fails, in the cover's order."""
    failing = [(prefix, test_id) for prefix, ids in (result.failing_test_ids_by_module or {}).items() for test_id in ids]
    return tuple(check for check in checks if any(_matches(check, prefix, test_id) for prefix, test_id in failing))


def without_checks(result: verify.VerifyResult, checks: Iterable[CoveredCheck]) -> verify.VerifyResult:
    """*result* with exactly the failing ids of *checks* removed; a module emptied keeps its key with []."""
    listed = tuple(checks)
    by_module = result.failing_test_ids_by_module
    if by_module is None or not listed:
        return result
    kept = {
        prefix: [test_id for test_id in ids if not any(_matches(check, prefix, test_id) for check in listed)]
        for prefix, ids in by_module.items()
    }
    flat = [test_id for test_id in result.failing_test_ids or () if _still_listed(test_id, kept)]
    return dataclasses.replace(result, failing_test_ids=flat, failing_test_ids_by_module=kept)


def _still_listed(test_id: str, by_module: dict[str, list[str]]) -> bool:
    """Whether *test_id* still fails in some module: the same relative id may fail in two."""
    return any(test_id in ids for ids in by_module.values())


def subtract_known_red(result: verify.VerifyResult, cover: WireCover | None) -> verify.VerifyResult:
    """*result* passed over the failing checks *cover* lists; unchanged when K4 refuses it or nothing is covered."""
    if cover is None or result.passed or subtraction_refusal(result) is not None:
        return result
    covered = _covered(result, cover.checks)
    if not covered:
        return result
    remaining = without_checks(result, covered)
    passed = not remaining.failing_test_ids
    return dataclasses.replace(
        remaining, passed=passed, cause_hint=_hint_without(result, covered, passed=passed), over_known_red=covered,
    )


def _hint_without(result: verify.VerifyResult, covered: tuple[CoveredCheck, ...], *, passed: bool) -> str:
    """*result*'s cause hint naming only the failures it still counts; '' once it passes."""
    if passed:
        return ''
    return verify.cause_hint_without(result.test_output, frozenset().union(*(spellings(check) for check in covered)))


def _ran_every_test(unit: VerifyUnit) -> bool:
    """Whether *unit* ran on this tree with no test served by a per-test replay (as record.credited reads it)."""
    return unit.outcome in RAN_OUTCOMES and not unit.replayed_through_tests


def reported_modules(result: verify.VerifyResult) -> frozenset[str]:
    """The modules whose test leg ran every test (no replay, whole or per-test) and wrote a junit report, with no worker death."""
    if result.units is None or result.failing_test_ids is None or _shows_worker_death(result) or _truncated(result):
        return frozenset()
    by_module = {_module(prefix) for prefix in (result.failing_test_ids_by_module or {})}
    reported: set[str] = set()
    for unit in result.units:
        leg = module_leg_of(unit.unit) if unit.tier is UnitTier.MODULE else None
        if leg is None or leg[1] is not Leg.TEST or leg[0] == GLOBAL_MODULE or not _ran_every_test(unit):
            continue
        module = _module(leg[0])
        if unit.outcome is UnitOutcome.RAN_RED and module not in by_module:
            continue
        reported.add(module)
    return frozenset(reported)


def known_red_event_fields(result: verify.VerifyResult) -> dict[str, Any]:
    """The merge_verify row's known-red facts: the verdict's breadth and the checks it passed over."""
    return {'breadth': result.breadth.value, 'over_known_red': covered_checks_field(result.over_known_red)}
