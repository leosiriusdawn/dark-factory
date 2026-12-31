"""Payloads of the runs.db rows that tell the canary main's colour, rendered by their producers' own code.

A plain module rather than conftest fixtures, the convention of
``throughput_cohort_fixtures``: both canary test files import it by bare name,
and neither imports the other. Every key comes from
:meth:`MainProbeEvent.event_data` or :func:`covered_checks_field`, so a key
renamed at the producer fails the canary's tests.
"""
from __future__ import annotations

from collections.abc import Iterable
from typing import Any, Final

import _checkout as _checkout
from orchestrator.known_red_wire import CoveredCheck, covered_checks_field
from orchestrator.main_probe_record import (
    FailingLeg,
    MainProbeEvent,
    MainProbeRecord,
    ProbeCallContext,
    ProbeDecision,
    ProbedFailure,
    ProbePath,
    ProbeReason,
    ProbeRun,
    ProbeScope,
    ProbeVerdict,
)
from orchestrator.task_verify_reds import FailingTests
from orchestrator.verify_breadth import Breadth
from orchestrator.verify_plan import ScopeKind

__all__ = [
    'FAILSAFE',
    'ID_DIFF_ATTRIBUTABLE',
    'INHERITED',
    'KNOWN_RED',
    'MISMATCHED',
    'gate_data',
    'passed',
    'probe_data',
]

INHERITED: Final = ProbeDecision(ProbePath.LEGACY_PROBE, ProbeVerdict.INHERITED, ProbeReason.SIGNATURE_MATCH)
MISMATCHED: Final = ProbeDecision(ProbePath.LEGACY_PROBE, ProbeVerdict.TASK_OWN, ProbeReason.SIGNATURE_MISMATCH)
ID_DIFF_ATTRIBUTABLE: Final = ProbeDecision(
    ProbePath.BASELINE_HIT, ProbeVerdict.TASK_OWN, ProbeReason.ID_DIFF_ATTRIBUTABLE,
)
FAILSAFE: Final = ProbeDecision(ProbePath.WORKTREE_ERROR, ProbeVerdict.FAILSAFE)
KNOWN_RED: Final = CoveredCheck('orchestrator', 'tests/test_a.py::test_x', 'orchestrator/tests/test_a.py')


def passed(*modules: str, scope_kinds: Iterable[ScopeKind] = (ScopeKind.FULL_SUITE,)) -> ProbeDecision:
    """The probe ran *modules* on main and what it ran passed.

    *scope_kinds* are the scope kinds of the probe's runs. The default ran
    every check of *modules* whole.
    """
    kinds = tuple(sorted(str(kind) for kind in scope_kinds))
    return ProbeDecision(
        ProbePath.LEGACY_PROBE, ProbeVerdict.TASK_OWN, ProbeReason.PROBE_PASSED,
        probe=ProbeRun('local', None, None, ProbeScope(modules, kinds, None)),
    )


def probe_data(
    main_sha: str, decision: ProbeDecision, failing_modules: Iterable[str] = ('orchestrator',),
) -> dict[str, Any]:
    """One ``main_probe`` payload; no *failing_modules* gives an answer that names no module."""
    failure = ProbedFailure(
        'test_failure', '0123456789abcdef', tuple(FailingLeg(module, 'test') for module in failing_modules),
        FailingTests.of(['tests/test_a.py::test_x']),
    )
    record = MainProbeRecord(failure, decision, main_sha=main_sha)
    return MainProbeEvent(ProbeCallContext.merge('7', 1, True), record).event_data()


def gate_data(
    merge_sha: str, *, passed: bool = True, breadth: Breadth = Breadth.WHOLE_TREE,
    over_known_red: Iterable[CoveredCheck] = (),
) -> dict[str, Any]:
    """The ``merge_verify`` fields that say what a merge gate's verdict covered."""
    return {
        'merge_sha': merge_sha, 'passed': passed, 'breadth': breadth.value,
        'over_known_red': covered_checks_field(over_known_red),
    }
