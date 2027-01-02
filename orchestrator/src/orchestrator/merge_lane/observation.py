"""The facts of a merge verify's verdict, and the ``merge_observation`` row that records them.

plans/merge-pool-batches-prd.md §6.2. ``verdict_facts`` reads a verify's final
result into the shared wire value ``shared/merge_evidence.py::VerdictFacts``:
total and pure, and holding no lane state. The verify hands those facts to a
per-dispatch ``VerdictSink``; on the lane that sink is a ``VerdictCapture``,
which keeps the one verdict it was handed until the lane takes the verdict.
``merge_observation_data`` is the single constructor of the row's data,
``write_merge_observation`` writes the row, and ``read_merge_observation`` is
its one reader.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

from shared.merge_evidence import (
    Check,
    CheckKind,
    Evidence,
    FailingChecks,
    MergeEvidenceDecodeError,
    MergeEvidenceViolation,
    NoEvidence,
    ScanBlocker,
    VerdictFacts,
)

from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_lane import wire
from orchestrator.merge_lane.batch_rule import RulePlan
from orchestrator.merge_lane.culprit_scan import LEG_OF_CHECK_KIND
from orchestrator.merge_lane.known_red import MainRedRelease
from orchestrator.merge_lane.pipeline_items import ChainPlan, ChainResult
from orchestrator.merge_lane.tested_tree import TestedTree, TestedTreeViolation
from orchestrator.merge_lane.types import MergeOutcome
from orchestrator.merge_lane.verify_failure_outcome import infra_red
from orchestrator.merge_verify_facts import CHAIN_TRUNCATION_REASONS, ChainTruncationReason
from orchestrator.verify import VerifyResult, failing_ids_not_passed_over
from orchestrator.verify_evidence import (
    GLOBAL_MODULE,
    RAN_OUTCOMES,
    Leg,
    UnitOutcome,
    VerifyUnit,
    module_leg_of,
)
from orchestrator.verify_runner import is_unscoped_gate_failure

__all__ = [
    'ChainBuild',
    'ChainBuildViolation',
    'MergeObservationRecord',
    'VerdictCapture',
    'VerdictDeliveredTwice',
    'VerdictSink',
    'merge_observation_data',
    'read_merge_observation',
    'skipped_facts',
    'verdict_facts',
    'write_merge_observation',
]

#: Takes one verify's facts and the final result they were read from; set per dispatch.
VerdictSink = Callable[[VerdictFacts, VerifyResult], None]

# The flake gate's unconfirmable reasons for a session that left tests
# unmeasured, as verify.py::confirm_merge_verify_flake_suppressible writes them.
_SESSION_TRUNCATED = 'session_truncated'
_LEG_WITHOUT_VERDICT_PREFIX = 'leg_without_verdict:'

_CHECK_KIND_OF_LEG = {leg: kind for kind, leg in LEG_OF_CHECK_KIND.items()}


def verdict_facts(result: VerifyResult, *, duration_secs: float, host: str, scans_members: bool) -> VerdictFacts:
    """What *result*, a verify's final result, shows: PASS, RED with its failing checks, or NONE and why.

    *scans_members* is whether the project configures a command that runs one
    member of its run-all suite.
    """
    no_evidence = _no_evidence(result)
    if no_evidence is not None:
        return VerdictFacts(Evidence.NONE, no_evidence, None, duration_secs, host)
    if result.passed:
        return VerdictFacts(Evidence.PASS, None, None, duration_secs, host)
    return VerdictFacts(Evidence.RED, None, _failing_checks(result, scans_members=scans_members), duration_secs, host)


def skipped_facts(*, host: str) -> VerdictFacts:
    """The facts of the low-disk skip, which never dispatched a verify."""
    return VerdictFacts(Evidence.NONE, NoEvidence.SKIPPED, None, 0.0, host)


def _no_evidence(result: VerifyResult) -> NoEvidence | None:
    if result.passed:
        return NoEvidence.TRIVIAL if result.trivial else None
    if result.timed_out:
        return NoEvidence.TIMED_OUT
    if infra_red(result) is not None:
        return NoEvidence.INFRA
    return None


def _failing_checks(result: VerifyResult, *, scans_members: bool) -> FailingChecks:
    tests = _test_checks(result)
    members = _member_checks(result)
    legs = tuple(_leg_checks(result.units or ()))
    return FailingChecks(
        checks=tests + members + legs,
        complete=_complete(result),
        blocker=_blocker(
            result, has_tests=bool(tests), has_members=bool(members), scans_members=scans_members, legs=legs,
        ),
    )


def _test_checks(result: VerifyResult) -> tuple[Check, ...]:
    observed = result.flake_suppression.test_ids if result.flake_suppression is not None else ()
    ids = observed or failing_ids_not_passed_over(result)
    return tuple(Check(CheckKind.TEST, None, test_id) for test_id in ids)


def _member_checks(result: VerifyResult) -> tuple[Check, ...]:
    return tuple(Check(CheckKind.RUN_ALL_MEMBER, None, member) for member in result.run_all_failed_members or ())


def _module_legs(units: tuple[VerifyUnit, ...]) -> Iterator[tuple[str, Leg, UnitOutcome]]:
    for unit in units:
        parsed = module_leg_of(unit.unit)
        if parsed is not None:
            yield parsed[0], parsed[1], unit.outcome


def _leg_checks(units: tuple[VerifyUnit, ...]) -> Iterator[Check]:
    for module, leg, outcome in _module_legs(units):
        if outcome is UnitOutcome.RAN_RED and leg in _CHECK_KIND_OF_LEG:
            yield Check(_CHECK_KIND_OF_LEG[leg], module, None)


def _blocker(
    result: VerifyResult, *, has_tests: bool, has_members: bool, scans_members: bool, legs: tuple[Check, ...],
) -> ScanBlocker | None:
    """Why *result*'s red cannot be scanned, first match; a global command's leg is a check the scan cannot run.

    One check the scan can run is enough, whatever else failed: a conviction
    rests on that check's own runs, and ``_complete`` keeps the rest uncleared.
    """
    if is_unscoped_gate_failure(result):
        return ScanBlocker.UNSCOPED_GATE
    if has_tests:
        return None
    if has_members:
        return None if scans_members else ScanBlocker.NO_MEMBER_COMMAND
    if not legs:
        return ScanBlocker.NO_CHECKS
    if _test_leg_red(result):
        return ScanBlocker.NO_IDS
    if all(check.module == GLOBAL_MODULE for check in legs):
        return ScanBlocker.GLOBAL_LEG
    return None


def _test_leg_red(result: VerifyResult) -> bool:
    return result.test_leg_failed or any(
        leg is Leg.TEST and outcome is UnitOutcome.RAN_RED
        for _, leg, outcome in _module_legs(result.units or ())
    )


def _complete(result: VerifyResult) -> bool:
    """Whether every module's test leg ran to a verdict; unrecorded units are never complete."""
    if result.units is None or _left_tests_unmeasured(result):
        return False
    test_modules = [module for module, leg, _ in _module_legs(result.units) if leg is Leg.TEST]
    if GLOBAL_MODULE in test_modules:
        return False
    reported = result.failing_test_ids_by_module or {}
    return all(
        module in reported
        for module, leg, outcome in _module_legs(result.units)
        if leg is Leg.TEST and outcome in RAN_OUTCOMES
    )


def _left_tests_unmeasured(result: VerifyResult) -> bool:
    """Whether the flake gate saw a session a worker death truncated, or a leg that reached no verdict."""
    observation = result.flake_suppression
    reason = observation.unconfirmable_reason if observation is not None else None
    if reason is None:
        return False
    return reason == _SESSION_TRUNCATED or reason.startswith(_LEG_WITHOUT_VERDICT_PREFIX)


class VerdictDeliveredTwice(RuntimeError):
    """A verify handed its sink a second verdict; one verify has exactly one."""


class VerdictCapture:
    """The ``VerdictSink`` of one dispatch: keeps the one verdict the verify hands it."""

    def __init__(self, request_id: str) -> None:
        self._request_id = request_id
        self._delivered: tuple[VerdictFacts, VerifyResult] | None = None

    def __call__(self, facts: VerdictFacts, result: VerifyResult) -> None:
        if self._delivered is not None:
            raise VerdictDeliveredTwice(
                f'request {self._request_id}: a verify delivered a second verdict '
                f'({facts.evidence.value} after {self._delivered[0].evidence.value})'
            )
        self._delivered = (facts, result)

    @property
    def delivered(self) -> tuple[VerdictFacts, VerifyResult] | None:
        return self._delivered

    def verdict_of(self, out: MergeOutcome | MainRedRelease | None, *, host: str) -> VerdictFacts | None:
        """The delivered facts; else SKIPPED for the low-disk skip *out*; else None (a release always delivered)."""
        if self._delivered is not None:
            return self._delivered[0]
        if isinstance(out, MergeOutcome) and out.verify_skipped:
            return skipped_facts(host=host)
        return None


class ChainBuildViolation(ValueError):
    """A chain build that merged none, or more than were reserved; the message names the counts."""


@dataclass(frozen=True)
class ChainBuild:
    """How many requests a dispatch reserved for its batch, how many its build merged, and why it stopped short.

    Both counts include the owner. ``truncated_reason`` is the build's, None
    when the build was whole or no chain was built.
    """

    reserved: int
    built: int
    truncated_reason: ChainTruncationReason | None

    def __post_init__(self) -> None:
        if not 1 <= self.built <= self.reserved:
            raise ChainBuildViolation(
                f'built_within_reserved: a build merges 1 to reserved requests '
                f'(reserved={self.reserved}, built={self.built})'
            )

    @classmethod
    def of(cls, plan: ChainPlan | None, chain: ChainResult | None) -> ChainBuild:
        """The build of a dispatch that reserved *plan* and built *chain*.

        A dispatch with no plan reserved what it built. A planned build that
        fell back to the adjacent verify built the owner alone, with no reason:
        the builder does not hand one back. A build beyond its plan raises.
        """
        built = 1 if chain is None else 1 + len(chain.links)
        return cls(
            reserved=built if plan is None else plan.depth, built=built,
            truncated_reason=None if chain is None else chain.truncated_reason,
        )

    def to_wire(self) -> dict[str, Any]:
        return {'reserved': self.reserved, 'built': self.built, 'truncated_reason': self.truncated_reason}

    @classmethod
    def from_wire(cls, data: object, at: str) -> ChainBuild:
        """The build ``to_wire`` wrote, read at *at*; ``MergeEvidenceDecodeError`` names a bad field."""
        row = wire.mapping(data, at)
        reason = wire.field(row, at, 'truncated_reason', str, optional=True)
        if reason is not None and reason not in CHAIN_TRUNCATION_REASONS:
            raise MergeEvidenceDecodeError(wire.path(at, 'truncated_reason'), reason, 'not a chain truncation reason')
        reserved, built = wire.field(row, at, 'reserved', int), wire.field(row, at, 'built', int)
        return wire.constructed(
            at, lambda: cls(reserved=reserved, built=built, truncated_reason=reason), ChainBuildViolation,
        )


def merge_observation_data(
    *,
    observation_id: str,
    request_id: str,
    merge_commit: str,
    tree: TestedTree | None,
    facts: VerdictFacts,
    rule_plan: RulePlan | None,
    chain_build: ChainBuild,
) -> dict[str, Any]:
    """The data of one ``merge_observation`` row: the verdict of *request_id*'s verify of *merge_commit*.

    *rule_plan* is the batch rule's plan for the dispatch, None when the rule was not asked.
    """
    return {
        'observation_id': observation_id,
        'request_id': request_id,
        'merge_commit': merge_commit,
        'tree': None if tree is None else tree.to_wire(),
        'facts': facts.to_event_data(),
        'rule_plan': None if rule_plan is None else rule_plan.to_wire(),
        'chain_build': chain_build.to_wire(),
    }


@dataclass(frozen=True)
class MergeObservationRecord:
    """A ``merge_observation`` row read back; ``rule_plan`` and ``chain_build`` are None on a row written before each was recorded."""

    observation_id: str
    request_id: str
    merge_commit: str
    tree: TestedTree | None
    facts: VerdictFacts
    rule_plan: RulePlan | None
    chain_build: ChainBuild | None


def read_merge_observation(data: object) -> MergeObservationRecord:
    """One ``merge_observation`` row, as ``merge_observation_data`` wrote it; ``MergeEvidenceDecodeError`` names a bad field."""
    row = wire.mapping(data, '')
    tree = wire.field(row, '', 'tree', dict, optional=True)
    plan = wire.field(row, '', 'rule_plan', dict, optional=True) if 'rule_plan' in row else None
    facts = wire.field(row, '', 'facts', dict)
    return MergeObservationRecord(
        observation_id=wire.field(row, '', 'observation_id', str),
        request_id=wire.field(row, '', 'request_id', str),
        merge_commit=wire.field(row, '', 'merge_commit', str),
        tree=None if tree is None else wire.nested('tree', lambda: TestedTree.from_wire(tree), TestedTreeViolation),
        facts=wire.nested('facts', lambda: VerdictFacts.from_event_data(facts), MergeEvidenceViolation),
        rule_plan=None if plan is None else RulePlan.from_wire(plan, 'rule_plan'),
        chain_build=ChainBuild.from_wire(row['chain_build'], 'chain_build') if 'chain_build' in row else None,
    )


def write_merge_observation(
    event_store: EventStore | None,
    *,
    task_id: str,
    request_id: str,
    merge_commit: str,
    tree: TestedTree | None,
    facts: VerdictFacts,
    rule_plan: RulePlan | None,
    chain_build: ChainBuild,
) -> str | None:
    """Write one ``merge_observation`` row keyed on *task_id*, the owner; its observation id, or None with no store."""
    if event_store is None:
        return None
    observation_id = uuid.uuid4().hex
    event_store.emit(
        EventType.merge_observation,
        task_id=task_id,
        data=merge_observation_data(
            observation_id=observation_id,
            request_id=request_id,
            merge_commit=merge_commit,
            tree=tree,
            facts=facts,
            rule_plan=rule_plan,
            chain_build=chain_build,
        ),
    )
    return observation_id
