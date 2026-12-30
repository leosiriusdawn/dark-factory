"""What a verify verdict attests: the identity of the plan it ran and the outcome
of each unit, as typed values and as event fields, and the ``workflow_verify``
row that records a branch verdict at its tip or the TipUnresolved reason it has none."""

from __future__ import annotations

import dataclasses
import hashlib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import Enum, StrEnum
from types import MappingProxyType
from typing import Any, Protocol

from orchestrator.config import ModuleConfig
from orchestrator.verify_cache.modes import CacheMode
from orchestrator.verify_categories import FailureCategory
from orchestrator.verify_selection import TaskSelectionRecord
from orchestrator.verify_spec_shared import canonical_json

#: Run keys that record why a run was planned, never what it executes.
_PROVENANCE_RUN_KEYS = frozenset({'reason', 'kept_by'})

#: The unit module of a run that had no ModuleConfig (the global commands).
GLOBAL_MODULE = '__global__'


class UnitTier(StrEnum):
    TREE = 'tree'
    MODULE = 'module'
    TEST = 'test'


class Leg(StrEnum):
    """One check of a module; the values are ``verify.py::CheckRun`` labels."""

    TEST = 'test'
    LINT = 'lint'
    TYPE = 'type'


#: The ``ModuleConfig`` field holding each leg's command.
COMMAND_FIELD_BY_LEG: Mapping[Leg, str] = MappingProxyType({
    Leg.TEST: 'test_command', Leg.LINT: 'lint_command', Leg.TYPE: 'type_check_command',
})
if set(COMMAND_FIELD_BY_LEG) != set(Leg):
    raise AssertionError(f'a Leg has no command field: {sorted(set(Leg) - set(COMMAND_FIELD_BY_LEG))}')


class UnitOutcome(StrEnum):
    RAN_GREEN = 'ran_green'
    RAN_RED = 'ran_red'
    CACHE_HIT = 'cache_hit'
    WOULD_HIT = 'would_hit'
    UNAVAILABLE = 'unavailable'


#: The outcomes whose unit verdict is green: every red is RAN_RED.
GREEN_OUTCOMES = frozenset({
    UnitOutcome.RAN_GREEN, UnitOutcome.CACHE_HIT, UnitOutcome.WOULD_HIT, UnitOutcome.UNAVAILABLE,
})
#: The outcomes of a unit that ran: every outcome but a replay (would_hit and unavailable ran green).
RAN_OUTCOMES = frozenset(UnitOutcome) - {UnitOutcome.CACHE_HIT}


class VerifySite(StrEnum):
    """Which site emitted a ``workflow_verify`` row, and what each reader makes of it.

    Pinned by orchestrator/tests/test_workflow_verify_site_readers.py:

    - merge_lane/disposition.py::classify_merge_failure_disposition (I5) ignores pre-merge
      reds: one never erases a branch green, and alone it confirms none.
    - merge_lane/completion.py::merge_completion_eligible: a current-run pre-merge green
      satisfies its passed-row half.
    - stranded_verified_green.py::last_verified_green_tip: a pre-merge green at the
      post-rebase tip becomes the latest green tip, and a red is skipped.
    - verify_checkpoint.py::green_checkpoint_at_tip: a pre-merge green lets a redispatch
      at that tip skip VERIFY.
    - A merge_request(verified_green=True) vouch is a green at the tip the server
      resolved, and every reader counts it.
    """

    IMPLEMENT = 'implement'
    PRE_MERGE = 'pre_merge'
    MCP_MERGE_REQUEST = 'mcp:merge_request'


class TipUnresolved(Enum):
    """Why a ``workflow_verify`` row has no tip."""

    HEAD_UNREADABLE = 'head_unreadable'
    NOT_CAPTURED = 'not_captured'
    BRANCH_UNRESOLVED = 'branch_unresolved'


def counts_as_branch_verdict(data: Mapping[str, Any]) -> bool:
    """False only for a pre-merge red: it was measured on main's tip after the rebase."""
    return not (data.get('site') == VerifySite.PRE_MERGE and not data.get('passed'))


@dataclass(frozen=True)
class PerTestHit:
    """One test of a module whose recorded green a replay served, or would have served."""

    nodeid: str
    evidence_event_id: int

    def to_dict(self) -> dict[str, Any]:
        return {'nodeid': self.nodeid, 'evidence_event_id': self.evidence_event_id}

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> PerTestHit:
        return cls(nodeid=d['nodeid'], evidence_event_id=d['evidence_event_id'])


@dataclass(frozen=True)
class PerTestTally:
    """How a module's test leg reached its verdict test by test: counts per outcome,
    each replayed test, and each would_hit test that ran red (a log-mode leak)."""

    cache_hit: int
    would_hit: int
    ran_green: int
    ran_red: int
    hits: tuple[PerTestHit, ...]
    leaks: tuple[PerTestHit, ...]

    def __post_init__(self) -> None:
        if len(self.hits) != self.cache_hit:
            raise ValueError(f'a per-test tally lists one hit per cache_hit: cache_hit={self.cache_hit}, hits={len(self.hits)}')
        if len(self.leaks) > self.ran_red:
            raise ValueError(f'every per-test leak is a ran_red test: leaks={len(self.leaks)}, ran_red={self.ran_red}')

    def to_dict(self) -> dict[str, Any]:
        return {
            'cache_hit': self.cache_hit,
            'would_hit': self.would_hit,
            'ran_green': self.ran_green,
            'ran_red': self.ran_red,
            'hits': [hit.to_dict() for hit in self.hits],
            'leaks': [leak.to_dict() for leak in self.leaks],
        }

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> PerTestTally:
        return cls(
            cache_hit=d['cache_hit'],
            would_hit=d['would_hit'],
            ran_green=d['ran_green'],
            ran_red=d['ran_red'],
            hits=tuple(PerTestHit.from_dict(hit) for hit in d['hits']),
            leaks=tuple(PerTestHit.from_dict(leak) for leak in d['leaks']),
        )


@dataclass(frozen=True)
class UnitFailure:
    """How a ran_red unit failed: its leg's failure category and cause hint."""

    category: FailureCategory
    cause_hint: str

    def to_dict(self) -> dict[str, Any]:
        return {'category': str(self.category), 'cause_hint': self.cause_hint}

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> UnitFailure:
        return cls(category=FailureCategory(d['category']), cause_hint=d['cause_hint'])


@dataclass(frozen=True)
class VerifyUnit:
    """One verified unit and how its verdict was reached; ``key`` is its cache key, when it has one.

    ran_red is every red. would_hit and unavailable imply the leg ran green.
    ``evidence_event_id`` is the replayed green (cache_hit), the green a replay
    would have served (would_hit), or, on ran_red, the green a log-mode replay
    would have wrongly served. ``tests`` is a module test leg's per-test tally,
    when some of its tests were decided one by one. ``failure`` is a ran_red
    unit's own failure signature, when it was recorded.
    """

    unit: str
    tier: UnitTier
    key: str | None
    outcome: UnitOutcome
    evidence_event_id: int | None = None
    reason: str | None = None
    tests: PerTestTally | None = None
    failure: UnitFailure | None = None

    def __post_init__(self) -> None:
        if self.failure is not None and self.outcome is not UnitOutcome.RAN_RED:
            raise ValueError(
                f'only a ran_red unit carries a failure: {self.unit} is {self.outcome}',
            )

    @property
    def would_have_leaked(self) -> bool:
        return self.outcome is UnitOutcome.RAN_RED and self.evidence_event_id is not None

    @property
    def replayed_through_tests(self) -> bool:
        return self.tests is not None and bool(self.tests.hits)

    def to_dict(self) -> dict[str, Any]:
        fields = {
            'unit': self.unit,
            'tier': str(self.tier),
            'key': self.key,
            'outcome': str(self.outcome),
            'evidence_event_id': self.evidence_event_id,
            'reason': self.reason,
        }
        if self.tests is not None:
            fields['tests'] = self.tests.to_dict()
        if self.failure is not None:
            fields['failure'] = self.failure.to_dict()
        return fields

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> VerifyUnit:
        tests = d.get('tests')
        failure = d.get('failure')
        return cls(**{
            **d,
            'tier': UnitTier(d['tier']),
            'outcome': UnitOutcome(d['outcome']),
            'tests': None if tests is None else PerTestTally.from_dict(tests),
            'failure': None if failure is None else UnitFailure.from_dict(failure),
        })


def module_leg_name(module_prefix: str | None, leg: str) -> str:
    """The unit name of one module leg, e.g. ``module:scripts:type``."""
    return f'module:{module_prefix or GLOBAL_MODULE}:{leg}'


def module_leg_of(unit_name: str) -> tuple[str, Leg] | None:
    """The module (GLOBAL_MODULE for the global commands) and leg of a ``module_leg_name``; None for any other name."""
    head, _, leg = unit_name.rpartition(':')
    kind, _, prefix = head.partition(':')
    if kind != 'module' or not prefix or leg not in {member.value for member in Leg}:
        return None
    return prefix, Leg(leg)


def per_test_unit_id(nodeid: str) -> str:
    """The unit name of one recorded test, by its repo nodeid."""
    return f'test:{nodeid}'


def red_module_legs(units: Iterable[VerifyUnit]) -> frozenset[str]:
    """The unit names of *units*' ran_red module legs."""
    return frozenset(
        unit.unit for unit in units if unit.tier is UnitTier.MODULE and unit.outcome is UnitOutcome.RAN_RED
    )


def red_modules(units: Iterable[VerifyUnit], prefixes: Iterable[str]) -> frozenset[str] | None:
    """The modules among *prefixes* with a ran_red module leg in *units*; None when none is red or a red module leg belongs to none of them."""
    red = red_module_legs(units)
    module_of = {module_leg_name(prefix, leg): prefix for prefix in prefixes for leg in Leg}
    if not red or not red <= module_of.keys():
        return None
    return frozenset(module_of[name] for name in red)


class LegCommands(Protocol):
    @property
    def test_command(self) -> str | None: ...
    @property
    def lint_command(self) -> str | None: ...
    @property
    def type_check_command(self) -> str | None: ...


def module_unit_ids(module_prefix: str | None, commands: LegCommands) -> tuple[str, ...]:
    """The unit of every leg of module *module_prefix* whose command *commands* sets."""
    return tuple(
        module_leg_name(module_prefix, leg) for leg, attr in COMMAND_FIELD_BY_LEG.items() if getattr(commands, attr)
    )


def without_legs(mc: ModuleConfig, legs: Iterable[Leg]) -> ModuleConfig | None:
    """*mc* minus the commands of *legs*; None when no command is left."""
    remaining = dataclasses.replace(mc, **{COMMAND_FIELD_BY_LEG[leg]: None for leg in legs})
    if not any(getattr(remaining, attr) for attr in COMMAND_FIELD_BY_LEG.values()):
        return None
    return remaining


def module_leg_unit(
    module_prefix: str | None, leg: str, rc: int, failure: UnitFailure | None = None,
) -> VerifyUnit:
    """The unit for one module leg that ran and exited *rc*, failing as *failure* said."""
    return VerifyUnit(
        unit=module_leg_name(module_prefix, leg),
        tier=UnitTier.MODULE,
        key=None,
        outcome=UnitOutcome.RAN_GREEN if rc == 0 else UnitOutcome.RAN_RED,
        failure=failure,
    )


def units_from_wire(units: Iterable[VerifyUnit | Mapping[str, Any]]) -> tuple[VerifyUnit, ...]:
    """*units* as records. ``verify_runner.py::result_from_dict`` rebuilds a
    VerifyResult generically, so its units arrive as plain dicts."""
    return tuple(unit if isinstance(unit, VerifyUnit) else VerifyUnit.from_dict(unit) for unit in units)


def plan_hash(plan: Mapping[str, Any] | None) -> str | None:
    """sha256 of the plan's rendered runs minus their provenance; None when no plan ran.

    Keys are denied rather than allowed, so a new execution-relevant run field
    can only make two hashes more distinct, never collide them.
    """
    if plan is None:
        return None
    runs = [_execution_spec(run) for run in plan['runs']]
    return hashlib.sha256(canonical_json(runs).encode()).hexdigest()


def run_spec_hash(run: Mapping[str, Any]) -> str:
    """sha256 of one rendered run minus its provenance, by the same deny-list as :func:`plan_hash`."""
    return hashlib.sha256(canonical_json(_execution_spec(run)).encode()).hexdigest()


def _execution_spec(run: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in run.items() if key not in _PROVENANCE_RUN_KEYS}


class TestUnitsEvidence(Protocol):
    """What a verify's test-unit sessions add up to, as its event's ``test_unit`` field
    (the record in verify_cache/units/verify_record.py)."""

    def event_fields(self) -> dict[str, Any]: ...


class VerifyEvidence(Protocol):
    @property
    def plan(self) -> Mapping[str, Any] | None: ...
    @property
    def cache_mode(self) -> CacheMode: ...
    @property
    def units(self) -> tuple[VerifyUnit, ...] | None: ...
    @property
    def run_key(self) -> str | None: ...
    @property
    def test_units(self) -> TestUnitsEvidence | None: ...


def test_unit_field(record: TestUnitsEvidence | None) -> dict[str, Any] | None:
    """A verify event's ``test_unit`` field; None for a verdict whose sessions were not recorded (a remote one)."""
    return None if record is None else record.event_fields()


def verify_event_fields(result: VerifyEvidence | None) -> dict[str, Any]:
    """The always-present slice of a verify event that *result* attests; all None without a verdict."""
    if result is None:
        return {'plan_hash': None, 'cache_mode': None, 'units': None, 'run_key': None, 'test_unit': None}
    return {
        'plan_hash': plan_hash(result.plan),
        'cache_mode': str(result.cache_mode),
        'units': None if result.units is None else [unit.to_dict() for unit in result.units],
        'run_key': result.run_key,
        'test_unit': test_unit_field(result.test_units),
    }


class TimedVerifyEvidence(VerifyEvidence, Protocol):
    """VerifyEvidence plus what only a workflow_verify row records: the run's own
    wall time and admission wait, and what it selected per test file."""

    @property
    def duration_secs(self) -> float: ...
    @property
    def slot_wait_secs(self) -> float | None: ...
    @property
    def task_selection(self) -> TaskSelectionRecord | None: ...


def workflow_verify_event_data(
    passed: bool,
    *,
    tip_sha: str | TipUnresolved,
    base_sha: str | None,
    branch: str,
    result: TimedVerifyEvidence | None,
    site: VerifySite,
    runner: str,
) -> dict[str, Any]:
    """The single constructor of a ``workflow_verify`` row's data, for every emitter."""
    unresolved = isinstance(tip_sha, TipUnresolved)
    if not unresolved and not tip_sha:
        raise ValueError(
            'a workflow_verify tip_sha is a commit sha or a TipUnresolved reason, never '
            f'empty: got tip_sha={tip_sha!r} for branch={branch!r} site={site}',
        )
    selection = None if result is None else result.task_selection
    return {
        'passed': passed,
        'tip_sha': None if unresolved else tip_sha,
        'tip_sha_unresolved': unresolved,
        'tip_sha_unresolved_reason': tip_sha.value if unresolved else None,
        'base_sha': base_sha,
        'branch': branch,
        'duration_ms': None if result is None else round(result.duration_secs * 1000),
        'slot_wait_secs': None if result is None else result.slot_wait_secs,
        'site': str(site),
        'runner': runner,
        'selection': None if selection is None else selection.to_dict(),
        **verify_event_fields(result),
    }
