"""What one call of the contagion guard decided, and the renderings of it.

The guard (orchestrator/src/orchestrator/verify.py::verify_failure_is_preexisting_on_main)
builds a :class:`MainProbeRecord` and hands it to a caller-supplied
:data:`MainProbeSink`; the caller wraps it in a :class:`MainProbeEvent`, whose
``event_data()`` is the runs.db ``main_probe`` payload and whose ``log_args()``
fill :data:`MAIN_PROBE_INFO_FORMAT`; ``audit_disagreement_data()`` is the payload
of the second row a disagreeing audit writes. What each field means, when the shadow
fields are measured and how to aggregate the rows is in OPERATIONS.md, "The
contagion guard's main_probe events".
"""

from __future__ import annotations

import hashlib
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Final, Literal

from shared.task_metadata import RetryLedger

from orchestrator.config import LOCAL_VERIFY_HOST_NAME
from orchestrator.task_verify_reds import FailingTests
from orchestrator.verify_categories import PREEXISTING_BREAK_SKIP_CATEGORIES
from orchestrator.verify_evidence import UnitOutcome, UnitTier, VerifyUnit, module_leg_of, plan_hash

if TYPE_CHECKING:
    from orchestrator.verify_command_resources import CommandResources

__all__ = [
    'MAIN_PROBE_INFO_FORMAT',
    'SKIP_PATHS',
    'AuditOutcome',
    'BaselineShadow',
    'ColdFill',
    'Corroboration',
    'CorroborationMatch',
    'FailingLeg',
    'MainProbeEvent',
    'MainProbeRecord',
    'MainProbeSink',
    'ProbeCallContext',
    'ProbeDecision',
    'ProbePath',
    'ProbeReason',
    'ProbeRun',
    'ProbeScope',
    'ProbeVerdict',
    'ProbedFailure',
    'StageTimes',
    'TipSeeded',
    'probe_cpu_secs',
    'skip_path',
]

MAIN_PROBE_INFO_FORMAT: Final = (
    'contagion_guard task=%s role=%s attempt=%d path=%s verdict=%s reason=%s main=%.10s cat=%s '
    'origin=%s probe_host=%s setup=%.1fs probe=%.1fs cold_fill=%s flake_gate=%.1fs '
    'corroborated=%s tip_seeded=%s audit=%s'
)

_NULL: Final = '-'


class ProbePath(StrEnum):
    SKIPPED_CATEGORY = 'skipped_category'
    SKIPPED_TIMED_OUT = 'skipped_timed_out'
    SKIPPED_NO_TESTS_RAN = 'skipped_no_tests_ran'
    SKIPPED_DISABLED = 'skipped_disabled'
    NO_MAIN_SHA = 'no_main_sha'
    PROBE_CACHE_HIT = 'probe_cache_hit'
    BASELINE_HIT = 'baseline_hit'
    BASELINE_COLD_FILL = 'baseline_cold_fill'
    BASELINE_UNATTRIBUTABLE_FALLTHROUGH = 'baseline_unattributable_fallthrough'
    LEGACY_PROBE = 'legacy_probe'
    UNIT_PROBE = 'unit_probe'
    WORKTREE_ERROR = 'worktree_error'
    ERROR = 'error'

    @property
    def is_skip(self) -> bool:
        return self in SKIP_PATHS


#: The paths on which the guard never ran: a call-site skip, or a failure the guard declines to probe.
SKIP_PATHS: Final = frozenset({
    ProbePath.SKIPPED_CATEGORY,
    ProbePath.SKIPPED_TIMED_OUT,
    ProbePath.SKIPPED_NO_TESTS_RAN,
    ProbePath.SKIPPED_DISABLED,
})


class ProbeVerdict(StrEnum):
    """inherited iff the guard returned True; failsafe iff it returned False without weighing evidence about main."""

    INHERITED = 'inherited'
    TASK_OWN = 'task_own'
    FAILSAFE = 'failsafe'


class ProbeReason(StrEnum):
    PROBE_PASSED = 'probe_passed'
    SIGNATURE_MISMATCH = 'signature_mismatch'
    SIGNATURE_MATCH = 'signature_match'
    FLAKE_DOWNGRADE_3597 = 'flake_downgrade_3597'
    MU_FORK_DOWNGRADE_3788 = 'mu_fork_downgrade_3788'
    ID_DIFF_ATTRIBUTABLE = 'id_diff_attributable'
    ID_DIFF_PREEXISTING = 'id_diff_preexisting'
    ID_DIFF_NO_FAILING_IDS = 'id_diff_no_failing_ids'
    #: Main's baseline run failed no new failing id, but each failed twice by itself on main (new_failures_on_main.py).
    ID_DIFF_FAILS_ALONE = 'id_diff_fails_alone'
    UNITS_REPRODUCED = 'units_reproduced'
    UNITS_NOT_REPRODUCED = 'units_not_reproduced'
    #: Main's gate pass proved every failing id green, so main was not probed (baseline_attribution.py).
    BASELINE_ATTRIBUTED = 'baseline_attributed'


class AuditOutcome(StrEnum):
    """What probing main said of a red the baseline had cleared as the task's own."""

    AGREED = 'agreed'
    DISAGREED = 'disagreed'
    INCONCLUSIVE = 'inconclusive'


_AUDIT_BY_VERDICT: Final = {
    ProbeVerdict.TASK_OWN: AuditOutcome.AGREED,
    ProbeVerdict.INHERITED: AuditOutcome.DISAGREED,
    ProbeVerdict.FAILSAFE: AuditOutcome.INCONCLUSIVE,
}


class CorroborationMatch(StrEnum):
    TEST_IDS = 'test_ids'
    CATEGORY_HINT = 'category_hint'


@dataclass(frozen=True)
class FailingLeg:
    module: str
    label: str


def _hint_digest(cause_hint: str | None) -> str:
    return hashlib.sha1(RetryLedger.normalize_cause_hint(cause_hint).encode()).hexdigest()[:16]


@dataclass(frozen=True)
class ProbedFailure:
    """The failing verify the guard was asked about."""

    category: str
    hint_digest: str
    legs: tuple[FailingLeg, ...]
    tests: FailingTests

    @property
    def failing_modules(self) -> tuple[str, ...]:
        return tuple(sorted({leg.module for leg in self.legs}))

    @classmethod
    def of(
        cls, category: str, cause_hint: str | None, units: Iterable[VerifyUnit] | None, failing_ids: Iterable[str],
    ) -> ProbedFailure:
        legs = set()
        for unit in units or ():
            decoded = module_leg_of(unit.unit)
            if unit.tier is UnitTier.MODULE and unit.outcome is UnitOutcome.RAN_RED and decoded is not None:
                legs.add(FailingLeg(decoded[0], decoded[1].value))
        return cls(
            category=category,
            hint_digest=_hint_digest(cause_hint),
            legs=tuple(sorted(legs, key=lambda leg: (leg.module, leg.label))),
            tests=FailingTests.of(failing_ids),
        )


@dataclass(frozen=True)
class ProbeScope:
    modules: tuple[str, ...]
    test_scope_kinds: tuple[str, ...]
    plan_hash: str | None

    @classmethod
    def of(cls, plans: Sequence[Mapping[str, Any] | None], modules: Iterable[str]) -> ProbeScope:
        runs = [run for plan in plans if plan is not None for run in plan['runs']]
        whole = bool(plans) and all(plan is not None for plan in plans)
        return cls(
            modules=tuple(sorted(set(modules))),
            test_scope_kinds=tuple(sorted({str(run['scope_kind']) for run in runs if run.get('scope_kind')})),
            plan_hash=plan_hash({'runs': runs}) if whole else None,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            'modules': list(self.modules),
            'test_scope_kinds': list(self.test_scope_kinds),
            'plan_hash': self.plan_hash,
        }


@dataclass(frozen=True)
class StageTimes:
    setup_secs: float
    probe_secs: float
    teardown_secs: float


@dataclass(frozen=True)
class ProbeRun:
    """One verify the guard ran on a main worktree."""

    host: str
    times: StageTimes | None
    cpu_secs: float | None
    scope: ProbeScope | None


@dataclass(frozen=True)
class ColdFill:
    """A main baseline the guard had to compute: the modules it ran and how long it took."""

    modules: tuple[str, ...]
    secs: float


@dataclass(frozen=True)
class ProbeDecision:
    path: ProbePath
    verdict: ProbeVerdict
    reason: ProbeReason | None = None
    probe: ProbeRun | None = None
    cold_fill: ColdFill | None = None
    flake_gate_secs: float | None = None
    cache_entry_age_secs: float | None = None
    #: Repo-relative test ids main failed twice: in the probe's run and again in its confirm gate's isolated
    #: re-run, as that re-run named them, or in two runs of the test by itself. Only an inherited decision
    #: carries any. Not part of the event row.
    failed_twice_on_main: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        if self.failed_twice_on_main and not self.inherited:
            raise ValueError(
                'a probe decision carries ids main failed twice only when inherited: '
                f'verdict={self.verdict.value}, failed_twice_on_main={sorted(self.failed_twice_on_main)!r}',
            )

    @property
    def inherited(self) -> bool:
        return self.verdict is ProbeVerdict.INHERITED

    @property
    def probe_host(self) -> str | None:
        if self.probe is not None:
            return self.probe.host
        if self.cold_fill is not None or self.flake_gate_secs is not None:
            return LOCAL_VERIFY_HOST_NAME
        return None


@dataclass(frozen=True)
class TipSeeded:
    """Was main's tip in the baseline cache at guard entry, and how old was its entry."""

    seeded: bool
    entry_age_secs: float | None


@dataclass(frozen=True)
class BaselineShadow:
    """Would an id diff against the cached baseline, at guard entry, have called the failure inherited."""

    wholly: bool
    mapped_root_to_module: bool


@dataclass(frozen=True)
class Corroboration:
    """Did another task fail alike within each window before this call."""

    within_6h: bool
    within_24h: bool
    within_72h: bool
    match: CorroborationMatch

    def render(self) -> str:
        flags = '/'.join('y' if hit else 'n' for hit in (self.within_6h, self.within_24h, self.within_72h))
        return f'{flags}:{self.match.value}'


@dataclass(frozen=True)
class MainProbeRecord:
    """The guard's half of a ``main_probe`` event."""

    failure: ProbedFailure
    decision: ProbeDecision
    main_sha: str | None = None
    duration_secs: float = 0.0
    tip_seeded: TipSeeded | None = None
    ids_wholly_in_baseline: BaselineShadow | None = None
    #: The baseline had cleared this red, and *decision* is the probe that ran to check it.
    audited: bool = False

    def __post_init__(self) -> None:
        path, verdict, reason = self.decision.path, self.decision.verdict, self.decision.reason
        reasonless = verdict is ProbeVerdict.FAILSAFE or path is ProbePath.PROBE_CACHE_HIT
        if reasonless != (reason is None):
            raise ValueError(
                'reason is None exactly when the verdict is failsafe or the path is probe_cache_hit, '
                f'got path={path.value} verdict={verdict.value} reason={reason}',
            )
        if path.is_skip and verdict is not ProbeVerdict.FAILSAFE:
            raise ValueError(f'a skipped path is failsafe, got path={path.value} verdict={verdict.value} reason={reason}')
        if self.audited and (path.is_skip or reason is ProbeReason.BASELINE_ATTRIBUTED):
            raise ValueError(f'only a probe of main audits a baseline answer, got path={path.value} reason={reason}')

    @property
    def audit(self) -> AuditOutcome | None:
        return _AUDIT_BY_VERDICT[self.decision.verdict] if self.audited else None

    @classmethod
    def skipped(cls, failure: ProbedFailure, path: ProbePath) -> MainProbeRecord:
        return cls(failure, ProbeDecision(path, ProbeVerdict.FAILSAFE))


MainProbeSink = Callable[[MainProbeRecord], Awaitable[None]]


@dataclass(frozen=True)
class ProbeCallContext:
    """Who called the guard, for which attempt, about a verify run where."""

    task_id: str
    role: Literal['task', 'merge']
    attempt: int
    origin_host: str | None

    @classmethod
    def task(cls, task_id: str, attempt: int, origin_host: str | None) -> ProbeCallContext:
        return cls(task_id, 'task', attempt, origin_host)

    @classmethod
    def merge(cls, task_id: str, generation: int, origin_is_local: bool) -> ProbeCallContext:
        return cls(task_id, 'merge', generation, 'local' if origin_is_local else 'remote')


def _or_null(value: object) -> object:
    return _NULL if value is None or value == '' else value


@dataclass(frozen=True)
class MainProbeEvent:
    """A guard record plus the facts only its caller measures; the single home of every rendering."""

    context: ProbeCallContext
    record: MainProbeRecord
    main_tip_age_secs: float | None = None
    failing_files_all_task_added: bool | None = None
    corroborated: Corroboration | None = None

    @property
    def duration_ms(self) -> int:
        return round(self.record.duration_secs * 1000)

    def event_data(self) -> dict[str, Any]:
        record, decision, failure = self.record, self.record.decision, self.record.failure
        probe = decision.probe
        times = probe.times if probe is not None else None
        cold_fill = decision.cold_fill
        tip_seeded, baseline, corroborated = record.tip_seeded, record.ids_wholly_in_baseline, self.corroborated
        return {
            'attempt': self.context.attempt,
            'origin_host': self.context.origin_host,
            'probe_host': decision.probe_host,
            'main_sha': record.main_sha,
            'main_tip_age_secs': self.main_tip_age_secs,
            'category': failure.category,
            'hint_digest': failure.hint_digest,
            'failing_modules': list(failure.failing_modules),
            'failing_legs': [{'module': leg.module, 'label': leg.label} for leg in failure.legs],
            'n_failing_ids': failure.tests.count,
            'failing_ids': list(failure.tests.ids),
            'path': decision.path.value,
            'verdict': decision.verdict.value,
            'reason': None if decision.reason is None else decision.reason.value,
            'worktree_setup_secs': None if times is None else times.setup_secs,
            'probe_wall_secs': None if times is None else times.probe_secs,
            'teardown_secs': None if times is None else times.teardown_secs,
            'probe_cpu_secs': None if probe is None else probe.cpu_secs,
            'probe_scope': None if probe is None or probe.scope is None else probe.scope.to_dict(),
            'cold_fill_modules': [] if cold_fill is None else list(cold_fill.modules),
            'cold_fill_secs': None if cold_fill is None else cold_fill.secs,
            'flake_gate_secs': decision.flake_gate_secs,
            'cache_entry_age_secs': decision.cache_entry_age_secs,
            'audit': None if record.audit is None else record.audit.value,
            'shadow': {
                'corroborated': None if corroborated is None else {
                    '6h': corroborated.within_6h,
                    '24h': corroborated.within_24h,
                    '72h': corroborated.within_72h,
                    'match': corroborated.match.value,
                },
                'tip_seeded': None if tip_seeded is None else {
                    'seeded': tip_seeded.seeded, 'entry_age_secs': tip_seeded.entry_age_secs,
                },
                'ids_wholly_in_baseline': None if baseline is None else {
                    'wholly': baseline.wholly, 'mapped_root_to_module': baseline.mapped_root_to_module,
                },
                'failing_files_all_task_added': self.failing_files_all_task_added,
            },
        }

    def audit_disagreement_data(self) -> dict[str, Any]:
        """The ``main_probe_audit_disagreement`` payload: which red, at which tip, and what the probe answered."""
        whole = self.event_data()
        return {key: whole[key] for key in ('attempt', 'main_sha', 'path', 'reason', 'n_failing_ids', 'failing_ids')}

    def log_args(self) -> tuple[object, ...]:
        """The arguments of :data:`MAIN_PROBE_INFO_FORMAT`: a null %s renders '-', a null %.1f renders 0.0."""
        record, decision = self.record, self.record.decision
        times = decision.probe.times if decision.probe is not None else None
        cold_fill = decision.cold_fill
        return (
            self.context.task_id,
            self.context.role,
            self.context.attempt,
            decision.path.value,
            decision.verdict.value,
            _NULL if decision.reason is None else decision.reason.value,
            _or_null(record.main_sha),
            _or_null(record.failure.category),
            _or_null(self.context.origin_host),
            _or_null(decision.probe_host),
            0.0 if times is None else times.setup_secs,
            0.0 if times is None else times.probe_secs,
            _NULL if cold_fill is None else f'{cold_fill.secs:.1f}s',
            decision.flake_gate_secs or 0.0,
            _NULL if self.corroborated is None else self.corroborated.render(),
            _NULL if record.tip_seeded is None else str(record.tip_seeded.seeded),
            _NULL if record.audit is None else record.audit.value,
        )


def skip_path(*, enabled: bool, timed_out: bool, category: str) -> ProbePath | None:
    """The call-site skip the task workflow takes before calling the guard, or None when it calls it."""
    if not enabled:
        return ProbePath.SKIPPED_DISABLED
    if timed_out:
        return ProbePath.SKIPPED_TIMED_OUT
    if category in PREEXISTING_BREAK_SKIP_CATEGORIES:
        return ProbePath.SKIPPED_CATEGORY
    return None


def probe_cpu_secs(groups: Iterable[Iterable[CommandResources] | None]) -> float | None:
    """The cgroup CPU seconds of every command in *groups*; None when none was recorded or any was unmeasured."""
    total_usec = 0
    seen = False
    for group in groups:
        if group is None:
            return None
        for record in group:
            if record.cpu_usec is None:
                return None
            total_usec += record.cpu_usec
            seen = True
    return total_usec / 1e6 if seen else None
