"""What a merge gate measured, or why it could not, and what the gate then does.

A probe that could not answer returns ``Unmeasurable`` rather than a value that
reads as a clean pass. One table decides what each such arm means.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import ClassVar, Generic, Literal, Protocol, TypeAlias, TypeVar

from escalation.categories import EscalationCategory
from escalation.models import Escalation, Sentinel
from shared.run_events import EventType
from shared.storm_counter import StormCounter

from orchestrator.event_store import EventStore

logger = logging.getLogger('orchestrator.merge_lane')

T = TypeVar('T')

STDERR_TAIL_CHARS = 400
GATE_UNMEASURED_STORM_THRESHOLD = 5
GATE_UNMEASURED_STORM_WINDOW_SECS = 3600.0


class GateId(StrEnum):
    drop_guard = 'drop_guard'
    plan_files_touched = 'plan_files_touched'
    already_landed = 'already_landed'
    post_merge_equivalence = 'post_merge_equivalence'
    post_merge_pyright = 'post_merge_pyright'
    rebase_delta_overlap = 'rebase_delta_overlap'
    finalize = 'finalize'


class ProbeId(StrEnum):
    """One member per failed-measurement arm that decides a gate's answer; ``gate`` is that gate.

    A failure that only sends the gate on to another probe decides nothing, so it
    has no member: ``gates.py::_same_tree`` falls through to the overlap probes.
    """

    gate: GateId

    def __new__(cls, value: str, gate: GateId) -> ProbeId:
        member = str.__new__(cls, value)
        member._value_ = value
        member.gate = gate
        return member

    drop_guard_second_parent = 'drop_guard.second_parent', GateId.drop_guard
    drop_guard_merge_base = 'drop_guard.merge_base', GateId.drop_guard
    drop_guard_branch_diff = 'drop_guard.branch_diff', GateId.drop_guard
    drop_guard_deletion_diff = 'drop_guard.deletion_diff', GateId.drop_guard
    drop_guard_rename_pairs = 'drop_guard.rename_pairs', GateId.drop_guard
    drop_guard_delta_survival = 'drop_guard.delta_survival', GateId.drop_guard

    equivalence_rev_parse_head = 'equivalence.rev_parse_head', GateId.post_merge_equivalence
    equivalence_merge_base = 'equivalence.merge_base', GateId.post_merge_equivalence
    equivalence_branch_diff = 'equivalence.branch_diff', GateId.post_merge_equivalence
    equivalence_main_diff = 'equivalence.main_diff', GateId.post_merge_equivalence
    equivalence_rename_pairs = 'equivalence.rename_pairs', GateId.post_merge_equivalence
    equivalence_delta_survival = 'equivalence.delta_survival', GateId.post_merge_equivalence
    equivalence_scoped_diff = 'equivalence.scoped_diff', GateId.post_merge_equivalence

    finalize_second_parent = 'finalize.second_parent', GateId.finalize
    finalize_linearity = 'finalize.linearity', GateId.finalize

    pyright_infra = 'pyright.infra', GateId.post_merge_pyright
    pyright_timeout = 'pyright.timeout', GateId.post_merge_pyright

    overlap_rebased_from_missing = 'overlap.rebased_from_missing', GateId.rebase_delta_overlap
    overlap_rev_parse_head = 'overlap.rev_parse_head', GateId.rebase_delta_overlap
    overlap_merge_base = 'overlap.merge_base', GateId.rebase_delta_overlap
    overlap_branch_diff = 'overlap.branch_diff', GateId.rebase_delta_overlap
    overlap_onto_diff = 'overlap.onto_diff', GateId.rebase_delta_overlap

    already_landed_count = 'already_landed.count', GateId.already_landed
    already_landed_count_parse = 'already_landed.count_parse', GateId.already_landed
    already_landed_subject = 'already_landed.subject', GateId.already_landed
    already_landed_touched_set = 'already_landed.touched_set', GateId.already_landed
    already_landed_effect = 'already_landed.effect', GateId.already_landed
    already_landed_wrapper = 'already_landed.wrapper', GateId.already_landed

    plan_files_rev_parse_head = 'plan_files.rev_parse_head', GateId.plan_files_touched
    plan_files_touched_set = 'plan_files.touched_set', GateId.plan_files_touched
    plan_files_ls_tree = 'plan_files.ls_tree', GateId.plan_files_touched
    plan_files_tree_listing = 'plan_files.tree_listing', GateId.plan_files_touched
    plan_files_rename_pair = 'plan_files.rename_pair', GateId.plan_files_touched
    plan_files_history = 'plan_files.history', GateId.plan_files_touched
    plan_files_recheck_rev_parse_head = (
        'plan_files.recheck_rev_parse_head', GateId.plan_files_touched,
    )


@dataclass(frozen=True)
class Measured(Generic[T]):
    """Every git step the probe depends on answered; *value* may be a negative."""

    value: T
    measured: ClassVar[Literal[True]] = True
    unmeasured_gates: ClassVar[tuple[GateId, ...]] = ()


@dataclass(frozen=True)
class Unmeasurable:
    """A probe could not answer; ``rc`` is None when it raised instead of exiting.

    ``stderr`` may be passed whole: only its tail is kept.
    """

    probe: ProbeId
    reason: str
    rc: int | None
    stderr: str
    measured: ClassVar[Literal[False]] = False

    def __post_init__(self) -> None:
        object.__setattr__(self, 'stderr', self.stderr.strip()[-STDERR_TAIL_CHARS:])

    @property
    def unmeasured_gates(self) -> tuple[GateId, ...]:
        return (self.probe.gate,)


GateMeasurement: TypeAlias = Measured[T] | Unmeasurable


class OnUnmeasured(StrEnum):
    """What a gate does in place of an answer it could not measure."""

    pass_ = 'pass'  # no finding
    flag = 'flag'  # a finding, as if the probe had confirmed one
    recheck = 'recheck'  # the gate's own re-measure path


_PASS = frozenset({OnUnmeasured.pass_})
_FLAG = frozenset({OnUnmeasured.flag})
_RECHECK = frozenset({OnUnmeasured.recheck})
_PASS_OR_FLAG = _PASS | _FLAG

SUPPORTED: Mapping[ProbeId, frozenset[OnUnmeasured]] = MappingProxyType({
    ProbeId.drop_guard_second_parent: _PASS,
    ProbeId.drop_guard_merge_base: _PASS,
    ProbeId.drop_guard_branch_diff: _PASS,
    ProbeId.drop_guard_deletion_diff: _PASS,
    ProbeId.drop_guard_rename_pairs: _PASS,
    ProbeId.drop_guard_delta_survival: _FLAG,

    ProbeId.equivalence_rev_parse_head: _PASS,
    ProbeId.equivalence_merge_base: _PASS,
    ProbeId.equivalence_branch_diff: _PASS,
    ProbeId.equivalence_main_diff: _PASS,
    ProbeId.equivalence_rename_pairs: _PASS,
    ProbeId.equivalence_delta_survival: _FLAG,
    ProbeId.equivalence_scoped_diff: _PASS,

    ProbeId.finalize_second_parent: _PASS,
    ProbeId.finalize_linearity: _FLAG,

    ProbeId.pyright_infra: _PASS,
    ProbeId.pyright_timeout: _PASS,

    ProbeId.overlap_rebased_from_missing: _RECHECK,
    ProbeId.overlap_rev_parse_head: _RECHECK,
    ProbeId.overlap_merge_base: _RECHECK,
    ProbeId.overlap_branch_diff: _RECHECK,
    ProbeId.overlap_onto_diff: _RECHECK,

    ProbeId.already_landed_count: _PASS,
    ProbeId.already_landed_count_parse: _PASS,
    ProbeId.already_landed_subject: _PASS,
    ProbeId.already_landed_touched_set: _PASS,
    ProbeId.already_landed_effect: _PASS,
    ProbeId.already_landed_wrapper: _PASS,

    ProbeId.plan_files_rev_parse_head: _PASS,
    ProbeId.plan_files_touched_set: _PASS_OR_FLAG,
    ProbeId.plan_files_ls_tree: _FLAG,
    ProbeId.plan_files_tree_listing: _FLAG,
    ProbeId.plan_files_rename_pair: _FLAG,
    ProbeId.plan_files_history: _FLAG,
    ProbeId.plan_files_recheck_rev_parse_head: _FLAG,
})
"""The dispositions each probe's call site implements; widen a row only in the change that teaches the site."""


def validated_policy(
    policy: Mapping[ProbeId, OnUnmeasured],
) -> Mapping[ProbeId, OnUnmeasured]:
    """A read-only copy of *policy*, or ``ValueError`` naming every missing or unsupported row."""
    faults = [f'{probe} has no row' for probe in ProbeId if probe not in policy]
    for probe, disposition in policy.items():
        supported = SUPPORTED.get(probe, frozenset())
        if disposition not in supported:
            faults.append(
                f'{probe} cannot be {str(disposition)!r}: '
                f'its call site supports {sorted(map(str, supported))}'
            )
    if faults:
        raise ValueError(f'unmeasured-gate policy: {"; ".join(faults)}')
    return MappingProxyType(dict(policy))


UNMEASURED_POLICY: Mapping[ProbeId, OnUnmeasured] = validated_policy({
    ProbeId.drop_guard_second_parent: OnUnmeasured.pass_,
    ProbeId.drop_guard_merge_base: OnUnmeasured.pass_,
    ProbeId.drop_guard_branch_diff: OnUnmeasured.pass_,
    ProbeId.drop_guard_deletion_diff: OnUnmeasured.pass_,
    ProbeId.drop_guard_rename_pairs: OnUnmeasured.pass_,
    ProbeId.drop_guard_delta_survival: OnUnmeasured.flag,

    ProbeId.equivalence_rev_parse_head: OnUnmeasured.pass_,
    ProbeId.equivalence_merge_base: OnUnmeasured.pass_,
    ProbeId.equivalence_branch_diff: OnUnmeasured.pass_,
    ProbeId.equivalence_main_diff: OnUnmeasured.pass_,
    ProbeId.equivalence_rename_pairs: OnUnmeasured.pass_,
    ProbeId.equivalence_delta_survival: OnUnmeasured.flag,
    ProbeId.equivalence_scoped_diff: OnUnmeasured.pass_,

    ProbeId.finalize_second_parent: OnUnmeasured.pass_,
    ProbeId.finalize_linearity: OnUnmeasured.flag,

    ProbeId.pyright_infra: OnUnmeasured.pass_,
    ProbeId.pyright_timeout: OnUnmeasured.pass_,

    ProbeId.overlap_rebased_from_missing: OnUnmeasured.recheck,
    ProbeId.overlap_rev_parse_head: OnUnmeasured.recheck,
    ProbeId.overlap_merge_base: OnUnmeasured.recheck,
    ProbeId.overlap_branch_diff: OnUnmeasured.recheck,
    ProbeId.overlap_onto_diff: OnUnmeasured.recheck,

    ProbeId.already_landed_count: OnUnmeasured.pass_,
    ProbeId.already_landed_count_parse: OnUnmeasured.pass_,
    ProbeId.already_landed_subject: OnUnmeasured.pass_,
    ProbeId.already_landed_touched_set: OnUnmeasured.pass_,
    ProbeId.already_landed_effect: OnUnmeasured.pass_,
    ProbeId.already_landed_wrapper: OnUnmeasured.pass_,

    ProbeId.plan_files_rev_parse_head: OnUnmeasured.pass_,
    # Ruling S7-2, plans/review-all-s7-merge-lane-gates-placement-mechanisms-and-target-adapters-prd.md.
    ProbeId.plan_files_touched_set: OnUnmeasured.pass_,
    ProbeId.plan_files_ls_tree: OnUnmeasured.flag,
    ProbeId.plan_files_tree_listing: OnUnmeasured.flag,
    ProbeId.plan_files_rename_pair: OnUnmeasured.flag,
    ProbeId.plan_files_history: OnUnmeasured.flag,
    ProbeId.plan_files_recheck_rev_parse_head: OnUnmeasured.flag,
})
"""THE one place an unmeasured arm gets its meaning."""


class StormEscalationSink(Protocol):
    """The part of ``escalation.queue.EscalationQueue`` a storm is filed through."""

    def make_id(self, key: str) -> str: ...

    def has_open_l1(self, task_id: str, *, category: str | None = None) -> bool: ...

    def submit(self, escalation: Escalation) -> str: ...


def _storm_escalation(
    failed: Unmeasurable,
    *,
    escalation_id: str,
    sentinel: str,
    disposition: OnUnmeasured,
    window_count: int,
) -> Escalation:
    gate = failed.probe.gate
    window = f'{GATE_UNMEASURED_STORM_WINDOW_SECS:.0f}s'
    return Escalation(
        id=escalation_id,
        task_id=sentinel,
        agent_role='orchestrator-gate-measurement',
        severity='blocking',
        category=EscalationCategory.MERGE_GATE_UNMEASURED_STORM,
        summary=(
            f'Merge gate {gate} could not measure {window_count} times in the trailing {window} '
            f'(threshold {GATE_UNMEASURED_STORM_THRESHOLD})'
        ),
        detail=(
            f'Unmeasured results of gate {gate} in the trailing {window}: {window_count}; '
            f'more than {GATE_UNMEASURED_STORM_THRESHOLD} files this record.\n'
            f'Latest probe: {failed.probe}\n'
            f'Reason: {failed.reason}\n'
            f'Return code: {"none, the probe raised" if failed.rc is None else failed.rc}\n'
            f'Stderr tail: {failed.stderr}\n'
            f'Disposition taken: {disposition}\n'
            '\n'
            "This is a claim about the gate's measurement, not about any task. Every unmeasured "
            f'result is a {EventType.merge_gate_unmeasured} row in runs.db. No further L1 is '
            'filed for this gate while this one is open.'
        ),
        suggested_action=(
            'Check git health in project_root and the task worktrees (unresolvable refs, index '
            'locks, corrupt objects), then resolve this escalation.'
        ),
        level=1,
    )


class GateUnmeasuredReporter:
    """Turns each gate measurement into a value or a disposition, recording every one that failed."""

    def __init__(
        self,
        *,
        event_store: EventStore | None,
        escalations: StormEscalationSink | None,
        policy: Mapping[ProbeId, OnUnmeasured] = UNMEASURED_POLICY,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._event_store = event_store
        self._escalations = escalations
        self._policy = validated_policy(policy)
        self._storms = {gate: StormCounter(time_provider=clock) for gate in GateId}

    def settle(self, m: GateMeasurement[T], *, task_id: str | None) -> T | OnUnmeasured:
        """The measured value, or what the gate must do without one.  Never raises.

        Synchronous, so nothing on the event loop runs between counting a
        failure and acting on the count.
        """
        if isinstance(m, Measured):
            return m.value
        disposition = self._policy[m.probe]
        window_count = self._storms[m.probe.gate].observe(
            window_seconds=GATE_UNMEASURED_STORM_WINDOW_SECS,
        )
        self._emit(m, task_id=task_id, disposition=disposition, window_count=window_count)
        if window_count > GATE_UNMEASURED_STORM_THRESHOLD:
            self._file_storm(m, disposition=disposition, window_count=window_count)
        return disposition

    def _emit(
        self,
        failed: Unmeasurable,
        *,
        task_id: str | None,
        disposition: OnUnmeasured,
        window_count: int,
    ) -> None:
        if self._event_store is None:
            return
        try:
            self._event_store.emit(
                EventType.merge_gate_unmeasured,
                task_id=task_id,
                phase='merge',
                data={
                    'gate': failed.probe.gate,
                    'probe': failed.probe,
                    'reason': failed.reason,
                    'rc': failed.rc,
                    'stderr_tail': failed.stderr,
                    'disposition': disposition,
                    'window_count': window_count,
                },
            )
        except Exception:
            logger.warning(
                'merge gate: failed to record unmeasured probe %s', failed.probe, exc_info=True,
            )

    def _file_storm(
        self, failed: Unmeasurable, *, disposition: OnUnmeasured, window_count: int,
    ) -> None:
        """File one L1 for this gate's storm unless one is already open."""
        if self._escalations is None:
            return
        sentinel = f'{Sentinel.MERGE_GATE_UNMEASURED_STORM}{failed.probe.gate}'
        try:
            if self._escalations.has_open_l1(
                sentinel, category=EscalationCategory.MERGE_GATE_UNMEASURED_STORM,
            ):
                return
            self._escalations.submit(_storm_escalation(
                failed,
                escalation_id=self._escalations.make_id(sentinel),
                sentinel=sentinel,
                disposition=disposition,
                window_count=window_count,
            ))
        except Exception:
            logger.warning('merge gate: failed to file storm %s', sentinel, exc_info=True)


class GateSettler:
    """Settles one merge's gate measurements and remembers which gates could not measure.

    Test the settled value of a bool probe with ``is True``: every
    ``OnUnmeasured`` member is a non-empty string, so ``flag`` is truthy too.
    """

    def __init__(
        self,
        reporter: GateUnmeasuredReporter,
        *,
        task_id: str | None,
        unmeasured: Sequence[GateId] = (),
    ) -> None:
        self._reporter = reporter
        self._task_id = task_id
        self._unmeasured = dict.fromkeys(unmeasured)

    @property
    def unmeasured(self) -> tuple[GateId, ...]:
        """Each gate that could not measure, once, in first-failure order."""
        return tuple(self._unmeasured)

    def settle(self, m: GateMeasurement[T]) -> T | OnUnmeasured:
        """The measured value, or what the gate must do without one.  Never raises."""
        self._unmeasured |= dict.fromkeys(m.unmeasured_gates)
        return self._reporter.settle(m, task_id=self._task_id)
