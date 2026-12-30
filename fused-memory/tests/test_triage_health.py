"""The rollout's operational health from durable evidence (PRD write-triage-shadow §6), on records built in memory.

The subject is ``maintenance/triage_health.py::operational_health``: which
trials each fail-open count covers, and what the shares, the backlog maximum
and the latency deltas are taken over.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from itertools import count
from typing import Any

import pytest
from _triage_audit_fixtures import sha, shadow_verdict, trial_measures

from fused_memory.maintenance.triage_cohort import Arm, FailOpenCounts, OperationalHealth
from fused_memory.maintenance.triage_health import (
    HealthEvidence,
    operational_health,
    overdue_repairs,
)
from fused_memory.maintenance.triage_sweep_evidence import ProjectBacklog
from fused_memory.services.triage_evidence import (
    EvaluatedTrial,
    GapReason,
    Phase,
    PhaseChange,
    TransitionCause,
    TrialEvidence,
    TrialKey,
    TrialRecord,
    TrialState,
    WorkPriority,
    WorkState,
)
from fused_memory.services.triage_observation import (
    ObservedAction,
    ObservedCallerControl,
    ObservedFailOpenStage,
    ObservedOutcome,
)

PARENT = 'mem-parent-1'
STANDALONE = ObservedAction.STANDALONE
#: The epoch is armed mid-morning, so its first UTC day is a partial one.
ARMED = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
DAY = timedelta(days=1)
#: When each phase began; a history holds the phases up to the one it stands in.
BEGAN: Mapping[Phase, datetime] = {
    Phase.BASELINE: ARMED,
    Phase.SHADOW: ARMED + 8 * DAY,
    Phase.CANARY: ARMED + 24 * DAY,
    Phase.FULL: ARMED + 32 * DAY,
}
_ORDER = (Phase.OFF, *BEGAN)
#: The epoch version each phase's trials were offered under.
VERSIONS = {phase: version for version, phase in enumerate(BEGAN, start=1)}
TREATED_BUCKET, CONTROL_BUCKET = 0, 500
_SERIAL = count()


def history(phase: Phase) -> tuple[PhaseChange, ...]:
    """The transitions of an epoch standing in *phase*."""
    return tuple(
        PhaseChange(
            epoch_id='ep-1', version=VERSIONS[to], from_phase=_ORDER[VERSIONS[to] - 1], to_phase=to,
            cause=TransitionCause.ARMED if to is Phase.BASELINE else TransitionCause.PROMOTED,
            at=BEGAN[to], report_id=None,
        )
        for to in _ORDER[1:_ORDER.index(phase) + 1]
    )


def arm(record: TrialRecord) -> Arm:
    if record.phase_version == VERSIONS[Phase.FULL]:
        return Arm.TREATED
    if record.phase_version == VERSIONS[Phase.CANARY]:
        return Arm.TREATED if record.bucket == TREATED_BUCKET else Arm.CONTROL
    return Arm.SHADOW


def trial(
    phase: Phase = Phase.BASELINE,
    *,
    state: TrialState = TrialState.SETTLED,
    linked: bool = True,
    bucket: int = TREATED_BUCKET,
    settled_at: datetime | None = None,
    action: ObservedAction | None = None,
    measured: bool = True,
    **measures: Any,
) -> EvaluatedTrial:
    """One receipted amendment offered in *phase*; *linked* says whether its durable write links the parent."""
    key = f'wk-{next(_SERIAL)}'
    at = BEGAN[phase] + timedelta(hours=1) if settled_at is None else settled_at
    stored = state is TrialState.SETTLED
    record = TrialRecord(
        key=TrialKey(key, 1), epoch_id='ep-1', phase_version=VERSIONS[phase], write_op_id=f'op-{key}',
        project_id='dark_factory', bucket=bucket, priority=WorkPriority.BACKGROUND, state=state,
        work=WorkState.PENDING if action is None and stored else WorkState.DONE, offered_at=at, settled_at=at,
        stored_id=f'mem-{key}' if stored else None, parent_id=PARENT, parent_sha256=sha('parent'),
        child_sha256=sha(key), linked_parent_id=PARENT if stored and linked else None,
    )
    evidence = TrialEvidence(
        record=record,
        measures=trial_measures(**measures) if measured else None,
        verdict=None if action is None else shadow_verdict(action),
    )
    return EvaluatedTrial(evidence=evidence, pair=None)


def failed_open(phase: Phase = Phase.BASELINE, **fields: Any) -> EvaluatedTrial:
    return trial(phase, fail_open_stage=ObservedFailOpenStage.JUDGE, **fields)


def evidence(phase: Phase, trials: Sequence[EvaluatedTrial] = (), **fields: Any) -> HealthEvidence:
    """*trials* as an epoch standing in *phase* reads them two days in, with nothing else measured."""
    values: dict[str, Any] = {
        'phase': phase,
        'now': BEGAN[phase] + 2 * DAY,
        'history': history(phase),
        'settled': [t for t in trials if t.evidence.record.state is TrialState.SETTLED],
        'unlanded': [t for t in trials if t.evidence.record.state is not TrialState.SETTLED],
        'gaps': {},
        'backlog': None,
        'arm_of': arm,
        'health_window': timedelta(hours=24),
        **fields,
    }
    return HealthEvidence(**values)


def health(phase: Phase, trials: Sequence[EvaluatedTrial] = (), **fields: Any) -> OperationalHealth:
    return operational_health(evidence(phase, trials, **fields))


def counts(attempts: int, fail_opens: int) -> FailOpenCounts:
    return FailOpenCounts(attempts=attempts, fail_opens=fail_opens)


class TestWhatFailsOpen:
    @pytest.mark.parametrize(('made', 'expected'), [
        (trial(), 0),
        (failed_open(), 1),
        # The decision was an attach, but no parent was linked.
        (trial(linked=False), 1),
        (trial(state=TrialState.FAILED), 1),
        # Nothing was to be attached.
        (trial(linked=False, outcome=ObservedOutcome.STORED, canonical_id=None, source_id=None), 0),
        # Several stored ids: the store keeps no parent for it, so only the stage can say.
        (trial(state=TrialState.AMBIGUOUS), 0),
        (failed_open(state=TrialState.AMBIGUOUS), 1),
    ], ids=['attached', 'stage', 'attach-fell-back', 'failed-attach', 'standalone', 'ambiguous', 'ambiguous-stage'])
    def test_one_baseline_write(self, made: EvaluatedTrial, expected: int):
        assert health(Phase.BASELINE, [made]).fail_open == counts(1, expected)

    @pytest.mark.parametrize('state', [TrialState.SETTLED, TrialState.FAILED])
    def test_a_treated_separation_was_meant_to_link_nothing(self, state: TrialState):
        separated = trial(Phase.CANARY, linked=False, action=STANDALONE, state=state)
        lost = trial(Phase.CANARY, linked=False)
        control = trial(Phase.CANARY, linked=False, action=STANDALONE, bucket=CONTROL_BUCKET)

        measured = health(Phase.CANARY, [separated, lost, control])

        assert measured.fail_open == counts(2, 1)
        assert measured.control_fail_open == counts(1, 1)

    def test_a_caller_steered_write_is_no_attempt(self):
        steered = failed_open(caller_controls=frozenset({ObservedCallerControl.ALLOW_NEAR_DUPLICATE}))

        assert health(Phase.BASELINE, [steered, trial()]).fail_open == counts(1, 0)

    def test_a_write_with_no_measures_leaves_its_count_unknown(self):
        blind = trial(Phase.SHADOW, measured=False)

        measured = health(Phase.SHADOW, [trial(), blind, trial(Phase.SHADOW)])

        assert measured.fail_open is None
        assert measured.baseline_fail_open == counts(1, 0)


class TestWhichWritesEachCountCovers:
    #: Per phase, a different number of attempts and one fail-open.
    TRIALS = [
        *[trial() for _ in range(3)], failed_open(),
        *[trial(Phase.SHADOW) for _ in range(5)], failed_open(Phase.SHADOW),
        *[trial(Phase.CANARY) for _ in range(6)], failed_open(Phase.CANARY),
        *[trial(Phase.CANARY, bucket=CONTROL_BUCKET) for _ in range(7)],
        failed_open(Phase.CANARY, bucket=CONTROL_BUCKET),
    ]

    @pytest.mark.parametrize(('phase', 'window', 'control'), [
        (Phase.BASELINE, counts(4, 1), None),
        (Phase.SHADOW, counts(6, 1), None),
        (Phase.CANARY, counts(7, 1), counts(8, 1)),
    ])
    def test_a_phase_counts_its_own_writes_against_the_baselines(
        self, phase: Phase, window: FailOpenCounts, control: FailOpenCounts | None,
    ):
        measured = health(phase, self.TRIALS)

        assert measured.fail_open == window
        assert measured.baseline_fail_open == counts(4, 1)
        assert measured.control_fail_open == control

    def test_full_counts_the_treated_writes_of_the_trailing_window(self):
        now = BEGAN[Phase.FULL] + timedelta(hours=12)
        edge = now - timedelta(hours=24)

        measured = health(Phase.FULL, [
            *self.TRIALS,
            failed_open(Phase.FULL, settled_at=now),
            trial(Phase.CANARY, settled_at=edge + timedelta(seconds=1)),
            trial(Phase.CANARY, settled_at=edge),
            trial(Phase.CANARY, settled_at=now, bucket=CONTROL_BUCKET),
        ], now=now)

        assert measured.fail_open == counts(2, 1)
        assert measured.control_fail_open is None

    @pytest.mark.parametrize('phase', [Phase.BASELINE, Phase.FULL])
    def test_a_window_with_no_writes_is_measured_as_none_attempted(self, phase: Phase):
        assert health(phase).fail_open == counts(0, 0)


def backlog(**overdue: int) -> dict[str, ProjectBacklog]:
    return {
        name: ProjectBacklog(project_id=name, overdue_heals=n, last_sweep_finished_at=ARMED, sweep_overdue=n > 5)
        for name, n in overdue.items()
    }


class TestSharesAndBacklog:
    def test_coverage_is_the_verdicts_over_the_hashed_links_whose_work_ended(self):
        measured = health(Phase.SHADOW, [
            trial(Phase.SHADOW, action=ObservedAction.KEEP),
            trial(Phase.SHADOW, action=STANDALONE),
            trial(Phase.SHADOW),
            trial(Phase.SHADOW, action=ObservedAction.KEEP, linked=False),
            trial(Phase.SHADOW, action=ObservedAction.KEEP, caller_controls=frozenset({
                ObservedCallerControl.ALLOW_NEAR_DUPLICATE,
            })),
        ])

        assert (measured.eligible_pairs, measured.executed_pairs) == (2, 2)

    def test_reconciliation_charges_every_write_the_store_never_settled(self):
        measured = health(
            Phase.SHADOW, [trial(Phase.SHADOW), trial(Phase.SHADOW)],
            gaps={GapReason.MISSING_OFFER: 1, GapReason.RECEIPT_EXPIRED: 1, GapReason.SHED: 4},
        )

        assert (measured.journal_writes, measured.reconciled_writes) == (4, 2)

    def test_no_writes_measure_no_share(self):
        measured = health(Phase.SHADOW)

        assert (measured.eligible_pairs, measured.executed_pairs) == (None, None)
        assert (measured.journal_writes, measured.reconciled_writes) == (None, None)

    def test_the_backlog_is_summed_over_projects(self):
        found = backlog(dark_factory=2, reify=6)

        measured = health(Phase.SHADOW, backlog=found)

        assert measured.overdue_repair == overdue_repairs(found) == 8
        assert measured.sweep_overdue is True

    def test_an_unreadable_ledger_measures_neither(self):
        measured = health(Phase.SHADOW, backlog=None)

        assert (measured.overdue_repair, measured.sweep_overdue) == (None, None)
