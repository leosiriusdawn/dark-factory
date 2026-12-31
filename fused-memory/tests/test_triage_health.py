"""The rollout's operational health from durable evidence (PRD write-triage-shadow §6), on records built in memory.

The subject is ``maintenance/triage_health.py::operational_health``: which
trials each fail-open count covers, and what the shares, the backlog maximum
and the latency deltas are taken over.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from itertools import count
from typing import Any

import pytest
from _triage_audit_fixtures import sha, shadow_verdict, trial_measures

from fused_memory.maintenance.triage_cohort import Arm, FailOpenCounts, OperationalHealth
from fused_memory.maintenance.triage_health import (
    MIN_P95_SAMPLES,
    HealthEvidence,
    LatencyValues,
    Window,
    baseline_window,
    decision_window,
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
            gaps={
                GapReason.MISSING_OFFER: 1, GapReason.RECEIPT_EXPIRED: 1, GapReason.SHED: 4,
                GapReason.OUT_OF_SCOPE: 5,
            },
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


def sampled(*days: int, overdue: int = 1) -> dict[date, int]:
    """*overdue* on each day, counted from the arm's own (0), except that day 2 saw one more."""
    return {(ARMED + n * DAY).date(): overdue + (n == 2) for n in days}


class TestBaselineBacklogMaximum:
    #: Days 1 to 6 are complete by the seventh midnight after the arm.
    NOW = ARMED + 6 * DAY + timedelta(hours=16)

    def test_it_is_the_largest_day_of_the_baseline(self):
        assert health(Phase.BASELINE, now=self.NOW, overdue_days=sampled(*range(8))).baseline_overdue_repair_max == 2

    def test_the_partial_days_count_but_are_not_required(self):
        first, last = sampled(0, overdue=9), sampled(7, overdue=9)

        for partial in (first, last):
            measured = health(Phase.BASELINE, now=self.NOW, overdue_days={**sampled(*range(1, 7)), **partial})
            assert measured.baseline_overdue_repair_max == 9
        assert health(Phase.BASELINE, now=self.NOW, overdue_days=sampled(*range(1, 7))).baseline_overdue_repair_max == 2

    @pytest.mark.parametrize('missed', [1, 3, 6])
    def test_a_complete_day_nobody_sampled_leaves_it_unknown(self, missed: int):
        days = sampled(*(n for n in range(8) if n != missed))

        assert health(Phase.BASELINE, now=self.NOW, overdue_days=days).baseline_overdue_repair_max is None

    def test_nothing_sampled_is_unknown_even_before_a_day_is_complete(self):
        assert health(Phase.BASELINE, now=ARMED + timedelta(hours=1)).baseline_overdue_repair_max is None

    def test_after_the_promotion_it_stays_the_baselines(self):
        baseline = sampled(*range(9))

        assert health(Phase.SHADOW, overdue_days=baseline).baseline_overdue_repair_max == 2
        assert health(Phase.SHADOW, overdue_days={**baseline, **sampled(9, overdue=50)}).baseline_overdue_repair_max == 2


def ascending(first: int, n: int = MIN_P95_SAMPLES) -> tuple[float, ...]:
    return tuple(float(first + i) for i in range(n))


class TestAddLatency:
    def test_it_is_the_shadows_p95_over_the_baselines(self):
        measured = health(Phase.SHADOW, latencies=LatencyValues(adds=ascending(101), baseline_adds=ascending(1)))

        assert measured.add_p95_extra_ms == 100.0
        assert (measured.add_samples, measured.baseline_add_samples) == (20, 20)

    def test_a_faster_shadow_is_a_negative_extra(self):
        measured = health(Phase.SHADOW, latencies=LatencyValues(adds=ascending(1), baseline_adds=ascending(11)))

        assert measured.add_p95_extra_ms == -10.0

    @pytest.mark.parametrize('phase', [Phase.BASELINE, Phase.CANARY, Phase.FULL])
    def test_only_the_shadow_has_one(self, phase: Phase):
        measured = health(phase, latencies=LatencyValues(adds=ascending(101), baseline_adds=ascending(1)))

        assert measured.add_p95_extra_ms is None

    @pytest.mark.parametrize('short', ['adds', 'baseline_adds'])
    def test_a_window_with_too_few_samples_has_no_p95(self, short: str):
        values = {'adds': ascending(101), 'baseline_adds': ascending(1), short: ascending(1, MIN_P95_SAMPLES - 1)}

        assert health(Phase.SHADOW, latencies=LatencyValues(**values)).add_p95_extra_ms is None


class TestDecoratedReadLatency:
    def test_it_is_the_p95_over_every_reply(self):
        latencies = LatencyValues(plain_reads=ascending(2, 19), noted_reads=(1.0,))

        measured = health(Phase.CANARY, latencies=latencies)

        assert measured.decorated_read_extra_p95_ms == 19.0
        assert (measured.decorated_reads, measured.noted_reads) == (20, 1)

    def test_many_plain_lookups_cannot_hide_slow_noted_ones(self):
        fast, slow = (1.0,) * 5000, ascending(200)

        assert health(
            Phase.CANARY, latencies=LatencyValues(plain_reads=fast, noted_reads=slow),
        ).decorated_read_extra_p95_ms == 218.0
        assert health(
            Phase.CANARY, latencies=LatencyValues(plain_reads=fast, noted_reads=slow[1:]),
        ).decorated_read_extra_p95_ms == 1.0

    def test_too_few_replies_measure_nothing(self):
        measured = health(Phase.CANARY, latencies=LatencyValues(plain_reads=ascending(1, 19)))

        assert measured.decorated_read_extra_p95_ms is None
        assert measured.as_record()['decorated_reads'] == 19


class TestWindows:
    def test_the_baseline_window_ends_where_the_shadow_begins(self):
        now = BEGAN[Phase.CANARY] + DAY

        assert baseline_window(history(Phase.CANARY), now) == Window(ARMED, BEGAN[Phase.SHADOW])

    def test_an_unfinished_baseline_runs_to_now_included(self):
        now = ARMED + DAY

        assert baseline_window(history(Phase.BASELINE), now) == Window(ARMED, now + timedelta.resolution)

    @pytest.mark.parametrize('phase', [Phase.BASELINE, Phase.SHADOW, Phase.CANARY])
    def test_a_phase_is_judged_from_its_start(self, phase: Phase):
        now = BEGAN[phase] + 3 * DAY

        found = decision_window(phase, history(phase), now, health_window=DAY)

        assert found == Window(BEGAN[phase], now + timedelta.resolution)

    def test_full_is_judged_on_its_trailing_window(self):
        now = BEGAN[Phase.FULL] + 3 * DAY

        found = decision_window(Phase.FULL, history(Phase.FULL), now, health_window=DAY)

        assert found == Window(now - DAY, now + timedelta.resolution)
