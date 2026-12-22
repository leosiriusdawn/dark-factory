"""Synthetic cohorts for the rollout-gate suites (PRD plans/write-triage-shadow-prd.md §§4–6, leaf ζ).

Builds ``maintenance/triage_cohort.py`` inputs from counts alone: a
:class:`CohortSpec` names W, L, the sweep's split of M, the candidate's
separations and both readers' verdicts, and :func:`build_ops` lays them out as
ops with one distinct parent each, settled evenly across a window.
:func:`with_live_evidence` adds the operational evidence a live epoch would
carry; without it a cohort is as historical as the PRD's replays.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from fused_memory.maintenance.link_heal import Verdict
from fused_memory.maintenance.triage_audit import AuditRefusal
from fused_memory.maintenance.triage_cohort import (
    Arm,
    CohortOp,
    Component,
    FailOpenCounts,
    OperationalHealth,
    ReaderAnswers,
    RolloutInputs,
    WriteCost,
)
from fused_memory.maintenance.triage_readers import Clutter, ReaderId
from fused_memory.maintenance.triage_sweep_evidence import SweepRating
from fused_memory.services.triage_evidence import Phase
from fused_memory.services.triage_observation import ObservedAction

PROJECT = 'dark_factory'
#: A phase start at UTC midnight, so complete day k ends at START + k days.
START = datetime(2026, 12, 1, tzinfo=UTC)
DAY = timedelta(days=1)
#: The end of complete day 14, the earliest shadow cut.
CUT_14 = START + 14 * DAY
#: When the day-14 cut becomes evaluable: after the 48 h sweep allowance.
READY_14 = CUT_14 + timedelta(hours=49)
#: Past the day-14 cut's 72 h evidence grace.
EXPIRED_14 = CUT_14 + timedelta(hours=48 + 72 + 1)


@dataclass(frozen=True)
class CohortSpec:
    """A cohort by its counts; every count is of distinct ops with distinct parents."""

    writes: int
    linked: int
    matched_wrong: int
    matched_useful: int
    #: Separations inside M, by the sweep's rating, and how many of each carry a preview.
    vetoed_wrong: int
    vetoed_useful: int
    preview_wrong: int = 0
    preview_useful: int = 0
    #: Separations of linked but undecisive links, and how many carry a preview.
    outside_changes: int = 0
    outside_previews: int = 0
    #: (Opus, Astra): wrong links avoided and useful links lost; the rest answer UNCLEAR.
    avoided: tuple[int, int] = (0, 0)
    lost: tuple[int, int] = (0, 0)
    #: (Opus, Astra): previews judged distracting; the rest USEFUL.
    distracting: tuple[int, int] = (0, 0)
    project: str = PROJECT
    arm: Arm = Arm.SHADOW


def _changes(spec: CohortSpec) -> list[tuple[SweepRating, bool]]:
    """Every separation as (sweep rating, preview), in-M first."""
    return (
        [(SweepRating.WRONG, True)] * spec.preview_wrong
        + [(SweepRating.WRONG, False)] * (spec.vetoed_wrong - spec.preview_wrong)
        + [(SweepRating.USEFUL, True)] * spec.preview_useful
        + [(SweepRating.USEFUL, False)] * (spec.vetoed_useful - spec.preview_useful)
        + [(SweepRating.UNCLEAR, True)] * spec.outside_previews
        + [(SweepRating.UNCLEAR, False)] * (spec.outside_changes - spec.outside_previews)
    )


def _readers(index: int, spec: CohortSpec, preview_index: int | None) -> dict[ReaderId, ReaderAnswers]:
    answers: dict[ReaderId, ReaderAnswers] = {}
    for slot, reader in enumerate((ReaderId.OPUS, ReaderId.ASTRA)):
        if index < spec.avoided[slot]:
            membership = Verdict.RELATED
        elif index < spec.avoided[slot] + spec.lost[slot]:
            membership = Verdict.SAME
        else:
            membership = Verdict.UNCLEAR
        clutter = None
        if preview_index is not None:
            clutter = Clutter.DISTRACTING if preview_index < spec.distracting[slot] else Clutter.USEFUL
        answers[reader] = ReaderAnswers(membership=membership, clutter=clutter)
    return answers


def build_ops(
    spec: CohortSpec, *, start: datetime = START, span: timedelta = 14 * DAY, prefix: str = 'op',
) -> list[CohortOp]:
    """*spec* as ops: separations first, then kept matched links, undecisive links and standalones."""
    changes = _changes(spec)
    kept_wrong = spec.matched_wrong - spec.vetoed_wrong
    kept_useful = spec.matched_useful - spec.vetoed_useful
    kept_undecisive = spec.linked - spec.matched_wrong - spec.matched_useful - spec.outside_changes
    standalones = spec.writes - spec.linked
    for name, count in (('kept_wrong', kept_wrong), ('kept_useful', kept_useful),
                        ('kept_undecisive', kept_undecisive), ('standalones', standalones)):
        assert count >= 0, f'{name}={count} for {spec}'
    rows: list[tuple[SweepRating | None, ObservedAction | None]] = [
        (rating, ObservedAction.STANDALONE_WITH_PREVIEW if preview else ObservedAction.STANDALONE)
        for rating, preview in changes
    ]
    rows += [(SweepRating.WRONG, ObservedAction.KEEP)] * kept_wrong
    rows += [(SweepRating.USEFUL, ObservedAction.KEEP)] * kept_useful
    rows += [(SweepRating.UNCLEAR, ObservedAction.KEEP)] * kept_undecisive
    rows += [(None, None)] * standalones
    step = span / max(len(rows), 1)
    ops: list[CohortOp] = []
    preview_index = 0
    for index, (rating, action) in enumerate(rows):
        op_id = f'{prefix}-{spec.project}-{index:05d}'
        changed = index < len(changes)
        readers = {}
        if changed:
            preview = action is ObservedAction.STANDALONE_WITH_PREVIEW
            readers = _readers(index, spec, preview_index if preview else None)
            preview_index += int(preview)
        ops.append(CohortOp(
            op_id=op_id,
            project_id=spec.project,
            settled_at=start + step * index,
            arm=spec.arm,
            parent_id=None if rating is None else f'parent-{op_id}',
            sweep=None if spec.arm is Arm.TREATED and changed else rating,
            action=action,
            readers=readers,
        ))
    return ops


def with_live_evidence(ops: Sequence[CohortOp], *, seconds: float = 1.0, spend: float = 0.005) -> list[CohortOp]:
    """*ops* with every measurement a healthy live epoch carries."""
    return [
        dataclasses.replace(
            op,
            cost=WriteCost(judge_seconds=seconds, extra_seconds=0.0, spend_usd=spend, spend_is_bound=False),
            duplicate=False if op.changed else None,
            near_duplicate=False if op.changed else None,
            delivered=True if op.changed and op.arm is Arm.TREATED else None,
        )
        for op in ops
    ]


HEALTHY = OperationalHealth(
    fail_open=FailOpenCounts(attempts=1000, fail_opens=10),
    baseline_fail_open=FailOpenCounts(attempts=1000, fail_opens=10),
    eligible_pairs=1000,
    executed_pairs=1000,
    journal_writes=1000,
    reconciled_writes=1000,
    overdue_repair=0,
    baseline_overdue_repair_max=0,
    sweep_overdue=False,
    decorated_read_extra_p95_ms=10.0,
    add_p95_extra_ms=20.0,
)

LIVE = frozenset(Component)


def inputs(
    ops: Sequence[CohortOp],
    *,
    phase: Phase = Phase.SHADOW,
    now: datetime = READY_14,
    start: datetime = START,
    health: OperationalHealth = HEALTHY,
    liveness: frozenset[Component] = LIVE,
    audit_refusals: Mapping[AuditRefusal, datetime] | None = None,
    frozen_cut: datetime | None = None,
) -> RolloutInputs:
    return RolloutInputs(
        epoch_id='epoch-gates', phase=phase, phase_started_at=start, now=now, ops=tuple(ops),
        health=health, liveness=liveness, audit_refusals=audit_refusals or {}, frozen_cut=frozen_cut,
    )


def live_ops(spec: CohortSpec) -> list[CohortOp]:
    return with_live_evidence(build_ops(spec))


#: The PRD's synthetic pass: 1000 W, 500 matched with 150 wrong, 30 vetoes of which 25 wrong → 125/470.
SYNTHETIC = CohortSpec(
    writes=1000, linked=500, matched_wrong=150, matched_useful=350,
    vetoed_wrong=25, vetoed_useful=5, preview_wrong=6, preview_useful=5,
    avoided=(25, 21), lost=(5, 9), distracting=(1, 2),
)

#: Fable guarded replay, December: 2300 W, 1048 scorable, 284/943 → 238/894, previews 255/913.
DECEMBER_GUARDED = CohortSpec(
    writes=2300, linked=1048, matched_wrong=284, matched_useful=659,
    vetoed_wrong=46, vetoed_useful=3, preview_wrong=17, preview_useful=2,
    outside_changes=9, outside_previews=4,
    avoided=(53, 44), lost=(5, 14), distracting=(0, 2),
)

#: Fable guarded replay, November: 1400 W, 694 scorable, 166/665 → 135/630, previews 149/648.
NOVEMBER_GUARDED = CohortSpec(
    writes=1400, linked=694, matched_wrong=166, matched_useful=499,
    vetoed_wrong=31, vetoed_useful=4, preview_wrong=14, preview_useful=4,
    outside_changes=2, outside_previews=2,
    avoided=(35, 26), lost=(2, 11), distracting=(1, 2),
)

#: The original (unguarded) replays: 284/943 → 237/893 and 166/665 → 132/627.
DECEMBER_ORIGINAL = dataclasses.replace(
    DECEMBER_GUARDED, vetoed_wrong=47, vetoed_useful=3, outside_changes=9, avoided=(54, 45), lost=(5, 14),
)
NOVEMBER_ORIGINAL = dataclasses.replace(
    NOVEMBER_GUARDED, vetoed_wrong=34, vetoed_useful=4, outside_changes=2, avoided=(38, 29), lost=(2, 11),
)

#: A 1000-W cohort with 45 separations: D = 100·(150/500 − 112/455) = 5.38, D_visible = 100·(150/500 − 136/486) = 2.02.
AVOIDANCE = CohortSpec(
    writes=1000, linked=500, matched_wrong=150, matched_useful=350,
    vetoed_wrong=38, vetoed_useful=7, preview_wrong=24, preview_useful=7,
    avoided=(21, 19), lost=(5, 5), distracting=(0, 0),
)
