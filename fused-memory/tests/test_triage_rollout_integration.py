"""One write-triage epoch end to end: the shadow-to-canary sequence, its safe stops, its report and its runtime.

Every test drives a ``triage_rollout_harness.World``, whose docstring says what
is real, what is substituted and what is injected. The per-write boundary rows
are in ``tests/test_triage_rollout_boundaries.py``.
``scripts/check-triage-rollout.py`` runs both files and requires a passing test
for every row.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import timedelta
from fractions import Fraction
from typing import Any

import pytest
from _fm_polling import poll_until
from _triage_controller_fixtures import held_write_lock
from _triage_gate_fixtures import (
    AVOIDANCE,
    DECEMBER_GUARDED,
    NOVEMBER_GUARDED,
    SYNTHETIC,
    CohortSpec,
)
from _triage_observer_fixtures import PROJECT, throttled
from _triage_rollout_transports import Candidate, WarmRenderer
from _triage_rollout_transports import renderer_fixture as renderer_fixture
from _triage_writer_fixtures import once
from triage_rollout_harness import (
    HEALTHY,
    NOTE_TEXT_MARK,
    Boundary,
    CohortInputs,
    Measurements,
    Polarity,
    World,
    kept_writes,
    rollout_world,
    separated_writes,
)
from triage_rollout_harness import evidences_fixture as evidences_fixture

from fused_memory.maintenance.link_heal import KIND_KEY, Verdict
from fused_memory.maintenance.triage_audit import OpFlag
from fused_memory.maintenance.triage_cohort import Arm, CohortOp, FailOpenCounts
from fused_memory.maintenance.triage_readers import ReaderId
from fused_memory.memory_metadata import PARENT_ID_KEY
from fused_memory.server.triage_candidate import Check
from fused_memory.server.triage_controller import OverrideRefusal
from fused_memory.services.triage_evidence import Phase

pytestmark = pytest.mark.medium

#: A project the default world's ``link_heal.projects`` does not name, and whose links no sweep here examines.
NEIGHBOUR = 'autopilot_video'


async def write_swept_link(world: World, *, days: float) -> None:
    """At *days* after arming: one amendment through add_memory, and a sweep that rates its link useful."""
    world.at(days=days)
    await world.amend(verdict=Verdict.SAME)
    world.sweep()


async def assert_safely_stopped(world: World, *findings: str) -> str:
    """The epoch is stopped by the gates on exactly *findings*, alerted once, and serves baseline from now on.

    Returns the stop's report id.
    """
    status = await world.status()
    stop = status['stop']
    assert (status['epoch']['phase'], stop['cause'], stop['reason']) == ('stopped', 'policy_stop', 'gates')
    reasons = sorted({finding.partition('.')[0] for finding in findings})
    assert status['beats']['evaluation']['detail']['reasons'] == reasons
    (alert,) = await world.controller.control.alerts(limit=8)
    assert alert.report_id == stop['report_id']
    assert set(alert.facts['observed']) == set(alert.facts['required']) == set(findings)

    world.clock.advance(timedelta(seconds=world.config.triage_rollout.evaluation_interval_seconds))
    settled = await world.evaluate()
    assert settled is not None and settled['outcome'] == 'inert'
    later = await world.status()
    assert (later['epoch'], later['transitions'], later['stop']) == (status['epoch'], status['transitions'], stop)
    (filed,) = world.filed_escalations()
    assert stop['report_id'] in filed['detail']
    assert NOTE_TEXT_MARK not in str(filed)

    ack = await world.amend(candidate=Candidate.VETO)
    assert ack['routed'] == 'amended'
    return stop['report_id']


@pytest.mark.asyncio
async def test_a_healthy_baseline_promotes_itself_to_shadow(
    tmp_path, build_memory_service, evidences, renderer: WarmRenderer,
) -> None:
    evidences(Boundary.REPORT_AUTHORITY, Polarity.POSITIVE)
    async with rollout_world(tmp_path, build_memory_service, renderer=renderer) as world:
        await write_swept_link(world, days=3)
        early = await world.evaluate()
        assert early is not None and (early['outcome'], early['reasons']) == ('wait', ['awaiting_days'])

        await write_swept_link(world, days=7.5)
        audit = await world.scheduled_audit()
        assert audit is not None and (audit.code, audit.output['counts']['proven']) == (0, len(ReaderId)), audit
        await world.watch()
        promoted = await world.evaluate()
        assert promoted is not None and promoted['action'] == 'promoted'

        status = await world.status()
        assert (status['epoch']['phase'], status['stop'], status['faults']) == ('shadow', None, [])
        (promotion,) = [change for change in status['transitions'] if change['cause'] == 'promoted']
        assert (promotion['from_phase'], promotion['to_phase']) == ('baseline', 'shadow')
        report = await world.report(promotion['report_id'])
        assert report['metrics']['baseline_fail_open_percent'] == pytest.approx(1.0)
        assert report['metrics']['baseline_overdue_repair_max'] == HEALTHY.baseline_overdue_repair_max
        assert report['metrics']['reconciliation_percent'] == 100.0


async def write_beside_a_neighbour(world: World, *, days: float) -> None:
    """At *days* after arming: one swept link, and one fresh write in NEIGHBOUR through add_memory."""
    await write_swept_link(world, days=days)
    await world.add(f'A {NOTE_TEXT_MARK} fact another project learned on day {days}.', project_id=NEIGHBOUR)


@pytest.mark.asyncio
@pytest.mark.defect('followup:15666:d09955d36d3cd378')
async def test_writes_outside_the_epochs_scope_do_not_stop_its_baseline(
    tmp_path, build_memory_service, evidences, renderer: WarmRenderer,
) -> None:
    evidences(Boundary.REPORT_AUTHORITY, Polarity.POSITIVE)
    async with rollout_world(tmp_path, build_memory_service, renderer=renderer) as world:
        evaluation = None
        for days in (3, 7.5):
            await write_beside_a_neighbour(world, days=days)
            await world.scheduled_audit()
            await world.watch()
            evaluation = await world.evaluate()

        assert evaluation is not None and evaluation['action'] == 'promoted', evaluation
        assert await world.gaps() == {'out_of_scope': 2}
        measured = world.inputs.real
        assert measured is not None
        assert {op.project_id for op in measured.ops} == {PROJECT}
        health = measured.health
        assert health.sweep_overdue is False
        assert (health.reconciled_writes, health.journal_writes) == (2, 2)


@pytest.mark.asyncio
async def test_an_overdue_project_inside_the_epochs_scope_stops_its_baseline(
    tmp_path, build_memory_service, evidences, renderer: WarmRenderer,
) -> None:
    evidences(Boundary.REPORT_AUTHORITY, Polarity.NEGATIVE)
    async with rollout_world(
        tmp_path, build_memory_service, config={'link_heal': {'projects': [PROJECT, NEIGHBOUR]}}, renderer=renderer,
    ) as world:
        for days in (3, 7.5):
            await write_beside_a_neighbour(world, days=days)
            await world.scheduled_audit()
            await world.evaluate()
        await assert_safely_stopped(world, 'sweep_overdue.sweep_overdue', 'missing_instrumentation.sweep')


async def write_and_search(world: World, times: int) -> None:
    """*times* fresh writes and as many searches: a latency sample of each kind per round."""
    for _ in range(times):
        await world.standalone()
        await world.search('rotate the key')


async def measured_health(world: World) -> dict[str, Any]:
    """The health the last evaluation judged, as an operator's status shows it."""
    return (await world.status())['beats']['evaluation']['detail']['health']


@pytest.mark.asyncio
async def test_a_baseline_promotes_itself_on_what_production_measured(
    tmp_path, build_memory_service, evidences, renderer: WarmRenderer,
) -> None:
    """No measurement is injected. Every value here is asserted to exist, never by its size: the timer is the real one."""
    evidences(Boundary.REPORT_AUTHORITY, Polarity.POSITIVE)
    async with rollout_world(
        tmp_path, build_memory_service, measurements=None, renderer=renderer,
    ) as world:
        for day in range(7):
            await write_swept_link(world, days=day + 0.5)
            await write_and_search(world, 3)
            waiting = await world.evaluate()
            assert waiting is not None and waiting['outcome'] == 'wait', waiting
        await write_swept_link(world, days=7.5)
        await world.scheduled_audit()
        await world.watch()
        promoted = await world.evaluate()
        assert promoted is not None and promoted['action'] == 'promoted', promoted

        health = await measured_health(world)
        for name in (
            'fail_open', 'baseline_fail_open', 'baseline_overdue_repair_max', 'decorated_read_extra_p95_ms',
        ):
            assert health[name] is not None, name
        assert (health['control_fail_open'], health['add_p95_extra_ms']) == (None, None)

        world.at(days=8)
        await write_and_search(world, 20)
        await write_swept_link(world, days=8.6)
        waiting = await world.evaluate()
        assert waiting is not None and (waiting['phase'], waiting['outcome']) == ('shadow', 'wait'), waiting
        health = await measured_health(world)
        assert health['add_p95_extra_ms'] is not None
        assert health['baseline_fail_open'] is not None and health['control_fail_open'] is None


@pytest.mark.asyncio
async def test_a_canary_measures_both_arms_and_checks_its_treated_change(
    tmp_path, build_memory_service, evidences,
) -> None:
    evidences(Boundary.REPORT_AUTHORITY, Polarity.POSITIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.CANARY) as world:
        await world.prove_live(treated_writes=20)
        world.at(days=25 / 24)

        assert await world.evaluate() is not None

        assert world.inputs.real is not None
        health = world.inputs.real.health
        assert health.fail_open is not None and health.fail_open.attempts == 20
        assert health.control_fail_open is not None and health.control_fail_open.attempts == 1
        (change,) = [op for op in world.inputs.real.ops if op.changed and op.arm is Arm.TREATED]
        assert (change.duplicate, change.delivered) == (False, True)


async def decide_baseline(world: World) -> None:
    """The first evaluation that may promote a baseline epoch, after a wait."""
    for days in (3, 7.5):
        await write_swept_link(world, days=days)
        await world.scheduled_audit()
        await world.evaluate()


async def decide_canary(world: World) -> None:
    """An evaluation of twenty treated writes, one of them a change, with every component live."""
    await world.prove_live(treated_writes=20)
    world.at(days=25 / 24)
    await world.evaluate()


async def decide_full(world: World) -> None:
    """An evaluation of one treated change older than the 72 h evidence grace, beside a fresh write."""
    await world.prove_live(treated_writes=1)
    world.at(days=74 / 24)
    await world.tick()
    await world.amend()
    world.sweep()
    world.at(days=77 / 24)
    await world.evaluate()


@dataclass(frozen=True)
class SafeStop:
    """One failure injected into an otherwise healthy epoch, and the finding that must stop it."""

    phase: Phase
    finding: str
    measurements: Measurements = HEALTHY
    overdue_heal: bool = False
    #: The blind reader whose every call fails.
    failing_reader: ReaderId | None = None
    #: The finding is about the one treated change, so its op id must reach the operator and nobody else.
    about_the_change: bool = False


_DECIDE: dict[Phase, Callable[[World], Awaitable[None]]] = {
    Phase.BASELINE: decide_baseline, Phase.CANARY: decide_canary, Phase.FULL: decide_full,
}
#: FULL ages its change past 72 h before its one evaluation, so its cadence outlasts that.
_CADENCE = {Phase.BASELINE: timedelta(days=1), Phase.CANARY: timedelta(days=1), Phase.FULL: timedelta(hours=76)}
_RISEN = FailOpenCounts(attempts=1000, fail_opens=16)


@pytest.mark.asyncio
@pytest.mark.parametrize('case', [
    pytest.param(SafeStop(
        Phase.BASELINE, 'missing_measurement.fail_open_rise', replace(HEALTHY, fail_open=None),
    ), id='baseline-fail-open-unmeasured'),
    pytest.param(SafeStop(
        Phase.BASELINE, 'missing_measurement.repair_backlog', replace(HEALTHY, baseline_overdue_repair_max=None),
    ), id='baseline-repair-maximum-unmeasured'),
    pytest.param(SafeStop(
        Phase.BASELINE, 'missing_instrumentation.readers', failing_reader=ReaderId.ASTRA,
    ), id='baseline-readers-unproven'),
    pytest.param(SafeStop(
        Phase.CANARY, 'fail_open_rise.fail_open_rise_points',
        replace(HEALTHY, fail_open=_RISEN, control_fail_open=_RISEN),
    ), id='canary-fail-open-above-baseline'),
    pytest.param(SafeStop(
        Phase.CANARY, 'fail_open_rise.fail_open_rise_vs_control',
        replace(HEALTHY, fail_open=_RISEN, baseline_fail_open=_RISEN),
    ), id='canary-fail-open-above-controls'),
    pytest.param(SafeStop(
        Phase.CANARY, 'repair_backlog.overdue_repair', overdue_heal=True,
    ), id='canary-repair-overdue'),
    pytest.param(SafeStop(
        Phase.CANARY, 'read_latency.decorated_read_extra_p95_ms', replace(HEALTHY, decorated_read_extra_p95_ms=50.1),
    ), id='canary-decorated-read-slow'),
    pytest.param(SafeStop(
        Phase.CANARY, 'duplicate_standalone', replace(HEALTHY, duplicate=True), about_the_change=True,
    ), id='canary-duplicate-standalone'),
    pytest.param(SafeStop(
        Phase.CANARY, 'undelivered_change', replace(HEALTHY, delivered=False), about_the_change=True,
    ), id='canary-undelivered-change'),
    pytest.param(SafeStop(
        Phase.CANARY, 'missing_measurement.fail_open_rise', replace(HEALTHY, baseline_fail_open=None),
    ), id='canary-baseline-fail-open-unmeasured'),
    pytest.param(SafeStop(
        Phase.CANARY, 'missing_measurement.read_latency', replace(HEALTHY, decorated_read_extra_p95_ms=None),
    ), id='canary-decorated-read-unmeasured'),
    pytest.param(SafeStop(
        Phase.FULL, 'missing_measurement.duplicate_standalone', replace(HEALTHY, duplicate=None),
        about_the_change=True,
    ), id='full-duplicate-unmeasured'),
    pytest.param(SafeStop(
        Phase.FULL, 'missing_measurement.undelivered_change', replace(HEALTHY, delivered=None),
        about_the_change=True,
    ), id='full-delivery-unmeasured'),
])
async def test_rollout_safe_stop(
    tmp_path, build_memory_service, evidences, renderer: WarmRenderer, case: SafeStop,
) -> None:
    evidences(Boundary.REPORT_AUTHORITY, Polarity.NEGATIVE)
    async with rollout_world(
        tmp_path, build_memory_service, phase=case.phase, measurements=case.measurements, renderer=renderer,
        config={'triage_rollout': {'evaluation_interval_seconds': _CADENCE[case.phase].total_seconds()}},
    ) as world:
        if case.overdue_heal:
            world.leave_heal_overdue()
        if case.failing_reader is not None:
            world.fail_reader(case.failing_reader, throttled())
        await _DECIDE[case.phase](world)
        report_id = await assert_safely_stopped(world, case.finding)
        if case.about_the_change:
            assert world.inputs.real is not None
            (changed,) = [op.op_id for op in world.inputs.real.ops if op.changed]
            assert await world.remediation(report_id) == [changed]
            assert changed not in str(world.filed_escalations())


@pytest.mark.asyncio
async def test_treated_health_is_enforced_from_the_twentieth_write(
    tmp_path, build_memory_service, evidences, renderer: WarmRenderer,
) -> None:
    evidences(Boundary.REPORT_AUTHORITY, Polarity.NEGATIVE)
    risen = replace(HEALTHY, fail_open=_RISEN, control_fail_open=_RISEN)
    async with rollout_world(
        tmp_path, build_memory_service, phase=Phase.CANARY, measurements=risen, renderer=renderer,
    ) as world:
        await world.prove_live(treated_writes=19)
        world.at(days=25 / 24)
        waiting = await world.evaluate()
        assert waiting is not None and (waiting['outcome'], waiting['reasons']) == ('wait', ['awaiting_cut'])

        await world.standalone(canary_arm=Arm.TREATED)
        await world.amend(canary_arm=Arm.CONTROL)
        world.sweep()
        world.at(days=49 / 24)
        await world.evaluate()
        await assert_safely_stopped(world, 'fail_open_rise.fail_open_rise_points')


@pytest.mark.asyncio
async def test_an_absent_control_measurement_is_never_missing(
    tmp_path, build_memory_service, evidences, renderer: WarmRenderer,
) -> None:
    evidences(Boundary.REPORT_AUTHORITY, Polarity.POSITIVE)
    async with rollout_world(
        tmp_path, build_memory_service, phase=Phase.CANARY, measurements=replace(HEALTHY, control_fail_open=None),
        renderer=renderer,
    ) as world:
        await decide_canary(world)
        status = await world.status()
        assert status['beats']['evaluation']['detail']['reasons'] == ['awaiting_cut']
        assert (status['epoch']['phase'], status['stop']) == ('canary', None)


@pytest.mark.asyncio
async def test_a_stale_renderer_holds_the_promotion(
    tmp_path, build_memory_service, evidences, renderer: WarmRenderer,
) -> None:
    evidences(Boundary.REPORT_AUTHORITY, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, renderer=renderer) as world:
        await write_swept_link(world, days=3)
        await world.evaluate()
        await write_swept_link(world, days=7.5)
        await world.scheduled_audit()
        await world.watch(world.config.triage_audit.renderer_version - 1)
        held = await world.evaluate()
        assert held is not None
        assert (held['outcome'], held['action'], held['hold']) == ('promote', 'held', 'renderer_unwitnessed')
        status = await world.status()
        assert (status['epoch']['phase'], status['stop']) == ('baseline', None)
        assert 'renderer_blocked' in {finding['finding'] for finding in status['findings']}

        await write_swept_link(world, days=8.6)
        await world.scheduled_audit()
        await world.watch()
        promoted = await world.evaluate()
        assert promoted is not None and promoted['action'] == 'promoted'
        assert (await world.status())['epoch']['phase'] == 'shadow'


#: The PRD's synthetic pass, each preview judged useful: 150 of 500 matched links wrong, 125 of the 470 kept.
SHADOW_COHORT = replace(SYNTHETIC, distracting=(0, 0))


async def restart_unchanged(world: World) -> None:
    """Close and reopen the service: the epoch stands as it was, with no fault."""
    before = await world.status()
    await world.restart()
    after = await world.status()
    assert after['epoch'] == before['epoch']
    assert (after['stop'], after['faults']) == (None, [])


async def promote_baseline(world: World) -> None:
    """Seven healthy days, promoted at day 7.95 once the last baseline write has settled."""
    await write_swept_link(world, days=3)
    await world.evaluate()
    preflight = await world.audit('preflight', deployed_renderer=True)
    assert (preflight.code, preflight.output['passed']) == (0, True), preflight.output
    await write_swept_link(world, days=6.9)
    await world.evaluate()
    await write_swept_link(world, days=7.5)
    await world.tick()
    world.at(days=7.95)
    await world.scheduled_audit()
    await world.watch()
    promoted = await world.evaluate()
    assert promoted is not None and promoted['action'] == 'promoted'


async def write_shadow_cohort(world: World) -> None:
    """:data:`SHADOW_COHORT` through add_memory and nightly sweeps, with examinations a report must not use.

    Ten kept wrong links are examined again as useful after their own
    examination, and ten separated wrong links are examined as useful before it
    on a text that is not the one the trial froze.
    """
    kept = kept_writes(SHADOW_COHORT)
    for n, write in enumerate(kept, start=1):
        world.at(days=8.25 + 12.5 * n / len(kept))
        ack = await world.write(write)
        assert ack['routed'] == ('amended' if write.linked else 'stored')
        if n % 125 == 0 or n == len(kept):
            world.sweep()
            await world.evaluate()
    wrong = [link for link in world.links if link.verdict is Verdict.UNRELATED]
    world.examine(*(replace(link, verdict=Verdict.SAME) for link in wrong[:10]))

    parents = [world.earlier_record() for _ in range(15)]
    separations = separated_writes(SHADOW_COHORT)
    acks = [await world.write(write, parent=parents[n % 15]) for n, write in enumerate(separations)]
    assert {ack['routed'] for ack in acks} == {'amended'}
    separated = [link for link in world.links[-len(separations):] if link.verdict is Verdict.UNRELATED]
    world.examine(*(
        replace(link, verdict=Verdict.SAME, child_text=f'{link.child_text} (edited)') for link in separated[:10]
    ))
    world.sweep()
    await world.tick()
    audit = await world.audit('run')
    assert (audit.code, audit.output['outcome'], audit.output['refusals']) == (0, 'completed', []), audit.output


async def decide_while_serving(world: World, renderer: WarmRenderer) -> dict[str, Any]:
    """The due decision, held in its survey until a public search has been answered; the beat it left."""
    with renderer.held():
        await world.tick()
        await renderer.entered()
        assert (await world.search('rotate the key'))['results']
        await world.tick()
        assert (await world.status())['beats']['worker']['detail']['evaluating'] is True
    decided = await world.evaluate()
    assert decided is not None
    return dict(decided)


def percent(wrong: int, links: int) -> float:
    return float(100 * Fraction(wrong, links))


def assert_reports(metrics: dict[str, Any], spec: CohortSpec) -> None:
    """*metrics* are *spec*'s own arithmetic: D and its bound, the visible misfiles beside it, and each reader's counts."""
    matched = spec.matched_wrong + spec.matched_useful
    kept_wrong, kept = spec.matched_wrong - spec.vetoed_wrong, matched - spec.vetoed_wrong - spec.vetoed_useful
    before = percent(spec.matched_wrong, matched)
    assert (metrics['writes'], metrics['linked'], metrics['matched']) == (spec.writes, spec.linked, matched)
    assert (metrics['retained_wrong'], metrics['retained']) == (kept_wrong, kept)
    assert metrics['d'] == pytest.approx(before - percent(kept_wrong, kept))
    assert 0 < metrics['d_lower'] < metrics['d']
    shown_wrong, shown = kept_wrong + spec.preview_wrong, kept + spec.preview_wrong + spec.preview_useful
    assert metrics['d_visible'] == pytest.approx(before - percent(shown_wrong, shown))
    assert metrics['mean_avoided_per_100'] == pytest.approx(percent(sum(spec.avoided), 2 * spec.writes))
    for slot, reader in enumerate(('opus', 'astra')):
        assert metrics[f'reader.{reader}.avoided'] == spec.avoided[slot]
        assert metrics[f'reader.{reader}.lost'] == spec.lost[slot]
        assert metrics[f'reader.{reader}.distracting'] == spec.distracting[slot]


async def assert_applied(world: World, parent: str, candidate: Candidate, ack: dict[str, Any]) -> None:
    """The amendment of *parent* filed as one standalone, and readers of *parent* see it exactly when previewed."""
    assert ack['routed'] == 'stored'
    (stored_id,) = ack['memory_ids']
    assert not {PARENT_ID_KEY, KIND_KEY} & world.mem0.points[stored_id].keys()
    shown = (await world.read('get_memory_by_id', memory_id=parent)).get('related_notes', [])
    assert [note['id'] for note in shown] == ([stored_id] if candidate is Candidate.PREVIEW else [])


async def write_canary(world: World) -> None:
    """Six treated changes over 106 treated writes, and controls whose vetoes change nothing."""
    world.at(days=24.6)
    await world.tick()
    for candidate in (Candidate.PREVIEW, Candidate.VETO) * 3:
        parent = world.earlier_record()
        ack = await world.amend(candidate=candidate, verdict=Verdict.UNRELATED, parent=parent, canary_arm=Arm.TREATED)
        await assert_applied(world, parent, candidate, ack)
    for candidate in (Candidate.PREVIEW, Candidate.VETO):
        ack = await world.amend(candidate=candidate, verdict=Verdict.UNRELATED, canary_arm=Arm.CONTROL)
        assert ack['routed'] == 'amended'
    for _ in range(100):
        await world.standalone(canary_arm=Arm.TREATED)
    world.sweep()
    world.clock.advance(timedelta(minutes=11))
    await world.tick()
    audit = await world.audit('run')
    assert (audit.code, audit.output['outcome'], audit.output['refusals']) == (0, 'completed', []), audit.output


@pytest.mark.asyncio
@pytest.mark.large
async def test_shadow_canary_full(tmp_path, build_memory_service, evidences, renderer: WarmRenderer) -> None:
    """One epoch takes itself from BASELINE to FULL on its own evidence, across a restart after each promotion."""
    for boundary in (Boundary.REPORT_AUTHORITY, Boundary.LEDGER_REPORT, Boundary.RUNTIME_OPERATIONS):
        evidences(boundary, Polarity.POSITIVE)
    async with rollout_world(tmp_path, build_memory_service, renderer=renderer) as world:
        await promote_baseline(world)
        await restart_unchanged(world)

        await write_shadow_cohort(world)
        await write_swept_link(world, days=24.1)
        await world.watch()
        decision = await decide_while_serving(world, renderer)
        assert (decision['action'], decision['phase']) == ('promoted', 'shadow'), decision
        metrics = (await world.report(decision['report_id']))['metrics']
        assert_reports(metrics, SHADOW_COHORT)
        assert (metrics['matched_wrong'], metrics['matched']) == (150, 500)
        assert (metrics['retained_wrong'], metrics['retained']) == (125, 470)
        assert metrics['decorated_read_extra_p95_ms'] == HEALTHY.decorated_read_extra_p95_ms
        assert metrics['add_p95_extra_ms'] == HEALTHY.add_p95_extra_ms
        await restart_unchanged(world)

        await write_canary(world)
        world.at(days=32.1)
        await world.amend(canary_arm=Arm.CONTROL)
        world.sweep()
        await world.watch()
        decision = await world.evaluate()
        assert decision is not None and (decision['action'], decision['phase']) == ('promoted', 'canary'), decision
        assert world.inputs.real is not None
        applied = [op for op in world.inputs.real.ops if op.changed and op.arm is Arm.TREATED]
        assert [op.delivered for op in applied] == [True] * 6
        await restart_unchanged(world)

        world.at(days=32.6)
        await world.tick()
        parent = world.earlier_record()
        ack = await world.amend(candidate=Candidate.VETO, parent=parent, canary_arm=Arm.CONTROL)
        await assert_applied(world, parent, Candidate.VETO, ack)

        status = await world.status()
        promotions = [change for change in status['transitions'] if change['cause'] == 'promoted']
        assert [change['to_phase'] for change in promotions] == ['shadow', 'canary', 'full']
        assert len({change['report_id'] for change in promotions} - {None}) == 3
        assert (status['epoch']['phase'], status['stop'], status['faults']) == ('full', None, [])


# ---------------------------------------------------------------------------
# Ledger to report: synthetic cohorts, by their counts.
# ---------------------------------------------------------------------------

#: The shadow's first decision: the day-14 cut and its 48 h sweep allowance have passed.
DECISION_DAY = 16.1


async def decide_shadow(world: World, spec: CohortSpec, *, days: float = DECISION_DAY) -> dict[str, Any]:
    """The evaluation at *days* of a shadow epoch whose cohort is *spec*, through the controller; the beat it left."""
    world.inputs.inner = CohortInputs.of(spec, start=world.armed_at)
    world.at(days=days)
    decision = await world.evaluate()
    assert decision is not None
    return dict(decision)


@pytest.mark.asyncio
@pytest.mark.parametrize('spec', [
    pytest.param(DECEMBER_GUARDED, id='december'), pytest.param(NOVEMBER_GUARDED, id='november'),
    pytest.param(AVOIDANCE, id='avoidance'), pytest.param(SYNTHETIC, id='synthetic'),
])
async def test_a_beneficial_cohort_promotes_on_its_unrounded_counts(
    tmp_path, build_memory_service, evidences, spec: CohortSpec,
) -> None:
    evidences(Boundary.LEDGER_REPORT, Polarity.POSITIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.SHADOW) as world:
        world.at(days=DECISION_DAY)
        await world.watch()
        decision = await decide_shadow(world, spec)
        assert decision['action'] == 'promoted', decision
        assert (await world.status())['epoch']['phase'] == 'canary'
        metrics = (await world.report(decision['report_id']))['metrics']
        assert_reports(metrics, spec)
        if spec is AVOIDANCE:
            assert metrics['d_visible'] < 3 < metrics['d']


#: Every link undecided by the sweep: no daily cut ever meets the sample floors.
UNDECIDED = CohortSpec(
    writes=1000, linked=500, matched_wrong=0, matched_useful=0, vetoed_wrong=0, vetoed_useful=0,
    outside_changes=30, outside_previews=10, avoided=(25, 25),
)


@pytest.mark.asyncio
@pytest.mark.parametrize(('spec', 'measurements', 'days', 'findings'), [
    pytest.param(
        replace(AVOIDANCE, avoided=(21, 18)), HEALTHY, DECISION_DAY,
        ('avoidance_below_floor.mean_avoided_per_100',), id='mean-avoidance-just-below-two',
    ),
    pytest.param(
        replace(AVOIDANCE, avoided=(40, 0)), HEALTHY, DECISION_DAY,
        (
            'reader_not_positive.astra.reader.astra.avoided',
            'project_loss.astra.dark_factory.project.dark_factory.astra.lost',
        ), id='one-reader-saw-no-benefit',
    ),
    pytest.param(
        replace(AVOIDANCE, lost=(5, 11)), HEALTHY, DECISION_DAY,
        ('loss_above_ceiling.astra.reader.astra.lost_per_100',), id='one-reader-lost-too-much',
    ),
    pytest.param(
        replace(AVOIDANCE, distracting=(0, 7)), HEALTHY, DECISION_DAY,
        ('clutter_above_ceiling.astra.reader.astra.distracting',), id='previews-distract-one-reader',
    ),
    pytest.param(
        UNDECIDED, HEALTHY, 30.1,
        ('insufficient_sample.matched', 'insufficient_sample.decisive_percent'), id='no-decisive-link',
    ),
    pytest.param(
        AVOIDANCE, replace(HEALTHY, add_p95_extra_ms=101.0), DECISION_DAY,
        ('add_latency.add_p95_extra_ms',), id='adds-slowed',
    ),
    pytest.param(
        AVOIDANCE, replace(HEALTHY, add_p95_extra_ms=None), DECISION_DAY,
        ('missing_measurement.add_latency',), id='add-latency-unmeasured',
    ),
])
async def test_a_cohort_without_proven_benefit_stops_the_shadow(
    tmp_path, build_memory_service, evidences, spec: CohortSpec, measurements: Measurements, days: float,
    findings: tuple[str, ...],
) -> None:
    evidences(Boundary.LEDGER_REPORT, Polarity.NEGATIVE)
    async with rollout_world(
        tmp_path, build_memory_service, phase=Phase.SHADOW, measurements=measurements,
    ) as world:
        await decide_shadow(world, spec, days=days)
        await assert_safely_stopped(world, *findings)


def on_one_parent(op: CohortOp) -> CohortOp:
    return replace(op, parent_id='parent-every-veto-shares') if op.changed else op


def first_change_corrects_its_parent(op: CohortOp) -> CohortOp:
    return replace(op, flags=frozenset({OpFlag.CORRECTS})) if op.op_id.endswith('-00000') else op


@pytest.mark.asyncio
@pytest.mark.parametrize(('edit', 'finding'), [
    pytest.param(on_one_parent, 'lower_bound_not_positive.d_lower', id='benefit-from-one-parent-alone'),
    pytest.param(
        first_change_corrects_its_parent, 'safety_failure.corrects', id='a-correction-was-separated',
    ),
])
async def test_one_harmful_or_dependent_change_stops_the_shadow(
    tmp_path, build_memory_service, evidences, edit: Callable[[CohortOp], CohortOp], finding: str,
) -> None:
    evidences(Boundary.LEDGER_REPORT, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.SHADOW) as world:
        cohort = CohortInputs.of(AVOIDANCE, start=world.armed_at)
        world.inputs.inner = CohortInputs(tuple(edit(op) for op in cohort.ops))
        world.at(days=DECISION_DAY)
        await world.evaluate()
        await assert_safely_stopped(world, finding)


@pytest.mark.asyncio
async def test_a_missing_reader_is_awaited_for_its_grace_and_then_stops(
    tmp_path, build_memory_service, evidences,
) -> None:
    evidences(Boundary.LEDGER_REPORT, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.SHADOW) as world:
        cohort = CohortInputs.of(AVOIDANCE, start=world.armed_at)
        world.inputs.inner = CohortInputs(tuple(
            replace(op, readers={ReaderId.OPUS: op.answers(ReaderId.OPUS)} if op.changed else {}) for op in cohort.ops
        ))
        for days in (DECISION_DAY, DECISION_DAY + 2.8):
            world.at(days=days)
            waiting = await world.evaluate()
            assert waiting is not None and (waiting['outcome'], waiting['reasons']) == ('wait', ['awaiting_evidence'])
        world.at(days=DECISION_DAY + 3.9)
        await world.evaluate()
        await assert_safely_stopped(world, 'evidence_expired', 'missing_reader.astra')


# ---------------------------------------------------------------------------
# Runtime and operations.
# ---------------------------------------------------------------------------


async def assert_no_transition(world: World, before: dict[str, Any]) -> None:
    """The epoch stands exactly as in the status *before*, with no stop."""
    now = await world.status()
    assert (now['epoch'], now['transitions'], now['stop']) == (before['epoch'], before['transitions'], None)


async def assert_fault_stopped(world: World, fault: str) -> None:
    status = await world.status()
    assert (status['epoch']['phase'], status['stop']['reason']) == ('stopped', 'fault')
    assert [record['fault'] for record in status['faults']] == [fault]
    ack = await world.amend(candidate=Candidate.VETO, canary_arm=Arm.TREATED)
    assert ack['routed'] == 'amended'


@pytest.mark.asyncio
async def test_the_loop_serves_while_an_evaluation_is_held(
    tmp_path, build_memory_service, evidences, renderer: WarmRenderer,
) -> None:
    evidences(Boundary.RUNTIME_OPERATIONS, Polarity.POSITIVE)
    async with rollout_world(
        tmp_path, build_memory_service, phase=Phase.CANARY, renderer=renderer,
        config={'triage_rollout': {'heartbeat_seconds': 0.02}},
    ) as world:
        await world.prove_live(treated_writes=1)
        world.at(days=25 / 24)

        async def worker() -> dict[str, Any]:
            return (await world.status())['beats']['worker']['detail']

        with renderer.held():
            world.controller.start()
            await renderer.entered()
            ticks = (await worker())['ticks']
            assert (await world.search('rotate the key'))['results']
            assert (await world.amend(canary_arm=Arm.CONTROL))['routed'] == 'amended'

            async def ticked_again() -> bool:
                return (await worker())['ticks'] >= ticks + 3

            await poll_until(ticked_again, timeout=None)
            assert (await worker())['evaluating'] is True

        async def decided() -> str | None:
            return (await world.status())['beats']['evaluation']['detail'].get('inputs_digest')

        assert await poll_until(decided, timeout=None)
        assert (await world.status())['beats']['evaluation']['detail']['outcome'] == 'wait'


@pytest.mark.asyncio
async def test_a_dead_worker_withholds_the_override_and_is_alerted_once(
    tmp_path, build_memory_service, evidences,
) -> None:
    evidences(Boundary.RUNTIME_OPERATIONS, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.FULL) as world:
        world.at(days=1 / 24)
        await world.tick()
        world.clock.advance(timedelta(seconds=world.config.triage_rollout.heartbeat_expiry_seconds + 1))
        ack = await world.amend(candidate=Candidate.VETO)
        assert ack['routed'] == 'amended'
        assert dict(world.writer.status().refusals) == {OverrideRefusal.HEARTBEAT_STALE: 1}
        assert world.candidate.calls == 0

        raised = await world.watch()
        assert 'worker_stale' in {finding['finding'] for finding in raised['findings']}
        assert (raised['alerts']['enqueued'], (await world.watch())['alerts']['enqueued']) == (1, 0)
        (filed,) = world.filed_escalations()
        assert 'worker_stale' in filed['summary']


@pytest.mark.asyncio
async def test_a_baseline_with_no_writes_stops_and_never_promotes(tmp_path, build_memory_service, evidences) -> None:
    evidences(Boundary.RUNTIME_OPERATIONS, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service) as world:
        for days in (3, 7.5):
            world.at(days=days)
            await world.watch()
            decision = await world.evaluate()
        assert decision is not None and decision['action'] == 'stopped'
        assert 'missing_instrumentation' in decision['reasons']
        status = await world.status()
        assert status['epoch']['phase'] == 'stopped'
        assert [change['to_phase'] for change in status['transitions'][1:]] == ['stopped']


@pytest.mark.asyncio
async def test_writes_no_observer_saw_become_gaps_and_stop_the_baseline(
    tmp_path, build_memory_service, evidences,
) -> None:
    evidences(Boundary.RUNTIME_OPERATIONS, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, observed=False) as world:
        world.at(days=3)
        for _ in range(3):
            await world.standalone()
        await world.evaluate()
        assert await world.gaps() == {'missing_offer': 3}
        world.at(days=7.5)
        decision = await world.evaluate()
        assert decision is not None and decision['action'] == 'stopped'
        assert {'missing_instrumentation', 'reconciliation'} <= set(decision['reasons'])


@pytest.mark.asyncio
async def test_a_dead_audit_lane_is_awaited_for_its_grace_and_then_stops(
    tmp_path, build_memory_service, evidences, renderer: WarmRenderer,
) -> None:
    evidences(Boundary.RUNTIME_OPERATIONS, Polarity.NEGATIVE)
    async with rollout_world(
        tmp_path, build_memory_service, phase=Phase.CANARY, renderer=renderer,
    ) as world:
        await world.prove_live(treated_writes=100)
        for _ in range(4):
            await world.amend(candidate=Candidate.PREVIEW, canary_arm=Arm.TREATED)
        await world.tick()
        for days in (7.1, 9.9):
            world.at(days=days)
            await world.amend(canary_arm=Arm.CONTROL)
            world.sweep()
            waiting = await world.evaluate()
            assert waiting is not None and (waiting['outcome'], waiting['reasons']) == ('wait', ['awaiting_evidence'])
        assert 'audit_stale' in {finding['finding'] for finding in (await world.status())['findings']}

        world.at(days=10.95)
        await world.amend(canary_arm=Arm.CONTROL)
        world.sweep()
        await world.evaluate()
        await assert_safely_stopped(
            world, 'evidence_expired', 'missing_reader.opus', 'missing_reader.astra', 'unresolved_evidence.unresolved',
        )


@pytest.mark.asyncio
async def test_a_busy_store_changes_nothing_and_the_next_tick_recovers(
    tmp_path, build_memory_service, evidences,
) -> None:
    evidences(Boundary.RUNTIME_OPERATIONS, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.CANARY) as world:
        world.at(days=1 / 24)
        await world.tick()
        before = await world.status()
        with held_write_lock(world.controller.store.db_path):
            await world.tick()
        failed = (await world.status())['beats']['producer']['detail']['pass_errors']
        assert 'busy' in failed.values()
        await assert_no_transition(world, before)

        await world.tick()
        assert (await world.status())['beats']['producer']['detail']['pass_errors'] == {}
        assert (await world.amend(candidate=Candidate.VETO, canary_arm=Arm.TREATED))['routed'] == 'stored'


@pytest.mark.asyncio
@pytest.mark.large
async def test_a_store_busy_for_five_ticks_is_lost_and_stops(tmp_path, build_memory_service, evidences) -> None:
    """At the shipped latch, so it waits out the store's real 2 s busy timeout on each of the five ticks."""
    evidences(Boundary.RUNTIME_OPERATIONS, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.CANARY) as world:
        world.at(days=1 / 24)
        with held_write_lock(world.controller.store.db_path):
            for _ in range(world.config.triage_rollout.failure_latch):
                await world.tick()
        await world.tick()
        await assert_fault_stopped(world, 'store_lost')


@pytest.mark.defect('followup:14603:4e4c9a1bd1258944')
@pytest.mark.asyncio
async def test_a_close_mid_evaluation_changes_nothing_and_the_reopened_service_evaluates_once(
    tmp_path, build_memory_service, evidences, renderer: WarmRenderer,
) -> None:
    evidences(Boundary.RUNTIME_OPERATIONS, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.CANARY, renderer=renderer) as world:
        await world.prove_live(treated_writes=1)
        before = await world.status()
        world.at(days=25 / 24)
        with renderer.held():
            await world.tick()
            await renderer.entered()
            await world.restart()
        await assert_no_transition(world, before)
        assert (await world.status())['beats']['evaluation'] == before['beats']['evaluation']

        decision = await world.evaluate()
        assert decision is not None and (decision['outcome'], decision['reasons']) == ('wait', ['awaiting_cut'])
        assert await world.evaluate() is None
        await assert_no_transition(world, before)


@pytest.mark.asyncio
async def test_a_service_reopened_under_other_settings_drifts_and_stops(
    tmp_path, build_memory_service, evidences,
) -> None:
    evidences(Boundary.RUNTIME_OPERATIONS, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.CANARY) as world:
        await world.tick()
        await world.restart(config={'write_triage': {'t_low': 0.60}})
        await world.tick()
        await assert_fault_stopped(world, 'drift')


@pytest.mark.asyncio
async def test_a_crash_after_a_promotion_reopens_on_it_without_a_second(
    tmp_path, build_memory_service, evidences, renderer: WarmRenderer,
) -> None:
    evidences(Boundary.RUNTIME_OPERATIONS, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, renderer=renderer) as world:
        await write_swept_link(world, days=3)
        await world.evaluate()
        await write_swept_link(world, days=7.5)
        await world.scheduled_audit()
        await world.watch()
        await world.evaluate()
        promoted = await world.status()
        assert promoted['epoch']['phase'] == 'shadow'

        world.abandon()
        await world.open()
        await world.evaluate()
        world.clock.advance(timedelta(days=1.1))
        await world.watch()
        await world.evaluate()
        await assert_no_transition(world, promoted)


async def stop_by_operator(world: World) -> None:
    epoch_id = (await world.status())['epoch']['epoch_id']
    stopped = await world.operator('stop', '--epoch', epoch_id)
    assert (stopped.code, stopped.output['epoch_stopped']) == (0, True), stopped.output


@pytest.mark.asyncio
async def test_an_operator_stop_before_the_intent_commits_keeps_the_amendment(
    tmp_path, build_memory_service, evidences,
) -> None:
    evidences(Boundary.RUNTIME_OPERATIONS, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.FULL) as world:
        await world.tick()
        world.candidate.on_call = once(lambda: stop_by_operator(world))
        ack = await world.amend(candidate=Candidate.VETO)
        assert ack['routed'] == 'amended'
        assert (world.candidate.calls, world.writer.status().applied) == (len(Check), 0)
        assert (await world.status())['epoch']['phase'] == 'stopped'


@pytest.mark.asyncio
async def test_an_operator_stop_after_the_intent_commits_leaves_its_one_standalone(
    tmp_path, build_memory_service, evidences,
) -> None:
    evidences(Boundary.RUNTIME_OPERATIONS, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.FULL) as world:
        await world.tick()
        parent = world.earlier_record()
        world.mem0.on_add = once(lambda: stop_by_operator(world))
        ack = await world.amend(candidate=Candidate.VETO, parent=parent)
        await assert_applied(world, parent, Candidate.VETO, ack)

        await world.restart()
        await world.tick()
        assert world.mem0.adds == 1
        assert (await world.amend(candidate=Candidate.VETO, parent=parent))['routed'] == 'amended'


@pytest.mark.asyncio
async def test_a_stop_names_the_live_epoch_and_a_rearm_starts_a_fresh_baseline(
    tmp_path, build_memory_service, evidences,
) -> None:
    evidences(Boundary.RUNTIME_OPERATIONS, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.FULL) as world:
        live = await world.status()
        stale = await world.operator('stop', '--epoch', 'an-epoch-never-armed')
        assert (stale.code, stale.output['refusal']) == (1, 'stale_epoch')
        await assert_no_transition(world, live)

        await stop_by_operator(world)
        old_epoch = live['epoch']['epoch_id']
        rearmed = await world.operator(
            'rearm', '--expected-epoch', old_epoch, '--release', 'rel-after-the-stop',
            '--policy-digest', live['epoch']['policy_digest'],
        )
        assert rearmed.code == 0, rearmed.output
        fresh = await world.status()
        assert fresh['epoch']['epoch_id'] == rearmed.output['epoch_id'] != old_epoch
        assert (fresh['epoch']['phase'], fresh['stop']) == ('baseline', None)

        again = await world.operator(
            'rearm', '--expected-epoch', old_epoch, '--release', 'rel-over-the-old-epoch',
            '--policy-digest', live['epoch']['policy_digest'],
        )
        assert again.code == 1
        assert (await world.status())['epoch'] == fresh['epoch']


@pytest.mark.asyncio
async def test_one_throttled_call_sheds_the_worker_until_a_single_probe_reopens_it(
    tmp_path, build_memory_service, evidences,
) -> None:
    evidences(Boundary.RUNTIME_OPERATIONS, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.CANARY) as world:
        await world.tick()
        for _ in range(3):
            await world.amend(canary_arm=Arm.CONTROL)
        world.candidate.fault = throttled()
        assert (await world.amend(candidate=Candidate.VETO, canary_arm=Arm.TREATED))['routed'] == 'amended'
        world.candidate.fault = None
        calls = world.candidate.calls

        world.clock.advance(timedelta(seconds=59))
        await world.tick()
        assert (await world.status())['beats']['producer']['detail']['shed'] is True
        assert (await world.amend(candidate=Candidate.VETO, canary_arm=Arm.TREATED))['routed'] == 'amended'
        assert world.candidate.calls == calls

        world.clock.advance(timedelta(seconds=2))
        await world.tick()
        assert world.candidate.calls == calls + 1
        assert (await world.amend(candidate=Candidate.VETO, canary_arm=Arm.TREATED))['routed'] == 'stored'


@pytest.mark.asyncio
async def test_five_failed_probes_stop_the_epoch(tmp_path, build_memory_service, evidences) -> None:
    """Every failed pass spends the trials it asked about: two in the first, which is no probe, then one each."""
    evidences(Boundary.RUNTIME_OPERATIONS, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, phase=Phase.CANARY) as world:
        await world.tick()
        for _ in range(world.config.triage_rollout.failure_latch + 1):
            await world.amend(canary_arm=Arm.CONTROL)
        world.candidate.fault = throttled()
        for failed in range(1, world.config.triage_rollout.failure_latch + 1):
            await world.tick()
            producer = (await world.status())['beats']['producer']['detail']
            assert producer['candidate']['failures'] == failed
            world.clock.advance(timedelta(seconds=61))
        await assert_fault_stopped(world, 'probe_failures')
