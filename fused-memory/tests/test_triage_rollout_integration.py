"""One write-triage epoch end to end: the shadow-to-canary sequence, its safe stops, its report and its runtime.

Every test drives a ``triage_rollout_harness.World``, whose docstring says what
is real, what is substituted and what is injected. The per-write boundary rows
are in ``tests/test_triage_rollout_boundaries.py``.
``scripts/check-triage-rollout.py`` runs both files and requires a passing test
for every row.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
from fractions import Fraction
from typing import Any

import pytest
from _triage_gate_fixtures import SYNTHETIC
from triage_rollout_harness import (
    HEALTHY,
    NOTE_TEXT_MARK,
    Boundary,
    Candidate,
    Measurements,
    Polarity,
    WarmRenderer,
    World,
    kept_writes,
    rollout_world,
    separated_writes,
)
from triage_rollout_harness import evidences_fixture as evidences_fixture
from triage_rollout_harness import renderer_fixture as renderer_fixture

from fused_memory.maintenance.link_heal import Verdict
from fused_memory.maintenance.triage_cohort import Arm
from fused_memory.server.write_triage import KIND_KEY, PARENT_ID_KEY

pytestmark = pytest.mark.medium


async def write_swept_link(world: World, *, days: float) -> None:
    """At *days* after arming: one amendment through add_memory, and a sweep that rates its link useful."""
    world.at(days=days)
    await world.amend(verdict=Verdict.SAME)
    world.sweep()


async def assert_safely_stopped(world: World, *findings: str) -> None:
    """The epoch is stopped by the gates on exactly *findings*, alerted once, and serves baseline from now on."""
    status = await world.status()
    stop = status['stop']
    assert (status['epoch']['phase'], stop['cause'], stop['reason']) == ('stopped', 'policy_stop', 'gates')
    reasons = sorted({finding.partition('.')[0] for finding in findings})
    assert status['beats']['evaluation']['detail']['reasons'] == reasons
    (alert,) = await world.controller.control.alerts(limit=8)
    assert alert.report_id == stop['report_id']
    assert set(alert.facts['observed']) == set(alert.facts['required']) == set(findings)

    world.clock.advance(timedelta(days=2))
    settled = await world.evaluate()
    assert settled is not None and settled['outcome'] == 'inert'
    later = await world.status()
    assert (later['epoch'], later['transitions'], later['stop']) == (status['epoch'], status['transitions'], stop)
    (filed,) = world.filed_escalations()
    assert stop['report_id'] in filed['detail']
    assert NOTE_TEXT_MARK not in str(filed)

    ack = await world.amend(candidate=Candidate.VETO)
    assert ack['routed'] == 'amended'


@pytest.mark.asyncio
async def test_a_healthy_baseline_promotes_itself_to_shadow(tmp_path, build_memory_service, evidences) -> None:
    evidences(Boundary.REPORT_AUTHORITY, Polarity.POSITIVE)
    async with rollout_world(tmp_path, build_memory_service) as world:
        await write_swept_link(world, days=3)
        early = await world.evaluate()
        assert early is not None and (early['outcome'], early['reasons']) == ('wait', ['awaiting_days'])

        await write_swept_link(world, days=7.5)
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


@pytest.mark.asyncio
@pytest.mark.parametrize(('measurements', 'finding'), [
    pytest.param(
        replace(HEALTHY, fail_open=None), 'missing_measurement.fail_open_rise', id='baseline-fail-open-unmeasured',
    ),
    pytest.param(
        replace(HEALTHY, baseline_overdue_repair_max=None), 'missing_measurement.repair_backlog',
        id='baseline-repair-maximum-unmeasured',
    ),
    pytest.param(
        replace(HEALTHY, baseline_readers_live=False), 'missing_instrumentation.readers',
        id='baseline-readers-unproven',
    ),
])
async def test_rollout_safe_stop(
    tmp_path, build_memory_service, evidences, measurements: Measurements, finding: str,
) -> None:
    evidences(Boundary.REPORT_AUTHORITY, Polarity.NEGATIVE)
    async with rollout_world(tmp_path, build_memory_service, measurements=measurements) as world:
        for days in (3, 7.5):
            await write_swept_link(world, days=days)
            await world.evaluate()
        await assert_safely_stopped(world, finding)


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


async def assert_shadow_report(world: World, report_id: str) -> None:
    """The frozen report is :data:`SHADOW_COHORT`'s own arithmetic, with the visible misfiles beside it."""
    metrics = (await world.report(report_id))['metrics']
    spec = SHADOW_COHORT
    matched = spec.matched_wrong + spec.matched_useful
    kept_wrong, kept = spec.matched_wrong - spec.vetoed_wrong, matched - spec.vetoed_wrong - spec.vetoed_useful
    previews = spec.preview_wrong + spec.preview_useful
    assert (metrics['writes'], metrics['matched'], metrics['matched_wrong']) == (1000, matched, spec.matched_wrong)
    assert (metrics['retained'], metrics['retained_wrong']) == (kept, kept_wrong) == (470, 125)
    before = percent(spec.matched_wrong, matched)
    assert metrics['d'] == pytest.approx(before - percent(kept_wrong, kept))
    assert metrics['d_lower'] > 0
    assert metrics['d_visible'] == pytest.approx(before - percent(kept_wrong + spec.preview_wrong, kept + previews))
    for slot, reader in enumerate(('opus', 'astra')):
        assert metrics[f'reader.{reader}.avoided'] == spec.avoided[slot]
        assert metrics[f'reader.{reader}.lost'] == spec.lost[slot]
        assert (metrics[f'reader.{reader}.previews'], metrics[f'reader.{reader}.distracting']) == (previews, 0)
    assert metrics['decorated_read_extra_p95_ms'] == HEALTHY.decorated_read_extra_p95_ms
    assert metrics['add_p95_extra_ms'] == HEALTHY.add_p95_extra_ms
    assert metrics['fail_open_rise_points'] == 0.0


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
        await assert_shadow_report(world, decision['report_id'])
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
