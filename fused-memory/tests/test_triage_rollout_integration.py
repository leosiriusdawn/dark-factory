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

import pytest
from triage_rollout_harness import (
    HEALTHY,
    NOTE_TEXT_MARK,
    Boundary,
    Candidate,
    Measurements,
    Polarity,
    World,
    rollout_world,
)
from triage_rollout_harness import evidences_fixture as evidences_fixture

from fused_memory.maintenance.link_heal import Verdict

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
