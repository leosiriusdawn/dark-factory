"""Phase-3 integration gate: one provider storm across every role, the steward and the watcher.

PRD plans/server-side-api-error-handling-prd.md task π, boundary rows 11-13.
One run of ``_api_outage_phase3_harness.run_full_storm`` drives a cast through
the real harness scheduler, the real workflow, the real cap-retry executor and
the harness's provider-health gate on one simulated clock, while the provider
is down and after it recovers. The helpers below each judge one row from the
run's ledger; every message names its row.

Row 12 is asserted only in its surviving arm: park-stop never trips. Its
auto-resume arm was retired with the scheduler pause (task 4688).
"""

from __future__ import annotations

from itertools import groupby
from pathlib import Path

import pytest
from _api_outage_phase3_harness import StormLedger, run_full_storm
from escalation.categories import EscalationCategory

from orchestrator.agents.roles import reviewers_for
from orchestrator.api_health_policy import is_api_attributed
from orchestrator.workflow import WorkflowOutcome

pytestmark = pytest.mark.medium


@pytest.mark.asyncio
@pytest.mark.usefixtures('code_default_config')
async def test_full_storm_rows_11_to_13_hold_in_one_harness_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    ledger = await run_full_storm(tmp_path, monkeypatch)

    _assert_premises(ledger)
    _assert_storm_reports(ledger)
    _assert_row_11_record(ledger)
    _assert_row_11_throttle(ledger)
    _assert_row_11_steward(ledger)
    _assert_row_11_watcher(ledger)
    _assert_row_12_park_stop_never_trips(ledger)
    _assert_no_per_task_l1_storm(ledger)
    _assert_recovery(ledger)


def _assert_premises(ledger: StormLedger) -> None:
    config = ledger.config
    api_health = config.api_health
    assert api_health.enabled, 'premise: the breaker is enabled'
    assert (
        api_health.window_secs, api_health.min_failures, api_health.min_distinct_tasks,
        api_health.failure_rate_threshold, api_health.max_open_before_l2_hours,
    ) == (600, 8, 3, 0.5, 2.0), f'premise: api_health is at package defaults, got {api_health!r}'
    assert config.park_stop_enabled, 'premise: park-stop is enabled'
    assert ledger.park_stop_wired, 'premise: the on_park_stop_trip callback is wired'
    worst = max(d.transient_requeue_count for d in ledger.dispatches)
    assert worst < config.transient_requeue_cap, (
        f'premise: no member reaches the transient requeue cap ({config.transient_requeue_cap}); '
        f'the worst reached {worst}'
    )


def _assert_storm_reports(ledger: StormLedger) -> None:
    rows = ledger.api_errors
    assert rows, 'row 11: the storm wrote no api_error rows'
    statuses = {row.status for row in rows}
    assert statuses == {529}, f'row 11: every api_error row is a 529, got {sorted(statuses)}'
    roles = {row.role for row in rows}
    reviewers = {r.name for r in reviewers_for(ledger.config.review.reviewer_briefing)}
    missing = ({'implementer'} | reviewers) - roles
    assert not missing, f'row 11: the storm crossed roles, but {sorted(missing)} never reported a 5xx'
    first_open = next((i for i, row in enumerate(rows) if row.state_after == 'Open'), None)
    assert first_open is not None, 'row 11: no api_error row records the trip to Open'
    before = {row.task_id for row in rows[:first_open + 1] if row.task_id is not None}
    assert len(before) >= 3, f'row 11: the trip needed 3 distinct tasks, but only {sorted(before)} had reported'



def _assert_row_11_record(ledger: StormLedger) -> None:
    records = ledger.api_degraded
    assert len(records) == 1, f'row 11: one api_degraded record for the outage, got {len(records)}'
    [record] = records
    assert (record.category, record.level) == (EscalationCategory.API_DEGRADED, 1), (
        f'row 11: the outage record is an api_degraded L1, got {(record.category, record.level)}'
    )
    degraded_waves = [w for w in ledger.waves if w.started_degraded]
    not_pending = [w.started_at for w in degraded_waves if w.api_degraded_pending != (record.id,)]
    assert not not_pending, f'row 11: the record was not the one pending at degraded waves {not_pending}'
    assert (record.status, record.resolution_class) == ('resolved', 'benign'), (
        f'row 11: the close resolves the record benign, got {(record.status, record.resolution_class)}'
    )
    level_2 = [esc.id for esc in ledger.escalations if esc.level >= 2]
    assert not level_2, f'row 11: the outage escalated past L1: {level_2}'


def _assert_row_11_throttle(ledger: StormLedger) -> None:
    waves = ledger.waves
    assert waves, 'row 11: the run recorded no waves'
    over_admitted = [
        (w.started_at, w.admitted) for w in waves if w.started_degraded and len(w.admitted) != 1
    ]
    assert not over_admitted, f'row 11: a degraded wave admitted other than one probe: {over_admitted}'
    assert any(w.started_degraded and len(w.due) >= 2 for w in waves), (
        'row 11: no degraded wave started with two or more due, so the throttle was never the limit'
    )
    short = [
        (w.started_at, w.due, w.admitted)
        for w in waves if not w.started_degraded and set(w.admitted) != set(w.due)
    ]
    assert not short, f'row 11: a Closed wave did not admit everything due: {short}'
    assert len(waves[0].admitted) >= 2, f'row 11: the first wave admitted {waves[0].admitted}'
    runs = [degraded for degraded, _ in groupby(w.started_degraded for w in waves)]
    assert runs == [False, True, False], (
        f'row 11: the gate runs Closed, degraded, Closed once; the wave runs were {runs}'
    )
    first_after_close = next(
        w for i, w in enumerate(waves)
        if i > 0 and not w.started_degraded and waves[i - 1].started_degraded
    )
    assert len(first_after_close.admitted) >= 2, (
        f'row 11: full dispatch resumes after the close, but the first wave admitted '
        f'{first_after_close.admitted}'
    )
    assert ledger.gate_state_at_end == 'Closed', f'row 11: the gate ends {ledger.gate_state_at_end}'


def _assert_row_11_steward(ledger: StormLedger) -> None:
    steward_member = ledger.cast.steward
    iterations = ledger.config.max_execute_iterations
    assert iterations >= 10, f'premise: max_execute_iterations is {iterations}'
    down = [d for d in ledger.dispatches_of(steward_member) if not d.provider_up_at_start]
    assert down, 'row 11: the steward-eligible member was never dispatched while the provider was down'
    exhausted = down[0]
    assert exhausted.agent_calls.get('implementer') == iterations, (
        f'row 11: the 5xx member ran {exhausted.agent_calls} before exhausting, not {iterations} '
        'implementer iterations'
    )
    l0s = [esc for esc in ledger.escalations_by_task[steward_member] if esc.level == 0]
    assert [(esc.summary, esc.category) for esc in l0s] == [
        ('Execution iterations exhausted', 'task_failure'),
    ], f'row 11: the 5xx member files one iterations-exhausted L0, got {[(e.summary, e.category) for e in l0s]}'
    assert l0s[0].status == 'resolved', f'row 11: the 5xx L0 ends {l0s[0].status}'

    deferring_at = [i for i, s in enumerate(ledger.settles) if steward_member in s.deferring]
    assert deferring_at, 'row 11: the 5xx member never deferred its steward'
    first = ledger.settles[deferring_at[0]]
    assert first.gate_degraded, 'row 11: the 5xx member deferred its steward with the gate Closed'
    assert all(ledger.settles[i].gate_degraded for i in deferring_at), (
        'row 11: the 5xx member was still deferring once the gate had closed'
    )
    freed = [
        w for w in ledger.waves[first.wave_index + 1:]
        if w.started_degraded and w.admitted and steward_member not in w.admitted
    ]
    assert freed, 'row 11: no degraded wave admitted a probe while the 5xx member deferred'

    calls = ledger.steward_calls[steward_member]
    assert len(calls) == 1, f'row 11: the 5xx steward started {len(calls)} times, not once'
    assert not calls[0].gate_degraded, 'row 11: the 5xx steward started while the gate was degraded'
    report = exhausted.report
    assert (report.outcome, report.api_error_status) == (WorkflowOutcome.REQUEUED, 529), (
        f'row 11: the 5xx block ends REQUEUED 529, got {(report.outcome, report.api_error_status)}'
    )
    assert ledger.final_status[steward_member] == 'done', 'row 11: the 5xx member did not finish done'


def _assert_row_11_watcher(ledger: StormLedger) -> None:
    seeded_id = ledger.seeded_l1_id
    assert seeded_id is not None, 'premise: the scenario seeds an API-attributed L1'
    for when, seeded in (('start', ledger.seeded_l1_at_start), ('end', ledger.seeded_l1_at_end)):
        assert seeded is not None and seeded.id == seeded_id, f'premise: no seeded L1 at the {when}'
        assert (seeded.status, seeded.level) == ('pending', 1), (
            f'premise: the seeded L1 is a pending L1 at the {when}, got {(seeded.status, seeded.level)}'
        )
        assert is_api_attributed(seeded), f'premise: the seeded L1 is API-attributed at the {when}'
    passes = {p.label: p for p in ledger.watcher_passes}
    assert sorted(passes) == ['degraded', 'restored'], f'row 11: watcher passes {sorted(passes)}'

    degraded = passes['degraded']
    assert degraded.gate_degraded_at_start, 'row 11: the degraded watcher pass found the gate Closed'
    assert ledger.cast.steward in degraded.deferring_at_start, (
        'row 11: the degraded watcher pass ran with no steward deferring'
    )
    [api_degraded] = ledger.api_degraded
    assert degraded.actionable_l1_ids == frozenset({seeded_id, api_degraded.id}), (
        f'row 11: the outage\'s own L1s are the only actionable ones, got {sorted(degraded.actionable_l1_ids)}'
    )
    assert degraded.watcher_calls == (), (
        f'row 11: the degraded rotation launched {len(degraded.watcher_calls)} watcher invocations'
    )
    assert degraded.sleeps == (ledger.config.watcher_empty_queue_poll_secs,), (
        f'row 11: the deferred rotation sleeps one poll, slept {degraded.sleeps}'
    )

    restored = passes['restored']
    assert not restored.gate_degraded_at_start, 'row 11: the restored watcher pass found the gate degraded'
    assert [(c.provider_up, c.success) for c in restored.watcher_calls] == [(True, True)], (
        f'row 11: the restored rotation makes one healthy watcher invocation, got {restored.watcher_calls}'
    )
    assert not restored.gate_degraded_at_end, 'row 11: the gate reopened after the restored rotation'
    watcher_errors = [row for row in ledger.api_errors if row.role == 'escalation-watcher-auto']
    assert not watcher_errors, f'row 11: the watcher reported 5xx: {watcher_errors}'


def _assert_row_12_park_stop_never_trips(ledger: StormLedger) -> None:
    paused_at = [w.started_at for w in ledger.waves if w.paused]
    assert not paused_at, f'row 12: the scheduler was paused at waves {paused_at}'
    assert not ledger.paused_at_end, 'row 12: the scheduler ends paused'
    wrongly_blocked = sorted(
        tid for tid, writes in ledger.status_writes.items()
        if 'blocked' in writes and tid not in ledger.cast.expected_blocks
    )
    assert not wrongly_blocked, f'row 12: a requeued storm member was written blocked: {wrongly_blocked}'
    park_stop = [esc.id for esc in ledger.escalations if esc.category == 'park_stop_exceeded']
    assert not park_stop, f'row 12: park-stop tripped: {park_stop}'


def _assert_no_per_task_l1_storm(ledger: StormLedger) -> None:
    per_task = {
        tid: [esc.id for esc in escs if esc.level >= 1]
        for tid, escs in ledger.escalations_by_task.items()
    }
    storm = {tid: ids for tid, ids in per_task.items() if ids}
    assert not storm, f'census: cast members filed L1s or higher: {storm}'
    allowed = {esc.id for esc in ledger.api_degraded}
    if ledger.seeded_l1_id is not None:
        allowed.add(ledger.seeded_l1_id)
    stray = sorted(esc.id for esc in ledger.escalations if esc.level == 1 and esc.id not in allowed)
    assert not stray, f'census: L1s beyond the api_degraded record and the seeded L1: {stray}'


def _assert_recovery(ledger: StormLedger) -> None:
    unfinished = {tid: s for tid, s in ledger.final_status.items() if s != 'done'}
    assert not unfinished, f'recovery: members did not finish done: {unfinished}'
    last_outcomes = {
        tid: ledger.dispatches_of(tid)[-1].report.outcome for tid in ledger.cast.all_ids
    }
    not_done = {tid: o for tid, o in last_outcomes.items() if o is not WorkflowOutcome.DONE}
    assert not not_done, f'recovery: last dispatches did not end DONE: {not_done}'
