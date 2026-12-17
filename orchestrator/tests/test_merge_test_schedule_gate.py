"""The rotating merge test schedule at the merge gate, record-only (plans/rotating-merge-test-schedule-prd.md §7).

Each ``scenario_<N>`` test is §7's row N, driven through the lane's public entry
``merge_lane/post_merge_verify.py::run_post_merge_verify`` on a real repository, with the landing recorded through
``merge_test_schedule/record.py::record_landing``. The scene is ``_merge_test_schedule_gate_scene.py``.
This module imports merge_lane, so the merge-lane ratchet counts its private reads: it makes none.
"""
from __future__ import annotations

import asyncio
import dataclasses
import sqlite3
from datetime import UTC, datetime

import pytest
from _merge_lane_fakes import FakeVerifier, passes
from _merge_test_schedule_gate_scene import (
    A_CONFTEST,
    A_FILES,
    B_FILES,
    GUARD_FILES,
    PREFIXES,
    TEST_FILES,
    A,
    B,
    GateScene,
    RoundTripRemote,
    answering,
    green,
    open_gate_scene,
    red,
)
from _scene_git import git
from shared.run_events import EventType

from orchestrator.flake_ledger import (
    FlakeCallSite,
    FlakeSuppression,
    FlakeVerdict,
    ledger_db_path,
    record_flake_occurrence,
)
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.main_health_probe import classify_main_health_red
from orchestrator.merge_test_schedule.model import FileClass, RunReason
from orchestrator.merge_test_schedule.plan import (
    FileDecision,
    MergeTestSelection,
    ScheduleUnavailable,
    ScheduleUnavailableReason,
    excluded_bits,
    is_rotation_turn,
)
from orchestrator.merge_test_schedule.record import (
    ScheduledDispatch,
    ScheduleTree,
    main_probe_answered,
    next_heat_cursor,
    plan_at,
    plan_dispatch,
    schedule_status,
)
from orchestrator.merge_test_schedule.state import (
    advance_cursor,
    read_would_leaks,
    schedule_db_path,
)
from orchestrator.verify_runner import LocalRunner

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

BOUND = 8
# How long the verify may legitimately take to be entered on a loaded host.
_ENTRY_TIMEOUT = 30.0
NON_GUARD_FILES = tuple(sorted((*A_FILES, *B_FILES)))


def _now() -> datetime:
    return datetime.now(UTC)


def _cursor(scene: GateScene) -> int:
    return schedule_status(scene.config, None)['cursor']


async def _covered_and_landed(scene: GateScene, task_id: str = 'cold') -> str:
    """A cold green verify of a README change, landed: every file covered at the landed tip, one move recorded."""
    merged = scene.merge(task_id, {'README.md': f'# {task_id}\n'})
    verified = await scene.verify(merged, answering(green()))
    assert verified.outcome is None
    await scene.land(verified)
    assert set(scene.coverage()) == set(TEST_FILES)
    return merged.merge_sha


async def _plan(scene: GateScene, tree, *, cursor: int | None = None) -> Planned:
    """The schedule's plan for *tree*: a fresh dispatch, or the pure re-plan at *cursor*."""
    schedule_tree = ScheduleTree.of(tree, [tree])
    if cursor is None:
        dispatch = await plan_dispatch(scene.config, scene.modules, schedule_tree, now=_now())
    else:
        dispatch = await plan_at(scene.config, scene.modules, schedule_tree, cursor, now=_now())
    assert dispatch is not None and dispatch.selection is not None, dispatch
    return Planned(dispatch, dispatch.selection)


@dataclasses.dataclass(frozen=True)
class Planned:
    dispatch: ScheduledDispatch
    selection: MergeTestSelection


def _decision(planned: Planned, path: str) -> FileDecision:
    return next(decision for decision in planned.selection.decisions if decision.path == path)


async def _advance_cursor_to(scene: GateScene, value: int) -> None:
    while _cursor(scene) < value:
        await advance_cursor(scene.store)


async def test_scenario_1_cold_start_runs_everything_then_covers_it(tmp_path):
    scene = await open_gate_scene(tmp_path)
    merged = scene.merge('t1', {'README.md': '# t1\n'})

    verified = await scene.verify(merged, answering(green()))

    assert verified.outcome is None
    block = scene.block()
    assert block['status'] == 'planned'
    runs = scene.run_of(block, merged.merge_sha)
    # Every file has no coverage; the gate-only module's file runs for its own reason first (decision L6).
    assert {path: runs[path] for path in NON_GUARD_FILES} == dict.fromkeys(NON_GUARD_FILES, RunReason.NO_COVERAGE)
    assert {path: runs[path] for path in GUARD_FILES} == dict.fromkeys(GUARD_FILES, RunReason.GATE_ONLY)
    assert scene.coverage() == dict.fromkeys(TEST_FILES, merged.merge_sha)

    following = scene.merge('t2', {'README.md': '# t2\n'})
    await scene.verify(following, answering(green()))
    assert scene.excluded(scene.block(), following.merge_sha)


async def test_scenario_2_no_fit_is_unavailable_and_the_verdict_stands(tmp_path):
    scene = await open_gate_scene(tmp_path, fit=False)
    merged = scene.merge('t1', {'README.md': '# t1\n'})

    verified = await scene.verify(merged, answering(green()))

    assert verified.outcome is None
    assert verified.verdict.passed
    block = scene.block()
    assert (block['status'], block['reason'], block['mode']) == ('unavailable', 'no_model_fit', 'log')
    assert 'run_reasons' not in block
    planned = verified.scheduled.planned
    assert isinstance(planned, ScheduleUnavailable)
    assert planned.reason is ScheduleUnavailableReason.NO_MODEL_FIT


async def test_scenario_2_a_locked_store_is_unavailable_and_nothing_raises(tmp_path):
    scene = await open_gate_scene(tmp_path)
    merged = scene.merge('t1', {'README.md': '# t1\n'})
    conn = sqlite3.connect(scene.store.path, isolation_level=None)
    conn.execute('BEGIN EXCLUSIVE')
    try:
        verified = await scene.verify(merged, answering(green()))
    finally:
        conn.execute('ROLLBACK')
        conn.close()

    assert verified.outcome is None
    planned = verified.scheduled.planned
    assert isinstance(planned, ScheduleUnavailable)
    assert planned.reason in {ScheduleUnavailableReason.STATE_UNREADABLE, ScheduleUnavailableReason.CURSOR_UNAVAILABLE}
    block = scene.block()
    assert (block['status'], block['reason']) == ('unavailable', planned.reason.value)


async def test_scenario_4_a_restart_replans_the_rows_selection_at_its_cursor(tmp_path):
    scene = await open_gate_scene(tmp_path)
    await _covered_and_landed(scene)
    merged = scene.merge('t2', {'README.md': '# t2\n'})
    # A verdict with no units credits nothing, so the store the re-plan reads is the one the dispatch read.
    await scene.verify(merged, FakeVerifier(passes()))
    block = scene.block()

    again = await _plan(scene, scene.tree(merged), cursor=block['cursor'])

    assert again.selection.enumeration_digest == block['enumeration_digest']
    assert excluded_bits(again.selection) == block['excluded_bits']
    assert scene.excluded(block, merged.merge_sha)


async def test_scenario_5_only_the_green_modules_files_are_covered(tmp_path):
    scene = await open_gate_scene(tmp_path)
    merged = scene.merge('t1', {'README.md': '# t1\n'})

    verified = await scene.verify(merged, answering(red({A: [A_FILES[0]]}, modules=(A, B))))

    assert verified.outcome is not None and verified.outcome.status == 'blocked'
    assert scene.coverage() == dict.fromkeys(B_FILES, merged.merge_sha)


async def test_scenario_6_a_cancelled_verify_on_a_files_turn_covers_nothing(tmp_path):
    scene = await open_gate_scene(tmp_path)
    landed = await _covered_and_landed(scene)
    f = B_FILES[2]
    turn = next_heat_cursor(f, _cursor(scene), BOUND)
    await _advance_cursor_to(scene, turn - 1)
    merged = scene.merge('t2', {'README.md': '# t2\n'})
    verifier = answering(green(), release=asyncio.Event())

    running = asyncio.create_task(scene.verify(merged, verifier))
    await asyncio.wait_for(verifier.await_entry(), timeout=_ENTRY_TIMEOUT)
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running

    assert _cursor(scene) == turn
    assert scene.coverage()[f] == landed
    for i in range(BOUND - 1):
        await scene.move(tag=str(i))
    following = scene.merge('t3', {'README.md': '# t3\n'})
    assert _decision(await _plan(scene, scene.tree(following)), f).run is RunReason.BOUND


async def test_scenario_7_a_stacked_tree_counts_the_entry_below_it(tmp_path):
    scene = await open_gate_scene(tmp_path)
    await _covered_and_landed(scene)
    for i in range(BOUND - 2):
        await scene.move(tag=str(i))
    first_cursor = _cursor(scene) + 1
    f = next(path for path in NON_GUARD_FILES if not is_rotation_turn(path, first_cursor, BOUND))
    t1 = scene.merge('t1', {'README.md': '# t1\n'})
    t2 = scene.merge('t2', {'a/src/x.py': 'X = 2\n'}, onto=t1.merge_sha)
    t1_tree = scene.tree(t1)

    v1 = await scene.verify(t1, answering(green()), tree=t1_tree)
    t1_runs = scene.run_of(scene.block(), t1.merge_sha)
    v2 = await scene.verify(t2, answering(green()), tree=scene.tree(t2, built_on=[t1]), live_trees=[t1_tree])
    t2_block = scene.block()

    assert t1_runs[f] is None
    assert scene.run_of(t2_block, t2.merge_sha)[f] is RunReason.BOUND
    assert t2_block['new_members'] == 2
    assert v2.outcome is None
    check = await scene.land(v1)
    assert check is not None and check.breaches == ()
    assert scene.events.fetch_events_by_type(EventType.merge_schedule_bound_breach) == []


async def test_scenario_8_a_left_out_bound_due_file_is_a_breach_event_and_one_l1(tmp_path):
    scene = await open_gate_scene(tmp_path)
    await _covered_and_landed(scene)
    for i in range(BOUND - 1):
        await scene.move(tag=str(i))
    f = A_FILES[3]
    merged = scene.merge('t1', {'README.md': '# t1\n'})
    planned = await _plan(scene, scene.tree(merged))
    assert _decision(planned, f).run is RunReason.BOUND
    left_out = tuple(
        dataclasses.replace(decision, run=None) if decision.path == f else decision
        for decision in planned.selection.decisions
    )
    hand_built = dataclasses.replace(
        planned.dispatch, planned=dataclasses.replace(planned.selection, decisions=left_out),
    )

    moved_from = scene.head()
    git(scene.root, 'merge', '-q', '--ff-only', merged.merge_sha)
    check = await scene.record(hand_built, merged.merge_sha, moved_from=moved_from, members=1, task_id='t1')

    assert check is not None and [breach.path for breach in check.breaches] == [f]
    (event,) = scene.events.fetch_events_by_type(EventType.merge_schedule_bound_breach)
    assert event['data']['count'] == 1
    assert event['data']['breaches'] == [{'path': f, 'uncovered': BOUND - 1, 'bound': BOUND}]
    (escalation,) = scene.escalations.get_pending()
    assert (escalation.category, escalation.level) == ('merge_schedule_bound_breach', 1)
    assert f in escalation.summary
    assert f'{f}: {BOUND - 1} moves uncovered, bound N={BOUND}' in escalation.detail
    following = scene.merge('t2', {'README.md': '# t2\n'})
    assert _decision(await _plan(scene, scene.tree(following)), f).run is RunReason.BOUND


async def test_scenario_9_two_direct_commits_are_one_unrecorded_advance(tmp_path):
    scene = await open_gate_scene(tmp_path)
    await _covered_and_landed(scene)
    t = B_FILES[0]
    scene.commit_on_main({t: 'def test_b0(): assert True\n'}, 'edit a test')
    scene.commit_on_main({A_CONFTEST: '# a conftest, edited\n'}, 'edit a conftest')
    failing = B_FILES[1]
    merged = scene.merge('t1', {'README.md': '# t1\n'})

    await scene.verify(merged, answering(red({B: [failing]})))

    block = scene.block()
    runs = scene.run_of(block, merged.merge_sha)
    assert runs[t] is RunReason.CHANGED
    assert {path: runs[path] for path in A_FILES} == dict.fromkeys(A_FILES, RunReason.HELPER_CHANGED)
    assert block['helper_changed'] == [A]
    (entry,) = block['failing']
    # One new member, and the two direct commits above the newest move count as one unrecorded advance.
    assert (entry['path'], entry['uncovered_members']) == (failing, 2)


async def test_scenario_10_a_modified_and_an_added_test_file_are_changed(tmp_path):
    scene = await open_gate_scene(tmp_path)
    added = 'b/tests/test_new.py'
    merged = scene.merge('t1', {B_FILES[0]: 'def test_b0(): assert 1\n', added: 'def test_new(): pass\n'})

    await scene.verify(merged, answering(green()))

    runs = scene.run_of(scene.block(), merged.merge_sha)
    assert (runs[B_FILES[0]], runs[added]) == (RunReason.CHANGED, RunReason.CHANGED)
    assert {path: runs[path] for path in GUARD_FILES} == dict.fromkeys(GUARD_FILES, RunReason.GATE_ONLY)


async def test_scenario_11_log_a_remote_reports_on_the_selection_and_runs_everything(tmp_path):
    scene = await open_gate_scene(tmp_path)
    await _covered_and_landed(scene)
    merged = scene.merge('t1', {'README.md': '# t1\n'})
    remote = RoundTripRemote(scene)

    verified = await scene.verify(merged, FakeVerifier(), runner=remote)

    assert verified.outcome is None
    block = scene.block()
    excluded = scene.excluded(block, merged.merge_sha)
    assert excluded
    assert block['remote_report'] == {'digest_matched': True, 'would_exclude': len(excluded)}
    (spec,) = remote.specs
    assert spec.test_selection == verified.scheduled.wire
    assert remote.scoped_modules == [PREFIXES]


async def test_scenario_11_log_a_local_dispatch_carries_no_selection_in_its_spec(tmp_path, monkeypatch):
    scene = await open_gate_scene(tmp_path)
    await _covered_and_landed(scene)
    specs = []
    run_merge_verify = LocalRunner.run_merge_verify

    async def recording(runner, merge_sha, spec, *args, **kwargs):
        specs.append(spec)
        return await run_merge_verify(runner, merge_sha, spec, *args, **kwargs)

    monkeypatch.setattr(LocalRunner, 'run_merge_verify', recording)
    merged = scene.merge('t1', {'README.md': '# t1\n'})

    verified = await scene.verify(merged, answering(green()))

    assert [spec.test_selection for spec in specs] == [None]
    report = verified.verdict.schedule_report
    assert report is not None and report.digest_matched
    assert scene.block()['remote_report'] is None


async def test_scenario_13_a_batch_of_12_runs_the_median_file_for_value(tmp_path):
    costly = B_FILES[5]
    scene = await open_gate_scene(tmp_path, seconds=lambda path: 700.0 if path == costly else 3.45)
    await _covered_and_landed(scene)
    merged = scene.merge('t1', {'README.md': '# t1\n'})

    await scene.verify(merged, answering(green()), tree=scene.tree(merged, extra_members=11))

    block = scene.block()
    assert block['new_members'] == 12
    runs = scene.run_of(block, merged.merge_sha)
    assert runs[A_FILES[0]] is RunReason.VALUE
    expected = RunReason.ROTATION if is_rotation_turn(costly, block['cursor'], BOUND) else None
    assert runs[costly] is expected


class _ProbeAborted(BaseException):
    """Escapes every ``except Exception`` on the probe's path, as a raising probe would."""


class _AbortingGitOps(GitOps):
    async def get_main_sha(self) -> str:
        raise _ProbeAborted('the probe was cut off')


def _isolation_reds(scene: GateScene, paths, observed_at: datetime) -> None:
    record_flake_occurrence(
        ledger_db_path(scene.root), scene.config.fused_memory.project_id,
        FlakeSuppression(
            verdict=FlakeVerdict.fails_in_isolation, test_ids=tuple(f'{path}::test_x' for path in paths),
            observed_at=observed_at.isoformat(), call_site=FlakeCallSite.merge_gate, runner='local',
            psi_cpu_some10=None, unconfirmable_reason=None,
        ),
        merge_sha=None, task_id=None,
    )


async def test_scenario_14_a_red_only_left_out_files_failed_is_a_would_leak(tmp_path):
    scene = await open_gate_scene(tmp_path)
    await _covered_and_landed(scene)
    cursor = _cursor(scene)
    leaked = tuple(
        path for path in A_FILES
        if not is_rotation_turn(path, cursor + 1, BOUND) and not is_rotation_turn(path, cursor + 2, BOUND)
    )[:2]
    assert len(leaked) == 2
    merged = scene.merge('t1', {'README.md': '# t1\n'})
    verifier = answering(red({A: list(leaked)}))

    first = await scene.verify(merged, verifier)

    assert first.outcome is not None and first.outcome.status == 'blocked'
    assert [call.module_configs for call in verifier.verify_calls] == [tuple(scene.modules)]
    rows = await read_would_leaks(scene.store)
    assert sorted(row.file for row in rows) == sorted(leaked)
    assert {row.settled for row in rows} == {False}
    assert {row.run_key for row in rows} == {first.scheduled.run_key}

    probing = dataclasses.replace(
        merged.req, config=scene.config.model_copy(update={'escalate_preexisting_main_break': True}),
    )
    answered = await classify_main_health_red(
        scene.git_ops, probing, first.verdict, scene.events, escalation_queue=scene.escalations,
        on_answer=lambda preexisting: main_probe_answered(first.scheduled, preexisting=preexisting),
    )
    assert answered is None
    assert {row.settled for row in await read_would_leaks(scene.store)} == {True}

    again = scene.merge('t1', {'README.md': '# t1 again\n'})
    second = await scene.verify(again, answering(red({A: list(leaked)})))
    with pytest.raises(_ProbeAborted):
        await classify_main_health_red(
            _AbortingGitOps(scene.config.git, scene.root), probing, second.verdict, scene.events,
            escalation_queue=scene.escalations,
            on_answer=lambda preexisting: main_probe_answered(second.scheduled, preexisting=preexisting),
        )
    later = [row for row in await read_would_leaks(scene.store) if row.run_key == second.scheduled.run_key]
    assert sorted(row.file for row in later) == sorted(leaked)
    assert {row.settled for row in later} == {False}
    assert {row.joined_to for row in later} == {first.scheduled.run_key}

    _isolation_reds(scene, leaked, _now())
    tree = scene.tree(again)
    for path in leaked:
        (row,) = (row for row in later if row.file == path)
        assert row.heat_from_cursor is not None
        below = await _plan(scene, tree, cursor=row.heat_from_cursor - 1)
        at = await _plan(scene, tree, cursor=row.heat_from_cursor)
        assert _decision(below, path).cls is not FileClass.RECENT_RED
        assert _decision(at, path).cls is FileClass.RECENT_RED


async def test_scenario_44_a_batch_and_a_cut_walk_are_one_move_each(tmp_path):
    scene = await open_gate_scene(tmp_path)
    await _covered_and_landed(scene)
    batch = scene.merge('batch', {'README.md': '# batch of 8\n'})
    v_batch = await scene.verify(batch, answering(green()), tree=scene.tree(batch, extra_members=7))
    left_out = scene.excluded(scene.block(), batch.merge_sha)
    assert left_out
    await scene.land(v_batch, members=8)
    walk = scene.merge('walk', {'README.md': '# walk of 5, cut after 2\n'})
    v_walk = await scene.verify(walk, answering(green()), tree=scene.tree(walk, extra_members=4))
    await scene.land(v_walk, members=2)

    moves = scene.moves()
    assert [(tip, members) for tip, members, _key in moves[-2:]] == [(batch.merge_sha, 8), (walk.merge_sha, 2)]
    assert [key for _tip, _members, key in moves[-2:]] == [v_batch.scheduled.run_key, v_walk.scheduled.run_key]
    following = scene.merge('next', {'README.md': '# next\n'})
    planned = await _plan(scene, scene.tree(following))
    assert {_decision(planned, path).run for path in left_out} <= {None, RunReason.ROTATION}


_FORCED = {'changed', 'helper_changed', 'full_breadth', 'must_run', 'no_coverage'}


async def test_scenario_47_a_requests_conftest_change_is_recorded_and_forces_nothing(tmp_path):
    scene = await open_gate_scene(tmp_path)
    await _covered_and_landed(scene)
    merged = scene.merge('t1', {A_CONFTEST: '# a conftest, changed by the request\n'})

    await scene.verify(merged, answering(green()))

    block = scene.block()
    assert block['helper_changed'] == [A]
    assert block['root_input_changed'] is False
    assert not _FORCED & set(block['by_reason'])


async def test_scenario_47_a_requests_lockfile_change_is_recorded_and_forces_nothing(tmp_path):
    scene = await open_gate_scene(tmp_path)
    await _covered_and_landed(scene)
    merged = scene.merge('t1', {'uv.lock': 'lock 1\n'})

    await scene.verify(merged, answering(green()))

    block = scene.block()
    assert block['root_input_changed'] is True
    assert not _FORCED & set(block['by_reason'])


async def test_scenario_47_a_direct_lockfile_commit_shows_on_the_next_trees_block(tmp_path):
    scene = await open_gate_scene(tmp_path)
    await _covered_and_landed(scene)
    scene.commit_on_main({'uv.lock': 'lock 2\n'}, 'bump the lock directly')
    merged = scene.merge('t1', {'README.md': '# t1\n'})

    await scene.verify(merged, answering(green()))

    assert scene.block()['root_input_changed'] is True


async def test_mode_off_is_byte_identical(tmp_path):
    off = await open_gate_scene(tmp_path / 'off', mode='off', fit=False)
    log = await open_gate_scene(tmp_path / 'log', mode='log')
    verified = []
    for scene in (off, log):
        merged = scene.merge('t1', {'README.md': '# t1\n'})
        verified.append(await scene.verify(merged, answering(green())))
    in_off, in_log = verified

    assert in_off.outcome == in_log.outcome
    assert in_off.verdict == in_log.verdict
    assert in_off.verdict.schedule_report is None and in_off.verdict.schedule_dispatch is None
    assert all('schedule' not in row['data'] for row in off.merge_verify_rows())
    assert 'schedule' in log.merge_verify_rows()[-1]['data']
    assert not schedule_db_path(off.root).exists()


async def test_a_raising_probe_answer_hook_changes_no_outcome(tmp_path):
    scene = await open_gate_scene(tmp_path, escalate_preexisting_main_break=True)
    merged = scene.merge('t1', {'README.md': '# t1\n'})
    failing = red({A: [A_FILES[0]]})
    heard: list[bool] = []

    async def raising(preexisting: bool) -> None:
        heard.append(preexisting)
        raise RuntimeError('the hook broke')

    answered = await classify_main_health_red(
        scene.git_ops, merged.req, failing, scene.events, escalation_queue=scene.escalations, on_answer=raising,
    )

    assert answered is None
    assert heard == [False]
