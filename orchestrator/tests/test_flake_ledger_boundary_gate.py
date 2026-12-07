"""The flake ledger's boundary gate: ``plans/flake-ledger-prd.md`` §9's table, end to end.

This module IS §9's table, one class per row (task λ, 3795). Each row drives the
production PRODUCER of an observation and reads the production CONSUMER of it, over
real stores: the ledger in the scene's ``runs.db``, a real ``EventStore``, a real
``EscalationQueue``, the debt drain, the resolution sweep, the health sweep, the
report and the config reload. ``_flake_boundary_scene.py`` holds that wiring.

Which task produced each row's behaviour:

* B1, B2 — γ (3787), the merge boundary's effective module set;
* B3, B13 — ε (3789), the dispatcher-side recorder and the wire field;
* B4, B5 — δ (3788), the main-health probe's mu-fork flake gate;
* B6 — β + γ, the discriminator's unconfirmable verdict at the widened boundary;
* B7, B8 — ζ (3790), the debt invariant;
* B9 — η (3791), resolution and recurrence;
* B10, B11 — θ (3792), the ledger-health sweep;
* B12 — α, the ledger's never-fail-a-merge contract;
* B14 — κ (3794), the chronic-marker feed.

A red row whose scene capability exists is a defect in the producing module, fixed
there with the row as its reproducing test; a row is never loosened to pass.
"""

from __future__ import annotations

import dataclasses
import logging
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from _flake_boundary_scene import (
    ALPHA_ID,
    BETA_ID,
    DELTA_ID,
    MAIN_SHA,
    MERGE_SHA,
    FlakeBoundaryScene,
    ProbeWorktree,
    failing_result,
    passing_result,
)
from _flake_verify_answers import REMOTE, over_the_wire, remote_runner
from _merge_lane_fakes import FakeVerifier, VerifyScript
from escalation.categories import EscalationCategory

from orchestrator import verify
from orchestrator.config import ModuleConfig
from orchestrator.flake_debt_drain import REGRESSED_AFTER_RESOLUTION
from orchestrator.flake_health import HealthPassReport, non_convergence_sentinel
from orchestrator.flake_ledger import DebtRow, FlakeVerdict
from orchestrator.flake_report import render_report
from orchestrator.git_ops import WorktreeKind
from orchestrator.merge_lane.gates import PostMergePyrightResult
from orchestrator.merge_lane.main_health_probe import MAIN_HEALTH_RED_REASON_PREFIX
from orchestrator.merge_lane.types import MergeOutcome
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import run_merge_verify_on_worktree

pytestmark = pytest.mark.medium

#: The commit a de-flake owner's fix merged at.
FIX = 'f1' * 20

#: A fourth merge-gate test, so B11 has four distinct ones.
BETA_2_ID = 'beta/tests/test_b.py::test_b2'
#: Three offline-lane tests, none of them on the merge gate.
LANE_IDS = tuple(f'lane/tests/test_lane.py::test_{n}' for n in range(3))

#: A reify ``run_all.sh`` member its own retry-once keeps passing.
CHRONIC_MEMBER = 'test_reify_member.sh'
#: The JSONL ledger the chronic-marker path retired; nothing may read or write it.
RETIRED_JSONL = 'data/verify-logs/flaky-ledger.jsonl'

NON_CONVERGENCE = EscalationCategory.FLAKE_LEDGER_NON_CONVERGENCE
SYSTEMIC = EscalationCategory.FLAKE_LEDGER_SYSTEMIC

#: A health pass that ran, filed nothing and found nothing already filed.
QUIET_PASS = HealthPassReport(filed=(), deduped=0)


def _commands(modules: list[ModuleConfig] | tuple[ModuleConfig, ...]) -> list[tuple]:
    """A module set as the values a verify runs: prefix and its three commands, in order."""
    return [
        (m.prefix, m.test_command, m.lint_command, m.type_check_command) for m in modules
    ]


def _mu_fork_red() -> VerifyResult:
    """A merge red whose junit ids are exactly main's baseline: the mu fork's input."""
    return dataclasses.replace(
        failing_result(BETA_ID, ALPHA_ID), failing_test_ids=[BETA_ID, ALPHA_ID],
    )


async def _suppress_and_drain(scene: FlakeBoundaryScene, task_id: str) -> str:
    """One remote suppression of beta's test, observed now, then one drain pass; the
    debt row's owner afterwards."""
    observed_at = datetime.now(UTC).isoformat()
    runner = remote_runner(scene.suppressed_remote_result(BETA_ID, observed_at=observed_at))
    assert await scene.drive_merge(task_id, runner=runner) is None
    await scene.drain()
    row = scene.debt(BETA_ID)
    assert row is not None and row.owner_task_id is not None, row
    return row.owner_task_id


def _open_debt(scene: FlakeBoundaryScene, test_id: str) -> DebtRow:
    row = scene.debt(test_id)
    assert row is not None and row.resolved_at is None, row
    return row


def _opened(row: DebtRow) -> datetime:
    return datetime.fromisoformat(row.opened_at)


async def _remote_suppressions(
    scene: FlakeBoundaryScene, test_ids: tuple[str, ...], stamps: list[datetime],
) -> None:
    """One remote merge per test and stamp, suppressing that test at that stamp, all at
    psi 92; a test may repeat."""
    for test_id, stamp in zip(test_ids, stamps, strict=True):
        runner = remote_runner(scene.suppressed_remote_result(
            test_id, observed_at=stamp.isoformat(), psi=92.0,
        ))
        assert await scene.drive_merge(f'b11-{test_id}', runner=runner) is None


def _stamps(count: int) -> list[str]:
    """*count* distinct observation instants a second apart, ending now: the ledger keys
    an occurrence on its instant, so each merge of one test needs its own."""
    start = datetime.now(UTC) - timedelta(seconds=count)
    return [(start + timedelta(seconds=n)).isoformat() for n in range(count)]


@pytest.mark.asyncio
class TestB1UntouchedModuleFlakeIsConfirmable:
    async def test_full_breadth_suppresses_a_red_in_a_module_the_task_never_touched(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch, breadth='full')

        outcome = await scene.drive_merge('b1', red_node_id=BETA_ID)

        assert outcome is None, f'the suppressed red must land; got {outcome!r}'
        reruns = [rerun.module_config for rerun in scene.reruns]
        assert [(m.prefix, BETA_ID in (m.test_command or '')) for m in reruns if m is not None] == [
            ('beta', True),
        ], (
            f'the isolated re-run must be scoped to beta, which only the FULL registry '
            f'holds: the task touched alpha alone; got {reruns!r}'
        )
        rows = scene.occurrences()
        assert [
            (r.test_id, r.verdict, r.call_site, r.runner, r.merge_sha, r.task_id) for r in rows
        ] == [(BETA_ID, 'passes_in_isolation', 'merge_gate', 'local', MERGE_SHA, 'b1')]
        events = scene.suppression_events()
        assert [event['data']['node_ids'] for event in events] == [[BETA_ID]]

    async def test_today_scoped_breadth_leaves_the_merge_red_and_unconfirmable(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch, breadth='scoped')

        outcome = await scene.drive_merge('b1-today', red_node_id=BETA_ID)

        assert outcome is not None, 'at scoped breadth the merge must stay red'
        assert scene.suppression_events() == []
        assert [r.verdict for r in scene.occurrences()] == ['unconfirmable']
        assert scene.reruns == [], 'an unmappable node id is never re-run'


@pytest.mark.asyncio
class TestB2LocalAndRemoteResolveTheIdenticalModuleSet:
    async def test_the_local_set_and_the_remote_reconstruction_are_equal_values(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch, breadth='full')
        local_port = FakeVerifier(VerifyScript(result=failing_result(BETA_ID)))

        await scene.drive_merge('b2', verifier=local_port)
        local_calls = local_port.verify_calls
        assert len(local_calls) == 1, local_calls
        local = _commands(local_calls[0].module_configs)

        runner = remote_runner(over_the_wire(passing_result()))
        await scene.drive_merge('b2', runner=runner)
        dispatched_sha, spec = runner.run_merge_verify.await_args.args
        scoped = AsyncMock(return_value=passing_result())
        await run_merge_verify_on_worktree(
            scene.merge_wt, scene.config, spec,
            merge_sha=dispatched_sha,
            run_scoped=scoped,
            run_unscoped=AsyncMock(return_value=PostMergePyrightResult()),
        )
        assert scoped.await_args is not None, 'the reconstructed scoped leg never ran'
        remote = _commands(scoped.await_args.args[2])

        assert dispatched_sha == MERGE_SHA
        assert local == remote
        assert local == _commands(scene.registry()), (
            'both sides must equal the registry, so the equality cannot hold on two '
            'equally-wrong sets'
        )
        assert [prefix for prefix, *_ in local] == ['alpha', 'beta']


@pytest.mark.asyncio
class TestB3RemoteSuppressionReachesTheDispatcher:
    async def test_the_row_the_event_and_the_storm_streak_all_land_from_a_remote(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)
        runner = remote_runner(*(
            scene.suppressed_remote_result(BETA_ID, observed_at=stamp) for stamp in _stamps(5)
        ))

        outcome = await scene.drive_merge('b3', runner=runner)

        assert outcome is None, f'a remote suppression must land; got {outcome!r}'
        assert [
            (r.test_id, r.verdict, r.call_site, r.runner, r.merge_sha, r.task_id)
            for r in scene.occurrences()
        ] == [(BETA_ID, 'passes_in_isolation', 'merge_gate', REMOTE, MERGE_SHA, 'b3')]
        assert len(scene.suppression_events()) == 1

        for _ in range(4):
            assert await scene.drive_merge('b3', runner=runner) is None
        storms = scene.escalations(EscalationCategory.MERGE_FLAKE_SUPPRESSION_STORM)
        assert [e.level for e in storms] == [2], (
            'five remote suppressions must cross the storm threshold exactly once, from '
            'whatever streak an earlier test left; a remote leg that never bumps files none'
        )


@pytest.mark.asyncio
class TestB13WireSkewIsSafe:
    async def test_a_payload_without_the_field_records_nothing_and_raises_nothing(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)
        (stamp,) = _stamps(1)
        old_green = scene.old_remote_payload(passing_result())
        old_suppressed_pass = scene.old_remote_payload(
            scene.suppressed_remote_result(BETA_ID, observed_at=stamp),
        )
        assert old_green.flake_suppression is None
        assert old_suppressed_pass.flake_suppression is None
        assert (old_suppressed_pass.passed, old_suppressed_pass.category) == (
            True, 'merge_flake_suppressed',
        )
        runner = remote_runner(old_green, old_suppressed_pass)

        assert await scene.drive_merge('b13-green', runner=runner) is None
        assert await scene.drive_merge('b13-suppressed', runner=runner) is None

        assert scene.occurrences() == []
        assert scene.due_items() == []
        assert scene.suppression_events() == []
        assert scene.escalations(EscalationCategory.MERGE_FLAKE_SUPPRESSION_STORM) == []


@pytest.mark.asyncio
class TestB6UnconfirmableIsCountedNotConflated:
    async def test_a_red_in_no_discovered_module_stays_red_and_counts_once(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)
        before = scene.report().gate_blind_by_call_site['merge_gate'].unconfirmable

        outcome = await scene.drive_merge('b6', red_node_id=DELTA_ID)

        assert isinstance(outcome, MergeOutcome), 'an unconfirmable red must stay red'
        rows = scene.occurrences()
        assert [(r.verdict, r.call_site) for r in rows] == [('unconfirmable', 'merge_gate')]
        assert rows[0].detail, 'an unconfirmable row carries its reason'
        assert scene.suppression_events() == []
        assert scene.due_items() == []
        after = scene.report().gate_blind_by_call_site['merge_gate'].unconfirmable
        assert after == before + 1

    async def test_offline_lane_unconfirmables_move_only_their_own_counter(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)
        before = scene.report().gate_blind_by_call_site

        await scene.drive_merge('b6', red_node_id=DELTA_ID)
        (stamp,) = _stamps(1)
        await scene.record_offline_lane(
            [ALPHA_ID, BETA_ID], verdict=FlakeVerdict.unconfirmable, observed_at=stamp,
        )

        after = scene.report().gate_blind_by_call_site
        assert after['merge_gate'].unconfirmable == before['merge_gate'].unconfirmable + 1
        assert after['offline_lane'].unconfirmable == before['offline_lane'].unconfirmable + 2


@pytest.mark.asyncio
class TestB12LedgerFailureNeverFailsAMerge:
    async def test_a_suppression_lands_whether_or_not_the_ledger_is_writable(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)

        scene.block_ledger()
        blocked = await scene.drive_merge('b12', red_node_id=BETA_ID)
        assert scene.ledger_residue() == [], 'a blocked run must write nothing'
        scene.unblock_ledger()
        writable = await scene.drive_merge('b12', red_node_id=BETA_ID)

        assert (blocked, writable) == (None, None)
        assert [r.verdict for r in scene.occurrences()] == ['passes_in_isolation']

    async def test_an_unconfirmable_red_has_the_same_outcome_blocked_and_writable(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)

        scene.block_ledger()
        blocked = await scene.drive_merge('b12', red_node_id=DELTA_ID)
        scene.unblock_ledger()
        writable = await scene.drive_merge('b12', red_node_id=DELTA_ID)

        assert isinstance(writable, MergeOutcome)
        assert blocked == writable

    async def test_the_lost_write_is_logged_loudly(self, tmp_path, monkeypatch, caplog) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)
        caplog.set_level(logging.WARNING)

        scene.block_ledger()
        await scene.drive_merge('b12', red_node_id=BETA_ID)

        loud = [
            r for r in caplog.records
            if r.levelno >= logging.WARNING and r.exc_info is not None
            and r.name in ('orchestrator.flake_recorder', 'orchestrator.flake_ledger')
        ]
        assert loud, [(r.name, r.levelname, r.getMessage()) for r in caplog.records]
        assert scene.ledger_residue() == []


@pytest.mark.asyncio
class TestB4MuForkIsGated:
    """B4 and B5 differ ONLY in the isolated re-run's answer. Were the discriminator to
    run after the ``(True, main_sha)`` return, this row's outcome would equal B5's."""

    async def test_a_baseline_match_that_passes_in_isolation_is_not_a_main_break(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)

        outcome = await scene.classify_main_probe(_mu_fork_red(), rerun_passes=True, task_id='b4')

        assert outcome is None, f'an isolated pass must not read as a main break; got {outcome!r}'
        assert scene.escalations(EscalationCategory.PREEXISTING_MAIN_BREAK) == []
        assert scene.worktrees == [ProbeWorktree(WorktreeKind.MAIN_PROBE, MAIN_SHA, warm_seed=True)]
        assert scene.reruns, 'the gate must have re-run the failures'
        assert {rerun.worktree for rerun in scene.reruns} == {scene.probe_wt}
        assert sorted(
            (r.test_id, r.call_site, r.verdict, r.merge_sha, r.task_id)
            for r in scene.occurrences()
        ) == [
            (ALPHA_ID, 'main_probe', 'passes_in_isolation', MAIN_SHA, 'b4'),
            (BETA_ID, 'main_probe', 'passes_in_isolation', MAIN_SHA, 'b4'),
        ]


@pytest.mark.asyncio
class TestB5MuForkStillReportsAGenuineBreak:
    async def test_a_baseline_match_that_fails_in_isolation_stays_today_s_main_break(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)

        outcome = await scene.classify_main_probe(_mu_fork_red(), rerun_passes=False, task_id='b5')

        assert isinstance(outcome, MergeOutcome)
        assert outcome.reason.startswith(MAIN_HEALTH_RED_REASON_PREFIX), outcome.reason
        assert scene.occurrences() == []

        verify.clear_main_probe_caches()
        control = await scene.classify_main_probe(
            _mu_fork_red(), rerun_passes=False, worktree_fails=True, task_id='b5',
        )

        assert control == outcome, (
            'with no probe worktree the gate cannot run and the pre-delta verdict stands; '
            'a genuine break must read exactly the same'
        )
        assert scene.occurrences() == []


@pytest.mark.asyncio
class TestB7InvariantHoldsAtFirstSuppression:
    async def test_the_first_local_suppression_opens_debt_owned_by_a_live_task(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)

        assert await scene.drive_merge('b7', red_node_id=BETA_ID) is None
        await scene.drain()

        row = scene.debt(BETA_ID)
        assert row is not None
        assert datetime.fromisoformat(row.opened_at).tzinfo is not None
        assert (row.open_count, row.resolved_at) == (1, None)
        assert row.owner_task_id is not None
        task, error = await scene.client.get_task(row.owner_task_id)
        assert error is None and task is not None
        assert task['status'] == 'pending'
        assert scene.client.filed == [row.owner_task_id]


@pytest.mark.asyncio
class TestB8InvariantReCorroborates:
    async def test_a_cancelled_owner_is_replaced_and_a_live_one_is_kept(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)
        first = await _suppress_and_drain(scene, 'b8-1')

        scene.client.cancel(first)
        second = await _suppress_and_drain(scene, 'b8-2')

        assert scene.client.filed == [first, second], 'a cancelled owner must be replaced'
        assert scene.client.status(second) == 'pending'
        row = scene.debt(BETA_ID)
        assert row is not None and row.open_count == 1, 'a replacement is not a re-entry'

        third = await _suppress_and_drain(scene, 'b8-3')

        assert third == second
        assert scene.client.filed == [first, second], 'no duplicate while one is genuinely open'


@pytest.mark.asyncio
class TestB9RecurrenceFiresAtL2:
    async def test_a_resolved_debt_that_re_enters_escalates_citing_the_fix(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)
        first = await _suppress_and_drain(scene, 'b9-1')

        scene.client.finish(first, commit=FIX)
        await scene.resolve()
        resolved = scene.debt(BETA_ID)
        assert resolved is not None and resolved.resolved_at is not None, resolved

        second = await _suppress_and_drain(scene, 'b9-2')

        row = scene.debt(BETA_ID)
        assert row is not None
        assert (row.open_count, row.prior_resolving_commit) == (2, FIX)
        regressions = scene.escalations(REGRESSED_AFTER_RESOLUTION)
        assert [e.level for e in regressions] == [2]
        assert FIX in regressions[0].detail
        assert second != first and scene.client.filed == [first, second]


@pytest.mark.asyncio
class TestB10AgeBackstopFires:
    """Class 2 is decided per debt row. Every tick runs on the sweep's injected clock."""

    async def test_an_over_age_row_files_exactly_one_level_2_record_per_window(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)
        await _suppress_and_drain(scene, 'b10')
        opened = _opened(_open_debt(scene, BETA_ID))
        interval = timedelta(seconds=scene.config.flake_ledger.health_sweep_interval_secs)

        assert await scene.health_tick(at=opened + timedelta(days=2)) == QUIET_PASS
        assert scene.escalations(NON_CONVERGENCE) == []

        filing = await scene.health_tick(at=opened + timedelta(days=4))
        sentinel = non_convergence_sentinel(_open_debt(scene, BETA_ID))
        assert filing == HealthPassReport(filed=(sentinel,), deduped=0)
        records = scene.escalations(NON_CONVERGENCE)
        assert [(e.level, e.task_id) for e in records] == [(2, sentinel)]

        deduping = await scene.health_tick(at=opened + timedelta(days=4) + interval)
        assert deduping == HealthPassReport(filed=(), deduped=1), 'the sentinel dedups the row'
        assert len(scene.escalations(NON_CONVERGENCE)) == 1

    async def test_a_younger_offline_lane_row_beside_it_files_nothing_of_its_own(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)
        await _suppress_and_drain(scene, 'b10')
        await scene.record_offline_lane(
            [ALPHA_ID], verdict=FlakeVerdict.passes_in_isolation,
            observed_at=datetime.now(UTC).isoformat(), debt_eligible=True,
        )
        await scene.drain()
        merge_gate_opened = _opened(_open_debt(scene, BETA_ID))
        lane_opened = _opened(_open_debt(scene, ALPHA_ID))
        assert lane_opened > merge_gate_opened, 'the lane row is opened second'
        age_bound = timedelta(days=scene.config.flake_ledger.debt_age_escalate_days)

        # Between the two rows' age bounds: the merge gate's is past, the lane's is not.
        report = await scene.health_tick(
            at=merge_gate_opened + age_bound + (lane_opened - merge_gate_opened) / 2,
        )

        sentinel = non_convergence_sentinel(_open_debt(scene, BETA_ID))
        assert report == HealthPassReport(filed=(sentinel,), deduped=0)
        assert [e.task_id for e in scene.escalations(NON_CONVERGENCE)] == [sentinel]

    async def test_a_hot_reloaded_age_bound_applies_to_the_running_sweep(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)
        await _suppress_and_drain(scene, 'b10')
        opened = _opened(_open_debt(scene, BETA_ID))
        live_settings = scene.config.flake_ledger
        interval = timedelta(seconds=live_settings.health_sweep_interval_secs)

        assert await scene.health_tick(at=opened + timedelta(days=2)) == QUIET_PASS
        assert scene.escalations(NON_CONVERGENCE) == []

        result = scene.reload(debt_age_escalate_days=1)

        assert 'flake_ledger.debt_age_escalate_days' in result['applied']
        assert 'flake_ledger.debt_age_escalate_days' not in result['restart_required']
        assert scene.config.flake_ledger is live_settings
        assert scene.config.flake_ledger.debt_age_escalate_days == 1

        report = await scene.health_tick(at=opened + timedelta(days=2) + interval)
        sentinel = non_convergence_sentinel(_open_debt(scene, BETA_ID))
        assert report == HealthPassReport(filed=(sentinel,), deduped=0)
        assert [e.task_id for e in scene.escalations(NON_CONVERGENCE)] == [sentinel]


@pytest.mark.asyncio
class TestB11SystemicBeatsPerTest:
    """Class 3 counts DISTINCT tests in one window, per call site: one test suppressed
    again and again is that test's own problem, never the host's, and two call sites
    are never summed over the threshold."""

    @staticmethod
    def _window() -> list[datetime]:
        """Four instants a minute apart in a 60-minute window that ends ten minutes from
        now, so every debt's wall-clock opened_at precedes the tick after it."""
        start = datetime.now(UTC) - timedelta(minutes=50)
        return [start + timedelta(minutes=n) for n in range(4)]

    async def test_four_distinct_suppressions_in_one_window_file_one_systemic_record(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)
        window = self._window()
        await _remote_suppressions(scene, (ALPHA_ID, BETA_ID, BETA_2_ID, DELTA_ID), window)
        await scene.drain()
        for offset, test_id in enumerate(LANE_IDS):
            await scene.record_offline_lane(
                [test_id], verdict=FlakeVerdict.passes_in_isolation,
                observed_at=(window[0] + timedelta(minutes=offset)).isoformat(), psi=92.0,
            )
        assert len(scene.client.filed) == 4, 'four fresh debts'

        report = await scene.health_tick(at=window[0] + timedelta(minutes=61))

        (systemic,) = scene.escalations(SYSTEMIC)
        assert systemic.level == 2
        assert report == HealthPassReport(filed=(systemic.task_id,), deduped=0)

    async def test_one_test_suppressed_four_times_in_one_window_is_not_systemic(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)
        window = self._window()
        await _remote_suppressions(scene, (BETA_ID,) * len(window), window)
        assert [r.test_id for r in scene.occurrences()] == [BETA_ID] * len(window)
        assert scene.config.flake_ledger.systemic_distinct_tests == len(window)

        report = await scene.health_tick(at=window[0] + timedelta(minutes=61))

        assert report == QUIET_PASS
        assert scene.escalations(SYSTEMIC) == []

    async def test_two_call_sites_below_the_threshold_are_never_summed_over_it(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch)
        window = self._window()
        await _remote_suppressions(scene, (ALPHA_ID, BETA_ID, DELTA_ID), window[:3])
        for test_id, stamp in zip(LANE_IDS, window[:3], strict=True):
            await scene.record_offline_lane(
                [test_id], verdict=FlakeVerdict.passes_in_isolation,
                observed_at=stamp.isoformat(), psi=92.0,
            )
        assert scene.config.flake_ledger.systemic_distinct_tests == 4

        report = await scene.health_tick(at=window[0] + timedelta(minutes=61))

        assert report == QUIET_PASS
        assert scene.escalations(SYSTEMIC) == []


@pytest.mark.asyncio
class TestB14MarkerPathFeedsTheLedgerWithoutJsonl:
    """reify's own retry-once absorbs the red, so the merge verify is GREEN and the merge
    gate suppresses nothing; the chronic-flaky WARNING line it prints is the observation."""

    async def test_a_chronic_member_is_recorded_owned_once_and_reported_by_severity(
        self, tmp_path, monkeypatch,
    ) -> None:
        scene = FlakeBoundaryScene.build(tmp_path, monkeypatch, chronic_markers=True)
        retired = scene.root / RETIRED_JSONL
        assert not retired.exists()

        local_port = FakeVerifier(VerifyScript(result=scene.marker_green(CHRONIC_MEMBER)))
        assert await scene.drive_merge('b14-local', verifier=local_port) is None
        assert [
            (r.test_id, r.call_site, r.merge_sha, r.task_id) for r in scene.occurrences()
        ] == [(CHRONIC_MEMBER, 'chronic_marker', MERGE_SHA, 'b14-local')]
        await scene.drain()
        assert len(scene.client.filed) == 1, 'the first marker files one owner'
        owner = _open_debt(scene, CHRONIC_MEMBER).owner_task_id

        runner = remote_runner(scene.marker_green(CHRONIC_MEMBER))
        assert await scene.drive_merge('b14-remote', runner=runner) is None
        await scene.drain()

        assert len(scene.client.filed) == 1, 'a live owner gets no second task'
        row = _open_debt(scene, CHRONIC_MEMBER)
        assert (row.owner_task_id, row.open_count) == (owner, 1)
        report = scene.report()
        (chain,) = [c for c in report.chains if c.test_id == CHRONIC_MEMBER]
        assert chain.call_site_counts == {'chronic_marker': 2}, chain
        assert 'chronic_marker=2' in render_report(report)
        assert scene.suppression_events() == [], 'the merge gate suppressed nothing'
        assert not retired.exists()
