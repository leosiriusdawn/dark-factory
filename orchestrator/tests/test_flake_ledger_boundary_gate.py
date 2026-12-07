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

import logging
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from _flake_boundary_scene import (
    ALPHA_ID,
    BETA_ID,
    DELTA_ID,
    MERGE_SHA,
    REMOTE,
    FlakeBoundaryScene,
    passing_result,
)
from escalation.categories import EscalationCategory

from orchestrator.config import ModuleConfig
from orchestrator.flake_ledger import FlakeVerdict
from orchestrator.merge_lane.gates import PostMergePyrightResult
from orchestrator.merge_lane.types import MergeOutcome
from orchestrator.verify_runner import (
    result_from_json,
    result_to_json,
    run_merge_verify_on_worktree,
)

pytestmark = pytest.mark.medium


def _commands(modules: list[ModuleConfig] | tuple[ModuleConfig, ...]) -> list[tuple]:
    """A module set as the values a verify runs: prefix and its three commands, in order."""
    return [
        (m.prefix, m.test_command, m.lint_command, m.type_check_command) for m in modules
    ]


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

        await scene.drive_merge('b2', red_node_id=BETA_ID)
        local_calls = scene.verifier.verify_calls
        assert len(local_calls) == 1, local_calls
        local = _commands(local_calls[0].module_configs)

        runner = scene.remote_runner(result_from_json(result_to_json(passing_result())))
        await scene.drive_merge('b2', red_node_id=BETA_ID, runner=runner)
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
        runner = scene.remote_runner(*(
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
        runner = scene.remote_runner(old_green, old_suppressed_pass)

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
        assert not scene.ledger.is_file(), 'a blocked run must create no ledger file'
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
        assert not scene.ledger.is_file()
