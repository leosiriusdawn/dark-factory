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

from unittest.mock import AsyncMock

import pytest
from _flake_boundary_scene import BETA_ID, MERGE_SHA, FlakeBoundaryScene, passing_result

from orchestrator.config import ModuleConfig
from orchestrator.merge_lane.gates import PostMergePyrightResult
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
