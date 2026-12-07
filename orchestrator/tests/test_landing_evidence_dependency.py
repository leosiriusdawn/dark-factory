"""A flake-debt task's reported commit is attributed through a done dependency's landing.

Real git over the scene in ``_dependency_landing_scene``: task 10348 landed a
fix whose work commit mostly decayed under its own amend, task 8762 landed
fast-forward-shaped, and a later main commit edited 10348's file.  The
reporting task is 10349, which depends on them.
"""
from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
from _dependency_landing_scene import (
    DEP_FILES,
    DEP_TASK,
    LINEAR_FILES,
    LINEAR_TASK,
    DependencyScene,
)
from _dependency_landing_scene import scene as scene
from _workflow_helpers import _make_git_ops

from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.landing_evidence import (
    DependencyLanding,
    DependencySkip,
    DependencySkipReason,
    LandingMethod,
    LandingReason,
    LandingVerdict,
    found_on_main_note,
    validate_reported_landing,
)

pytestmark = pytest.mark.medium

_NOTE = 'architect-reported task already on main; evidence: x'

#: False before 10348's work commit, true at it and still true at main.
_FIX_CHECK = {'name': 'fix-19', 'kind': 'grep', 'pattern': 'fix_0019', 'expect': 'present'}


async def _report(
    git_ops: GitOps, sha: str, *,
    dependency_landings: Sequence[DependencyLanding],
    declared_files: Sequence[str] = (),
    delivered_checks: Sequence[dict[str, Any]] = (),
    review_parent_branch: str | None = None,
    dependency_skips: Sequence[DependencySkip] = (),
) -> LandingVerdict:
    return await validate_reported_landing(
        git_ops, '10349', 'task/10349',
        reported_sha=sha,
        declared_files=list(declared_files),
        delivered_checks=list(delivered_checks),
        delivered_checks_enabled=True,
        review_parent_branch=review_parent_branch,
        dependency_landings=dependency_landings,
        dependency_skips=dependency_skips,
    )


def _dep(scene: DependencyScene) -> DependencyLanding:
    return DependencyLanding(DEP_TASK, scene.dep_landing, DEP_FILES, ())


def _linear(scene: DependencyScene) -> DependencyLanding:
    return DependencyLanding(LINEAR_TASK, scene.linear_tip, LINEAR_FILES, ())


@pytest.mark.asyncio
class TestDependencyAttribution:
    async def test_the_dependencys_decayed_work_commit_is_accepted_and_disclosed(
        self, scene: DependencyScene,
    ) -> None:
        git_ops = _make_git_ops(scene.root)
        assert (await git_ops.describe_commit_effect_in_main(scene.dep_work)).present is False

        verdict = await _report(git_ops, scene.dep_work, dependency_landings=(_dep(scene),))

        assert verdict.accepted is True
        assert verdict.reason == LandingReason.landed
        assert verdict.method == LandingMethod.reported_claim
        assert verdict.evidence_sha == scene.dep_work
        assert verdict.probe['attribution_basis'] == 'dependency_landing'
        assert verdict.probe['attributing_dependency'] == DEP_TASK
        assert verdict.probe['dependency_landing_commit'] == scene.dep_landing
        note = found_on_main_note(_NOTE, verdict)
        assert note.startswith(_NOTE)
        assert DEP_TASK in note
        assert scene.dep_landing[:12] in note
        assert 'touches its declared files' in note

    async def test_a_fast_forward_landing_attributes_its_own_work(
        self, scene: DependencyScene,
    ) -> None:
        verdict = await _report(
            _make_git_ops(scene.root), scene.linear_work, dependency_landings=(_linear(scene),),
        )

        assert verdict.accepted is True
        assert verdict.evidence_sha == scene.linear_work
        assert verdict.probe['attributing_dependency'] == LINEAR_TASK

    async def test_a_later_commit_touching_the_dependencys_file_is_refused(
        self, scene: DependencyScene,
    ) -> None:
        verdict = await _report(
            _make_git_ops(scene.root), scene.late_fix, dependency_landings=(_dep(scene),),
        )

        assert verdict.accepted is False
        assert verdict.reason == LandingReason.no_attribution
        assert verdict.probe['attribution_basis'] == 'nothing_declared'
        assert verdict.probe['dependency_attribution'][0]['reachable'] is False

    async def test_a_reachable_commit_touching_none_of_the_dependencys_files_is_refused(
        self, scene: DependencyScene,
    ) -> None:
        verdict = await _report(
            _make_git_ops(scene.root), scene.pre, dependency_landings=(_dep(scene),),
        )

        assert verdict.reason == LandingReason.no_attribution
        assert verdict.probe['attribution_basis'] == 'nothing_declared'
        dependency_facts = verdict.probe['dependency_attribution'][0]
        assert dependency_facts['reachable'] is True
        assert dependency_facts['attribution_basis'] == 'declared_files_untouched'

    async def test_the_tasks_own_counter_evidence_is_never_overridden(
        self, scene: DependencyScene,
    ) -> None:
        verdict = await _report(
            _make_git_ops(scene.root), scene.dep_work,
            dependency_landings=(_dep(scene),), declared_files=['unrelated/x.py'],
        )

        assert verdict.reason == LandingReason.no_attribution
        assert verdict.probe['attribution_basis'] == 'declared_files_untouched'
        assert 'dependency_attribution' not in verdict.probe

    async def test_the_first_attributing_dependency_in_offered_order_wins(
        self, scene: DependencyScene,
    ) -> None:
        verdict = await _report(
            _make_git_ops(scene.root), scene.dep_work,
            dependency_landings=(_linear(scene), _dep(scene)),
        )

        assert verdict.accepted is True
        assert verdict.probe['attributing_dependency'] == DEP_TASK
        assert [d['task_id'] for d in verdict.probe['dependency_attribution']] == [
            LINEAR_TASK, DEP_TASK,
        ]

    async def test_a_dependencys_delivered_check_the_commit_made_true_attributes(
        self, scene: DependencyScene,
    ) -> None:
        dependency = DependencyLanding(DEP_TASK, scene.dep_landing, (), (_FIX_CHECK,))

        verdict = await _report(
            _make_git_ops(scene.root), scene.dep_work, dependency_landings=(dependency,),
        )

        assert verdict.accepted is True
        assert verdict.probe['attribution_basis'] == 'dependency_landing'
        assert verdict.probe['attributing_dependency'] == DEP_TASK
        assert verdict.probe['dependency_attribution_basis'] == 'delivered_checks'
        note = found_on_main_note(_NOTE, verdict)
        assert "made its declared check(s) fix-19 true" in note
        assert 'touches' not in note

    async def test_a_review_parent_without_a_landing_still_reaches_the_dependency(
        self, scene: DependencyScene,
    ) -> None:
        verdict = await _report(
            _make_git_ops(scene.root), scene.dep_work,
            dependency_landings=(_dep(scene),), review_parent_branch='task/7777',
        )

        assert verdict.accepted is True
        assert verdict.probe['attribution_basis'] == 'dependency_landing'

    async def test_the_skipped_dependencies_are_recorded_beside_the_refusal(
        self, scene: DependencyScene,
    ) -> None:
        verdict = await _report(
            _make_git_ops(scene.root), scene.dep_work, dependency_landings=(),
            dependency_skips=(
                DependencySkip('48', DependencySkipReason.not_done, 'cancelled'),
                DependencySkip('49', DependencySkipReason.unreadable, None),
            ),
        )

        assert verdict.reason == LandingReason.no_attribution
        assert verdict.probe['dependency_skips'] == [
            {'task_id': '48', 'reason': 'not_done', 'status': 'cancelled'},
            {'task_id': '49', 'reason': 'unreadable', 'status': None},
        ]

    async def test_no_dependency_offered_keeps_todays_refusal(
        self, scene: DependencyScene,
    ) -> None:
        verdict = await _report(_make_git_ops(scene.root), scene.dep_work, dependency_landings=())

        assert verdict.reason == LandingReason.no_attribution
        assert verdict.probe['attribution_basis'] == 'nothing_declared'
        assert 'dependency_attribution' not in verdict.probe

    async def test_a_landing_git_cannot_read_is_a_git_error_not_a_refusal(
        self, scene: DependencyScene, tmp_path: Path,
    ) -> None:
        plain = tmp_path / 'plain'
        plain.mkdir()

        verdict = await _report(
            _make_git_ops(plain), scene.dep_work, dependency_landings=(_dep(scene),),
        )

        assert verdict.reason == LandingReason.git_error
        assert verdict.probe['attribution_basis'] == 'undetermined'
        assert verdict.probe['git_error_stage'] == 'dependency_landing'
