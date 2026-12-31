"""What a red post-merge verify earns when its entry carries other requests, and a scan conviction's outcome.

plans/merge-pool-batches-prd.md 6.4 (task 11052): a red batch's owner gets no
dry run and no main-health probe of its own, deferred or synchronous, because
the culprit scan decides who broke it; a red single is handled as before. A
culprit the scan convicts is resolved with ``conviction_outcome``, the shape
a red single gets, so the merge-thrash ladder keys on it alike (row 42). The
outcome reads nothing about who submitted the request (row 43).

Driven through ``merge_lane/verify_failure_outcome.py``'s public names.
"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from _main_probe_doubles import script_bare_main
from _merge_lane_fakes import FakeVerifier
from _orch_helpers import make_placeholder_future
from _recording_event_store import _RecordingEventStore
from shared.branch_names import QueuedBranch
from shared.merge_evidence import Check, CheckKind
from shared.task_metadata import RetryLedger

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.culprit_scan import FailureEvidence
from orchestrator.merge_lane.main_health_probe import (
    MAIN_HEALTH_RED_REASON_PREFIX,
    MainHealthProbeHandles,
)
from orchestrator.merge_lane.types import (
    MergeBlockCategory,
    MergeOutcome,
    MergeRequest,
)
from orchestrator.merge_lane.verify_failure_outcome import (
    MAIN_HEALTH_PROBE_PENDING_NOTE,
    DryRunInvestigationHandles,
    RedVerifyContext,
    conviction_outcome,
    red_verify_outcome,
)
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import UNSCOPED_TYPECHECK_FAILED_CATEGORY

_TEST_FAILURE = VerifyResult(
    passed=False, test_output='FAILED tests/test_x.py::test_y', lint_output='', type_output='',
    summary='pytest failed', cause_hint='AssertionError: 1 != 2', category='test_failure',
)
MAIN_SHA = 'a' * 40
_UNSCOPED_RED = VerifyResult(
    passed=False, test_output='', lint_output='', type_output='error: bad type', summary='shared',
    category=UNSCOPED_TYPECHECK_FAILED_CATEGORY,
)


async def _blocked_outcome(verify: VerifyResult, ctx: RedVerifyContext) -> MergeOutcome:
    """red_verify_outcome on a context without known-red handles, which never releases."""
    out = await red_verify_outcome(verify, ctx)
    assert isinstance(out, MergeOutcome), out
    return out


class _Scene:
    def __init__(self, tmp_path: Path) -> None:
        config = OrchestratorConfig(
            project_root=tmp_path, max_concurrent_tasks=1, escalate_preexisting_main_break=True,
            git=GitConfig(main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees'),
        )
        worktree = tmp_path / 'task-wt'
        worktree.mkdir()
        self.req = MergeRequest(
            task_id='77', branch=QueuedBranch.parse('task/77', 'task/'), worktree=worktree, pre_rebased=False,
            task_files=None, module_configs=[], config=config, result=make_placeholder_future(), lane='normal',
        )
        self.git_ops = MagicMock(spec=GitOps)
        self.git_ops.get_main_sha = AsyncMock(return_value='')
        self.verifier = FakeVerifier()
        self.dry_runs = DryRunInvestigationHandles(scheduler=object())
        self.probes = MainHealthProbeHandles()
        self.events = _RecordingEventStore()

    def context(self, *, own_members: int, deferred: bool = True) -> RedVerifyContext:
        return RedVerifyContext(
            git_ops=self.git_ops, req=self.req, verifier=self.verifier, timeouts={}, max_timeouts=3,
            event_store=self.events, escalation_queue=None, dry_run_handles=self.dry_runs,
            main_health_probe_handles=self.probes if deferred else None,
            merge_base_sha=None, main_sha=None, merge_sha=None, origin_is_local=True,
            own_members=own_members,
        )

    def spawned(self) -> set[asyncio.Task]:
        return self.dry_runs.background_tasks | self.probes.background_tasks

    def main_health_red_rows(self) -> list[dict]:
        return [
            row for event_type, row in self.events.events
            if event_type == 'merge_attempt' and row['data'].get('outcome') == 'main_health_red'
        ]


@pytest_asyncio.fixture
async def scene(tmp_path: Path) -> AsyncIterator[_Scene]:
    built = _Scene(tmp_path)
    yield built
    for task in built.spawned():
        task.cancel()
    await asyncio.gather(*built.spawned(), return_exceptions=True)


@pytest.mark.asyncio
class TestARedBatchOwnerInvestigatesNothing:

    async def test_a_batch_owner_spawns_no_dry_run_and_no_probe(self, scene: _Scene) -> None:
        out = await _blocked_outcome(_TEST_FAILURE, scene.context(own_members=2))

        assert (out.status, out.block_category) == ('blocked', MergeBlockCategory.POST_MERGE_VERIFY)
        assert (out.failure_category, out.failure_cause_hint) == ('test_failure', 'AssertionError: 1 != 2')
        assert 'pytest failed' in out.reason
        assert MAIN_HEALTH_PROBE_PENDING_NOTE not in out.reason
        assert scene.spawned() == set()
        assert scene.verifier.investigations == []

    async def test_a_red_single_spawns_both_as_before(self, scene: _Scene) -> None:
        out = await _blocked_outcome(_TEST_FAILURE, scene.context(own_members=1))

        assert MAIN_HEALTH_PROBE_PENDING_NOTE in out.reason
        assert len(scene.dry_runs.background_tasks) == 1
        assert len(scene.probes.background_tasks) == 1
        assert len(scene.verifier.investigations) == 1

    async def test_a_red_single_with_no_merge_sha_is_never_called_stale(self, scene: _Scene) -> None:
        """merge_sha=None skips the stale-candidate check (task 3962), as absent base facts skip skew."""
        out = await _blocked_outcome(_TEST_FAILURE, scene.context(own_members=1))

        assert out.stale_candidate is None
        assert len(scene.dry_runs.background_tasks) == 1
        assert len(scene.probes.background_tasks) == 1

    @pytest.mark.parametrize(('own_members', 'investigations'), [(2, 0), (1, 1)], ids=['batch', 'single'])
    async def test_the_unscoped_gate_arm_spawns_a_dry_run_only_for_a_single(
        self, scene: _Scene, own_members: int, investigations: int,
    ) -> None:
        out = await _blocked_outcome(_UNSCOPED_RED, scene.context(own_members=own_members))

        assert out.block_category is MergeBlockCategory.POST_MERGE_VERIFY
        assert len(scene.verifier.investigations) == investigations

    @pytest.mark.medium  # the guard's main_probe sink runs git for main_tip_age_secs (task 12045)
    async def test_the_synchronous_probe_classifies_a_red_single(self, scene: _Scene) -> None:
        scene.git_ops.get_main_sha.return_value = MAIN_SHA
        script_bare_main(_TEST_FAILURE, fails=True, main_sha=MAIN_SHA)

        out = await _blocked_outcome(_TEST_FAILURE, scene.context(own_members=1, deferred=False))

        assert out.reason.startswith(MAIN_HEALTH_RED_REASON_PREFIX)
        assert [row['task_id'] for row in scene.main_health_red_rows()] == ['77']

    async def test_the_synchronous_probe_never_runs_for_a_batch_owner(self, scene: _Scene) -> None:
        scene.git_ops.get_main_sha.return_value = MAIN_SHA
        script_bare_main(_TEST_FAILURE, fails=True, main_sha=MAIN_SHA)

        out = await _blocked_outcome(_TEST_FAILURE, scene.context(own_members=2, deferred=False))

        assert not out.reason.startswith(MAIN_HEALTH_RED_REASON_PREFIX)
        assert out.block_category is MergeBlockCategory.POST_MERGE_VERIFY
        assert scene.main_health_red_rows() == []


_CHECK = Check(kind=CheckKind.TEST, module=None, test_id='tests/test_x.py::test_y')
_EVIDENCE = FailureEvidence(category='test_failure', cause_hint='AssertionError: 1 != 2', report='1 failed: test_y')


class TestConvictionOutcome:

    def test_a_conviction_is_blocked_with_its_own_trees_failure(self) -> None:
        out = conviction_outcome(_EVIDENCE, (_CHECK,))

        assert isinstance(out, MergeOutcome)
        assert (out.status, out.block_category) == ('blocked', MergeBlockCategory.POST_MERGE_VERIFY)
        assert (out.failure_category, out.failure_cause_hint) == ('test_failure', 'AssertionError: 1 != 2')
        assert '1 failed: test_y' in out.reason
        assert 'culprit scan' in out.reason
        assert 'tests/test_x.py::test_y' in out.reason
        assert 'twice' in out.reason

    def test_no_cause_hint_is_an_empty_one(self) -> None:
        out = conviction_outcome(FailureEvidence(category='lint', cause_hint=None, report='E501'), (_CHECK,))

        assert out.failure_cause_hint == ''

    def test_a_conviction_on_a_run_all_member_names_the_member(self) -> None:
        out = conviction_outcome(_EVIDENCE, (Check(CheckKind.RUN_ALL_MEMBER, None, 'test_boom.sh'),))

        assert 'test_boom.sh' in out.reason
        assert 'None' not in out.reason

    @pytest.mark.asyncio
    async def test_a_conviction_shares_a_red_single_s_thrash_signature(self, scene: _Scene) -> None:
        """Row 42: the merge-thrash ladder keys a conviction as it keys a red single."""
        single = await _blocked_outcome(_TEST_FAILURE, scene.context(own_members=1))
        conviction = conviction_outcome(_EVIDENCE, (_CHECK,))

        assert (_TEST_FAILURE.category, _TEST_FAILURE.cause_hint) == (_EVIDENCE.category, _EVIDENCE.cause_hint)
        signature_of_single, signature_of_conviction = (
            RetryLedger.compute_merge_outcome_signature(o.failure_category, o.failure_cause_hint, o.reason)
            for o in (single, conviction)
        )
        assert signature_of_single == signature_of_conviction
