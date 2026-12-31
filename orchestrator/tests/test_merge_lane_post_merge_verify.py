"""The contract of ``merge_lane/post_merge_verify.py`` (PRD κ, task 5040).

``run_post_merge_verify`` verifies one merge and answers whether it may land:
``None`` to land, a blocked ``MergeOutcome`` (with the merge worktree cleaned)
to withhold it.  It is driven here on a real git merge worktree, through its
public signature alone, with the verify scripted by an injected
``FakeVerifier`` and a remote host by a fake remote runner.  Every expected
value is today's behaviour; none is new.
"""
from __future__ import annotations

import asyncio
import importlib
import subprocess
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
import yaml
from _git_fixtures import RepoSeed, seed_repo
from _main_probe_doubles import PROBE_MODULES, MainProbeHarness
from _merge_lane_fakes import (
    FakeRemoteRunner,
    FakeVerifier,
    RecordingEscalations,
    VerifyScript,
    delegates_to,
    fails,
    lane_scene_pins,
    passes,
    raises,
)
from _narrow_gate_fixtures import REGISTERED_MODULE, SOURCE, NarrowGateRecorder
from _narrow_remote_host import RUNNABLE_MODULE, NarrowRemoteHost, evidenced_verdict
from _orch_helpers import git_env_with_ceiling
from _outsized_specs import MAX_ARG_STRLEN
from _verify_cache_fixtures import put_pytest_on_path
from shared.branch_names import QueuedBranch
from shared.merge_evidence import Check, CheckKind, Evidence, NoEvidence, ScanBlocker, VerdictFacts

from orchestrator.config import GitConfig, OrchestratorConfig, load_config
from orchestrator.event_store import EventType
from orchestrator.git_ops import GitOps
from orchestrator.known_red_wire import CoveredCheck
from orchestrator.main_probe_record import MainProbeRecord, ProbePath, ProbeReason
from orchestrator.merge_lane.known_red import MainRedRelease
from orchestrator.merge_lane.observation import VerdictCapture
from orchestrator.merge_lane.outcome_facts import MergeBlockCategory, StaleCandidate
from orchestrator.merge_lane.post_merge_verify import (
    TRIVIAL_PASS_MAIN_RED_REASON_PREFIX,
    run_post_merge_verify,
)
from orchestrator.merge_lane.reverify_gate_decision import DecidedGate
from orchestrator.merge_lane.types import (
    MergeOutcome,
    MergeRequest,
    TerminalOutcomeRecord,
)
from orchestrator.merge_lane.verify_failure_outcome import TRANSIENT_INFRA_REASON_PREFIX
from orchestrator.merge_test_schedule.model import Mode
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.merge_verify_facts import ChainMembers, MergeVerifyDispatchFacts, RunnerReason
from orchestrator.narrow_gate_class import MergeGateResolution, MissReason
from orchestrator.narrow_gate_plan import NarrowGateDecision, planned_commands
from orchestrator.verify import (
    VerifyResult,
    cached_main_baseline_failing_ids,
    main_probe_verdict,
    narrow_merge_gate_decision,
    seed_main_baseline,
)
from orchestrator.verify_categories import FailureCategory
from orchestrator.verify_cmd import parse_config_command, render
from orchestrator.verify_evidence import module_leg_unit
from orchestrator.verify_plan import PlannedRun, ScopeKind, VerifyPlan
from orchestrator.verify_runner import (
    FLOCK_CONTENTION_CATEGORY,
    UNSCOPED_TYPECHECK_FAILED_CATEGORY,
    MergeVerifySpec,
    RunnerUnavailable,
    make_flock_contention_result,
    spec_to_json,
)

pytestmark = pytest.mark.medium

TASK_ID = 'pmv-1'


def _git_config() -> GitConfig:
    return GitConfig(
        main_branch='main', branch_prefix='task/', remote='origin',
        worktree_dir='.worktrees', push_after_advance=False,
    )


class _Scene:
    """A real repo with one task branch merged into a fresh merge worktree."""

    def __init__(self, git_ops: GitOps, req: MergeRequest, merge_wt: Path, merge_sha: str) -> None:
        self.git_ops = git_ops
        self.req = req
        self.merge_wt = merge_wt
        self.merge_sha = merge_sha

    async def verify(self, verifier: FakeVerifier, **options: Any) -> MergeOutcome | None:
        kwargs: dict[str, Any] = {
            'timeouts': {}, 'enospc_retries': {}, 'max_timeouts': 3, 'max_enospc': 1,
        }
        kwargs.update(options)
        out = await run_post_merge_verify(
            self.git_ops, self.req, self.merge_wt,
            merge_sha=self.merge_sha, verifier=verifier, **kwargs,
        )
        assert not isinstance(out, MainRedRelease), out
        return out


async def _merged_scene(repo: Path, config: OrchestratorConfig, files: dict[str, str]) -> _Scene:
    """*files* committed on task/<TASK_ID> and merged into a fresh merge worktree."""
    git_ops = GitOps(_git_config(), repo)
    worktree = (await git_ops.create_worktree(TASK_ID)).path
    for path, text in files.items():
        (worktree / path).parent.mkdir(parents=True, exist_ok=True)
        (worktree / path).write_text(text)
    await git_ops.commit(worktree, 'Add feature')
    merged = await git_ops.merge_to_main(worktree, f'task/{TASK_ID}')
    assert merged.success and merged.merge_worktree is not None, merged
    assert merged.merge_commit is not None
    req = MergeRequest(
        task_id=TASK_ID,
        branch=QueuedBranch.parse(f'task/{TASK_ID}', config.git.branch_prefix),
        worktree=worktree,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=config,
        result=asyncio.get_running_loop().create_future(),
    )
    return _Scene(git_ops, req, merged.merge_worktree, merged.merge_commit)


def _schedule_in_log_mode(scene: _Scene, **config: Any) -> None:
    """Plan *scene*'s verify on the rotating test schedule, which rebuilds its verdict with the plan's record."""
    scene.req = replace(scene.req, config=scene.req.config.model_copy(update={
        'merge_test_schedule': MergeTestScheduleConfig(mode=Mode.LOG), **config,
    }))


@pytest_asyncio.fixture
async def scene(tmp_path: Path) -> _Scene:
    repo = seed_repo(tmp_path / 'repo')
    config = OrchestratorConfig(
        project_root=repo, git=_git_config(), escalate_preexisting_main_break=False,
        verify_cross_check_remote_green=True, **lane_scene_pins(),
    )
    return await _merged_scene(repo, config, {'feature.txt': 'feature\n'})


class _ScriptedRemote(FakeRemoteRunner):
    """A remote verify host that answers *result*, recording each spec it is sent in ``specs``."""

    def __init__(self, result: VerifyResult, name: str = 'laptop') -> None:
        super().__init__(name)
        self.result = result
        self.specs: list[MergeVerifySpec] = []

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> VerifyResult:
        self.calls.append(merge_sha)
        self.specs.append(spec)
        return self.result


class _SequencedRemote(FakeRemoteRunner):
    """A remote verify host that answers *results* in turn, one per verify."""

    def __init__(self, *results: VerifyResult) -> None:
        super().__init__('laptop')
        self._results = iter(results)

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> VerifyResult:
        self.calls.append(merge_sha)
        return next(self._results)


class _EvidencingRemote(_ScriptedRemote):
    """A remote verify host that runs the narrow plan it is sent and answers it with its evidence."""

    def __init__(self, name: str = 'laptop') -> None:
        super().__init__(passes().result, name)

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> VerifyResult:
        await super().run_merge_verify(merge_sha, spec)
        assert spec.narrow_gate is not None, 'the narrow decision did not ride the spec'
        return evidenced_verdict(spec.narrow_gate)


class _ContentionEscalations(RecordingEscalations):
    """Answers the flock alarm's open-L2 dedup probe: none open."""

    def get_by_task(self, task_id: str, **filters: Any) -> list[Any]:
        return []


class _PruneRecordingGitOps(GitOps):
    """The scene's GitOps, recording each stale merge-worktree prune the dispatcher asks for."""

    def __init__(self, config: GitConfig, project_root: Path) -> None:
        super().__init__(config, project_root)
        self.prunes: list[Any] = []

    async def prune_stale_merge_worktrees(self, keep: Any = None) -> list[str]:
        self.prunes.append(keep)
        return await super().prune_stale_merge_worktrees(keep=keep)


def _enospc() -> VerifyScript:
    return VerifyScript(result=VerifyResult(
        passed=False, test_output='E   OSError: [Errno 28] No space left on device',
        lint_output='', type_output='', summary='disk full',
    ))


@pytest.mark.asyncio
class TestRunPostMergeVerify:
    async def test_the_verifier_is_required(self, scene: _Scene) -> None:
        without_a_verifier: dict[str, Any] = {
            'timeouts': {}, 'enospc_retries': {}, 'max_timeouts': 3, 'max_enospc': 1,
        }
        with pytest.raises(TypeError, match='verifier'):
            await run_post_merge_verify(
                scene.git_ops, scene.req, scene.merge_wt, **without_a_verifier,
            )

    async def test_a_pass_lands_and_keeps_the_worktree(self, scene: _Scene) -> None:
        verifier = FakeVerifier(passes())

        assert await scene.verify(verifier) is None
        assert verifier.verified == [TASK_ID]
        assert scene.merge_wt.exists()

    async def test_a_categorised_failure_blocks_with_its_frozen_prefix(self, scene: _Scene) -> None:
        verifier = FakeVerifier(fails(category='test_failure', summary='2 failed'))

        outcome = await scene.verify(verifier)

        assert outcome is not None and outcome.status == 'blocked'
        assert outcome.reason.startswith(
            'Post-merge verification failed: 2 failed [category: test_failure]',
        ), outcome.reason
        assert outcome.failure_category == 'test_failure'
        assert outcome.stale_candidate is None
        assert not scene.merge_wt.exists()

    async def test_the_disk_guard_short_circuits_without_a_verify(self, scene: _Scene) -> None:
        verifier = FakeVerifier(disk_reason='Transient infrastructure failure (disk pressure): low')

        outcome = await scene.verify(verifier)

        assert outcome is not None
        assert outcome.reason == 'Transient infrastructure failure (disk pressure): low'
        assert outcome.verify_skipped is True
        assert verifier.verified == []
        assert not scene.merge_wt.exists()

    async def test_an_enospc_red_retries_once_inside_its_budget(self, scene: _Scene) -> None:
        verifier = FakeVerifier(sequence=[_enospc(), passes()])
        enospc_retries: dict[str, int] = {}

        outcome = await scene.verify(verifier, enospc_retries=enospc_retries)

        assert outcome is None
        assert verifier.verified == [TASK_ID, TASK_ID]
        assert enospc_retries == {TASK_ID: 1}

    async def test_a_spent_enospc_budget_holds_as_transient_infra(self, scene: _Scene) -> None:
        verifier = FakeVerifier(_enospc())

        outcome = await scene.verify(verifier, enospc_retries={TASK_ID: 1})

        assert outcome is not None
        assert outcome.reason.startswith('Transient infrastructure failure (disk pressure): ')
        assert verifier.verified == [TASK_ID]

    async def test_a_remote_enospc_red_benches_the_host_instead_of_retrying_it(
        self, scene: _Scene,
    ) -> None:
        """Task 7038 test (e): a remote out of disk is unavailable, not pruned-and-retried."""
        git_ops = _PruneRecordingGitOps(_git_config(), scene.git_ops.project_root)
        scene.git_ops = git_ops
        remote = _ScriptedRemote(_enospc().result)
        budget: dict[str, int] = {}

        with pytest.raises(RunnerUnavailable) as excinfo:
            await scene.verify(FakeVerifier(), runner=remote, enospc_retries=budget)

        assert excinfo.value.kind == 'host_disk_pressure'
        assert repr(remote.name) in str(excinfo.value)
        assert remote.calls == [scene.merge_sha]
        assert budget == {}
        assert git_ops.prunes == []

    async def test_a_flock_contention_red_keeps_its_own_arm(self, scene: _Scene) -> None:
        remote = _ScriptedRemote(make_flock_contention_result('laptop', 111, 222))
        escalations = _ContentionEscalations()

        outcome = await scene.verify(
            FakeVerifier(), runner=remote, escalation_queue=escalations,
        )

        assert outcome is not None
        assert outcome.reason.startswith('Post-merge verification blocked: ')
        assert outcome.reason.endswith(f'[category: {FLOCK_CONTENTION_CATEGORY}]')
        assert outcome.failure_category == FLOCK_CONTENTION_CATEGORY
        [alarm] = escalations.filed
        assert alarm.category == 'verify_worktree_contention'
        assert alarm.level == 2


def _rev_parse(repo: Path, rev: str) -> str:
    return subprocess.run(
        ['git', 'rev-parse', rev], cwd=repo, env=git_env_with_ceiling(repo),
        check=True, capture_output=True, text=True,
    ).stdout.strip()


async def _move_the_branch(scene: _Scene) -> None:
    """Commit again on the task branch, as task 3618's steward did mid-verify."""
    (scene.req.worktree / 'fix.txt').write_text('fix\n')
    assert await scene.git_ops.commit(scene.req.worktree, 'Fix the bug') is not None


def _finalized_data(outcome: MergeOutcome) -> dict[str, Any]:
    """The ``merge_finalized`` payload a request settled with *outcome* writes."""
    record = TerminalOutcomeRecord.of_outcome(
        request_id='mr-1', task_id=TASK_ID, branch=f'task/{TASK_ID}', snapshot_tip=None,
        generation=1, outcome=outcome, lane=None, route=None,
    )
    return record.merge_finalized_data(absorbed_request_ids=[], queue_to_land_secs=None)


@pytest.mark.asyncio
class TestARedOfAnOvertakenCandidate:
    """A red of a candidate its branch has moved past is stale, not the branch's fault (task 3962)."""

    async def test_the_red_is_reported_stale_with_both_tips(self, scene: _Scene) -> None:
        await _move_the_branch(scene)
        repo = scene.git_ops.project_root
        red = fails(category='test_failure', summary='2 failed')
        verifier = FakeVerifier(red)

        outcome = await scene.verify(verifier)

        assert outcome is not None and outcome.status == 'blocked'
        assert outcome.block_category is MergeBlockCategory.POST_MERGE_VERIFY
        stale = StaleCandidate(
            verified_tip=_rev_parse(repo, f'{scene.merge_sha}^2'),
            live_tip=_rev_parse(repo, f'task/{TASK_ID}'),
        )
        assert outcome.stale_candidate == stale
        assert stale.verified_tip in outcome.reason
        assert stale.live_tip in outcome.reason
        assert outcome.failure_category == 'test_failure'
        assert outcome.failure_cause_hint == red.result.cause_hint
        assert verifier.investigations == []
        assert not scene.merge_wt.exists()

    async def test_the_merge_finalized_row_names_both_tips(self, scene: _Scene) -> None:
        await _move_the_branch(scene)

        outcome = await scene.verify(FakeVerifier(fails(category='test_failure', summary='2 failed')))

        assert outcome is not None and outcome.stale_candidate is not None
        assert _finalized_data(outcome) == {
            **_finalized_data(MergeOutcome('blocked', reason=outcome.reason)),
            'stale_verified_tip': outcome.stale_candidate.verified_tip,
            'stale_live_tip': outcome.stale_candidate.live_tip,
        }

    async def test_a_batch_owner_red_is_left_to_the_culprit_scan(self, scene: _Scene) -> None:
        await _move_the_branch(scene)

        outcome = await scene.verify(
            FakeVerifier(fails(category='test_failure', summary='2 failed')), chain_items=2,
        )

        assert outcome is not None and outcome.status == 'blocked'
        assert outcome.stale_candidate is None

    async def test_a_spent_enospc_red_keeps_its_transient_infra_hold(self, scene: _Scene) -> None:
        await _move_the_branch(scene)

        outcome = await scene.verify(FakeVerifier(_enospc()), enospc_retries={TASK_ID: 1})

        assert outcome is not None
        assert outcome.reason.startswith('Transient infrastructure failure (disk pressure): ')
        assert outcome.stale_candidate is None


@pytest.mark.asyncio
class TestCrossCheckOfARemoteGreen:
    async def test_a_local_fail_withholds_the_land_halts_and_quarantines(
        self, scene: _Scene,
    ) -> None:
        quarantined: list[tuple[str, str]] = []
        halts: list[str] = []
        escalations = RecordingEscalations()

        outcome = await scene.verify(
            FakeVerifier(fails(category='test_failure', summary='red on the anchor')),
            runner=FakeRemoteRunner('laptop'),
            quarantine_divergent=lambda host, reason: quarantined.append((host, reason)),
            halt_hook=halts.append,
            escalation_queue=escalations,
        )

        assert outcome is not None and outcome.status == 'blocked'
        assert 'red on the anchor' in outcome.reason
        [(host, reason)] = quarantined
        assert host == 'laptop'
        for fact in (scene.merge_sha, TASK_ID, 'test_failure'):
            assert fact in reason, (fact, reason)
        assert len(halts) == 1 and 'suspected red main' in halts[0]
        [divergence] = escalations.filed
        assert divergence.category == 'verify_cross_check_mismatch'
        assert divergence.level == 2

    async def test_an_unavailable_anchor_is_inconclusive_and_trusts_the_remote(
        self, scene: _Scene,
    ) -> None:
        quarantined: list[tuple[str, str]] = []
        halts: list[str] = []

        outcome = await scene.verify(
            FakeVerifier(raises(RunnerUnavailable('anchor down'))),
            runner=FakeRemoteRunner('laptop'),
            quarantine_divergent=lambda host, reason: quarantined.append((host, reason)),
            halt_hook=halts.append,
        )

        assert outcome is None
        assert quarantined == []
        assert halts == []

    async def test_an_agreeing_anchor_lands(self, scene: _Scene) -> None:
        verifier = FakeVerifier(passes())
        remote = FakeRemoteRunner('laptop')

        assert await scene.verify(verifier, runner=remote) is None
        assert remote.calls == [scene.merge_sha]
        assert verifier.verified == [TASK_ID]


class _Verdicts:
    """A verdict sink that keeps every call, so a test can count them."""

    def __init__(self) -> None:
        self.calls: list[tuple[VerdictFacts, VerifyResult]] = []

    def __call__(self, facts: VerdictFacts, result: VerifyResult) -> None:
        self.calls.append((facts, result))

    def only(self) -> tuple[VerdictFacts, VerifyResult]:
        [call] = self.calls
        return call


def _unscoped_gate_red_with_disk_full_text() -> VerifyResult:
    return VerifyResult(
        passed=False, test_output='', lint_output='',
        type_output='error: [Errno 28] No space left on device', summary='shared',
        category=UNSCOPED_TYPECHECK_FAILED_CATEGORY,
    )


@pytest.mark.asyncio
class TestVerdictSink:
    async def test_a_pass_hands_the_sink_its_facts_once(self, scene: _Scene) -> None:
        verdicts = _Verdicts()

        assert await scene.verify(FakeVerifier(passes()), verdict_sink=verdicts) is None

        facts, result = verdicts.only()
        assert (facts.evidence, facts.host) == (Evidence.PASS, 'local')
        assert facts.duration_secs >= 0
        assert result.passed

    async def test_a_capture_keeps_what_the_verify_handed_it(self, scene: _Scene) -> None:
        capture = VerdictCapture('req-pmv')

        await scene.verify(FakeVerifier(passes()), verdict_sink=capture)

        assert capture.delivered is not None
        assert capture.verdict_of(None, host='unused') == capture.delivered[0]

    async def test_a_red_hands_the_sink_red_facts_and_keeps_its_outcome(self, scene: _Scene) -> None:
        verdicts = _Verdicts()

        outcome = await scene.verify(
            FakeVerifier(fails(category='test_failure', summary='2 failed')), verdict_sink=verdicts,
        )

        facts, result = verdicts.only()
        assert facts.evidence is Evidence.RED
        assert not result.passed
        assert outcome is not None and outcome.status == 'blocked'
        assert outcome.reason.startswith(
            'Post-merge verification failed: 2 failed [category: test_failure]',
        ), outcome.reason
        assert outcome.failure_category == 'test_failure'

    @pytest.mark.parametrize(('command', 'blocker'), [
        ('ONLY={member} bash suite/run_all.sh', None),
        (None, ScanBlocker.NO_MEMBER_COMMAND),
    ], ids=['member_command', 'no_member_command'])
    async def test_a_red_member_is_scannable_when_the_project_can_run_one(
        self, scene: _Scene, command: str | None, blocker: ScanBlocker | None,
    ) -> None:
        verdicts = _Verdicts()
        scene.req.config.merge_evidence.scan_member_command = command
        red = replace(
            fails(category='test_failure', summary='1 failed').result,
            test_leg_failed=True, run_all_failed_members=['test_a.sh'],
        )

        await scene.verify(FakeVerifier(VerifyScript(result=red)), verdict_sink=verdicts)

        failing = verdicts.only()[0].failing
        assert failing is not None
        assert failing.checks == (Check(CheckKind.RUN_ALL_MEMBER, None, 'test_a.sh'),)
        assert failing.blocker is blocker

    async def test_one_verdict_per_verify_retries_included(self, scene: _Scene) -> None:
        verdicts = _Verdicts()
        verifier = FakeVerifier(sequence=[_enospc(), passes()])

        assert await scene.verify(verifier, verdict_sink=verdicts) is None

        assert verifier.verified == [TASK_ID, TASK_ID]
        assert verdicts.only()[0].evidence is Evidence.PASS

    async def test_the_disk_guard_skip_hands_the_sink_nothing(self, scene: _Scene) -> None:
        verdicts = _Verdicts()
        verifier = FakeVerifier(disk_reason='Transient infrastructure failure (disk pressure): low')

        outcome = await scene.verify(verifier, verdict_sink=verdicts)

        assert outcome is not None and outcome.verify_skipped
        assert verdicts.calls == []

    async def test_a_verify_that_raises_hands_the_sink_nothing(self, scene: _Scene) -> None:
        verdicts = _Verdicts()

        with pytest.raises(RuntimeError, match='verifier broke'):
            await scene.verify(
                FakeVerifier(raises(RuntimeError('verifier broke'))), verdict_sink=verdicts,
            )

        assert verdicts.calls == []

    async def test_a_sink_that_raises_never_fails_the_verify(
        self, scene: _Scene, caplog: pytest.LogCaptureFixture,
    ) -> None:
        def broken_sink(facts: VerdictFacts, result: VerifyResult) -> None:
            raise RuntimeError('sink broke')

        with caplog.at_level('ERROR', logger='orchestrator.merge_lane'):
            outcome = await scene.verify(FakeVerifier(passes()), verdict_sink=broken_sink)

        assert outcome is None
        assert any(
            TASK_ID in record.getMessage() and record.exc_info is not None
            for record in caplog.records if record.name == 'orchestrator.merge_lane'
        ), caplog.records

    async def test_a_local_fail_adopted_over_a_remote_green_is_the_verdict(self, scene: _Scene) -> None:
        verdicts = _Verdicts()

        outcome = await scene.verify(
            FakeVerifier(fails(category='test_failure', summary='red on the anchor')),
            runner=FakeRemoteRunner('laptop'),
            quarantine_divergent=lambda _host, _reason: None,
            halt_hook=[].append,
            escalation_queue=RecordingEscalations(),
            verdict_sink=verdicts,
        )

        assert outcome is not None and outcome.status == 'blocked'
        facts, result = verdicts.only()
        assert (facts.evidence, facts.host) == (Evidence.RED, 'local')
        assert result.summary == 'red on the anchor'

    async def test_an_agreeing_anchor_leaves_the_remote_as_the_verdict(self, scene: _Scene) -> None:
        verdicts = _Verdicts()

        outcome = await scene.verify(
            FakeVerifier(passes()), runner=FakeRemoteRunner('laptop'), verdict_sink=verdicts,
        )

        assert outcome is None
        facts, _ = verdicts.only()
        assert (facts.evidence, facts.host) == (Evidence.PASS, 'laptop')


@pytest.mark.asyncio
class TestTheHostOfARebuiltVerdict:
    """A scheduled verify's verdict is rebuilt with the schedule's record; its facts still name the host that ran it."""

    @pytest.mark.parametrize(
        ('script', 'evidence'),
        [
            pytest.param(passes(), Evidence.PASS, id='pass'),
            pytest.param(fails(category='test_failure', summary='2 failed'), Evidence.RED, id='red'),
        ],
    )
    async def test_a_remote_verdict_names_the_remote(
        self, scene: _Scene, script: VerifyScript, evidence: Evidence,
    ) -> None:
        _schedule_in_log_mode(scene, verify_cross_check_remote_green=False)
        verdicts = _Verdicts()

        await scene.verify(FakeVerifier(), runner=_ScriptedRemote(script.result), verdict_sink=verdicts)

        facts, result = verdicts.only()
        assert result.schedule_dispatch is not None
        assert (facts.evidence, facts.host) == (evidence, 'laptop')

    async def test_a_remote_pass_an_agreeing_anchor_leaves_standing_names_the_remote(self, scene: _Scene) -> None:
        _schedule_in_log_mode(scene)
        verdicts = _Verdicts()
        anchor = FakeVerifier(passes())

        await scene.verify(anchor, runner=FakeRemoteRunner('laptop'), verdict_sink=verdicts)

        assert anchor.verified == [TASK_ID]
        facts, result = verdicts.only()
        assert result.schedule_dispatch is not None
        assert (facts.evidence, facts.host) == (Evidence.PASS, 'laptop')

    async def test_an_anchor_fail_adopted_over_a_remote_pass_is_local(self, scene: _Scene) -> None:
        _schedule_in_log_mode(scene)
        verdicts = _Verdicts()

        await scene.verify(
            FakeVerifier(fails(category='test_failure', summary='red on the anchor')),
            runner=FakeRemoteRunner('laptop'), escalation_queue=RecordingEscalations(), verdict_sink=verdicts,
        )

        facts, result = verdicts.only()
        assert result.schedule_dispatch is not None
        assert result.summary == 'red on the anchor'
        assert (facts.evidence, facts.host) == (Evidence.RED, 'local')

    async def test_a_verify_handed_no_remote_is_local(self, scene: _Scene) -> None:
        _schedule_in_log_mode(scene)
        verdicts = _Verdicts()

        await scene.verify(FakeVerifier(passes()), verdict_sink=verdicts)

        facts, result = verdicts.only()
        assert result.schedule_dispatch is not None
        assert facts.host == 'local'

    async def test_a_remote_red_retried_green_on_the_remote_names_the_remote(self, scene: _Scene) -> None:
        _schedule_in_log_mode(scene, verify_cross_check_remote_green=False)
        verdicts = _Verdicts()
        remote = _SequencedRemote(
            fails(category=FailureCategory.ENV_TRANSIENT, summary='infra').result, passes().result,
        )

        await scene.verify(FakeVerifier(), runner=remote, verdict_sink=verdicts)

        assert remote.calls == [scene.merge_sha, scene.merge_sha]
        facts, result = verdicts.only()
        assert result.schedule_dispatch is not None
        assert (facts.evidence, facts.host) == (Evidence.PASS, 'laptop')


@pytest.mark.asyncio
class TestOneInfraPredicateForTheFactsAndTheOutcome:
    async def test_a_spent_enospc_budget(self, scene: _Scene) -> None:
        verdicts = _Verdicts()

        outcome = await scene.verify(
            FakeVerifier(_enospc()), enospc_retries={TASK_ID: 1}, verdict_sink=verdicts,
        )

        facts, _ = verdicts.only()
        assert (facts.evidence, facts.no_evidence) == (Evidence.NONE, NoEvidence.INFRA)
        assert outcome is not None
        assert outcome.reason.startswith(TRANSIENT_INFRA_REASON_PREFIX), outcome.reason

    async def test_flock_contention(self, scene: _Scene) -> None:
        verdicts = _Verdicts()

        outcome = await scene.verify(
            FakeVerifier(),
            runner=_ScriptedRemote(make_flock_contention_result('laptop', 111, 222)),
            escalation_queue=_ContentionEscalations(),
            verdict_sink=verdicts,
        )

        facts, _ = verdicts.only()
        assert (facts.evidence, facts.no_evidence, facts.host) == (Evidence.NONE, NoEvidence.INFRA, 'laptop')
        assert outcome is not None
        assert outcome.reason.startswith('Post-merge verification blocked: '), outcome.reason

    async def test_an_unscoped_gate_red_with_disk_full_text_is_not_infra(self, scene: _Scene) -> None:
        verdicts = _Verdicts()

        outcome = await scene.verify(
            FakeVerifier(),
            runner=_ScriptedRemote(_unscoped_gate_red_with_disk_full_text()),
            verdict_sink=verdicts,
        )

        facts, _ = verdicts.only()
        assert facts.evidence is Evidence.RED
        assert facts.failing is not None and facts.failing.blocker is ScanBlocker.UNSCOPED_GATE
        assert outcome is not None
        assert outcome.reason.startswith(
            'Post-merge verification failed: unscoped type-check failed',
        ), outcome.reason
        assert not outcome.reason.startswith(TRANSIENT_INFRA_REASON_PREFIX)


class _RecordingEventStore:
    run_id = 'pmv-run'

    def __init__(self) -> None:
        self.events: list[tuple[Any, dict[str, Any]]] = []

    def emit(self, event_type: Any, *, data: dict[str, Any] | None = None, **_kw: Any) -> int | None:
        self.events.append((event_type, dict(data or {})))
        return None

    def of(self, event_type: EventType) -> list[dict[str, Any]]:
        return [data for kind, data in self.events if kind == event_type]


class _NarrowLane:
    """A repo whose main registers one module, with the narrow merge gate configured for its docs."""

    def __init__(self, tmp_path: Path, module: dict[str, str] = REGISTERED_MODULE) -> None:
        self.tmp_path = tmp_path
        self.repo = seed_repo(tmp_path / 'repo', RepoSeed(
            files=(('README.md', '# Test\n'), ('docs/a.md', 'a\n'), *module.items()),
            message='Initial commit',
        ))
        self.events = _RecordingEventStore()
        self.recorder = NarrowGateRecorder()
        self.results: list[VerifyResult] = []

    def config(self, *, enabled: bool) -> OrchestratorConfig:
        path = self.tmp_path / 'dark-factory-orchestrator.yaml'
        path.write_text(yaml.safe_dump({
            'project_root': str(self.repo),
            'git': _git_config().model_dump(include={
                'main_branch', 'branch_prefix', 'remote', 'worktree_dir', 'push_after_advance',
            }),
            'escalate_preexisting_main_break': False,
            'verify_cross_check_remote_green': True,
            'narrow_merge_gate': {'enabled': enabled, 'docs_paths': ['docs/**']},
            'verify_cold_preprovision_command': '',
        }))
        return load_config(path)

    async def merge(
        self, files: dict[str, str], *, enabled: bool = True,
    ) -> tuple[_Scene, str]:
        """The merged scene and the main sha it was built on."""
        base = await GitOps(_git_config(), self.repo).get_main_sha()
        return await _merged_scene(self.repo, self.config(enabled=enabled), files), base

    async def verify(self, scene: _Scene, **options: Any) -> MergeOutcome | None:
        return await scene.verify(
            FakeVerifier(delegates_to(self.recorder)), event_store=self.events,
            on_result=self.results.append, **options,
        )

    def resolutions(self) -> list[dict[str, Any]]:
        return self.events.of(EventType.merge_gate_resolution)


@pytest.fixture
def lane(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _NarrowLane:
    built = _NarrowLane(tmp_path)
    # The autouse config isolation pins ORCH_PROJECT_ROOT to tmp_path, which outranks the yaml's
    # project_root; module discovery must walk the repo.
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(built.repo))
    return built


_DOCS = {'docs/x.md': 'x\n'}


def _rendered(decision: NarrowGateDecision | None) -> list[str]:
    assert decision is not None and decision.plan is not None
    return [render(run.cmd) for run in decision.plan.runs if run.cmd is not None]


@pytest.mark.asyncio
class TestNarrowMergeGate:
    """Task 5411: a docs or comments merge verifies on the local host under its narrow command set."""

    async def test_a_docs_merge_lands_on_a_local_narrow_verify(self, lane: _NarrowLane) -> None:
        scene, base = await lane.merge(_DOCS)

        assert await lane.verify(scene, narrow_gate_base=base) is None
        [decision] = lane.recorder.decisions
        assert decision is not None and decision.resolution is MergeGateResolution.DOCS

    async def test_a_narrow_verify_runs_on_the_handed_remote_without_a_cross_check(self, lane: _NarrowLane) -> None:
        scene, base = await lane.merge(_DOCS)
        remote = _EvidencingRemote()

        assert await lane.verify(scene, narrow_gate_base=base, runner=remote) is None

        assert remote.calls == [scene.merge_sha]
        [spec] = remote.specs
        assert spec.narrow_gate is not None
        assert spec.narrow_gate.decision() == await _docs_decision(scene, base)
        assert lane.recorder.decisions == [], 'neither a local narrow run nor a cross-check ran'
        [event] = lane.resolutions()
        assert (event['resolution'], event['runner']) == ('docs_gate', 'laptop')

    async def test_the_resolution_is_recorded_with_what_ran(self, lane: _NarrowLane) -> None:
        scene, base = await lane.merge(_DOCS)

        await lane.verify(scene, narrow_gate_base=base)

        [event] = lane.resolutions()
        [decision] = lane.recorder.decisions
        assert _rendered(decision)
        assert {key: event[key] for key in (
            'resolution', 'decided', 'changed_paths', 'commands', 'passed', 'base_sha', 'decided_by', 'merge_sha',
            'runner',
        )} == {
            'resolution': 'docs_gate', 'decided': 'docs_gate', 'changed_paths': ['docs/x.md'],
            'commands': _rendered(decision), 'passed': True, 'base_sha': base, 'decided_by': 'merge_verify',
            'merge_sha': scene.merge_sha, 'runner': 'local',
        }
        assert isinstance(event['duration_ms'], int) and event['duration_ms'] >= 0

    async def test_a_verify_that_did_not_run_the_decided_plan_records_the_full_gate_it_ran(
        self, lane: _NarrowLane,
    ) -> None:
        lane.recorder = NarrowGateRecorder(runs_narrow=False)
        scene, base = await lane.merge(_DOCS)

        await lane.verify(scene, narrow_gate_base=base)

        [event] = lane.resolutions()
        assert (event['resolution'], event['decided'], event['commands']) == ('full_gate', 'docs_gate', None)

    async def test_a_narrow_pass_neither_feeds_the_shadow_nor_seeds_the_baseline(self, lane: _NarrowLane) -> None:
        scene, base = await lane.merge(_DOCS)

        assert await lane.verify(scene, narrow_gate_base=base) is None
        assert lane.results == []
        assert cached_main_baseline_failing_ids(scene.merge_sha) is None

    async def test_a_narrow_pass_over_a_known_red_main_is_withheld(self, lane: _NarrowLane) -> None:
        scene, base = await lane.merge(_DOCS)
        seed_main_baseline(await scene.git_ops.get_main_sha(), frozenset({'pkg/tests/test_x.py::test_red'}))

        outcome = await lane.verify(scene, narrow_gate_base=base)

        assert outcome is not None and outcome.status == 'blocked'
        assert outcome.reason.startswith(TRIVIAL_PASS_MAIN_RED_REASON_PREFIX), outcome.reason
        assert 'docs_gate' in outcome.reason

    async def test_a_code_merge_takes_the_full_gate_and_records_why(self, lane: _NarrowLane) -> None:
        scene, base = await lane.merge({SOURCE: '"""Module."""\nx = 2\n'})
        remote = _ScriptedRemote(passes().result)

        assert await lane.verify(scene, narrow_gate_base=base, runner=remote) is None
        assert remote.calls == [scene.merge_sha]
        assert lane.recorder.decisions == [None]
        [event] = lane.resolutions()
        assert (event['resolution'], event['decided'], event['miss_reason'], event['commands']) == (
            'full_gate', 'full_gate', MissReason.CODE_CHANGED, None,
        )

    async def test_a_scheduled_code_merge_records_the_remote_that_verified_it(self, lane: _NarrowLane) -> None:
        scene, base = await lane.merge({SOURCE: '"""Module."""\nx = 2\n'})
        _schedule_in_log_mode(scene)
        verdicts = _Verdicts()

        await lane.verify(
            scene, narrow_gate_base=base, runner=_ScriptedRemote(passes().result), verdict_sink=verdicts,
        )

        assert verdicts.only()[1].schedule_dispatch is not None
        [event] = lane.resolutions()
        assert (event['resolution'], event['runner']) == ('full_gate', 'laptop')

    async def test_a_trivial_pass_never_feeds_the_shadow(self, lane: _NarrowLane) -> None:
        scene, _base = await lane.merge({'pyproject.toml': '[project]\nname = "x"\n'})
        lane.recorder.trivial = True

        assert await lane.verify(scene) is None
        assert lane.results == []

    async def test_without_a_base_the_lane_is_unchanged(self, lane: _NarrowLane) -> None:
        scene, _base = await lane.merge(_DOCS)

        assert await lane.verify(scene) is None
        assert lane.recorder.decisions == [None]
        assert lane.resolutions() == []
        assert len(lane.results) == 1

    async def test_a_disabled_gate_leaves_the_lane_unchanged(self, lane: _NarrowLane) -> None:
        scene, base = await lane.merge(_DOCS, enabled=False)

        assert await lane.verify(scene, narrow_gate_base=base) is None
        assert lane.recorder.decisions == [None]
        assert lane.resolutions() == []


_FULL_PASS = replace(
    passes().result, failing_test_ids=[], failing_test_ids_by_module={'A': []}, skipped_test_ids=[],
)


async def _guard_on_a_red_of_module_a(scene: _Scene, tmp_path: Path) -> tuple[MainProbeRecord, MainProbeHarness]:
    """The task-role contagion guard's record on a red of module A, once *scene*'s merge is main's tip."""
    task_tree = tmp_path / 'task'
    (task_tree / 'A' / 'tests').mkdir(parents=True)
    (task_tree / 'A' / 'tests' / 'test_a.py').write_text('')
    red = VerifyResult(
        passed=False, test_output='FAILED A/tests/test_a.py::test_x - boom\n', lint_output='', type_output='',
        summary='red', category='test_failure', units=(module_leg_unit('A', 'test', 1),),
    )
    harness = MainProbeHarness(scene.req.config, scene.merge_sha, tmp_path / 'probe')
    harness.scoped_result = passes().result
    records: list[MainProbeRecord] = []

    async def sink(record: MainProbeRecord) -> None:
        records.append(record)

    with harness.patched():
        await main_probe_verdict(
            task_tree, scene.req.config, [PROBE_MODULES['A']], None, red, harness.git_ops,
            role='task', record_sink=sink,
        )
    [record] = records
    return record, harness


@pytest.mark.asyncio
class TestWhichPassesAnswerForMainsTip:
    """The gate decides which landed tips answer the contagion guard without a probe (task 15697)."""

    async def test_a_full_pass_that_collected_junit_does(self, scene: _Scene, tmp_path: Path) -> None:
        assert await scene.verify(FakeVerifier(VerifyScript(result=_FULL_PASS))) is None

        record, harness = await _guard_on_a_red_of_module_a(scene, tmp_path)

        assert (record.decision.path, record.decision.reason) == (
            ProbePath.BASELINE_HIT, ProbeReason.BASELINE_ATTRIBUTED,
        )
        assert harness.worktrees == []

    async def test_a_narrow_pass_does_not(self, lane: _NarrowLane, tmp_path: Path) -> None:
        async def with_junit(*args: Any, **options: Any) -> VerifyResult:
            return replace(await lane.recorder(*args, **options), failing_test_ids_by_module={'A': []})

        scene, base = await lane.merge(_DOCS)
        verifier = FakeVerifier(delegates_to(with_junit))
        assert await scene.verify(verifier, event_store=lane.events, narrow_gate_base=base) is None

        record, _ = await _guard_on_a_red_of_module_a(scene, tmp_path)

        assert (record.decision.path, record.decision.reason) == (ProbePath.LEGACY_PROBE, ProbeReason.PROBE_PASSED)

    async def test_a_full_pass_over_a_known_red_does_not(self, scene: _Scene, tmp_path: Path) -> None:
        known_red = CoveredCheck(module='A', test_id='tests/test_a.py::test_known', file='tests/test_a.py')
        over_it = replace(_FULL_PASS, over_known_red=(known_red,))
        assert await scene.verify(FakeVerifier(VerifyScript(result=over_it))) is None

        record, _ = await _guard_on_a_red_of_module_a(scene, tmp_path)

        assert (record.decision.path, record.decision.reason) == (ProbePath.LEGACY_PROBE, ProbeReason.PROBE_PASSED)


@pytest.mark.asyncio
class TestANarrowGateOnARealRemote:
    """Task 14033 PROOF rows 1 and 2, through a real RemoteRunner (``_narrow_remote_host.py``)."""

    async def test_an_unevidenced_remote_pass_never_lands(self, lane: _NarrowLane) -> None:
        scene, base = await lane.merge(_DOCS)
        # The host's scoped verify answers the narrow resolution with no plan and no units.
        host = NarrowRemoteHost(lane.repo, scene.req.config, run_scoped=NarrowGateRecorder())

        with pytest.raises(RunnerUnavailable) as refused:
            await lane.verify(scene, narrow_gate_base=base, runner=host.runner)

        assert refused.value.kind == 'no_verdict'
        assert len(host.verdicts) == 1 and host.verdicts[0].passed
        assert lane.resolutions() == []
        assert scene.merge_wt.exists(), 'the merge worktree is the caller\'s to clean'

    async def test_a_docs_merge_lands_on_the_remote_running_exactly_its_plan(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        lane = _NarrowLane(tmp_path, RUNNABLE_MODULE)
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(lane.repo))
        put_pytest_on_path(tmp_path, monkeypatch)
        scene, base = await lane.merge(_DOCS)
        decision = await _docs_decision(scene, base)
        assert decision.plan is not None
        host = NarrowRemoteHost(lane.repo, scene.req.config)

        assert await lane.verify(scene, narrow_gate_base=base, runner=host.runner) is None

        [verdict] = host.verdicts
        assert verdict.plan == decision.plan.to_dict()
        assert verdict.case_timings
        [event] = lane.resolutions()
        assert (event['resolution'], event['runner']) == ('docs_gate', 'laptop')
        assert event['commands'] == list(planned_commands(decision.plan))
        assert lane.recorder.decisions == []


async def _docs_decision(scene: _Scene, base: str) -> NarrowGateDecision:
    decision = await narrow_merge_gate_decision(
        scene.merge_wt, scene.req.config, base_sha=base, merge_sha=scene.merge_sha,
    )
    assert decision.resolution is MergeGateResolution.DOCS, decision
    return decision


def _outsized(decision: NarrowGateDecision) -> NarrowGateDecision:
    """*decision* with a guard run scoped to enough targets that no argv word could hold its spec."""
    assert decision.plan is not None
    targets = tuple(f'pkg/tests/test_whole_tree_guard_family_case_{case:05d}.py' for case in range(1500))
    guard = PlannedRun(
        'pkg', parse_config_command(f'cd pkg && uv run pytest {" ".join(targets)}'), ScopeKind.FILE_SCOPED,
        'pytest: docs_gate: an outsized whole-tree guard family', scoped_targets=targets,
    )
    return NarrowGateDecision(
        decision.classification, VerifyPlan(runs=(*decision.plan.runs, guard)), decision.changed_paths,
    )


@pytest.mark.asyncio
class TestDecidedGate:
    """Task 6661: a gate the caller already decided runs as handed, on the host it was handed (task 14033)."""

    async def test_a_decided_docs_gate_runs_on_the_handed_remote_and_is_recorded(self, lane: _NarrowLane) -> None:
        scene, base = await lane.merge(_DOCS)
        decision = await _docs_decision(scene, base)
        remote = _EvidencingRemote()

        assert await lane.verify(scene, decided_gate=DecidedGate(decision, base_sha=base), runner=remote) is None

        assert remote.calls == [scene.merge_sha]
        [spec] = remote.specs
        assert spec.narrow_gate is not None and spec.narrow_gate.decision() == decision
        assert lane.recorder.decisions == []
        [event] = lane.resolutions()
        assert {key: event[key] for key in (
            'decided', 'changed_paths', 'commands', 'passed', 'base_sha', 'decided_by', 'runner',
        )} == {
            'decided': 'docs_gate', 'changed_paths': list(decision.changed_paths),
            'commands': _rendered(decision), 'passed': True, 'base_sha': base, 'decided_by': 'reverify_gate',
            'runner': 'laptop',
        }
        assert isinstance(event['duration_ms'], int) and event['duration_ms'] >= 0

    async def test_an_outsized_gate_runs_on_the_handed_remote(self, lane: _NarrowLane) -> None:
        # Task 15705: the spec crosses ssh on stdin, so its size does not decide where the gate runs.
        scene, base = await lane.merge(_DOCS)
        decision = _outsized(await _docs_decision(scene, base))
        remote = _EvidencingRemote()

        assert await lane.verify(scene, decided_gate=DecidedGate(decision, base_sha=base), runner=remote) is None

        assert remote.calls == [scene.merge_sha]
        [spec] = remote.specs
        assert len(spec_to_json(spec).encode()) > MAX_ARG_STRLEN
        assert spec.narrow_gate is not None and spec.narrow_gate.decision() == decision
        assert lane.recorder.decisions == []
        [event] = lane.resolutions()
        assert (event['resolution'], event['runner']) == ('docs_gate', 'laptop')

    @pytest.mark.parametrize('other', ['history_leg_command', 'narrow_gate_base'])
    async def test_a_decided_gate_is_exclusive_with_the_other_gate_inputs(
        self, lane: _NarrowLane, other: str,
    ) -> None:
        scene, base = await lane.merge(_DOCS)
        decision = await _docs_decision(scene, base)
        given = {'history_leg_command': 'pytest tests/ -m reads_git_history', 'narrow_gate_base': base}

        with pytest.raises(ValueError) as refused:
            await lane.verify(scene, decided_gate=DecidedGate(decision, base_sha=base), **{other: given[other]})

        assert 'decided_gate' in str(refused.value) and other in str(refused.value)
        assert lane.recorder.decisions == []


class _ChainRecorder:
    """A passing scoped verify that records whether, and which, chain task ids it was handed."""

    def __init__(self) -> None:
        self.chains: list[tuple[str, ...] | None] = []
        self.handed_a_chain: list[bool] = []

    async def __call__(self, *_args: Any, **options: Any) -> VerifyResult:
        self.handed_a_chain.append('chain_task_ids' in options)
        self.chains.append(options.get('chain_task_ids'))
        return passes().result


_CHAIN = ChainMembers(request_ids=('req-7', 'req-8'), task_ids=('7', '8'))


@pytest.mark.asyncio
class TestTheChainReachesEveryLocalVerify:
    """Task 12332: the verify outcome store records a merge run's chain from the dispatch facts."""

    @pytest.mark.parametrize('remote', [False, True], ids=['local_gate', 'cross_check_anchor'])
    async def test_the_dispatch_facts_chain_reaches_run_scoped(self, scene: _Scene, remote: bool) -> None:
        recorder = _ChainRecorder()
        options: dict[str, Any] = {'runner': FakeRemoteRunner('laptop')} if remote else {}

        outcome = await scene.verify(
            FakeVerifier(delegates_to(recorder)),
            dispatch_facts=MergeVerifyDispatchFacts(members=_CHAIN), **options,
        )

        assert outcome is None
        assert recorder.chains and set(recorder.chains) == {('7', '8')}

    @pytest.mark.parametrize(
        'facts', [None, MergeVerifyDispatchFacts()], ids=['no_facts', 'facts_without_members'],
    )
    async def test_without_a_known_chain_run_scoped_gets_no_chain_keyword(
        self, scene: _Scene, facts: MergeVerifyDispatchFacts | None,
    ) -> None:
        recorder = _ChainRecorder()

        outcome = await scene.verify(FakeVerifier(delegates_to(recorder)), dispatch_facts=facts)

        assert outcome is None
        assert recorder.handed_a_chain and not any(recorder.handed_a_chain)


class _ReasonRecorder:
    """A passing scoped verify that records whether, and which, dispatch reason it was handed."""

    def __init__(self) -> None:
        self.reasons: list[str | None] = []
        self.handed_a_reason: list[bool] = []

    async def __call__(self, *_args: Any, **options: Any) -> VerifyResult:
        self.handed_a_reason.append('dispatch_reason' in options)
        self.reasons.append(options.get('dispatch_reason'))
        return passes().result


@pytest.mark.asyncio
class TestTheTrustAnchorIsRecordedAsACrossCheck:
    """Task 12335: the per-test outcome store tells the land-time trust anchor from a primary run."""

    async def test_the_trust_anchor_hands_run_scoped_the_cross_check_reason(self, scene: _Scene) -> None:
        recorder = _ReasonRecorder()

        outcome = await scene.verify(
            FakeVerifier(delegates_to(recorder)), runner=FakeRemoteRunner('laptop'),
        )

        assert outcome is None
        assert recorder.handed_a_reason == [True]
        assert recorder.reasons == [RunnerReason.CROSS_CHECK]
        assert RunnerReason.CROSS_CHECK == 'cross_check'

    async def test_the_primary_local_gate_hands_run_scoped_no_reason(self, scene: _Scene) -> None:
        recorder = _ReasonRecorder()

        outcome = await scene.verify(FakeVerifier(delegates_to(recorder)))

        assert outcome is None
        assert recorder.handed_a_reason and not any(recorder.handed_a_reason)


_HOMES = {
    'orchestrator.merge_lane.post_merge_verify': (
        'run_post_merge_verify', 'merge_boundary_module_configs',
        'placeholder_local_runner', 'TRIVIAL_PASS_MAIN_RED_REASON_PREFIX',
    ),
    'orchestrator.merge_lane.verify_failure_outcome': (
        'red_verify_outcome', 'RedVerifyContext', 'DryRunInvestigationHandles',
        'spawn_merge_verify_dry_run', 'verify_hit_enospc', 'transient_infra_reason',
        'TRANSIENT_INFRA_REASON_PREFIX', 'MAIN_HEALTH_PROBE_PENDING_NOTE',
    ),
    'orchestrator.merge_lane.verify_cross_check': ('CrossCheck', 'cross_check_remote_green'),
}
_GONE_FROM_WORKER = (
    '_run_post_merge_verify', '_verify_hit_enospc', '_DryRunInvestigationHandles',
    '_spawn_merge_verify_dry_run', '_merge_boundary_module_configs',
    '_placeholder_local_runner', '_local_merge_verify_runner', '_record_flake_observation',
    '_classify_disposition_for_outcome', '_render_skew_surfaces',
    '_alarm_verify_worktree_contention', '_CROSS_CHECK_SENTINEL',
    'MAIN_HEALTH_PROBE_PENDING_NOTE', 'TRIVIAL_PASS_MAIN_RED_REASON_PREFIX',
    'TRANSIENT_INFRA_REASON_PREFIX', '_transient_infra_reason',
)


@pytest.mark.parametrize(
    ('module', 'name'), [(m, n) for m, names in _HOMES.items() for n in names],
)
def test_each_post_merge_verify_name_lives_in_its_concern_module(module: str, name: str) -> None:
    assert hasattr(importlib.import_module(module), name)


@pytest.mark.parametrize('name', _GONE_FROM_WORKER)
def test_the_worker_no_longer_defines_the_moved_name(name: str) -> None:
    assert not hasattr(importlib.import_module('orchestrator.merge_lane.worker'), name)
