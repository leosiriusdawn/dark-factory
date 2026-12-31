"""The harness-gate would-take row is recorded by the real post-merge verify dispatcher, local and remote."""
from __future__ import annotations

import asyncio
import shlex
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import seed_repo
from _harness_gate_fixtures import (
    RecordingEventStore,
    commit_files,
    write_fake_guard,
    write_manifest,
)
from _merge_lane_fakes import FakeRemoteRunner, FakeVerifier, VerifyScript, lane_scene_config
from shared.branch_names import QueuedBranch

from orchestrator.config import GitConfig, NarrowMergeGateConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.known_red import MainRedRelease
from orchestrator.merge_lane.post_merge_verify import run_post_merge_verify
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.merge_test_schedule.model import Mode
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import VerifyRunner

pytestmark = pytest.mark.medium

TASK_ID = 'hgw-1'
_HARNESS_CHANGE = {'tests/infra/test_new.sh': 'echo new\n', 'scripts/helper.py': 'print(1)\n'}
_NEXTEST_FAIL = '        FAIL [   1.200s] (  3/250) reify-eval::harness_engine some::test'


def _git_config() -> GitConfig:
    return GitConfig(
        main_branch='main', branch_prefix='task/', remote='origin',
        worktree_dir='.worktrees', push_after_advance=False,
    )


def _red(test_output: str, *, run_all_failed_members: list[str] | None = None) -> VerifyResult:
    return VerifyResult(
        passed=False, test_output=test_output, lint_output='', type_output='',
        summary='red', category='test_failure', failing_leg_categories=['test_failure'],
        run_all_failed_members=run_all_failed_members,
    )


_GREEN = VerifyResult(passed=True, test_output='', lint_output='', type_output='', summary='ok')


class _ScriptedRemote(FakeRemoteRunner):
    """A remote verify host that answers *result*."""

    def __init__(self, result: VerifyResult, name: str = 'laptop') -> None:
        super().__init__(name)
        self.result = result

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> VerifyResult:
        self.calls.append(merge_sha)
        return self.result


class _Scene:
    """A real repo whose main carries the fake guard, with one task branch merged into a fresh merge worktree."""

    def __init__(self, git_ops: GitOps, req: MergeRequest, merge_wt: Path, merge_sha: str, base_sha: str) -> None:
        self.git_ops = git_ops
        self.req = req
        self.merge_wt = merge_wt
        self.merge_sha = merge_sha
        self.base_sha = base_sha
        self.events = RecordingEventStore()

    async def verify(
        self,
        verifier: FakeVerifier,
        *,
        with_base: bool = True,
        runner: VerifyRunner | None = None,
        history_leg_command: str | None = None,
    ) -> MergeOutcome | None:
        out = await run_post_merge_verify(
            self.git_ops, self.req, self.merge_wt,
            timeouts={}, enospc_retries={}, max_timeouts=3, max_enospc=1,
            verifier=verifier, event_store=self.events, merge_sha=self.merge_sha, runner=runner,
            history_leg_command=history_leg_command,
            narrow_gate_base=self.base_sha if with_base else None,
        )
        assert not isinstance(out, MainRedRelease), out
        return out


async def _merged_scene(
    root: Path, files: dict[str, str], *, manifest: bool = True, **overrides: Any,
) -> _Scene:
    repo = seed_repo(root / 'repo')
    if manifest:
        write_manifest(repo, ['tests/infra/*', 'scripts/*', 'hooks/*', '!*.rs'])
    write_fake_guard(repo, listed=('scripts/verify.sh',), log_path=root / 'guard-calls.log')
    base_sha = commit_files(repo, {})
    config = lane_scene_config(repo, _git_config(), narrow_merge_gate=NarrowMergeGateConfig(), **overrides)
    git_ops = GitOps(_git_config(), repo)
    worktree = (await git_ops.create_worktree(TASK_ID)).path
    for path, text in files.items():
        (worktree / path).parent.mkdir(parents=True, exist_ok=True)
        (worktree / path).write_text(text)
    await git_ops.commit(worktree, 'Add harness change')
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
    return _Scene(git_ops, req, merged.merge_worktree, merged.merge_commit, base_sha)


@pytest.mark.asyncio
class TestDispatcherRecordsWouldTake:
    async def test_a_local_red_records_one_row(self, tmp_path: Path) -> None:
        scene = await _merged_scene(tmp_path, _HARNESS_CHANGE)
        verifier = FakeVerifier(VerifyScript(result=_red(_NEXTEST_FAIL)))

        outcome = await scene.verify(verifier)

        assert outcome is not None and outcome.status == 'blocked'
        assert verifier.verified == [TASK_ID]
        [row] = scene.events.would_takes()
        assert row['would_take'] == 'harness_gate'
        assert (row['base_sha'], row['merge_sha']) == (scene.base_sha, scene.merge_sha)
        assert row['full_gate']['passed'] is False
        assert row['full_gate']['red_class'] == 'skipped_class'
        assert row['full_gate']['runner'] == 'local'

    async def test_a_remote_red_records_one_row_naming_the_host(self, tmp_path: Path) -> None:
        scene = await _merged_scene(tmp_path, _HARNESS_CHANGE)
        remote = _ScriptedRemote(_red('', run_all_failed_members=['test_new.sh']))

        outcome = await scene.verify(FakeVerifier(), runner=remote)

        assert outcome is not None and outcome.status == 'blocked'
        assert remote.calls == [scene.merge_sha]
        [row] = scene.events.would_takes()
        assert row['full_gate']['runner'] == 'laptop'
        assert row['full_gate']['red_class'] == 'run_class'

    async def test_a_scheduled_remote_red_still_names_the_host(self, tmp_path: Path) -> None:
        scene = await _merged_scene(
            tmp_path, _HARNESS_CHANGE, merge_test_schedule=MergeTestScheduleConfig(mode=Mode.LOG),
        )
        remote = _ScriptedRemote(_red('', run_all_failed_members=['test_new.sh']))

        await scene.verify(FakeVerifier(), runner=remote)

        [row] = scene.events.would_takes()
        assert row['full_gate']['runner'] == 'laptop'

    async def test_log_mode_never_changes_the_outcome(self, tmp_path: Path) -> None:
        observed = await _merged_scene(tmp_path / 'with', _HARNESS_CHANGE)
        unobserved = await _merged_scene(tmp_path / 'without', _HARNESS_CHANGE, manifest=False)

        with_manifest = await observed.verify(FakeVerifier(VerifyScript(result=_red(_NEXTEST_FAIL))))
        without_manifest = await unobserved.verify(FakeVerifier(VerifyScript(result=_red(_NEXTEST_FAIL))))

        assert with_manifest is not None and without_manifest is not None
        assert (with_manifest.status, with_manifest.reason, with_manifest.failure_category) == (
            without_manifest.status, without_manifest.reason, without_manifest.failure_category,
        )
        assert len(observed.events.would_takes()) == 1
        assert unobserved.events.would_takes() == []

    async def test_a_local_pass_lands_and_records_green(self, tmp_path: Path) -> None:
        scene = await _merged_scene(tmp_path, _HARNESS_CHANGE)

        assert await scene.verify(FakeVerifier(VerifyScript(result=_GREEN))) is None

        [row] = scene.events.would_takes()
        assert row['full_gate']['red_class'] == 'green'

    async def test_a_verify_without_a_narrow_gate_base_records_nothing(self, tmp_path: Path) -> None:
        scene = await _merged_scene(tmp_path, _HARNESS_CHANGE)

        await scene.verify(FakeVerifier(VerifyScript(result=_red(_NEXTEST_FAIL))), with_base=False)

        assert scene.events.would_takes() == []

    async def test_a_history_leg_reverify_records_nothing(self, tmp_path: Path) -> None:
        scene = await _merged_scene(tmp_path, _HARNESS_CHANGE)
        marker = tmp_path / 'history-leg-ran'
        leg = f"touch {shlex.quote(str(marker))}; printf '%s\\n' {shlex.quote(_NEXTEST_FAIL)}; exit 1"

        outcome = await scene.verify(FakeVerifier(), history_leg_command=leg)

        assert marker.exists()
        assert outcome is not None and outcome.status == 'blocked'
        assert scene.events.would_takes() == []

    async def test_a_source_change_records_nothing(self, tmp_path: Path) -> None:
        scene = await _merged_scene(tmp_path, {**_HARNESS_CHANGE, 'crates/x/src/lib.rs': 'fn main() {}\n'})

        await scene.verify(FakeVerifier(VerifyScript(result=_red(_NEXTEST_FAIL))))

        assert scene.events.would_takes() == []
