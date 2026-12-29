"""The executing host's half of a task-role verify: the body of `orchestrator verify-task`.

PRD: plans/remote-task-leg-verify-prd.md §4.2, §5.3.
"""

from __future__ import annotations

import dataclasses
import json
import os
import subprocess
import sys
from collections import Counter
from pathlib import Path

import pytest
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT
from _task_verify_fixtures import (
    VERIFY_MODULE,
    VERIFY_TASK_FILE,
    seed_task_branch_repo,
    seed_verify_repo,
    task_verify_spec,
)
from shared.junit_cases import CaseOutcome

from orchestrator.attempt_summary import AttemptSummary
from orchestrator.config import OrchestratorConfig, VerifyCacheConfig
from orchestrator.git_ops import GitOps
from orchestrator.leg_outcomes import LegOutcomes
from orchestrator.leg_timings import LegCaseTimings
from orchestrator.task_selector import TaskSelectorInput
from orchestrator.task_verify_run import (
    prepare_task_verify_worktree,
    run_task_verify_on_worktree,
)
from orchestrator.verify_cache.modes import CacheMode
from orchestrator.verify_cache.registry import registry_db_path
from orchestrator.verify_evidence import UnitOutcome, module_leg_name
from orchestrator.verify_outcome_store import Outcome
from orchestrator.verify_runner import result_from_dict, result_to_dict
from orchestrator.verify_selection import SelectorContext, SelectorMode
from orchestrator.verify_spec_shared import VerifyCommand

pytestmark = pytest.mark.medium


class TestPrepareTaskVerifyWorktree:
    def test_creates_an_empty_task_dir(self, tmp_path: Path) -> None:
        prepare_task_verify_worktree(tmp_path)

        assert (tmp_path / '.task').is_dir()
        assert list((tmp_path / '.task').iterdir()) == []

    def test_refuses_a_pre_existing_task_dir(self, tmp_path: Path) -> None:
        task_dir = tmp_path / '.task'
        task_dir.mkdir()
        (task_dir / 'verify_warmed').write_text('')

        with pytest.raises(RuntimeError, match='cold') as excinfo:
            prepare_task_verify_worktree(tmp_path)

        assert str(task_dir) in str(excinfo.value)
        assert (task_dir / 'verify_warmed').exists()


@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
@pytest.mark.asyncio
async def test_run_task_verify_on_a_fresh_worktree_persists_logs_and_strips_paths(
    tmp_path: Path,
) -> None:
    repo, head_sha = seed_verify_repo(tmp_path)
    config = OrchestratorConfig(project_root=repo, verify_cold_preprovision_command='')
    git_ops = GitOps(config.git, repo)
    spec = task_verify_spec(head_sha, 'true')
    wt = await git_ops.create_ephemeral_verify_worktree(head_sha)
    try:
        result = await run_task_verify_on_worktree(wt, config, spec)

        assert result.passed
        assert result.worktree_log_paths == []
        assert result.archive_log_paths == []
        persisted = sorted(p.name for p in (wt / '.task' / 'verify').iterdir())
        assert persisted, 'the cold .task/ invariant must enable attempt-log persistence'
        assert all(name.startswith('attempt-1.') for name in persisted), persisted
    finally:
        await git_ops.cleanup_merge_worktree(wt)


_SELECTOR_INPUT = TaskSelectorInput(
    mode=SelectorMode.LOG, graph_sha='g' * 40, registry_sha='r' * 64, wf_days=28, new_files=frozenset(),
    hot=frozenset(), fresh_modules=frozenset({VERIFY_MODULE}), reachable=frozenset(), blanket={},
)


@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
@pytest.mark.asyncio
@pytest.mark.parametrize('selector_input', [_SELECTOR_INPUT, None], ids=['given', 'none'])
async def test_a_runners_task_verify_plans_with_the_shipped_selector_input(
    tmp_path: Path, selector_input: TaskSelectorInput | None,
) -> None:
    repo, head_sha = seed_verify_repo(tmp_path)
    config = OrchestratorConfig(project_root=repo, verify_cold_preprovision_command='')
    git_ops = GitOps(config.git, repo)
    spec = dataclasses.replace(task_verify_spec(head_sha, 'true'), task_selector=selector_input)
    wt = await git_ops.create_ephemeral_verify_worktree(head_sha)
    try:
        result = await run_task_verify_on_worktree(wt, config, spec)

        assert result.passed, result.summary
        assert result.plan is not None
        if selector_input is None:
            assert 'selector' not in result.plan
        else:
            recorded = SelectorContext.from_dict(result.plan['selector'])
            assert (recorded.mode, recorded.graph_sha) == (SelectorMode.LOG, selector_input.graph_sha)
    finally:
        await git_ops.cleanup_merge_worktree(wt)


@pytest.mark.defect('review:12335:3c4264628ad3')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
@pytest.mark.asyncio
async def test_a_runners_task_verify_whose_test_command_writes_no_junit_ships_no_legs(
    tmp_path: Path,
) -> None:
    repo, head_sha = seed_verify_repo(tmp_path)
    config = OrchestratorConfig(project_root=repo, verify_cold_preprovision_command='')
    git_ops = GitOps(config.git, repo)
    wt = await git_ops.create_ephemeral_verify_worktree(head_sha)
    try:
        result = await run_task_verify_on_worktree(wt, config, task_verify_spec(head_sha, 'true'))

        assert result.passed, result.summary
        assert result.leg_outcomes == ()
    finally:
        await git_ops.cleanup_merge_worktree(wt)


@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
@pytest.mark.asyncio
async def test_a_runners_task_verify_consults_no_registry(tmp_path: Path) -> None:
    """Task 5653: the runner joins the cache with no registry, so every unit is
    UNAVAILABLE naming why, and no registry file appears on either side.

    The repo ignores ``.task/``, as a real project does, so the cold verify's
    own writes there leave the working copy clean enough to key.
    """
    repo, _base, head_sha = seed_task_branch_repo(tmp_path)
    config = OrchestratorConfig(
        project_root=repo, verify_cold_preprovision_command='',
        verify_cache=VerifyCacheConfig(task_mode=CacheMode.LOG),
    )
    git_ops = GitOps(config.git, repo)
    wt = await git_ops.create_ephemeral_verify_worktree(head_sha)
    try:
        result = await run_task_verify_on_worktree(wt, config, task_verify_spec(head_sha, 'true'))

        assert result.passed, result.summary
        assert result.units
        for unit in result.units:
            assert unit.outcome is UnitOutcome.UNAVAILABLE, unit
            assert 'no_registry_on_runner' in (unit.reason or ''), unit
        assert not registry_db_path(repo).exists()
        assert not registry_db_path(wt).exists()
    finally:
        await git_ops.cleanup_merge_worktree(wt)


_FAST_TEST = 'def test_fast() -> None:\n    pass\n'
# Fails exactly as pytest-timeout fails a test, so junitxml records a timed-out
# row with no wall-clock wait and whatever the child's timeout method.
_TIMED_OUT_TEST = (
    'import pytest\nimport pytest_timeout\n\n\n'
    'def test_timed_out() -> None:\n    pytest.fail(pytest_timeout.PYTEST_FAILURE_MESSAGE % 1.0)\n'
)


def _module_test_file(module: str) -> str:
    """The test file ``seed_task_branch_repo`` seeds in *module*."""
    return f'{module}/test_x.py'


def _commit_task_file(repo: Path, text: str, *, modules: tuple[str, ...] = (VERIFY_MODULE,)) -> str:
    """Commit each of *modules*' test file holding *text* onto the checked-out branch; return the new tip."""
    for module in modules:
        (repo / _module_test_file(module)).write_text(text, encoding='utf-8')
    for args in (('add', '-A'), ('commit', '-q', '-m', 'a pytest module')):
        subprocess.run(['git', '-C', str(repo), *args], check=True, capture_output=True)
    return subprocess.run(
        ['git', '-C', str(repo), 'rev-parse', 'HEAD'], check=True, capture_output=True, text=True,
    ).stdout.strip()


def _real_pytest_spec(head_sha: str, *, modules: tuple[str, ...] = (VERIFY_MODULE,)):
    """The spec running the structured command ``pytest``, on this interpreter's pytest, in each of the seeded *modules*."""
    return dataclasses.replace(
        task_verify_spec(head_sha, 'pytest'),
        verify_commands=tuple(VerifyCommand(module, test_command='pytest') for module in modules),
        task_files=tuple(_module_test_file(module) for module in modules),
        verify_env={'PATH': f'{Path(sys.executable).parent}{os.pathsep}{os.environ["PATH"]}'},
    )


@pytest.mark.large
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
@pytest.mark.asyncio
async def test_a_runners_task_verify_ships_its_test_legs_timings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv('PYTHONPATH', raising=False)
    repo, _base, _tip = seed_task_branch_repo(tmp_path)
    head_sha = _commit_task_file(repo, _FAST_TEST + '\n\n' + _TIMED_OUT_TEST)
    config = OrchestratorConfig(project_root=repo, verify_cold_preprovision_command='')
    git_ops = GitOps(config.git, repo)
    wt = await git_ops.create_ephemeral_verify_worktree(head_sha)
    try:
        result = await run_task_verify_on_worktree(wt, config, _real_pytest_spec(head_sha))

        assert not result.passed, result.summary
        assert result.case_timings is not None, result.test_output
        (leg,) = result.case_timings
        assert isinstance(leg, LegCaseTimings)
        assert (leg.module_prefix, leg.segment_label) == (VERIFY_MODULE, None)
        assert [(case.classname, case.name, case.outcome) for case in leg.table.cases] == [
            (VERIFY_TASK_FILE.removesuffix('.py').replace('/', '.'), 'test_timed_out', CaseOutcome.TIMED_OUT),
        ]
        assert leg.table.rows_below_floor == 1
        assert 'junit_reports' not in result_to_dict(result)
    finally:
        await git_ops.cleanup_merge_worktree(wt)


_OUTCOME_TESTS = (
    'import pytest\n\n\n'
    "@pytest.fixture\ndef broken():\n    raise RuntimeError('setup broke')\n\n\n"
    'def test_passes() -> None:\n    pass\n\n\n'
    "def test_fails() -> None:\n    assert 1 == 2, 'one is not two'\n\n\n"
    'def test_setup_errors(broken) -> None:\n    pass\n'
)


@pytest.mark.large
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
@pytest.mark.asyncio
async def test_a_runners_task_verify_ships_its_test_legs_outcomes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv('PYTHONPATH', raising=False)
    repo, _base, _tip = seed_task_branch_repo(tmp_path)
    head_sha = _commit_task_file(repo, _OUTCOME_TESTS)
    config = OrchestratorConfig(project_root=repo, verify_cold_preprovision_command='')
    git_ops = GitOps(config.git, repo)
    wt = await git_ops.create_ephemeral_verify_worktree(head_sha)
    try:
        result = await run_task_verify_on_worktree(wt, config, _real_pytest_spec(head_sha))

        assert not result.passed, result.summary
        assert result.leg_outcomes is not None, result.test_output
        (leg,) = result.leg_outcomes
        assert isinstance(leg, LegOutcomes)
        assert (leg.leg, leg.segment) == (VERIFY_MODULE, None)
        assert [node_id for node_id, _seconds in leg.passed] == [f'{VERIFY_TASK_FILE}::test_passes']
        assert sorted((e.node_id, e.outcome, e.exc_type, e.message) for e in leg.non_passing) == [
            (f'{VERIFY_TASK_FILE}::test_fails', Outcome.FAIL, 'AssertionError', 'AssertionError: one is not two'),
            (f'{VERIFY_TASK_FILE}::test_setup_errors', Outcome.ERROR, 'RuntimeError', 'RuntimeError: setup broke'),
        ]
        assert 'leg_outcomes' in result_to_dict(result)
    finally:
        await git_ops.cleanup_merge_worktree(wt)


@pytest.mark.large
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
@pytest.mark.asyncio
async def test_a_runners_green_task_verify_reports_its_test_legs_junit_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The runner now writes its test leg's cost report, so the leg's junit count is known
    and its admission is not refused as 'test counts unknown' (task 11656's defect)."""
    monkeypatch.delenv('PYTHONPATH', raising=False)
    repo, _base, _tip = seed_task_branch_repo(tmp_path)
    head_sha = _commit_task_file(repo, _FAST_TEST)
    config = OrchestratorConfig(
        project_root=repo, verify_cold_preprovision_command='',
        verify_cache=VerifyCacheConfig(task_mode=CacheMode.LOG),
    )
    git_ops = GitOps(config.git, repo)
    wt = await git_ops.create_ephemeral_verify_worktree(head_sha)
    try:
        result = await run_task_verify_on_worktree(wt, config, _real_pytest_spec(head_sha))

        assert result.passed, result.test_output
        assert result.cache_report is not None
        (test_unit,) = (
            unit for unit in result.cache_report.units
            if unit.unit.unit == module_leg_name(VERIFY_MODULE, 'test')
        )
        assert test_unit.admission is not None
        assert test_unit.admission.admitted, test_unit.admission.reason
    finally:
        await git_ops.cleanup_merge_worktree(wt)


@pytest.mark.large
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
@pytest.mark.asyncio
async def test_a_runners_task_verify_over_two_modules_ships_each_modules_timings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv('PYTHONPATH', raising=False)
    modules = (VERIFY_MODULE, 'lib')
    repo, _base, _tip = seed_task_branch_repo(tmp_path, modules=modules)
    head_sha = _commit_task_file(repo, _FAST_TEST + '\n\n' + _TIMED_OUT_TEST, modules=modules)
    config = OrchestratorConfig(project_root=repo, verify_cold_preprovision_command='')
    git_ops = GitOps(config.git, repo)
    wt = await git_ops.create_ephemeral_verify_worktree(head_sha)
    try:
        result = await run_task_verify_on_worktree(wt, config, _real_pytest_spec(head_sha, modules=modules))

        assert Counter(report.module_prefix for report in result.junit_reports) == Counter(modules)
        assert result.case_timings is not None, result.test_output
        assert Counter(
            (leg.module_prefix, tuple((case.name, case.outcome) for case in leg.table.cases))
            for leg in result.case_timings
        ) == Counter((module, (('test_timed_out', CaseOutcome.TIMED_OUT),)) for module in modules)
    finally:
        await git_ops.cleanup_merge_worktree(wt)


@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
@pytest.mark.asyncio
async def test_a_runners_task_verify_over_two_modules_ships_each_modules_attempt_summary(
    tmp_path: Path,
) -> None:
    """Task 14087: each module's census-shaped summary record crosses the wire, not only the runner's worktree."""
    modules = (VERIFY_MODULE, 'lib')
    repo, _base, _tip = seed_task_branch_repo(tmp_path, modules=modules)
    head_sha = _commit_task_file(repo, '# a module file\n', modules=modules)
    spec = dataclasses.replace(
        task_verify_spec(head_sha, 'true'),
        verify_commands=tuple(VerifyCommand(module, test_command='true') for module in modules),
        task_files=tuple(_module_test_file(module) for module in modules),
    )
    config = OrchestratorConfig(project_root=repo, verify_cold_preprovision_command='')
    git_ops = GitOps(config.git, repo)
    wt = await git_ops.create_ephemeral_verify_worktree(head_sha)
    try:
        result = await run_task_verify_on_worktree(wt, config, spec)
        persisted = {
            module: json.loads(
                # Both prefixes are already safe infixes (verify.py::_make_infix leaves them as they are).
                (wt / '.task' / 'verify' / f'attempt-1.{module}.summary.json').read_text(),
            )
            for module in modules
        }
    finally:
        await git_ops.cleanup_merge_worktree(wt)

    assert result.passed, result.summary
    assert result.attempt_summaries is not None
    assert all(isinstance(summary, AttemptSummary) for summary in result.attempt_summaries)
    assert Counter(summary.module_prefix for summary in result.attempt_summaries) == Counter(modules)
    for summary in result.attempt_summaries:
        assert summary.module_prefix is not None
        assert summary.record == persisted[summary.module_prefix]
        assert summary.record['role'] == 'task'
        (test_command,) = (c for c in summary.record['commands'] if c['label'] == 'test')
        assert (test_command['rc'], test_command['timed_out']) == (0, False)
        assert isinstance(test_command['duration_secs'], int | float)
        assert test_command['duration_secs'] >= 0
        assert test_command['started_at']
    assert result_from_dict(result_to_dict(result)).attempt_summaries == result.attempt_summaries
