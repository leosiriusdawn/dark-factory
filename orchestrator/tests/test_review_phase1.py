"""A review's Phase 1 verifies one commit in its own throwaway worktree, and its prompt section says so.

Driven over real git repos with real shell commands as the project's checks;
nothing is patched.
"""

from __future__ import annotations

import asyncio
import shlex
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _off_loop_wait import await_off_loop
from _provisioning_marker import PROVISION, PROVISIONED
from _review_merge_repo import commit_on_main, git_out
from _seed_script_stubs import (
    CURRENT_LOCKING_SEED_SCRIPT,
    commit_seed_script,
    make_seed_test_repo,
    warm_pool_git_config,
)
from _worktree_registrations import registered_worktree_paths
from shared.project_layout import verify_logs_dir
from shared.testing_held_loop_clock import held_loop_clock, step_held_loop_clock

from orchestrator.config import OrchestratorConfig, ReviewConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps, WorktreeKind
from orchestrator.review_phase1 import KilledLeg, Phase1Result, render_phase1, run_phase1
from orchestrator.review_pre_test import PreTestCommandResult
from orchestrator.verify import VerifyResult

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.medium]

_BAND = WorktreeKind.REVIEW_PHASE1.value
_SEED = RepoSeed(files=(('app.txt', 'first'),), message='init')


@dataclass(frozen=True)
class Seen:
    """What the project's test command found in the tree it ran in."""

    cwd: Path
    head: str
    role: str
    app: str
    files: frozenset[str]


@dataclass(frozen=True)
class Project:
    repo: Path
    seen_dir: Path

    @property
    def test_command(self) -> str:
        out = shlex.quote(str(self.seen_dir))
        return (
            f'pwd > {out}/cwd; git rev-parse HEAD > {out}/head; '
            f'printf %s "$DF_VERIFY_ROLE" > {out}/role; '
            f'cat app.txt > {out}/app; find . -path ./.git -prune -o -type f -print > {out}/files'
        )

    def config(self, **overrides: Any) -> OrchestratorConfig:
        return OrchestratorConfig(**{
            'project_root': self.repo,
            'test_command': self.test_command,
            'lint_command': 'true',
            'type_check_command': 'true',
            'concurrent_verify': False,
            'verify_use_cgroup_scope': False,
            **overrides,
        })

    def git_ops(self) -> GitOps:
        config = self.config()
        return GitOps(config.git, self.repo)

    async def run(
        self, commit: str | None = None, *, event_store: EventStore | None = None, **overrides: Any,
    ) -> Phase1Result:
        return await run_phase1(self.config(**overrides), self.git_ops(), commit, event_store)

    @property
    def ran(self) -> bool:
        return (self.seen_dir / 'files').exists()

    def seen(self) -> Seen:
        def read(name: str) -> str:
            return (self.seen_dir / name).read_text().strip()

        return Seen(
            cwd=Path(read('cwd')), head=read('head'), role=read('role'), app=read('app'),
            files=frozenset(line.removeprefix('./') for line in read('files').splitlines()),
        )


def _project(tmp_path: Path, repo: Path) -> Project:
    seen_dir = tmp_path / 'seen'
    seen_dir.mkdir()
    return Project(repo, seen_dir)


@pytest.fixture
def project(tmp_path: Path) -> Project:
    return _project(tmp_path, seed_repo(tmp_path / 'repo', _SEED))


@pytest.mark.asyncio
class TestTheMeasuredTree:
    async def test_the_given_commit_is_measured_not_mains_tip(self, project: Project) -> None:
        given = git_out(project.repo, 'rev-parse', 'main')
        commit_on_main(project.repo, {'app.txt': 'second'}, 'second')

        result = await project.run(given)

        assert result.verify.passed
        assert result.commit == given
        assert (project.seen().head, project.seen().app) == (given, 'first')

    async def test_no_commit_means_mains_tip(self, project: Project) -> None:
        tip = commit_on_main(project.repo, {'app.txt': 'second'}, 'second')

        result = await project.run(None)

        assert result.commit == tip
        assert (project.seen().head, project.seen().app) == (tip, 'second')

    async def test_the_tree_is_a_throwaway_apart_from_the_main_checkout(self, project: Project) -> None:
        (project.repo / 'stray.txt').write_text('untracked')

        await project.run()

        seen = project.seen()
        assert seen.cwd.parent == project.git_ops().worktree_base
        assert seen.cwd.name.startswith(_BAND)
        assert 'app.txt' in seen.files
        assert 'stray.txt' not in seen.files
        assert not seen.cwd.exists()
        assert registered_worktree_paths(project.repo) == {str(project.repo.resolve())}

    async def test_the_tree_is_seeded_from_the_warm_base(self, tmp_path: Path) -> None:
        repo = make_seed_test_repo(tmp_path)
        await commit_seed_script(repo, CURRENT_LOCKING_SEED_SCRIPT)
        warm = _project(tmp_path, repo)

        await run_phase1(warm.config(), GitOps(warm_pool_git_config(), repo), None, None)

        assert 'target/seeded.bin' in warm.seen().files

    async def test_a_tree_leaked_by_a_dead_orchestrator_is_removed(self, project: Project) -> None:
        leaked = project.git_ops().worktree_base / f'{_BAND}dead'
        leaked.parent.mkdir(parents=True, exist_ok=True)
        git_out(project.repo, 'worktree', 'add', '--detach', str(leaked), 'HEAD')

        await project.run()

        assert not leaked.exists()
        assert registered_worktree_paths(project.repo) == {str(project.repo.resolve())}

    async def test_an_unresolvable_main_branch_raises_and_mints_nothing(self, project: Project) -> None:
        git_out(project.repo, 'branch', '-m', 'main', 'trunk')

        with pytest.raises(RuntimeError) as raised:
            await project.run()

        assert 'main' in str(raised.value)
        assert str(project.repo) in str(raised.value)
        assert not project.ran
        assert list(project.git_ops().worktree_base.glob(f'{_BAND}*')) == []

    async def test_a_worktree_that_cannot_be_made_raises_and_measures_nothing(self, project: Project) -> None:
        project.git_ops().worktree_base.write_text('a file where the worktrees go')

        with pytest.raises(FileExistsError):
            await project.run()

        assert not project.ran


@pytest.mark.asyncio
class TestWhatRunsInTheTree:
    async def test_the_verify_runs_as_background(self, project: Project) -> None:
        await project.run()

        assert project.seen().role == 'background'

    async def test_pre_test_commands_run_there_between_provisioning_and_the_checks(
        self, project: Project,
    ) -> None:
        commands = [f'cp {PROVISIONED} built.txt', 'pwd > where.txt']

        result = await project.run(
            verify_cold_preprovision_command=PROVISION,
            review=ReviewConfig(pre_test_commands=commands),
            test_command=(
                f'{project.test_command}; '
                'test "$(cat built.txt)" = background && test "$(cat where.txt)" = "$PWD"'
            ),
        )

        assert result.verify.passed, result.verify.test_output
        assert [ran.command for ran in result.pre_test] == commands
        assert not any(ran.failed for ran in result.pre_test)

    async def test_a_failing_pre_test_command_is_recorded_and_the_checks_still_run(
        self, project: Project,
    ) -> None:
        result = await project.run(
            review=ReviewConfig(pre_test_commands=['echo setup-broke; exit 7']),
        )

        [failed] = result.pre_test
        assert (failed.returncode, failed.failed) == (7, True)
        assert 'setup-broke' in failed.output_tail
        assert project.ran
        assert result.verify.passed

    @pytest.mark.parametrize(('command', 'provisioned'), [('exit 3', False), ('true', True)])
    async def test_the_result_says_whether_provisioning_worked_and_the_checks_run_either_way(
        self, project: Project, command: str, provisioned: bool,
    ) -> None:
        result = await project.run(verify_cold_preprovision_command=command)

        assert result.provisioned is provisioned
        assert project.ran

    @pytest.mark.real_verify_admission
    async def test_one_background_admission_plan_is_recorded_on_the_event_store(
        self, project: Project, tmp_path: Path,
    ) -> None:
        store = EventStore(tmp_path / 'runs.db', run_id='t')

        await project.run(
            event_store=store,
            verify_admission_slots_dir=str(tmp_path / 'slots'),
            verify_admission_nice_background='nice -n 10',
            verify_clock_stop_enabled=False,
        )

        [row] = store.fetch_events_by_type(EventType.verify_admission_plan)
        assert row['data']['role'] == 'background'


_BUDGET = 60.0
_reaches_its_timeout = pytest.mark.timing(
    reason='a leg reaching, or being spared, its command timeout is the behaviour under test',
)


def _leg_logs(repo: Path) -> list[Path]:
    return sorted(verify_logs_dir(repo).rglob('*.log'))


def _logged(repo: Path, text: str) -> Callable[[], Path | None]:
    """The leg log holding *text*, once there is one."""
    def look() -> Path | None:
        return next((log for log in _leg_logs(repo) if text in log.read_text(errors='replace')), None)
    return look


async def _run_stepping_the_clock(
    project: Project, secs: float, *, once_logged: Sequence[str],
    then: Callable[[], None] = lambda: None, **overrides: Any,
) -> Phase1Result:
    """Run Phase 1 on a held clock, stepped by *secs* once every one of *once_logged* is in a leg's log, then call *then*."""
    with held_loop_clock() as release:
        run = asyncio.ensure_future(project.run(**{
            'verify_clock_stop_enabled': True, 'verify_command_timeout_secs': _BUDGET, **overrides,
        }))
        try:
            for text in once_logged:
                await await_off_loop(_logged(project.repo, text), run, what=f'{text!r} is in a leg log')
            await step_held_loop_clock(secs)
        finally:
            then()
            release()
            await asyncio.wait({run})
    return run.result()


@pytest.mark.asyncio
class TestALegsCommandTimeout:
    @_reaches_its_timeout
    async def test_a_marked_wait_does_not_count_against_it(self, project: Project, tmp_path: Path) -> None:
        go = tmp_path / 'go'

        result = await _run_stepping_the_clock(
            project, _BUDGET + 30, once_logged=['@@REIFY_CLOCK_STOP@@'], then=go.touch,
            test_command=(
                'echo "@@REIFY_CLOCK_STOP@@ reason=slot"; '
                f'until [ -e {shlex.quote(str(go))} ]; do sleep 0.02; done; '
                'echo "@@REIFY_CLOCK_START@@ waited=90"; echo suite-ran'
            ),
        )

        assert result.verify.passed, (result.verify.summary, result.verify.test_output)

    async def test_a_legs_log_outlives_the_worktree(self, project: Project) -> None:
        await project.run(test_command='echo suite-ran')

        assert _logged(project.repo, 'suite-ran')() is not None
        assert list(project.git_ops().worktree_base.glob(f'{_BAND}*')) == []

    @pytest.mark.parametrize(('test_command', 'passes'), [('echo suite-ran', True), ('echo suite-ran; exit 1', False)])
    async def test_the_result_names_the_directory_its_legs_logged_to(
        self, project: Project, test_command: str, passes: bool,
    ) -> None:
        result = await project.run(test_command=test_command)

        assert result.verify.passed is passes
        assert result.log_dir is not None
        assert result.log_dir.is_dir()
        assert result.log_dir.parent == verify_logs_dir(project.repo) / 'review-phase1'
        logged = _logged(project.repo, 'suite-ran')()
        assert logged is not None
        assert logged.is_relative_to(result.log_dir)

    @_reaches_its_timeout
    @pytest.mark.parametrize(('configured_retries', 'runs'), [(2, 2), (1, 2), (0, 1)])
    async def test_a_timed_out_run_is_retried_at_most_once(
        self, project: Project, configured_retries: int, runs: int,
    ) -> None:
        await project.run(
            test_command='exec sleep infinity', verify_command_timeout_secs=0.0,
            verify_timeout_retries=configured_retries,
        )

        assert len([log for log in _leg_logs(project.repo) if log.name.startswith('test.')]) == runs


def _module(test_command: str, *, budget: float) -> str:
    return f'test_command: "{test_command}"\nverify_command_timeout_secs: {budget}\n'


@pytest.mark.asyncio
class TestKilledLegs:
    _HANGS = 'echo build-phase; echo smoke-phase; exec sleep infinity'

    async def _run_past_the_budget(
        self, project: Project, *once_logged: str, **overrides: Any,
    ) -> Phase1Result:
        return await _run_stepping_the_clock(
            project, _BUDGET + 1, once_logged=once_logged, **{'verify_timeout_retries': 0, **overrides},
        )

    @_reaches_its_timeout
    async def test_a_leg_killed_at_its_timeout_is_kept_with_its_last_output(self, project: Project) -> None:
        result = await self._run_past_the_budget(project, 'smoke-phase', test_command=self._HANGS)

        [killed] = result.killed_legs
        assert killed.unit == 'module:__global__:test'
        assert 'timed out' in killed.reason
        assert 'smoke-phase' in killed.output_tail
        assert killed.log is not None
        assert killed.log.exists()
        assert not killed.run_again

    @_reaches_its_timeout
    async def test_a_kill_beside_a_red_leg_is_still_kept(self, project: Project) -> None:
        result = await self._run_past_the_budget(
            project, 'smoke-phase', test_command=self._HANGS, lint_command='exit 1',
        )

        assert not result.verify.timed_out
        assert [killed.unit for killed in result.killed_legs] == ['module:__global__:test']

    @_reaches_its_timeout
    async def test_a_killed_module_is_told_apart_from_the_ones_that_finished(self, project: Project) -> None:
        commit_on_main(project.repo, {
            'alpha/orchestrator.yaml': _module('echo alpha-phase; exec sleep infinity', budget=_BUDGET),
            'beta/orchestrator.yaml': _module('echo beta-ran', budget=_BUDGET * 100),
        }, 'modules')

        result = await self._run_past_the_budget(project, 'alpha-phase', 'beta-ran')

        [killed] = result.killed_legs
        assert killed.unit == 'module:alpha:test'
        assert 'alpha-phase' in killed.output_tail
        assert 'beta-ran' not in killed.output_tail

    @_reaches_its_timeout
    @pytest.mark.parametrize('second_run_exit', [0, 1])
    async def test_a_kill_whose_retry_reached_a_verdict_is_still_kept(
        self, project: Project, tmp_path: Path, second_run_exit: int,
    ) -> None:
        ran_before = shlex.quote(str(tmp_path / 'ran-before'))

        result = await self._run_past_the_budget(
            project, 'smoke-phase', verify_timeout_retries=1,
            test_command=(
                f'if [ -e {ran_before} ]; then echo second-run; exit {second_run_exit}; fi; '
                f'touch {ran_before}; {self._HANGS}'
            ),
        )

        assert result.verify.passed is (second_run_exit == 0)
        [killed] = result.killed_legs
        assert killed.unit == 'module:__global__:test'
        assert 'timed out' in killed.reason
        assert 'smoke-phase' in killed.output_tail
        assert 'second-run' not in killed.output_tail
        assert killed.run_again

    @_reaches_its_timeout
    async def test_each_killed_run_of_one_leg_is_kept_with_its_own_log(self, project: Project) -> None:
        result = await project.run(
            test_command='exec sleep infinity', verify_command_timeout_secs=0.0, verify_timeout_retries=1,
        )

        first, second = [killed for killed in result.killed_legs if killed.unit == 'module:__global__:test']
        assert (first.run_again, second.run_again) == (True, False)
        assert first.log is not None
        assert second.log is not None
        assert first.log != second.log

    @pytest.mark.parametrize('command', ['true', 'exit 1'])
    async def test_a_leg_that_reported_its_own_result_is_not_a_killed_one(
        self, project: Project, command: str,
    ) -> None:
        assert (await project.run(test_command=command)).killed_legs == ()


_COMMIT = 'd' * 40
_CHECKOUT = Path('/srv/live-checkout')
_PASSED = Phase1Result(
    commit=_COMMIT,
    verify=VerifyResult(
        passed=True, summary='all-green-summary', test_output='test-tail',
        lint_output='lint-tail', type_output='type-tail',
    ),
    provisioned=True,
)
_FAILED = replace(_PASSED, verify=replace(
    _PASSED.verify, passed=False, summary='two-red-summary', test_leg_failed=True,
))


def _render(result: Phase1Result) -> str:
    return render_phase1(result, checkout=_CHECKOUT)


def _missing(text: str, needles: Sequence[str]) -> list[str]:
    return [needle for needle in needles if needle not in text]


class TestRendering:
    def test_a_pass_names_its_commit_and_checkout_and_omits_the_output(self) -> None:
        text = _render(_PASSED)

        assert _missing(text, [_COMMIT, str(_CHECKOUT), 'PASSED', 'all-green-summary']) == []
        assert 'FAILED' not in text
        assert _missing(text, ['test-tail', 'lint-tail', 'type-tail']) == [
            'test-tail', 'lint-tail', 'type-tail',
        ]

    def test_a_failure_carries_the_tail_of_each_output(self) -> None:
        long = replace(_FAILED, verify=replace(
            _FAILED.verify, test_output='HEAD-OF-TESTS' + 'x' * 5000 + 'test-tail',
        ))

        text = _render(long)

        assert _missing(text, [
            _COMMIT, str(_CHECKOUT), 'FAILED', 'two-red-summary', 'test-tail', 'lint-tail', 'type-tail',
        ]) == []
        assert 'HEAD-OF-TESTS' not in text

    def test_a_failure_is_shown_even_when_a_long_passing_module_reported_after_it(self) -> None:
        passing_module = 'tests/b.py::test_c PASSED\n' * 400
        red = replace(_FAILED, verify=replace(
            _FAILED.verify, test_output=f'FAILED tests/a.py::test_b - boom\n{passing_module}',
        ))

        assert 'tests/a.py::test_b' in _render(red)

    def test_a_result_with_leg_logs_says_where_they_are(self) -> None:
        log_dir = Path('/srv/logs/review-phase1/stamp-dddddddddddd')

        assert str(log_dir) in _render(replace(_FAILED, log_dir=log_dir))
        assert 'whole output' not in _render(_FAILED)

    def test_a_failed_pre_test_commands_output_appears(self) -> None:
        setup = PreTestCommandResult(
            command='npm run build', returncode=7, timed_out=False, duration_secs=1.0,
            output_tail='setup-broke',
        )

        assert _missing(_render(replace(_FAILED, pre_test=(setup,))), ['npm run build', 'setup-broke']) == []

    def test_a_killed_leg_appears_with_its_reason_last_output_and_log(self) -> None:
        killed = KilledLeg(
            unit='module:alpha:test', reason='ran out of its budget', output_tail='smoke-phase',
            log=Path('/srv/logs/alpha/test.run-1.log'), run_again=False,
        )

        text = _render(replace(_FAILED, killed_legs=(killed,)))

        assert _missing(text, [killed.unit, killed.reason, killed.output_tail, str(killed.log)]) == []

    @pytest.mark.parametrize(('run_again', 'said'), [(True, 'It was run again'), (False, 'It was not run again')])
    def test_a_killed_leg_says_whether_a_later_run_replaced_it(self, run_again: bool, said: str) -> None:
        killed = KilledLeg(
            unit='module:alpha:test', reason='ran out of its budget', output_tail='smoke-phase',
            log=None, run_again=run_again,
        )

        assert said in _render(replace(_PASSED, killed_legs=(killed,)))

    def test_a_killed_leg_that_left_no_output_is_still_named(self) -> None:
        killed = KilledLeg(
            unit='module:alpha:test', reason='ran out of its budget', output_tail='', log=None, run_again=False,
        )

        text = _render(replace(_FAILED, killed_legs=(killed,)))

        assert _missing(text, [killed.unit, killed.reason, 'killed']) == []
        assert 'None' not in text

    def test_a_result_without_a_killed_leg_mentions_none(self) -> None:
        assert 'killed' not in _render(_FAILED).lower()

    def test_only_an_unprovisioned_result_mentions_provisioning(self) -> None:
        assert 'provision' in _render(replace(_FAILED, provisioned=False)).lower()
        assert 'provision' not in _render(_FAILED).lower()
