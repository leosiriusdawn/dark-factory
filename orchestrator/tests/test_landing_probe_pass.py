"""One landing test probe pass, end to end: landing_probe/probe.py::run_landing_probe_pass.

Each test builds its own ProbeRepo (``_landing_probe_repo``) with only the
landings it needs, records them in the repo's runs.db, runs ONE pass in the test
body (never in a module or class fixture: conftest.py::_no_stale_root_reap_on_leg_exit
neutralises the temp-root reap for function-scoped work only) and reads the store.
A test whose pass spawns a nested pytest is ``large`` and runs off the gate
(``-m 'large or medium'`` locally); the rest stay ``medium``.
"""

from __future__ import annotations

import asyncio
import fcntl
import sys
import tempfile
import textwrap
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _landing_probe_repo import MOD, TEST_MOD, ProbeRepo, record_landings, record_train_landing
from shared.project_layout import landing_test_probe_db, runs_db

from orchestrator.landing_probe.outcomes import ProbeOutcome
from orchestrator.landing_probe.probe import (
    PassSkip,
    ProbePassReport,
    default_scratch_parent,
    probe_lock_path,
    run_landing_probe_pass,
)
from orchestrator.landing_probe.settings import LandingTestProbeConfig
from orchestrator.landing_probe.store import LandingProbeStatus, LandingProbeStore, ProbedLanding

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

_NOW = datetime.now(UTC)


def _settings(**overrides) -> LandingTestProbeConfig:
    values = {
        'enabled': True,
        'pytest_command': [sys.executable, '-m', 'pytest'],
        'provision_command': '',
        'run_timeout_secs': 120.0,
        **overrides,
    }
    return LandingTestProbeConfig(**values)


class _History:
    """A ProbeRepo plus the landings recorded for it, each landed a minute after the previous one."""

    def __init__(self, tmp_path: Path, files: dict[str, str] | None = None) -> None:
        self.repo = ProbeRepo(tmp_path / 'repo', files)
        self.scratch_parent = tmp_path / 'scratch'
        self._count = 0

    @property
    def root(self) -> Path:
        return self.repo.root

    def land(self, task_id: str, writes, renames=None) -> str:
        sha = self.repo.land(task_id, writes, renames)
        self.record(task_id, sha)
        return sha

    def record(self, task_id: str, sha: str, *, age: timedelta | None = None) -> None:
        self._count += 1
        landed_at = _NOW - (age if age is not None else timedelta(hours=2) - timedelta(minutes=self._count))
        record_landings(runs_db(self.root), [(task_id, sha, landed_at.isoformat())])

    async def run_pass(self, **kwargs) -> ProbePassReport:
        settings = kwargs.pop('settings', None) or _settings()
        return await run_landing_probe_pass(
            self.root, settings, main_branch='main', scratch_parent=kwargs.pop('scratch_parent', self.scratch_parent),
            now=kwargs.pop('now', _NOW), **kwargs,
        )

    @property
    def store(self) -> LandingProbeStore:
        return LandingProbeStore(landing_test_probe_db(self.root))

    def landing(self, sha: str) -> ProbedLanding:
        recorded = self.store.landing(sha)
        assert recorded is not None, f'no landing row for {sha}'
        return recorded


def _dedent(text: str) -> str:
    return textwrap.dedent(text)


class TestOldTestsAgainstLandedSource:
    @pytest.mark.large
    async def test_a_renamed_private_helper_makes_the_old_test_uncollectable(self, tmp_path):
        history = _History(
            tmp_path,
            {
                'src/pkg/mod.py': MOD + '\n\ndef _old_name():\n    return 1\n',
                'tests/test_helper.py': 'from pkg.mod import _old_name\n\n\ndef test_helper():\n    assert _old_name() == 1\n',
            },
        )
        sha = history.land(
            '1',
            {
                'src/pkg/mod.py': MOD + '\n\ndef _new_name():\n    return 1\n',
                'tests/test_helper.py': 'from pkg.mod import _new_name\n\n\ndef test_helper():\n    assert _new_name() == 1\n',
            },
        )
        report = await history.run_pass()

        assert report.probed == 1
        (result,) = history.landing(sha).results
        assert result.function_id == 'tests/test_helper.py::test_helper'
        assert result.outcome is ProbeOutcome.COULD_NOT_COLLECT
        assert result.exc_type == 'builtins.ImportError'
        assert result.symbol == '_old_name'

    @pytest.mark.large
    async def test_a_changed_return_value_fails_the_old_test(self, tmp_path):
        history = _History(tmp_path)
        sha = history.land(
            '2',
            {
                'src/pkg/mod.py': MOD.replace('return 1', 'return 2'),
                'tests/test_mod.py': TEST_MOD.replace('assert value() == 1', 'assert value() == 2'),
            },
        )
        await history.run_pass()

        probed = history.landing(sha)
        assert probed.landing.status is LandingProbeStatus.PROBED
        (result,) = probed.results
        assert result.function_id == 'tests/test_mod.py::test_value'
        assert result.outcome is ProbeOutcome.FAILED
        assert result.exc_type == 'builtins.AssertionError'
        assert result.message == 'assert 2 == 1'
        assert probed.landing.task_ids == ('2',)
        assert probed.landing.base_sha == history.repo.git('rev-parse', f'{sha}^1')
        assert probed.landing.wall_secs > 0
        assert probed.landing.modified_functions == 1
        assert list(history.scratch_parent.iterdir()) == []
        worktrees = [
            line for line in history.repo.git('worktree', 'list', '--porcelain').splitlines()
            if line.startswith('worktree ')
        ]
        assert worktrees == [f'worktree {history.root}']

    @pytest.mark.large
    async def test_an_edited_assertion_message_alone_still_passes(self, tmp_path):
        base_test = TEST_MOD.replace("assert name() == 'pkg'", "assert name() == 'pkg', 'the name'")
        history = _History(tmp_path, {'tests/test_mod.py': base_test})
        sha = history.land('3', {'tests/test_mod.py': base_test.replace("'the name'", "'the package name'")})
        await history.run_pass()

        (result,) = history.landing(sha).results
        assert (result.function_id, result.outcome) == ('tests/test_mod.py::test_name', ProbeOutcome.PASSED)

    @pytest.mark.large
    async def test_a_renamed_and_edited_file_is_recorded_under_its_new_path(self, tmp_path):
        history = _History(tmp_path)
        sha = history.land(
            '5',
            {'tests/test_renamed.py': TEST_MOD.replace('assert value() == 1', 'assert value() >= 1')},
            renames={'tests/test_mod.py': 'tests/test_renamed.py'},
        )
        await history.run_pass()

        (result,) = history.landing(sha).results
        assert result.file_path == 'tests/test_renamed.py'
        assert result.old_path == 'tests/test_mod.py'
        assert result.function_id == 'tests/test_renamed.py::test_value'
        assert result.outcome is ProbeOutcome.PASSED

    @pytest.mark.large
    async def test_a_parametrised_test_gives_one_row(self, tmp_path):
        param_test = _dedent(
            """\
            import pytest


            @pytest.mark.parametrize('n', [1, 2])
            def test_param(n):
                assert n > 0
            """
        )
        history = _History(tmp_path, {'tests/test_param.py': param_test})
        sha = history.land('6', {'tests/test_param.py': param_test.replace('[1, 2]', '[1, 3]')})
        await history.run_pass()

        (result,) = history.landing(sha).results
        assert (result.function_id, result.outcome) == ('tests/test_param.py::test_param', ProbeOutcome.PASSED)

    @pytest.mark.large
    async def test_a_test_under_its_own_pytest_root_keeps_a_repo_relative_id(self, tmp_path):
        sub_test = 'from subpkg.m import three\n\n\ndef test_sub():\n    assert three() == 3\n'
        history = _History(
            tmp_path,
            {
                'sub/pyproject.toml': '[tool.pytest.ini_options]\npythonpath = ["src"]\n',
                'sub/src/subpkg/__init__.py': '',
                'sub/src/subpkg/m.py': 'def three():\n    return 3\n',
                'sub/tests/test_sub.py': sub_test,
            },
        )
        sha = history.land(
            '9',
            {
                'sub/src/subpkg/m.py': 'def three():\n    return 4\n',
                'sub/tests/test_sub.py': sub_test.replace('== 3', '== 4'),
            },
        )
        await history.run_pass()

        (result,) = history.landing(sha).results
        assert result.function_id == 'sub/tests/test_sub.py::test_sub'
        assert result.outcome is ProbeOutcome.FAILED


class TestLandingsWithNothingToRun:
    async def test_a_move_and_a_docstring_edit_modify_no_test(self, tmp_path):
        history = _History(tmp_path)
        head, _, tail = TEST_MOD.partition('def test_value():')
        value_fn, _, rest = ('def test_value():' + tail).partition('\n\n\ndef test_name():')
        moved = head + 'def test_name():' + rest + '\n\n' + value_fn.replace('value returns one.', 'one.') + '\n'
        sha = history.land('4', {'tests/test_mod.py': moved})
        report = await history.run_pass()

        assert report.no_modified_tests == 1
        probed = history.landing(sha)
        assert probed.landing.status is LandingProbeStatus.NO_MODIFIED_TESTS
        assert probed.results == ()

    async def test_a_conftest_only_landing_counts_its_support_file(self, tmp_path):
        history = _History(tmp_path)
        sha = history.land('7', {'tests/conftest.py': 'import pytest\n\n\n@pytest.fixture\ndef one():\n    return 2\n'})
        await history.run_pass()

        probed = history.landing(sha)
        assert probed.landing.status is LandingProbeStatus.NO_MODIFIED_TESTS
        assert probed.landing.support_files_changed == 1
        assert probed.results == ()

    async def test_a_landing_without_test_edits_gets_one_row(self, tmp_path):
        history = _History(tmp_path)
        sha = history.land('8', {'src/pkg/mod.py': MOD.replace('return 1', 'return 5')})
        await history.run_pass()

        probed = history.landing(sha)
        assert probed.landing.status is LandingProbeStatus.NO_MODIFIED_TESTS
        assert probed.landing.support_files_changed == 0
        assert probed.landing.base_sha == history.repo.git('rev-parse', f'{sha}^1')
        assert probed.landing.task_ids == ('8',)
        assert probed.results == ()


_TEST_EDIT = {'tests/test_mod.py': TEST_MOD.replace('assert value() == 1', 'assert value() >= 1')}
_SRC_EDIT = {'src/pkg/mod.py': MOD.replace('return 1', 'return 5')}


class TestPassBookkeeping:
    async def test_a_second_pass_over_the_same_history_records_nothing_new(self, tmp_path):
        history = _History(tmp_path)
        history.land('11', _SRC_EDIT)
        first = await history.run_pass()
        second = await history.run_pass()

        assert first.no_modified_tests == 1
        assert second == ProbePassReport()

    async def test_a_landing_older_than_the_lookback_is_never_recorded(self, tmp_path):
        history = _History(tmp_path)
        sha = history.repo.land('12', _SRC_EDIT)
        history.record('12', sha, age=timedelta(days=8))
        report = await history.run_pass(settings=_settings(lookback_days=7))

        assert report == ProbePassReport()
        assert history.store.landing(sha) is None

    async def test_the_limit_takes_the_older_landing_and_defers_the_rest(self, tmp_path):
        history = _History(tmp_path)
        older = history.land('13', _SRC_EDIT)
        newer = history.land('14', {'src/pkg/mod.py': MOD.replace('return 1', 'return 6')})

        first = await history.run_pass(limit=1)
        assert (first.no_modified_tests, first.deferred_over_limit) == (1, 1)
        assert history.store.landing(older) is not None
        assert history.store.landing(newer) is None

        second = await history.run_pass(limit=1)
        assert (second.no_modified_tests, second.deferred_over_limit) == (1, 0)
        assert history.store.landing(newer) is not None

    async def test_a_failed_provision_is_an_error_retried_until_max_attempts(self, tmp_path):
        history = _History(tmp_path)
        sha = history.land('15', _TEST_EDIT)
        settings = _settings(provision_command='exit 3', max_attempts=2)

        first = await history.run_pass(settings=settings)
        recorded = history.landing(sha).landing
        assert first.errors == 1
        assert (recorded.status, recorded.attempts) == (LandingProbeStatus.ERROR, 1)
        assert recorded.detail is not None and 'provision' in recorded.detail

        second = await history.run_pass(settings=settings)
        assert second.errors == 1
        assert history.landing(sha).landing.attempts == 2

        third = await history.run_pass(settings=settings)
        assert third == ProbePassReport()
        assert history.landing(sha).landing.attempts == 2
        assert list(history.scratch_parent.iterdir()) == []

    async def test_a_run_that_leaves_no_outcome_file_is_an_error(self, tmp_path):
        history = _History(tmp_path)
        sha = history.land('16', _TEST_EDIT)
        report = await history.run_pass(settings=_settings(pytest_command=['false']))

        recorded = history.landing(sha)
        assert report.errors == 1
        assert recorded.landing.status is LandingProbeStatus.ERROR
        assert recorded.landing.detail is not None and 'no outcome file' in recorded.landing.detail
        assert recorded.results == ()

    async def test_a_train_is_one_landing_row_naming_every_member(self, tmp_path):
        history = _History(tmp_path)
        sha = history.repo.land('21', _SRC_EDIT)
        landed_at = (_NOW - timedelta(hours=1)).isoformat()
        record_train_landing(runs_db(history.root), '21', ['20', '21'], sha, landed_at)
        report = await history.run_pass()

        assert report.no_modified_tests == 1
        assert history.landing(sha).landing.task_ids == ('20', '21')

    async def test_a_late_claim_is_not_a_landing_of_its_own_and_is_not_named_on_the_row(self, tmp_path):
        history = _History(tmp_path)
        sha = history.land('22', _SRC_EDIT)
        history.record('23', sha)
        report = await history.run_pass()

        assert (report.no_modified_tests, report.unmeasurable) == (1, 0)
        recorded = history.landing(sha).landing
        assert recorded.task_ids == ('22',)
        assert recorded.base_sha == history.repo.git('rev-parse', f'{sha}^1')

    async def test_a_sha_off_mains_first_parent_line_is_unmeasurable(self, tmp_path):
        history = _History(tmp_path)
        off_line = history.repo.git('commit-tree', 'HEAD^{tree}', '-p', 'HEAD', '-m', 'never merged')
        history.record('24', off_line)
        report = await history.run_pass()

        assert report.unmeasurable == 1
        probed = history.landing(off_line)
        assert probed.landing.status is LandingProbeStatus.UNMEASURABLE
        assert probed.landing.base_sha is None
        assert probed.results == ()

    async def test_an_unparsable_test_file_is_named_in_the_detail(self, tmp_path):
        history = _History(tmp_path)
        sha = history.land('25', {'tests/test_mod.py': 'def test_value(:\n'})
        await history.run_pass()

        recorded = history.landing(sha).landing
        assert recorded.status is LandingProbeStatus.NO_MODIFIED_TESTS
        assert recorded.detail == 'unparsable test files: tests/test_mod.py'

    @pytest.mark.timing(reason='a nested run outliving run_timeout_secs is the behaviour under test')
    async def test_a_nested_run_that_times_out_is_an_error(self, tmp_path):
        history = _History(tmp_path)
        sha = history.land('26', _TEST_EDIT)
        settings = _settings(pytest_command=[sys.executable, '-c', 'import time; time.sleep(120)'], run_timeout_secs=10.0)
        report = await history.run_pass(settings=settings)

        recorded = history.landing(sha)
        assert report.errors == 1
        assert recorded.landing.status is LandingProbeStatus.ERROR
        assert recorded.landing.detail is not None
        assert recorded.landing.detail.startswith('ProbeRunFailed: pytest in')
        assert 'timed out' in recorded.landing.detail
        assert recorded.results == ()


class TestAPassThatDoesNotRun:
    async def test_a_held_lock_skips_the_pass(self, tmp_path):
        history = _History(tmp_path)
        sha = history.land('17', _SRC_EDIT)
        lock_path = probe_lock_path(history.root)
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        with lock_path.open('w') as held:
            fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            report = await history.run_pass()

        assert report == ProbePassReport(skipped_reason=PassSkip.IN_FLIGHT)
        assert history.store.landing(sha) is None

    async def test_a_project_without_a_runs_db_is_skipped_without_raising(self, tmp_path):
        history = _History(tmp_path)
        report = await history.run_pass()

        assert report.skipped_reason is PassSkip.LANDINGS_UNREADABLE
        assert report.skipped_detail is not None and 'runs.db' in report.skipped_detail
        assert (report.probed, report.errors) == (0, 0)

    async def test_a_pass_cancelled_while_taking_the_lock_leaves_it_free(self, tmp_path):
        history = _History(tmp_path)
        cancelled = asyncio.create_task(history.run_pass())
        await asyncio.sleep(0)
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled

        report = await history.run_pass()
        assert report.skipped_reason is PassSkip.LANDINGS_UNREADABLE


class TestTheDefaultScratchParent:
    """A pass with no scratch parent clears leftovers in its default one, so no two projects may share it."""

    async def test_two_projects_get_distinct_default_parents(self, tmp_path):
        first = default_scratch_parent(tmp_path / 'one')
        second = default_scratch_parent(tmp_path / 'two')

        assert first != second
        assert first not in second.parents
        assert second not in first.parents

    async def test_one_project_always_gets_the_same_default_parent(self, tmp_path):
        assert default_scratch_parent(tmp_path / 'one') == default_scratch_parent(tmp_path / 'one')

    async def test_a_pass_clears_its_own_default_parent_and_no_other_projects(self, tmp_path, monkeypatch):
        system_tmp = tmp_path / 'system-tmp'
        system_tmp.mkdir()
        monkeypatch.setenv('TMPDIR', str(system_tmp))
        monkeypatch.setattr(tempfile, 'tempdir', None)
        history = _History(tmp_path)
        history.land('27', _TEST_EDIT)
        own_leftover = default_scratch_parent(history.root) / 'landing-probe-killed'
        other_leftover = default_scratch_parent(tmp_path / 'other-project') / 'landing-probe-running'
        for leftover in (own_leftover, other_leftover):
            (leftover / 'repo').mkdir(parents=True)
            (leftover / 'repo' / 'file').write_text('left')

        report = await history.run_pass(settings=_settings(provision_command='exit 3'), scratch_parent=None)

        assert report.errors == 1
        assert own_leftover.parent.is_relative_to(system_tmp)
        assert list(own_leftover.parent.iterdir()) == []
        assert (other_leftover / 'repo' / 'file').read_text() == 'left'
