"""One landing test probe pass, end to end: landing_probe/probe.py::run_landing_probe_pass.

Each test builds its own ProbeRepo (``_landing_probe_repo``) with only the
landings it needs, records them in the repo's runs.db, runs ONE pass in the test
body (never in a module or class fixture: conftest.py::_no_stale_root_reap_on_leg_exit
neutralises the temp-root reap for function-scoped work only) and reads the store.
A test whose pass spawns a nested pytest is ``large`` and runs off the gate
(``-m 'large or medium'`` locally); the rest stay ``medium``.
"""

from __future__ import annotations

import sys
import textwrap
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _landing_probe_repo import MOD, TEST_MOD, ProbeRepo, record_landings
from shared.project_layout import landing_test_probe_db, runs_db

from orchestrator.landing_probe.outcomes import ProbeOutcome
from orchestrator.landing_probe.probe import ProbePassReport, run_landing_probe_pass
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
            self.root, settings, main_branch='main', scratch_parent=self.scratch_parent,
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
