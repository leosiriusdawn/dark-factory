"""Tests for orchestrator.verify_exclusion: which left-out test files a module's
own pytest command leaves out, and how they fit one argument (task 12428).
"""

from __future__ import annotations

import json
from pathlib import Path

import _pytest_ignore_fixtures as fixtures
import pytest

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.verify_cmd import parse_config_command, render, with_ignored
from orchestrator.verify_evidence import Leg
from orchestrator.verify_plan import PlannedRun, VerifyPlan, derive_verify_plan, planned_run_leg

pytestmark = pytest.mark.medium

_MODULE = 'uv run --directory orchestrator pytest tests/ --tb=short -q --timeout=300'
_SCRIPTS = (
    'uv run --project shared pytest tests/scripts/ scripts/tests/ --tb=short -q '
    '--timeout=300 --import-mode=importlib -n auto --dist loadgroup'
)


class TestExcludeMembership:
    def test_only_files_under_a_root_are_excluded(self):
        from orchestrator.verify_exclusion import LeftOutFiles, exclude

        cmd = parse_config_command(_MODULE)
        left_out = LeftOutFiles(left_out_seconds={
            'orchestrator/tests/test_b.py': 3.0,
            'escalation/tests/test_e.py': 2.0,
            'orchestrator/tests_old/test_z.py': 1.0,
        })

        result = exclude(cmd, ('orchestrator/tests',), left_out)

        assert result.excluded == ('orchestrator/tests/test_b.py',)
        assert result.trimmed == 0
        assert result.cmd == with_ignored(cmd, result.excluded)

    def test_excluded_is_sorted_and_repo_relative(self):
        from orchestrator.verify_exclusion import LeftOutFiles, exclude

        cmd = parse_config_command(_MODULE)
        left_out = LeftOutFiles(left_out_seconds={
            'orchestrator/tests/test_z.py': 1.0,
            'orchestrator/tests/sub/test_a.py': 5.0,
            'orchestrator/tests/test_m.py': 2.0,
        })

        result = exclude(cmd, ('orchestrator/tests',), left_out)

        assert result.excluded == (
            'orchestrator/tests/sub/test_a.py',
            'orchestrator/tests/test_m.py',
            'orchestrator/tests/test_z.py',
        )
        assert result.cmd == with_ignored(cmd, result.excluded)

    def test_files_under_either_root_are_excluded(self):
        from orchestrator.verify_exclusion import LeftOutFiles, exclude

        cmd = parse_config_command(_SCRIPTS)
        left_out = LeftOutFiles(left_out_seconds={
            'tests/scripts/test_x.py': 1.0,
            'scripts/tests/test_y.py': 1.0,
            'tests/repo_guards/test_g.py': 1.0,
        })

        result = exclude(cmd, ('tests/scripts', 'scripts/tests'), left_out)

        assert result.excluded == ('scripts/tests/test_y.py', 'tests/scripts/test_x.py')
        assert result.cmd == with_ignored(cmd, result.excluded)

    def test_nothing_belonging_returns_cmd_unchanged(self):
        from orchestrator.verify_exclusion import LeftOutFiles, exclude

        cmd = parse_config_command(_MODULE)
        left_out = LeftOutFiles(left_out_seconds={'escalation/tests/test_e.py': 2.0})

        result = exclude(cmd, ('orchestrator/tests',), left_out)

        assert result.cmd == cmd
        assert result.excluded == ()
        assert result.trimmed == 0

    @pytest.mark.parametrize('raw', [
        'cd shared && uv run pytest tests/ --tb=short -q && '
        'cd ../escalation && uv run pytest tests/ -q',
        'mypy src/',
    ])
    def test_unstructured_command_excludes_nothing(self, raw):
        from orchestrator.verify_exclusion import LeftOutFiles, exclude

        cmd = parse_config_command(raw)
        left_out = LeftOutFiles(left_out_seconds={'shared/tests/test_s.py': 2.0})

        result = exclude(cmd, ('shared/tests',), left_out)

        assert result.cmd == cmd
        assert result.excluded == ()


class TestExcludeTrimming:
    """A list that would not fit one argument drops its cheapest files first."""

    @staticmethod
    def _overflowing() -> dict[str, float]:
        stem = 'test_' + 'a_very_long_scheduled_test_file_name_' * 2
        return {
            f'orchestrator/tests/area_{i % 40:02d}/{stem}{i:05d}.py': float((i * 7919) % 4000)
            for i in range(4000)
        }

    def test_overflowing_list_is_trimmed_to_fit(self):
        from orchestrator.verify_exclusion import (
            COMMAND_HEADROOM_BYTES,
            MAX_COMMAND_BYTES,
            LeftOutFiles,
            exclude,
        )

        seconds = self._overflowing()
        cmd = parse_config_command(_MODULE)

        result = exclude(cmd, ('orchestrator/tests',), LeftOutFiles(left_out_seconds=seconds))

        assert MAX_COMMAND_BYTES == 131_071
        assert len(render(result.cmd).encode()) <= MAX_COMMAND_BYTES - COMMAND_HEADROOM_BYTES
        assert result.trimmed > 0
        kept = set(result.excluded)
        dropped = set(seconds) - kept
        assert len(dropped) == result.trimmed
        assert max(seconds[p] for p in dropped) <= min(seconds[p] for p in kept)
        assert kept | dropped == set(seconds)
        assert list(result.excluded) == sorted(result.excluded)
        assert result.cmd == with_ignored(cmd, result.excluded)

    def test_ties_drop_by_path(self):
        from orchestrator.verify_exclusion import LeftOutFiles, exclude

        seconds = dict.fromkeys(self._overflowing(), 1.0)
        cmd = parse_config_command(_MODULE)

        result = exclude(cmd, ('orchestrator/tests',), LeftOutFiles(left_out_seconds=seconds))

        dropped = sorted(set(seconds) - set(result.excluded))
        assert result.trimmed > 0
        assert max(dropped) < min(result.excluded)

    def test_same_input_gives_same_result(self):
        from orchestrator.verify_exclusion import LeftOutFiles, exclude

        seconds = self._overflowing()
        cmd = parse_config_command(_MODULE)

        first = exclude(cmd, ('orchestrator/tests',), LeftOutFiles(left_out_seconds=seconds))
        second = exclude(cmd, ('orchestrator/tests',), LeftOutFiles(left_out_seconds=dict(seconds)))

        assert first == second

    def test_fitting_list_trims_nothing(self):
        from orchestrator.verify_exclusion import LeftOutFiles, exclude

        seconds = dict(list(self._overflowing().items())[:50])
        cmd = parse_config_command(_MODULE)

        result = exclude(cmd, ('orchestrator/tests',), LeftOutFiles(left_out_seconds=seconds))

        assert result.trimmed == 0
        assert set(result.excluded) == set(seconds)


# ---------------------------------------------------------------------------
# The SCHEDULED plan kind, seen through derive_verify_plan(selection=)
# ---------------------------------------------------------------------------

_TESTS_SCRIPTS = 'uv run --project shared pytest tests/scripts/ --tb=short -q --timeout=300 -n auto --dist loadgroup'
_REPO_GUARDS = 'uv run --project shared pytest tests/repo_guards/ --tb=short -q --timeout=300'

_MODULES = (
    ModuleConfig(
        prefix='orchestrator', test_command=_MODULE,
        lint_command='uv run --directory orchestrator ruff check src/ tests/',
        type_check_command='uv run --directory orchestrator pyright src/ tests/ scripts/',
    ),
    ModuleConfig(
        prefix='scripts', test_command=_SCRIPTS,
        lint_command='uv run --project shared ruff check scripts/',
        type_check_command='uv run --project shared pyright scripts/',
    ),
    ModuleConfig(
        prefix='tests/scripts', test_command=_TESTS_SCRIPTS,
        lint_command='uv run --project shared ruff check tests/scripts/',
        type_check_command='uv run --project shared pyright tests/scripts/',
    ),
    ModuleConfig(
        prefix='tests/repo_guards', test_command=_REPO_GUARDS,
        lint_command='uv run --project shared ruff check tests/repo_guards/',
        type_check_command='uv run --project shared pyright tests/repo_guards/',
    ),
)

_EXISTING = [
    'orchestrator/src/orchestrator/verify_plan.py',
    'orchestrator/tests/test_a.py',
    'orchestrator/tests/test_b.py',
    'orchestrator/tests/test_new.py',
    'tests/scripts/test_shared.py',
    'scripts/tests/test_y.py',
    'tests/repo_guards/test_g.py',
]

_LEFT_OUT = {
    'orchestrator/tests/test_b.py': 4.0,
    'orchestrator/tests/sub/test_c.py': 2.0,
    'tests/scripts/test_shared.py': 3.0,
    'scripts/tests/test_y.py': 1.0,
}

_EXPECTED_EXCLUDED = {
    'orchestrator': ('orchestrator/tests/sub/test_c.py', 'orchestrator/tests/test_b.py'),
    'scripts': ('scripts/tests/test_y.py', 'tests/scripts/test_shared.py'),
    'tests/scripts': ('tests/scripts/test_shared.py',),
    'tests/repo_guards': (),
}


def _merge_full_config() -> OrchestratorConfig:
    return OrchestratorConfig(project_root=Path('/fake'), merge_verify_breadth='full')


def _no_files(_path: str) -> str | None:
    return None


def _plan(modules=_MODULES, existing=_EXISTING, **kwargs) -> VerifyPlan:
    return derive_verify_plan(list(existing), list(modules), _merge_full_config(), _no_files, role='merge', **kwargs)


def _runs_of(plan: VerifyPlan, leg: Leg) -> dict[str, PlannedRun]:
    return {run.module_prefix: run for run in plan.runs if planned_run_leg(run) is leg}


def _scheduled_kind():
    from orchestrator.verify_plan import ScopeKind

    return ScopeKind.SCHEDULED


class TestScheduledPlanKind:
    def test_no_selection_changes_nothing(self):
        without = _plan()
        with_none = _plan(selection=None)

        assert with_none == without
        assert json.dumps(with_none.to_dict(), sort_keys=True) == json.dumps(without.to_dict(), sort_keys=True)

    def test_every_pytest_run_is_scheduled_with_its_left_out_files_ignored(self):
        from orchestrator.verify_exclusion import LeftOutFiles

        plan = _plan(selection=LeftOutFiles(left_out_seconds=_LEFT_OUT))

        tests = _runs_of(plan, Leg.TEST)
        assert set(tests) == {mc.prefix for mc in _MODULES}
        for mc in _MODULES:
            run = tests[mc.prefix]
            assert mc.test_command is not None
            expected = _EXPECTED_EXCLUDED[mc.prefix]
            assert run.scope_kind is _scheduled_kind()
            assert run.cmd == with_ignored(parse_config_command(mc.test_command), expected)
            assert run.excluded_targets == expected
            assert run.trimmed_exclusions == 0
            assert run.scoped_targets == ()

    def test_lint_and_type_runs_equal_the_unscheduled_plan(self):
        from orchestrator.verify_exclusion import LeftOutFiles

        plain = _plan()
        scheduled = _plan(selection=LeftOutFiles(left_out_seconds=_LEFT_OUT))

        for leg in (Leg.LINT, Leg.TYPE):
            assert _runs_of(scheduled, leg) == _runs_of(plain, leg)

    def test_a_shared_tests_scripts_file_is_left_out_of_both_modules(self):
        from orchestrator.verify_exclusion import LeftOutFiles

        plan = _plan(selection=LeftOutFiles(left_out_seconds={'tests/scripts/test_shared.py': 1.0}))

        tests = _runs_of(plan, Leg.TEST)
        for prefix in ('scripts', 'tests/scripts'):
            run = tests[prefix]
            assert run.cmd is not None
            assert run.excluded_targets == ('tests/scripts/test_shared.py',)
            assert '--ignore tests/scripts/test_shared.py' in render(run.cmd)

    def test_a_file_the_schedule_never_heard_of_is_left_out_of_nothing(self):
        from orchestrator.verify_exclusion import LeftOutFiles

        plan = _plan(selection=LeftOutFiles(left_out_seconds=_LEFT_OUT))

        assert 'orchestrator/tests/test_new.py' in _EXISTING
        assert all('orchestrator/tests/test_new.py' not in run.excluded_targets for run in plan.runs)

    def test_only_scheduled_runs_carry_the_exclusion_keys(self):
        from orchestrator.verify_exclusion import LeftOutFiles

        plan = _plan(selection=LeftOutFiles(left_out_seconds=_LEFT_OUT))

        for run in plan.runs:
            record = run.to_dict()
            if run.scope_kind is _scheduled_kind():
                assert record['excluded_targets'] == list(run.excluded_targets)
                assert record['trimmed_exclusions'] == run.trimmed_exclusions
            else:
                assert 'excluded_targets' not in record
                assert 'trimmed_exclusions' not in record
        for run in _plan().runs:
            assert 'excluded_targets' not in run.to_dict()
            assert 'trimmed_exclusions' not in run.to_dict()

    def test_an_overflowing_selection_is_trimmed_to_fit(self):
        from orchestrator.verify_exclusion import (
            COMMAND_HEADROOM_BYTES,
            MAX_COMMAND_BYTES,
            LeftOutFiles,
        )

        stem = 'test_' + 'a_very_long_scheduled_test_file_name_' * 2
        seconds = {f'orchestrator/tests/area_{i % 40:02d}/{stem}{i:05d}.py': float(i) for i in range(4000)}

        plan = _plan(selection=LeftOutFiles(left_out_seconds=seconds))

        run = _runs_of(plan, Leg.TEST)['orchestrator']
        assert run.cmd is not None
        assert run.trimmed_exclusions > 0
        assert len(run.excluded_targets) + run.trimmed_exclusions == len(seconds)
        assert len(render(run.cmd).encode()) <= MAX_COMMAND_BYTES - COMMAND_HEADROOM_BYTES


# ---------------------------------------------------------------------------
# Executed: the rendered commands really leave the files out (INV-10)
# ---------------------------------------------------------------------------

_FIXTURE_TESTS = (
    'orchestrator/tests/test_a.py',
    'orchestrator/tests/test_b.py',
    'orchestrator/tests/test_c.py',
    'tests/scripts/test_sa.py',
    'tests/scripts/test_sb.py',
    'tests/scripts/test_shared.py',
    'scripts/tests/test_ya.py',
    'scripts/tests/test_yb.py',
)


@pytest.fixture
def fixture_repo(tmp_path: Path) -> tuple[Path, dict[str, str], Path]:
    root = tmp_path / 'repo'
    fixtures.write_recording_tests(root, _FIXTURE_TESTS)
    bin_dir = tmp_path / 'bin'
    fixtures.write_uv_shim(bin_dir)
    marker = tmp_path / 'marker.txt'
    return root, fixtures.fixture_env(bin_dir, marker), marker


def _executed(plan: VerifyPlan, prefix: str, fixture_repo) -> set[str]:
    root, env, marker = fixture_repo
    marker.unlink(missing_ok=True)
    run = _runs_of(plan, Leg.TEST)[prefix]
    assert run.cmd is not None
    result = fixtures.run_rendered(render(run.cmd), root, env)
    assert result.returncode == 0, result.stdout + result.stderr
    return fixtures.recorded(marker)


class TestRenderedIgnoreIsExecuted:
    @pytest.mark.large
    @pytest.mark.parametrize('workers', ['', ' -n 2'])
    def test_module_form_runs_every_file_but_the_left_out_one(self, fixture_repo, workers):
        from orchestrator.verify_exclusion import LeftOutFiles

        mc = ModuleConfig(prefix='orchestrator', test_command=_MODULE + workers)
        plan = _plan(modules=[mc], selection=LeftOutFiles(left_out_seconds={'orchestrator/tests/test_b.py': 1.0}))

        assert _executed(plan, 'orchestrator', fixture_repo) == {
            fixtures.node_id('orchestrator/tests/test_a.py'),
            fixtures.node_id('orchestrator/tests/test_c.py'),
        }

    @pytest.mark.large
    @pytest.mark.parametrize('workers', [' -n 0', ' -n 2'])
    def test_root_form_runs_every_file_but_the_left_out_one(self, fixture_repo, workers):
        from orchestrator.verify_exclusion import LeftOutFiles

        mc = ModuleConfig(prefix='scripts', test_command=_SCRIPTS + workers)
        plan = _plan(modules=[mc], selection=LeftOutFiles(left_out_seconds={'tests/scripts/test_sb.py': 1.0}))

        assert _executed(plan, 'scripts', fixture_repo) == {
            fixtures.node_id(path) for path in _FIXTURE_TESTS
            if path.startswith(('tests/scripts/', 'scripts/tests/')) and path != 'tests/scripts/test_sb.py'
        }

    @pytest.mark.large
    def test_a_shared_file_is_left_out_by_both_modules_commands(self, fixture_repo):
        from orchestrator.verify_exclusion import LeftOutFiles

        modules = [
            ModuleConfig(prefix='scripts', test_command=_SCRIPTS + ' -n 2'),
            ModuleConfig(prefix='tests/scripts', test_command=_TESTS_SCRIPTS + ' -n 2'),
        ]
        plan = _plan(modules=modules, selection=LeftOutFiles(left_out_seconds={'tests/scripts/test_shared.py': 1.0}))

        shared = fixtures.node_id('tests/scripts/test_shared.py')
        scripts_ran = _executed(plan, 'scripts', fixture_repo)
        tests_scripts_ran = _executed(plan, 'tests/scripts', fixture_repo)
        assert shared not in scripts_ran
        assert shared not in tests_scripts_ran
        assert fixtures.node_id('tests/scripts/test_sa.py') in scripts_ran & tests_scripts_ran
        assert fixtures.node_id('scripts/tests/test_ya.py') in scripts_ran
