"""``run_scoped_verification`` narrowed by ``only_modules`` (task 12047) to the
named executed modules, or by ``only_units`` (task 12046) to the named module legs.

The real scoping runs over the full module set; only ``run_verification``, the
per-module execution, is a recorder. Each kept module or leg must run exactly as
the unrestricted plan would have run it.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Literal
from unittest.mock import patch

import pytest
from _main_probe_doubles import PROBE_MODULES
from _verify_artifact_fixtures import registry_config

from orchestrator import verify
from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.verify import VerifyResult
from orchestrator.verify_plan import derive_verify_plan, planned_run_leg

pytestmark = pytest.mark.medium

A, B = PROBE_MODULES['A'], PROBE_MODULES['B']
BOTH_TEST_FILES = ['A/tests/test_a.py', 'B/tests/test_b.py']
LEGGED = {
    prefix: ModuleConfig(
        prefix=prefix, test_command=f'pytest {prefix.lower()}/tests',
        lint_command=f'ruff check {prefix}', type_check_command=f'pyright {prefix}',
    )
    for prefix in ('A', 'B')
}
BOTH_SOURCES = {'A/src/a.py': 'x = 1\n', 'B/src/b.py': 'y = 2\n'}


class _Recorder:
    """Stands in for ``verify.run_verification``: records each module it is handed."""

    def __init__(self) -> None:
        self.runs: list[ModuleConfig] = []

    async def run_verification(self, worktree, config, module_config=None, **kwargs) -> VerifyResult:
        assert module_config is not None
        self.runs.append(module_config)
        return VerifyResult(
            passed=True, test_output='', lint_output='', type_output='', summary=f'{module_config.prefix} ran',
        )

    def prefixes(self) -> set[str]:
        return {mc.prefix for mc in self.runs}

    def run_of(self, prefix: str) -> tuple[str | None, str | None, str | None]:
        (mc,) = [mc for mc in self.runs if mc.prefix == prefix]
        return mc.test_command, mc.lint_command, mc.type_check_command


@pytest.fixture
def worktree(tmp_path: Path) -> Path:
    for prefix in ('A', 'B'):
        test_file = tmp_path / prefix / 'tests' / f'test_{prefix.lower()}.py'
        test_file.parent.mkdir(parents=True)
        test_file.write_text('def test_x():\n    pass\n')
    (tmp_path / 'conftest.py').write_text('')
    return tmp_path


@pytest.fixture
def config(tmp_path: Path) -> OrchestratorConfig:
    return registry_config([A, B], project_root=tmp_path, verify_admission_enabled=False)


def _verify(
    worktree: Path,
    config: OrchestratorConfig,
    task_files: list[str] | None,
    only_modules: frozenset[str] | None,
    role: Literal['merge', 'task'] = 'task',
) -> tuple[_Recorder, VerifyResult]:
    recorder = _Recorder()
    with patch.object(verify, 'run_verification', side_effect=recorder.run_verification):
        result = asyncio.run(verify.run_scoped_verification(
            worktree, config, [A, B], task_files=task_files, max_retries=0, role=role,
            only_modules=only_modules,
        ))
    return recorder, result


def _plan_runs_of(result: VerifyResult, prefix: str) -> list[dict]:
    assert result.plan is not None
    return [run for run in result.plan['runs'] if run['module_prefix'] == prefix]


class TestFileScoped:
    def test_unrestricted_runs_both_modules(self, worktree, config):
        recorder, _ = _verify(worktree, config, BOTH_TEST_FILES, None)

        assert recorder.prefixes() == {'A', 'B'}

    def test_only_the_named_module_runs_scoped_as_the_full_plan_scopes_it(self, worktree, config):
        full, _ = _verify(worktree, config, BOTH_TEST_FILES, None)
        cut, _ = _verify(worktree, config, BOTH_TEST_FILES, frozenset({'A'}))

        assert cut.prefixes() == {'A'}
        assert cut.run_of('A') == full.run_of('A')

    def test_the_attached_plan_records_only_what_ran(self, worktree, config):
        _, full = _verify(worktree, config, BOTH_TEST_FILES, None)
        _, cut = _verify(worktree, config, BOTH_TEST_FILES, frozenset({'A'}))

        assert cut.plan is not None
        assert {run['module_prefix'] for run in cut.plan['runs']} == {'A'}
        assert _plan_runs_of(cut, 'A') == _plan_runs_of(full, 'A')

    def test_a_named_module_that_does_not_execute_is_ignored(self, worktree, config):
        recorder, _ = _verify(worktree, config, BOTH_TEST_FILES, frozenset({'A', 'C'}))

        assert recorder.prefixes() == {'A'}

    def test_naming_no_executed_module_runs_everything(self, worktree, config):
        recorder, _ = _verify(worktree, config, BOTH_TEST_FILES, frozenset({'C'}))

        assert recorder.prefixes() == {'A', 'B'}


def test_subproject_scoped_runs_only_the_named_module_unscoped(worktree, config):
    recorder, _ = _verify(worktree, config, None, frozenset({'A'}))

    assert recorder.prefixes() == {'A'}
    assert recorder.run_of('A') == (A.test_command, A.lint_command, A.type_check_command)


def test_per_subproject_fan_out_runs_only_the_named_module_unscoped(worktree, config):
    recorder, _ = _verify(worktree, config, ['conftest.py'], frozenset({'A'}))

    assert recorder.prefixes() == {'A'}
    assert recorder.run_of('A') == (A.test_command, A.lint_command, A.type_check_command)


class TestOnlyModulesInvariant:
    def test_an_empty_set_is_refused(self, worktree, config):
        with pytest.raises(ValueError, match=r'only_modules.*frozenset\(\)'):
            _verify(worktree, config, BOTH_TEST_FILES, frozenset())

    def test_a_merge_verify_is_refused(self, worktree, config):
        with pytest.raises(ValueError, match=r'only_modules.*merge'):
            _verify(worktree, config, BOTH_TEST_FILES, frozenset({'A'}), role='merge')


def test_a_plan_restricted_to_units_keeps_exactly_the_named_runs():
    plan = derive_verify_plan(list(BOTH_SOURCES), list(LEGGED.values()), None, BOTH_SOURCES.get)

    cut = plan.restricted_to_units(frozenset({'module:A:lint'}))

    (a_lint,) = [run for run in plan.runs if run.module_prefix == 'A' and planned_run_leg(run) == 'lint']
    assert cut.runs == (a_lint,)


@pytest.fixture
def legged_worktree(worktree: Path) -> Path:
    for path, text in BOTH_SOURCES.items():
        (worktree / path).parent.mkdir(parents=True, exist_ok=True)
        (worktree / path).write_text(text)
    return worktree


@pytest.fixture
def legged_config(tmp_path: Path) -> OrchestratorConfig:
    return registry_config(list(LEGGED.values()), project_root=tmp_path, verify_admission_enabled=False)


def _verify_units(
    worktree: Path,
    config: OrchestratorConfig,
    task_files: list[str] | None,
    only_units: frozenset[str] | None,
    *,
    role: Literal['merge', 'task'] = 'task',
    only_modules: frozenset[str] | None = None,
) -> tuple[_Recorder, VerifyResult]:
    recorder = _Recorder()
    with patch.object(verify, 'run_verification', side_effect=recorder.run_verification):
        result = asyncio.run(verify.run_scoped_verification(
            worktree, config, list(LEGGED.values()), task_files=task_files, max_retries=0, role=role,
            only_modules=only_modules, only_units=only_units,
        ))
    return recorder, result


class TestOnlyUnits:
    def test_file_scoped_runs_only_the_named_leg_as_the_full_plan_scopes_it(self, legged_worktree, legged_config):
        full, _ = _verify_units(legged_worktree, legged_config, list(BOTH_SOURCES), None)
        cut, _ = _verify_units(legged_worktree, legged_config, list(BOTH_SOURCES), frozenset({'module:A:lint'}))

        assert cut.prefixes() == {'A'}
        assert cut.run_of('A') == (None, full.run_of('A')[1], None)
        assert full.run_of('A')[1] is not None

    def test_two_units_of_two_modules_run_each_alone(self, legged_worktree, legged_config):
        full, _ = _verify_units(legged_worktree, legged_config, list(BOTH_SOURCES), None)
        cut, _ = _verify_units(
            legged_worktree, legged_config, list(BOTH_SOURCES), frozenset({'module:A:lint', 'module:B:type'}),
        )

        assert cut.prefixes() == {'A', 'B'}
        assert cut.run_of('A') == (None, full.run_of('A')[1], None)
        assert cut.run_of('B') == (None, None, full.run_of('B')[2])

    def test_the_attached_plan_holds_only_the_named_units(self, legged_worktree, legged_config):
        _, full = _verify_units(legged_worktree, legged_config, list(BOTH_SOURCES), None)
        _, cut = _verify_units(legged_worktree, legged_config, list(BOTH_SOURCES), frozenset({'module:A:lint'}))

        plan = derive_verify_plan(list(BOTH_SOURCES), list(LEGGED.values()), None, BOTH_SOURCES.get)
        (a_lint,) = [run.to_dict() for run in plan.runs if run.module_prefix == 'A' and planned_run_leg(run) == 'lint']

        assert cut.plan is not None and full.plan is not None
        assert a_lint in full.plan['runs']
        assert cut.plan['runs'] == [a_lint]

    def test_a_named_unit_the_plan_does_not_execute_does_not_run(self, legged_worktree, legged_config):
        recorder, _ = _verify_units(
            legged_worktree, legged_config, list(BOTH_SOURCES), frozenset({'module:A:lint', 'module:C:lint'}),
        )

        assert recorder.prefixes() == {'A'}

    def test_naming_no_executed_unit_runs_nothing_and_passes(self, legged_worktree, legged_config):
        recorder, result = _verify_units(
            legged_worktree, legged_config, list(BOTH_SOURCES), frozenset({'module:C:lint'}),
        )

        assert recorder.runs == []
        assert result.passed
        assert result.units == ()

    @pytest.mark.parametrize('task_files', [None, ['conftest.py']], ids=['subproject-scoped', 'fan-out'])
    def test_the_unplanned_branches_strip_the_unnamed_legs_and_modules(
        self, legged_worktree, legged_config, task_files,
    ):
        recorder, _ = _verify_units(legged_worktree, legged_config, task_files, frozenset({'module:A:lint'}))

        assert recorder.prefixes() == {'A'}
        assert recorder.run_of('A') == (None, LEGGED['A'].lint_command, None)


class TestOnlyUnitsInvariant:
    def test_an_empty_set_is_refused(self, legged_worktree, legged_config):
        with pytest.raises(ValueError, match=r'only_units.*frozenset\(\)'):
            _verify_units(legged_worktree, legged_config, list(BOTH_SOURCES), frozenset())

    def test_a_merge_verify_is_refused(self, legged_worktree, legged_config):
        with pytest.raises(ValueError, match=r'only_units.*merge'):
            _verify_units(legged_worktree, legged_config, list(BOTH_SOURCES), frozenset({'module:A:lint'}), role='merge')

    def test_combining_it_with_only_modules_is_refused(self, legged_worktree, legged_config):
        with pytest.raises(ValueError, match=r'only_units.*only_modules|only_modules.*only_units'):
            _verify_units(
                legged_worktree, legged_config, list(BOTH_SOURCES), frozenset({'module:A:lint'}),
                only_modules=frozenset({'A'}),
            )

    def test_a_name_that_is_not_a_module_leg_is_refused_by_name(self, legged_worktree, legged_config):
        with pytest.raises(ValueError, match=r"only_units.*'A:lint'"):
            _verify_units(legged_worktree, legged_config, list(BOTH_SOURCES), frozenset({'A:lint'}))
