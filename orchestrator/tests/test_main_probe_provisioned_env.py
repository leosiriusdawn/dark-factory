"""The contagion guard's main probe verifies in a provisioned tree (tasks 6795, 13540).

An unprovisioned ``_mainprobe-`` tree holds only the probed module's own venv
closure, so an import of another workspace member fails to resolve there. Its
type check then reports exactly one error on a green main, which matched
task 13140's own one-error type check and filed a phantom red main
(esc-13140-1). Each fake here answers red only on an unprovisioned tree: an
environment-only red on a green main.
"""

from __future__ import annotations

import logging
import subprocess
from collections.abc import Callable, Iterator
from pathlib import Path
from unittest.mock import patch

import pytest
from _git_fixtures import seed_repo
from _provisioning_marker import PROVISION, provisioned_role

from orchestrator import verify as verify_module
from orchestrator.config import GitConfig, ModuleConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.verify import VerifyResult
from orchestrator.verify_categories import FailureCategory
from orchestrator.verify_evidence import (
    Leg,
    UnitFailure,
    VerifyUnit,
    module_leg_name,
    module_leg_unit,
)

pytestmark = pytest.mark.medium

MODULES = [
    ModuleConfig(
        prefix='pkg', test_command='pytest pkg/tests',
        lint_command='ruff check pkg', type_check_command='pyright pkg',
    ),
]
TASK_FILES = ['pkg/src/x.py']
TYPE_TALLY = '1 error, 0 warnings, 0 informations'
TYPE_RED = UnitFailure(FailureCategory.TYPE_ERROR, TYPE_TALLY)
TYPE_UNIT = module_leg_name('pkg', Leg.TYPE)


def _units(*, type_red: bool) -> tuple[VerifyUnit, ...]:
    return tuple(
        module_leg_unit('pkg', leg, 1, failure=TYPE_RED) if leg is Leg.TYPE and type_red
        else module_leg_unit('pkg', leg, 0)
        for leg in Leg
    )


def _red(*, units: tuple[VerifyUnit, ...] | None, cause_hint: str = TYPE_TALLY) -> VerifyResult:
    return VerifyResult(
        passed=False, test_output='', lint_output='', type_output=cause_hint, summary='Failures: type errors',
        category='type_error', cause_hint=cause_hint, units=units,
    )


def _green(*, units: tuple[VerifyUnit, ...] | None) -> VerifyResult:
    return VerifyResult(
        passed=True, test_output='', lint_output='', type_output='', summary='All checks passed',
        category='passed', units=units,
    )


UNIT_SHAPE = _red(units=_units(type_red=True))
SIGNATURE_SHAPE = _red(units=None, cause_hint=f'{TYPE_TALLY} (signature probe)')


def _main_side(failing: VerifyResult) -> Callable[[bool], VerifyResult]:
    """What main reports for *failing*'s shape: its red when *red*, else green."""
    if failing.units is None:
        return lambda red: failing if red else _green(units=None)
    return lambda red: _red(units=_units(type_red=True)) if red else _green(units=_units(type_red=False))


@pytest.fixture(autouse=True)
def _fresh_probe_caches() -> Iterator[None]:
    verify_module.clear_main_probe_caches()
    yield
    verify_module.clear_main_probe_caches()


def _probe_repo(tmp_path: Path, provision: str) -> tuple[OrchestratorConfig, GitOps, str]:
    repo = seed_repo(tmp_path / 'repo')
    config = OrchestratorConfig(
        project_root=repo,
        git=GitConfig(
            main_branch='main', branch_prefix='task/', remote='origin',
            worktree_dir='.worktrees', push_after_advance=False,
        ),
        verify_cold_preprovision_command=provision,
    )
    main_sha = subprocess.run(
        ['git', 'rev-parse', 'HEAD'], cwd=repo, capture_output=True, text=True, check=True,
    ).stdout.strip()
    return config, GitOps(config.git, repo), main_sha


async def _guard(
    tmp_path: Path,
    failing: VerifyResult,
    *,
    main_red_when: Callable[[str | None], bool],
    provision: str = PROVISION,
) -> tuple[tuple[bool, str], str, list[str | None]]:
    """The task-role guard's verdict on *failing*, main's SHA, and the provisioned role each probe run saw.

    Main reports *failing*'s red iff *main_red_when* holds for the role its tree
    was provisioned under (None: never provisioned).
    """
    config, git_ops, main_sha = _probe_repo(tmp_path, provision)
    answer = _main_side(failing)
    seen: list[str | None] = []

    def _observe(worktree: Path) -> VerifyResult:
        role = provisioned_role(worktree)
        seen.append(role)
        return answer(main_red_when(role))

    async def _fake_scoped(worktree: Path, cfg, module_configs, **kwargs) -> VerifyResult:
        return _observe(worktree)

    async def _fake_run(worktree: Path, cfg, module_config=None, **kwargs) -> VerifyResult:
        return _observe(worktree)

    with (
        patch.object(verify_module, 'run_scoped_verification', side_effect=_fake_scoped),
        patch.object(verify_module, 'run_verification', side_effect=_fake_run),
    ):
        verdict = await verify_module.verify_failure_is_preexisting_on_main(
            tmp_path, config, MODULES, TASK_FILES, failing, git_ops, role='task',
        )
    return verdict, main_sha, seen


def _unprovisioned(role: str | None) -> bool:
    return role is None


@pytest.mark.asyncio
class TestTaskRoleMainProbeIsProvisioned:
    async def test_an_env_only_type_red_does_not_reproduce_on_the_unit_probe(self, tmp_path: Path):
        verdict, _, seen = await _guard(tmp_path, UNIT_SHAPE, main_red_when=_unprovisioned)

        assert verdict == (False, ''), 'a red only an unprovisioned env shows is not a red main'
        assert seen == ['task']

    async def test_an_env_only_type_red_does_not_reproduce_on_the_signature_probe(self, tmp_path: Path):
        verdict, _, seen = await _guard(tmp_path, SIGNATURE_SHAPE, main_red_when=_unprovisioned)

        assert verdict == (False, '')
        assert seen == ['task']

    @pytest.mark.parametrize('failing', [UNIT_SHAPE, SIGNATURE_SHAPE], ids=['unit', 'signature'])
    async def test_a_genuinely_red_main_still_reproduces(self, tmp_path: Path, failing: VerifyResult):
        verdict, main_sha, seen = await _guard(tmp_path, failing, main_red_when=lambda role: True)

        assert verdict == (True, main_sha), 'provisioning must never mask a real red main'
        assert seen and all(role == 'task' for role in seen), seen

    async def test_a_failed_provision_fails_open_into_the_probe_and_says_so(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ):
        with caplog.at_level(logging.WARNING, logger='orchestrator.verify'):
            verdict, main_sha, seen = await _guard(
                tmp_path, UNIT_SHAPE, main_red_when=_unprovisioned, provision='exit 3',
            )

        assert seen == [None], 'a failed provision still lets the probe run'
        assert verdict == (True, main_sha), 'the probe, not the failed provision, decides the verdict'
        assert any(
            r.name == 'orchestrator.verify'
            and r.levelno == logging.WARNING
            and 'pre-provision' in r.getMessage()
            and 'exit 3' in r.getMessage()
            for r in caplog.records
        ), caplog.text


@pytest.mark.asyncio
async def test_the_merge_role_main_baseline_probes_a_tree_provisioned_under_merge(tmp_path: Path):
    config, git_ops, main_sha = _probe_repo(tmp_path, PROVISION)
    seen: list[str | None] = []

    async def _fake_scoped(worktree: Path, cfg, module_configs, **kwargs) -> VerifyResult:
        seen.append(provisioned_role(worktree))
        return VerifyResult(
            passed=False, test_output='', lint_output='', type_output='', summary='Failures: tests',
            category='test_failure', failing_test_ids=['pkg/tests/test_a.py::test_red'],
        )

    with patch.object(verify_module, 'run_scoped_verification', side_effect=_fake_scoped):
        baseline = await verify_module.main_baseline_failing_ids(config, MODULES, git_ops, main_sha)

    assert seen == ['merge']
    assert baseline == frozenset({'pkg/tests/test_a.py::test_red'})
