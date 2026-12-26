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
from _git_fixtures import README_SEED, RepoSeed, seed_repo
from _provisioning_marker import PROVISION, provisioned_config, provisioned_role

from orchestrator import verify as verify_module
from orchestrator.config import ModuleConfig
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


def _seeded_main(tmp_path: Path, seed: RepoSeed = README_SEED) -> tuple[Path, str]:
    """A seed repo and its main SHA."""
    repo = seed_repo(tmp_path / 'repo', seed)
    main_sha = subprocess.run(
        ['git', 'rev-parse', 'HEAD'], cwd=repo, capture_output=True, text=True, check=True,
    ).stdout.strip()
    return repo, main_sha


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
    repo, main_sha = _seeded_main(tmp_path)
    verdict, seen = await _guard_on(repo, main_sha, failing, main_red_when=main_red_when, provision=provision)
    return verdict, main_sha, seen


async def _guard_on(
    repo: Path,
    main_sha: str,
    failing: VerifyResult,
    *,
    main_red_when: Callable[[str | None], bool],
    provision: str,
) -> tuple[tuple[bool, str], list[str | None]]:
    """``_guard`` on an existing *repo* at *main_sha*, so successive calls share its probe caches."""
    config, git_ops = provisioned_config(repo, provision)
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
            repo, config, MODULES, TASK_FILES, failing, git_ops, role='task',
        )
    return verdict, seen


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


FAILED_PROVISION = 'exit 3'
RED_ID = 'pkg/tests/test_a.py::test_red'


def _red_with_ids() -> VerifyResult:
    return VerifyResult(
        passed=False, test_output='', lint_output='', type_output='', summary='Failures: tests',
        category='test_failure', failing_test_ids=[RED_ID],
    )


async def _main_baseline_twice(
    tmp_path: Path, provision: str, *, red_module_prefixes: frozenset[str] | None = None,
) -> tuple[list[frozenset[str] | None], list[str | None]]:
    """``main_baseline_failing_ids`` asked twice at one main SHA; each answer, and the role each probe run saw."""
    repo, main_sha = _seeded_main(tmp_path)
    config, git_ops = provisioned_config(repo, provision)
    seen: list[str | None] = []

    async def _fake_scoped(worktree: Path, cfg, module_configs, **kwargs) -> VerifyResult:
        seen.append(provisioned_role(worktree))
        return _red_with_ids()

    async def _fake_run(worktree: Path, cfg, module_config=None, **kwargs) -> VerifyResult:
        seen.append(provisioned_role(worktree))
        return _red_with_ids()

    with (
        patch.object(verify_module, 'run_scoped_verification', side_effect=_fake_scoped),
        patch.object(verify_module, 'run_verification', side_effect=_fake_run),
    ):
        baselines = [
            await verify_module.main_baseline_failing_ids(
                config, MODULES, git_ops, main_sha, red_module_prefixes=red_module_prefixes,
            )
            for _ in range(2)
        ]
    return baselines, seen


@pytest.mark.asyncio
@pytest.mark.parametrize('red_module_prefixes', [None, frozenset({'pkg'})], ids=['whole-tree', 'red-module'])
class TestTheMergeRoleMainBaseline:
    async def test_probes_a_tree_provisioned_under_merge_and_caches_its_answer(
        self, tmp_path: Path, red_module_prefixes: frozenset[str] | None,
    ):
        baselines, seen = await _main_baseline_twice(tmp_path, PROVISION, red_module_prefixes=red_module_prefixes)

        assert seen == ['merge'], 'the second ask is answered from the baseline cache'
        assert baselines == [frozenset({RED_ID})] * 2

    async def test_an_unprovisioned_tree_answers_its_caller_but_is_never_cached(
        self, tmp_path: Path, red_module_prefixes: frozenset[str] | None,
    ):
        baselines, seen = await _main_baseline_twice(
            tmp_path, FAILED_PROVISION, red_module_prefixes=red_module_prefixes,
        )

        assert seen == [None, None], 'an answer measured in an unprovisioned tree must not answer the next ask'
        assert baselines == [frozenset({RED_ID})] * 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('provision', 'expected_seen'),
    [(PROVISION, ['task']), (FAILED_PROVISION, [None, None])],
    ids=['provisioned-is-cached', 'unprovisioned-is-not'],
)
async def test_a_signature_verdict_is_cached_only_from_a_provisioned_tree(
    tmp_path: Path, provision: str, expected_seen: list[str | None],
):
    repo, main_sha = _seeded_main(tmp_path)
    verdicts: list[tuple[bool, str]] = []
    seen: list[str | None] = []
    for _ in range(2):
        verdict, call_seen = await _guard_on(
            repo, main_sha, SIGNATURE_SHAPE, main_red_when=lambda role: True, provision=provision,
        )
        verdicts.append(verdict)
        seen.extend(call_seen)

    assert verdicts == [(True, main_sha)] * 2
    assert seen == expected_seen


MU_TEST_FILE = 'pkg/tests/test_x.py'
MU_NODE = f'{MU_TEST_FILE}::test_a'
MU_JUNIT = 'tests.test_x::test_a'
MU_SEED = RepoSeed(
    files=(('README.md', '# Test\n'), (MU_TEST_FILE, 'def test_a(): pass\n')), message='Initial commit',
)


def _mu_red() -> VerifyResult:
    return VerifyResult(
        passed=False, test_output=f'FAILED {MU_NODE} - AssertionError\n1 failed, 9 passed in 1.00s\n',
        lint_output='', type_output='', summary='Failures: tests failed', category='test_failure',
        failing_test_ids=[MU_JUNIT], failing_test_ids_by_module={'pkg': [MU_JUNIT]},
        failing_leg_categories=['test_failure'],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('provision', 'expected_seen'),
    [(PROVISION, ['merge'] * 3), (FAILED_PROVISION, [None] * 6)],
    ids=['provisioned-is-cached', 'unprovisioned-is-not'],
)
async def test_the_mu_fork_flake_gate_reruns_in_a_merge_provisioned_tree_and_caches_only_from_one(
    tmp_path: Path, provision: str, expected_seen: list[str | None],
):
    """Each guard call probes main's red-module baseline once, then re-runs the red test in isolation on main
    once per ``verify.py::_ISOLATED_RERUN_MAX_ATTEMPTS`` (2) while it stays red: three runs per uncached call."""
    repo, main_sha = _seeded_main(tmp_path, MU_SEED)
    config, git_ops = provisioned_config(repo, provision)
    seen: list[str | None] = []

    async def _fake_run(worktree: Path, cfg, module_config=None, **kwargs) -> VerifyResult:
        seen.append(provisioned_role(worktree))
        return _mu_red()

    async def _no_signature_probe(*args, **kwargs) -> VerifyResult:
        raise AssertionError('the signature probe must not run on the mu fork')

    with (
        patch.object(verify_module, 'run_verification', side_effect=_fake_run),
        patch.object(verify_module, 'run_scoped_verification', side_effect=_no_signature_probe),
    ):
        verdicts = [
            await verify_module.verify_failure_is_preexisting_on_main(
                repo, config, MODULES, None, _mu_red(), git_ops, role='merge',
            )
            for _ in range(2)
        ]

    assert verdicts == [(True, main_sha)] * 2
    assert seen == expected_seen
