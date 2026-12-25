"""cockpit/tests runs where orchestrator cannot be imported, and the lock gives cockpit no orchestrator.

The cockpit depends on ``shared`` only (cockpit/pyproject.toml; PRD
plans/review-all-s19-package-layering-and-private-seams-prd.md B8). The
workspace venv still installs orchestrator for other members, so a
cockpit-rooted session blocks it (policy: _cockpit_orchestrator_block.py). This
file proves that binding is live there, that every cockpit module imports under
it, that a root-bound session leaves orchestrator alone, and that the locked
install closure names no orchestrator.
"""

from __future__ import annotations

import importlib
import importlib.util
import pkgutil
import re
import sys
import tomllib
from collections import deque
from pathlib import Path

import pytest
from _cockpit_orchestrator_block import OrchestratorBlocker, must_block_orchestrator
from shared.testing_own_time import run_on_own_time

import cockpit

_COCKPIT_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[2]
_UV_LOCK = REPO_ROOT / 'uv.lock'

_THIS_TEST = 'test_a_root_bound_pytest_run_of_this_file_passes'
# Own-time budget for the nested pytest run: it collects one file, so this much of
# its own time is generous; a crowded host extends only the wall-clock backstop.
_ROOT_BOUND_RUN_OWN_TIME_BUDGET_SECS = 120.0
_VERBOSE_OUTCOME = re.compile(r'::(?P<name>\w+)(?:\[[^\]]*\])? (?P<outcome>[A-Z]+)\b')


def _is_cockpit_rooted(pytestconfig: pytest.Config) -> bool:
    return pytestconfig.rootpath.resolve() == _COCKPIT_DIR


@pytest.fixture
def cockpit_rooted(pytestconfig: pytest.Config) -> None:
    """Skip outside a cockpit-rooted session; computed here, independently of the conftest's guard."""
    if not _is_cockpit_rooted(pytestconfig):
        pytest.skip(
            f'root-bound session (rootdir {pytestconfig.rootpath}): the repo-root conftest imports '
            'orchestrator for the other subprojects, so B8 is proven only in a cockpit-rooted run '
            '(cd cockpit && uv run pytest tests/)'
        )


@pytest.mark.usefixtures('cockpit_rooted')
@pytest.mark.parametrize('module', ['orchestrator', 'orchestrator.session_registry'])
def test_importing_orchestrator_raises_naming_the_contract(module: str) -> None:
    with pytest.raises(ImportError, match='cockpit depends on shared only'):
        importlib.import_module(module)


@pytest.mark.usefixtures('cockpit_rooted')
def test_every_cockpit_module_imports_without_orchestrator() -> None:
    names = [info.name for info in pkgutil.walk_packages(cockpit.__path__, 'cockpit.')]
    assert names
    for name in names:
        importlib.import_module(name)


def test_a_root_bound_session_holding_orchestrator_blocks_nothing() -> None:
    assert must_block_orchestrator(_COCKPIT_DIR.parent, {'orchestrator'}) is False


@pytest.mark.parametrize('rootpath', [_COCKPIT_DIR, _COCKPIT_DIR / 'tests' / '..'])
def test_a_cockpit_rooted_session_blocks_orchestrator(rootpath: Path) -> None:
    assert must_block_orchestrator(rootpath, set()) is True


def test_a_cockpit_rooted_session_already_holding_orchestrator_is_a_usage_error() -> None:
    with pytest.raises(pytest.UsageError, match='B8'):
        must_block_orchestrator(_COCKPIT_DIR, {'orchestrator'})


@pytest.mark.parametrize('fullname', ['orchestrator', 'orchestrator.session_registry'])
def test_the_blocker_refuses_orchestrator_naming_the_contract(fullname: str) -> None:
    with pytest.raises(ImportError, match='cockpit depends on shared only') as excinfo:
        OrchestratorBlocker().find_spec(fullname)
    assert excinfo.value.name == fullname


@pytest.mark.parametrize('fullname', ['orchestrator_extras', 'shared.session'])
def test_the_blocker_passes_every_other_name(fullname: str) -> None:
    assert OrchestratorBlocker().find_spec(fullname) is None


def _locked_closure(root: str) -> set[str]:
    packages = {pkg['name']: pkg for pkg in tomllib.loads(_UV_LOCK.read_text())['package']}
    seen = {root}
    pending = deque([root])
    while pending:
        for dep in packages[pending.popleft()].get('dependencies', []):
            if dep['name'] not in seen:
                seen.add(dep['name'])
                pending.append(dep['name'])
    return seen


def test_the_locked_install_closure_of_cockpit_holds_no_orchestrator() -> None:
    closure = _locked_closure('cockpit')
    assert 'dark-factory-shared' in closure
    assert 'orchestrator' not in closure


def test_a_root_bound_session_leaves_orchestrator_importable(pytestconfig: pytest.Config) -> None:
    if _is_cockpit_rooted(pytestconfig):
        pytest.skip('a cockpit-rooted session blocks orchestrator by design')
    # A never-existing submodule is never in sys.modules, so the lookup walks
    # sys.meta_path: a blocker there raises, and without one PathFinder answers None.
    assert importlib.util.find_spec('orchestrator.b8_root_bound_probe') is None


def _outcomes_by_test(stdout: str) -> dict[str, list[str]]:
    outcomes: dict[str, list[str]] = {}
    for match in _VERBOSE_OUTCOME.finditer(stdout):
        outcomes.setdefault(match['name'], []).append(match['outcome'])
    return outcomes


@pytest.mark.large
@pytest.mark.defect('review:9779:f736ba73fd3f')
def test_a_root_bound_pytest_run_of_this_file_passes() -> None:
    """A repo-root-bound run loads this conftest without aborting, and skips only the live-blocker cases."""
    result = run_on_own_time(
        [
            sys.executable, '-m', 'pytest',
            '-c', str(REPO_ROOT / 'pyproject.toml'),
            '-p', 'no:cacheprovider',
            '-v', '-rs',
            str(Path(__file__)),
            '-k', f'not {_THIS_TEST}',
        ],
        budget=_ROOT_BOUND_RUN_OWN_TIME_BUDGET_SECS,
        cwd=REPO_ROOT,
    )
    output = f'--- stdout ---\n{result.stdout}\n--- stderr ---\n{result.stderr}'
    assert result.returncode == pytest.ExitCode.OK, output
    outcomes = _outcomes_by_test(result.stdout)
    assert outcomes.get('test_the_locked_install_closure_of_cockpit_holds_no_orchestrator') == ['PASSED'], output
    assert outcomes.get('test_a_root_bound_session_leaves_orchestrator_importable') == ['PASSED'], output
    assert outcomes.get('test_importing_orchestrator_raises_naming_the_contract') == ['SKIPPED', 'SKIPPED'], output
    assert outcomes.get('test_every_cockpit_module_imports_without_orchestrator') == ['SKIPPED'], output
