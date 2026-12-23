"""cockpit/tests runs where orchestrator cannot be imported, and the lock gives cockpit no orchestrator.

The cockpit depends on ``shared`` only (cockpit/pyproject.toml; PRD
plans/review-all-s19-package-layering-and-private-seams-prd.md B8). The
workspace venv still installs orchestrator for other members, so this root's
conftest blocks it; this file proves that binding is live, that every cockpit
module imports under it, and that the locked install closure names no
orchestrator.
"""

from __future__ import annotations

import importlib
import pkgutil
import tomllib
from collections import deque
from pathlib import Path

import pytest

import cockpit

_UV_LOCK = Path(__file__).resolve().parents[2] / 'uv.lock'


@pytest.mark.parametrize('module', ['orchestrator', 'orchestrator.session_registry'])
def test_importing_orchestrator_raises_naming_the_contract(module: str) -> None:
    with pytest.raises(ImportError, match='cockpit depends on shared only'):
        importlib.import_module(module)


def test_every_cockpit_module_imports_without_orchestrator() -> None:
    names = [info.name for info in pkgutil.walk_packages(cockpit.__path__, 'cockpit.')]
    assert names
    for name in names:
        importlib.import_module(name)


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
