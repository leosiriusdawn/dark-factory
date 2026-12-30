"""When and how the cockpit suite refuses ``import orchestrator`` (B8).

The cockpit depends on ``shared`` only (cockpit/pyproject.toml; PRD
plans/review-all-s19-package-layering-and-private-seams-prd.md B8). The
workspace venv installs orchestrator for other members, so a cockpit-rooted
session (``cd cockpit && uv run pytest tests/``, the verify and offline lanes)
refuses the import with a meta-path finder. A root-bound session
(``pytest -c pyproject.toml ...`` from the repo root) collects other
subprojects, and the repo-root conftest pre-imports orchestrator for them, so it
blocks nothing.
"""

from __future__ import annotations

import importlib.abc
from collections.abc import Container
from pathlib import Path

import pytest

COCKPIT_ROOT = Path(__file__).resolve().parents[1]


class OrchestratorBlocker(importlib.abc.MetaPathFinder):
    """Refuse ``orchestrator`` and its submodules: the cockpit depends on ``shared`` only."""

    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'orchestrator' or fullname.startswith('orchestrator.'):
            raise ImportError(
                f'{fullname}: cockpit depends on shared only (cockpit/pyproject.toml; '
                'plans/review-all-s19-package-layering-and-private-seams-prd.md B8)',
                name=fullname,
            )
        return None


ORCHESTRATOR_BLOCKER = OrchestratorBlocker()


def must_block_orchestrator(rootpath: Path, loaded_modules: Container[str]) -> bool:
    """Whether a session rooted at *rootpath* must install the blocker; mutates nothing.

    Raises pytest.UsageError for a cockpit-rooted session whose *loaded_modules*
    already hold orchestrator, since such a session cannot prove B8.
    """
    if Path(rootpath).resolve() != COCKPIT_ROOT:
        return False
    if 'orchestrator' in loaded_modules:
        raise pytest.UsageError(
            'orchestrator is already imported in this cockpit-rooted session: something '
            'loaded before the cockpit conftest configured the session imported it, for '
            'example a pytest plugin or a module one imports. The cockpit depends on '
            'shared only (B8), so this suite cannot prove it.'
        )
    return True
