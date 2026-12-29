"""Which repo paths pytest collects as test files, and which are its conftest files, by name alone.

The one home of these two naming rules: ``orchestrator/src/orchestrator/verify_plan.py::classify_file``
takes its CONFTEST and COLLECTABLE_TEST rungs from here. Pure stdlib, so modules below the verify
plan can apply the same rules.
"""
from __future__ import annotations

import posixpath

CONFTEST_NAME = 'conftest.py'


def is_conftest_file(path: str) -> bool:
    """True for a ``conftest.py`` at any depth."""
    return posixpath.basename(path) == CONFTEST_NAME


def is_collectable_test_file(path: str) -> bool:
    """True for a ``test_*.py`` or ``*_test.py`` file, the files pytest collects when passed as a target.

    NARROW predicate: a data module under ``tests/`` (e.g.
    ``shared/tests/silent_fallthrough_allowlist.py``) is a test-tree member but
    not collectable; passing it to pytest produces rc=5 ("no tests ran").
    """
    name = posixpath.basename(path)
    if not name.endswith('.py') or name == CONFTEST_NAME:
        return False
    return name.startswith('test_') or name.endswith('_test.py')
