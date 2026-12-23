"""No test file under a verify module's directory has a twin at the same path from the repository root.

The verify-cache audit names a failing test ``<module>::<test>``, and that name alone does not
say whether ``<test>`` is relative to the module's directory or to the tree. So
orchestrator/src/orchestrator/verify_cache/audit_nodes.py::PytestNode.repo_nodeids yields both
rootings, and orchestrator/src/orchestrator/verify_cache/audit.py::attribute charges a failure
to the per-test unit of each. With a twin, one module's failing test would evict another
file's green and count a false leak toward the kill switch.
"""

from __future__ import annotations

import subprocess
from collections.abc import Collection
from pathlib import Path, PurePosixPath

import pytest
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT), pytest.mark.medium]

_REPO_ROOT = Path(__file__).resolve().parents[2]
_MODULE_CONFIG = 'orchestrator.yaml'

#: Well below the 3,378 module test files measured 2026-12-07 (task 13049).
_MIN_MODULE_TEST_FILES = 500


def _tracked_paths() -> frozenset[str]:
    listed = subprocess.run(
        ['git', '-C', str(_REPO_ROOT), 'ls-files', '-z'], capture_output=True, text=True, check=True,
    )
    return frozenset(path for path in listed.stdout.split('\0') if path)


def _module_prefixes(tracked: Collection[str]) -> tuple[str, ...]:
    """Each verify module's prefix: a directory below the root holding its own orchestrator.yaml."""
    parents = (PurePosixPath(path).parent for path in tracked if PurePosixPath(path).name == _MODULE_CONFIG)
    return tuple(sorted(str(parent) for parent in parents if parent != PurePosixPath('.')))


def _is_test_file(path: str) -> bool:
    name = PurePosixPath(path).name
    return name.endswith('.py') and (name.startswith('test_') or name.endswith('_test.py'))


def _module_test_files(tracked: Collection[str]) -> dict[str, str]:
    """Each test file under a module's directory, mapped to its path from that directory."""
    return {
        path: path.removeprefix(f'{prefix}/')
        for prefix in _module_prefixes(tracked)
        for path in tracked
        if path.startswith(f'{prefix}/') and _is_test_file(path)
    }


def _twins(tracked: Collection[str]) -> list[tuple[str, str]]:
    return sorted(
        (path, relative) for path, relative in _module_test_files(tracked).items() if relative in tracked
    )


def test_a_module_test_file_with_a_twin_from_the_root_is_found() -> None:
    tracked = {'alpha/orchestrator.yaml', 'alpha/tests/test_x.py', 'tests/test_x.py', 'alpha/tests/test_y.py'}

    assert _twins(tracked) == [('alpha/tests/test_x.py', 'tests/test_x.py')]


def test_no_module_test_file_has_a_twin_from_the_root() -> None:
    twins = _twins(_tracked_paths())

    assert not twins, '\n'.join(
        f"{path}'s audit node also names the per-test cache unit of {relative}; rename one"
        for path, relative in twins
    )


def test_the_corpus_is_not_vacuous() -> None:
    tracked = _tracked_paths()

    assert {'orchestrator', 'shared', 'tests/scripts'} <= set(_module_prefixes(tracked))
    assert len(_module_test_files(tracked)) >= _MIN_MODULE_TEST_FILES
