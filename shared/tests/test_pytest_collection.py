"""The by-name pytest collection rules the verify plan and the task-role selector share (task 8396)."""
from __future__ import annotations

import pytest

from shared.pytest_collection import is_collectable_test_file, is_conftest_file


@pytest.mark.parametrize(('path', 'collectable'), [
    ('orchestrator/tests/test_x.py', True),
    ('test_root.py', True),
    ('pkg/tests/x_test.py', True),
    ('orchestrator/tests/conftest.py', False),
    ('shared/tests/silent_fallthrough_allowlist.py', False),
    ('orchestrator/tests/test_x.pyx', False),
    ('docs/test_notes.md', False),
    ('orchestrator/src/orchestrator/testing.py', False),
])
def test_only_test_named_python_files_are_collectable(path, collectable):
    assert is_collectable_test_file(path) is collectable


@pytest.mark.parametrize(('path', 'conftest'), [
    ('conftest.py', True),
    ('orchestrator/tests/sub/conftest.py', True),
    ('orchestrator/tests/conftest_helpers.py', False),
    ('orchestrator/tests/test_conftest.py', False),
])
def test_a_conftest_is_named_conftest_py_at_any_depth(path, conftest):
    assert is_conftest_file(path) is conftest
