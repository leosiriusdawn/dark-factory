"""The shipped fused-memory/config/config.yaml enforces the cancel-children gate (task 8147, ζ).

tests/conftest.py's autouse pin points every bare ``FusedMemoryConfig()`` here at the tracked
YAML, so this module reads the deployed value with no path of its own. It is a whole-tree
guard because that file is read beyond this module's imports: a diff that edits only the YAML
must still run it.
"""

from __future__ import annotations

import pytest

from fused_memory.config.schema import FusedMemoryConfig

pytestmark = pytest.mark.whole_tree_guard


def test_the_shipped_config_enforces_the_cancel_children_gate() -> None:
    assert FusedMemoryConfig().cancel_children.enforce is True
