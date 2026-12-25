"""``root_conftest_arming.py``: the test-root discovery, and the reading of "armed".

Each root plugin's arming-coverage test (``test_cost_class_arming_coverage.py``,
``test_stable_node_id_guard_arming.py``) keeps only its parametrized
``arming_defects(...) == []`` check; the helper's own behaviour is pinned here
once, with a plugin name no real plugin carries.
"""

from __future__ import annotations

import pytest
from root_conftest_arming import REPO_ROOT, arming_defects, conftests_of_every_test_root
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT)]

_PLUGIN_MODULE = 'df_pytest_example'
_ARMING = 'arm_example'


def test_the_test_root_discovery_is_not_vacuous() -> None:
    roots = {path.relative_to(REPO_ROOT).as_posix() for path in conftests_of_every_test_root()}
    assert {'conftest.py', 'orchestrator/tests/conftest.py', 'scripts/tests/conftest.py'} <= roots
    assert len(roots) >= 10


def test_a_mention_in_a_comment_does_not_count_as_arming() -> None:
    source = (
        f'# from {_PLUGIN_MODULE} import {_ARMING}\n'
        'def pytest_configure(config):\n'
        f'    pass  # {_ARMING}(config)\n'
    )
    assert arming_defects(source, module=_PLUGIN_MODULE, function=_ARMING) == [
        f'does not import {_ARMING} from {_PLUGIN_MODULE}',
        f'pytest_configure does not call {_ARMING}(config)',
    ]


def test_a_correctly_armed_conftest_has_no_defects() -> None:
    source = (
        f'from {_PLUGIN_MODULE} import {_ARMING}\n\n\n'
        'def pytest_configure(config):\n'
        f'    {_ARMING}(config)\n'
    )
    assert arming_defects(source, module=_PLUGIN_MODULE, function=_ARMING) == []
