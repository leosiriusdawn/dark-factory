"""Every test root arms the stable node-ID guard (task 4609).

A test root that does not arm ``df_pytest_stable_ids`` lets an address-bearing
parametrize id through, and that id aborts every xdist session of its suite.
The test roots are discovered, and "armed" is read, by
``tests/scripts/root_conftest_arming.py``, as for the cost-class plugin.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from root_conftest_arming import REPO_ROOT, arming_defects, conftests_of_every_test_root
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium, pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT)]

_PLUGIN_MODULE = 'df_pytest_stable_ids'
_ARMING = 'arm_stable_node_id_guard'


def test_the_test_root_discovery_is_not_vacuous() -> None:
    roots = {path.relative_to(REPO_ROOT).as_posix() for path in conftests_of_every_test_root()}
    assert {'conftest.py', 'orchestrator/tests/conftest.py', 'scripts/tests/conftest.py'} <= roots
    assert len(roots) >= 10


@pytest.mark.parametrize(
    'conftest', conftests_of_every_test_root(), ids=lambda path: path.relative_to(REPO_ROOT).as_posix(),
)
def test_every_test_root_arms_the_stable_node_id_guard(conftest: Path) -> None:
    source = conftest.read_text(encoding='utf-8')

    assert arming_defects(source, module=_PLUGIN_MODULE, function=_ARMING) == []
