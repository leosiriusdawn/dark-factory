"""Importing the recon_state package or any of its modules in a fresh interpreter loads no fused_memory package above recon_state (task 9768, PRD C2/B3)."""

from collections.abc import Mapping
from pathlib import Path

import pytest
from _import_closure import SRC, modules_loaded_by_importing
from shared.testing_ceiling_anchors import WHOLE_TREE_SCAN_TEST_TIMEOUT

pytestmark = [
    pytest.mark.whole_tree_guard,
    pytest.mark.timeout(WHOLE_TREE_SCAN_TEST_TIMEOUT),
    pytest.mark.medium,
]

_PACKAGE_DIR = SRC / 'fused_memory' / 'recon_state'

_ABOVE_RECON_STATE = (
    'fused_memory.services',
    'fused_memory.middleware',
    'fused_memory.reconciliation',
    'fused_memory.maintenance',
    'fused_memory.server',
)

#: dependency_direction_check imports reconciliation.recon_prose_grammar, which
#: S19 beta2 (task 9770) moves into recon_state. Compared by exact equality, so
#: the entry fails the moment that move makes the load disappear.
_UPWARD_LOADS_TOLERATED_UNTIL_TASK_9770: Mapping[str, tuple[str, ...]] = {
    'fused_memory.recon_state.dependency_direction_check': ('fused_memory.reconciliation',),
}

_RECON_STATE_MODULES = [
    pytest.param('fused_memory.recon_state', _PACKAGE_DIR / '__init__.py', id='recon_state-package'),
    *(
        pytest.param(f'fused_memory.recon_state.{source.stem}', source, id=source.stem)
        for source in sorted(_PACKAGE_DIR.glob('*.py'))
        if source.name != '__init__.py'
    ),
]


@pytest.mark.parametrize(('module', 'source_file'), _RECON_STATE_MODULES)
def test_importing_it_loads_no_package_above_recon_state(module, source_file):
    probe = modules_loaded_by_importing(module, _ABOVE_RECON_STATE)

    assert Path(probe.file).resolve() == source_file
    assert probe.loaded == _UPWARD_LOADS_TOLERATED_UNTIL_TASK_9770.get(module, ()), (
        f'importing {module} loaded {list(probe.loaded)}'
    )


def test_every_tolerated_module_lives_in_recon_state():
    missing = [
        module for module in _UPWARD_LOADS_TOLERATED_UNTIL_TASK_9770
        if not (_PACKAGE_DIR / f"{module.rpartition('.')[2]}.py").is_file()
    ]

    assert missing == []
