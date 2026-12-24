"""Importing the recon_state package or any of its modules in a fresh interpreter loads no fused_memory package above recon_state (task 9768, PRD C2/B3)."""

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
    assert probe.loaded == (), (
        f'importing {module} loaded {list(probe.loaded)}'
    )
