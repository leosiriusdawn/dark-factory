"""Importing a unit below reconciliation in a fresh interpreter loads no fused_memory.reconciliation module (task 15664, PRD C2/C3)."""

from pathlib import Path

import pytest
from _import_closure import SRC, modules_loaded_by_importing

pytestmark = pytest.mark.medium

_LOWER_UNITS = [
    pytest.param(
        'fused_memory.middleware.preserved_specimen_gate_guard',
        SRC / 'fused_memory' / 'middleware' / 'preserved_specimen_gate_guard.py',
        id='preserved_specimen_gate_guard',
    ),
    pytest.param(
        'fused_memory.services.memory_service',
        SRC / 'fused_memory' / 'services' / 'memory_service.py',
        id='memory_service',
    ),
]


@pytest.mark.parametrize(('module', 'source_file'), _LOWER_UNITS)
def test_importing_it_loads_no_reconciliation(module, source_file):
    probe = modules_loaded_by_importing(module, ('fused_memory.reconciliation',))

    assert Path(probe.file).resolve() == source_file
    assert probe.loaded == (), f'importing {module} loaded fused_memory.reconciliation'
