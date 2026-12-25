"""Importing either write-path root in a fresh interpreter loads no fused_memory.middleware module (task 9771, PRD B4)."""

from pathlib import Path

import pytest
from _import_closure import SRC, modules_loaded_by_importing

pytestmark = pytest.mark.medium

_WRITE_PATH_ROOTS = [
    pytest.param(
        'fused_memory.backends.sqlite_task_backend',
        SRC / 'fused_memory' / 'backends' / 'sqlite_task_backend.py',
        id='sqlite_task_backend',
    ),
    pytest.param(
        'fused_memory.services.memory_service',
        SRC / 'fused_memory' / 'services' / 'memory_service.py',
        id='memory_service',
    ),
]


@pytest.mark.parametrize(('module', 'source_file'), _WRITE_PATH_ROOTS)
def test_importing_it_loads_no_middleware(module, source_file):
    probe = modules_loaded_by_importing(module, ('fused_memory.middleware',))

    assert Path(probe.file).resolve() == source_file
    assert probe.loaded == (), f'importing {module} loaded fused_memory.middleware'
