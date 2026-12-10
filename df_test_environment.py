"""What a test may rely on of the process it runs in; today its working directory
(plans/verify-result-cache-prd-a7-per-test.md A7.7).
"""
from __future__ import annotations

import contextlib
import tempfile
from collections.abc import Iterator, Mapping
from pathlib import Path

import pytest

TEMP_WORKDIR_ENV = 'DF_TEST_TEMP_WORKDIR'
_SWITCH_VALUES = ('0', '1')


def temp_workdir_requested(environ: Mapping[str, str]) -> bool:
    return _switch(environ, TEMP_WORKDIR_ENV)


@contextlib.contextmanager
def temp_workdir(parent: Path) -> Iterator[Path]:
    """Run the body in a fresh empty directory under *parent*, then return to the previous one."""
    workdir = Path(tempfile.mkdtemp(dir=parent))
    with contextlib.chdir(workdir):
        yield workdir


def _switch(environ: Mapping[str, str], name: str) -> bool:
    value = environ.get(name, '0')
    if value not in _SWITCH_VALUES:
        raise pytest.UsageError(f'{name} must be 0 or 1, got {value!r}')
    return value == '1'
