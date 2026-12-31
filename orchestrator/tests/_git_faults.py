"""Git failures injected at the process boundary, so a test patches no production function."""

from __future__ import annotations

import os
import shlex
import shutil
from pathlib import Path

import pytest


def fail_git_argv(monkeypatch: pytest.MonkeyPatch, bin_dir: Path, argv_glob: str) -> None:
    """Fail every git argv matching the shell glob *argv_glob*; every other call runs the real git."""
    real_git = shutil.which('git')
    assert real_git is not None
    bin_dir.mkdir(parents=True)
    shim = bin_dir / 'git'
    shim.write_text(
        '#!/bin/sh\n'
        f'fail_glob={shlex.quote(argv_glob)}\n'
        'case "$*" in $fail_glob) '
        "echo 'fatal: injected failure (test fault injection)' >&2; exit 128 ;; esac\n"
        f'exec {shlex.quote(real_git)} "$@"\n'
    )
    shim.chmod(0o755)
    monkeypatch.setenv('PATH', f'{bin_dir}{os.pathsep}{os.environ["PATH"]}')
