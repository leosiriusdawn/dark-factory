"""A venv on disk that was moved after it was built.

A venv's console scripts name their interpreter by absolute path in the
shebang, so a checkout renamed after ``uv sync`` holds scripts that name the
path it had before.
"""
from __future__ import annotations

import os
import platform
import sys
from pathlib import Path

_SCRIPTS = ('pytest', 'mypy')


def make_venv(venv_dir: Path, *, built_at: Path) -> Path:
    """Create *venv_dir* as a uv venv whose scripts name ``{built_at}/bin/python``."""
    bin_dir = venv_dir / 'bin'
    bin_dir.mkdir(parents=True)
    (venv_dir / 'pyvenv.cfg').write_text(
        f'home = {Path(sys.base_prefix) / "bin"}\n'
        f'version_info = {platform.python_version()}\n'
        'uv = 0.11.6\n'
    )
    os.symlink(sys.executable, bin_dir / 'python')
    for name in _SCRIPTS:
        script = bin_dir / name
        script.write_text(f'#!{built_at}/bin/python\nimport sys; sys.exit(0)\n')
        script.chmod(0o755)
    return venv_dir
