"""Fixture pytest repositories, run through a `uv` shim, for executed --ignore proofs (task 12428).

Imports no test file.
"""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Iterable, Mapping
from pathlib import Path

#: The env var naming the marker file every fixture test appends its node id to.
MARKER_ENV = 'DF_IGNORE_FIXTURE_MARKER'

SUBPROCESS_TIMEOUT_SECONDS = 120

_RECORDING_TEST = '''\
import os


def {name}():
    with open(os.environ[{env!r}], 'a', encoding='utf-8') as marker:
        marker.write({node!r} + '\\n')
'''

_UV_SHIM = '''\
#!{python}
"""A `uv` stand-in: drops `run`, an optional `--project X` and `pytest`, then runs pytest."""
import os
import sys

args = sys.argv[1:]
if args[:1] == ['run']:
    args = args[1:]
if args[:1] == ['--project']:
    args = args[2:]
if args[:1] == ['pytest']:
    args = args[1:]
os.execv({python!r}, [{python!r}, '-m', 'pytest', '-p', 'no:cacheprovider', *args])
'''


def node_id(path: str) -> str:
    """The node id the recording test at repo-relative *path* writes to the marker."""
    return f'{path}::test_{Path(path).stem.removeprefix("test_")}'


def write_recording_test(root: Path, path: str) -> None:
    """Write at *root*/*path* one test that records its own node id in the marker file."""
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    name = f'test_{Path(path).stem.removeprefix("test_")}'
    target.write_text(_RECORDING_TEST.format(name=name, env=MARKER_ENV, node=node_id(path)), encoding='utf-8')


def write_recording_tests(root: Path, paths: Iterable[str]) -> None:
    for path in paths:
        write_recording_test(root, path)


def write_uv_shim(bin_dir: Path) -> Path:
    """Write an executable `uv` into *bin_dir* that runs this interpreter's pytest."""
    bin_dir.mkdir(parents=True, exist_ok=True)
    shim = bin_dir / 'uv'
    shim.write_text(_UV_SHIM.format(python=sys.executable), encoding='utf-8')
    shim.chmod(0o755)
    return shim


def fixture_env(bin_dir: Path, marker: Path) -> dict[str, str]:
    """This process's environment less pytest's own variables, with *bin_dir* first on PATH."""
    env = {key: value for key, value in os.environ.items() if not key.startswith('PYTEST_')}
    env['PATH'] = f'{bin_dir}{os.pathsep}{env.get("PATH", "")}'
    env[MARKER_ENV] = str(marker)
    return env


def run_rendered(command: str, root: Path, env: Mapping[str, str]) -> subprocess.CompletedProcess[str]:
    """Run *command* as the gate does, ``/bin/bash -c``, from *root*."""
    return subprocess.run(
        ['/bin/bash', '-c', command], cwd=root, env=dict(env), capture_output=True, text=True,
        timeout=SUBPROCESS_TIMEOUT_SECONDS, check=False,
    )


def recorded(marker: Path) -> set[str]:
    """The node ids the fixture tests recorded, empty when none ran."""
    if not marker.exists():
        return set()
    return set(marker.read_text(encoding='utf-8').split())
