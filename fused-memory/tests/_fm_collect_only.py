"""Collect a test target under fused-memory's real pytest config, in a child bounded by its own time.

Lives outside conftest.py, imported by name, under the convention stated in
_fm_helpers' module docstring.
"""

import sys
from pathlib import Path

import pytest
from shared.testing_own_time import run_on_own_time

FUSED_MEMORY_DIR = Path(__file__).resolve().parent.parent
FUSED_MEMORY_PYPROJECT = FUSED_MEMORY_DIR / 'pyproject.toml'

COLLECT_ONLY_OWN_TIME_BUDGET_S = 90.0


def collect_only(target: Path, *extra_args: str) -> str:
    """Run `pytest --collect-only` on *target* bound to fused-memory's pyproject.toml.

    Returns combined stdout+stderr of a collection that finished, whether or
    not it collected anything. A collection that did not finish (an import
    error, a usage error) fails the calling test with that output instead:
    it leaves every node id absent, so a caller asserting that one is absent
    would otherwise pass.

    `-n0` overrides fused-memory's `-n auto` addopts to keep collection serial
    without disabling the xdist plugin outright (`-p no:xdist` would conflict
    with the surviving `-n auto` and make pytest exit with "unrecognized
    arguments: -n"). Binding `-c` to the real pyproject.toml means the real
    `-m 'not integration'` addopts govern the default collection.

    Collecting a real module evaluates each live target's skip predicate
    (qdrant_skipif() / _falkor_available()), which attempts a bounded ~2s
    connection probe to the backend.

    The bound is the child's own time, so a starved host cannot expire it
    while a genuine hang still does.
    """
    result = run_on_own_time(
        [
            sys.executable,
            '-m',
            'pytest',
            '--collect-only',
            '-q',
            '-p',
            'no:cacheprovider',
            '-n0',
            '-c',
            str(FUSED_MEMORY_PYPROJECT),
            *extra_args,
            str(target),
        ],
        budget=COLLECT_ONLY_OWN_TIME_BUDGET_S,
        cwd=FUSED_MEMORY_DIR,
    )
    output = result.stdout + result.stderr
    if result.returncode not in (pytest.ExitCode.OK, pytest.ExitCode.NO_TESTS_COLLECTED):
        pytest.fail(
            f'collecting {target} did not finish (exit {result.returncode}):\n{output}',
            pytrace=False,
        )
    return output
