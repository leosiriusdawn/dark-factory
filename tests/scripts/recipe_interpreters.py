"""Resolve the interpreter a documented recipe runs under: warm or cold.

Warm is this test session's own interpreter (this checkout's venv). Cold is
the interpreter a dispatched agent's shell reaches for the doc's ``python`` or
``python3``: the system one, with no venv. The recipe guards in this directory
parametrize over :func:`warm_interpreter` and :func:`cold_interpreter`.

WHY RUN A RECIPE COLD AS WELL AS WARM. A doc hands agents ``python3``, and in
a dispatched shell that is the system interpreter with no venv, so the tool
works only because it binds this checkout's ``shared/src`` itself and every
module it imports from there needs nothing that interpreter lacks. The cold
case resolves the doc's own interpreter name on a PATH scrubbed by
``shared.python_env.without_python_env_selection``, the scrub agent spawns
apply, so it goes red when one of those modules grows such an import. A system
``python3`` can ship some third-party packages (this host's has ``yaml``), so
probe it with one it lacks, like ``pydantic``. It skips when no such
interpreter exists, or when it imports ``shared`` unaided and so could not tell.
"""
from __future__ import annotations

import shutil
import subprocess
import sys

import pytest
from shared.python_env import without_python_env_selection

_PROBE_TIMEOUT_SECS = 60


def warm_interpreter(_argv0, env, _scratch):
    return sys.executable, env


def cold_interpreter(argv0, env, scratch):
    cold_env = without_python_env_selection(env)
    interpreter = shutil.which(argv0, path=cold_env.get("PATH"))
    if interpreter is None:
        pytest.skip(f"no {argv0!r} on PATH once the venv selection is scrubbed")
    probe = subprocess.run(
        [interpreter, "-c", "import shared"],
        cwd=str(scratch),
        env=cold_env,
        capture_output=True,
        timeout=_PROBE_TIMEOUT_SECS,
        check=False,
    )
    if probe.returncode == 0:
        pytest.skip(f"{interpreter} imports shared unaided, so it cannot certify a cold run")
    return interpreter, cold_env
