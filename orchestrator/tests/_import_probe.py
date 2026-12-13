"""Which orchestrator modules a fresh interpreter loads to import one module: this pytest process has already imported most of the package."""

import json
import subprocess
import sys
from pathlib import Path

from _orch_helpers import sanitized_probe_env
from df_pytest_child_env import workspace_child_env

_REPORT_SENTINEL = 'ORCH-MODULES-LOADED: '

_PROBE = """\
import importlib, json, sys
importlib.import_module({module!r})
print({sentinel!r} + json.dumps(sorted(name for name in sys.modules if name.startswith('orchestrator'))))
"""


def orchestrator_modules_loaded_by(module: str, cwd: Path) -> frozenset[str]:
    result = subprocess.run(
        [sys.executable, '-c', _PROBE.format(module=module, sentinel=_REPORT_SENTINEL)],
        cwd=cwd,
        env=workspace_child_env(sanitized_probe_env()),
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stderr
    reports = [
        line.removeprefix(_REPORT_SENTINEL)
        for line in result.stdout.splitlines()
        if line.startswith(_REPORT_SENTINEL)
    ]
    if not reports:
        raise AssertionError(
            f'probing {module} printed no report:\n'
            f'stdout:\n{result.stdout}\nstderr:\n{result.stderr}'
        )
    return frozenset(json.loads(reports[-1]))
