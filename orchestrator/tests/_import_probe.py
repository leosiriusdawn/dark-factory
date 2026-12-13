"""Which orchestrator modules a fresh interpreter loads to import one module: this pytest process has already imported most of the package."""

import json
import sys
from pathlib import Path

from _orch_helpers import sanitized_probe_env
from df_pytest_child_env import workspace_child_env
from shared.testing_own_time import run_on_own_time

_REPORT_SENTINEL = 'ORCH-MODULES-LOADED: '
#: Importing orchestrator.config, the heaviest module probed, measured 0.9 s of wall clock at host loadavg ~90.
_PROBE_OWN_TIME_BUDGET_SECS = 120.0

_PROBE = """\
import importlib, json, sys
importlib.import_module({module!r})
print({sentinel!r} + json.dumps(sorted(name for name in sys.modules if name.startswith('orchestrator'))))
"""


def orchestrator_modules_loaded_by(module: str, cwd: Path) -> frozenset[str]:
    result = run_on_own_time(
        [sys.executable, '-c', _PROBE.format(module=module, sentinel=_REPORT_SENTINEL)],
        budget=_PROBE_OWN_TIME_BUDGET_SECS,
        cwd=cwd,
        env=workspace_child_env(sanitized_probe_env()),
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
