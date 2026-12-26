"""Run static/redux/tasks_wire.js::expandTasksSnapshot from pytest, so the decoder exists in one copy only.

Executing it needs node: absent from PATH it skips, or fails when CI is set.
"""

from __future__ import annotations

import json
import pathlib
import subprocess
from collections.abc import Mapping
from typing import Any

from _dashboard_helpers import node_path

TASKS_WIRE_PATH = str(
    pathlib.Path(__file__).parent.parent / 'src/dashboard/static/redux/tasks_wire.js'
)

_EXPAND_DRIVER = r"""
const fs = require('fs');
const [wirePath] = process.argv.slice(1);
const { expandTasksSnapshot } = require(wirePath);
const snapshot = JSON.parse(fs.readFileSync(0, 'utf8'));
process.stdout.write(JSON.stringify(expandTasksSnapshot(snapshot)) + '\n');
"""


def expand_tasks_snapshot(snapshot: Mapping[str, Any]) -> dict[str, Any]:
    """The TASKS_SNAPSHOT value data.js holds once expandTasksSnapshot has run over *snapshot*."""
    result = subprocess.run(
        [node_path(), '-e', _EXPAND_DRIVER, TASKS_WIRE_PATH],
        input=json.dumps(snapshot),
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise AssertionError(f'expandTasksSnapshot failed (rc={result.returncode}): {result.stderr}')
    return json.loads(result.stdout)
