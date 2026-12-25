"""Run static/redux/scheduler_wire.js::expandSchedulerWire from pytest, so the decoder exists in one copy only.

Executing it needs node: absent from PATH it skips, or fails when CI is set.
"""

from __future__ import annotations

import json
import pathlib
import subprocess
from collections.abc import Mapping
from typing import Any

from _dashboard_helpers import node_path

SCHEDULER_WIRE_PATH = str(
    pathlib.Path(__file__).parent.parent / 'src/dashboard/static/redux/scheduler_wire.js'
)

_EXPAND_DRIVER = r"""
const fs = require('fs');
const [wirePath] = process.argv.slice(1);
const { expandSchedulerWire } = require(wirePath);
const wire = JSON.parse(fs.readFileSync(0, 'utf8'));
process.stdout.write(JSON.stringify(expandSchedulerWire(wire)) + '\n');
"""


def expand_scheduler_wire(wire: Mapping[str, Any]) -> dict[str, Any]:
    """The SCHEDULER value data.js holds once expandSchedulerWire has run over *wire*."""
    result = subprocess.run(
        [node_path(), '-e', _EXPAND_DRIVER, SCHEDULER_WIRE_PATH],
        input=json.dumps(wire),
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise AssertionError(f'expandSchedulerWire failed (rc={result.returncode}): {result.stderr}')
    return json.loads(result.stdout)
