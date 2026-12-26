"""Call one export of a CommonJS static script from pytest, so the function under test exists in one copy only.

Executing it needs node: absent from PATH it skips, or fails when CI is set.
"""

from __future__ import annotations

import json
import pathlib
import subprocess
from typing import Any

from _dashboard_helpers import node_path

_DRIVER = r"""
const fs = require('fs');
const [scriptPath, exportName] = process.argv.slice(1);
const exported = require(scriptPath)[exportName];
if (typeof exported !== 'function') {
  throw new Error(`${scriptPath} exports no function ${exportName}`);
}
const payload = JSON.parse(fs.readFileSync(0, 'utf8'));
process.stdout.write(JSON.stringify(exported(payload)) + '\n');
"""


def run_node_export(script_path: pathlib.Path, export_name: str, payload: Any) -> Any:
    """*export_name* of the CommonJS module at *script_path*, called on *payload* as JSON, its result decoded."""
    result = subprocess.run(
        [node_path(), '-e', _DRIVER, str(script_path), export_name],
        input=json.dumps(payload),
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise AssertionError(f'{export_name} failed (rc={result.returncode}): {result.stderr}')
    return json.loads(result.stdout)
