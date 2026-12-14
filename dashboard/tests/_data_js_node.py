"""Run a node driver against data.js as js/_data_loader.mjs::loadDataJs loads it.

data.js's load-time predecessors are listed in that one loader and never in a
driver. Executing it needs node: absent from PATH it skips, or fails when CI is set.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

from _dashboard_helpers import node_path

REDUX = Path(__file__).resolve().parent.parent / 'src' / 'dashboard' / 'static' / 'redux'

_DATA_LOADER = Path(__file__).resolve().parent / 'js' / '_data_loader.mjs'

_PRELUDE = (
    "import fs from 'node:fs';\n"
    "import path from 'node:path';\n"
    "import { createRequire } from 'node:module';\n"
    f'import {{ loadDataJs }} from {json.dumps(_DATA_LOADER.as_uri())};\n'
    'const require = createRequire(import.meta.url);\n'
    'const [redux, ...args] = process.argv.slice(1);\n'
    'const { api } = loadDataJs();\n'
)


def run_data_js_driver(driver: str, *args: str, stdin: str = '') -> Any:
    """The JSON document *driver* writes to stdout, run after data.js has loaded.

    The driver body is ESM and may use ``fs``, ``path``, ``require``, ``redux``
    (the static/redux directory), ``args`` (*args*), ``api`` (data.js's
    exports) and the global ``window`` loadDataJs installed; *stdin* is its
    standard input.
    """
    result = subprocess.run(
        [node_path(), '--input-type=module', '-e', _PRELUDE + driver, str(REDUX), *args],
        input=stdin, capture_output=True, text=True, timeout=60,
    )
    assert result.returncode == 0, (
        f'the client driver exited {result.returncode}\n'
        f'--- stdout ---\n{result.stdout}\n--- stderr ---\n{result.stderr}'
    )
    return json.loads(result.stdout)
