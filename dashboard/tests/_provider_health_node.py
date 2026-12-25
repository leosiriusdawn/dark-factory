"""Run provider_health.js's reading, and wire_fixtures.mjs's series builder, from pytest.

A test hands it the series /costs served, so the strip's one reader meets the
real shape, and the render tests' hand-built series is compared with it,
without a second copy of either in Python.  Executing them needs node: absent
from PATH it skips, or fails when CI is set.
"""

from __future__ import annotations

import json
import pathlib
import subprocess
from typing import Any

from _dashboard_helpers import node_path

_TESTS_DIR = pathlib.Path(__file__).parent
_READER_PATH = _TESTS_DIR.parent / 'src/dashboard/static/redux/provider_health.js'
_FIXTURES_PATH = _TESTS_DIR / 'js/wire_fixtures.mjs'

_DRIVER = r"""
import fs from 'node:fs';
import { pathToFileURL } from 'node:url';
const [readerPath, fixturesPath] = process.argv.slice(1);
const { default: { providerHealthReading } } = await import(pathToFileURL(readerPath).href);
const { providerHealthSeries } = await import(pathToFileURL(fixturesPath).href);
const served = JSON.parse(fs.readFileSync(0, 'utf8'));
const built = providerHealthSeries({ failures: [0], peakRate: [null], degraded: [false] });
process.stdout.write(JSON.stringify({ reading: providerHealthReading(served), built }) + '\n');
"""


def read_provider_health_in_node(served: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    """providerHealthReading over *served*, and the one-bucket series wire_fixtures.mjs builds."""
    result = subprocess.run(
        [node_path(), '--input-type=module', '-e', _DRIVER, str(_READER_PATH), str(_FIXTURES_PATH)],
        input=json.dumps(served),
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise AssertionError(f'providerHealthReading failed (rc={result.returncode}): {result.stderr}')
    out = json.loads(result.stdout)
    return out['reading'], out['built']
