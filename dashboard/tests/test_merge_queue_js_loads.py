"""merge_queue.js, loaded as the browser loads it, exports its readers.

dashboard/src/dashboard/static/redux/merge_queue.js is a classic script: it
assigns ``window.DF_MERGE_QUEUE`` from the ``MERGE_QUEUE_API`` object at its
foot. tabs.jsx, app.jsx and shell.jsx destructure ``DF_MERGE_QUEUE`` at top
level, so a script that throws before that assignment (a name the API lists
but the module no longer defines) leaves it unassigned and blanks the whole
redux dashboard, not only the Merge Queue tab.

This file loads every classic script index.html loads, in document order,
into one window shim (``js/_boundary_client.mjs::loadClient``) and reads the
export table. The readers' behaviour is covered by the per-module node suites,
``js/merge_queue.test.mjs`` and ``js/classic_script_scope.test.mjs``.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest
from _dashboard_helpers import node_path

pytestmark = pytest.mark.large

_BOUNDARY_CLIENT = Path(__file__).parent / 'js' / '_boundary_client.mjs'

_EXPORT_TYPES_DRIVER = (
    f'import {{ loadClient }} from {json.dumps(_BOUNDARY_CLIENT.as_uri())};\n'
    'const { window } = loadClient();\n'
    'process.stdout.write(JSON.stringify(Object.fromEntries(\n'
    '  Object.entries(window.DF_MERGE_QUEUE || {}).map(([k, v]) => [k, typeof v]),\n'
    ')));\n'
)

# The Deep chains card's readers (tabs.jsx::MergeTab).
_DEEP_CHAINS_READERS = (
    'projectChains',
    'deepFailRateText',
    'itemsPerDeepVerifyText',
    'singleVerifyPassText',
    'chainLengthRows',
    'deepChainsCaption',
)


@pytest.mark.defect('review:10621:b082af8d0ecc')
def test_merge_queue_js_loads_with_index_html_and_exports_the_deep_chains_readers() -> None:
    result = subprocess.run(
        [node_path(), '--input-type=module', '-e', _EXPORT_TYPES_DRIVER],
        capture_output=True,
        text=True,
        check=False,
        timeout=120,
    )
    assert result.returncode == 0, (
        f'loading index.html\'s classic scripts exited {result.returncode}:\n{result.stderr}'
    )
    exports = json.loads(result.stdout)
    for name in _DEEP_CHAINS_READERS:
        assert exports.get(name) == 'function', (
            f'DF_MERGE_QUEUE.{name} is {exports.get(name)!r}, not a function: {exports}'
        )
    not_functions = {name: kind for name, kind in exports.items() if kind != 'function'}
    assert not not_functions, f'merge_queue.js exports functions only: {not_functions}'
