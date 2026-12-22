"""A process that imports only the SQLite task backend validates every typed metadata slice (fk-f528087f44c7).

``-I`` isolates the child's import closure from whatever this pytest process
loaded. Before ``shared.task_metadata.SLICES`` (task 9240), slices were
registered as an import side effect, and that child's registry lacked
``delivered_checks`` and ``deploy_state``: a malformed check was written
unvalidated, and a well-formed deploy slice drew an ``unknown_key`` warning.
"""

from __future__ import annotations

import json
import sys

import pytest
from shared.testing_own_time import run_on_own_time

pytestmark = pytest.mark.medium

_IMPORT_PROBE_BUDGET_S = 120.0

_PROBE = '''
import json
import fused_memory.backends.sqlite_task_backend
from pydantic import ValidationError
from shared.task_metadata import parse_metadata

try:
    parse_metadata(
        {'delivered_checks': [{'name': 'c', 'kind': 'grep'}]}, direction='write', enforce=True
    )
    raised = False
except ValidationError:
    raised = True
_, warnings = parse_metadata({'deploy_state': {'phase': 'ran'}}, direction='write')
print(json.dumps({'raised': raised, 'warnings': [[w.field, w.code] for w in warnings]}))
'''


def test_a_backend_only_process_validates_delivered_checks_and_deploy_state() -> None:
    result = run_on_own_time([sys.executable, '-I', '-c', _PROBE], budget=_IMPORT_PROBE_BUDGET_S)
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout.strip().splitlines()[-1])
    assert report == {'raised': True, 'warnings': []}
