"""The root CLI reads the stage-1 report's limits from ``stage1_report_limits``, so importing it never runs the stage1 package's sys.path append.

The probes run in a fresh isolated interpreter, because an in-process check would
see a stage1 package and a sys.path that other tests already changed. Each
child's cwd is an empty tmp dir.
"""

import json
import subprocess
import sys
from pathlib import Path

import pytest
from _orch_helpers import sanitized_probe_env

pytestmark = pytest.mark.medium

MARKER = 'STAGE1_IMPORT_EFFECT='
STAGE1_PACKAGE = 'orchestrator.verify_cache.stage1'


def _probe(snippet: str, cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, '-I', '-c', snippet],
        cwd=cwd,
        env=sanitized_probe_env(),
        capture_output=True,
        text=True,
        check=False,
    )


def _import_effect(target: str, cwd: Path) -> dict:
    result = _probe(
        'import json, sys\n'
        'before = list(sys.path)\n'
        f'import {target}\n'
        'added = [p for p in sys.path if p not in before]\n'
        f'stage1_loaded = {STAGE1_PACKAGE!r} in sys.modules\n'
        'from shared.project_layout import source_checkout\n'
        f'print({MARKER!r} + json.dumps('
        "{'added': added, 'stage1_loaded': stage1_loaded, 'checkout': str(source_checkout())}))\n",
        cwd,
    )
    assert result.returncode == 0, result.stderr
    [line] = [line for line in result.stdout.splitlines() if line.startswith(MARKER)]
    return json.loads(line.removeprefix(MARKER))


def test_importing_the_root_cli_leaves_the_stage1_package_unloaded_and_sys_path_unchanged(tmp_path: Path):
    effect = _import_effect('orchestrator.cli', tmp_path)

    assert effect['stage1_loaded'] is False
    assert effect['added'] == []


def test_importing_the_stage1_report_appends_the_checkout_root_the_cli_must_not(tmp_path: Path):
    effect = _import_effect('orchestrator.verify_cache.stage1_report', tmp_path)

    assert effect['stage1_loaded'] is True
    assert effect['added'] == [effect['checkout']]


def test_importing_the_section_states_leaves_the_stage1_package_unloaded_and_sys_path_unchanged(tmp_path: Path):
    effect = _import_effect('orchestrator.verify_cache.stage1_states', tmp_path)

    assert effect['stage1_loaded'] is False
    assert effect['added'] == []
