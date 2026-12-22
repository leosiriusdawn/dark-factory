"""Drives scripts/merge-pytest-n-ab-analysis.py as a subprocess over a runs.db fixture.

Stores are written by shared/src/shared/runs_read/fixture.py::write_runs_db_fixture,
which the read model's contract test holds to the real schema. Rows carry the
producers' payload shapes: config_reload's ``applied.verify_env.new`` and
merge_verify's runner / passed / duration_ms.
"""
from __future__ import annotations

import json
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest
from cli_subprocess_timeout import cli_timeout_from_env
from shared.run_events import EventType
from shared.runs_read.fixture import write_runs_db_fixture

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

_SCRIPT = Path(__file__).resolve().parents[1] / 'merge-pytest-n-ab-analysis.py'
_TIMEOUT = cli_timeout_from_env('MERGE_PYTEST_N_AB_ANALYSIS_CLI_TIMEOUT_SECS')
_KEY = 'PYTEST_XDIST_AUTO_NUM_WORKERS'
_SINCE = '2026-09-01T00:00:00+00:00'


def _at(day: int, hour: int = 12) -> str:
    return datetime(2026, 9, day, hour, tzinfo=UTC).isoformat()


def _reload(day: int, workers: str) -> dict[str, object]:
    return {
        'event_type': EventType.config_reload, 'timestamp': _at(day),
        'data': {'applied': {'verify_env': {'new': {_KEY: workers}}}},
    }


def _verify(day: int, *, runner: str = 'local', passed: bool = True) -> dict[str, object]:
    return {
        'event_type': EventType.merge_verify, 'timestamp': _at(day),
        'data': {'runner': runner, 'passed': passed, 'duration_ms': 600_000, 'attempt': 0},
    }


def _run(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(_SCRIPT), *args, '--no-report'],
        capture_output=True, text=True, timeout=_TIMEOUT,
    )


def test_each_local_verify_lands_in_the_arm_in_force_at_its_timestamp(tmp_path):
    """The reload to 8 is written before the reload to 16 but stamped after it: arms follow time, not id."""
    db = write_runs_db_fixture(tmp_path / 'runs.db', events=[
        _verify(2),
        _reload(5, '8'),
        _reload(3, '16'),
        _verify(4),
        _verify(4),
        _verify(4, runner='laptop'),
        _verify(6),
        _verify(6, passed=False),
    ])

    result = _run('--db', str(db), '--since', _SINCE)

    assert result.returncode == 0, result.stderr
    verdict = json.loads(result.stdout.strip().splitlines()[-1])
    assert {arm: stats['n'] for arm, stats in verdict['per_arm'].items()} == {'pre': 1, '16': 2, '8': 1}


def test_a_missing_db_exits_1_naming_it_and_is_not_created(tmp_path):
    missing = tmp_path / 'absent.db'

    result = _run('--db', str(missing), '--since', _SINCE)

    assert result.returncode == 1, result.stderr
    assert str(missing) in result.stderr
    assert 'Traceback' not in result.stderr
    assert not missing.exists()
