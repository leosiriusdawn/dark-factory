"""A unit's restart-drain request, written as the sweep writes it, for harness-level tests.

``scripts/restart-all-orchestrators.sh --drain`` asks a unit to drain by
writing ``<fleet_dir>/<unit>.drain.json``. The :func:`fleet_dir` fixture points
the unit at a scratch fleet dir and names it through the environment exactly as
systemd does; :func:`request_drain` writes the request there and
:func:`withdraw_drain` removes it. Both write at
``orchestrator.fleet_drain.drain_request_path``, the reader's own path.

Import the fixture as ``from _fleet_drain_fixtures import fleet_dir as
fleet_dir``. This module imports no ``orchestrator.merge_lane`` module, so a
test importing it stays out of the merge-lane ratchet's private-reads count
(``scripts/merge_lane_cluster.py::test_file_measures``).
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

import pytest

from orchestrator.fleet_drain import drain_request_path

UNIT = 'orchestrator-dark-factory.service'
INVOCATION = 'caaef715c93445dbb0c1cc608a9f4ef8'


@pytest.fixture
def fleet_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A scratch fleet dir, with this unit's ``ORCH_UNIT`` and ``INVOCATION_ID`` set."""
    fleet = tmp_path / 'fleet'
    fleet.mkdir()
    monkeypatch.setenv('ORCH_FLEET_DIR', str(fleet))
    monkeypatch.setenv('ORCH_UNIT', UNIT)
    monkeypatch.setenv('INVOCATION_ID', INVOCATION)
    return fleet


def request_drain(fleet_dir: Path, *, invocation_id: str = INVOCATION) -> int:
    """Write this unit's drain request from a sweep that is this process; its requested_ts.

    *invocation_id* is the incarnation the request targets; a request naming
    another one is refused.
    """
    requested_ts = int(time.time())
    drain_request_path(fleet_dir, UNIT).write_text(json.dumps({
        'unit': UNIT, 'invocation_id': invocation_id,
        'sweep_pid': os.getpid(), 'requested_ts': requested_ts,
    }))
    return requested_ts


def withdraw_drain(fleet_dir: Path) -> None:
    """Remove this unit's drain request, as the sweep does when it finishes."""
    drain_request_path(fleet_dir, UNIT).unlink()
