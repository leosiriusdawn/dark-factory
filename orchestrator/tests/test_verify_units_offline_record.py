"""A class of test units that only the offline lane records, end to end
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.5, A8.8 row 29): merge verifies of the fixture project
run its scripts untraced, the lane's own runner runs `orchestrator verify-cache units record` on a worktree
of the landed head, and the next verify would replay what that recorded, still tracing nothing.

A recording holds in the verify only while both start a unit alike, so this also pins that the command's
units get the environment, the limits and the start directory a merge verify's do.
"""
from __future__ import annotations

import contextlib
import json
import os
import shlex
import sqlite3
import sys
from collections.abc import Mapping
from pathlib import Path
from types import MappingProxyType

import pytest
import yaml
from _git_checkouts import git
from _verify_cache_units_sessions import class_record
from _verify_units_fixture_dispatcher import FixtureDispatcher
from shared.project_layout import runs_db

from orchestrator.config import LaneCommand, VerifyCacheConfig
from orchestrator.event_store import EventType
from orchestrator.offline_lane_records import Leg, Phase, RunRecord, RunRecordStore
from orchestrator.offline_lane_runs import command_runner
from orchestrator.verify_cache.audit_run import gate_path
from orchestrator.verify_cache.modes import TestUnitSwitch
from orchestrator.verify_cache.units import documents as docs

pytestmark = [pytest.mark.host, pytest.mark.asyncio]

INFRA = docs.TestUnitClass.INFRA
_SCRIPTS = ('scripts/reads_tracked.sh', 'scripts/lists_and_probes.sh')
_FAILS = 'scripts/fails.sh'
_LANE = 'units-record-infra'
_RECORDED_OFFLINE = VerifyCacheConfig(units_infra=TestUnitSwitch.AUTO, units_offline_recording=(INFRA,))
_LANE_RUN_SECONDS = 600.0
_CONFIG = 'dark-factory-orchestrator.yaml'
_NOTHING: Mapping[str, str] = MappingProxyType({})


class _Project:
    """The fixture project, its merge verifies, and the offline lane that records *scripts* on its head."""

    def __init__(self, base: Path, scripts: tuple[str, ...], added: Mapping[str, str] = _NOTHING) -> None:
        self.command = shlex.join(['python3', 'infra.py', *scripts])
        self.dispatcher = FixtureDispatcher(
            base, added, role='merge', command=self.command, verify_cache=_RECORDED_OFFLINE, project_root=base / 'fixture')
        self.checkout = self.dispatcher.checkout
        self.lane_tree = base / 'lane'
        git('worktree', 'add', '--detach', str(self.lane_tree), 'HEAD', cwd=self.checkout)
        self._config = base / _CONFIG
        self._config.write_text(yaml.dump({
            'project_root': str(self.lane_tree), 'verify_env': self.dispatcher.verify_env,
            'verify_cache': {'units_infra': 'auto', 'units_offline_recording': ['infra']},
        }))
        self._runs = RunRecordStore(base / 'lane-records')

    async def verify(self) -> dict:
        """The ``test_unit`` field of one merge verify, which passed and is admitted."""
        result = await self.dispatcher.verify()
        assert result.passed, result.summary
        _, fields = await self.dispatcher.recorded(result)
        return fields

    async def record(self) -> RunRecord:
        """The lane's record of one detect run of the recording command."""
        entry = Path(sys.executable).with_name('orchestrator')
        lane_command = LaneCommand(
            name=_LANE, names_tests=False,
            command=f'{shlex.join([str(entry), "verify-cache", "units", "record", "--class", "infra", "--config", str(self._config)])}'
                    f' -- {self.command}')
        self._runs.allocate_pass(_LANE, Leg.GENERIC, self.dispatcher.tip)
        await command_runner(self._runs, lambda: _LANE_RUN_SECONDS)(lane_command, self.lane_tree, self.dispatcher.tip)
        detect = self._runs.last_record(_LANE, Phase.DETECT)
        assert detect is not None
        return detect

    def rows(self) -> list[dict]:
        """What each recording's event says, oldest first, and its id, whichever run wrote it."""
        with contextlib.closing(sqlite3.connect(runs_db(self.checkout))) as conn:
            found = conn.execute(
                'SELECT id, data FROM events WHERE event_type = ? ORDER BY id', (EventType.test_unit_recording.value,))
            return [{'id': event_id, 'data': json.loads(data)} for event_id, data in found]

    async def citing(self, *units: str) -> dict[str, list[int]]:
        """The events the live recordings of each of *units* cite."""
        stored = await self.dispatcher.units.store.recordings(units)
        return {unit: [recording.evidence_event_id for recording in recordings] for unit, recordings in stored.items()}


@pytest.fixture
def _started_alike(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """One PATH and one config file for the verify in this process and the command the lane starts: the config
    lays its verify_env on both, and this suite's conftest names dark-factory's own."""
    monkeypatch.setenv('PATH', gate_path(os.environ['PATH']))
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(tmp_path / _CONFIG))
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(tmp_path / 'lane'))


@pytest.mark.usefixtures('_started_alike')
async def test_row_29_a_verify_would_replay_what_only_the_offline_lane_recorded_and_traces_nothing(tmp_path: Path) -> None:
    project = _Project(tmp_path, _SCRIPTS)

    first = await project.verify()
    assert first['ran_because'] == {docs.DecisionReason.NO_RECORDING.value: 2}, first
    assert (first['not_recorded'], first['recordings'], first['tracer_cpu_seconds']) == ({'offline': 2}, 0, 0), first

    lane_run = await project.record()
    assert lane_run.returncode == 0, Path(lane_run.output_path).read_text()
    [row] = project.rows()
    assert row['data']['test_unit']['recordings'] == 2, row
    assert await project.citing(*_SCRIPTS) == {script: [row['id']] for script in _SCRIPTS}

    second = await project.verify()
    assert second['would_replay'] == 2, second
    assert (second['not_recorded'], second['tracer_cpu_seconds']) == ({'offline': 2}, 0), second

    again = await project.record()
    assert again.returncode == 0, Path(again.output_path).read_text()
    replayed = project.rows()[-1]['data']['test_unit']
    assert (replayed['replayed'], replayed['ran'], replayed['recordings']) == (2, 0, 0), replayed

    await project.dispatcher.units.store.write_class_record(class_record(INFRA, docs.ClassState.ON))
    third = await project.verify()
    assert (third['replayed'], third['no_verdict']) == (2, None), third


@pytest.mark.usefixtures('_started_alike')
async def test_a_script_that_fails_is_not_recorded_and_is_no_failure_of_the_lanes_command(tmp_path: Path) -> None:
    project = _Project(tmp_path, (*_SCRIPTS, _FAILS), {_FAILS: 'echo "FAILED tests/t.py::test_a"\nexit 3\n'})

    lane_run = await project.record()

    assert (lane_run.returncode, lane_run.failures) == (0, ()), Path(lane_run.output_path).read_text()
    [row] = project.rows()
    assert row['data']['exit_status'] == 1
    assert await project.citing(*_SCRIPTS, _FAILS) == {script: [row['id']] for script in _SCRIPTS}
