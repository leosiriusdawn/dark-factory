"""The offline lane's recording of one class of test units (units/offline_record.py,
plans/verify-result-cache-prd-a8-recorded-runs.md A8.5 "Where recording happens"): what its command is
started with, what it admits and under which event, and what it answers the lane."""
from __future__ import annotations

import os
import sqlite3
import subprocess
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path

import pytest
from _git_fixtures import RepoSeed, build_repo
from _verify_cache_test_units import NOW, run, rust_unit
from _verify_cache_units_sessions import (
    ClientBuilds,
    ended,
    entered,
    first_use,
    leave,
    report,
    unit_report,
    units_access,
)
from shared.lane_probe import NO_VERDICT_EXIT_STATUS

from orchestrator.config import OrchestratorConfig, VerifyCacheConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.pytest_temp_root import PYTEST_ADDOPTS_ENV, PYTEST_TEMP_ROOT_ENV
from orchestrator.verify import PER_LEG_VARIABLES
from orchestrator.verify_cache.modes import TestUnitSwitch
from orchestrator.verify_cache.registry import PolicyState
from orchestrator.verify_cache.units import dispatch, journal, offline_record
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units.offline_record import OfflineRecording, RecordOutcome
from orchestrator.verify_cache.units.store import AdmissionBusy, TestUnitStore

pytestmark = pytest.mark.medium

INFRA = docs.TestUnitClass.INFRA
_RUN_ID = 'offline-run'
_SCRIPT, _OTHER = 'scripts/check.sh', 'scripts/other.sh'
_COMMAND = 'python3 infra.py scripts/check.sh'
_TIME_LIMIT = 300.0
_LISTED = VerifyCacheConfig(units_infra=TestUnitSwitch.AUTO, units_offline_recording=(INFRA,))
_VERIFY_ENV = {'CARGO_TARGET_DIR': '/work/target'}


def _ran(unit: str = _SCRIPT, **changes) -> docs.TestUnitReport:
    return unit_report(unit, unit_class=INFRA, **changes)


_RECORDED = report(units=(_ran(),), recordings=(run(_SCRIPT, unit_class=INFRA),))
_REPLAYED = report(units=(_ran(decision=docs.TestUnitDecision.REPLAY, cites=docs.Citation(1, 1)),))


@dataclass
class _Command:
    """The project's command as its runner sees it: it leaves *left* in the session directory its
    environment names, or never uses it, and ends with *exit_status*."""

    left: docs.SessionReport | None = _RECORDED
    records: tuple[journal.Record, ...] = (first_use(), entered(), ended())
    exit_status: int = 0
    timed_out: bool = False
    env: dict[str, str] = field(default_factory=dict)
    started: list[tuple[str, Path, float]] = field(default_factory=list)
    log_path: Path | None = None
    session: docs.Session | None = None

    async def __call__(
        self, cmd: str, cwd: Path, timeout: float, *, env: dict[str, str], log_path: Path,
    ) -> tuple[int, str, bool]:
        self.started.append((cmd, cwd, timeout))
        self.env, self.log_path = env, log_path
        session_dir = Path(env[docs.SESSION_VARIABLE])
        self.session = docs.load_session((session_dir / journal.SESSION_FILE).read_bytes())
        leave(session_dir, *self.records, report=self.left)
        return self.exit_status, '', self.timed_out


@dataclass
class _Scene:
    """A project's landed head in *tree*, and the dispatcher's access and event store beside it."""

    tree: Path
    head: str
    access: dispatch.TestUnitsAccess
    events: EventStore
    runs_db: Path
    command: _Command = field(default_factory=_Command)
    cache: VerifyCacheConfig = field(default_factory=lambda: _LISTED)

    async def record(self) -> RecordOutcome:
        config = OrchestratorConfig(project_root=self.tree, verify_cache=self.cache, verify_env=_VERIFY_ENV)
        what = OfflineRecording(self.tree, INFRA, _COMMAND, _TIME_LIMIT, self.access.sessions_root / 'offline-infra.log')
        return await offline_record.record_offline(what, config, self.access, self.events, run_command=self.command)

    def rows(self) -> list[dict]:
        return self.events.fetch_events_by_type(EventType.test_unit_recording)

    async def stored(self, unit: str = _SCRIPT):
        return (await self.access.store.recordings([unit])).get(unit, ())


@pytest.fixture
def scene(tmp_path: Path) -> _Scene:
    tree = tmp_path / 'lane-tree'
    build_repo(tree, RepoSeed(files=(('README', 'the landed head\n'),), message='landed'))
    head = subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=tree, capture_output=True, text=True, check=True).stdout.strip()
    runs_db = tmp_path / 'runs.db'
    return _Scene(tree, head, units_access(tmp_path), EventStore(runs_db, run_id=_RUN_ID), runs_db)


class TestTheCommand:
    @pytest.mark.asyncio
    async def test_starts_in_the_tree_as_a_merge_verifys_does_with_the_session_laid_on(self, scene, tmp_path, monkeypatch):
        venv = tmp_path / 'venv'
        (venv / 'bin').mkdir(parents=True)
        (venv / 'pyvenv.cfg').write_text('')
        monkeypatch.setenv('PATH', os.pathsep.join([str(venv / 'bin'), '/usr/bin', '/bin']))

        await scene.record()

        env = scene.command.env
        assert scene.command.started == [(_COMMAND, scene.tree, _TIME_LIMIT)]
        assert env['DF_VERIFY_ROLE'] == 'merge'
        assert env['CARGO_TARGET_DIR'] == '/work/target'
        assert env['PATH'] == os.pathsep.join(['/usr/bin', '/bin'])
        assert env[docs.ON_VARIABLE] == 'infra' and docs.CLIENT_VARIABLE in env
        assert {PYTEST_TEMP_ROOT_ENV, PYTEST_ADDOPTS_ENV} <= env.keys()
        assert 'DF_VERIFY_CACHE' not in env

    @pytest.mark.asyncio
    async def test_its_session_names_the_variables_a_verifys_leg_does_and_ends_with_its_time_limit(self, scene):
        await scene.record()

        assert scene.command.session is not None
        assert scene.command.session.dispatcher_variables == PER_LEG_VARIABLES
        assert scene.command.session.command_ends_at == NOW + timedelta(seconds=_TIME_LIMIT)

    @pytest.mark.asyncio
    async def test_writes_its_output_outside_the_tree(self, scene):
        await scene.record()

        assert scene.command.log_path is not None and not scene.command.log_path.is_relative_to(scene.tree)
        assert scene.command.log_path.parent.is_dir()


class TestWhatItRecords:
    @pytest.mark.asyncio
    async def test_one_event_says_what_ran_and_the_recordings_cite_it(self, scene):
        assert await scene.record() is RecordOutcome.RECORDED

        [row] = scene.rows()
        data = row['data']
        assert (data['unit_class'], data['head_sha'], data['exit_status'], data['stopped']) == ('infra', scene.head, 0, False)
        assert (data['test_unit']['recordings'], data['test_unit']['saved_cpu_seconds']) == (1, 0.0)
        [recording] = await scene.stored()
        assert (recording.evidence_event_id, recording.run_id) == (row['id'], _RUN_ID)

    @pytest.mark.asyncio
    async def test_a_command_whose_units_all_replayed_has_recorded(self, scene):
        scene.command.left = _REPLAYED
        scene.command.records = (first_use(),)

        assert await scene.record() is RecordOutcome.RECORDED

    @pytest.mark.asyncio
    async def test_a_failed_unit_beside_a_recorded_one_changes_nothing(self, scene, capsys):
        scene.command = _Command(
            left=report(
                units=(_ran(), _ran(_OTHER, ended=docs.TestUnitEnding.FAILED)),
                recordings=(run(_SCRIPT, unit_class=INFRA),), not_recorded={docs.NotRecordedReason.FAILED: 1}),
            records=(first_use(), entered(), ended(exit_code=1)), exit_status=1)

        assert await scene.record() is RecordOutcome.RECORDED
        assert len(await scene.stored()) == 1
        out = capsys.readouterr().out
        assert '1 failed' in out and 'not recorded: failed 1' in out

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('units', 'not_recorded'), [
        ((_ran(ended=docs.TestUnitEnding.FAILED),), {docs.NotRecordedReason.FAILED: 1}),
        ((_ran(), _ran(_OTHER, ended=docs.TestUnitEnding.FAILED)),
         {docs.NotRecordedReason.NEVER_TRACE: 1, docs.NotRecordedReason.FAILED: 1}),
    ], ids=['every unit failed', 'the one that passed is never traced'])
    async def test_what_was_not_to_be_recorded_changes_nothing(self, scene, units, not_recorded):
        scene.command = _Command(
            left=report(units=units, not_recorded=not_recorded),
            records=(first_use(), entered(), ended(exit_code=1)), exit_status=1)

        assert await scene.record() is RecordOutcome.RECORDED
        assert len(scene.rows()) == 1

    @pytest.mark.asyncio
    async def test_a_unit_that_could_not_be_recorded_beside_one_that_replayed_is_only_said(self, scene, capsys):
        scene.command.left = report(
            units=(*_REPLAYED.units, _ran(_OTHER)), not_recorded={docs.NotRecordedReason.WROTE_OUTSIDE: 1})

        assert await scene.record() is RecordOutcome.RECORDED
        assert 'not recorded: wrote_outside 1' in capsys.readouterr().out


class TestNothingToDo:
    @staticmethod
    async def _nothing(scene: _Scene, capsys: pytest.CaptureFixture[str], why: str) -> None:
        assert await scene.record() is RecordOutcome.NOTHING_TO_DO
        assert scene.command.started == []
        assert scene.rows() == []
        assert why in capsys.readouterr().out

    @pytest.mark.asyncio
    async def test_when_the_class_is_not_allowed(self, scene, capsys):
        scene.cache = VerifyCacheConfig(units_offline_recording=(INFRA,))
        await self._nothing(scene, capsys, 'units_infra')

    @pytest.mark.asyncio
    async def test_when_the_configuration_does_not_list_the_class(self, scene, capsys):
        scene.cache = VerifyCacheConfig(units_infra=TestUnitSwitch.AUTO)
        await self._nothing(scene, capsys, 'units_offline_recording')

    @pytest.mark.asyncio
    async def test_when_the_environment_forces_the_cache_off(self, scene, capsys, monkeypatch):
        monkeypatch.setenv('DF_VERIFY_CACHE', 'off')
        await self._nothing(scene, capsys, 'forced_off')

    @pytest.mark.asyncio
    async def test_while_the_kill_switch_is_live(self, scene, capsys):
        await scene.access.registry.write_policy_state(PolicyState(
            disabled_until=NOW + timedelta(hours=1), reason='two leaks', streak=2, leaks=('l1', 'l2')))
        await self._nothing(scene, capsys, 'two leaks')


def _unrecorded(not_recorded: dict[docs.NotRecordedReason, int], *units: docs.TestUnitReport) -> _Command:
    return _Command(left=report(units=units or (_ran(),), not_recorded=not_recorded))


_COULD_NOT: dict[str, tuple[Callable[[], _Command], str]] = {
    'never used the session': (lambda: _Command(left=None, records=()), 'never used'),
    'left no report': (lambda: _Command(left=None), 'no_report'),
    'was stopped at its time limit': (lambda: _Command(timed_out=True, exit_status=-9), 'time limit'),
    'named no unit of the class': (
        lambda: _Command(left=report(units=(unit_report(rust_unit('beam::cantilever')),))), 'no infra unit'),
    'exited non-zero though no unit failed': (lambda: _Command(exit_status=3), 'exited 3'),
    'ran units without a tracer': (
        lambda: _Command(left=report(units=(_ran(),), not_recorded={docs.NotRecordedReason.UNTRACED: 1})), 'tracer'),
    'had a canary that failed': (
        lambda: _Command(left=report(units=(_ran(),), canary=docs.CanaryState.FAILED)), 'canary'),
    'left no trace that could be read': (
        lambda: _unrecorded({docs.NotRecordedReason.UNREADABLE_TRACE: 1}),
        'none of the 1 infra units that passed was recorded (not recorded: unreadable_trace 1)'),
    'left units whose files the collector could not read': (
        lambda: _unrecorded({docs.NotRecordedReason.FAULT: 2}, _ran(), _ran(_OTHER)),
        'none of the 2 infra units that passed was recorded (not recorded: fault 2)'),
    'had one unit fail and none of the others recorded': (
        lambda: _unrecorded(
            {docs.NotRecordedReason.FAILED: 1, docs.NotRecordedReason.LIVE: 1},
            _ran(), _ran(_OTHER, ended=docs.TestUnitEnding.FAILED)),
        'none of the 1 infra units that passed was recorded (not recorded: failed 1, live 1)'),
}


class TestItFailed:
    @pytest.mark.asyncio
    async def test_when_no_client_could_be_built_and_the_command_is_not_started(self, scene, tmp_path, capsys):
        scene.access = units_access(tmp_path, build_client=ClientBuilds(dispatch.NoClient('no cc')))

        assert await scene.record() is RecordOutcome.FAILED
        assert scene.command.started == []
        assert 'no cc' in capsys.readouterr().out

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('command', 'why'), _COULD_NOT.values(), ids=_COULD_NOT)
    async def test_when_the_command(self, scene, capsys, command, why):
        scene.command = command()

        assert await scene.record() is RecordOutcome.FAILED
        assert why in capsys.readouterr().out
        assert len(scene.rows()) == 1

    @pytest.mark.asyncio
    async def test_when_the_event_could_not_be_written_and_nothing_is_admitted(self, scene, capsys):
        with sqlite3.connect(scene.runs_db) as conn:
            conn.execute('DROP TABLE events')

        assert await scene.record() is RecordOutcome.FAILED
        assert await scene.stored() == ()
        assert 'event' in capsys.readouterr().out

    @pytest.mark.asyncio
    async def test_when_the_admission_raised(self, scene, tmp_path, capsys):
        scene.access = units_access(tmp_path, admission_wait_seconds=0)

        async with TestUnitStore(scene.access.store.path).admitting():
            assert await scene.record() is RecordOutcome.FAILED

        assert AdmissionBusy.__name__ in capsys.readouterr().out
        assert await scene.stored() == ()


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_status', [0, 3])
async def test_every_line_is_a_comment_that_names_no_test(scene, capsys, exit_status):
    named = rust_unit('beam::cantilever')
    fault = journal.Fault(None, f'{named} could not be read')
    scene.command = _Command(records=(first_use(), fault, entered(), ended()), exit_status=exit_status)

    await scene.record()

    lines = capsys.readouterr().out.splitlines()
    assert lines and all(line.startswith('# ') for line in lines)
    assert not any('::' in line for line in lines)


@pytest.mark.parametrize(('outcome', 'lane_reads_it', 'status'), [
    (RecordOutcome.RECORDED, True, 0), (RecordOutcome.RECORDED, False, 0),
    (RecordOutcome.FAILED, True, 1), (RecordOutcome.FAILED, False, 1),
    (RecordOutcome.NOTHING_TO_DO, True, NO_VERDICT_EXIT_STATUS), (RecordOutcome.NOTHING_TO_DO, False, 0),
])
def test_the_exit_status_of_an_outcome(outcome, lane_reads_it, status):
    assert offline_record.exit_status(outcome, lane_reads_no_verdict=lane_reads_it) == status
