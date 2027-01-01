"""`orchestrator verify-cache status`: per-role modes, registry counts and the kill switch (task 5652); and
`orchestrator verify-cache units status`: each test-unit class's state, counts and pins, and each host's canary
(task 15444)."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import yaml
from _verify_cache_test_units import NOW, build, run, rust_unit
from click.testing import CliRunner

from orchestrator.cli import main
from orchestrator.verify_cache import keys, registry
from orchestrator.verify_cache.status import render_units_status, units_status_json
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import pins, state
from orchestrator.verify_cache.units import store as units
from orchestrator.verify_evidence import UnitTier

_MODULE_KEY = keys.UnitKey.of('module:alpha:test', UnitTier.MODULE, 's', (('spec', 's'), ('tree:alpha', 'a' * 40)))
_TREE_KEY = keys.UnitKey.of('tree', UnitTier.TREE, 'p', (('spec', 'p'), ('tree', 'b' * 40)))


def _config(project: Path, **extra: object) -> Path:
    """A config at the project root, which IS ``tmp_path``.

    conftest's autouse ``_isolate_orch_config`` pins ``ORCH_PROJECT_ROOT`` to
    ``tmp_path`` and env outranks the YAML, so a nested root would be silently
    overridden (test_flake_report.py::TestFlakeLedgerCommand states the same).
    """
    cfg = project / 'dark-factory-orchestrator.yaml'
    cfg.write_text(yaml.dump({'project_root': str(project), **extra}))
    return cfg


def _status(cfg: Path):
    return CliRunner().invoke(main, ['verify-cache', 'status', '--config', str(cfg)])


def _store(project: Path) -> registry.Registry:
    return registry.Registry(registry.registry_db_path(project))


def _recording(module: str, name: str) -> registry.TestRecording:
    test_file = f'{module}/tests/test_{module}.py'
    return registry.TestRecording(
        module=module, nodeid=f'{test_file}::{name}',
        inputs=keys.RecordedInputs(test_file=(test_file, 'f' * 40), conftest_chain=(), reads=(), import_time=()),
        interpreter=None, uv_lock_blob=None, sha='s' * 40, recorded_at=datetime.now(UTC),
    )


class TestVerifyCacheStatus:
    def test_a_project_without_a_registry_reports_a_cold_start_and_creates_nothing(self, tmp_path):
        result = _status(_config(tmp_path))

        assert result.exit_code == 0, result.output
        for shown in ('task=off', 'merge=off', 'tree=0', 'module=0', 'test=0', 'absent', 'policy: enabled'):
            assert shown in result.output, result.output
        assert str(registry.registry_db_path(tmp_path)) in result.output, result.output
        assert not registry.registry_db_path(tmp_path).exists(), result.output
        assert not (tmp_path / 'data').exists(), result.output

    def test_each_role_shows_its_own_mode(self, tmp_path):
        result = _status(_config(tmp_path, verify_cache={'task_mode': 'log'}))

        assert result.exit_code == 0, result.output
        assert 'task=log' in result.output, result.output
        assert 'merge=off' in result.output, result.output

    def test_recorded_greens_are_counted_by_tier(self, tmp_path):
        store = _store(tmp_path)
        for key in (_MODULE_KEY, _TREE_KEY):
            asyncio.run(store.record_green(key, evidence_event_id=7, run_id='r1', sha='abc'))

        result = _status(_config(tmp_path))

        assert result.exit_code == 0, result.output
        for shown in ('tree=1', 'module=1', 'test=0', 'present'):
            assert shown in result.output, result.output

    def test_recordings_are_counted_per_module_in_module_order(self, tmp_path):
        store = _store(tmp_path)
        asyncio.run(store.replace_module_recordings('beta', [_recording('beta', 'test_a')]))
        asyncio.run(store.replace_module_recordings(
            'alpha', [_recording('alpha', 'test_a'), _recording('alpha', 'test_b')],
        ))

        result = _status(_config(tmp_path))

        assert result.exit_code == 0, result.output
        assert 'recordings: 3 (alpha=2 beta=1)' in result.output.splitlines(), result.output

    def test_a_project_without_a_registry_reports_no_recordings_and_creates_nothing(self, tmp_path):
        result = _status(_config(tmp_path))

        assert result.exit_code == 0, result.output
        assert 'recordings: 0' in result.output.splitlines(), result.output
        assert not registry.registry_db_path(tmp_path).exists(), result.output

    def test_a_tripped_kill_switch_shows_until_when_and_why(self, tmp_path):
        until = (datetime.now(UTC) + timedelta(days=1)).replace(microsecond=0)
        state = registry.PolicyState(disabled_until=until, reason='two leaks', streak=2, leaks=('l1', 'l2'))
        asyncio.run(_store(tmp_path).write_policy_state(state))

        result = _status(_config(tmp_path))

        assert result.exit_code == 0, result.output
        for shown in ('DISABLED', until.isoformat(), 'two leaks', 'l1', 'l2'):
            assert shown in result.output, result.output

    def test_a_garbage_registry_is_unreadable_and_claims_no_counts(self, tmp_path):
        db_path = registry.registry_db_path(tmp_path)
        db_path.parent.mkdir(parents=True)
        db_path.write_bytes(b'this is not a sqlite database' * 64)

        result = _status(_config(tmp_path))

        assert result.exit_code == 0, result.output
        assert 'UNREADABLE' in result.output, result.output
        assert 'not a database' in result.output, result.output
        assert 'tree=0' not in result.output, result.output
        assert 'policy:' not in result.output, result.output
        assert 'recordings:' not in result.output, result.output

    def test_a_policy_row_of_the_wrong_type_is_unreadable_not_a_traceback(self, tmp_path):
        asyncio.run(_store(tmp_path).policy_state())
        conn = sqlite3.connect(registry.registry_db_path(tmp_path))
        try:
            with conn:
                conn.execute("INSERT INTO policy_state (id, streak, leaks) VALUES (1, 0, '5')")
        finally:
            conn.close()

        result = _status(_config(tmp_path))

        assert result.exit_code == 0, result.output
        assert 'UNREADABLE' in result.output, result.output
        assert 'policy:' not in result.output, result.output

    def test_no_config_and_no_env_exits_one_with_an_error(self, monkeypatch):
        monkeypatch.delenv('ORCH_CONFIG_PATH', raising=False)

        result = CliRunner().invoke(main, ['verify-cache', 'status'])

        assert result.exit_code == 1, result.output
        assert 'Error:' in result.output, result.output
        assert '--config is required' in result.output, result.output


_PINNED, _UNFILED = rust_unit('beam::cantilever'), rust_unit('beam::plate')


def _pins(now: datetime) -> tuple[pins.Pin, pins.Pin]:
    """A filed pin 2 days and a minute old at *now*, and an unfiled one 3 hours old."""
    filed = pins.Pin(
        subject_kind=pins.PinSubject.TEST_UNIT, subject=_PINNED, unit_class=docs.TestUnitClass.RUST,
        divergence=docs.DivergenceKind.MISSED_INPUT, task=pins.TaskRef('dark_factory', 15451),
        pinned_at=now - timedelta(days=2, minutes=1),
    )
    return filed, dataclasses.replace(filed, subject=_UNFILED, task=None, pinned_at=now - timedelta(hours=3))


def _units_status(cfg: Path, *flags: str):
    return CliRunner().invoke(main, ['verify-cache', 'units', 'status', '--config', str(cfg), *flags])


def _class_line(output: str, unit_class: str) -> str:
    [line] = [line for line in output.splitlines() if line.startswith(f'{unit_class}:')]
    return line


def _record_runs(project: Path, *runs: docs.RecordedRun) -> None:
    asyncio.run(units.TestUnitStore.of(project).record_runs(runs, host='runner-1', evidence_event_id=7, run_id='r'))


class TestUnitsStatus:
    """`orchestrator verify-cache units status` (plans/verify-result-cache-prd-a8-recorded-runs.md leaf A)."""

    def test_an_empty_project_has_nothing_recorded_yet_and_creates_nothing(self, tmp_path):
        result = _units_status(_config(tmp_path))

        assert result.exit_code == 0, result.output
        assert str(registry.registry_db_path(tmp_path)) in result.output, result.output
        for unit_class in docs.TestUnitClass:
            assert _class_line(result.output, unit_class) == f'{unit_class}: log — nothing recorded yet'
        assert not (tmp_path / 'data').exists(), result.output

    def test_json_says_nothing_recorded_yet_for_an_empty_project(self, tmp_path):
        result = _units_status(_config(tmp_path), '--json')

        assert result.exit_code == 0, result.output
        status = json.loads(result.output)
        assert status['nothing_recorded_yet'] is True
        assert status['registry'] == str(registry.registry_db_path(tmp_path))
        assert {name: (entry['state'], entry['nothing_recorded_yet']) for name, entry in status['classes'].items()} \
            == {unit_class.value: ('log', True) for unit_class in docs.TestUnitClass}

    def test_a_class_with_recordings_shows_its_state_and_counts(self, tmp_path):
        now = datetime.now(UTC)
        _record_runs(tmp_path, run(ran_at=now), run(rust_unit('beam::plate'), ran_at=now),
                     run(rust_unit('beam::plate'), ran_at=now - timedelta(hours=1)))
        asyncio.run(units.TestUnitStore.of(tmp_path).record_builds(
            [build(built_at=now)], host='runner-1', evidence_event_id=7, run_id='r'))

        result = _units_status(_config(tmp_path))

        assert result.exit_code == 0, result.output
        line = _class_line(result.output, 'rust')
        assert line.startswith('rust: log;'), line
        assert 'recordings 3 of 2 units, builds 1, pins 0' in line, line
        assert 'nothing recorded yet' not in line, line
        assert _class_line(result.output, 'infra') == 'infra: log — nothing recorded yet'

    def test_json_counts_a_class_with_recordings(self, tmp_path):
        _record_runs(tmp_path, run(ran_at=datetime.now(UTC)))

        status = json.loads(_units_status(_config(tmp_path), '--json').output)

        rust = status['classes']['rust']
        assert (rust['recordings'], rust['units'], rust['builds'], rust['nothing_recorded_yet']) == (1, 1, 0, False)
        assert status['nothing_recorded_yet'] is False

    def test_a_class_with_a_record_and_no_rows_shows_zero_counts_not_nothing_recorded(self, tmp_path):
        since = datetime.now(UTC).replace(microsecond=0) - timedelta(days=2)
        record = state.ClassRecord(
            unit_class=docs.TestUnitClass.INFRA, state=docs.ClassState.ON, state_since=since, period_start=since,
            merge_verifies=11, checks=140, unit_checks={}, missed_inputs=(), returns_to_log=(), filings=(),
            inhibitions=(state.Inhibition(state.InhibitionReason.ECONOMICS, since),),
        )
        asyncio.run(units.TestUnitStore.of(tmp_path).write_class_record(record))

        result = _units_status(_config(tmp_path))

        line = _class_line(result.output, 'infra')
        assert line.startswith(f'infra: on since {since.isoformat()};'), line
        assert 'recordings 0 of 0 units' in line, line
        assert f'clean period since {since.isoformat()}: 11 merge verifies, 140 checks' in line, line
        assert f'inhibited (economics) since {since.isoformat()}' in line, line
        assert 'nothing recorded yet' not in line, line

    def test_each_pin_prints_with_its_task(self, tmp_path):
        for pin in _pins(datetime.now(UTC)):
            asyncio.run(units.TestUnitStore.of(tmp_path).write_pin(pin))

        result = _units_status(_config(tmp_path))

        assert result.exit_code == 0, result.output
        assert 'pins 2' in _class_line(result.output, 'rust'), result.output
        pin_lines = [line for line in result.output.splitlines() if line.startswith('  pin ')]
        assert len(pin_lines) == 2, result.output
        assert pin_lines[0].startswith(f'  pin test_unit {_PINNED}: missed_input, task dark_factory#15451, '), pin_lines
        assert pin_lines[1].startswith(f'  pin test_unit {_UNFILED}: missed_input, not filed, '), pin_lines
        assert all(line.endswith(' old') for line in pin_lines), pin_lines

    def test_each_host_prints_its_canary_and_streak(self, tmp_path):
        failing = datetime.now(UTC).replace(microsecond=0)
        store = units.TestUnitStore.of(tmp_path)
        asyncio.run(store.write_host_record(state.HostRecord('runner-1', failing, None, 0)))
        asyncio.run(store.write_host_record(state.HostRecord('runner-2', None, failing, 2)))

        result = _units_status(_config(tmp_path))

        lines = result.output.splitlines()
        assert f'host runner-1: canary passed {failing.isoformat()}; 0 verifies in a row without the cache' in lines
        assert f'host runner-2: canary FAILING since {failing.isoformat()}; 2 verifies in a row without the cache' \
            in lines

    def test_an_unreadable_registry_claims_no_counts(self, tmp_path):
        db_path = registry.registry_db_path(tmp_path)
        db_path.parent.mkdir(parents=True)
        db_path.write_bytes(b'this is not a sqlite database' * 64)

        text = _units_status(_config(tmp_path))
        status = json.loads(_units_status(_config(tmp_path), '--json').output)

        assert text.exit_code == 0, text.output
        assert 'UNREADABLE' in text.output, text.output
        assert 'nothing recorded yet' not in text.output, text.output
        assert not any(line.startswith('rust:') for line in text.output.splitlines()), text.output
        assert 'not a database' in status['unreadable']
        assert 'classes' not in status


class TestUnitsStatusReport:
    """The units status report at an explicit now, over a store whose clock is that now."""

    def _summary(self, tmp_path: Path) -> units.TestUnitSummary:
        store = units.TestUnitStore(tmp_path / 'verify_cache.db', clock=lambda: NOW)
        for pin in _pins(NOW):
            asyncio.run(store.write_pin(pin))
        return asyncio.run(store.summary())

    def test_each_pin_line_gives_its_age(self, tmp_path):
        lines = render_units_status(self._summary(tmp_path), NOW)

        assert f'  pin test_unit {_PINNED}: missed_input, task dark_factory#15451, 2d old' in lines, lines
        assert f'  pin test_unit {_UNFILED}: missed_input, not filed, 3h old' in lines, lines

    def test_json_gives_each_pins_age_in_seconds(self, tmp_path):
        pins = units_status_json(self._summary(tmp_path), NOW)['classes']['rust']['pins']

        assert [(pin['subject'], pin['age_seconds']) for pin in pins] == [
            (_PINNED, timedelta(days=2, minutes=1).total_seconds()), (_UNFILED, timedelta(hours=3).total_seconds()),
        ]
