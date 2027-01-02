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

import pytest
import yaml
from _verify_cache_test_units import NOW, build, run, rust_unit
from _verify_cache_units_sessions import class_record, report, reported, unit_report, verify_record
from click.testing import CliRunner

from orchestrator.cli import main
from orchestrator.verify_cache import keys, registry
from orchestrator.verify_cache.status import render_units_status, units_status_json
from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import pins, state
from orchestrator.verify_cache.units import store as units
from orchestrator.verify_cache.units.parts import ObservationKind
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
            inhibitions=tuple(state.Inhibition(reason, since) for reason in state.InhibitionReason),
        )
        asyncio.run(units.TestUnitStore.of(tmp_path).write_class_record(record))

        result = _units_status(_config(tmp_path))

        line = _class_line(result.output, 'infra')
        assert line.startswith(f'infra: on since {since.isoformat()};'), line
        assert 'recordings 0 of 0 units' in line, line
        assert f'clean period since {since.isoformat()}: 11 merge verifies, 140 checks' in line, line
        for reason in state.InhibitionReason:
            assert f'inhibited ({reason}) since {since.isoformat()}' in line, line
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
        asyncio.run(store.write_host_record(state.HostRecord('runner-1', canary_passed_at=failing, verified_at=failing)))
        asyncio.run(store.write_host_record(state.HostRecord('runner-2', canary_failing_since=failing, unusable_streak=2)))

        result = _units_status(_config(tmp_path))

        lines = result.output.splitlines()
        assert f'host runner-1: canary passed {failing.isoformat()}; 0 verifies in a row without the cache; ' \
            f'last verified {failing.isoformat()}' in lines
        assert f'host runner-2: canary FAILING since {failing.isoformat()}; 2 verifies in a row without the cache; ' \
            'never verified' in lines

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


class TestTheConditionsOfTurningOn:
    """The very list the switch is decided by (state.conditions), printed and as JSON."""

    def _summary(self, tmp_path: Path, state_: docs.ClassState) -> units.TestUnitSummary:
        """rust with a period of two days and 3 merge verifies, seen held by event 7 on a host that passes its canary."""
        store = units.TestUnitStore(tmp_path / 'verify_cache.db', clock=lambda: NOW)
        held = unit_report(_PINNED, decision=docs.TestUnitDecision.WOULD_REPLAY, cites=docs.Citation(1, 1))
        asyncio.run(store.write_class_record(dataclasses.replace(
            class_record(docs.TestUnitClass.RUST, state_), period_start=NOW - timedelta(days=2), merge_verifies=2)))
        asyncio.run(store.write_host_record(state.HostRecord('runner-1', canary_passed_at=NOW, verified_at=NOW)))
        asyncio.run(store.count_verify(verify_record(reported(report(units=(held,)))), evidence_event_id=7))
        return asyncio.run(store.summary())

    @pytest.mark.parametrize('state_', list(docs.ClassState))
    def test_each_prints_under_its_class_met_or_not_with_its_figure(self, tmp_path, state_):
        lines = render_units_status(self._summary(tmp_path, state_), NOW)

        at = lines.index(_class_line('\n'.join(lines), 'rust'))
        conditions = lines[at + 1:at + 1 + len(state.Condition)]
        assert [line.split(':')[0] for line in conditions] == [f'  {condition}' for condition in state.Condition]
        said = dict(line.strip().split(': ', 1) for line in conditions)
        assert said['clean_period'].startswith('met, ') and (NOW - timedelta(days=2)).isoformat() in said['clean_period']
        assert said['merge_verifies'].startswith('not met, 3 merge verifies')
        assert said['checks'].startswith('not met, 1 held recordings')
        assert said['canary'].startswith('met, ') and 'runner-1' in said['canary']
        economics, next_class = lines[at + 1 + len(state.Condition):at + 3 + len(state.Condition)]
        assert economics.startswith('  economics: ')
        assert next_class == 'infra: log — nothing recorded yet'

    def test_json_gives_each_as_an_object_with_the_classes_sightings_and_the_hosts_instants(self, tmp_path):
        summary = self._summary(tmp_path, docs.ClassState.LOG)

        status = units_status_json(summary, NOW)

        rust = status['classes']['rust']
        assert [entry['condition'] for entry in rust['conditions']] == [condition.value for condition in state.Condition]
        [checks] = [entry for entry in rust['conditions'] if entry['condition'] == 'checks']
        assert checks['met'] is False and '1000 wanted' in checks['detail']
        assert rust['sightings'] == [
            {'host': 'runner-1', 'kind': 'held', 'evidence_event_id': 7, 'at': NOW.isoformat()}]
        assert (rust['record']['unit_checks'], rust['record']['inhibitions']) == ({}, [])
        assert status['classes']['infra']['conditions'] == []
        [host] = status['hosts']
        assert (host['verified_at'], host['merge_verified_at'], host['canary_failed_at']) == (NOW.isoformat(), None, None)


async def _four_days_of(store_path: Path, now: datetime, unit: docs.TestUnitReport) -> None:
    """rust had a verify of *unit* alone on each of the four days to *now*, and was decided after each."""
    for ago in (3, 2, 1, 0):
        at = now - timedelta(days=ago)
        store = units.TestUnitStore(store_path, clock=lambda at=at: at)
        await store.count_verify(verify_record(reported(report(units=(unit,)))), evidence_event_id=7)
        await store.decide_states({docs.TestUnitClass.RUST})


class TestWhatAClassCostAndSaved:
    """A8 leaf H1's signal: each class's cost and saving over the last seven days, and the inhibition."""

    _COSTS = unit_report(_PINNED, tracer_cpu_seconds=2.0)
    _LIBRARY = docs.Unheld(ObservationKind.FILE, '/usr/lib/libc.so.6')

    @staticmethod
    def _economics_line(lines: list[str]) -> str:
        [line] = [line for line in lines if line.startswith('  economics: ')]
        return line

    def test_a_class_that_does_not_pay_prints_its_figures_and_that_it_is_inhibited(self, tmp_path):
        asyncio.run(_four_days_of(registry.registry_db_path(tmp_path), datetime.now(UTC), self._COSTS))

        result = _units_status(_config(tmp_path))

        assert result.exit_code == 0, result.output
        line = self._economics_line(result.output.splitlines())
        assert line.startswith('  economics: does not pay, cost 8.0 s and saving 0.0 s'), line
        assert '4 of the last 7 days' in line, line
        assert 'inhibited (economics) since' in _class_line(result.output, 'rust'), result.output

    def test_a_cost_that_was_never_measured_does_not_read_as_a_measured_zero(self, tmp_path):
        store_path = tmp_path / 'verify_cache.db'
        asyncio.run(_four_days_of(store_path, NOW, unit_report(_PINNED, tracer_cpu_seconds=None)))
        summary = asyncio.run(units.TestUnitStore(store_path, clock=lambda: NOW).summary())

        line = self._economics_line(render_units_status(summary, NOW))

        assert 'cost 0.0 s' in line and 'tracer CPU unknown for 4 of its runs' in line, line
        economics = units_status_json(summary, NOW)['classes']['rust']['economics']
        assert economics['tracer_cpu_unknown'] == 4
        assert [day['tracer_cpu_unknown'] for day in economics['days']] == [1, 1, 1, 1]

    def test_days_left_out_are_named_and_may_leave_too_few(self, tmp_path):
        missed = unit_report(_PINNED, unheld=self._LIBRARY)
        store_path = tmp_path / 'verify_cache.db'
        asyncio.run(_four_days_of(store_path, NOW - timedelta(days=1), self._COSTS))
        store = units.TestUnitStore(store_path, clock=lambda: NOW)
        asyncio.run(store.count_verify(verify_record(reported(report(units=(missed,)))), evidence_event_id=8))

        assert self._economics_line(render_units_status(asyncio.run(store.summary()), NOW)).endswith(
            f'left out for a toolchain or host change: {NOW.date().isoformat()}')
        later = NOW + timedelta(days=4)
        assert '  economics: not enough days, ' in self._economics_line(
            render_units_status(asyncio.run(store.summary()), later))

    def test_a_class_no_verify_of_the_week_ran_claims_no_figure(self, tmp_path):
        store = units.TestUnitStore(tmp_path / 'verify_cache.db', clock=lambda: NOW)
        asyncio.run(store.write_class_record(class_record(docs.TestUnitClass.RUST, docs.ClassState.LOG)))

        line = self._economics_line(render_units_status(asyncio.run(store.summary()), NOW))

        assert line.startswith('  economics: not enough days, no verify') and '0.0' not in line, line

    def test_json_gives_the_verdict_the_sums_and_each_day(self, tmp_path):
        store_path = tmp_path / 'verify_cache.db'
        asyncio.run(_four_days_of(store_path, NOW, self._COSTS))
        summary = asyncio.run(units.TestUnitStore(store_path, clock=lambda: NOW).summary())

        classes = units_status_json(summary, NOW)['classes']

        economics = classes['rust']['economics']
        assert (economics['verdict'], economics['cost_cpu_seconds'], economics['saved_cpu_seconds']) == (
            'does_not_pay', 8.0, 0.0)
        assert economics['tracer_cpu_unknown'] == 0
        assert [day['day'] for day in economics['days']] == [f'2026-12-{day}' for day in (22, 23, 24, 25)]
        assert economics['days'][0] == {
            'day': '2026-12-22', 'cost_cpu_seconds': 2.0, 'saved_cpu_seconds': 0.0, 'tracer_cpu_unknown': 0,
            'changed_units': 0, 'recorded_units': 0, 'left_out': False,
        }
        assert classes['infra']['economics'] is None
