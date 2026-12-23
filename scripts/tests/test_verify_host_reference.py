"""scripts/deploy/verify_host_reference.py: the workstation's reference facts, read under the daemon's environment."""

import functools
import importlib.util
import os
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any, NoReturn

import pytest
import systemd_unit_environment as sue
from stand_in_daemon import fake_tool, reaped_pid, stand_in_daemon

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

REFERENCE = Path(__file__).resolve().parents[1] / 'deploy' / 'verify_host_reference.py'
UNIT = 'orchestrator-dark-factory.service'
KNOB = 'VERIFY_HOST_DAEMON_PID'


def _load(name: str, path: Path) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None, path
    module: Any = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@functools.cache
def _reference() -> Any:
    return _load('verify_host_reference', REFERENCE)


def _never_inspect(unit: str) -> NoReturn:
    raise AssertionError(f'inspect_unit({unit!r}) was called although {KNOB} is set')


def _unit_with(live: sue.LiveLayer) -> sue.UnitEnvironment:
    return sue.UnitEnvironment(unit=UNIT, manager={}, assignments={}, unmodelled=(), live=live)


def _inspect_returning(live: sue.LiveLayer, calls: list[str]) -> Callable[[str], sue.UnitEnvironment]:
    def inspect(unit: str) -> sue.UnitEnvironment:
        calls.append(unit)
        return _unit_with(live)

    return inspect


def _inspect_raising(error: Exception) -> Callable[[str], sue.UnitEnvironment]:
    def inspect(unit: str) -> sue.UnitEnvironment:
        raise error

    return inspect



VENV = '/opt/daemon-venv'
DAEMON_ENV = {'PATH': f'{VENV}/bin:/x/bin', 'VIRTUAL_ENV': VENV, 'LANG': 'en_US.UTF-8'}
SCRUBBED = {'PATH': '/x/bin', 'LANG': 'en_US.UTF-8'}


class TestTheKnobNamesTheDaemonProcess:
    def test_the_named_process_environ_is_read_and_scrubbed(self) -> None:
        with stand_in_daemon(DAEMON_ENV) as pid:
            daemon = _reference().read_daemon_environment({KNOB: str(pid)}, inspect=_never_inspect)
        assert dict(daemon.environ) == SCRUBBED
        assert str(pid) in daemon.source
        assert KNOB in daemon.source

    def test_a_pid_with_no_process_is_refused(self) -> None:
        pid = reaped_pid()
        reference = _reference()
        with pytest.raises(reference.DaemonEnvironmentUnread) as raised:
            reference.read_daemon_environment({KNOB: str(pid)}, inspect=_never_inspect)
        assert str(pid) in str(raised.value)
        assert KNOB in str(raised.value)

    def test_a_process_with_an_empty_environ_is_refused(self) -> None:
        reference = _reference()
        with stand_in_daemon({}) as pid, pytest.raises(reference.DaemonEnvironmentUnread) as raised:
            reference.read_daemon_environment({KNOB: str(pid)}, inspect=_never_inspect)
        assert str(pid) in str(raised.value)
        assert KNOB in str(raised.value)

    def test_a_knob_that_is_not_a_pid_is_refused(self) -> None:
        reference = _reference()
        with pytest.raises(reference.DaemonEnvironmentUnread) as raised:
            reference.read_daemon_environment({KNOB: 'not-a-pid'}, inspect=_never_inspect)
        assert 'not-a-pid' in str(raised.value)
        assert KNOB in str(raised.value)


class TestTheDaemonUnitIsReadByDefault:
    def test_the_units_live_environ_is_read_and_scrubbed(self) -> None:
        calls: list[str] = []
        live = sue.LiveEnviron(pid=4242, started_at=None, values=DAEMON_ENV)
        daemon = _reference().read_daemon_environment({}, inspect=_inspect_returning(live, calls))
        assert calls == [UNIT]
        assert dict(daemon.environ) == SCRUBBED
        assert UNIT in daemon.source
        assert '4242' in daemon.source

    @pytest.mark.parametrize('live', [
        sue.NoLiveProcess(),
        sue.LiveEnvironUnreadable(pid=4242, path=Path('/proc/4242/environ'), errno=13, strerror='Permission denied'),
        sue.LiveEnvironEmpty(pid=4242, path=Path('/proc/4242/environ')),
    ], ids=['not-running', 'unreadable', 'empty'])
    def test_a_unit_without_a_readable_live_environ_is_refused(self, live: sue.LiveLayer) -> None:
        reference = _reference()
        with pytest.raises(reference.DaemonEnvironmentUnread) as raised:
            reference.read_daemon_environment({}, inspect=_inspect_returning(live, []))
        assert UNIT in str(raised.value)
        assert KNOB in str(raised.value)

    @pytest.mark.parametrize('error', [
        sue.SystemdUnanswered(['busctl', '--user'], 'connection refused'),
        sue.UnitNotLoaded(UNIT, 'not-found'),
    ], ids=['systemd-unanswered', 'unit-not-loaded'])
    def test_a_unit_systemd_cannot_answer_for_is_refused(self, error: Exception) -> None:
        reference = _reference()
        with pytest.raises(reference.DaemonEnvironmentUnread) as raised:
            reference.read_daemon_environment({}, inspect=_inspect_raising(error))
        assert UNIT in str(raised.value)
        assert KNOB in str(raised.value)



def _fronted_by_node(directory: Path, version: str) -> dict[str, str]:
    bin_dir = fake_tool(directory, 'node', version).parent
    return {**os.environ, 'PATH': f'{bin_dir}:{os.environ["PATH"]}'}


@pytest.mark.large
class TestTheReferenceSetsTheDaemonBesideTheShell:
    def test_a_fact_the_two_disagree_on_is_reported_with_both_values(self, tmp_path: Path) -> None:
        reference_module = _reference()
        daemon = reference_module.DaemonEnvironment(
            'the stand-in daemon', _fronted_by_node(tmp_path / 'daemon', 'v22.23.4'),
        )

        reference = reference_module.observe_reference(daemon, _fronted_by_node(tmp_path / 'shell', 'v26.14.0'))

        assert reference.daemon_source == 'the stand-in daemon'
        assert reference.daemon.node_version == 'v22.23.4'
        assert reference.shell.node_version == 'v26.14.0'
        assert [(d.fact, d.daemon, d.shell) for d in reference.differences()] == [
            ('node_version', 'v22.23.4', 'v26.14.0'),
        ]
        text = '\n'.join(reference_module.difference_lines(reference))
        for needle in ('the stand-in daemon', 'v22.23.4', 'v26.14.0'):
            assert needle in text

    def test_identical_environments_report_nothing(self, tmp_path: Path) -> None:
        reference_module = _reference()
        environ = _fronted_by_node(tmp_path / 'both', 'v22.23.4')

        reference = reference_module.observe_reference(
            reference_module.DaemonEnvironment('the stand-in daemon', environ), environ,
        )

        assert reference.daemon == reference.shell
        assert list(reference.differences()) == []
        assert list(reference_module.difference_lines(reference)) == []
