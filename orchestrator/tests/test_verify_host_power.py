"""Reading a verify host's battery and deciding whether it may take new verifies (task 9050)."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from pathlib import Path

import pytest

from orchestrator.env_probe_seam import EnvProbeSeam
from orchestrator.verify_host_power import (
    BatteryPolicy,
    BatteryReading,
    BatteryStatus,
    HostPower,
    HostPowerGate,
    PowerReadError,
    parse_power_supply,
    power_supply_argv,
    read_host_power,
)
from orchestrator.verify_runner import RunnerUnavailable

pytestmark = pytest.mark.medium

_POLICY = BatteryPolicy(floor_percent=40, readmit_percent=60)


def _power(*batteries: tuple[str, int]) -> HostPower:
    return HostPower(batteries=tuple(
        BatteryReading(f'BAT{index}', BatteryStatus(status), capacity)
        for index, (status, capacity) in enumerate(batteries)
    ))


def _write_node(root: Path, name: str, **files: str) -> None:
    node = root / name
    node.mkdir(parents=True)
    for file_name, text in files.items():
        (node / file_name).write_text(text)


async def _run_locally(argv: list[str]) -> tuple[int, str]:
    process = await asyncio.create_subprocess_exec(
        *argv, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    stdout, _ = await process.communicate()
    assert process.returncode is not None
    return process.returncode, stdout.decode()


class TestPowerSupplyScript:

    @pytest.mark.asyncio
    async def test_reads_batteries_and_ignores_the_ac_adapter(self, tmp_path: Path) -> None:
        _write_node(tmp_path, 'BAT1', capacity='30\n', status='Discharging\n')
        _write_node(tmp_path, 'ACAD', online='1\n')

        rc, stdout = await _run_locally(power_supply_argv(str(tmp_path)))

        assert rc == 0
        assert parse_power_supply(stdout) == HostPower(
            batteries=(BatteryReading('BAT1', BatteryStatus.DISCHARGING, 30),),
        )

    @pytest.mark.asyncio
    async def test_a_dir_without_batteries_reads_as_no_battery(self, tmp_path: Path) -> None:
        _write_node(tmp_path, 'ACAD', online='1\n')

        rc, stdout = await _run_locally(power_supply_argv(str(tmp_path)))

        assert rc == 0
        assert parse_power_supply(stdout) == HostPower(batteries=())

    @pytest.mark.asyncio
    async def test_a_missing_dir_exits_non_zero(self, tmp_path: Path) -> None:
        rc, _ = await _run_locally(power_supply_argv(str(tmp_path / 'absent')))

        assert rc != 0


class TestParsePowerSupply:

    @pytest.mark.parametrize('line', [
        'BAT0\tlots\tDischarging',
        'BAT0\t101\tDischarging',
        'BAT0\t-1\tDischarging',
        'BAT0\t50\tSideways',
        'BAT0\t50',
        'BAT0\t50\tFull\textra',
    ])
    def test_a_malformed_line_is_refused_by_name(self, line: str) -> None:
        with pytest.raises(PowerReadError) as caught:
            parse_power_supply(f'{line}\n')

        assert repr(line) in str(caught.value)

    def test_a_status_with_a_space_parses(self) -> None:
        assert parse_power_supply('BAT0\t80\tNot charging\n') == HostPower(
            batteries=(BatteryReading('BAT0', BatteryStatus.NOT_CHARGING, 80),),
        )

    def test_empty_output_is_no_battery(self) -> None:
        assert parse_power_supply('') == HostPower(batteries=())


class TestBatteryPolicy:

    def test_refuses_a_battery_discharging_below_the_floor(self) -> None:
        assert _POLICY.refuses(_power(('Discharging', 30)))

    @pytest.mark.parametrize('battery', [('Discharging', 45), ('Charging', 30), ('Discharging', 40)])
    def test_does_not_refuse_at_or_above_the_floor_or_while_charging(
        self, battery: tuple[str, int],
    ) -> None:
        assert not _POLICY.refuses(_power(battery))

    def test_never_refuses_a_host_without_a_battery(self) -> None:
        assert not _POLICY.refuses(_power())

    @pytest.mark.parametrize('battery', [
        ('Discharging', 45), ('Charging', 30), ('Discharging', 59),
        ('Not charging', 50), ('Unknown', 50),
    ])
    def test_holds_a_host_short_of_the_hysteresis(self, battery: tuple[str, int]) -> None:
        assert not _POLICY.readmits(_power(battery))

    @pytest.mark.parametrize('batteries', [
        (('Discharging', 60),), (('Charging', 41),), (('Full', 40),), (),
        (('Not charging', 60),),
    ])
    def test_readmits_a_recharged_charging_or_battery_less_host(
        self, batteries: tuple[tuple[str, int], ...],
    ) -> None:
        assert _POLICY.readmits(_power(*batteries))

    def test_two_batteries_discharge_if_either_does_at_the_highest_level(self) -> None:
        power = _power(('Full', 35), ('Discharging', 20))

        assert power.discharging
        assert power.level == 35
        assert _POLICY.refuses(power)
        assert not _POLICY.refuses(_power(('Full', 45), ('Discharging', 20)))

    def test_the_gate_is_off_at_zero_zero(self) -> None:
        off = BatteryPolicy(floor_percent=0, readmit_percent=0)

        assert not off.refuses(_power(('Discharging', 0)))
        assert off.readmits(_power(('Discharging', 0)))

    def test_an_inverted_pair_is_refused_through_the_shared_check(self) -> None:
        with pytest.raises(ValueError, match='floor_percent=70, readmit_percent=60'):
            BatteryPolicy(floor_percent=70, readmit_percent=60)


def test_describe_renders_each_battery() -> None:
    power = HostPower(batteries=(BatteryReading('BAT1', BatteryStatus.DISCHARGING, 30),))

    assert power.describe() == 'BAT1 Discharging 30%'


def test_a_reading_outside_zero_to_a_hundred_is_refused() -> None:
    with pytest.raises(ValueError):
        BatteryReading('BAT0', BatteryStatus.FULL, 101)


class _ProbeRunner:
    """RemoteRunner's public probe seam only: env_probe_run() and the seam it returns."""

    def __init__(self, stdout: str = '', *, rc: int = 0) -> None:
        self.stdout = stdout
        self.rc = rc
        self.reachable = True
        self.adapter_error: Exception | None = None

    async def env_probe_run(self) -> EnvProbeSeam:
        if not self.reachable:
            raise RunnerUnavailable('ssh true failed')

        async def run(argv: list[str], *, cwd: str | None = None) -> tuple[int, str, str]:
            if self.adapter_error is not None:
                raise self.adapter_error
            return self.rc, self.stdout, 'boom' if self.rc else ''

        return EnvProbeSeam(run, home=None)


_HOST = 'leo-laptop'


def _gate() -> HostPowerGate:
    return HostPowerGate(BatteryPolicy(floor_percent=40, readmit_percent=60))


def _records_naming_host(caplog: pytest.LogCaptureFixture, level: int) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.levelno == level and _HOST in r.getMessage()]


def _warnings_naming_host(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return _records_naming_host(caplog, logging.WARNING)


class TestReadHostPower:

    @pytest.mark.asyncio
    async def test_an_unexpected_read_failure_becomes_a_power_read_error(self) -> None:
        bug = RuntimeError('adapter bug')

        with pytest.raises(PowerReadError) as caught:
            await read_host_power(_with_adapter_error(bug))

        assert caught.value.__cause__ is bug
        assert 'RuntimeError' in str(caught.value)

    @pytest.mark.asyncio
    async def test_an_unreached_host_propagates_runner_unavailable(self) -> None:
        runner = _ProbeRunner('BAT1\t30\tDischarging\n')
        runner.reachable = False

        with pytest.raises(RunnerUnavailable):
            await read_host_power(runner)

    @pytest.mark.asyncio
    async def test_a_transport_failure_mid_probe_propagates_runner_unavailable(self) -> None:
        with pytest.raises(RunnerUnavailable):
            await read_host_power(_with_adapter_error(RunnerUnavailable('ssh dropped mid-probe')))


class TestHostPowerGateAdmission:

    @pytest.mark.asyncio
    async def test_refuses_a_host_discharging_below_the_floor_naming_the_reading(self) -> None:
        reason = await _gate().admission_refusal(_HOST, _ProbeRunner('BAT1\t30\tDischarging\n'))

        assert reason is not None
        assert 'BAT1 Discharging 30%' in reason
        assert '40' in reason

    @pytest.mark.asyncio
    @pytest.mark.parametrize('stdout', ['BAT1\t45\tDischarging\n', 'BAT1\t30\tCharging\n', ''])
    async def test_admits_above_the_floor_charging_or_without_a_battery(self, stdout: str) -> None:
        assert await _gate().admission_refusal(_HOST, _ProbeRunner(stdout)) is None


class TestHostPowerGateReadmission:

    @pytest.mark.asyncio
    @pytest.mark.parametrize('stdout', [
        'BAT1\t45\tDischarging\n', 'BAT1\t30\tCharging\n', 'BAT1\t39\tDischarging\n',
    ])
    async def test_holds_a_host_short_of_the_hysteresis(self, stdout: str) -> None:
        reason = await _gate().readmission_refusal(_HOST, _ProbeRunner(stdout))

        assert reason is not None
        assert '60' in reason

    @pytest.mark.asyncio
    @pytest.mark.parametrize('stdout', ['BAT1\t60\tDischarging\n', 'BAT1\t41\tCharging\n', ''])
    async def test_readmits_a_recharged_charging_or_battery_less_host(self, stdout: str) -> None:
        assert await _gate().readmission_refusal(_HOST, _ProbeRunner(stdout)) is None


class TestHostPowerGateFailures:

    @pytest.mark.asyncio
    async def test_an_unreached_host_re_raises_runner_unavailable(self) -> None:
        runner = _ProbeRunner('BAT1\t30\tDischarging\n')
        runner.reachable = False
        gate = _gate()

        with pytest.raises(RunnerUnavailable):
            await gate.admission_refusal(_HOST, runner)
        with pytest.raises(RunnerUnavailable):
            await gate.readmission_refusal(_HOST, runner)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('make_runner', [
        lambda: _ProbeRunner('BAT1\t30\tDischarging\n', rc=2),
        lambda: _ProbeRunner('BAT1\tlow\tDischarging\n'),
        lambda: _with_adapter_error(RuntimeError('adapter bug')),
    ])
    async def test_an_unreadable_host_fails_open_warning_once_then_debug(
        self, make_runner: Callable[[], _ProbeRunner], caplog: pytest.LogCaptureFixture,
    ) -> None:
        gate = _gate()
        runner = make_runner()
        caplog.set_level(logging.DEBUG)

        for _ in range(3):
            assert await gate.admission_refusal(_HOST, runner) is None
            assert await gate.readmission_refusal(_HOST, runner) is None

        assert len(_warnings_naming_host(caplog)) == 1
        assert len(_records_naming_host(caplog, logging.DEBUG)) == 5

    @pytest.mark.asyncio
    async def test_a_good_read_re_arms_the_warning(self, caplog: pytest.LogCaptureFixture) -> None:
        gate = _gate()
        runner = _ProbeRunner('BAT1\tlow\tDischarging\n')
        caplog.set_level(logging.WARNING)

        await gate.admission_refusal(_HOST, runner)
        runner.stdout = 'BAT1\t80\tDischarging\n'
        await gate.admission_refusal(_HOST, runner)
        runner.stdout = 'BAT1\tlow\tDischarging\n'
        await gate.admission_refusal(_HOST, runner)

        assert len(_warnings_naming_host(caplog)) == 2


def _with_adapter_error(error: Exception) -> _ProbeRunner:
    runner = _ProbeRunner()
    runner.adapter_error = error
    return runner
