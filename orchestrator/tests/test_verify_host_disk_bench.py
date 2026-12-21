"""The 'disk' bench class of ``merge_lane/host_quarantine.py::HostQuarantine`` (task 7038).

A verify host below its disk floor is benched in its own D6 class: it takes
no new verify, is re-probed only through ``RemoteRunner.disk_reading`` (never
``ssh true``, never ensure-gate) and comes back on the first reading at or
above its floor, still through the battery gate every automatic readmission
passes.  ``HostQuarantine`` is driven ALONE here, through its public methods,
over a ``FakeClock``, a real ``EscalationQueue`` on a scratch directory, a
recording ``EventStore`` and a real ``HostAllocator`` from ``allocator_over``.

A host that stays below its floor raises one dedup'd ``verify_host_low_disk``
L1, filed on time alone (a benched host takes no dispatch, so a streak says
nothing about it), re-asserted by every sweep while it is due, and resolved
when the host is readmitted or by the next process at its start.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, ClassVar

import pytest
from _gate_fixtures import TEST_DEPLOYED_SHA, TEST_DF_REMOTE, TEST_GATE_ROOT, gated_remote_runner
from _merge_lane_fakes import FakeClock
from _verify_host_fakes import HostBenchEvents
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from pydantic import ValidationError

from orchestrator.config import OrchestratorConfig
from orchestrator.env_probe_seam import EnvProbeSeam
from orchestrator.event_store import EventType
from orchestrator.host_disk import HostDiskReading
from orchestrator.merge_lane.host_quarantine import HostQuarantine
from orchestrator.merge_lane.types import escalation_policy
from orchestrator.remote_gate import GateIdentity, GateIdentityPair, RunnerUnavailableKind
from orchestrator.verify_runner import (
    MergeVerifySpec,
    RemoteRunner,
    RunnerUnavailable,
    UnscopedTypecheckSpec,
    VerifyCommand,
    host_disk_refusal_result,
    result_to_json,
)

_HOST = 'laptop'
_GIB = 2**30
_LOW = HostDiskReading('/w', 5 * _GIB, 66 * _GIB)
_ENOUGH = HostDiskReading('/w', 66 * _GIB, 66 * _GIB)
# A runner with no floor: its reading is never below it, so it measures nothing.
_UNFLOORED = HostDiskReading('/w', 5 * _GIB, 0)


class _Remote:
    """A remote verify host whose disk reading and battery answer as the test sets."""

    is_local: ClassVar[bool] = False

    def __init__(self, name: str) -> None:
        self.name = name
        self.probes: list[str] = []
        self.disk: HostDiskReading | None = _LOW
        self.reachable = True
        self.power_supply = ''

    async def disk_reading(self) -> HostDiskReading | None:
        self.probes.append('disk')
        return self.disk

    async def env_probe_run(self) -> EnvProbeSeam:
        async def run(argv: list[str], *, cwd: str | None = None) -> tuple[int, str, str]:
            return 0, self.power_supply, ''

        return EnvProbeSeam(run, home=None)

    async def health(self) -> bool:
        self.probes.append('health')
        return self.reachable

    async def ensure_gate(self, *, event_store: Any = None, task_id: str | None = None) -> None:
        self.probes.append('ensure')

    async def probe_clean(self) -> bool:
        return True

    async def cancel_verify(self) -> int:
        return 1

    async def launch_remote_reapers(self) -> None:
        return None


class _SshRemote(RemoteRunner):
    """A real RemoteRunner, so the allocator knows its ssh target, that stays below its disk floor."""

    def __init__(self, name: str, ssh_target: str) -> None:
        super().__init__(
            name, ssh_target, ssh_target, '/project',
            df_remote_checkout=TEST_DF_REMOTE, gate_checkouts_path=TEST_GATE_ROOT,
            deployed_sha=TEST_DEPLOYED_SHA,
        )

    async def disk_reading(self) -> HostDiskReading | None:
        return _LOW

    async def launch_remote_reapers(self) -> None:
        return None


class _Scene:
    def __init__(self, tmp_path: Path, *, remote: Any = None, **knobs: Any) -> None:
        self.tmp_path = tmp_path
        self.clock = FakeClock()
        self.events = HostBenchEvents()
        self.escalations = EscalationQueue(tmp_path / 'escalations')
        self.remote = _Remote(_HOST) if remote is None else remote
        self.config = OrchestratorConfig.model_validate({
            'project_root': tmp_path,
            'verify_host_unreachable_escalate_after_n': 100,
            'verify_host_unreachable_escalate_after_secs': 0,
            'verify_host_battery': {'floor_percent': 40, 'readmit_percent': 60},
            **knobs,
        })
        self.quarantine = self.quarantine_process()
        self.allocator = self.quarantine.allocator_over([self.remote])

    def quarantine_process(self) -> HostQuarantine:
        """A HostQuarantine of a process over this scene's queue, clock and allocator."""
        quarantine = HostQuarantine(
            clock=self.clock,
            allocator=lambda: self.allocator,
            event_store=lambda: self.events,
            escalation_queue=lambda: self.escalations,
            deployed_sha=TEST_DEPLOYED_SHA,
            verify_hosts=(_HOST,),
            host_holder_reader=lambda: {},
        )
        quarantine.adopt_config(self.config)
        return quarantine

    def bench(
        self, kind: RunnerUnavailableKind = 'host_disk_pressure', *,
        message: str | None = None, **kwargs: Any,
    ) -> None:
        reason = f'{kind} bench' if message is None else message
        self.quarantine.bench(_HOST, RunnerUnavailable(reason, kind=kind, **kwargs))

    def row(self) -> dict[str, Any]:
        [row] = [r for r in self.quarantine.host_states(self.clock.now()) if r['name'] == _HOST]
        return row

    async def sweep(self, *, advance: float = 120.0) -> None:
        self.clock.time += advance
        await self.quarantine.sweep(self.clock.now())

    async def sweep_at(self, at: float) -> None:
        self.clock.time = at
        await self.quarantine.sweep(self.clock.now())

    def pending(self, sentinel: str) -> list[Escalation]:
        return self.escalations.get_by_task(sentinel, status='pending')

    def handed_out(self) -> str | None:
        lease = self.allocator.acquire_remote()
        return None if lease is None else lease.name


@pytest.fixture
def scene(tmp_path: Path) -> _Scene:
    return _Scene(tmp_path)


# ---------------------------------------------------------------------------
# Benching
# ---------------------------------------------------------------------------


def test_a_disk_bench_takes_the_host_out_in_the_disk_class(scene: _Scene) -> None:
    scene.bench()

    assert scene.quarantine.is_quarantined(_HOST)
    assert scene.handed_out() is None
    entry = scene.quarantine.unavailability(_HOST)
    assert entry is not None and entry.kind == 'host_disk_pressure'
    row = scene.row()
    assert (row['quarantine_class'], row['sticky']) == ('disk', False)


# ---------------------------------------------------------------------------
# Task test (b): benched until the host has space
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_sweeps_below_the_floor_keep_it_out_probing_only_the_disk(scene: _Scene) -> None:
    scene.bench()

    for _ in range(3):
        await scene.sweep()

    assert scene.handed_out() is None
    assert scene.remote.probes == ['disk'] * 3


@pytest.mark.asyncio
async def test_an_unreadable_disk_keeps_it_out(scene: _Scene) -> None:
    scene.bench()
    scene.remote.disk = None

    await scene.sweep()

    assert scene.handed_out() is None
    assert scene.quarantine.unavailability(_HOST) is not None


@pytest.mark.asyncio
async def test_the_first_reading_at_the_floor_readmits_it(scene: _Scene) -> None:
    scene.bench()
    await scene.sweep()
    scene.remote.disk = _ENOUGH

    await scene.sweep()

    assert scene.handed_out() == _HOST
    assert scene.quarantine.unavailability(_HOST) is None
    assert scene.remote.probes == ['disk', 'disk']


@pytest.mark.asyncio
async def test_a_passing_disk_probe_still_passes_the_battery_gate(scene: _Scene) -> None:
    scene.bench()
    scene.remote.disk = _ENOUGH
    scene.remote.power_supply = 'BAT0\t30\tDischarging\n'

    await scene.sweep()

    assert scene.handed_out() is None
    row = scene.row()
    assert (row['quarantine_class'], row['kind']) == ('power', 'power')
    assert 'BAT0 Discharging 30%' in row['reason']

    await scene.sweep()

    assert scene.remote.probes == ['disk']


@pytest.mark.asyncio
async def test_a_second_disk_bench_after_a_readmit_is_not_sticky(scene: _Scene) -> None:
    scene.bench()
    scene.remote.disk = _ENOUGH
    await scene.sweep()
    assert scene.handed_out() == _HOST

    scene.bench()

    assert scene.row()['sticky'] is False


async def _readmitted_on_a_floor_zero_reading(scene: _Scene) -> None:
    scene.bench()
    scene.remote.disk = _UNFLOORED
    await scene.sweep()
    assert scene.handed_out() == _HOST


@pytest.mark.asyncio
async def test_a_disk_bench_after_a_floor_zero_readmit_is_sticky_and_never_reprobed(
    scene: _Scene,
) -> None:
    await _readmitted_on_a_floor_zero_reading(scene)

    scene.bench()
    for _ in range(3):
        await scene.sweep()

    assert scene.row()['sticky'] is True
    assert scene.handed_out() is None
    assert scene.remote.probes == ['disk']


@pytest.mark.asyncio
async def test_an_operator_clear_forgets_the_floor_zero_readmit(scene: _Scene) -> None:
    await _readmitted_on_a_floor_zero_reading(scene)
    scene.bench()

    await scene.quarantine.clear(_HOST)
    scene.bench()

    assert scene.row()['sticky'] is False


@pytest.mark.asyncio
async def test_a_disk_probe_that_cannot_reach_the_host_says_so_and_stays_in_the_disk_class(
    scene: _Scene,
) -> None:
    scene.bench()
    scene.remote.disk, scene.remote.reachable = None, False

    await scene.sweep()

    row = scene.row()
    assert row['quarantine_class'] == 'disk'
    assert row['reason'].startswith('unreachable since ')
    assert 'host_disk_pressure bench' in row['reason']
    assert scene.remote.probes == ['disk', 'health']

    scene.remote.disk, scene.remote.reachable = _LOW, True
    await scene.sweep()

    assert scene.row()['reason'] == f'{_HOST!r} is below its disk floor: {_LOW.describe()}'


@pytest.mark.asyncio
async def test_a_reachable_host_with_no_disk_reading_keeps_its_reason(scene: _Scene) -> None:
    scene.bench()
    scene.remote.disk = None

    await scene.sweep()

    assert scene.row()['reason'] == 'host_disk_pressure bench'


# ---------------------------------------------------------------------------
# Design D6's no-downgrade rule (types.py::replaces_bench), driven through bench
# ---------------------------------------------------------------------------


def test_a_later_transport_bench_keeps_the_disk_kind(scene: _Scene) -> None:
    scene.bench()
    scene.bench('transport')

    entry = scene.quarantine.unavailability(_HOST)
    assert entry is not None and entry.kind == 'host_disk_pressure'


@pytest.mark.asyncio
async def test_a_later_gate_bench_turns_it_skew(scene: _Scene) -> None:
    scene.bench()
    scene.bench('gate')

    assert scene.row()['quarantine_class'] == 'skew'
    await scene.sweep()
    assert scene.remote.probes == ['ensure']


def test_a_disk_bench_of_a_skew_benched_host_keeps_the_skew_kind_and_identity(scene: _Scene) -> None:
    pair = GateIdentityPair(
        local=GateIdentity('1' * 40, 'a' * 64), remote=GateIdentity('2' * 40, 'b' * 64),
    )
    scene.bench('wire_shape', identity=pair)
    scene.bench()

    entry = scene.quarantine.unavailability(_HOST)
    assert entry is not None
    assert (entry.kind, entry.identity) == ('wire_shape', pair)


def test_a_disk_bench_of_a_power_benched_host_turns_it_disk(scene: _Scene) -> None:
    scene.quarantine.quarantine_unreachable(_HOST, 'BAT0 Discharging 30%', scene.clock.now(), kind='power')
    scene.bench()

    assert scene.row()['quarantine_class'] == 'disk'


def test_a_disk_bench_of_a_divergence_benched_host_opens_no_episode(scene: _Scene) -> None:
    scene.quarantine.quarantine_divergent(_HOST, 'remote PASS, local FAIL')
    scene.bench()

    assert scene.quarantine.unavailability(_HOST) is None
    assert scene.row()['quarantine_class'] == 'divergence'


# ---------------------------------------------------------------------------
# Task test (a): a refusal over the real codec benches the host; work goes local
# ---------------------------------------------------------------------------


def _spec() -> MergeVerifySpec:
    return MergeVerifySpec(
        verify_commands=(VerifyCommand(prefix='m', test_command='pytest'),),
        unscoped_typecheck=UnscopedTypecheckSpec(commands=()),
        task_files=('m/a.py',),
        verify_env={},
        cold_timeout_secs=60.0,
    )


@pytest.mark.asyncio
async def test_a_hosts_refusal_benches_it_as_disk_and_the_verify_goes_local(scene: _Scene) -> None:
    refusal = result_to_json(host_disk_refusal_result(_LOW))

    async def run(argv: list[str], *, cwd: object = None) -> tuple[int, str, str]:
        return (0, refusal if argv[0] == 'ssh' else '', '')

    runner = gated_remote_runner(_HOST, 'leo-laptop', 'leo-laptop', '/project', run=run)
    with pytest.raises(RunnerUnavailable) as excinfo:
        await runner.run_merge_verify('mergesha', _spec())
    assert excinfo.value.kind == 'host_disk_pressure'

    scene.quarantine.bench(_HOST, excinfo.value)

    assert scene.row()['quarantine_class'] == 'disk'
    lease = await scene.allocator.acquire(lambda: object(), policy='prefer_remote')
    assert lease is not None and lease.is_local


# ---------------------------------------------------------------------------
# Task test (f): the verify_host_low_disk alarm
# ---------------------------------------------------------------------------

_LOW_DISK = f'__verify_host_low_disk__{_HOST}'
_UNREACHABLE = f'__verify_host_unreachable__{_HOST}'
_SKEW = f'__verify_host_skew__{_HOST}'
_ALARM_KNOBS: dict[str, Any] = {
    'verify_host_low_disk_escalate_after_secs': 1800,
    'verify_host_unreachable_escalate_after_n': 3,
    'verify_host_unreachable_escalate_after_secs': 600,
}


@pytest.fixture
def alarm_scene(tmp_path: Path) -> _Scene:
    return _Scene(tmp_path, **_ALARM_KNOBS)


def _disk_bench(scene: _Scene) -> None:
    scene.bench(message=f'{_HOST!r} is below its disk floor: {_LOW.describe()}')


def test_a_disk_bench_files_its_l1_on_time_alone() -> None:
    assert escalation_policy('host_disk_pressure', sticky=False) == 'timed'


def test_a_sticky_disk_bench_files_its_l1_at_once() -> None:
    assert escalation_policy('host_disk_pressure', sticky=True) == 'immediate'


def test_a_disk_episode_is_due_only_once_it_has_lasted_the_knob(alarm_scene: _Scene) -> None:
    for _ in range(10):
        alarm_scene.bench()
    entry = alarm_scene.quarantine.unavailability(_HOST)
    assert entry is not None and entry.streak == 10
    start = entry.first_unavailable_at

    assert not entry.alarm_due(start + 1799, after_n=3, after_secs=1800)
    assert entry.alarm_due(start + 1800, after_n=3, after_secs=1800)
    assert not entry.alarm_due(start + 10**6, after_n=3, after_secs=0)


def test_the_low_disk_alarm_knob_defaults_to_half_an_hour(tmp_path: Path) -> None:
    config = OrchestratorConfig.model_validate({'project_root': tmp_path})

    assert config.verify_host_low_disk_escalate_after_secs == 1800.0


def test_a_negative_low_disk_alarm_knob_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValidationError):
        OrchestratorConfig.model_validate({
            'project_root': tmp_path, 'verify_host_low_disk_escalate_after_secs': -1,
        })


@pytest.mark.asyncio
async def test_no_low_disk_l1_before_the_host_has_been_below_its_floor_for_the_knob(
    alarm_scene: _Scene,
) -> None:
    start = alarm_scene.clock.now()
    _disk_bench(alarm_scene)
    assert alarm_scene.escalations.get_pending() == []

    for _ in range(4):
        alarm_scene.clock.time += 60
        _disk_bench(alarm_scene)
    assert alarm_scene.escalations.get_pending() == []

    for at in (600, 1200, 1799):
        await alarm_scene.sweep_at(start + at)
    assert alarm_scene.escalations.get_pending() == []


@pytest.mark.asyncio
async def test_the_first_sweep_at_the_knob_files_one_low_disk_l1_naming_reason_and_ssh_target(
    tmp_path: Path,
) -> None:
    scene = _Scene(tmp_path, remote=_SshRemote(_HOST, 'leo-laptop.lan'), **_ALARM_KNOBS)
    start = scene.clock.now()
    _disk_bench(scene)

    await scene.sweep_at(start + 1800)

    [alarm] = scene.pending(_LOW_DISK)
    assert (alarm.category, alarm.task_id, alarm.agent_role, alarm.level) == (
        'verify_host_low_disk', _LOW_DISK, 'orchestrator-verify-host-monitor', 1,
    )
    assert _LOW.describe() in alarm.detail
    assert 'leo-laptop.lan' in alarm.detail
    assert len(scene.escalations.get_pending()) == 1


@pytest.mark.asyncio
async def test_repeated_disk_benches_and_sweeps_keep_one_low_disk_l1(alarm_scene: _Scene) -> None:
    start = alarm_scene.clock.now()
    _disk_bench(alarm_scene)
    await alarm_scene.sweep_at(start + 1800)

    for at in (1900, 2000, 2100):
        alarm_scene.clock.time = start + at
        _disk_bench(alarm_scene)
        await alarm_scene.sweep_at(start + at + 30)

    assert len(alarm_scene.pending(_LOW_DISK)) == 1


@pytest.mark.asyncio
async def test_a_low_disk_l1_resolved_while_below_the_floor_is_reopened_by_the_next_sweep(
    alarm_scene: _Scene,
) -> None:
    start = alarm_scene.clock.now()
    _disk_bench(alarm_scene)
    await alarm_scene.sweep_at(start + 1800)
    [alarm] = alarm_scene.pending(_LOW_DISK)
    alarm_scene.escalations.resolve(alarm.id, 'freed some space, I think')

    await alarm_scene.sweep_at(start + 1920)

    [reopened] = alarm_scene.pending(_LOW_DISK)
    assert reopened.id != alarm.id


@pytest.mark.asyncio
async def test_a_disk_bench_never_files_an_unreachable_or_skew_alarm(alarm_scene: _Scene) -> None:
    start = alarm_scene.clock.now()
    for _ in range(5):
        _disk_bench(alarm_scene)
    for at in (600, 1200, 1800, 3600, 7200):
        await alarm_scene.sweep_at(start + at)

    assert alarm_scene.pending(_UNREACHABLE) == []
    assert alarm_scene.pending(_SKEW) == []
    assert alarm_scene.events.of(EventType.verify_host_unreachable) == []
    assert alarm_scene.events.of(EventType.verify_host_skew) == []


@pytest.mark.asyncio
async def test_a_readmission_at_the_floor_resolves_the_low_disk_l1_on_the_disk_probe(
    alarm_scene: _Scene,
) -> None:
    start = alarm_scene.clock.now()
    _disk_bench(alarm_scene)
    await alarm_scene.sweep_at(start + 1800)
    [alarm] = alarm_scene.pending(_LOW_DISK)
    alarm_scene.remote.disk = _ENOUGH

    await alarm_scene.sweep_at(start + 1920)

    assert alarm_scene.handed_out() == _HOST
    assert alarm_scene.pending(_LOW_DISK) == []
    [closed] = [esc for esc in alarm_scene.escalations.get_by_task(_LOW_DISK) if esc.id == alarm.id]
    assert closed.status == 'resolved'
    assert closed.resolution is not None and 'host_disk_probe' in closed.resolution
    [recovered] = alarm_scene.events.of(EventType.verify_host_recovered)
    assert (recovered['quarantine_class'], recovered['evidence']) == ('disk', 'host_disk_probe')
    assert recovered['resolved_escalation_ids'] == [alarm.id]


@pytest.mark.asyncio
async def test_a_new_process_resolves_the_low_disk_l1_its_predecessor_left_open(
    alarm_scene: _Scene,
) -> None:
    start = alarm_scene.clock.now()
    _disk_bench(alarm_scene)
    await alarm_scene.sweep_at(start + 1800)
    assert len(alarm_scene.pending(_LOW_DISK)) == 1

    alarm_scene.quarantine_process().clear_bench_alarms_of_an_earlier_process()

    assert alarm_scene.pending(_LOW_DISK) == []


@pytest.mark.asyncio
async def test_a_zero_knob_never_files_a_low_disk_l1(tmp_path: Path) -> None:
    scene = _Scene(tmp_path, **{**_ALARM_KNOBS, 'verify_host_low_disk_escalate_after_secs': 0})
    start = scene.clock.now()
    for _ in range(5):
        _disk_bench(scene)
    for at in (600, 1800, 3600, 36000):
        await scene.sweep_at(start + at)

    assert scene.pending(_LOW_DISK) == []
    assert scene.escalations.get_pending() == []


@pytest.mark.asyncio
@pytest.mark.parametrize('knob', [1800, 0])
async def test_a_sticky_disk_bench_files_its_l1_at_once_whatever_the_knob(
    tmp_path: Path, knob: int,
) -> None:
    scene = _Scene(tmp_path, **{**_ALARM_KNOBS, 'verify_host_low_disk_escalate_after_secs': knob})
    await _readmitted_on_a_floor_zero_reading(scene)

    _disk_bench(scene)

    [alarm] = scene.pending(_LOW_DISK)
    assert 'sticky' in alarm.summary
    assert 'NOT re-admitted automatically' in alarm.detail
    assert f'clear_verify_host_quarantine(host={_HOST!r})' in alarm.suggested_action


@pytest.mark.asyncio
async def test_a_low_disk_l1_says_when_the_disk_reprobe_could_not_reach_the_host(
    alarm_scene: _Scene,
) -> None:
    start = alarm_scene.clock.now()
    _disk_bench(alarm_scene)
    alarm_scene.remote.disk, alarm_scene.remote.reachable = None, False

    await alarm_scene.sweep_at(start + 1800)

    [alarm] = alarm_scene.pending(_LOW_DISK)
    assert alarm.summary.startswith(f'Remote verify host {_HOST!r} below its disk floor')
    assert 'unreachable since' in alarm.summary
    assert 'could not reach the host' in alarm.detail
    assert alarm_scene.pending(_UNREACHABLE) == []
