"""The 'disk' bench class of ``merge_lane/host_quarantine.py::HostQuarantine`` (task 7038).

A verify host below its disk floor is benched in its own D6 class: it takes
no new verify, is re-probed only through ``RemoteRunner.disk_reading`` (never
``ssh true``, never ensure-gate) and comes back on the first reading at or
above its floor, still through the battery gate every automatic readmission
passes.  ``HostQuarantine`` is driven ALONE here, through its public methods,
over a ``FakeClock``, a real ``EscalationQueue`` on a scratch directory, a
recording ``EventStore`` and a real ``HostAllocator`` from ``allocator_over``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, ClassVar

import pytest
from _gate_fixtures import TEST_DEPLOYED_SHA, gated_remote_runner
from _merge_lane_fakes import FakeClock
from escalation.queue import EscalationQueue

from orchestrator.config import OrchestratorConfig
from orchestrator.env_probe_seam import EnvProbeSeam
from orchestrator.event_store import EventStore
from orchestrator.host_disk import HostDiskReading
from orchestrator.merge_lane.host_quarantine import HostQuarantine
from orchestrator.remote_gate import GateIdentity, GateIdentityPair, RunnerUnavailableKind
from orchestrator.verify_runner import (
    MergeVerifySpec,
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


class _Remote:
    """A remote verify host whose disk reading and battery answer as the test sets."""

    is_local: ClassVar[bool] = False

    def __init__(self, name: str) -> None:
        self.name = name
        self.probes: list[str] = []
        self.disk: HostDiskReading | None = _LOW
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
        return True

    async def ensure_gate(self, *, event_store: Any = None, task_id: str | None = None) -> None:
        self.probes.append('ensure')

    async def probe_clean(self) -> bool:
        return True

    async def cancel_verify(self) -> int:
        return 1

    async def launch_remote_reapers(self) -> None:
        return None


class _Events(EventStore):
    """An EventStore that keeps what is emitted instead of writing it."""

    def __init__(self) -> None:
        object.__init__(self)
        self.events: list[tuple[Any, dict[str, Any]]] = []

    def emit(self, event_type: Any, *, data: dict[str, Any] | None = None, **_: Any) -> None:
        self.events.append((event_type, dict(data or {})))

    def of(self, event_type: Any) -> list[dict[str, Any]]:
        return [data for kind, data in self.events if kind == event_type]


class _Scene:
    def __init__(self, tmp_path: Path) -> None:
        self.tmp_path = tmp_path
        self.clock = FakeClock()
        self.events = _Events()
        self.escalations = EscalationQueue(tmp_path / 'escalations')
        self.remote = _Remote(_HOST)
        self.quarantine = HostQuarantine(
            clock=self.clock,
            allocator=lambda: self.allocator,
            event_store=lambda: self.events,
            escalation_queue=lambda: self.escalations,
            deployed_sha=TEST_DEPLOYED_SHA,
            verify_hosts=(_HOST,),
            host_holder_reader=lambda: {},
        )
        self.allocator = self.quarantine.allocator_over([self.remote])
        self.quarantine.adopt_config(OrchestratorConfig.model_validate({
            'project_root': tmp_path,
            'verify_host_unreachable_escalate_after_n': 100,
            'verify_host_unreachable_escalate_after_secs': 0,
            'verify_host_battery': {'floor_percent': 40, 'readmit_percent': 60},
        }))

    def bench(self, kind: RunnerUnavailableKind = 'host_disk_pressure', **kwargs: Any) -> None:
        self.quarantine.bench(_HOST, RunnerUnavailable(f'{kind} bench', kind=kind, **kwargs))

    def row(self) -> dict[str, Any]:
        [row] = [r for r in self.quarantine.host_states(self.clock.now()) if r['name'] == _HOST]
        return row

    async def sweep(self, *, advance: float = 120.0) -> None:
        self.clock.time += advance
        await self.quarantine.sweep(self.clock.now())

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
