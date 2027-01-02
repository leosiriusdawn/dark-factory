"""The contract of ``merge_lane/host_quarantine.py::HostQuarantine`` (PRD κ, task 5040).

``HostQuarantine`` is the merge lane's only writer of the remote verify
hosts' shared quarantine set and of the per-host unavailability tracker.
It is driven ALONE here, through its public methods, over the
collaborators the worker composes it with: a ``FakeClock``, a real
``EscalationQueue`` on a scratch directory (so ``has_open_l1`` dedups
for real), a recording ``EventStore``, and a real ``HostAllocator`` built
over the shared set by ``HostQuarantine.allocator_over``, reached through a
zero-argument resolver the way the worker hands over its live allocator.
"""

from __future__ import annotations

import asyncio
import json
import logging
import shlex
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, ClassVar

import pytest
from _gate_fixtures import TEST_DEPLOYED_SHA, gated_remote_runner
from _merge_lane_fakes import FakeClock
from _orch_helpers import wait_responsive
from _verify_boundary_harness import fast_spec
from escalation.queue import EscalationQueue

from orchestrator.config import OrchestratorConfig, VerifyRunnerConfig
from orchestrator.env_probe_seam import EnvProbeSeam
from orchestrator.event_store import EventStore, EventType
from orchestrator.host_disk import HostDiskReading
from orchestrator.merge_lane.host_health import BenchKind, RecoveryEvidence
from orchestrator.merge_lane.host_quarantine import HostQuarantine
from orchestrator.merge_verify_facts import RunnerReason
from orchestrator.remote_gate import ReapStamp, RunnerUnavailableKind
from orchestrator.verify_host_policy import LocalLastResort
from orchestrator.verify_host_roster import HostPlan, plan_host_changes
from orchestrator.verify_hosts import HostPool
from orchestrator.verify_runner import HostAllocator, RemoteRunner, RunnerUnavailable

_HOST = 'laptop'
_OTHER = 'desktop'
_LANE_LOGGER = 'orchestrator.merge_lane'
_STILL_DOWN = 'still unavailable'
_DIVERGENCE = 'cross-check abc123 task t-1: remote PASS, local FAIL'


class _RemoteWithoutProbeClean:
    """A remote verify host whose health answers as the test sets, whose cancel fails, and
    that cannot say whether a stale verify still runs there."""

    is_local: ClassVar[bool] = False

    def __init__(self, name: str) -> None:
        self.name = name
        self.healthy = True
        self.probes: list[str] = []
        self.reaps = 0
        self.reap_reading: ReapStamp | None = None
        self.power_supply = ''
        self.power_reachable = True
        self.power_reads = 0
        self.during_next_power_read: Callable[[], Awaitable[None]] | None = None
        self.during_next_health: Callable[[], None] | None = None
        self.gate_error: RunnerUnavailable | None = None
        self.cancelled_request_id: str | None = None

    async def env_probe_run(self) -> EnvProbeSeam:
        if not self.power_reachable:
            raise RunnerUnavailable('ssh true failed')

        async def run(argv: list[str], *, cwd: str | None = None) -> tuple[int, str, str]:
            self.power_reads += 1
            during, self.during_next_power_read = self.during_next_power_read, None
            if during is not None:
                await during()
            return 0, self.power_supply, ''

        return EnvProbeSeam(run, home=None)

    async def health(self) -> bool:
        self.probes.append('health')
        during, self.during_next_health = self.during_next_health, None
        if during is not None:
            during()
        return self.healthy

    async def ensure_gate(self, *, event_store: Any = None, task_id: str | None = None) -> None:
        self.probes.append('ensure')
        if self.gate_error is not None:
            raise self.gate_error

    async def disk_reading(self) -> HostDiskReading:
        self.probes.append('disk')
        return _AMPLE_DISK

    async def cancel_verify(self) -> int:
        self.cancelled_request_id = 'cancelled-1'
        return 1

    async def launch_remote_reapers(self) -> ReapStamp | None:
        self.reaps += 1
        return self.reap_reading


class _Remote(_RemoteWithoutProbeClean):
    """A remote verify host that can also say whether a stale verify still runs there.

    ``clean`` is what its ``probe_clean`` answers, True unless a test sets it.
    """

    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.clean = True

    async def probe_clean(self) -> bool:
        return self.clean


class _Events(EventStore):
    """An EventStore that keeps what is emitted instead of writing it."""

    def __init__(self) -> None:
        object.__init__(self)
        self.events: list[tuple[Any, dict[str, Any]]] = []

    def emit(self, event_type: Any, *, data: dict[str, Any] | None = None, **_: Any) -> None:
        self.events.append((event_type, dict(data or {})))

    def of(self, event_type: Any) -> list[dict[str, Any]]:
        return [data for kind, data in self.events if kind == event_type]


class _NotAHostAllocator:
    """Forwards every allocator method to a real HostAllocator without being one."""

    def __init__(self, inner: HostAllocator) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class _Scene:
    def __init__(
        self, tmp_path: Path, *, hosts: tuple[str, ...] = (_HOST,),
        shared_set: set[str] | None = None,
        on_host_readmitted: Callable[[str], None] | None = None,
        remote_type: type[_RemoteWithoutProbeClean] = _Remote,
    ) -> None:
        self.tmp_path = tmp_path
        self.clock = FakeClock()
        self.events = _Events()
        self.escalations = EscalationQueue(tmp_path / 'escalations')
        self.remotes: dict[str, _RemoteWithoutProbeClean] = {name: remote_type(name) for name in hosts}
        self.allocator: HostAllocator | _NotAHostAllocator | None = None
        self.holders: dict[str, str] = {}
        self.quarantine = HostQuarantine(
            clock=self.clock,
            allocator=lambda: self.allocator,
            event_store=lambda: self.events,
            escalation_queue=lambda: self.escalations,
            deployed_sha=TEST_DEPLOYED_SHA,
            verify_hosts=hosts,
            quarantine=shared_set,
            host_holder_reader=lambda: self.holders,
            on_host_readmitted=on_host_readmitted,
        )
        self.allocator = self.quarantine.allocator_over(list(self.remotes.values()))
        self.declared = [_runner_entry(name) for name in hosts]

    def reload(self, fresh: list[VerifyRunnerConfig]) -> HostPlan:
        """Plan *fresh* against the declared runners as a config reload does, and apply it to the lane."""
        assert isinstance(self.allocator, HostAllocator)
        plan = plan_host_changes(
            self.declared, fresh, gate_available=True, draining=self.allocator.draining_hosts(),
        )
        self.quarantine.apply_host_plan(plan, build_runner=self._build_runner)
        self.declared = list(plan.runners_to_write)
        return plan

    def _build_runner(self, entry: VerifyRunnerConfig) -> _RemoteWithoutProbeClean:
        """A fresh runner for every admit, as production builds one."""
        remote = self.remotes[entry.name] = _Remote(entry.name)
        return remote

    def adopt(self, *, after_n: int, after_secs: float) -> None:
        self.quarantine.adopt_config(OrchestratorConfig.model_validate({
            'project_root': self.tmp_path,
            'verify_host_unreachable_escalate_after_n': after_n,
            'verify_host_unreachable_escalate_after_secs': after_secs,
            'verify_host_battery': {'floor_percent': 40, 'readmit_percent': 60},
        }))

    def adopt_battery_gate(self) -> None:
        """Adopt a 40 % floor and 60 % readmit, with alarm thresholds a power bench would trip."""
        self.adopt(after_n=1, after_secs=1.0)

    def report_battery(self, line: str, *, host: str = _HOST) -> None:
        self.remotes[host].power_supply = f'{line}\n' if line else ''

    def row(self, host: str = _HOST) -> dict[str, Any]:
        [row] = [r for r in self.quarantine.host_states(self.clock.now()) if r['name'] == host]
        return row

    def bench(self, kind: RunnerUnavailableKind = 'transport', *, host: str = _HOST) -> None:
        self.quarantine.bench(host, RunnerUnavailable('boom', kind=kind))

    async def sweep(self, *, advance: float = 120.0) -> None:
        self.clock.time += advance
        await self.quarantine.sweep(self.clock.now())

    def handed_out(self) -> str | None:
        assert self.allocator is not None
        lease = self.allocator.acquire_remote()
        return None if lease is None else lease.name

    def open_l1s(self) -> list[Any]:
        return [esc for esc in self.escalations.get_pending() if esc.level == 1]


def _runner_entry(name: str, **fields: Any) -> VerifyRunnerConfig:
    return VerifyRunnerConfig.model_validate(
        {
            'name': name, 'ssh_host': f'{name}-ssh', 'git_remote': name,
            'df_checkout_path': f'/srv/{name}/dark-factory', **fields,
        },
    )


@pytest.fixture
def scene(tmp_path: Path) -> _Scene:
    return _Scene(tmp_path)


def _still_down_levels(caplog: pytest.LogCaptureFixture) -> list[int]:
    return [
        record.levelno for record in caplog.records
        if record.name == _LANE_LOGGER and _STILL_DOWN in record.getMessage()
    ]


# ---------------------------------------------------------------------------
# (a) Benching a remote for a transport RunnerUnavailable
# ---------------------------------------------------------------------------


def test_a_transport_bench_quarantines_the_host_and_opens_an_episode(scene: _Scene) -> None:
    started = scene.clock.now()
    scene.bench()

    assert scene.quarantine.is_quarantined(_HOST)
    assert scene.handed_out() is None, 'the allocator over the shared set must refuse the host'
    episode = scene.quarantine.unavailability(_HOST)
    assert episode is not None
    assert (episode.streak, episode.first_unavailable_at) == (1, started)


def test_a_second_bench_extends_the_streak_and_keeps_the_episode_start(scene: _Scene) -> None:
    started = scene.clock.now()
    scene.bench()
    scene.clock.time += 45.0
    scene.bench()

    episode = scene.quarantine.unavailability(_HOST)
    assert episode is not None
    assert (episode.streak, episode.first_unavailable_at) == (2, started)


def test_unavailability_is_a_copy_not_the_live_tracker_entry(scene: _Scene) -> None:
    scene.bench()
    episode = scene.quarantine.unavailability(_HOST)
    assert episode is not None
    episode.streak = 99

    again = scene.quarantine.unavailability(_HOST)
    assert again is not None and again.streak == 1


# ---------------------------------------------------------------------------
# (b) The local trust anchor
# ---------------------------------------------------------------------------


def test_the_local_trust_anchor_is_never_quarantined_but_says_so(
    scene: _Scene, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger=_LANE_LOGGER)
    scene.quarantine.quarantine_unreachable('local', 'local said no', scene.clock.now())

    assert not scene.quarantine.is_quarantined('local')
    assert scene.quarantine.unavailability('local') is None
    [warning] = [r for r in caplog.records if r.name == _LANE_LOGGER and 'LOCAL' in r.getMessage()]
    assert warning.levelno == logging.WARNING
    assert 'local said no' in warning.getMessage()


# ---------------------------------------------------------------------------
# (c) The reprobe sweep
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_passing_probe_readmits_and_closes_the_episode(scene: _Scene) -> None:
    scene.bench()

    await scene.sweep()

    assert scene.remotes[_HOST].probes == ['health']
    assert not scene.quarantine.is_quarantined(_HOST)
    assert scene.quarantine.unavailability(_HOST) is None
    assert scene.handed_out() == _HOST


@pytest.mark.asyncio
async def test_a_failing_probe_keeps_the_host_out_with_a_throttled_info_record(
    scene: _Scene, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger=_LANE_LOGGER)
    scene.remotes[_HOST].healthy = False
    scene.bench()
    sweeps = HostQuarantine.REPROBE_STILL_DOWN_INFO_SWEEPS + 2

    for _ in range(sweeps):
        await scene.sweep()

    assert scene.quarantine.is_quarantined(_HOST)
    assert scene.handed_out() is None
    assert _still_down_levels(caplog) == (
        [logging.INFO] * HostQuarantine.REPROBE_STILL_DOWN_INFO_SWEEPS + [logging.DEBUG] * 2
    )

    caplog.clear()
    await scene.sweep(advance=HostQuarantine.REPROBE_STILL_DOWN_INFO_PERIOD_SECS)
    assert _still_down_levels(caplog) == [logging.INFO], 'one INFO per period thereafter'

    caplog.clear()
    scene.bench()
    await scene.sweep()
    assert _still_down_levels(caplog) == [logging.INFO], 'a streak change logs at INFO'


@pytest.mark.asyncio
async def test_the_throttle_restarts_with_each_new_episode(
    scene: _Scene, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger=_LANE_LOGGER)
    remote = scene.remotes[_HOST]
    remote.healthy = False
    scene.bench()
    for _ in range(HostQuarantine.REPROBE_STILL_DOWN_INFO_SWEEPS + 1):
        await scene.sweep()
    remote.healthy = True
    await scene.sweep()

    caplog.clear()
    remote.healthy = False
    scene.bench()
    await scene.sweep()
    assert _still_down_levels(caplog) == [logging.INFO]


@pytest.mark.asyncio
async def test_a_parked_slot_whose_runner_cannot_probe_clean_stays_parked(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    scene = _Scene(tmp_path, remote_type=_RemoteWithoutProbeClean)
    assert scene.allocator is not None
    lease = scene.allocator.acquire_remote()
    assert lease is not None
    await scene.allocator.cancel_and_release(lease, max_attempts=0)
    scene.bench()

    with caplog.at_level(logging.INFO, logger=_LANE_LOGGER):
        await scene.sweep()

    assert scene.allocator.is_parked(_HOST) is True
    assert scene.quarantine.unavailability(_HOST) is not None
    assert scene.handed_out() is None
    [error] = [r for r in caplog.records if r.name == _LANE_LOGGER and r.levelno >= logging.ERROR]
    assert error.args == (_HOST,), 'the one ERROR names the host it left parked'
    assert error.exc_info is not None, 'the ERROR carries the traceback'
    cause = error.exc_info[1]
    assert isinstance(cause, AttributeError) and cause.name == 'probe_clean'


def _swap_in_a_proxy(scene: _Scene) -> None:
    assert isinstance(scene.allocator, HostAllocator)
    scene.allocator = _NotAHostAllocator(scene.allocator)


@pytest.mark.asyncio
async def test_the_sweep_reprobes_nothing_over_an_allocator_that_is_not_a_host_allocator(
    scene: _Scene, caplog: pytest.LogCaptureFixture,
) -> None:
    scene.bench()
    _swap_in_a_proxy(scene)

    with caplog.at_level(logging.WARNING, logger=_LANE_LOGGER):
        await scene.sweep()

    assert scene.remotes[_HOST].probes == []
    assert scene.quarantine.unavailability(_HOST) is not None
    [warning] = [r for r in caplog.records if r.name == _LANE_LOGGER]
    assert warning.args == (1, _HOST), 'the WARNING carries the tracked count and names'


def test_readmit_host_refuses_an_allocator_that_is_not_a_host_allocator(scene: _Scene) -> None:
    scene.bench()
    _swap_in_a_proxy(scene)

    assert scene.quarantine.readmit_host(
        _HOST, now=scene.clock.now(), evidence=RecoveryEvidence.SSH_HEALTH_PROBE,
    ) is False
    assert scene.quarantine.unavailability(_HOST) is not None
    assert scene.quarantine.is_quarantined(_HOST)


@pytest.mark.asyncio
async def test_the_sweep_reaps_idle_gates_at_most_hourly_and_skips_benched_hosts(
    tmp_path: Path,
) -> None:
    scene = _Scene(tmp_path, hosts=(_HOST, _OTHER))
    scene.remotes[_OTHER].healthy = False
    scene.bench(host=_OTHER)

    await scene.sweep()
    await scene.sweep()
    assert (scene.remotes[_HOST].reaps, scene.remotes[_OTHER].reaps) == (1, 0)

    await scene.sweep(advance=HostQuarantine.GATE_REAP_INTERVAL_SECS)
    assert (scene.remotes[_HOST].reaps, scene.remotes[_OTHER].reaps) == (2, 0)


@pytest.mark.asyncio
async def test_the_sweep_files_an_l1_when_a_hosts_gate_reaper_stops_completing_runs(
    scene: _Scene,
) -> None:
    remote = scene.remotes[_HOST]
    remote.reap_reading = ReapStamp(path='/gates/.last-reap', gate_root=True, age_secs=None)

    await scene.sweep()
    for _ in range(2):
        await scene.sweep(advance=HostQuarantine.GATE_REAP_INTERVAL_SECS)

    [alarm] = scene.escalations.get_pending()
    assert (alarm.category, alarm.task_id) == ('gate_reaper_stale', '__gate_reaper_stale__laptop')

    remote.reap_reading = ReapStamp(path='/gates/.last-reap', gate_root=True, age_secs=0)
    await scene.sweep(advance=HostQuarantine.GATE_REAP_INTERVAL_SECS)

    assert scene.escalations.get_by_task('__gate_reaper_stale__laptop', status='pending') == []


class _UnwritableEscalations(EscalationQueue):
    def has_open_l1(self, *_: Any, **__: Any) -> bool:
        raise OSError('escalation store unwritable')


@pytest.mark.asyncio
async def test_a_failing_gate_reaper_alarm_costs_no_other_host_its_reap(tmp_path: Path) -> None:
    scene = _Scene(tmp_path, hosts=(_HOST, _OTHER))
    scene.escalations = _UnwritableEscalations(tmp_path / 'unwritable')
    for remote in scene.remotes.values():
        remote.reap_reading = ReapStamp(path='/gates/.last-reap', gate_root=True, age_secs=None)

    await scene.sweep()
    for _ in range(2):
        await scene.sweep(advance=HostQuarantine.GATE_REAP_INTERVAL_SECS)

    assert (scene.remotes[_HOST].reaps, scene.remotes[_OTHER].reaps) == (3, 3)


# ---------------------------------------------------------------------------
# (d) The sticky skew bench
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_second_skew_bench_on_one_sha_is_sticky_and_not_reprobed(scene: _Scene) -> None:
    scene.bench('gate')
    await scene.sweep()
    assert not scene.quarantine.is_quarantined(_HOST), 'a first skew bench readmits on ensure-gate'

    scene.bench('gate')
    episode = scene.quarantine.unavailability(_HOST)
    assert episode is not None and episode.sticky
    await scene.sweep()

    assert scene.quarantine.is_quarantined(_HOST)
    assert scene.remotes[_HOST].probes == ['ensure'], 'a sticky bench is never probed'
    assert [e['sticky'] for e in scene.events.of(EventType.verify_host_skew)] == [False, True]
    assert all(e['code_sha'] == TEST_DEPLOYED_SHA.sha for e in scene.events.of(EventType.verify_host_skew))


# ---------------------------------------------------------------------------
# (e) The alarm thresholds adopted from config
# ---------------------------------------------------------------------------


def test_the_streak_threshold_from_config_files_one_deduped_l1(scene: _Scene) -> None:
    scene.adopt(after_n=2, after_secs=0.0)

    scene.bench()
    assert scene.open_l1s() == []
    scene.bench()
    scene.bench()

    [l1] = scene.open_l1s()
    assert (l1.category, l1.task_id) == ('verify_host_unreachable', f'__verify_host_unreachable__{_HOST}')
    assert '(2 consecutive RunnerUnavailable failures)' in l1.summary


@pytest.mark.asyncio
async def test_the_downtime_threshold_from_config_fires_from_the_sweep(scene: _Scene) -> None:
    scene.adopt(after_n=10, after_secs=600.0)
    scene.remotes[_HOST].healthy = False
    scene.bench()

    await scene.sweep(advance=599.0)
    assert scene.open_l1s() == []
    await scene.sweep(advance=1.0)
    await scene.sweep()

    [l1] = scene.open_l1s()
    assert l1.category == 'verify_host_unreachable'


# ---------------------------------------------------------------------------
# (f) The operator clear
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_operator_clear_of_a_benched_host(scene: _Scene) -> None:
    started = scene.clock.now()
    scene.bench()

    assert await scene.quarantine.clear(_HOST) == {
        'host': _HOST, 'cleared': True, 'quarantine_class': 'ru', 'was_sticky': False,
        'bench_reason': 'boom', 'benched_since': started,
    }
    assert not scene.quarantine.is_quarantined(_HOST)
    assert scene.quarantine.unavailability(_HOST) is None


@pytest.mark.asyncio
async def test_the_operator_clear_of_a_host_this_lane_does_not_run(scene: _Scene) -> None:
    assert await scene.quarantine.clear('nowhere') == {
        'host': 'nowhere', 'cleared': False, 'quarantine_class': None, 'was_sticky': False,
        'bench_reason': None, 'benched_since': None,
        'reason': "'nowhere' is not a remote verify host of this worker",
    }


@pytest.mark.asyncio
async def test_the_operator_clear_of_a_host_that_is_not_benched(scene: _Scene) -> None:
    assert await scene.quarantine.clear(_HOST) == {
        'host': _HOST, 'cleared': False, 'quarantine_class': None, 'was_sticky': False,
        'bench_reason': None, 'benched_since': None,
        'reason': f'{_HOST!r} is not benched',
    }


# ---------------------------------------------------------------------------
# (g) The snapshot's per-host block
# ---------------------------------------------------------------------------

_UNTRACKED = {
    'unavailable_since': None, 'unavailable_secs': None, 'streak': None, 'reason': None,
    'kind': None, 'sticky': None, 'identity': None, 'task_held_by': None,
}
_ACTIVE = {'membership': 'active', 'draining_since': None, 'task_slots': None}


def test_host_states_is_the_snapshot_hosts_block(tmp_path: Path) -> None:
    scene = _Scene(tmp_path, hosts=(_HOST, _OTHER))
    built = scene.allocator
    started = scene.clock.now()
    scene.allocator = None
    scene.quarantine.quarantine_unreachable('gone', 'renamed away', started)
    scene.allocator = built
    scene.bench()
    scene.quarantine.quarantine_divergent(_OTHER, _DIVERGENCE)
    now = started + 30.0

    assert scene.quarantine.host_states(now) == [
        {'name': 'local', 'is_local': True, 'slot_state': 'free', 'quarantined': False,
         'quarantine_class': None, **_UNTRACKED, **_ACTIVE},
        {'name': _HOST, 'is_local': False, 'slot_state': 'free', 'quarantined': True,
         'quarantine_class': 'ru', 'unavailable_since': started, 'unavailable_secs': 30.0,
         'streak': 1, 'reason': 'boom', 'kind': 'transport', 'sticky': False, 'identity': None,
         'task_held_by': None, **_ACTIVE},
        {'name': _OTHER, 'is_local': False, 'slot_state': 'free', 'quarantined': True,
         'quarantine_class': 'divergence', 'unavailable_since': started,
         'unavailable_secs': 30.0, 'streak': None, 'reason': _DIVERGENCE, 'kind': None,
         'sticky': None, 'identity': None, 'task_held_by': None, **_ACTIVE},
        {'name': 'gone', 'is_local': False, 'slot_state': None, 'quarantined': True,
         'quarantine_class': 'ru', 'unavailable_since': started, 'unavailable_secs': 30.0,
         'streak': 1, 'reason': 'renamed away', 'kind': 'transport', 'sticky': False,
         'identity': None, 'task_held_by': None, 'membership': None, 'draining_since': None,
         'task_slots': None},
    ]


def test_host_states_name_the_task_holding_each_host(scene: _Scene) -> None:
    scene.holders[_HOST] = 'task:42'

    held_by = {row['name']: row['task_held_by'] for row in scene.quarantine.host_states(0.0)}

    assert held_by == {'local': None, _HOST: 'task:42'}


def test_host_states_is_empty_before_an_allocator_exists(tmp_path: Path) -> None:
    unbuilt = HostQuarantine(
        clock=FakeClock(), allocator=lambda: None, event_store=lambda: None,
        escalation_queue=lambda: None, deployed_sha=TEST_DEPLOYED_SHA,
    )
    unbuilt.quarantine_unreachable(_HOST, 'boom', 0.0)

    assert unbuilt.host_states(0.0) == []


# ---------------------------------------------------------------------------
# (h) The verdict-divergence sink
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_divergence_quarantine_is_lifted_by_the_operator_and_never_by_reprobe(
    scene: _Scene,
) -> None:
    benched_at = scene.clock.now()
    scene.quarantine.quarantine_divergent(_HOST, _DIVERGENCE)

    assert scene.quarantine.is_quarantined(_HOST)
    assert scene.handed_out() is None
    assert scene.quarantine.unavailability(_HOST) is None, 'a divergence opens no episode'

    await scene.sweep()
    assert scene.quarantine.is_quarantined(_HOST), 'reachability must not lift a divergence'
    assert scene.remotes[_HOST].probes == []

    assert await scene.quarantine.clear(_HOST) == {
        'host': _HOST, 'cleared': True, 'quarantine_class': 'divergence', 'was_sticky': False,
        'bench_reason': _DIVERGENCE, 'benched_since': benched_at,
    }
    assert scene.handed_out() == _HOST
    row = scene.row()
    assert (row['quarantined'], row['quarantine_class']) == (False, None)
    assert (row['reason'], row['unavailable_since']) == (None, None), 'the clear drops the record'

    again = await scene.quarantine.clear(_HOST)
    assert (again['cleared'], again['bench_reason']) == (False, None)
    assert again['reason'] == f'{_HOST!r} is not benched'


def _assert_held_for_divergence(scene: _Scene) -> None:
    assert scene.quarantine.is_quarantined(_HOST)
    assert scene.handed_out() is None, 'a divergence bench must keep the host out of the pool'
    assert scene.quarantine.unavailability(_HOST) is None, 'a divergence bench has no RU episode'
    assert scene.row()['quarantine_class'] == 'divergence'


@pytest.mark.asyncio
async def test_a_divergence_after_an_ru_bench_is_not_lifted_by_reprobe(scene: _Scene) -> None:
    scene.bench()
    scene.quarantine.quarantine_divergent(_HOST, _DIVERGENCE)

    await scene.sweep()

    _assert_held_for_divergence(scene)
    assert scene.row()['reason'] == _DIVERGENCE, 'the divergence, not the RU bench, says why'
    assert scene.remotes[_HOST].probes == []
    outcome = await scene.quarantine.clear(_HOST)
    assert (outcome['cleared'], outcome['quarantine_class']) == (True, 'divergence')
    assert scene.handed_out() == _HOST


@pytest.mark.asyncio
async def test_an_ru_bench_after_a_divergence_opens_no_readmittable_episode(scene: _Scene) -> None:
    scene.quarantine.quarantine_divergent(_HOST, _DIVERGENCE)
    scene.bench()

    await scene.sweep()

    _assert_held_for_divergence(scene)


async def _no_sleep(_: float) -> None:
    return None


@pytest.mark.asyncio
async def test_a_parked_strand_after_a_divergence_opens_no_readmittable_episode(
    scene: _Scene,
) -> None:
    allocator = scene.allocator
    assert isinstance(allocator, HostAllocator)
    remote = scene.remotes[_HOST]
    assert isinstance(remote, _Remote)
    lease = allocator.acquire_remote()
    assert lease is not None
    benched_at = scene.clock.now()
    scene.quarantine.quarantine_divergent(_HOST, _DIVERGENCE)
    remote.clean = False
    await allocator.cancel_and_release(lease, sleep=_no_sleep, max_attempts=1)
    assert allocator.is_parked(_HOST)
    # worker.py::_record_parked_strand's call, verbatim in shape.
    scene.quarantine.quarantine_unreachable(
        _HOST, 'verify cancel/probe failed; slot PARKED', scene.clock.now(),
    )

    # A clear while the slot is still unclean frees nothing, yet reports the
    # bench it found and keeps its record.
    parked = await scene.quarantine.clear(_HOST)
    assert (parked['cleared'], parked['quarantine_class']) == (False, 'divergence'), parked
    assert (parked['bench_reason'], parked['benched_since']) == (_DIVERGENCE, benched_at), parked
    assert 'PARKED' in parked['reason'], parked
    _assert_held_for_divergence(scene)
    assert scene.row()['reason'] == _DIVERGENCE, 'a refused clear keeps the record'
    remote.clean = True

    await scene.sweep()

    assert scene.quarantine.is_quarantined(_HOST)
    assert scene.handed_out() is None
    assert scene.quarantine.unavailability(_HOST) is None


@pytest.mark.asyncio
async def test_readmit_host_refuses_a_divergence_bench_on_anything_but_an_operator_clear(
    scene: _Scene,
) -> None:
    benched_at = scene.clock.now()
    scene.quarantine.quarantine_divergent(_HOST, _DIVERGENCE)

    assert scene.quarantine.readmit_host(
        _HOST, now=scene.clock.now(), evidence=RecoveryEvidence.SSH_HEALTH_PROBE,
    ) is False
    assert scene.quarantine.is_quarantined(_HOST)
    row = scene.row()
    assert (row['reason'], row['unavailable_since']) == (_DIVERGENCE, benched_at), (
        'a refused readmission keeps the record'
    )

    assert (await scene.quarantine.clear(_HOST))['cleared'] is True
    scene.bench()
    await scene.sweep()

    assert not scene.quarantine.is_quarantined(_HOST), 'the operator clear dropped the reason'
    assert scene.handed_out() == _HOST


@pytest.mark.asyncio
async def test_a_host_already_in_an_injected_set_is_held_as_divergence(tmp_path: Path) -> None:
    scene = _Scene(tmp_path, shared_set={_HOST})

    scene.bench()
    await scene.sweep()

    assert scene.quarantine.is_quarantined(_HOST)
    row = scene.row()
    assert row['quarantine_class'] == 'divergence'
    assert (row['reason'], row['unavailable_since']) == (None, None), (
        'no reason is fabricated for a host this lane did not bench'
    )


def test_a_divergence_on_a_host_held_from_an_injected_set_records_its_reason(
    tmp_path: Path,
) -> None:
    scene = _Scene(tmp_path, shared_set={_HOST})

    scene.quarantine.quarantine_divergent(_HOST, _DIVERGENCE)

    row = scene.row()
    assert (row['reason'], row['unavailable_since']) == (_DIVERGENCE, scene.clock.now())


def test_a_repeat_divergence_keeps_the_first_benchs_reason_and_time(scene: _Scene) -> None:
    t0 = scene.clock.now()
    scene.quarantine.quarantine_divergent(_HOST, 'first')
    scene.clock.time += 60.0
    scene.quarantine.quarantine_divergent(_HOST, 'second')

    row = scene.row()
    assert (row['reason'], row['unavailable_since'], row['unavailable_secs']) == ('first', t0, 60.0)


@pytest.mark.asyncio
async def test_a_divergence_mid_sweep_skips_the_closed_episode_quietly(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    scene = _Scene(tmp_path, hosts=(_HOST, _OTHER))
    scene.bench(host=_HOST)
    scene.bench(host=_OTHER)
    scene.remotes[_HOST].during_next_health = (
        lambda: scene.quarantine.quarantine_divergent(_OTHER, _DIVERGENCE)
    )

    with caplog.at_level(logging.INFO, logger=_LANE_LOGGER):
        await scene.sweep()

    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == [], (
        'a host whose episode closed mid-sweep is skipped, not reported as a probe error'
    )
    assert scene.remotes[_OTHER].probes == []
    assert scene.row(_OTHER)['quarantine_class'] == 'divergence'
    assert scene.handed_out() == _HOST


def test_an_ru_bench_keeps_a_divergence_benched_host_out_whoever_emptied_the_set(
    tmp_path: Path,
) -> None:
    shared: set[str] = set()
    scene = _Scene(tmp_path, shared_set=shared)
    scene.quarantine.quarantine_divergent(_HOST, _DIVERGENCE)
    shared.discard(_HOST)  # another writer of the shared set, e.g. the task path

    scene.bench()

    assert scene.quarantine.is_quarantined(_HOST)
    assert scene.handed_out() is None
    assert scene.quarantine.unavailability(_HOST) is None, 'still no RU episode'


# ---------------------------------------------------------------------------
# (i) The harness's quarantine set and readmission hook (task 6670)
# ---------------------------------------------------------------------------


def test_an_injected_quarantine_set_is_the_one_written(tmp_path: Path) -> None:
    harness_set: set[str] = set()
    scene = _Scene(tmp_path, shared_set=harness_set)

    scene.bench()

    assert harness_set == {_HOST}
    assert scene.handed_out() is None


@pytest.mark.asyncio
async def test_a_readmission_tells_the_harness(tmp_path: Path) -> None:
    readmitted: list[str] = []
    scene = _Scene(tmp_path, on_host_readmitted=readmitted.append)
    scene.bench()

    await scene.sweep()

    assert readmitted == [_HOST]


@pytest.mark.asyncio
async def test_a_failing_readmission_hook_never_undoes_the_readmission(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    def refuse(name: str) -> None:
        raise RuntimeError(f'task pool refused {name}')

    scene = _Scene(tmp_path, on_host_readmitted=refuse)
    scene.bench()

    with caplog.at_level(logging.ERROR, logger=_LANE_LOGGER):
        await scene.sweep()

    assert not scene.quarantine.is_quarantined(_HOST)
    assert scene.handed_out() == _HOST
    assert any('on_host_readmitted hook raised' in r.getMessage() for r in caplog.records)


# ---------------------------------------------------------------------------
# (j) Battery-aware admission (task 9050)
# ---------------------------------------------------------------------------

_DRAINING = 'BAT1\t30\tDischarging'


def _local_runner() -> object:
    return object()


def _no_turn_runner(entry: VerifyRunnerConfig) -> RemoteRunner:
    raise AssertionError(f'no task turn is dispatched to {entry.name!r} here')


@pytest.fixture
def gated(tmp_path: Path) -> _Scene:
    scene = _Scene(tmp_path)
    scene.adopt_battery_gate()
    return scene


@pytest.mark.asyncio
async def test_a_host_draining_below_the_floor_is_benched_as_power_on_both_tiers(
    tmp_path: Path,
) -> None:
    shared: set[str] = set()
    gated = _Scene(tmp_path, shared_set=shared)
    gated.adopt_battery_gate()
    gated.report_battery(_DRAINING)

    await gated.sweep()

    assert gated.handed_out() is None
    assert gated.allocator is not None
    lease = await gated.allocator.acquire(_local_runner, policy='prefer_remote')
    assert lease is not None and lease.is_local
    assert lease.reason is RunnerReason.REMOTE_QUARANTINED
    pool = HostPool(
        [_runner_entry(_HOST)], runner_for=_no_turn_runner, quarantine=shared,
        on_unavailable=gated.quarantine.bench,
    )
    assert pool.policy(_HOST, OrchestratorConfig(project_root=gated.tmp_path)).slots == 0
    row = gated.row()
    assert (row['quarantine_class'], row['kind']) == ('power', 'power')
    assert 'BAT1 Discharging 30%' in row['reason']


@pytest.mark.asyncio
async def test_a_power_bench_readmits_only_at_the_readmit_level(tmp_path: Path) -> None:
    readmitted: list[str] = []
    scene = _Scene(tmp_path, on_host_readmitted=readmitted.append)
    scene.adopt_battery_gate()
    scene.report_battery(_DRAINING)
    await scene.sweep()

    scene.report_battery('BAT1\t45\tDischarging')
    await scene.sweep()
    assert scene.handed_out() is None
    assert readmitted == []

    scene.report_battery('BAT1\t60\tDischarging')
    await scene.sweep()
    assert scene.handed_out() == _HOST
    assert readmitted == [_HOST]


@pytest.mark.asyncio
async def test_a_power_bench_readmits_once_charging_at_the_floor(gated: _Scene) -> None:
    gated.report_battery(_DRAINING)
    await gated.sweep()
    assert gated.quarantine.is_quarantined(_HOST)

    gated.report_battery('BAT1\t41\tCharging')
    await gated.sweep()

    assert gated.handed_out() == _HOST


@pytest.mark.asyncio
async def test_a_host_without_a_battery_is_never_benched_and_recovers_as_before(
    gated: _Scene,
) -> None:
    for _ in range(4):
        await gated.sweep()
        assert not gated.quarantine.is_quarantined(_HOST)

    gated.bench()
    await gated.sweep()

    assert gated.remotes[_HOST].probes == ['health']
    assert gated.handed_out() == _HOST


@pytest.mark.asyncio
async def test_a_held_power_bench_files_no_l1(gated: _Scene) -> None:
    gated.report_battery(_DRAINING)

    for _ in range(6):
        await gated.sweep(advance=600.0)

    assert gated.quarantine.is_quarantined(_HOST)
    assert gated.open_l1s() == []
    assert [e for e in gated.escalations.get_pending() if e.category == 'verify_host_unreachable'] == []


@pytest.mark.asyncio
async def test_an_unreachable_bench_back_on_ssh_but_low_stays_out_as_power(gated: _Scene) -> None:
    gated.bench()
    gated.report_battery('BAT1\t5\tCharging')

    await gated.sweep()

    assert gated.remotes[_HOST].probes == ['health']
    assert gated.handed_out() is None
    row = gated.row()
    assert (row['quarantine_class'], row['kind']) == ('power', 'power')
    assert 'BAT1 Charging 5%' in row['reason']


@pytest.mark.asyncio
async def test_a_host_whose_power_read_is_unreachable_is_not_benched_by_the_watch(
    gated: _Scene,
) -> None:
    gated.report_battery(_DRAINING)
    gated.remotes[_HOST].power_reachable = False

    await gated.sweep()

    assert not gated.quarantine.is_quarantined(_HOST)
    assert gated.handed_out() == _HOST


@pytest.mark.asyncio
async def test_the_operator_clear_of_a_power_bench_reads_no_power(gated: _Scene) -> None:
    gated.report_battery(_DRAINING)
    await gated.sweep()
    reads = gated.remotes[_HOST].power_reads

    outcome = await gated.quarantine.clear(_HOST)

    assert (outcome['cleared'], outcome['quarantine_class']) == (True, 'power')
    assert gated.remotes[_HOST].power_reads == reads
    assert gated.handed_out() == _HOST


@pytest.mark.asyncio
async def test_a_host_the_watch_benches_is_not_read_again_in_the_same_sweep(gated: _Scene) -> None:
    gated.report_battery(_DRAINING)

    await gated.sweep()

    assert gated.quarantine.is_quarantined(_HOST)
    assert gated.remotes[_HOST].power_reads == 1


@pytest.mark.asyncio
async def test_a_held_power_bench_shows_its_latest_reading_and_keeps_its_streak(
    gated: _Scene,
) -> None:
    gated.report_battery(_DRAINING)
    await gated.sweep()
    streak = gated.row()['streak']

    for level in (45, 44, 43):
        gated.report_battery(f'BAT1\t{level}\tDischarging')
        await gated.sweep()
        row = gated.row()
        assert f'BAT1 Discharging {level}%' in row['reason']
        assert row['streak'] == streak

    assert gated.handed_out() is None


@pytest.mark.asyncio
async def test_a_recovered_ru_bench_whose_battery_read_is_unreachable_stays_out_as_ru(
    gated: _Scene,
) -> None:
    gated.bench()
    gated.remotes[_HOST].power_reachable = False

    await gated.sweep()

    assert gated.remotes[_HOST].probes == ['health']
    assert gated.handed_out() is None
    assert (gated.row()['quarantine_class'], gated.row()['kind']) == ('ru', 'transport')


@pytest.mark.asyncio
async def test_a_power_bench_gone_unreachable_says_so_and_since_when(gated: _Scene) -> None:
    gated.report_battery(_DRAINING)
    await gated.sweep()
    gated.remotes[_HOST].power_reachable = False

    await gated.sweep()
    reason = gated.row()['reason']
    await gated.sweep(advance=600.0)

    assert reason.startswith('unreachable since ')
    assert 'last reading: battery BAT1 Discharging 30%' in reason
    assert gated.row()['reason'] == reason, 'the since-time is the first unreached read'
    assert gated.handed_out() is None
    assert gated.open_l1s() == []

    gated.remotes[_HOST].power_reachable = True
    gated.report_battery('BAT1\t45\tDischarging')
    await gated.sweep()
    assert 'BAT1 Discharging 45%' in gated.row()['reason']
    assert 'unreachable' not in gated.row()['reason']


@pytest.mark.asyncio
async def test_a_bench_a_dispatch_records_during_the_watch_read_is_kept(gated: _Scene) -> None:
    gated.bench('gate')
    await gated.sweep()
    assert not gated.quarantine.is_quarantined(_HOST), 'a first skew bench readmits on ensure-gate'
    gated.report_battery(_DRAINING)

    async def sticky_skew_bench() -> None:
        gated.bench('gate')

    gated.remotes[_HOST].during_next_power_read = sticky_skew_bench
    await gated.sweep()

    row = gated.row()
    assert (row['quarantine_class'], row['kind'], row['sticky']) == ('skew', 'gate', True)


@pytest.mark.asyncio
async def test_an_operator_clear_during_the_readmission_read_is_not_undone(gated: _Scene) -> None:
    gated.bench()
    gated.report_battery('BAT1\t45\tDischarging')

    async def operator_clear() -> None:
        await gated.quarantine.clear(_HOST)

    gated.remotes[_HOST].during_next_power_read = operator_clear
    await gated.sweep()

    assert not gated.quarantine.is_quarantined(_HOST)
    assert gated.handed_out() == _HOST


# ---------------------------------------------------------------------------
# (k) The ssh target an L1 names is the held RemoteRunner's (task 7753)
# ---------------------------------------------------------------------------

_SSH_TARGET = 'leo-laptop'


async def _answer_ssh_unreadably(argv: list[str], *, cwd: Any = None) -> tuple[int, str, str]:
    return 0, 'not a reap stamp', ''


def _over_a_remote_runner(scene: _Scene) -> RemoteRunner:
    """Put *scene* over a real RemoteRunner whose ssh target is not its name; no config is adopted."""
    runner = gated_remote_runner(
        name=_HOST, ssh_host=_SSH_TARGET, git_remote=_HOST, cwd=scene.tmp_path,
        run=_answer_ssh_unreadably,
    )
    scene.allocator = scene.quarantine.allocator_over([runner])
    return runner


def test_the_unreachable_l1_names_the_probe_of_the_held_remote_runner(scene: _Scene) -> None:
    runner = _over_a_remote_runner(scene)

    for _ in range(3):
        scene.bench()

    [l1] = scene.open_l1s()
    assert f'SSH target: {_SSH_TARGET}\n' in l1.detail
    assert f'Health probe: {shlex.join(runner.health_probe.argv)}\n' in l1.detail


@pytest.mark.asyncio
async def test_the_gate_reaper_l1_names_the_ssh_target_of_the_held_remote_runner(
    scene: _Scene,
) -> None:
    _over_a_remote_runner(scene)

    await scene.sweep()
    for _ in range(2):
        await scene.sweep(advance=HostQuarantine.GATE_REAP_INTERVAL_SECS)

    [alarm] = scene.escalations.get_by_task('__gate_reaper_stale__laptop', status='pending')
    assert f'SSH target: {_SSH_TARGET}\n' in alarm.detail


@pytest.mark.asyncio
@pytest.mark.defect('review:11735:aa6355289e96')
async def test_retiring_a_host_resolves_its_gate_reaper_alarm(scene: _Scene) -> None:
    _over_a_remote_runner(scene)
    await scene.sweep()
    for _ in range(2):
        await scene.sweep(advance=HostQuarantine.GATE_REAP_INTERVAL_SECS)
    [alarm] = scene.escalations.get_by_task('__gate_reaper_stale__laptop', status='pending')

    scene.reload([_disabled()])

    assert scene.escalations.get_by_task('__gate_reaper_stale__laptop', status='pending') == []
    [resolved] = [esc for esc in scene.escalations.get_by_task(alarm.task_id) if esc.id == alarm.id]
    assert 'host_retired' in (resolved.resolution or '')
    [retired] = scene.events.of(EventType.verify_host_retired)
    assert retired['resolved_alarms'] == 1


@pytest.mark.asyncio
@pytest.mark.defect('review:11735:aa6355289e96')
async def test_a_retire_during_a_reaper_launch_files_no_gate_reaper_alarm(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch,
) -> None:
    runner = _over_a_remote_runner(scene)
    await scene.sweep()
    await scene.sweep(advance=HostQuarantine.GATE_REAP_INTERVAL_SECS)
    launch = runner.launch_remote_reapers

    async def launch_then_retire() -> Any:
        reading = await launch()
        scene.reload([_disabled()])
        return reading

    monkeypatch.setattr(runner, 'launch_remote_reapers', launch_then_retire)
    await scene.sweep(advance=HostQuarantine.GATE_REAP_INTERVAL_SECS)

    assert _names(scene) == ['local']
    assert scene.escalations.get_by_task('__gate_reaper_stale__laptop', status='pending') == []


# ---------------------------------------------------------------------------
# (l) The live roster: a config reload admits, drains and retires hosts (task 11735)
# ---------------------------------------------------------------------------

_BOX = 'box'


def _disabled(name: str = _HOST) -> VerifyRunnerConfig:
    return _runner_entry(name, enabled=False)


def _busy(scene: _Scene, host: str = _HOST) -> Any:
    assert isinstance(scene.allocator, HostAllocator)
    lease = scene.allocator.acquire_remote(name=host)
    assert lease is not None
    return lease


def _names(scene: _Scene) -> list[str]:
    return [row['name'] for row in scene.quarantine.host_states(scene.clock.now())]


@pytest.fixture
def bare(tmp_path: Path) -> _Scene:
    return _Scene(tmp_path, hosts=())


def test_an_admitted_host_is_free_but_benched_in_class_admission(bare: _Scene) -> None:
    bare.reload([_runner_entry(_BOX)])

    row = bare.row(_BOX)
    assert (row['slot_state'], row['quarantined'], row['quarantine_class']) == (
        'free', True, 'admission',
    )
    assert row['membership'] == 'active'
    assert bare.handed_out() is None, 'an admission bench is never handed out'
    assert bare.events.of(EventType.verify_host_admitted) == [{'host': _BOX, 'action': 'admit'}]


@pytest.mark.asyncio
async def test_an_admitted_host_joins_once_ensure_gate_passes_and_it_probes_clean(
    bare: _Scene,
) -> None:
    bare.reload([_runner_entry(_BOX)])

    await bare.sweep()

    assert bare.remotes[_BOX].probes == ['ensure']
    assert not bare.quarantine.is_quarantined(_BOX)
    assert bare.quarantine.unavailability(_BOX) is None
    assert bare.handed_out() == _BOX


_AMPLE_DISK = HostDiskReading(path='/w', free_bytes=2, floor_bytes=1)


class _HostWhoseCancelFails:
    """The ssh of one verify host whose cancel RPC fails; ``stale_runs`` says whether the verify outlived it."""

    def __init__(self) -> None:
        self.stale_runs = True
        self.verify_started = asyncio.Event()
        self.verify_ends = asyncio.Event()

    async def __call__(self, argv: list[str], *, cwd: Any = None) -> tuple[int, str, str]:
        command = argv[-1]
        if 'pgrep' in command:
            return (0 if self.stale_runs else 1), '', ''
        if 'cancel-verify' in command:
            return 1, '', 'connection lost'
        if 'host-disk' in command:
            return 0, json.dumps(_AMPLE_DISK.to_wire()), ''
        if 'verify-merge' in command:
            self.verify_started.set()
            await self.verify_ends.wait()
            return 255, '', 'connection lost'
        return 0, '', ''


async def _retire_with_a_failed_cancel(
    scene: _Scene, host: _HostWhoseCancelFails, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Lease the host over a real RemoteRunner, retire it mid-verify and fail the cancel."""

    def build(entry: VerifyRunnerConfig) -> RemoteRunner:
        return gated_remote_runner(
            name=entry.name, ssh_host=entry.ssh_host, git_remote=entry.git_remote,
            cwd=scene.tmp_path, run=host,
        )

    monkeypatch.setattr(scene, '_build_runner', build)
    scene.allocator = scene.quarantine.allocator_over([build(_runner_entry(_HOST))])
    lease = _busy(scene)
    verify = asyncio.create_task(
        lease.runner.run_merge_verify('abc123', fast_spec()),
    )
    await wait_responsive(host.verify_started.wait(), label='the leased verify reaches the host')
    scene.reload([_disabled()])
    assert isinstance(scene.allocator, HostAllocator)
    assert await scene.allocator.cancel_and_release(lease, max_attempts=0) is False
    host.verify_ends.set()
    await asyncio.gather(verify, return_exceptions=True)
    assert _names(scene) == ['local']


@pytest.mark.asyncio
@pytest.mark.defect('review:11735:e9d4dfd10aa5')
async def test_a_host_whose_cancel_failed_is_readmitted_only_once_that_verify_has_ended(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch,
) -> None:
    host = _HostWhoseCancelFails()
    await _retire_with_a_failed_cancel(scene, host, monkeypatch)
    scene.reload([_runner_entry(_HOST)])
    scene.reload([_disabled()])
    scene.reload([_runner_entry(_HOST)])

    await scene.sweep()

    assert scene.row()['quarantine_class'] == 'admission'
    refused = await scene.quarantine.clear(_HOST)
    assert refused['cleared'] is False
    assert 'may still be running there' in refused['reason']
    assert scene.handed_out() is None

    host.stale_runs = False
    await scene.sweep()

    assert scene.handed_out() == _HOST


@pytest.mark.asyncio
@pytest.mark.defect('review:11735:e9d4dfd10aa5')
@pytest.mark.defect('review:11735:78574205ce6d')
@pytest.mark.parametrize('kind', ['no_verdict', 'gate', 'host_disk_pressure', 'transport'])
async def test_a_later_bench_of_another_class_does_not_hide_the_verify_whose_cancel_failed(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, kind: RunnerUnavailableKind,
) -> None:
    host = _HostWhoseCancelFails()
    await _retire_with_a_failed_cancel(scene, host, monkeypatch)
    scene.reload([_runner_entry(_HOST)])
    scene.bench(kind)

    refused = await scene.quarantine.clear(_HOST)
    assert (refused['cleared'], 'may still be running there' in refused['reason']) == (False, True)
    await scene.sweep()

    assert scene.handed_out() is None
    assert scene.row()['quarantine_class'] == 'admission'

    host.stale_runs = False
    await scene.sweep()

    assert scene.handed_out() == _HOST


@pytest.mark.asyncio
@pytest.mark.defect('review:11735:78574205ce6d')
async def test_a_power_bench_does_not_hide_the_verify_whose_cancel_failed(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch,
) -> None:
    host = _HostWhoseCancelFails()
    await _retire_with_a_failed_cancel(scene, host, monkeypatch)
    scene.reload([_runner_entry(_HOST)])
    scene.quarantine.quarantine_unreachable(
        _HOST, 'BAT0 Discharging 30%', scene.clock.now(), kind='power',
    )
    assert scene.row()['quarantine_class'] == 'power'

    refused = await scene.quarantine.clear(_HOST)
    assert (refused['cleared'], 'may still be running there' in refused['reason']) == (False, True)
    await scene.sweep()

    assert scene.handed_out() is None
    assert scene.row()['quarantine_class'] == 'admission'

    host.stale_runs = False
    await scene.sweep()

    assert scene.handed_out() == _HOST


@pytest.mark.asyncio
async def test_the_operator_clear_of_a_divergence_bench_is_refused_while_a_cancelled_verify_may_run(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch,
) -> None:
    host = _HostWhoseCancelFails()
    await _retire_with_a_failed_cancel(scene, host, monkeypatch)
    scene.reload([_runner_entry(_HOST)])
    scene.quarantine.quarantine_divergent(_HOST, _DIVERGENCE)

    assert (await scene.quarantine.clear(_HOST))['cleared'] is False
    assert scene.handed_out() is None

    host.stale_runs = False
    assert (await scene.quarantine.clear(_HOST))['cleared'] is True
    assert scene.handed_out() == _HOST


@pytest.mark.asyncio
async def test_a_retire_while_the_cancelled_verify_is_probed_leaves_no_record(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch,
) -> None:
    host = _HostWhoseCancelFails()
    await _retire_with_a_failed_cancel(scene, host, monkeypatch)
    scene.adopt(after_n=1, after_secs=1.0)
    scene.reload([_runner_entry(_HOST)])
    scene.bench('no_verdict')
    assert scene.allocator is not None

    async def retire_then_answer(request_id: str) -> bool:
        scene.reload([_disabled()])
        return False

    monkeypatch.setattr(
        scene.allocator.remote_runner(_HOST), 'request_has_ended', retire_then_answer,
    )
    await scene.sweep()

    assert _names(scene) == ['local']
    assert scene.quarantine.unavailability(_HOST) is None
    assert scene.open_l1s() == []


@pytest.mark.asyncio
async def test_the_operator_clear_of_an_admission_bench_needs_ensure_gate(bare: _Scene) -> None:
    bare.reload([_runner_entry(_BOX)])
    bare.remotes[_BOX].gate_error = RunnerUnavailable('gate build failed', kind='gate')

    refused = await bare.quarantine.clear(_BOX)

    assert (refused['cleared'], refused['reason']) == (
        False, 'ensure-gate does not pass there (gate): gate build failed',
    )
    assert bare.handed_out() is None

    bare.remotes[_BOX].gate_error = None
    assert (await bare.quarantine.clear(_BOX))['cleared'] is True
    assert bare.handed_out() == _BOX


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['no_verdict', 'gate', 'host_disk_pressure', 'transport'])
async def test_a_later_bench_of_another_class_does_not_readmit_a_host_whose_gate_never_passed(
    bare: _Scene, kind: RunnerUnavailableKind,
) -> None:
    bare.reload([_runner_entry(_BOX)])
    bare.remotes[_BOX].gate_error = RunnerUnavailable('gate build failed', kind='gate')
    for _ in range(2):
        bare.bench(kind, host=_BOX)

    refused = await bare.quarantine.clear(_BOX)
    await bare.sweep()

    assert refused['cleared'] is False
    assert bare.handed_out() is None
    assert bare.remotes[_BOX].probes == ['ensure', 'ensure']
    row = bare.row(_BOX)
    assert (row['quarantine_class'], row['sticky']) == ('admission', False)
    assert bare.events.of(EventType.verify_host_skew) == []

    bare.remotes[_BOX].gate_error = None
    await bare.sweep()

    assert bare.handed_out() == _BOX


@pytest.mark.asyncio
async def test_a_retire_during_the_battery_read_benches_nothing(gated: _Scene) -> None:
    gated.report_battery(_DRAINING)

    async def retire() -> None:
        gated.reload([_disabled()])

    gated.remotes[_HOST].during_next_power_read = retire

    await gated.sweep()

    assert _names(gated) == ['local']
    assert gated.events.of(EventType.verify_host_bench_ignored) == []


@pytest.mark.asyncio
async def test_an_admission_whose_gate_fails_alarms_once_and_recovers_on_ensure_gate(
    bare: _Scene,
) -> None:
    bare.adopt(after_n=3, after_secs=600.0)
    bare.reload([_runner_entry(_BOX)])
    bare.remotes[_BOX].gate_error = RunnerUnavailable('gate build failed', kind='gate')

    await bare.sweep(advance=599.0)
    assert bare.open_l1s() == []
    for _ in range(3):
        await bare.sweep(advance=60.0)

    [l1] = bare.open_l1s()
    assert l1.category == 'verify_host_unreachable'
    assert 'not admitted' in l1.summary and 'gate build failed' in l1.summary
    assert 'ensure-gate' in l1.suggested_action
    assert 'SSH connectivity' not in l1.suggested_action
    row = bare.row(_BOX)
    assert row['quarantine_class'] == 'admission'
    assert 'gate build failed' in row['reason']
    assert bare.handed_out() is None

    bare.remotes[_BOX].gate_error = None
    await bare.sweep()

    assert bare.handed_out() == _BOX
    [resolved] = [esc for esc in bare.escalations.get_by_task(l1.task_id) if esc.id == l1.id]
    assert 'ensure_gate' in (resolved.resolution or '')
    assert bare.events.of(EventType.verify_host_recovered)[-1]['evidence'] == 'ensure_gate'


def test_a_free_host_retired_leaves_at_once(scene: _Scene) -> None:
    scene.reload([_disabled()])

    assert _names(scene) == ['local']
    assert scene.allocator is not None and scene.allocator.remote_runner(_HOST) is None
    assert scene.events.of(EventType.verify_host_retired) == [
        {'host': _HOST, 'drained_secs': 0.0, 'parked_at_retire': False, 'resolved_alarms': 0},
    ]


@pytest.mark.asyncio
async def test_a_busy_host_retired_drains_until_its_lease_is_released(scene: _Scene) -> None:
    lease = _busy(scene)
    retired_at = scene.clock.now()

    scene.reload([_disabled()])

    row = scene.row()
    assert (row['membership'], row['draining_since'], row['slot_state']) == (
        'draining', retired_at, 'busy',
    )
    assert scene.events.of(EventType.verify_host_retiring) == [{'host': _HOST}]
    assert scene.events.of(EventType.verify_host_retired) == []

    scene.clock.time += 90.0
    assert scene.allocator is not None
    await scene.allocator.release(lease)

    assert _names(scene) == ['local']
    assert scene.events.of(EventType.verify_host_retired) == [
        {'host': _HOST, 'drained_secs': 90.0, 'parked_at_retire': False, 'resolved_alarms': 0},
    ]


@pytest.mark.asyncio
async def test_a_draining_host_whose_cancel_fails_leaves_without_parking(scene: _Scene) -> None:
    lease = _busy(scene)
    scene.reload([_disabled()])
    assert scene.allocator is not None

    assert await scene.allocator.cancel_and_release(lease, max_attempts=0) is False
    scene.quarantine.quarantine_unreachable(
        _HOST, 'verify cancel/probe failed; slot PARKED', scene.clock.now(),
    )

    assert _names(scene) == ['local']
    assert scene.quarantine.unavailability(_HOST) is None
    [retired] = scene.events.of(EventType.verify_host_retired)
    assert retired['parked_at_retire'] is True


def test_retiring_a_benched_host_forgets_its_bench_and_resolves_its_alarm(scene: _Scene) -> None:
    scene.adopt(after_n=1, after_secs=0.0)
    scene.bench()
    [l1] = scene.open_l1s()

    scene.reload([_disabled()])

    assert scene.quarantine.unavailability(_HOST) is None
    assert _HOST not in scene.quarantine.quarantined_hosts()
    assert scene.open_l1s() == []
    [resolved] = [esc for esc in scene.escalations.get_by_task(l1.task_id) if esc.id == l1.id]
    assert 'host_retired' in (resolved.resolution or '')
    [retired] = scene.events.of(EventType.verify_host_retired)
    assert retired['resolved_alarms'] == 1
    assert scene.events.of(EventType.verify_host_recovered) == [], 'a retirement is no recovery'


@pytest.mark.asyncio
@pytest.mark.defect('review:11735:ec3e423a17fd')
async def test_a_retire_during_a_failed_reprobe_files_no_alarm_for_the_retired_host(
    scene: _Scene,
) -> None:
    scene.adopt(after_n=1, after_secs=0.0)
    scene.bench()
    [l1] = scene.open_l1s()
    scene.remotes[_HOST].healthy = False

    def retire_mid_probe() -> None:
        scene.reload([_disabled()])

    scene.remotes[_HOST].during_next_health = retire_mid_probe

    await scene.sweep()

    assert scene.remotes[_HOST].probes == ['health'], 'the probe was in flight when the retire landed'
    assert scene.open_l1s() == []
    assert scene.quarantine.unavailability(_HOST) is None
    assert _names(scene) == ['local']
    [retired] = scene.events.of(EventType.verify_host_retired)
    assert retired['resolved_alarms'] == 1


@pytest.mark.asyncio
async def test_a_draining_host_enabled_again_keeps_its_lease(scene: _Scene) -> None:
    lease = _busy(scene)
    scene.reload([_disabled()])

    scene.reload([_runner_entry(_HOST)])

    row = scene.row()
    assert (row['membership'], row['draining_since'], row['slot_state']) == ('active', None, 'busy')
    assert scene.events.of(EventType.verify_host_admitted) == [{'host': _HOST, 'action': 'undrain'}]
    assert scene.allocator is not None
    await scene.allocator.release(lease)
    assert scene.row()['slot_state'] == 'free'
    assert scene.events.of(EventType.verify_host_retired) == []


def test_a_retune_changes_no_slot_state_and_says_what_changed(scene: _Scene) -> None:
    scene.reload([_runner_entry(_HOST, task_slots=2)])

    row = scene.row()
    assert (row['slot_state'], row['quarantined'], row['membership']) == ('free', False, 'active')
    assert scene.events.of(EventType.verify_host_retuned) == [
        {'host': _HOST, 'changed_fields': ['task_slots']},
    ]


def _request_bench(scene: _Scene, sink: str, host: str) -> str:
    if sink == 'bench':
        scene.bench(host=host)
        return 'boom'
    scene.quarantine.quarantine_divergent(host, _DIVERGENCE)
    return _DIVERGENCE


@pytest.mark.parametrize('sink', ['bench', 'divergent'])
def test_a_bench_for_a_draining_host_records_nothing(scene: _Scene, sink: str) -> None:
    _busy(scene)
    scene.reload([_disabled()])

    reason = _request_bench(scene, sink, _HOST)

    assert scene.quarantine.unavailability(_HOST) is None
    assert not scene.quarantine.is_quarantined(_HOST)
    assert scene.events.of(EventType.verify_host_bench_ignored) == [
        {'host': _HOST, 'membership': 'draining', 'reason': reason},
    ]


@pytest.mark.parametrize('sink', ['bench', 'divergent'])
def test_a_bench_for_a_host_the_allocator_does_not_manage_records_nothing(
    scene: _Scene, sink: str,
) -> None:
    reason = _request_bench(scene, sink, 'nowhere')

    assert scene.quarantine.unavailability('nowhere') is None
    assert not scene.quarantine.is_quarantined('nowhere')
    assert _names(scene) == ['local', _HOST]
    assert scene.events.of(EventType.verify_host_bench_ignored) == [
        {'host': 'nowhere', 'membership': 'unmanaged', 'reason': reason},
    ]


def test_a_bench_before_any_allocator_is_built_is_still_recorded(scene: _Scene) -> None:
    scene.allocator = None

    scene.quarantine.quarantine_unreachable('nowhere', 'boom', scene.clock.now())

    assert scene.quarantine.unavailability('nowhere') is not None
    assert scene.events.of(EventType.verify_host_bench_ignored) == []


# ---------------------------------------------------------------------------
# 15764: how long a benched host keeps the workstation back under local_last_resort
# ---------------------------------------------------------------------------

_LAST_RESORT = LocalLastResort(after_secs=600.0)
_A_MOMENT = 1.0


async def _workstation_grant(scene: _Scene) -> RunnerReason | None:
    """Why local_last_resort gives out the workstation now, None while it waits; the slot is given back."""
    assert isinstance(scene.allocator, HostAllocator)
    lease = await scene.allocator.acquire(_local_runner, policy=_LAST_RESORT)
    if lease is None:
        return None
    assert lease.is_local, lease
    await scene.allocator.release(lease)
    return lease.reason


async def _assert_grace_ends_in(scene: _Scene, secs: float) -> None:
    scene.clock.time += secs - _A_MOMENT
    assert await _workstation_grant(scene) is None
    scene.clock.time += _A_MOMENT
    assert await _workstation_grant(scene) is RunnerReason.LOCAL_LAST_RESORT


def _bench_as(scene: _Scene, kind: BenchKind, *, host: str = _HOST) -> None:
    scene.quarantine.quarantine_unreachable(host, 'boom', scene.clock.now(), kind=kind)


@pytest.mark.parametrize('kind', ['transport', 'gate', 'host_disk_pressure', 'power', 'admission'])
@pytest.mark.asyncio
async def test_a_bench_of_every_class_keeps_the_workstation_back_for_the_grace(
    scene: _Scene, kind: BenchKind,
) -> None:
    _bench_as(scene, kind)

    await _assert_grace_ends_in(scene, 600.0)


@pytest.mark.asyncio
async def test_a_divergence_bench_keeps_the_workstation_back_for_the_grace(scene: _Scene) -> None:
    scene.quarantine.quarantine_divergent(_HOST, _DIVERGENCE)

    await _assert_grace_ends_in(scene, 600.0)


@pytest.mark.asyncio
async def test_a_bench_that_changes_class_keeps_its_first_date(scene: _Scene) -> None:
    _bench_as(scene, 'transport')
    scene.clock.time += 400.0
    _bench_as(scene, 'power')

    await _assert_grace_ends_in(scene, 200.0)


async def _bench_and_readmit(scene: _Scene, *, out_for: float) -> None:
    scene.bench()
    await scene.sweep(advance=out_for)
    assert not scene.quarantine.is_quarantined(_HOST), 'precondition: the sweep re-admitted it'


@pytest.mark.defect('review:15764:abf3479d5366')
@pytest.mark.asyncio
async def test_a_host_benched_again_before_it_gave_a_verdict_keeps_its_first_date(scene: _Scene) -> None:
    await _bench_and_readmit(scene, out_for=120.0)
    await _bench_and_readmit(scene, out_for=120.0)
    scene.bench()

    await _assert_grace_ends_in(scene, 360.0)


@pytest.mark.asyncio
async def test_a_verdict_between_two_benches_gives_the_second_a_fresh_grace(scene: _Scene) -> None:
    await _bench_and_readmit(scene, out_for=500.0)
    scene.quarantine.note_verdict(_HOST)
    scene.bench()

    await _assert_grace_ends_in(scene, 600.0)


@pytest.mark.asyncio
async def test_a_verdict_from_a_host_benched_while_it_verified_dates_it_from_that_bench(scene: _Scene) -> None:
    await _bench_and_readmit(scene, out_for=500.0)
    _bench_as(scene, 'power')
    scene.clock.time += 100.0
    scene.quarantine.note_verdict(_HOST)

    await _assert_grace_ends_in(scene, 500.0)


@pytest.mark.asyncio
async def test_an_operator_clear_gives_the_next_bench_a_fresh_grace(scene: _Scene) -> None:
    await _bench_and_readmit(scene, out_for=500.0)
    scene.bench()
    assert (await scene.quarantine.clear(_HOST))['cleared'] is True
    scene.bench()

    await _assert_grace_ends_in(scene, 600.0)


@pytest.mark.asyncio
async def test_a_laptop_out_for_hours_stops_counting_but_a_fresh_bench_beside_it_does_not(
    tmp_path: Path,
) -> None:
    scene = _Scene(tmp_path, hosts=(_HOST, _OTHER))
    _bench_as(scene, 'power')
    scene.clock.time += 4 * 3600.0
    scene.bench(host=_OTHER)
    scene.clock.time += 60.0

    await _assert_grace_ends_in(scene, 540.0)


@pytest.mark.asyncio
async def test_a_host_held_from_an_injected_set_never_keeps_the_workstation_back(tmp_path: Path) -> None:
    scene = _Scene(tmp_path, shared_set={_HOST})

    assert await _workstation_grant(scene) is RunnerReason.LOCAL_LAST_RESORT
