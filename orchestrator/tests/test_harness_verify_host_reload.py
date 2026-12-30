"""A config reload admits, drains, retires and retunes verify hosts without a restart (task 11735).

The harness reconcile of plans/verify-host-roster-and-rented-trial-prd.md §6.3:
Harness.reload_config plans the host changes from the live and freshly loaded
runner lists, writes the plan's runners into the reloaded config, and applies
the plan to the task-side HostPool and to the merge lane in the same turn.
The rows named below are the PRD's boundary rows.

The merge worker is real; no remote host is reached: no case dispatches a
verify, and the reprobe sweep sleeps for minutes before its first probe.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
import pytest_asyncio
from _gate_fixtures import TEST_DEPLOYED_SHA
from _git_fixtures import seed_repo
from _host_health_helpers import until

from orchestrator.config import GitConfig, OrchestratorConfig, VerifyRunnerConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.harness import Harness
from orchestrator.verify_admission_gate import AdmissionPlan
from orchestrator.verify_host_roster_file import ROSTER_FILE_ENV
from orchestrator.verify_hosts import HostPool
from orchestrator.verify_runner import HostAllocator, HostLease

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.medium]

_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', remote='origin',
    worktree_dir='.worktrees', push_after_advance=False,
)
_LAPTOP = 'laptop'
_BOX = 'box'


@pytest.fixture(autouse=True)
def _fleet_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """No heartbeat from a started merge worker lands in the live data/fleet."""
    monkeypatch.setenv('ORCH_FLEET_DIR', str(tmp_path / 'fleet'))


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


def _laptop(**overrides: Any) -> VerifyRunnerConfig:
    fields: dict[str, Any] = {
        'name': _LAPTOP, 'ssh_host': 'laptop.invalid', 'git_remote': 'laptop-remote',
        'df_checkout_path': '/home/laptop/dark-factory',
    }
    return VerifyRunnerConfig(**{**fields, **overrides})


def _box(**overrides: Any) -> VerifyRunnerConfig:
    fields: dict[str, Any] = {
        'name': _BOX, 'ssh_host': 'box.invalid', 'git_remote': 'box-remote',
        'df_checkout_path': '/srv/box/dark-factory',
    }
    return VerifyRunnerConfig(**{**fields, **overrides})


def _config(repo: Path, runners: Sequence[VerifyRunnerConfig]) -> OrchestratorConfig:
    return OrchestratorConfig(
        project_root=repo, git=_GIT, verify_runners=list(runners),
        verify_host_unreachable_escalate_after_n=1,
        verify_admission_order='arrival', verify_admission_task_slots=1,
    )


class _Rig:
    """One harness under test and the only place this file reads its internals."""

    def __init__(self, repo: Path, tmp_path: Path, harness: Harness) -> None:
        self.repo = repo
        self.harness = harness
        self.events = EventStore(tmp_path / f'events-{id(harness)}.db', 'run-test-11735')
        harness.event_store = self.events

    @property
    def pool(self) -> HostPool:
        return self.harness._host_pool

    def allocator(self) -> HostAllocator:
        worker = self.harness._merge_worker
        assert worker is not None, 'the merge worker is not started'
        return worker.ensure_host_allocator(self.harness.config)

    def rows(self) -> dict[str, dict[str, Any]]:
        worker = self.harness._merge_worker
        assert worker is not None, 'the merge worker is not started'
        return {row['name']: row for row in worker.snapshot()['hosts']}

    def speculation_hosts(self) -> int:
        return self.harness._verify_hosts

    def event_data(self, event_type: EventType) -> list[dict[str, Any]]:
        return [row['data'] for row in self.events.fetch_events_by_type(event_type)]

    async def reload(self, runners: Sequence[VerifyRunnerConfig]) -> dict[str, Any]:
        with patch('orchestrator.harness.load_config', return_value=_config(self.repo, runners)):
            return await self.harness.reload_config()

    @asynccontextmanager
    async def running(self) -> AsyncIterator[_Rig]:
        await self.harness._start_merge_worker()
        await self.harness._launch_merge_worker_loop()
        try:
            yield self
        finally:
            await self.harness._stop_merge_worker()


def _rig(
    repo: Path, tmp_path: Path, runners: Sequence[VerifyRunnerConfig], *,
    deployed_sha: Any = TEST_DEPLOYED_SHA,
) -> _Rig:
    with patch('orchestrator.harness.McpLifecycle'), \
         patch('orchestrator.harness.Scheduler'), \
         patch('orchestrator.harness.BriefingAssembler'):
        harness = Harness(_config(repo, runners), deployed_sha=deployed_sha)
    return _Rig(repo, tmp_path, harness)


@pytest_asyncio.fixture
async def rig(repo: Path, tmp_path: Path) -> AsyncIterator[_Rig]:
    async with _rig(repo, tmp_path, [_laptop()]).running() as running:
        yield running


def _roster_reload_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, roster_text: str) -> Path:
    """Point a real load_config at an empty project yaml and a roster file holding *roster_text*."""
    config_path = tmp_path / 'orchestrator.yaml'
    config_path.write_text('{}\n')
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(config_path))
    roster = tmp_path / 'roster.yaml'
    roster.write_text(roster_text)
    monkeypatch.setenv(ROSTER_FILE_ENV, str(roster))
    return roster


def _one_row(report: dict[str, Any]) -> dict[str, Any]:
    [row] = report['verify_hosts']
    assert set(row) == {'name', 'action', 'disposition', 'reason', 'speculation_headroom'}, row
    return row


def _lease(rig: _Rig, name: str) -> HostLease:
    lease = rig.allocator().acquire_remote(name=name)
    assert lease is not None, f'{name} could not be leased'
    return lease


@pytest.mark.asyncio
class TestAdmit:
    async def test_row_1_an_enabled_new_host_is_admitted_benched_in_class_admission(
        self, rig: _Rig,
    ) -> None:
        report = await rig.reload([_laptop(), _box()])

        row = _one_row(report)
        assert (row['name'], row['action'], row['disposition']) == (_BOX, 'admit', 'applied')
        assert row['speculation_headroom'] == -1
        box = rig.rows()[_BOX]
        assert (box['slot_state'], box['quarantined'], box['quarantine_class']) == (
            'free', True, 'admission',
        )
        assert box['membership'] == 'active'
        assert rig.pool.hosts == (_LAPTOP, _BOX)
        assert rig.pool.policy(_BOX, rig.harness.config).slots == 0
        assert [r.name for r in rig.harness.config.verify_runners] == [_LAPTOP, _BOX]
        assert [e['host'] for e in rig.event_data(EventType.verify_host_admitted)] == [_BOX]

    async def test_row_4_without_a_deployed_sha_an_admit_is_restart_required(
        self, repo: Path, tmp_path: Path,
    ) -> None:
        async with _rig(repo, tmp_path, [_laptop()], deployed_sha=None).running() as rig:
            report = await rig.reload([_laptop(), _box()])

            row = _one_row(report)
            assert (row['name'], row['action'], row['disposition']) == (
                _BOX, 'refused', 'restart_required',
            )
            assert 'deployed sha' in row['reason']
            assert _BOX not in rig.rows()
            assert rig.harness.config.verify_runners == [_laptop()]
            assert 'verify_runners' not in report['restart_required']

    async def test_row_16_a_declared_disabled_host_enabled_live_has_speculation_headroom(
        self, repo: Path, tmp_path: Path,
    ) -> None:
        async with _rig(repo, tmp_path, [_laptop(), _box(enabled=False)]).running() as rig:
            assert rig.speculation_hosts() == 3

            report = await rig.reload([_laptop(), _box()])

            row = _one_row(report)
            assert (row['name'], row['action'], row['disposition']) == (_BOX, 'admit', 'applied')
            assert row['speculation_headroom'] == 0
            assert rig.speculation_hosts() == 3


@pytest.mark.asyncio
class TestRetire:
    async def test_row_5_a_free_host_disabled_leaves_at_once(self, rig: _Rig) -> None:
        report = await rig.reload([_laptop(enabled=False)])

        row = _one_row(report)
        assert (row['name'], row['action'], row['disposition']) == (_LAPTOP, 'retire', 'applied')
        assert _LAPTOP not in rig.rows()
        assert rig.pool.hosts == ()
        [retired] = rig.event_data(EventType.verify_host_retired)
        assert (retired['host'], retired['parked_at_retire'], retired['drained_secs']) == (
            _LAPTOP, False, 0.0,
        )
        assert rig.harness.config.verify_runners == [_laptop(enabled=False)]

    async def test_row_6_a_leased_host_drains_and_leaves_when_its_lease_is_released(
        self, rig: _Rig,
    ) -> None:
        lease = _lease(rig, _LAPTOP)

        report = await rig.reload([_laptop(enabled=False)])

        assert _one_row(report)['action'] == 'retire'
        laptop = rig.rows()[_LAPTOP]
        assert (laptop['membership'], laptop['slot_state']) == ('draining', 'busy')
        assert laptop['draining_since'] is not None
        assert rig.pool.hosts == ()
        fallback = await rig.allocator().acquire(lambda: object(), policy='prefer_remote')
        assert fallback is not None and fallback.is_local
        await rig.allocator().release(fallback)
        assert rig.event_data(EventType.verify_host_retired) == []

        await rig.allocator().release(lease)

        assert _LAPTOP not in rig.rows()
        [retired] = rig.event_data(EventType.verify_host_retired)
        assert retired['host'] == _LAPTOP

    @pytest.mark.defect('review:11735:c40bf81c6c57')
    async def test_a_draining_host_removed_and_put_back_moved_never_splits_the_lane_from_the_pool(
        self, rig: _Rig,
    ) -> None:
        moved = {'ssh_host': 'moved.invalid'}
        lease = _lease(rig, _LAPTOP)
        await rig.reload([])

        for runner in (_laptop(enabled=False, **moved), _laptop(**moved)):
            row = _one_row(await rig.reload([runner]))
            assert (row['action'], row['disposition']) == ('refused', 'restart_required')
            assert rig.harness.config.verify_runners == []
            assert rig.pool.hosts == ()

        await rig.allocator().release(lease)
        report = await rig.reload([_laptop(**moved)])

        assert _one_row(report)['action'] == 'admit'
        probe = rig.allocator().health_probe(_LAPTOP)
        assert probe is not None and probe.ssh_target == 'moved.invalid'
        assert rig.pool.runner_for_turn(_LAPTOP).health_probe.ssh_target == 'moved.invalid'


@pytest.mark.asyncio
class TestIdentityAndLiveFields:
    async def test_row_13_an_identity_change_is_restart_required_and_changes_nothing(
        self, rig: _Rig,
    ) -> None:
        report = await rig.reload([_laptop(ssh_host='elsewhere.invalid')])

        row = _one_row(report)
        assert (row['name'], row['action'], row['disposition']) == (
            _LAPTOP, 'refused', 'restart_required',
        )
        assert 'ssh_host' in row['reason']
        assert rig.harness.config.verify_runners == [_laptop()]
        assert 'verify_runners' not in report['restart_required']
        lease = _lease(rig, _LAPTOP)
        try:
            assert lease.runner.health_probe.ssh_target == 'laptop.invalid'
        finally:
            await rig.allocator().release(lease)
        assert rig.pool.runner_for_turn(_LAPTOP).health_probe.ssh_target == 'laptop.invalid'

    async def test_row_14_task_slots_retune_reaches_the_pool_and_a_queued_leg(
        self, repo: Path, tmp_path: Path,
    ) -> None:
        async with _rig(repo, tmp_path, [_laptop(task_slots=0)]).running() as rig:
            config = rig.harness.config
            assert rig.pool.policy(_LAPTOP, config).slots == 0
            before = rig.rows()[_LAPTOP]
            gate = rig.pool.gate(_LAPTOP)
            release = asyncio.Event()

            async def wait_turn() -> None:
                request = AdmissionPlan.begin(role='task', task_id='queued').request(
                    module=None, scope_kind=None,
                )
                async with gate.admit(request, lambda: rig.pool.policy(_LAPTOP, rig.harness.config)):
                    await release.wait()

            waiter = asyncio.create_task(wait_turn())
            try:
                await until(lambda: gate.snapshot().depth == 1, what='the task leg to queue')

                report = await rig.reload([_laptop(task_slots=2)])

                row = _one_row(report)
                assert (row['action'], row['disposition']) == ('retune', 'applied')
                assert rig.pool.policy(_LAPTOP, rig.harness.config).slots == 2
                assert [h.request.task_id for h in gate.snapshot().holders] == ['queued']
                after = rig.rows()[_LAPTOP]
                assert after['task_slots'] == 2
                unchanged = ('slot_state', 'quarantined', 'membership', 'quarantine_class')
                assert {k: after[k] for k in unchanged} == {k: before[k] for k in unchanged}
            finally:
                release.set()
                waiter.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await waiter


@pytest.mark.asyncio
class TestReloadThatAppliesNothing:
    async def test_row_15_a_roster_with_a_duplicate_host_fails_the_whole_reload(
        self, rig: _Rig, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        _roster_reload_env(
            tmp_path, monkeypatch,
            'hosts:\n'
            '  box: {ssh_host: s, df_checkout_path: /d, projects: {}}\n'
            '  box: {ssh_host: t, df_checkout_path: /e, projects: {}}\n',
        )
        rows_before = rig.rows()

        report = await rig.harness.reload_config()

        assert report['reloaded'] is False
        assert report['verify_hosts'] == []
        assert rig.harness.config.verify_runners == [_laptop()]
        assert rig.pool.hosts == (_LAPTOP,)
        assert rig.rows() == rows_before

    async def test_a_roster_that_does_not_parse_fails_closed_naming_the_file(
        self, rig: _Rig, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        roster = _roster_reload_env(tmp_path, monkeypatch, 'hosts: [unterminated\n')
        rows_before = rig.rows()

        report = await rig.harness.reload_config()

        assert report['reloaded'] is False
        assert str(roster) in report['error']
        assert report['verify_hosts'] == []
        assert rig.pool.hosts == (_LAPTOP,)
        assert rig.rows() == rows_before

    async def test_a_rolled_back_reload_refuses_every_host_change(self, rig: _Rig) -> None:
        rollback = {
            'reloaded': False, 'applied': {}, 'restart_required': {}, 'unchanged': 0,
            'error': 'hybrid-invariant: boom',
        }

        with patch('orchestrator.harness.apply_reload', return_value=rollback):
            report = await rig.reload([_laptop(enabled=False), _box(), _box(name='box-2')])

        assert {row['name']: row['disposition'] for row in report['verify_hosts']} == {
            _LAPTOP: 'refused', _BOX: 'refused', 'box-2': 'refused',
        }
        assert all('hybrid-invariant: boom' in row['reason'] for row in report['verify_hosts'])
        assert rig.pool.hosts == (_LAPTOP,)
        assert set(rig.rows()) == {'local', _LAPTOP}
        assert rig.rows()[_LAPTOP]['membership'] == 'active'
        assert {row['speculation_headroom'] for row in report['verify_hosts']} == {0}


@pytest.mark.asyncio
class TestAudit:
    async def test_row_24_the_config_reload_row_is_the_report(self, rig: _Rig) -> None:
        report = await rig.reload([_laptop(task_slots=3), _box()])

        [row] = rig.event_data(EventType.config_reload)
        assert row == report
        assert row['verify_hosts'] == report['verify_hosts'] != []


@pytest.mark.asyncio
class TestRestart:
    async def test_a_restart_rebuilds_membership_and_drops_draining_and_the_admission_bench(
        self, repo: Path, tmp_path: Path,
    ) -> None:
        """INV-15: neither a host's draining nor its admission bench outlives the process."""
        async with _rig(repo, tmp_path, [_laptop()]).running() as first:
            lease = _lease(first, _LAPTOP)
            await first.reload([_laptop(enabled=False), _box()])
            assert first.rows()[_LAPTOP]['membership'] == 'draining'
            assert first.rows()[_BOX]['quarantine_class'] == 'admission'
            roster = list(first.harness.config.verify_runners)
            await first.allocator().release(lease)

        async with _rig(repo, tmp_path, roster).running() as second:
            rows = second.rows()
            assert set(rows) == {'local', _BOX}
            assert all(row['membership'] == 'active' for row in rows.values())
            assert rows[_BOX]['quarantined'] is False
            assert second.pool.hosts == (_BOX,)
