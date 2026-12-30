"""HostPool: one admission gate per remote host, and the task path's hold records.

PRD ``plans/remote-task-leg-verify-prd.md`` decisions 14 and 16, §5.4.  Driven
through the pool's public API with REAL AdmissionGates; the cancel path is
fed small runners that implement only ``CancellableRunner``.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import pytest
from _gate_fixtures import TEST_CODE_CHECKOUT, TEST_DEPLOYED_SHA, gated_remote_runner
from _loop_settle import settle

from orchestrator import verify_hosts
from orchestrator.config import GitConfig, OrchestratorConfig, VerifyRunnerConfig, apply_reload
from orchestrator.env_probe_seam import ProjectRoots
from orchestrator.task_priority import TaskPriority
from orchestrator.verify import admission_policy
from orchestrator.verify_admission_gate import (
    AdmissionPlan,
    AdmissionPolicy,
    AdmissionPriorityWiring,
)
from orchestrator.verify_host_roster import HostPlan, plan_host_changes
from orchestrator.verify_hosts import HostPool
from orchestrator.verify_runner import RemoteRunner, RunnerUnavailable


class _Runner:
    """A remote runner whose cancel rc and probe answers are fixed per test;
    every call is appended to the shared *log*."""

    def __init__(
        self, name: str, log: list[str], *, cancel_rc: int = 0,
        probes: list[bool] | None = None, cancel_raises: Exception | None = None,
    ) -> None:
        self.name = name
        self.log = log
        self.cancel_rc = cancel_rc
        self.cancel_raises = cancel_raises
        self.probes = list(probes or [])

    async def cancel_verify(self) -> int:
        self.log.append('cancel')
        if self.cancel_raises is not None:
            raise self.cancel_raises
        return self.cancel_rc

    async def probe_clean(self) -> bool:
        self.log.append('probe')
        return self.probes.pop(0) if self.probes else False


class _Hooks:
    def __init__(self) -> None:
        self.unavailable: list[tuple[str, RunnerUnavailable]] = []

    def on_unavailable(self, name: str, exc: RunnerUnavailable) -> None:
        self.unavailable.append((name, exc))


async def _no_sleep(_seconds: float) -> None:
    return None


def _remote_runner(entry: VerifyRunnerConfig) -> RemoteRunner:
    return gated_remote_runner(
        entry.name, entry.ssh_host, f'ssh://{entry.name}/repo.git', Path('/nonexistent'),
    )


def _runner_config(name: str, **overrides: Any) -> VerifyRunnerConfig:
    fields: dict[str, Any] = {
        'name': name, 'ssh_host': f'{name}.local', 'git_remote': f'{name}-remote',
        'df_checkout_path': f'/home/{name}/dark-factory', 'config_path': f'/etc/{name}.yaml',
    }
    fields.update(overrides)
    return VerifyRunnerConfig(**fields)


def _pool(
    hosts: tuple[str, ...] = ('laptop',),
    *,
    quarantine: set[str] | None = None,
    hooks: _Hooks | None = None,
    runner_for: Callable[[VerifyRunnerConfig], RemoteRunner] = _remote_runner,
    probe_attempts: int = 3,
    members: Sequence[VerifyRunnerConfig] | None = None,
) -> HostPool:
    return HostPool(
        members if members is not None else [_runner_config(host) for host in hosts],
        runner_for=runner_for,
        quarantine=quarantine if quarantine is not None else set(),
        on_unavailable=(hooks or _Hooks()).on_unavailable,
        probe_sleep=_no_sleep,
        probe_attempts=probe_attempts,
    )


def _config(tmp_path: Path, **overrides: Any) -> OrchestratorConfig:
    fields: dict[str, Any] = {
        'project_root': tmp_path,
        'verify_admission_slots_dir': str(tmp_path / 'slots'),
        'verify_admission_task_slots': 1,
        'verify_admission_order': 'arrival',
    }
    fields.update(overrides)
    return OrchestratorConfig(**fields)


class TestHosts:
    def test_hosts_are_the_tuple_given_in_order(self):
        assert _pool(('laptop', 'desk')).hosts == ('laptop', 'desk')

    def test_no_hosts_is_allowed(self):
        assert _pool(()).hosts == ()

    def test_a_duplicate_host_is_refused(self):
        with pytest.raises(ValueError, match='laptop'):
            _pool(('laptop', 'desk', 'laptop'))

    def test_the_local_name_is_not_a_remote_host(self):
        with pytest.raises(ValueError, match="'local'"):
            _pool(('laptop', 'local'))

    def test_the_local_name(self):
        assert HostPool.local_name == 'local'
        assert _pool().local_name == 'local'

    @pytest.mark.parametrize('attempts', [0, -1])
    def test_a_cancel_must_be_probed_at_least_once(self, attempts: int):
        with pytest.raises(ValueError, match=f'probe_attempts.*{attempts}'):
            _pool(probe_attempts=attempts)


class TestGates:
    def test_one_gate_per_host(self):
        pool = _pool(('laptop', 'desk'))

        assert pool.gate('laptop') is pool.gate('laptop')
        assert pool.gate('laptop') is not pool.gate('desk')

    def test_an_unknown_host_has_no_gate(self):
        with pytest.raises(ValueError, match=r"'nope'.*'laptop'.*'desk'"):
            _pool(('laptop', 'desk')).gate('nope')


@pytest.mark.usefixtures('code_default_config')
class TestPolicy:
    def test_an_admitted_host_reads_the_local_policy(self, tmp_path):
        config = _config(
            tmp_path, verify_admission_task_slots=2, verify_admission_background_promote_secs=9.0,
        )

        assert _pool().policy('laptop', config) == admission_policy(config)

    def test_an_admitted_host_carries_the_order_and_priority_age(self, tmp_path):
        config = _config(
            tmp_path, verify_admission_order='priority', verify_admission_priority_age_secs=1800.0,
        )

        policy = _pool().policy('laptop', config)

        assert (policy.order, policy.priority_age_secs) == ('priority', 1800.0)

    def test_a_benched_host_reads_zero_slots(self, tmp_path):
        config = _config(tmp_path, verify_admission_task_slots=2)
        quarantine: set[str] = set()
        pool = _pool(quarantine=quarantine)

        quarantine.add('laptop')

        policy = pool.policy('laptop', config)
        assert policy == AdmissionPolicy(
            slots=0, order='arrival', promote_after_secs=policy.promote_after_secs,
            priority_age_secs=config.verify_admission_priority_age_secs,
        )
        assert policy.promote_after_secs == admission_policy(config).promote_after_secs

    def test_the_pool_never_writes_the_quarantine_set(self, tmp_path):
        quarantine = {'desk'}
        hooks = _Hooks()
        pool = _pool(('laptop', 'desk'), quarantine=quarantine, hooks=hooks)

        pool.policy('laptop', _config(tmp_path))
        pool.mark_unavailable('laptop', RunnerUnavailable('down', kind='transport'))
        pool.note_readmitted('desk', _config(tmp_path))

        assert quarantine == {'desk'}


class TestRunnerForTurn:
    def test_each_turn_gets_a_fresh_runner(self):
        built: list[str] = []

        def runner_for(entry: VerifyRunnerConfig) -> RemoteRunner:
            built.append(entry.name)
            return _remote_runner(entry)

        pool = _pool(runner_for=runner_for)

        first, second = pool.runner_for_turn('laptop'), pool.runner_for_turn('laptop')

        assert first is not second
        assert built == ['laptop', 'laptop']

    def test_a_runner_named_otherwise_is_refused(self):
        pool = _pool(runner_for=lambda _entry: _remote_runner(_runner_config('desk')))

        with pytest.raises(ValueError, match=r"'desk'.*'laptop'|'laptop'.*'desk'"):
            pool.runner_for_turn('laptop')

    def test_an_unknown_host_has_no_runner(self):
        with pytest.raises(ValueError, match='nope'):
            _pool().runner_for_turn('nope')


async def _until(predicate: Callable[[], bool], *, timeout: float = 5.0) -> None:
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.005)


@pytest.mark.usefixtures('code_default_config')
@pytest.mark.asyncio
class TestReadmission:
    async def test_a_readmitted_host_grants_its_oldest_waiter_at_once(self, tmp_path):
        config = _config(tmp_path)
        quarantine = {'laptop'}
        pool = _pool(quarantine=quarantine)
        gate = pool.gate('laptop')
        older = AdmissionPlan.begin(role='task', task_id='old')
        younger = AdmissionPlan.begin(role='task', task_id='young')
        release = asyncio.Event()

        async def wait_turn(plan: AdmissionPlan) -> None:
            request = plan.request(module=None, scope_kind=None)
            async with gate.admit(request, lambda: pool.policy('laptop', config)):
                await release.wait()

        waiters = [asyncio.create_task(wait_turn(p)) for p in (younger, older)]
        await _until(lambda: gate.snapshot().depth == 2)
        await asyncio.sleep(0.02)
        assert gate.snapshot().holders == ()

        quarantine.discard('laptop')
        pool.note_readmitted('laptop', config)

        assert [h.request.task_id for h in gate.snapshot().holders] == ['old']
        release.set()
        async with asyncio.timeout(5):
            await asyncio.gather(*waiters)

    async def test_a_host_gate_under_priority_grants_the_higher_tier_first(self, tmp_path):
        config = _config(tmp_path, verify_admission_order='priority')
        quarantine = {'laptop'}
        pool = _pool(quarantine=quarantine)
        gate = pool.gate('laptop')
        tiers = {'low': TaskPriority(tier='low'), 'high': TaskPriority(tier='high')}
        wiring = AdmissionPriorityWiring(lookup=tiers.__getitem__, note_pick=lambda _priority: None)
        granted: list[str | None] = []

        async def wait_turn(task_id: str) -> None:
            plan = AdmissionPlan.begin(role='task', task_id=task_id, priority_wiring=wiring)
            async with gate.admit(
                plan.request(module=None, scope_kind=None), lambda: pool.policy('laptop', config),
            ):
                granted.append(task_id)

        waiters = [asyncio.create_task(wait_turn('low'))]
        await _until(lambda: gate.snapshot().depth == 1)
        waiters.append(asyncio.create_task(wait_turn('high')))
        await _until(lambda: gate.snapshot().depth == 2)

        quarantine.discard('laptop')
        pool.note_readmitted('laptop', config)
        await asyncio.gather(*waiters)

        assert granted == ['high', 'low']

    async def test_readmission_while_still_benched_grants_nothing(self, tmp_path):
        config = _config(tmp_path)
        pool = _pool(quarantine={'laptop'})
        gate = pool.gate('laptop')
        request = AdmissionPlan.begin(role='task', task_id='7').request(module=None, scope_kind=None)

        async def wait_turn() -> None:
            async with gate.admit(request, lambda: pool.policy('laptop', config)):
                pass

        waiter = asyncio.create_task(wait_turn())
        await _until(lambda: gate.snapshot().depth == 1)

        pool.note_readmitted('laptop', config)

        assert gate.snapshot().holders == ()
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter


@pytest.mark.usefixtures('code_default_config')
@pytest.mark.asyncio
class TestRedispatchAll:
    @pytest.mark.defect('explore:20261202T072310:1')
    async def test_a_raised_slot_count_grants_queued_waiters_and_a_benched_host_none(
        self, tmp_path,
    ):
        config = _config(tmp_path)
        pool = _pool(('laptop', 'desk'), quarantine={'desk'})
        laptop, desk = pool.gate('laptop'), pool.gate('desk')
        release = asyncio.Event()

        async def wait_turn(host: str, task_id: str) -> None:
            request = AdmissionPlan.begin(role='task', task_id=task_id).request(
                module=None, scope_kind=None,
            )
            async with pool.gate(host).admit(request, lambda: pool.policy(host, config)):
                await release.wait()

        legs = [asyncio.create_task(wait_turn('laptop', 'H'))]
        await settle(lambda: len(laptop.snapshot().holders) == 1, label='H holds the laptop slot')
        legs.append(asyncio.create_task(wait_turn('laptop', 'W')))
        await settle(lambda: laptop.snapshot().depth == 1, label='W queues on the laptop')
        benched = asyncio.create_task(wait_turn('desk', 'D'))
        await settle(lambda: desk.snapshot().depth == 1, label='D queues on the benched desk')

        apply_reload(config, _config(tmp_path, verify_admission_task_slots=2))
        pool.redispatch_all(config)

        assert [h.request.task_id for h in laptop.snapshot().holders] == ['H', 'W']
        assert laptop.snapshot().depth == 0
        assert desk.snapshot().holders == ()
        release.set()
        await asyncio.gather(*legs)
        benched.cancel()
        with pytest.raises(asyncio.CancelledError):
            await benched


class TestMarkUnavailable:
    def test_the_hook_is_called_once_with_the_host_and_error(self):
        hooks = _Hooks()
        quarantine: set[str] = set()
        exc = RunnerUnavailable('down', kind='transport')

        _pool(quarantine=quarantine, hooks=hooks).mark_unavailable('laptop', exc)

        assert hooks.unavailable == [('laptop', exc)]
        assert quarantine == set()


class TestHolding:
    def test_an_unknown_host_takes_no_hold(self):
        pool = _pool()

        with pytest.raises(ValueError, match='nope'), pool.holding('nope', '7'):
            pass

        assert pool.holders() == {}

    def test_a_hold_shows_while_its_context_runs(self):
        pool = _pool()

        with pool.holding('laptop', '7'):
            assert pool.holders() == {'laptop': 'task:7'}
            with pool.holding('laptop', '8'):
                assert pool.holders() == {'laptop': 'task:7,task:8'}
            assert pool.holders() == {'laptop': 'task:7'}

        assert pool.holders() == {}

    def test_a_hold_ends_when_its_body_raises(self):
        pool = _pool()

        with pytest.raises(RuntimeError), pool.holding('laptop', '7'):
            raise RuntimeError('leg failed')

        assert pool.holders() == {}

    def test_holders_is_a_fresh_mapping(self):
        pool = _pool()

        with pool.holding('laptop', '7'):
            first = pool.holders()
            first['laptop'] = 'task:forged'

            assert pool.holders() == {'laptop': 'task:7'}
            assert pool.holders() is not pool.holders()


@pytest.mark.asyncio
class TestCancelInFlight:
    async def _cancel(
        self, *, cancel_rc: int = 0, probes: list[bool] | None = None,
        cancel_raises: Exception | None = None, probe_attempts: int = 3,
    ) -> tuple[bool, list[str], _Hooks, list[str]]:
        hooks = _Hooks()
        log: list[str] = []
        runner = _Runner(
            'laptop', log, cancel_rc=cancel_rc, probes=probes, cancel_raises=cancel_raises,
        )
        pool = _pool(hooks=hooks, probe_attempts=probe_attempts)

        async def unwind() -> None:
            log.append('unwind')

        clean = await pool.cancel_in_flight('laptop', runner, unwind=unwind)
        return clean, log, hooks, [name for name, _ in hooks.unavailable]

    async def test_a_clean_cancel_unwinds_and_probes_nothing(self):
        clean, log, _, benched = await self._cancel(cancel_rc=0)

        assert clean is True
        assert log == ['cancel', 'unwind']
        assert benched == []

    async def test_a_failed_cancel_whose_request_ends_is_clean(self):
        clean, log, _, benched = await self._cancel(cancel_rc=1, probes=[False, True])

        assert clean is True
        assert log == ['cancel', 'unwind', 'probe', 'probe']
        assert benched == []

    async def test_a_failed_cancel_never_probed_clean_benches_the_host(self):
        clean, log, hooks, benched = await self._cancel(cancel_rc=1, probe_attempts=4)

        assert clean is False
        assert log == ['cancel', 'unwind', 'probe', 'probe', 'probe', 'probe']
        assert benched == ['laptop']
        [(_, exc)] = hooks.unavailable
        assert exc.kind == 'transport'
        assert 'laptop' in str(exc) and 'rc=1' in str(exc)

    async def test_a_cancel_that_raises_is_a_failed_cancel(self, caplog):
        caplog.set_level(logging.WARNING)

        clean, log, _, benched = await self._cancel(
            cancel_raises=OSError('no route'), probes=[True],
        )

        assert clean is True
        assert log == ['cancel', 'unwind', 'probe']
        assert benched == []
        assert any('laptop' in r.getMessage() for r in caplog.records if r.levelno == logging.WARNING)


# ---------------------------------------------------------------------------
# The live roster: a config reload's host plan admits, retires and retunes members
# (plans/verify-host-roster-and-rented-trial-prd.md §6.3, task 11735)
# ---------------------------------------------------------------------------


def _plan(
    live: Sequence[VerifyRunnerConfig], fresh: Sequence[VerifyRunnerConfig],
    *, draining: frozenset[str] = frozenset(),
) -> HostPlan:
    return plan_host_changes(live, fresh, gate_available=True, draining=draining)


def _wait_request(task_id: str) -> Any:
    return AdmissionPlan.begin(role='task', task_id=task_id).request(module=None, scope_kind=None)


@pytest.mark.usefixtures('code_default_config')
class TestMembership:
    def test_an_admitted_host_joins_the_hosts_with_a_gate(self):
        laptop, box = _runner_config('laptop'), _runner_config('box')
        pool = _pool(members=[laptop])

        pool.apply_host_plan(_plan([laptop], [laptop, box]))

        assert pool.hosts == ('laptop', 'box')
        assert pool.is_member('box')
        assert pool.gate('box') is pool.gate('box')

    def test_a_retired_host_leaves_the_hosts_and_takes_its_gate(self):
        laptop, desk = _runner_config('laptop'), _runner_config('desk')
        pool = _pool(members=[laptop, desk])

        pool.apply_host_plan(_plan([laptop, desk], [desk]))

        assert pool.hosts == ('desk',)
        assert not pool.is_member('laptop')
        with pytest.raises(ValueError, match='laptop'):
            pool.gate('laptop')
        with pytest.raises(ValueError, match='laptop'):
            pool.runner_for_turn('laptop')

    def test_a_refused_change_leaves_the_member_as_it_was(self):
        laptop = _runner_config('laptop')
        built: list[str] = []

        def runner_for(entry: VerifyRunnerConfig) -> RemoteRunner:
            built.append(entry.ssh_host)
            return _remote_runner(entry)

        pool = _pool(members=[laptop], runner_for=runner_for)
        gate = pool.gate('laptop')

        pool.apply_host_plan(_plan([laptop], [_runner_config('laptop', ssh_host='moved.local')]))
        pool.runner_for_turn('laptop')

        assert pool.hosts == ('laptop',)
        assert pool.gate('laptop') is gate
        assert built == ['laptop.local']

    def test_a_retired_host_keeps_its_gate_until_its_last_hold_leaves(self, tmp_path):
        config = _config(tmp_path, verify_admission_task_slots=2)
        laptop = _runner_config('laptop')
        pool = _pool(members=[laptop])
        gate = pool.gate('laptop')

        with pool.holding('laptop', '7'):
            pool.apply_host_plan(_plan([laptop], []))

            assert pool.hosts == ()
            assert pool.gate('laptop') is gate
            assert pool.policy('laptop', config).slots == 0
            assert pool.holders() == {'laptop': 'task:7'}

        assert pool.holders() == {}
        with pytest.raises(ValueError, match='laptop'):
            pool.gate('laptop')

    def test_a_host_admitted_again_while_held_reuses_its_gate(self):
        laptop, off = _runner_config('laptop'), _runner_config('laptop', enabled=False)
        pool = _pool(members=[laptop])
        gate = pool.gate('laptop')

        with pool.holding('laptop', '7'):
            pool.apply_host_plan(_plan([laptop], [off]))
            pool.apply_host_plan(_plan([off], [laptop]))

        assert pool.hosts == ('laptop',)
        assert pool.gate('laptop') is gate

    def test_an_undrained_host_rejoins_with_its_gate(self):
        laptop, off = _runner_config('laptop'), _runner_config('laptop', enabled=False)
        pool = _pool(members=[laptop])
        gate = pool.gate('laptop')

        with pool.holding('laptop', '7'):
            pool.apply_host_plan(_plan([laptop], [off]))
            undrain = _plan([off], [laptop], draining=frozenset({'laptop'}))
            assert [change.action for change in undrain.changes] == ['undrain']
            pool.apply_host_plan(undrain)

        assert pool.hosts == ('laptop',)
        assert pool.gate('laptop') is gate

    def test_readmission_of_a_non_member_does_nothing(self, tmp_path):
        laptop = _runner_config('laptop')
        pool = _pool(members=[laptop])
        pool.apply_host_plan(_plan([laptop], []))

        pool.note_readmitted('laptop', _config(tmp_path))
        pool.note_readmitted('nope', _config(tmp_path))

        assert pool.hosts == ()

    def test_declared_task_slots_maps_each_member_to_its_declared_count(self, tmp_path):
        config = _config(tmp_path, verify_admission_task_slots=2)
        pool = _pool(
            members=[
                _runner_config('laptop', task_slots=0), _runner_config('desk'),
                _runner_config('box', task_slots=3), _runner_config('old'),
            ],
            quarantine={'box'},
        )
        pool.apply_host_plan(_plan(
            [_runner_config('laptop', task_slots=0), _runner_config('desk'),
             _runner_config('box', task_slots=3), _runner_config('old')],
            [_runner_config('laptop', task_slots=0), _runner_config('desk'),
             _runner_config('box', task_slots=3)],
        ))

        assert pool.declared_task_slots(config) == {'laptop': 0, 'desk': 2, 'box': 3}


@pytest.mark.usefixtures('code_default_config')
class TestMemberPolicy:
    def test_a_name_that_is_not_a_member_reads_zero_slots_and_never_raises(self, tmp_path):
        config = _config(tmp_path, verify_admission_task_slots=2)

        assert _pool().policy('nope', config).slots == 0

    @pytest.mark.parametrize(('task_slots', 'slots'), [(0, 0), (3, 3), (None, 2)])
    def test_a_members_task_slots_override_the_global_count(self, tmp_path, task_slots, slots):
        config = _config(tmp_path, verify_admission_task_slots=2, verify_admission_order='priority')

        policy = _pool(members=[_runner_config('laptop', task_slots=task_slots)]).policy('laptop', config)

        assert policy == dataclasses.replace(admission_policy(config), slots=slots)

    def test_a_benched_member_reads_zero_slots_whatever_it_declares(self, tmp_path):
        config = _config(tmp_path)
        pool = _pool(members=[_runner_config('laptop', task_slots=3)], quarantine={'laptop'})

        assert pool.policy('laptop', config).slots == 0

    def test_a_retune_changes_the_slots_of_the_next_policy_read(self, tmp_path):
        config = _config(tmp_path, verify_admission_task_slots=1)
        closed = _runner_config('laptop', task_slots=0)
        pool = _pool(members=[closed])
        assert pool.policy('laptop', config).slots == 0

        pool.apply_host_plan(_plan([closed], [_runner_config('laptop', task_slots=2)]))

        assert pool.policy('laptop', config).slots == 2


@pytest.mark.usefixtures('code_default_config')
@pytest.mark.asyncio
class TestMemberGates:
    async def test_a_retune_to_more_task_slots_grants_a_queued_turn_at_the_redispatch(self, tmp_path):
        config = _config(tmp_path, verify_admission_task_slots=1)
        closed = _runner_config('laptop', task_slots=0)
        pool = _pool(members=[closed])
        gate = pool.gate('laptop')
        release = asyncio.Event()

        async def wait_turn() -> None:
            async with gate.admit(_wait_request('7'), lambda: pool.policy('laptop', config)):
                await release.wait()

        waiter = asyncio.create_task(wait_turn())
        await settle(lambda: gate.snapshot().depth == 1, label='7 queues on the closed laptop')
        assert gate.snapshot().holders == ()

        pool.apply_host_plan(_plan([closed], [_runner_config('laptop', task_slots=2)]))
        pool.redispatch_all(config)

        assert [h.request.task_id for h in gate.snapshot().holders] == ['7']
        release.set()
        await waiter

    async def test_a_retired_but_held_gate_grants_no_new_turn(self, tmp_path):
        config = _config(tmp_path, verify_admission_task_slots=2)
        laptop = _runner_config('laptop')
        pool = _pool(members=[laptop])
        gate = pool.gate('laptop')

        async def wait_turn() -> None:
            async with gate.admit(_wait_request('8'), lambda: pool.policy('laptop', config)):
                pass

        with pool.holding('laptop', '7'):
            pool.apply_host_plan(_plan([laptop], []))
            waiter = asyncio.create_task(wait_turn())
            await settle(lambda: gate.snapshot().depth == 1, label='8 queues on the retired laptop')

            pool.redispatch_all(config)

            assert gate.snapshot().holders == ()
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter

    @pytest.mark.defect('followup:11735:retired-gate-waiters')
    async def test_a_host_admitted_again_grants_the_turn_still_queued_from_before_it_retired(
        self, tmp_path,
    ):
        config = _config(tmp_path)
        laptop, off = _runner_config('laptop'), _runner_config('laptop', enabled=False)
        quarantine = {'laptop'}
        pool = _pool(members=[laptop], quarantine=quarantine)
        release = asyncio.Event()

        async def wait_turn() -> None:
            async with pool.gate('laptop').admit(
                _wait_request('7'), lambda: pool.policy('laptop', config),
            ):
                await release.wait()

        waiter = asyncio.create_task(wait_turn())
        await settle(
            lambda: pool.gate('laptop').snapshot().depth == 1, label='7 queues on the benched laptop',
        )

        pool.apply_host_plan(_plan([laptop], [off]))
        pool.apply_host_plan(_plan([off], [laptop]))
        quarantine.discard('laptop')
        pool.note_readmitted('laptop', config)

        readmitted = pool.gate('laptop').snapshot()
        assert [h.request.task_id for h in readmitted.holders] == ['7']
        assert readmitted.depth == 0
        release.set()
        await waiter

    @pytest.mark.parametrize(
        ('quarantine', 'waiting', 'granted'),
        [
            pytest.param({'laptop'}, 1, 0, id='waiting'),
            pytest.param(set(), 0, 1, id='granted-but-not-yet-holding'),
        ],
    )
    async def test_a_retired_hosts_gate_goes_with_its_last_attempt(
        self, tmp_path, quarantine: set[str], waiting: int, granted: int,
    ):
        config = _config(tmp_path)
        laptop = _runner_config('laptop')
        pool = _pool(members=[laptop], quarantine=quarantine)
        gate = pool.gate('laptop')

        async def take_turn() -> None:
            async with gate.admit(_wait_request('7'), lambda: pool.policy('laptop', config)):
                await asyncio.Event().wait()

        def attempts() -> tuple[int, int]:
            seen = gate.snapshot()
            return seen.depth, len(seen.holders)

        attempt = asyncio.create_task(take_turn())
        await settle(lambda: attempts() == (waiting, granted), label='7 is on the laptop gate')
        assert pool.holders() == {}

        pool.apply_host_plan(_plan([laptop], []))
        assert pool.gate('laptop') is gate

        attempt.cancel()
        with pytest.raises(asyncio.CancelledError):
            await attempt
        with pytest.raises(ValueError, match='laptop'):
            pool.gate('laptop')


# ---------------------------------------------------------------------------
# The harness's construction seams: which hosts, and a per-turn runner builder
# ---------------------------------------------------------------------------

_HOSTS_LOGGER = 'orchestrator.verify_hosts'


def _runners_config(tmp_path: Path, *runners: VerifyRunnerConfig) -> OrchestratorConfig:
    return _config(
        tmp_path, git=GitConfig(main_branch='trunk'), verify_env_probes=[],
        verify_runners=list(runners),
    )


@pytest.mark.usefixtures('code_default_config')
class TestTaskVerifyHosts:
    def test_the_enabled_runner_entries_in_config_order(self, tmp_path):
        laptop, desk = _runner_config('laptop'), _runner_config('desk')
        config = _runners_config(tmp_path, laptop, _runner_config('spare', enabled=False), desk)

        hosts = verify_hosts.task_verify_hosts(config, deployed_sha=TEST_DEPLOYED_SHA)

        assert hosts == (laptop, desk)

    def test_no_enabled_runner_is_no_host_and_no_warning(self, tmp_path, caplog):
        caplog.set_level(logging.WARNING, logger=_HOSTS_LOGGER)
        config = _runners_config(tmp_path, _runner_config('spare', enabled=False))

        assert verify_hosts.task_verify_hosts(config, deployed_sha=TEST_DEPLOYED_SHA) == ()
        assert verify_hosts.task_verify_hosts(config, deployed_sha=None) == ()
        assert [r for r in caplog.records if r.name == _HOSTS_LOGGER] == []

    def test_no_deployed_sha_is_no_host_and_one_warning(self, tmp_path, caplog):
        caplog.set_level(logging.WARNING, logger=_HOSTS_LOGGER)
        config = _runners_config(tmp_path, _runner_config('laptop'), _runner_config('desk'))

        assert verify_hosts.task_verify_hosts(config, deployed_sha=None) == ()

        [warning] = [r for r in caplog.records if r.name == _HOSTS_LOGGER]
        assert warning.levelno == logging.WARNING
        message = warning.getMessage()
        assert '6565' in message
        assert 'laptop' in message and 'desk' in message


class _ConstructionSpy:
    """Records each RemoteRunner construction's keywords, then builds the real runner."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def __call__(self, *args: Any, **kwargs: Any) -> RemoteRunner:
        self.calls.append(dict(kwargs))
        return RemoteRunner(*args, **kwargs)


@pytest.mark.usefixtures('code_default_config')
class TestRemoteRunnerFactory:
    def test_a_built_runner_carries_the_runner_config_and_the_deployed_sha(
        self, tmp_path, monkeypatch,
    ):
        spy = _ConstructionSpy()
        monkeypatch.setattr(verify_hosts, 'RemoteRunner', spy)
        laptop = _runner_config('laptop')
        config = _runners_config(tmp_path, laptop)

        runner = verify_hosts.remote_runner_factory(
            config, '/repo', deployed_sha=TEST_DEPLOYED_SHA,
        )(laptop)

        assert isinstance(runner, RemoteRunner)
        assert runner.name == 'laptop'
        assert runner.deployed_sha == TEST_DEPLOYED_SHA
        [kwargs] = spy.calls
        gate = laptop.gate_paths()
        assert {k: kwargs[k] for k in (
            'name', 'ssh_host', 'git_remote', 'cwd', 'config_path', 'main_branch',
            'df_remote_checkout', 'gate_checkouts_path', 'deployed_sha',
        )} == {
            'name': 'laptop', 'ssh_host': 'laptop.local', 'git_remote': 'laptop-remote',
            'cwd': '/repo', 'config_path': '/etc/laptop.yaml', 'main_branch': 'trunk',
            'df_remote_checkout': gate.source, 'gate_checkouts_path': gate.root,
            'deployed_sha': TEST_DEPLOYED_SHA,
        }

    def test_a_runners_project_checkout_is_built_into_its_project_roots(self, tmp_path, monkeypatch):
        spy = _ConstructionSpy()
        monkeypatch.setattr(verify_hosts, 'RemoteRunner', spy)
        laptop = _runner_config('laptop', project_checkout_path='/home/verify/src/p')
        config = _runners_config(tmp_path, laptop)

        verify_hosts.remote_runner_factory(config, '/repo', deployed_sha=TEST_DEPLOYED_SHA)(laptop)
        verify_hosts.remote_runner_for(
            config, laptop, '/repo', deployed_sha=TEST_DEPLOYED_SHA, code_checkout=TEST_CODE_CHECKOUT,
        )

        expected = ProjectRoots(local=str(config.project_root), remote='/home/verify/src/p')
        assert [kwargs['project_roots'] for kwargs in spy.calls] == [expected, expected]

    def test_a_runner_without_a_project_checkout_has_no_project_roots(self, tmp_path, monkeypatch):
        spy = _ConstructionSpy()
        monkeypatch.setattr(verify_hosts, 'RemoteRunner', spy)
        laptop = _runner_config('laptop')
        config = _runners_config(tmp_path, laptop)

        verify_hosts.remote_runner_factory(config, '/repo', deployed_sha=TEST_DEPLOYED_SHA)(laptop)

        [kwargs] = spy.calls
        assert kwargs['project_roots'] is None

    def test_build_remote_runners_constructs_the_same_runner(self, tmp_path, monkeypatch):
        spy = _ConstructionSpy()
        monkeypatch.setattr(verify_hosts, 'RemoteRunner', spy)
        laptop = _runner_config('laptop', project_checkout_path='/home/verify/src/p')
        config = _runners_config(tmp_path, laptop)

        verify_hosts.remote_runner_factory(config, '/repo', deployed_sha=TEST_DEPLOYED_SHA)(laptop)
        verify_hosts.build_remote_runners(config, '/repo', deployed_sha=TEST_DEPLOYED_SHA)

        factory_kwargs, list_kwargs = spy.calls
        assert factory_kwargs == list_kwargs

    def test_each_call_builds_a_fresh_runner(self, tmp_path):
        laptop = _runner_config('laptop')
        config = _runners_config(tmp_path, laptop)
        build = verify_hosts.remote_runner_factory(config, '/repo', deployed_sha=TEST_DEPLOYED_SHA)

        assert build(laptop) is not build(laptop)

    def test_the_entry_given_is_built_whatever_the_live_runner_list_says(
        self, tmp_path, monkeypatch,
    ):
        spy = _ConstructionSpy()
        monkeypatch.setattr(verify_hosts, 'RemoteRunner', spy)
        config = _runners_config(tmp_path, _runner_config('laptop'))
        build = verify_hosts.remote_runner_factory(config, '/repo', deployed_sha=TEST_DEPLOYED_SHA)

        build(_runner_config('box', ssh_host='box.rented'))

        [kwargs] = spy.calls
        assert (kwargs['name'], kwargs['ssh_host']) == ('box', 'box.rented')

    def test_a_turns_runner_is_built_from_the_entry_captured_at_admit(self, tmp_path, monkeypatch):
        spy = _ConstructionSpy()
        monkeypatch.setattr(verify_hosts, 'RemoteRunner', spy)
        laptop = _runner_config('laptop')
        config = _runners_config(tmp_path, laptop)
        pool = HostPool(
            [laptop],
            runner_for=verify_hosts.remote_runner_factory(config, '/repo', deployed_sha=TEST_DEPLOYED_SHA),
            quarantine=set(), on_unavailable=_Hooks().on_unavailable,
        )
        config.verify_runners = [_runner_config('laptop', ssh_host='moved.local')]

        pool.runner_for_turn('laptop')

        [kwargs] = spy.calls
        assert kwargs['ssh_host'] == 'laptop.local'

    def test_a_benched_host_is_still_built(self, tmp_path):
        config = _runners_config(tmp_path, _runner_config('laptop'))
        pool = HostPool(
            config.verify_runners,
            runner_for=verify_hosts.remote_runner_factory(
                config, '/repo', deployed_sha=TEST_DEPLOYED_SHA,
            ),
            quarantine={'laptop'}, on_unavailable=_Hooks().on_unavailable,
        )

        assert pool.runner_for_turn('laptop').name == 'laptop'

    def test_no_deployed_sha_never_builds_a_runner(self, tmp_path):
        config = _runners_config(tmp_path, _runner_config('laptop'))
        build = verify_hosts.remote_runner_factory(config, '/repo', deployed_sha=None)

        with pytest.raises(RuntimeError, match=r"6565.*|'laptop'") as raised:
            build(_runner_config('laptop'))
        assert 'laptop' in str(raised.value) and '6565' in str(raised.value)


@pytest.mark.usefixtures('code_default_config')
class TestRemoteRunnerFor:
    @pytest.mark.parametrize('window', [600.0, None])
    def test_the_runners_watchdog_window_reaches_the_built_runner(self, tmp_path, window):
        runner = verify_hosts.remote_runner_for(
            _config(tmp_path), _runner_config('laptop', watchdog_heartbeat_timeout_secs=window), tmp_path,
            deployed_sha=TEST_DEPLOYED_SHA, code_checkout=TEST_CODE_CHECKOUT,
        )

        assert runner.watchdog_heartbeat_timeout_secs == window

    @pytest.mark.parametrize(
        ('overrides', 'floor'), [({'min_free_disk_gib': 66}, 66 * 2**30), ({}, 0)], ids=['66-gib', 'unset'],
    )
    def test_the_runners_disk_floor_reaches_the_built_runner_in_bytes(self, tmp_path, overrides, floor):
        runner = verify_hosts.remote_runner_for(
            _config(tmp_path), _runner_config('laptop', **overrides), tmp_path,
            deployed_sha=TEST_DEPLOYED_SHA, code_checkout=TEST_CODE_CHECKOUT,
        )

        assert runner.min_free_disk_bytes == floor


@pytest.mark.usefixtures('code_default_config')
class TestPoolFromConfig:
    def test_a_host_the_caller_benches_after_construction_reads_no_slots(self, tmp_path):
        config = _runners_config(tmp_path, _runner_config('laptop'))
        quarantine: set[str] = set()
        pool = HostPool(
            verify_hosts.task_verify_hosts(config, deployed_sha=TEST_DEPLOYED_SHA),
            runner_for=verify_hosts.remote_runner_factory(
                config, config.project_root, deployed_sha=TEST_DEPLOYED_SHA,
            ),
            quarantine=quarantine, on_unavailable=_Hooks().on_unavailable,
        )
        assert pool.policy('laptop', config).slots == admission_policy(config).slots

        quarantine.add('laptop')

        assert pool.hosts == ('laptop',)
        assert pool.policy('laptop', config).slots == 0
