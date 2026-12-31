"""The daemon's per-attempt agent cgroups inside its service (plans/per-consumer-resource-recording-prd.md D9, C5).

Contract: docs/cgroup-slice-topology.md §Agent cgroups. The fake cgroupfs is
orchestrator/tests/_agent_cgroup_tree.py.
"""

from __future__ import annotations

import gc
import os
import re
import shutil
import threading
from pathlib import Path
from unittest.mock import Mock

import pytest
from _agent_cgroup_tree import (
    SUBTREE_CONTROL,
    delegated_orchestrator_service,
    remove_tree,
    seed_attempt,
    set_populated,
    split_service_tree,
)
from shared.cgroup_placement import CgroupCapture, CgroupPlacement
from shared.cgroup_slice import AGENT_CHILD_PREFIX
from shared.testing_own_time import run_on_own_time

from orchestrator.agent_cgroups import (
    AgentCgroups,
    AgentCgroupUnavailable,
    SplitRefusal,
    SplitService,
    SweepOutcome,
    prepare_service_split,
    worker_placement,
)
from orchestrator.agent_cgroups_config import AgentCgroupsConfig
from orchestrator.config import OrchestratorConfig, apply_reload


class TestServiceSplit:
    def test_a_daemon_subgroup_in_its_project_service_splits_with_memory_only(self, tmp_path):
        service_dir, own = split_service_tree(tmp_path)

        outcome = prepare_service_split('test', own, cgroup_root=tmp_path)

        assert outcome == SplitService(service_dir)
        assert (service_dir / SUBTREE_CONTROL).read_text() == '+memory'

    @pytest.mark.parametrize(
        'own',
        [
            pytest.param('/df.slice/df-test.slice/orchestrator-test.service', id='service-itself'),
            pytest.param('', id='empty-path'),
        ],
    )
    def test_a_path_that_is_not_the_daemon_subgroup_is_refused(self, tmp_path, own):
        service_dir, _ = split_service_tree(tmp_path)

        outcome = prepare_service_split('test', own, cgroup_root=tmp_path)

        assert isinstance(outcome, SplitRefusal)
        assert repr(own) in outcome.reason
        assert (service_dir / SUBTREE_CONTROL).read_text() == ''

    @pytest.mark.parametrize(
        'tree',
        [
            pytest.param({'slices': ('app.slice',)}, id='outside-the-project-slice'),
            pytest.param({'project_id': 'other', 'service': 'orchestrator-other.service'}, id='another-projects-slice'),
            pytest.param({'service': 'fused-memory.service'}, id='not-an-orchestrator-service'),
        ],
    )
    def test_a_daemon_subgroup_in_the_wrong_place_is_refused(self, tmp_path, tree):
        service_dir, own = split_service_tree(tmp_path, **tree)

        outcome = prepare_service_split('test', own, cgroup_root=tmp_path)

        assert isinstance(outcome, SplitRefusal)
        assert repr(own) in outcome.reason
        assert (service_dir / SUBTREE_CONTROL).read_text() == ''

    def test_an_empty_project_id_is_refused(self, tmp_path):
        service_dir, own = split_service_tree(tmp_path)

        outcome = prepare_service_split('', own, cgroup_root=tmp_path)

        assert isinstance(outcome, SplitRefusal)
        assert "project id ''" in outcome.reason
        assert (service_dir / SUBTREE_CONTROL).read_text() == ''

    def test_a_service_that_offers_no_memory_controller_is_refused(self, tmp_path):
        service_dir, own = split_service_tree(tmp_path, controllers='cpu pids')

        outcome = prepare_service_split('test', own, cgroup_root=tmp_path)

        assert isinstance(outcome, SplitRefusal)
        assert str(service_dir / 'cgroup.controllers') in outcome.reason
        assert (service_dir / SUBTREE_CONTROL).read_text() == ''

    def test_a_service_whose_tree_is_absent_is_refused(self, tmp_path):
        own = '/df.slice/df-test.slice/orchestrator-test.service/daemon'

        outcome = prepare_service_split('test', own, cgroup_root=tmp_path)

        assert isinstance(outcome, SplitRefusal)
        assert 'cgroup.controllers' in outcome.reason

    @pytest.mark.skipif(os.geteuid() == 0, reason='root writes a 0o444 file regardless of its mode')
    def test_a_read_only_subtree_control_is_refused(self, tmp_path):
        service_dir, own = split_service_tree(tmp_path)
        (service_dir / SUBTREE_CONTROL).chmod(0o444)

        outcome = prepare_service_split('test', own, cgroup_root=tmp_path)

        assert isinstance(outcome, SplitRefusal)
        assert str(service_dir / SUBTREE_CONTROL) in outcome.reason
        assert (service_dir / SUBTREE_CONTROL).read_text() == ''

    def test_a_write_that_fails_is_refused_with_the_error_and_never_raised(self, tmp_path):
        service_dir, own = split_service_tree(tmp_path)
        (service_dir / SUBTREE_CONTROL).unlink()
        (service_dir / SUBTREE_CONTROL).mkdir()

        outcome = prepare_service_split('test', own, cgroup_root=tmp_path)

        assert isinstance(outcome, SplitRefusal)
        assert 'IsADirectoryError' in outcome.reason
        assert str(service_dir / SUBTREE_CONTROL) in outcome.reason


class TestAWorkersPlacement:
    """A remote worker measures its attempts in its own delegated unit, whatever that unit is called."""

    @staticmethod
    def _placement(root: Path, own: str) -> CgroupPlacement:
        return worker_placement(
            own, task_id='42', role='reviewer_comprehensive', cgroup_root=root, remove_child=remove_tree,
            exit_settle_secs=0,
        )

    @pytest.mark.parametrize('tree', [
        {'slices': ('user.slice', 'app.slice'), 'service': 'agent-worker@7.service'},
        {'service': 'orchestrator-test.service'},
    ], ids=['a-unit-of-another-name', 'an-orchestrators'])
    def test_an_attempt_is_measured_in_a_child_of_its_delegated_unit(self, tmp_path: Path, tree) -> None:
        unit_dir, own = split_service_tree(tmp_path, **tree)
        placement = self._placement(tmp_path, own)

        placed = placement.before_spawn()
        assert placed.cgroup_dir.parent == unit_dir
        assert placed.cgroup_dir.name.startswith(f'{AGENT_CHILD_PREFIX}42-reviewer-comprehensive-')
        assert (unit_dir / SUBTREE_CONTROL).read_text() == '+memory'
        seed_attempt(placed.cgroup_dir, cpu_usec=700, memory_peak=4096, populated=False)
        reading = placement.after_attempt(placed)

        assert (reading.cgroup_capture, reading.cpu_usec) == (CgroupCapture.EXIT, 700)
        assert _agent_children(unit_dir) == []

    def test_a_worker_outside_a_delegated_unit_says_why_it_measures_nothing(self, tmp_path: Path) -> None:
        placement = self._placement(tmp_path, '/user.slice/user-1000.slice/session-3.scope')

        with pytest.raises(AgentCgroupUnavailable, match='session-3.scope'):
            placement.before_spawn()

    def test_a_unit_without_the_memory_controller_says_why_it_measures_nothing(self, tmp_path: Path) -> None:
        unit_dir, own = split_service_tree(tmp_path, service='agent-worker.service', controllers='cpu pids')

        with pytest.raises(AgentCgroupUnavailable, match='memory controller'):
            self._placement(tmp_path, own).before_spawn()
        assert _agent_children(unit_dir) == []


@pytest.fixture
def config(code_default_config, tmp_path) -> OrchestratorConfig:
    return OrchestratorConfig(project_root=tmp_path)


def _agent_children(service_dir: Path) -> list[str]:
    return sorted(p.name for p in service_dir.iterdir() if p.name.startswith(AGENT_CHILD_PREFIX))


#: A settle window short enough that a test of a lingering attempt waits it out at once.
_BRIEF_SETTLE_SECS = 0.05


def _split(tmp_path: Path, config: OrchestratorConfig, **manager_options) -> tuple[AgentCgroups, Path]:
    service_dir, own = split_service_tree(tmp_path)
    manager = AgentCgroups(config, cgroup_root=tmp_path, **{'remove_child': remove_tree, **manager_options})
    assert isinstance(manager.prepare('test', own), SplitService)
    return manager, service_dir


def _placement(manager: AgentCgroups, *, task_id: str = '42', role: str = 'implementer') -> CgroupPlacement:
    placement = manager.placement_for(task_id=task_id, role=role)
    assert placement is not None
    return placement


def _manager(tmp_path: Path, config: OrchestratorConfig) -> AgentCgroups:
    return AgentCgroups(config, cgroup_root=tmp_path, remove_child=remove_tree)


class TestServiceClaim:
    def test_a_second_manager_of_a_claimed_service_is_refused_and_never_sweeps(self, tmp_path, config):
        service_dir, own = split_service_tree(tmp_path)
        owner = _manager(tmp_path, config)
        assert isinstance(owner.prepare('test', own), SplitService)
        seed_attempt(service_dir / 'agent-unread', cpu_usec=1, memory_peak=1, populated=False)
        second = _manager(tmp_path, config)

        refusal = second.prepare('test', own)

        assert isinstance(refusal, SplitRefusal)
        assert f'already owns the agent cgroups of {service_dir}' in refusal.reason
        assert second.sweep() is None
        assert (service_dir / 'agent-unread').is_dir()
        with pytest.raises(AgentCgroupUnavailable, match='already owns'):
            _placement(second).before_spawn()
        assert owner.sweep() == SweepOutcome(removed=1, lingering=0, failed=0)

    def test_a_dropped_manager_frees_its_service_for_the_next(self, tmp_path, config):
        service_dir, own = split_service_tree(tmp_path)
        owner = _manager(tmp_path, config)
        assert isinstance(owner.prepare('test', own), SplitService)
        del owner
        gc.collect()

        assert _manager(tmp_path, config).prepare('test', own) == SplitService(service_dir)


class TestPlacementFor:
    def test_an_unprepared_manager_places_nothing_and_never_reads_its_config(self, tmp_path):
        unreadable = Mock(spec_set=())
        manager = AgentCgroups(unreadable, cgroup_root=tmp_path, remove_child=remove_tree)

        assert manager.placement_for(task_id='42', role='implementer') is None

    def test_each_spawn_gets_a_new_child_of_the_service_numbered_by_attempt(self, tmp_path, config):
        manager, service_dir = _split(tmp_path, config)
        placement = _placement(manager)

        first = placement.before_spawn()
        second = placement.before_spawn()

        assert first.cgroup_dir.parent == service_dir
        assert second.cgroup_dir.parent == service_dir
        assert first.cgroup_dir.is_dir() and second.cgroup_dir.is_dir()
        assert re.fullmatch(r'agent-42-implementer-1-[0-9a-f]{8}', first.cgroup_dir.name)
        assert re.fullmatch(r'agent-42-implementer-2-[0-9a-f]{8}', second.cgroup_dir.name)
        assert first.cgroup_dir.name.startswith(AGENT_CHILD_PREFIX)
        assert dict(first.env) == {}

    def test_a_child_name_is_sanitised_to_lower_case_letters_digits_and_dashes(self, tmp_path, config):
        manager, _ = _split(tmp_path, config)

        placed = _placement(manager, task_id='T_9.x:Y', role='Deep_Reviewer').before_spawn()

        assert re.fullmatch(r'agent-t-9-x-y-deep-reviewer-1-[0-9a-f]{8}', placed.cgroup_dir.name)

    def test_an_empty_task_id_is_left_out_of_the_name(self, tmp_path, config):
        manager, _ = _split(tmp_path, config)

        placed = _placement(manager, task_id='', role='escalation-watcher-auto').before_spawn()

        assert re.fullmatch(r'agent-escalation-watcher-auto-1-[0-9a-f]{8}', placed.cgroup_dir.name)

    def test_the_switch_off_places_nothing(self, tmp_path, config):
        config.agent_cgroups = AgentCgroupsConfig(enabled=False)
        manager, service_dir = _split(tmp_path, config)

        assert manager.placement_for(task_id='42', role='implementer') is None
        assert _agent_children(service_dir) == []

    def test_a_governed_project_places_nothing(self, tmp_path, config):
        config.cpu_governance.exec_path = 'scripts/cpu-governed-exec.sh'
        manager, service_dir = _split(tmp_path, config)

        assert manager.placement_for(task_id='42', role='implementer') is None
        assert _agent_children(service_dir) == []

    def test_a_reload_that_turns_the_switch_on_places_the_next_spawn(self, tmp_path, config):
        config.agent_cgroups = AgentCgroupsConfig(enabled=False)
        manager, service_dir = _split(tmp_path, config)
        assert (service_dir / SUBTREE_CONTROL).read_text() == '+memory'
        assert manager.placement_for(task_id='42', role='implementer') is None

        fresh = OrchestratorConfig(project_root=tmp_path, agent_cgroups=AgentCgroupsConfig(enabled=True))
        assert apply_reload(config, fresh)['reloaded'] is True
        placed = _placement(manager).before_spawn()

        assert _agent_children(service_dir) == [placed.cgroup_dir.name]

    def test_a_refused_split_places_a_spawn_that_reports_the_refusal(self, tmp_path, config):
        _, own = split_service_tree(tmp_path, controllers='cpu pids')
        manager = AgentCgroups(config, cgroup_root=tmp_path, remove_child=remove_tree)
        refusal = manager.prepare('test', own)
        assert isinstance(refusal, SplitRefusal)

        placement = _placement(manager)

        with pytest.raises(AgentCgroupUnavailable, match=re.escape(refusal.reason)):
            placement.before_spawn()

    def test_a_child_that_cannot_be_made_is_reported_naming_its_path(self, tmp_path, config):
        manager, service_dir = _split(tmp_path, config)
        placement = _placement(manager)
        shutil.rmtree(service_dir)
        service_dir.write_text('')

        with pytest.raises(AgentCgroupUnavailable, match=re.escape(str(service_dir))):
            placement.before_spawn()


class TestAfterAttempt:
    def test_an_exited_attempt_is_read_at_exit_and_its_child_removed(self, tmp_path, config):
        manager, _ = _split(tmp_path, config)
        placement = _placement(manager)
        placed = placement.before_spawn()
        seed_attempt(placed.cgroup_dir, cpu_usec=5000, memory_peak=123_456, populated=False)

        reading = placement.after_attempt(placed)

        assert reading.cgroup_capture is CgroupCapture.EXIT
        assert reading.cpu_usec == 5000
        assert reading.memory_peak_bytes == 123_456
        assert not placed.cgroup_dir.exists()

    def test_an_attempt_that_left_processes_behind_is_read_as_lingering_and_kept(self, tmp_path, config):
        manager, _ = _split(tmp_path, config, exit_settle_secs=_BRIEF_SETTLE_SECS)
        placement = _placement(manager)
        placed = placement.before_spawn()
        seed_attempt(placed.cgroup_dir, cpu_usec=5000, memory_peak=123_456, populated=True)

        reading = placement.after_attempt(placed)

        assert reading.cgroup_capture is CgroupCapture.LINGERING
        assert reading.cpu_usec == 5000
        assert placed.cgroup_dir.is_dir()
        assert not (placed.cgroup_dir / 'cgroup.kill').exists()

    def test_a_child_that_empties_within_the_settle_window_is_read_at_exit_and_removed(self, tmp_path, config):
        manager, _ = _split(tmp_path, config, exit_settle_secs=30.0)
        placement = _placement(manager)
        placed = placement.before_spawn()
        seed_attempt(placed.cgroup_dir, cpu_usec=5000, memory_peak=123_456, populated=True)
        tool_server_exits = threading.Timer(0.05, set_populated, (placed.cgroup_dir, False))
        tool_server_exits.start()
        try:
            reading = placement.after_attempt(placed)
        finally:
            tool_server_exits.cancel()

        assert reading.cgroup_capture is CgroupCapture.EXIT
        assert reading.cpu_usec == 5000
        assert not placed.cgroup_dir.exists()

    def test_an_unreadable_events_file_is_treated_as_lingering_and_kept(self, tmp_path, config):
        manager, _ = _split(tmp_path, config, exit_settle_secs=_BRIEF_SETTLE_SECS)
        placement = _placement(manager)
        placed = placement.before_spawn()
        seed_attempt(placed.cgroup_dir, cpu_usec=5000, memory_peak=123_456, populated=False)
        (placed.cgroup_dir / 'cgroup.events').unlink()

        reading = placement.after_attempt(placed)

        assert reading.cgroup_capture is CgroupCapture.LINGERING
        assert placed.cgroup_dir.is_dir()

    def test_a_failed_removal_keeps_the_reading_and_never_raises(self, tmp_path, config):
        def refuse(path: Path) -> None:
            raise OSError(16, 'Device or resource busy', str(path))

        manager, _ = _split(tmp_path, config, remove_child=refuse)
        placement = _placement(manager)
        placed = placement.before_spawn()
        seed_attempt(placed.cgroup_dir, cpu_usec=5000, memory_peak=123_456, populated=False)

        reading = placement.after_attempt(placed)

        assert reading.cgroup_capture is CgroupCapture.EXIT
        assert reading.cpu_usec == 5000
        assert placed.cgroup_dir.is_dir()


class TestSweep:
    def test_an_unprepared_manager_does_not_sweep(self, tmp_path, config):
        service_dir, _ = split_service_tree(tmp_path)
        old = service_dir / 'agent-old'
        seed_attempt(old, cpu_usec=1, memory_peak=1, populated=False)
        manager = AgentCgroups(config, cgroup_root=tmp_path, remove_child=remove_tree)

        assert manager.sweep() is None
        assert old.is_dir()

    def test_a_refused_manager_does_not_sweep(self, tmp_path, config):
        service_dir, own = split_service_tree(tmp_path, controllers='cpu pids')
        old = service_dir / 'agent-old'
        seed_attempt(old, cpu_usec=1, memory_peak=1, populated=False)
        manager = AgentCgroups(config, cgroup_root=tmp_path, remove_child=remove_tree)
        manager.prepare('test', own)

        assert manager.sweep() is None
        assert old.is_dir()

    def test_only_empty_agent_children_are_removed(self, tmp_path, config):
        manager, service_dir = _split(tmp_path, config)
        seed_attempt(service_dir / 'agent-empty', cpu_usec=1, memory_peak=1, populated=False)
        seed_attempt(service_dir / 'agent-busy', cpu_usec=1, memory_peak=1, populated=True)
        seed_attempt(service_dir / 'other-empty', cpu_usec=1, memory_peak=1, populated=False)
        set_populated(service_dir / 'daemon', False)

        outcome = manager.sweep()

        assert outcome == SweepOutcome(removed=1, lingering=1, failed=0)
        assert _agent_children(service_dir) == ['agent-busy']
        assert (service_dir / 'other-empty').is_dir()
        assert (service_dir / 'daemon').is_dir()

    def test_a_child_that_cannot_be_removed_is_counted_as_failed(self, tmp_path, config):
        def refuse(path: Path) -> None:
            raise OSError(16, 'Device or resource busy', str(path))

        manager, service_dir = _split(tmp_path, config, remove_child=refuse)
        seed_attempt(service_dir / 'agent-empty', cpu_usec=1, memory_peak=1, populated=False)

        assert manager.sweep() == SweepOutcome(removed=0, lingering=0, failed=1)

    def test_a_lingering_child_is_removed_once_the_kernel_reports_it_empty(self, tmp_path, config):
        manager, service_dir = _split(tmp_path, config, exit_settle_secs=_BRIEF_SETTLE_SECS)
        placement = _placement(manager)
        placed = placement.before_spawn()
        seed_attempt(placed.cgroup_dir, cpu_usec=5000, memory_peak=1, populated=True)
        placement.after_attempt(placed)
        assert manager.sweep() == SweepOutcome(removed=0, lingering=1, failed=0)

        set_populated(placed.cgroup_dir, False)

        assert manager.sweep() == SweepOutcome(removed=1, lingering=0, failed=0)
        assert _agent_children(service_dir) == []

    def test_a_child_between_spawn_and_reading_survives_a_sweep(self, tmp_path, config):
        manager, _ = _split(tmp_path, config)
        placement = _placement(manager)
        placed = placement.before_spawn()
        seed_attempt(placed.cgroup_dir, cpu_usec=5000, memory_peak=1, populated=False)

        assert manager.sweep() == SweepOutcome(removed=0, lingering=0, failed=0)
        assert placed.cgroup_dir.is_dir()

        assert placement.after_attempt(placed).cgroup_capture is CgroupCapture.EXIT
        assert not placed.cgroup_dir.exists()

    def test_prepare_sweeps_the_children_an_earlier_incarnation_left(self, tmp_path, config):
        service_dir, own = split_service_tree(tmp_path)
        seed_attempt(service_dir / 'agent-old', cpu_usec=1, memory_peak=1, populated=False)
        manager = AgentCgroups(config, cgroup_root=tmp_path, remove_child=remove_tree)

        manager.prepare('test', own)

        assert _agent_children(service_dir) == []

    @pytest.mark.asyncio
    async def test_a_sweep_pass_sweeps_off_the_loop(self, tmp_path, config):
        manager, service_dir = _split(tmp_path, config)
        seed_attempt(service_dir / 'agent-empty', cpu_usec=1, memory_peak=1, populated=False)

        await manager.sweep_pass()

        assert _agent_children(service_dir) == []


#: One shell that joins its child cgroup and pipes 64 MB through head and tail,
#: bounded by the child's own time rather than the host's wall clock.
_ATTEMPT_OWN_TIME_BUDGET_SECS = 30.0


class TestRealDelegatedService:
    @pytest.mark.host
    def test_a_real_service_splits_with_memory_only_and_reads_an_attempt(self, config):
        with delegated_orchestrator_service() as (project_id, control_group):
            manager = AgentCgroups(config)
            outcome = manager.prepare(project_id, f'{control_group}/daemon')
            if isinstance(outcome, SplitRefusal):
                pytest.skip(f'the split was refused: {outcome.reason}')
            assert (outcome.service_dir / SUBTREE_CONTROL).read_text().split() == ['memory']

            placement = _placement(manager, task_id='10462', role='implementer')
            placed = placement.before_spawn()
            assert placed.cgroup_dir.is_dir()
            assert not (placed.cgroup_dir / 'cpu.weight').exists()

            procs = placed.cgroup_dir / 'cgroup.procs'
            joined = run_on_own_time(
                ['/bin/sh', '-c',
                 f'printf "%s\\n" $$ > {procs} || exit 97; head -c 64000000 /dev/zero | tail -c 1 >/dev/null'],
                budget=_ATTEMPT_OWN_TIME_BUDGET_SECS,
            )
            if joined.returncode == 97:
                placement.after_attempt(placed)
                pytest.skip(f'joining {procs} was refused: {joined.stderr.strip()!r}')
            reading = placement.after_attempt(placed)

            assert reading.cgroup_capture is CgroupCapture.EXIT, reading.cgroup_capture_reason
            assert reading.cpu_usec is not None and reading.cpu_usec >= 1
            assert reading.memory_peak_bytes is not None and reading.memory_peak_bytes > 0
            assert not placed.cgroup_dir.exists()
