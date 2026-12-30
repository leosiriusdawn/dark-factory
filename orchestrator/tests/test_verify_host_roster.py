"""The live roster's planner: which hosts a reload admits, undrains, retires, retunes or refuses."""

import dataclasses

import pytest

from orchestrator.config import VerifyRunnerConfig
from orchestrator.verify_host_roster import (
    IDENTITY_FIELDS,
    LIVE_FIELDS,
    HostChange,
    HostPlan,
    host_report_rows,
    plan_host_changes,
)


def _runner(name: str, *, enabled: bool = True, **fields: object) -> VerifyRunnerConfig:
    values: dict[str, object] = {
        'name': name,
        'ssh_host': f'{name}-ssh',
        'git_remote': name,
        'df_checkout_path': f'/srv/{name}/dark-factory',
        'enabled': enabled,
        **fields,
    }
    return VerifyRunnerConfig.model_validate(values)


def _plan(
    live: list[VerifyRunnerConfig],
    fresh: list[VerifyRunnerConfig],
    *,
    gate_available: bool = True,
    draining: frozenset[str] = frozenset(),
) -> HostPlan:
    return plan_host_changes(live, fresh, gate_available=gate_available, draining=draining)


def _change(plan: HostPlan, name: str) -> HostChange:
    (change,) = [change for change in plan.changes if change.name == name]
    return change


def _written(plan: HostPlan) -> dict[str, VerifyRunnerConfig]:
    return {runner.name: runner for runner in plan.runners_to_write}


class TestFieldPartition:
    def test_every_runner_field_is_identity_or_live_and_never_both(self):
        fields = set(VerifyRunnerConfig.model_fields)

        assert not IDENTITY_FIELDS & LIVE_FIELDS
        assert fields - (IDENTITY_FIELDS | LIVE_FIELDS) == set(), 'classify the new runner field'
        assert (IDENTITY_FIELDS | LIVE_FIELDS) - fields == set()

    def test_the_live_fields_are_the_enable_flag_and_the_task_slot_count(self):
        assert frozenset({'enabled', 'task_slots'}) == LIVE_FIELDS


class TestEnabledInFreshOnly:
    @pytest.mark.parametrize(
        'live', [pytest.param([], id='absent'), pytest.param([_runner('box', enabled=False)], id='disabled')],
    )
    def test_a_newly_enabled_host_is_admitted_when_a_gate_exists(self, live):
        fresh_box = _runner('box')

        plan = _plan(live, [fresh_box])

        change = _change(plan, 'box')
        assert change.action == 'admit'
        assert change.entry == fresh_box
        assert plan.runners_to_write == (fresh_box,)

    def test_with_no_deployed_sha_a_new_host_is_refused_and_not_written(self):
        plan = _plan([], [_runner('box')], gate_available=False)

        change = _change(plan, 'box')
        assert change.action == 'refused'
        assert 'deployed sha' in change.reason
        assert change.entry is None
        assert plan.runners_to_write == ()

    def test_with_no_deployed_sha_a_disabled_host_keeps_its_live_entry(self):
        live_box = _runner('box', enabled=False)

        plan = _plan([live_box], [_runner('box')], gate_available=False)

        assert _change(plan, 'box').action == 'refused'
        assert plan.runners_to_write == (live_box,)

    def test_a_draining_host_enabled_again_under_its_identity_is_undrained(self):
        fresh_box = _runner('box')

        plan = _plan([_runner('box', enabled=False)], [fresh_box], draining=frozenset({'box'}))

        assert _change(plan, 'box').action == 'undrain'
        assert plan.runners_to_write == (fresh_box,)

    def test_a_draining_host_enabled_again_under_another_identity_is_refused(self):
        live = [_runner('box', enabled=False)]

        plan = _plan(live, [_runner('box', ssh_host='elsewhere')], draining=frozenset({'box'}))

        change = _change(plan, 'box')
        assert change.action == 'refused'
        assert 'still draining under its old identity' in change.reason
        assert plan.runners_to_write == tuple(live)

    def test_a_host_removed_while_draining_and_put_back_is_refused_for_its_removal(self):
        plan = _plan([], [_runner('box')], draining=frozenset({'box'}))

        change = _change(plan, 'box')
        assert change.action == 'refused'
        assert 'its removal dropped the entry it runs under' in change.reason
        assert plan.runners_to_write == ()


class TestEnabledInLiveOnly:
    @pytest.mark.parametrize(
        'fresh',
        [pytest.param([], id='removed'), pytest.param([_runner('laptop', enabled=False)], id='disabled')],
    )
    def test_a_host_leaving_the_enabled_set_is_retired(self, fresh):
        plan = _plan([_runner('laptop')], fresh)

        assert _change(plan, 'laptop').action == 'retire'
        assert plan.runners_to_write == tuple(fresh)


class TestAHostThatMayHoldALeaseKeepsItsIdentity:
    """An undrain compares against the written entry, so it must name the identity the lease runs under."""

    def test_a_retire_that_also_edits_identity_writes_the_old_identity(self):
        live_laptop = _runner('laptop')

        plan = _plan([live_laptop], [_runner('laptop', enabled=False, ssh_host='elsewhere', task_slots=1)])

        change = _change(plan, 'laptop')
        assert change.action == 'retire'
        assert change.changed_fields == ('ssh_host',)
        assert 'ssh_host' in change.reason
        (written,) = plan.runners_to_write
        assert (written.ssh_host, written.enabled, written.task_slots) == ('laptop-ssh', False, 1)

    def test_an_identity_edit_to_a_draining_host_waits_until_it_has_left(self):
        live_laptop = _runner('laptop', enabled=False)
        edited = _runner('laptop', enabled=False, ssh_host='elsewhere')

        while_draining = _plan([live_laptop], [edited], draining=frozenset({'laptop'}))
        after_it_left = _plan([live_laptop], [edited])

        assert while_draining.runners_to_write == (live_laptop,)
        assert after_it_left.runners_to_write == (edited,)

    @pytest.mark.defect('review:11735:c40bf81c6c57')
    def test_a_host_removed_while_draining_cannot_come_back_as_a_disabled_entry_with_a_new_identity(self):
        draining = frozenset({'laptop'})
        moved = _runner('laptop', enabled=False, ssh_host='elsewhere')

        put_back = _plan([], [moved], draining=draining)
        enabled = _plan(
            list(put_back.runners_to_write), [_runner('laptop', ssh_host='elsewhere')], draining=draining,
        )
        after_it_left = _plan([], [moved])

        for plan in (put_back, enabled):
            assert _change(plan, 'laptop').action == 'refused'
            assert 'its removal dropped the entry it runs under' in _change(plan, 'laptop').reason
            assert plan.runners_to_write == ()
        assert after_it_left.runners_to_write == (moved,)


class TestEnabledInBoth:
    @pytest.mark.parametrize(
        ('field', 'value'), [('ssh_host', 'elsewhere'), ('config_path', '/srv/laptop/other.yaml')],
    )
    def test_an_identity_change_is_refused_and_keeps_the_live_entry_in_place(self, field, value):
        live_laptop = _runner('laptop')
        box = _runner('box')

        plan = _plan([live_laptop, box], [box, _runner('laptop', **{field: value})])

        change = _change(plan, 'laptop')
        assert change.action == 'refused'
        assert change.changed_fields == (field,)
        assert field in change.reason
        assert plan.runners_to_write == (box, live_laptop)

    def test_a_task_slot_change_alone_is_a_retune(self):
        fresh_laptop = _runner('laptop', task_slots=2)

        plan = _plan([_runner('laptop', task_slots=0)], [fresh_laptop])

        change = _change(plan, 'laptop')
        assert change.action == 'retune'
        assert change.changed_fields == ('task_slots',)
        assert change.entry == fresh_laptop

    def test_an_identical_host_is_unchanged(self):
        plan = _plan([_runner('laptop')], [_runner('laptop')])

        assert _change(plan, 'laptop').action == 'unchanged'


class TestRunnersToWrite:
    def test_with_nothing_refused_the_fresh_list_is_written_as_is_in_its_order(self):
        live = [_runner('laptop'), _runner('old'), _runner('tuned', task_slots=1)]
        fresh = [_runner('tuned', task_slots=3), _runner('box'), _runner('laptop'), _runner('old', enabled=False)]

        plan = _plan(live, fresh)

        assert {change.name: change.action for change in plan.changes} == {
            'laptop': 'unchanged', 'old': 'retire', 'tuned': 'retune', 'box': 'admit',
        }
        assert plan.runners_to_write == tuple(fresh)


class TestReportRows:
    def _plan_of_every_action(self) -> HostPlan:
        live = [
            _runner('laptop'), _runner('old'), _runner('tuned', task_slots=1),
            _runner('moved'), _runner('drained', enabled=False),
        ]
        fresh = [
            _runner('laptop'), _runner('box'), _runner('tuned', task_slots=2),
            _runner('moved', ssh_host='elsewhere'), _runner('drained'),
        ]
        return _plan(live, fresh, draining=frozenset({'drained'}))

    def test_an_applied_reload_reports_each_moved_host_once_with_its_disposition(self):
        rows = host_report_rows(self._plan_of_every_action(), reloaded=True, error=None, speculation_headroom=1)

        by_name = {row['name']: row for row in rows}
        assert set(by_name) == {'box', 'old', 'tuned', 'moved', 'drained'}
        assert {name: (row['action'], row['disposition']) for name, row in by_name.items()} == {
            'box': ('admit', 'applied'),
            'old': ('retire', 'applied'),
            'tuned': ('retune', 'applied'),
            'drained': ('undrain', 'applied'),
            'moved': ('refused', 'restart_required'),
        }
        for row in rows:
            assert set(row) == {'name', 'action', 'disposition', 'reason', 'speculation_headroom'}
            assert row['speculation_headroom'] == 1
            assert row['reason']

    def test_a_rolled_back_reload_reports_every_moved_host_refused_with_the_error(self):
        rows = host_report_rows(
            self._plan_of_every_action(), reloaded=False, error='hybrid-invariant: boom', speculation_headroom=0,
        )

        assert len(rows) == 5
        assert {row['disposition'] for row in rows} == {'refused'}
        assert {row['reason'] for row in rows} == {'hybrid-invariant: boom'}


class TestImmutability:
    def test_a_plan_and_its_changes_are_frozen(self):
        plan = _plan([], [_runner('box')])

        pytest.raises(dataclasses.FrozenInstanceError, setattr, plan, 'changes', ())
        pytest.raises(dataclasses.FrozenInstanceError, setattr, plan.changes[0], 'action', 'retire')
