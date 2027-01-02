"""``merge_lane/host_health.py``: when a benched verify host's episode is due an alarm, and how host occupancy reads."""

import pytest

from orchestrator.merge_lane.host_health import (
    HostUnavailability,
    LeaseActivity,
    LeaseRow,
    escalation_policy,
    leased_by_host,
    occupancy_suffix,
    verifying_by_host,
)
from orchestrator.remote_gate import RunnerUnavailableKind


class TestHostAlarmDue:
    """HostUnavailability.alarm_due: whether a bench episode warrants an open alarm (task 5290).

    The immediate escalation policy, OR the streak ladder, OR the time gate
    when it is enabled; the bench site and the reprobe sweep both ask it.
    """

    @staticmethod
    def _entry(
        *, streak: int = 1, downtime: float = 0.0,
        kind: RunnerUnavailableKind = 'transport', sticky: bool = False,
    ):
        return HostUnavailability(
            streak=streak, first_unavailable_at=1000.0 - downtime,
            reason='ssh: connect timed out', kind=kind, sticky=sticky,
        )

    @staticmethod
    def _due(entry, *, after_n: int = 3, after_secs: float = 600.0) -> bool:
        return entry.alarm_due(1000.0, after_n=after_n, after_secs=after_secs)

    @pytest.mark.parametrize('downtime', [0.0, 30.0, 1e6])
    def test_a_streak_at_the_threshold_is_due_whatever_the_downtime(self, downtime):
        assert self._due(self._entry(streak=3, downtime=downtime))

    def test_downtime_past_the_time_gate_is_due_below_the_streak(self):
        assert self._due(self._entry(streak=1, downtime=600.0))

    def test_zero_secs_disables_the_time_arm(self):
        assert not self._due(self._entry(streak=1, downtime=1e6), after_secs=0.0)

    def test_both_below_is_not_due(self):
        assert not self._due(self._entry(streak=2, downtime=599.0))

    @pytest.mark.parametrize(('kind', 'sticky'), [('wire_shape', False), ('gate', True)])
    def test_an_immediate_policy_bench_is_due_at_once(self, kind, sticky):
        assert self._due(self._entry(streak=1, downtime=0.0, kind=kind, sticky=sticky))


def test_a_disk_bench_files_its_l1_on_time_alone() -> None:
    assert escalation_policy('host_disk_pressure', sticky=False) == 'timed'


def test_a_sticky_disk_bench_files_its_l1_at_once() -> None:
    assert escalation_policy('host_disk_pressure', sticky=True) == 'immediate'


def _row(
    host: str, task_id: str, activity: LeaseActivity, *, host_quarantined: bool = False,
) -> LeaseRow:
    return LeaseRow(
        host=host, task_id=task_id, request_id=f'mr-{task_id}',
        activity=activity, host_quarantined=host_quarantined,
    )


_OCCUPANCY_ROWS = (
    _row('local', '5301', LeaseActivity.VERIFYING),
    _row('laptop', '5300', LeaseActivity.FINISHED),
    _row('desk', '5299', LeaseActivity.VERIFYING, host_quarantined=True),
    _row('nuc', '5298', LeaseActivity.VERIFIED_PENDING_LANDING),
    _row('local', '5297', LeaseActivity.DISPATCHING),
)


def test_a_row_released_at_its_verdict_holds_no_lease() -> None:
    assert leased_by_host(_OCCUPANCY_ROWS) == {
        'local': ['5301', '5297'], 'laptop': ['5300'], 'desk': ['5299'],
    }


def test_only_live_rows_on_hosts_not_quarantined_count_as_verifying() -> None:
    assert verifying_by_host(_OCCUPANCY_ROWS) == {'local': ['5301', '5297']}


def test_the_occupancy_suffix_names_every_row_and_counts_the_verifying_hosts() -> None:
    assert occupancy_suffix(_OCCUPANCY_ROWS, hosts_total=4) == (
        ' | verifying 1/4 hosts: local=5301 laptop=5300(finished) desk=5299(verifying,quarantined)'
        ' nuc=5298(verified_pending_landing) local=5297'
    )


def test_the_occupancy_suffix_is_empty_with_no_row() -> None:
    assert occupancy_suffix([], hosts_total=2) == ''
