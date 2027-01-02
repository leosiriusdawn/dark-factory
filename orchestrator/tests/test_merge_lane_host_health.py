"""``merge_lane/host_health.py``: when a benched verify host's episode is due an alarm."""

import pytest

from orchestrator.merge_lane.host_health import HostUnavailability, escalation_policy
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
