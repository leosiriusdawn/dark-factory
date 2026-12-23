"""SpecLaneSeedLockWait: how long one acquire_spec_lane waits on each lane's lock.

Pure arithmetic: no git, no clock, no process. The cost class is small (no
mark). The end-to-end behaviour, a real seed blocked on a real lane lock, is in
test_spec_lane_lock_timeout.py.
"""

from __future__ import annotations

import math

import pytest

from orchestrator.spec_lane_seed_lock_wait import (
    DEFAULT_SPEC_LANE_SEED_LOCK_WAIT,
    SpecLaneSeedLockWait,
)


class TestDefaultPolicy:
    def test_a_lone_candidate_gets_the_whole_budget(self):
        assert DEFAULT_SPEC_LANE_SEED_LOCK_WAIT.lane_wait(0.0, another_lane_free=False) == 1200.0

    def test_a_candidate_with_a_free_alternative_gets_the_short_wait(self):
        assert DEFAULT_SPEC_LANE_SEED_LOCK_WAIT.lane_wait(0.0, another_lane_free=True) == 30.0


class TestTheBudgetIsOneDeadline:
    def test_a_lone_candidate_gets_only_what_remains(self):
        assert DEFAULT_SPEC_LANE_SEED_LOCK_WAIT.lane_wait(31.0, another_lane_free=False) == 1169.0

    def test_the_short_wait_is_capped_by_what_remains(self):
        assert DEFAULT_SPEC_LANE_SEED_LOCK_WAIT.lane_wait(1190.0, another_lane_free=True) == 10.0

    @pytest.mark.parametrize('elapsed', [1200.0, 5000.0])
    @pytest.mark.parametrize('another_lane_free', [False, True])
    def test_a_spent_budget_gives_a_try_lock_never_a_negative_wait(
        self, elapsed: float, another_lane_free: bool,
    ):
        wait = DEFAULT_SPEC_LANE_SEED_LOCK_WAIT.lane_wait(
            elapsed, another_lane_free=another_lane_free,
        )

        assert wait == 0.0


class TestNoShortWait:
    policy = SpecLaneSeedLockWait(budget_secs=100.0, while_another_lane_free_secs=0.0)

    def test_a_candidate_with_a_free_alternative_only_try_locks(self):
        assert self.policy.lane_wait(0.0, another_lane_free=True) == 0.0

    def test_a_lone_candidate_still_gets_the_remainder(self):
        assert self.policy.lane_wait(40.0, another_lane_free=False) == 60.0


class TestConstructionEnforcesTheInvariant:
    @pytest.mark.parametrize(
        ('budget_secs', 'while_another_lane_free_secs'),
        [(0.0, 0.0), (-1.0, 0.0), (math.inf, 30.0), (30.0, -1.0), (30.0, 31.0)],
    )
    def test_a_broken_invariant_raises_naming_it_and_the_values(
        self, budget_secs: float, while_another_lane_free_secs: float,
    ):
        with pytest.raises(ValueError) as raised:
            SpecLaneSeedLockWait(
                budget_secs=budget_secs,
                while_another_lane_free_secs=while_another_lane_free_secs,
            )

        message = str(raised.value)
        assert '0 < budget_secs' in message
        assert '0 <= while_another_lane_free_secs <= budget_secs' in message
        assert 'finite' in message
        assert repr(budget_secs) in message
        assert repr(while_another_lane_free_secs) in message
