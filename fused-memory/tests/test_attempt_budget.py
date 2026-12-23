"""How long one durable-queue attempt may run, and the error its expiry raises."""

import pytest

from fused_memory.attempt_budget import AttemptBudgetOverrun, AttemptBudgetPolicy


class TestAttemptBudgetPolicy:
    @pytest.mark.parametrize(
        ('overruns', 'expected'), [(0, 120.0), (1, 240.0), (2, 480.0), (5, 480.0), (5000, 480.0)]
    )
    def test_the_budget_doubles_per_overrun_up_to_the_cap(self, overruns, expected):
        policy = AttemptBudgetPolicy(base_s=120.0, max_s=480.0)
        assert policy.budget_for(overruns) == expected

    @pytest.mark.parametrize('overruns', [0, 1, 2, 7])
    def test_a_cap_equal_to_the_base_never_escalates(self, overruns):
        assert AttemptBudgetPolicy(base_s=2.0, max_s=2.0).budget_for(overruns) == 2.0

    def test_a_cap_below_the_base_is_refused_naming_both(self):
        with pytest.raises(ValueError) as excinfo:
            AttemptBudgetPolicy(base_s=120.0, max_s=60.0)
        assert '120.0' in str(excinfo.value)
        assert '60.0' in str(excinfo.value)

    @pytest.mark.parametrize('base_s', [0.0, -1.0])
    def test_a_non_positive_base_is_refused_naming_both(self, base_s):
        with pytest.raises(ValueError) as excinfo:
            AttemptBudgetPolicy(base_s=base_s, max_s=480.0)
        assert str(base_s) in str(excinfo.value)
        assert '480.0' in str(excinfo.value)


class TestAttemptBudgetOverrun:
    def _overrun(self) -> AttemptBudgetOverrun:
        return AttemptBudgetOverrun(
            item_id=55091,
            operation='add_memory_graphiti',
            group_id='reify',
            budget_s=120.0,
        )

    def test_it_is_a_timeout_error_so_the_queue_keeps_it_transient(self):
        overrun = self._overrun()
        assert isinstance(overrun, TimeoutError)
        assert 'TimeoutError' in [cls.__name__ for cls in type(overrun).__mro__]

    def test_its_message_names_the_item_operation_group_and_budget(self):
        message = str(self._overrun())
        for fragment in ('55091', 'add_memory_graphiti', 'reify', '120.0'):
            assert fragment in message

    def test_it_exposes_the_budget_it_overran(self):
        assert self._overrun().budget_s == 120.0
