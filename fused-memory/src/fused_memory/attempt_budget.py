"""How long one durable-queue attempt may run, and the error raised when the queue's own budget cancels it."""

from dataclasses import dataclass

_DOUBLINGS_PAST_ANY_CAP = 64


@dataclass(frozen=True)
class AttemptBudgetPolicy:
    base_s: float
    max_s: float

    def __post_init__(self) -> None:
        if not 0 < self.base_s <= self.max_s:
            raise ValueError(
                f'attempt budget needs 0 < base <= max, got base {self.base_s}s '
                f'and max {self.max_s}s'
            )

    def budget_for(self, overruns: int) -> float:
        return min(self.base_s * 2.0 ** min(overruns, _DOUBLINGS_PAST_ANY_CAP), self.max_s)


class AttemptBudgetOverrun(TimeoutError):
    def __init__(
        self, *, item_id: int, operation: str, group_id: str, budget_s: float
    ) -> None:
        self.item_id = item_id
        self.operation = operation
        self.group_id = group_id
        self.budget_s = budget_s
        super().__init__(
            f'durable queue attempt of item {item_id} ({operation}, '
            f'group_id={group_id!r}) overran its {budget_s}s budget'
        )
