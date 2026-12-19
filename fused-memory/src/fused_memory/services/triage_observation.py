"""The typed, text-free evidence the write-triage shadow measures for one write.

Contract: ``plans/write-triage-shadow-prd.md`` §1 (what a trial captures) and
§6 (the baseline judge's timing and spend). The judge meter
(``server/write_triage_judge.py::JudgeMeter``), the observer
(``server/triage_observer.py``) and the store
(``services/triage_store.py::TriageStore``) all use these one definitions.
This module holds ids, digests, enum values and numbers only, and imports
no server module.
"""

from __future__ import annotations

import math
from dataclasses import dataclass


def _require_count(name: str, value: object) -> None:
    if value is not None and (
        isinstance(value, bool) or not isinstance(value, int) or value < 0
    ):
        raise ValueError(f'{name} must be a non-negative int or None; got {value!r}')


def _require_seconds(name: str, value: object, *, optional: bool = False) -> None:
    if value is None and optional:
        return
    if (
        isinstance(value, bool)
        or not isinstance(value, int | float)
        or math.isnan(value)
        or value < 0
    ):
        raise ValueError(f'{name} must be a non-negative number of seconds; got {value!r}')


@dataclass(frozen=True, slots=True)
class JudgeAttempt:
    """One judge call: its latency, the provider's usage, and why it failed if it did.

    The three token fields are all ``None`` exactly when no usage was read
    (a failed attempt, or an answer whose usage was unreadable);
    ``reasoning_tokens`` alone may also be ``None`` on a read usage.
    """

    latency_seconds: float
    input_tokens: int | None
    output_tokens: int | None
    reasoning_tokens: int | None
    failure: str | None

    def __post_init__(self) -> None:
        _require_seconds('latency_seconds', self.latency_seconds)
        for name in ('input_tokens', 'output_tokens', 'reasoning_tokens'):
            _require_count(name, getattr(self, name))
        if (self.input_tokens is None) != (self.output_tokens is None):
            raise ValueError(
                'input_tokens and output_tokens are read together; got '
                f'{self.input_tokens!r} and {self.output_tokens!r}',
            )
        if self.input_tokens is None and self.reasoning_tokens is not None:
            raise ValueError(
                f'reasoning_tokens={self.reasoning_tokens!r} without a read usage',
            )
        if self.failure is not None and (not isinstance(self.failure, str) or not self.failure):
            raise ValueError(f'failure must be an exception class name or None; got {self.failure!r}')

    @property
    def has_usage(self) -> bool:
        return self.input_tokens is not None


@dataclass(frozen=True, slots=True)
class JudgeMeasurement:
    """The baseline judge's cost for one write: every attempt, in order, and its budget."""

    judge_called: bool
    budget_seconds: float | None
    elapsed_seconds: float
    attempts: tuple[JudgeAttempt, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.judge_called, bool):
            raise ValueError(f'judge_called must be a bool; got {self.judge_called!r}')
        if self.budget_seconds is not None and (
            isinstance(self.budget_seconds, bool)
            or not isinstance(self.budget_seconds, int | float)
            or math.isnan(self.budget_seconds)
            or self.budget_seconds <= 0
        ):
            raise ValueError(f'budget_seconds must be positive or None; got {self.budget_seconds!r}')
        _require_seconds('elapsed_seconds', self.elapsed_seconds)
        object.__setattr__(self, 'attempts', tuple(self.attempts))
        for attempt in self.attempts:
            if not isinstance(attempt, JudgeAttempt):
                raise ValueError(f'attempts holds JudgeAttempt only; got {attempt!r}')
        if not self.judge_called and self.attempts:
            raise ValueError(
                f'a measurement without a judge call has no attempts; got {len(self.attempts)}',
            )


#: A write whose judge was never reached (outside the judged band, or triage off).
NO_JUDGE_CALL = JudgeMeasurement(
    judge_called=False, budget_seconds=None, elapsed_seconds=0.0, attempts=(),
)
