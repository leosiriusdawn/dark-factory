"""The credit tariff of each subscription-billed candidate model, and what a usage costs under it.

Rationale (which tokens count, which promotions are applied, why): plans/live-shadow-eval-prd.md
decision 16.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta
from enum import StrEnum
from types import MappingProxyType

from orchestrator.agents.token_pricing import TokenUsage
from orchestrator.evals.configs import GLM_FLASH_MODEL, GLM_MODEL, MIMO_FLASH_MODEL, MIMO_PRO_MODEL


class CreditPlan(StrEnum):
    MIMO_TOKEN_PLAN = 'mimo_token_plan'
    GLM_CODING_PLAN = 'glm_coding_plan'


@dataclass(frozen=True)
class CreditRate:
    """Published credits per *per_tokens* cache-miss, cache-hit and output tokens."""

    miss: float
    hit: float
    output: float
    per_tokens: int


@dataclass(frozen=True)
class PeakHours:
    """Daily peak hours in UTC, on *weekdays* (Monday is 0)."""

    weekdays: frozenset[int]
    start: time
    end: time

    def overlaps(self, started_at: datetime, ended_at: datetime) -> bool:
        started_at, ended_at = started_at.astimezone(UTC), ended_at.astimezone(UTC)
        day = started_at.date()
        while day <= ended_at.date():
            if day.weekday() in self.weekdays:
                peak_start = datetime.combine(day, self.start, tzinfo=UTC)
                peak_end = datetime.combine(day, self.end, tzinfo=UTC)
                if started_at < peak_end and ended_at > peak_start:
                    return True
            day += timedelta(days=1)
        return False


@dataclass(frozen=True)
class OffPeak:
    coefficient: float
    peak: PeakHours


@dataclass(frozen=True)
class CreditTariff:
    plan: CreditPlan
    rate: CreditRate
    off_peak: OffPeak | None


@dataclass(frozen=True)
class CreditCharge:
    credits: float
    coefficient: float


class NoCreditTariff(LookupError):
    def __init__(self, model: str) -> None:
        super().__init__(f'no credit tariff for model {model!r}')
        self.model = model


_GLM_OFF_PEAK = OffPeak(0.5, PeakHours(frozenset(range(5)), time(6, 0), time(10, 0)))

CREDIT_TARIFFS: Mapping[str, CreditTariff] = MappingProxyType({
    # https://mimo.mi.com/docs/en-US/price/token-plan (retrieved 2026-10-31)
    MIMO_PRO_MODEL: CreditTariff(CreditPlan.MIMO_TOKEN_PLAN, CreditRate(300, 2.5, 600, 1), None),
    MIMO_FLASH_MODEL: CreditTariff(CreditPlan.MIMO_TOKEN_PLAN, CreditRate(100, 2, 200, 1), None),
    # https://docs.z.ai/devpack/overview (retrieved 2026-12-17)
    GLM_MODEL: CreditTariff(CreditPlan.GLM_CODING_PLAN, CreditRate(4.6, 1.1, 16, 10_000), _GLM_OFF_PEAK),
    # https://docs.z.ai/devpack/overview (retrieved 2026-12-08). List rate: its
    # 2026-11-24..2026-12-24 promotion is not applied (PRD decision 16).
    GLM_FLASH_MODEL: CreditTariff(CreditPlan.GLM_CODING_PLAN, CreditRate(2.3, 0.56, 8, 10_000), _GLM_OFF_PEAK),
})


def credits_for_usage(
    model: str, usage: TokenUsage, *, started_at: datetime, ended_at: datetime,
) -> CreditCharge:
    if ended_at < started_at:
        raise ValueError(
            f'credit window ends at {ended_at.isoformat()} before it starts at {started_at.isoformat()}'
        )
    tariff = CREDIT_TARIFFS.get(model)
    if tariff is None:
        raise NoCreditTariff(model)
    rate = tariff.rate
    miss = usage.input_tokens + usage.cache_create_tokens
    full = (miss * rate.miss + usage.cache_read_tokens * rate.hit + usage.output_tokens * rate.output) / rate.per_tokens
    coefficient = _coefficient(tariff.off_peak, started_at, ended_at)
    return CreditCharge(credits=full * coefficient, coefficient=coefficient)


def _coefficient(off_peak: OffPeak | None, started_at: datetime, ended_at: datetime) -> float:
    if off_peak is None or off_peak.peak.overlaps(started_at, ended_at):
        return 1.0
    return off_peak.coefficient
