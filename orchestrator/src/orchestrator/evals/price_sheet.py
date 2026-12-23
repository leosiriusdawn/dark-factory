"""The private eval price sheet: what this operator pays, read by the shadow report's all-in view.

Prices are instance-specific, so they never live in a tracked file and this
module holds none: the sheet is a PRIVATE YAML at ``$ORCH_EVAL_PRICE_SHEET``,
else ``<operator config dir>/eval-price-sheet.yaml``
(orchestrator/src/orchestrator/operator_config_home.py::operator_config_dir).
``config/eval-price-sheet.example.yaml`` is its tracked shape, with placeholder
prices. A missing sheet is a :class:`MissingPriceSheet` (the caller says what it
cannot price without one); a malformed one is a :class:`PriceSheetError` naming
the file and field, never read as missing.

Each section turns what the operator buys into one per-unit rate the pricing
of a cell multiplies by (plans/live-shadow-eval-prd.md C5, "All-in cost per
finished task").
"""

from __future__ import annotations

import datetime
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from orchestrator.evals.credits import CreditPlan
from orchestrator.operator_config_home import operator_config_dir

__all__ = [
    'PRICE_SHEET_ENV',
    'PRICE_SHEET_NAME',
    'ClaudeSeat',
    'CreditPlanPrice',
    'LevelTwoShare',
    'MissingPriceSheet',
    'Period',
    'PriceSheet',
    'PriceSheetError',
    'WeeklyCapacityPlan',
    'load_price_sheet',
    'price_sheet_path',
]

PRICE_SHEET_ENV = 'ORCH_EVAL_PRICE_SHEET'
PRICE_SHEET_NAME = 'eval-price-sheet.yaml'

_WEEKS_PER_YEAR = 52
_MONTHS_PER_YEAR = 12


class PriceSheetError(ValueError):
    """The sheet cannot be located or read; the message names the file (or the variables) and the field."""


def price_sheet_path(env: Mapping[str, str]) -> Path:
    """``$ORCH_EVAL_PRICE_SHEET``, else the operator config dir's ``eval-price-sheet.yaml``."""
    override = env.get(PRICE_SHEET_ENV)
    if override:
        return Path(override)
    config_dir = operator_config_dir(env)
    if config_dir is None:
        raise PriceSheetError(
            f'cannot locate the eval price sheet: none of {PRICE_SHEET_ENV}, XDG_CONFIG_HOME and HOME is set'
        )
    return config_dir / PRICE_SHEET_NAME


class Period(StrEnum):
    WEEK = 'week'
    MONTH = 'month'

    @property
    def weeks(self) -> float:
        """How many weeks one period spans (a month is 52/12 weeks)."""
        if self is Period.WEEK:
            return 1
        return _WEEKS_PER_YEAR / _MONTHS_PER_YEAR


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra='forbid')


class ClaudeSeat(_Frozen):
    """The Claude subscription seat: its monthly price and its weekly limits, in list dollars."""

    monthly_price: float = Field(gt=0, description='Seat price per month, in the billing currency.')
    usd_per_currency_unit: float = Field(gt=0)
    weekly_limit_list_usd: float = Field(gt=0, description='List dollars the seat serves per week.')
    scoped_weekly_limit_list_usd: float = Field(
        gt=0, description='List dollars per week of a model with its own tighter weekly limit.',
    )

    @property
    def weekly_price_usd(self) -> float:
        return self.monthly_price * self.usd_per_currency_unit * _MONTHS_PER_YEAR / _WEEKS_PER_YEAR

    @property
    def usd_per_list_usd(self) -> float:
        return self.weekly_price_usd / self.weekly_limit_list_usd

    @property
    def scoped_usd_per_list_usd(self) -> float:
        return self.weekly_price_usd / self.scoped_weekly_limit_list_usd


class CreditPlanPrice(_Frozen):
    """A credit-tariff plan: its price per period and the credits it grants per period."""

    price_usd: float = Field(gt=0)
    price_period: Period
    credits: float = Field(gt=0)
    credits_period: Period

    @property
    def usd_per_credit(self) -> float:
        weekly_price = self.price_usd / self.price_period.weeks
        weekly_credits = self.credits / self.credits_period.weeks
        return weekly_price / weekly_credits


class WeeklyCapacityPlan(_Frozen):
    """A plan bought for a price and measured by its weekly capacity in list dollars.

    Two plans have this shape: the ChatGPT login codex arms run on, and the
    Antigravity plan the agy arm runs on.
    """

    price_usd: float = Field(gt=0)
    period: Period
    weekly_capacity_list_usd: float | None = Field(
        default=None, gt=0, description='None while the capacity is unmeasured: the plan is then unpriced.',
    )

    @property
    def usd_per_list_usd(self) -> float | None:
        if self.weekly_capacity_list_usd is None:
            return None
        return (self.price_usd / self.period.weeks) / self.weekly_capacity_list_usd


class LevelTwoShare(_Frozen):
    """The measured share of implementer-caused failures that reached level 2, with its window and method."""

    share: float = Field(ge=0, le=1)
    window_from: datetime.date
    window_before: datetime.date
    failed_runs: int = Field(ge=1, description='The population the share was measured over.')
    method: str = Field(min_length=1)

    @model_validator(mode='after')
    def _window_is_ordered(self) -> LevelTwoShare:
        if self.window_from >= self.window_before:
            raise ValueError(
                f'window_from ({self.window_from}) must be before window_before ({self.window_before})'
            )
        return self


class PriceSheet(_Frozen):
    seat: ClaudeSeat
    credit_plans: dict[CreditPlan, CreditPlanPrice] = {}
    chatgpt_login: WeeklyCapacityPlan
    antigravity_plan: WeeklyCapacityPlan | None = None
    verify_usd_per_hour: float = Field(gt=0)
    escalation_charge_usd: float = Field(gt=0)
    level_two_share: LevelTwoShare


@dataclass(frozen=True)
class MissingPriceSheet:
    """No sheet at *path*; *reason* says so, naming the path."""

    path: Path
    reason: str


def load_price_sheet(path: Path) -> PriceSheet | MissingPriceSheet:
    """Parse the sheet at *path*; an absent file is a MissingPriceSheet, anything unreadable raises."""
    try:
        text = path.read_text()
    except FileNotFoundError:
        return MissingPriceSheet(path, f'no eval price sheet at {path}')
    except OSError as exc:
        raise PriceSheetError(f'{path}: cannot read the eval price sheet: {exc}') from exc
    try:
        document = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise PriceSheetError(f'{path}: not valid YAML: {exc}') from exc
    if not document:
        raise PriceSheetError(f'{path}: the eval price sheet is empty')
    if not isinstance(document, dict):
        raise PriceSheetError(
            f'{path}: the top level must be a mapping, got {type(document).__name__}'
        )
    try:
        return PriceSheet.model_validate(document)
    except ValidationError as exc:
        raise PriceSheetError(f'{path}: {_render(exc)}') from exc


def _render(exc: ValidationError) -> str:
    return '; '.join(
        f"{'.'.join(str(part) for part in error['loc']) or '<sheet>'}: {error['msg']}"
        for error in exc.errors()
    )
