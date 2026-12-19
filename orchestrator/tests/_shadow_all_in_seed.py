"""Seeds the all-in cost view's store: a control and two metered candidates on six implementer tasks.

Shared by the all-in, CLI and full-report tests, imported as a module (never a
test file importing another), as ``_shadow_report_seed.py`` is. Every price is
a round placeholder chosen for the arithmetic, never a real one.

Per task, by arm (``usable`` is the C4 verdict; the judge's spend is the eval
instrument's and never an arm's):

=========  ===========================  =======================  ============
arm        roles (list $)               verify / active          not usable
=========  ===========================  =======================  ============
control    opus impl 4, debug 1, rev 2  1800 s / 600 s           t6
deepseek   deepseek impl 1, debug 0.5,  3600 s / 900 s           t4, t6
           opus rev 2
codex      codex impl 2, debug 1,       1800 s / 1200 s          t5
           opus rev 2
=========  ===========================  =======================  ============
"""

from __future__ import annotations

import datetime
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

import yaml
from _shadow_report_seed import (
    BLOCKED_REVIEW_METRICS,
    KEPT_TIP,
    SETTLED_AT,
    SeededProject,
    seed_scored_cell,
    titled_rows,
)
from shared.config_models import UsageCapConfig

from orchestrator.evals import configs
from orchestrator.evals.credits import CreditPlan
from orchestrator.evals.price_sheet import (
    ClaudeSeat,
    CreditPlanPrice,
    LevelTwoShare,
    Period,
    PriceSheet,
    WeeklyCapacityPlan,
)
from orchestrator.evals.shadow_all_in import ALL_IN_TABLE_HEADER
from orchestrator.evals.shadow_cell_pricing import PurchaseRules
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_types import CostBasis

CONTROL = 'implementer-opus-xhigh-control'
DEEPSEEK = 'deepseek-flash-endpoint'
CODEX = 'codex-gpt6.2-sol'
GLM = 'glm-5.3-endpoint'
TASKS = tuple(f'{7100 + index}' for index in range(1, 7))
"""t1..t6."""

JUDGE_USD = 30.0

RULES = PurchaseRules(
    allowed_models=frozenset({'opus', 'sonnet', 'haiku'}),
    usage_cap=UsageCapConfig(scoped_cap_models=[]),
    chatgpt_login_models=frozenset({configs.CODEX_SOL_MODEL}),
)

SEAT_RATE = 0.12
"""Dollars per list dollar: a 12-dollar weekly seat price over a 100-dollar weekly limit."""
USD_PER_CREDIT = 0.01
"""A 10-dollar weekly GLM Coding Plan granting 1000 credits a week."""
VERIFY_USD_PER_HOUR = 2.0
ESCALATION_CHARGE = 10.0
LEVEL_TWO_SHARE = 0.5

SHEET = PriceSheet(
    seat=ClaudeSeat(
        monthly_price=52.0, usd_per_currency_unit=1.0,
        weekly_limit_list_usd=100.0, scoped_weekly_limit_list_usd=10.0,
    ),
    credit_plans={
        CreditPlan.GLM_CODING_PLAN: CreditPlanPrice(
            price_usd=10.0, price_period=Period.WEEK, credits=1000.0, credits_period=Period.WEEK,
        ),
    },
    chatgpt_login=WeeklyCapacityPlan(price_usd=10.0, period=Period.WEEK, weekly_capacity_list_usd=None),
    verify_usd_per_hour=VERIFY_USD_PER_HOUR,
    escalation_charge_usd=ESCALATION_CHARGE,
    level_two_share=LevelTwoShare(
        share=LEVEL_TWO_SHARE,
        window_from=datetime.date(2026, 11, 1),
        window_before=datetime.date(2026, 12, 1),
        failed_runs=8,
        method='seeded',
    ),
)


@dataclass(frozen=True)
class SeededArm:
    """One arm's per-task inputs, as the seed writes them."""

    candidate: str
    roles: Mapping[str, tuple[str, float, str]]
    """role -> (model, list dollars, cost_source); the judge is added by the seed."""
    verify_wall_secs: float
    active_secs: float
    not_usable: frozenset[str]
    cost_basis: CostBasis = CostBasis.METERED
    cost_credits: float = 0.0

    @property
    def model_spend(self) -> float:
        return sum(dollars for _, dollars, _ in self.roles.values())

    @property
    def configured_model(self) -> str:
        return self.roles['implementer'][0]


CONTROL_ARM = SeededArm(
    CONTROL,
    {'implementer': ('opus', 4.0, 'cli'), 'debugger': ('opus', 1.0, 'cli'), 'reviewer': ('opus', 2.0, 'cli')},
    verify_wall_secs=1800.0, active_secs=600.0, not_usable=frozenset({TASKS[5]}),
)
DEEPSEEK_ARM = SeededArm(
    DEEPSEEK,
    {
        'implementer': (configs.DEEPSEEK_MODEL, 1.0, 'price_table'),
        'debugger': (configs.DEEPSEEK_MODEL, 0.5, 'price_table'),
        'reviewer': ('opus', 2.0, 'cli'),
    },
    verify_wall_secs=3600.0, active_secs=900.0, not_usable=frozenset({TASKS[3], TASKS[5]}),
)
CODEX_ARM = SeededArm(
    CODEX,
    {
        'implementer': (configs.CODEX_SOL_MODEL, 2.0, 'price_table'),
        'debugger': (configs.CODEX_SOL_MODEL, 1.0, 'price_table'),
        'reviewer': ('opus', 2.0, 'cli'),
    },
    verify_wall_secs=1800.0, active_secs=1200.0, not_usable=frozenset({TASKS[4]}),
)
GLM_ARM = SeededArm(
    GLM,
    {
        'implementer': (configs.GLM_MODEL, 1.0, 'price_table'),
        'debugger': (configs.GLM_MODEL, 0.5, 'price_table'),
        'reviewer': ('opus', 2.0, 'cli'),
    },
    verify_wall_secs=1800.0, active_secs=900.0, not_usable=frozenset({TASKS[2]}),
    cost_basis=CostBasis.SUBSCRIPTION, cost_credits=100.0,
)
"""A credit-plan arm, seeded only where a test asks for it: its list dollars are imputed."""
ARMS = (CONTROL_ARM, DEEPSEEK_ARM, CODEX_ARM)


def usage(cost_usd: float, cost_source: str = 'cli') -> dict[str, Any]:
    return {
        'invocations': 1, 'turns': 1, 'input_tokens': 1, 'output_tokens': 1,
        'cache_read_tokens': 0, 'cache_create_tokens': 0,
        'cost_usd': cost_usd, 'cost_source': cost_source,
    }


def dispatch(model: str) -> dict[str, Any]:
    return {
        'model': model, 'served_model_id': None, 'source_layer': 'role_config',
        'rule_id': None, 'configured_model': model, 'rejected': [],
    }


def arm_metrics(arm: SeededArm, task_id: str, **overrides: Any) -> dict[str, Any]:
    """The result fields one of *arm*'s cells records on *task_id*: usable unless the arm fails it."""
    metrics: dict[str, Any] = {
        'role_usage': {
            **{role: usage(dollars, source) for role, (_, dollars, source) in arm.roles.items()},
            'judge': usage(JUDGE_USD),
        },
        'dispatched_models': {
            **{role: [dispatch(model)] for role, (model, _, _) in arm.roles.items()},
            'judge': [dispatch('sonnet')],
        },
        'verify_wall_secs': arm.verify_wall_secs,
        'active_secs': arm.active_secs,
        **(BLOCKED_REVIEW_METRICS if task_id in arm.not_usable else {}),
    }
    metrics.update(overrides)
    return metrics


def seed_arm_cell(
    project: SeededProject, arm: SeededArm, task_id: str, *, metrics: Mapping[str, Any] | None = None,
    **overrides: Any,
) -> ShadowCell:
    """One of *arm*'s implementer cells on *task_id*, its tip kept; *metrics* replace the seeded ones by key."""
    fields: dict[str, Any] = {
        'candidate': arm.candidate,
        'configured_model': arm.configured_model,
        'task_id': task_id,
        'cost_basis': arm.cost_basis,
        'cost_usd': arm.model_spend,
        'cost_credits': arm.cost_credits,
        'tip_sha': KEPT_TIP,
        'run_ended_at': SETTLED_AT - timedelta(minutes=5),
    }
    fields.update(overrides)
    return seed_scored_cell(project, metrics={**arm_metrics(arm, task_id), **(metrics or {})}, **fields)


def seed_all_in_store(
    project: SeededProject, arms: Sequence[SeededArm] = ARMS,
) -> dict[tuple[str, str], ShadowCell]:
    """Every arm's cell on every task t1..t6, by (candidate, task id)."""
    return {
        (arm.candidate, task_id): seed_arm_cell(project, arm, task_id)
        for task_id in TASKS for arm in arms
    }


def write_sheet_file(tmp_path: Path, **overrides: Any) -> Path:
    """SHEET as the YAML a private sheet holds, with *overrides* merged at the top level."""
    document = SHEET.model_dump(mode='json')
    document.update(overrides)
    path = tmp_path / 'eval-price-sheet.yaml'
    path.write_text(yaml.safe_dump(document))
    return path


# The all-in table's columns, spelled out as the pin rather than imported from the module.
ALL_IN_COLUMNS = (
    'candidate', 'control', 'tasks', 'not shared', 'unmeasured',
    'plan $/finished cand', 'plan $/finished ctl', 'plan ratio [90% CI]', 'plan below 1',
    'list $/finished cand', 'list $/finished ctl', 'list ratio [90% CI]', 'list below 1',
    'opus win (n)', 'sol win (n)', 'landed cand unmod/adapt/np/fail', 'landed ctl unmod/adapt/np/fail',
    'active min/finished',
)
ALL_IN_TITLE_START = 'all-in cost per finished task'


def all_in_rows(text: str) -> dict[str, dict[str, str]]:
    """The all-in table's rows in *text*, by candidate label, each keyed by the pinned columns."""
    header, rows = titled_rows(text, ALL_IN_TABLE_HEADER)
    assert header == ALL_IN_COLUMNS
    return {row['candidate']: row for row in rows}
