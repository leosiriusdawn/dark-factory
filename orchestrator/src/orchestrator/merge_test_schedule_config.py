"""The ``merge_test_schedule`` config section: the rotating merge test schedule's mode, prices and windows.

Contract: plans/rotating-merge-test-schedule-prd.md §6.11; every leaf is hot-reloadable (§13 item 1).
"""
from __future__ import annotations

from typing import Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from orchestrator.merge_test_schedule.model import Mode, Prices, ScheduleParams, StartHazards

_ON_REFUSED = (
    "merge_test_schedule.mode 'on' is not a value until leaf C1 of plans/rotating-merge-test-schedule-prd.md "
    'lands (section 8; section 13 item 4); use off or log'
)


class StartHazardConfig(BaseModel):
    """Start hazards per file per request, before any catch is fitted."""

    model_config = ConfigDict(extra='forbid')

    recent_red: float = Field(default=1.9e-3, gt=0, description='Start hazard of a file red within recent_red_days.')
    older_red: float = Field(default=1.0e-4, gt=0, description='Start hazard of a file red within older_red_days.')
    guard: float = Field(default=6.5e-6, gt=0, description='Start hazard of a whole-tree guard file.')
    rest: float = Field(default=1.1e-6, gt=0, description='Start hazard of any other test file.')


class StopRuleConfig(BaseModel):
    """The leak-rate stop rule's thresholds (PRD §6.9)."""

    model_config = ConfigDict(extra='forbid')

    leaks_per_100_landings: float = Field(
        default=1.0, ge=0, description='Schedule leaks per 100 landings above which the schedule trips to log.',
    )
    window_landings: int = Field(default=300, ge=1, description='Landings the leak rate is measured over.')
    false_trip: float = Field(
        default=0.012, ge=0, le=1, description='Accepted probability that the rule trips on a healthy schedule.',
    )


class MergeTestScheduleConfig(BaseModel):
    """The rotating merge test schedule; mode off changes nothing about any merge verify."""

    model_config = ConfigDict(extra='forbid')

    mode: Mode = Field(
        default=Mode.OFF,
        description="off: no schedule; log: plan and record what the schedule would run, run everything. 'on' "
        'arrives with leaf C1.',
    )
    bound_main_moves: int = Field(
        default=8, ge=1, description='N: a tree runs any file that N-1 moves of main have missed; also the rotation '
        'period.',
    )
    leak_price_full_runs: float = Field(default=25, ge=0, description='F: the price of a leaked defect, in full runs.')
    delay_price_full_runs_per_request: float = Field(
        default=0.05, ge=0, description='g: the price of delaying one request, in full runs.',
    )
    false_red_price_full_runs: float = Field(
        default=0.05, ge=0, description='K: the price of a false red, in full runs.',
    )
    recent_red_days: int = Field(default=7, ge=1, description='A file red within this many days is recently red.')
    older_red_days: int = Field(default=28, ge=1, description='A file red within this many days is older red.')
    start_hazard: StartHazardConfig = Field(
        default_factory=StartHazardConfig, description='Per-class hazards before any catch is fitted.',
    )
    fit_hazards: bool = Field(default=True, description='True lets the daily fit move class hazards off the start.')
    hazard_prior_catches: float = Field(
        default=15, ge=0, description='Pseudo-catches that weight the start hazard in each fitted hazard.',
    )
    seconds_window_days: int = Field(default=14, ge=1, description='Days of local runs a file run time is fitted on.')
    hazard_window_days: int = Field(default=90, ge=1, description='Days of catches and exposure a hazard is fitted on.')
    history_cap_commits: int = Field(
        default=2000, ge=1, description='A covered commit deeper in main than this counts as no coverage.',
    )
    gate_only_modules: list[str] = Field(
        default_factory=lambda: ['tests/repo_guards'],
        description=(
            'Module prefixes whose files every scheduled merge runs '
            '(plans/rotating-merge-test-schedule-prd.md decision L6).'
        ),
    )
    root_inputs: list[str] = Field(
        default_factory=lambda: ['uv.lock', 'pyproject.toml', 'conftest.py', 'df_pytest_isolation.py'],
        description='Repo-root files whose change is recorded on the snapshot; they force nothing.',
    )
    replay_runs_per_day: int = Field(
        default=2, ge=0,
        description='Subset replays the merge-schedule-replay offline-lane command may run per UTC day; 0 never runs one.',
    )
    stop: StopRuleConfig = Field(default_factory=StopRuleConfig, description='The leak-rate stop rule.')

    @field_validator('mode', mode='before')
    @classmethod
    def _yaml_off_and_no_on(cls, raw: object) -> object:
        if raw is False:
            return Mode.OFF.value
        if raw is True or (isinstance(raw, str) and raw.strip().lower() == 'on'):
            raise ValueError(_ON_REFUSED)
        return raw

    @model_validator(mode='after')
    def _params_hold(self) -> Self:
        self.schedule_params()
        return self

    def schedule_params(self) -> ScheduleParams:
        return ScheduleParams(
            Prices(
                leak_full_runs=self.leak_price_full_runs,
                delay_full_runs_per_request=self.delay_price_full_runs_per_request,
                false_red_full_runs=self.false_red_price_full_runs,
            ),
            bound_main_moves=self.bound_main_moves,
            recent_red_days=self.recent_red_days,
            older_red_days=self.older_red_days,
        )

    def start_hazards(self) -> StartHazards:
        hazard = self.start_hazard
        return StartHazards(
            recent_red=hazard.recent_red, older_red=hazard.older_red, guard=hazard.guard, rest=hazard.rest,
        )
