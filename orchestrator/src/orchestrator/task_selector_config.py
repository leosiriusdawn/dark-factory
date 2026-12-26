"""The ``task_test_selector`` config section: the task-role test selector's mode, windows and governor.

Every leaf is read per verify or per background tick, so the whole section is hot-reloadable.
Rollout and stop rule: docs/task-role-pytest-floor.md.
"""
from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field

from orchestrator.verify_selection import SelectorMode


class BlanketScope(StrEnum):
    ALL = 'all'
    OWNER = 'owner'


class BlanketTrigger(BaseModel):
    """A diff path matching ``glob`` runs whole legs: every leg, or only the leg owning the path."""

    model_config = ConfigDict(extra='forbid', frozen=True)

    glob: str = Field(description="fnmatch pattern over repo-relative paths; '*' crosses '/'.")
    scope: BlanketScope = Field(description='all: every leg runs whole; owner: only the leg owning the path.')


class TaskSelectorGovernorConfig(BaseModel):
    """The stop rule that demotes an `on` selector to log, over rolling 7-day windows."""

    model_config = ConfigDict(extra='forbid')

    escapes_per_100_max: float = Field(
        default=10.0, ge=0, description='Deterministic escapes per 100 landings above which a window breaches.',
    )
    escape_weeks: int = Field(default=2, ge=1, description='Consecutive escape-breaching windows that demote.')
    recall_floor: float = Field(
        default=0.99, gt=0, le=1, description='Merge-side recall below which a window breaches.',
    )
    recall_weeks: int = Field(default=2, ge=1, description='Consecutive recall-breaching windows that demote.')
    drift_files_per_week_max: int = Field(
        default=1, ge=0, description='Registry-drift files per week above which a window breaches.',
    )
    drift_weeks: int = Field(default=3, ge=1, description='Consecutive drift-breaching windows that demote.')
    resume_after_days: int = Field(
        default=3, ge=0, description='Days after a demotion before `orchestrator task-selector resume` is accepted.',
    )


class TaskTestSelectorConfig(BaseModel):
    """The task-role selector; mode off changes nothing about any task verify."""

    model_config = ConfigDict(extra='forbid')

    mode: SelectorMode = Field(
        default=SelectorMode.OFF,
        description='off: no selector; log: record the would-be selection, run the floor; on: run the selection.',
    )
    window_days: int = Field(default=28, ge=1, description='Days of failure history that keep a test file hot.')
    staleness_hours: int = Field(
        default=24, ge=1, description='A leg not run green on main within this many hours runs whole.',
    )
    index_refresh_secs: int = Field(
        default=1800, ge=1, description='Minimum seconds between two build attempts of the reverse-import index, failed or not.',
    )
    blanket_triggers: tuple[BlanketTrigger, ...] = Field(
        default=(), description='Diff-path globs that run whole legs whatever the reach.',
    )
    governor: TaskSelectorGovernorConfig = Field(
        default_factory=TaskSelectorGovernorConfig, description='The stop rule that demotes on to log.',
    )
