"""How far a task's own work has grown since an architect last reviewed its plan.

A plan's ``files`` is declared once, when the architect writes it, and goes
stale as the branch grows. The orchestrator-owned ``_branch_growth`` plan body
record holds two counts: ``reviewed_at_commits``, the number of the task's own
commits an architect last reviewed the plan against, and ``remaining``, how many
growth-triggered revalidations the task may still spend. The allowance is spent
before the architect runs, so a failed pass cannot refire, and the architect may
ask for exactly one more through ``update_plan_metadata``. ``create_plan``
carries the record through :func:`branch_growth_of`, so a re-plan cannot reset
the bound. The drift curve behind the default threshold is in the description
of ``orchestrator/src/orchestrator/config.py::OrchestratorConfig.plan_growth_revalidation_commits``.

Built only on ``orchestrator.artifacts``; workflow, briefing and plan_tools
import this module, never the other way round.
"""
from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, replace
from enum import StrEnum
from typing import Any

from orchestrator.artifacts import Plan, TaskArtifacts

BRANCH_GROWTH_KEY = '_branch_growth'


class RevalidationTrigger(StrEnum):
    """Why an architect revalidation pass ran: the task was requeued, or its own work grew."""

    REQUEUE = 'requeue'
    GROWTH = 'growth'


@dataclass(frozen=True)
class GrowthFiring:
    """A due growth revalidation: the own-commit count, the reviewed baseline, and the threshold crossed."""

    branch_commits: int
    reviewed_at_commits: int
    threshold: int

    @property
    def grown(self) -> int:
        return self.branch_commits - self.reviewed_at_commits

    def event_data(self) -> dict[str, int]:
        """The ``plan_growth_revalidation`` event payload."""
        return {
            'branch_commits': self.branch_commits,
            'reviewed_at_commits': self.reviewed_at_commits,
            'threshold': self.threshold,
            'grown': self.grown,
        }


@dataclass(frozen=True)
class BranchGrowth:
    """The ``_branch_growth`` record. Every transition returns a new value."""

    reviewed_at_commits: int = 0
    remaining: int = 1

    def __post_init__(self) -> None:
        for field in ('reviewed_at_commits', 'remaining'):
            value = getattr(self, field)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError(f'{BRANCH_GROWTH_KEY}.{field} must be a non-negative int, got {value!r}')

    @classmethod
    def from_plan(cls, plan: Mapping[str, Any]) -> BranchGrowth:
        """The plan's record; the default when the key is absent. Raises ValueError for a malformed one."""
        if BRANCH_GROWTH_KEY not in plan:
            return cls()
        stored = plan[BRANCH_GROWTH_KEY]
        if not isinstance(stored, Mapping):
            raise ValueError(f'{BRANCH_GROWTH_KEY} must be a mapping, got {stored!r}')
        missing = [field for field in ('reviewed_at_commits', 'remaining') if field not in stored]
        if missing:
            raise ValueError(f'{BRANCH_GROWTH_KEY} is missing {", ".join(missing)}: {dict(stored)!r}')
        return cls(reviewed_at_commits=stored['reviewed_at_commits'], remaining=stored['remaining'])

    def to_mapping(self) -> dict[str, int]:
        return {'reviewed_at_commits': self.reviewed_at_commits, 'remaining': self.remaining}

    def firing(self, *, branch_commits: int, threshold: int) -> GrowthFiring | None:
        """A firing when *threshold* is on, an allowance is left, and the own work grew by *threshold* since review.

        A *branch_commits* below the baseline (a rebase dropped commits) never fires.
        """
        if threshold <= 0 or self.remaining <= 0:
            return None
        if branch_commits - self.reviewed_at_commits < threshold:
            return None
        return GrowthFiring(
            branch_commits=branch_commits, reviewed_at_commits=self.reviewed_at_commits, threshold=threshold,
        )

    def spent(self) -> BranchGrowth:
        """One allowance used. Raises ValueError when none is left."""
        return replace(self, remaining=self.remaining - 1)

    def reviewed_at(self, branch_commits: int) -> BranchGrowth:
        """The baseline moved to *branch_commits*, the count an architect just reviewed the plan against."""
        return replace(self, reviewed_at_commits=branch_commits)

    def regranted(self) -> BranchGrowth:
        """One allowance available again; requests never stockpile past one."""
        return replace(self, remaining=max(self.remaining, 1))


@dataclass(frozen=True)
class BranchTouched:
    """The files the task's own work touched, or why they could not be read."""

    files: tuple[str, ...]
    unreadable_reason: str | None

    def __post_init__(self) -> None:
        if self.unreadable_reason is not None and self.files:
            raise ValueError(
                f'an unreadable BranchTouched carries no files, got files={self.files!r} '
                f'with unreadable_reason={self.unreadable_reason!r}'
            )

    @classmethod
    def read(cls, files: Iterable[str]) -> BranchTouched:
        return cls(files=tuple(files), unreadable_reason=None)

    @classmethod
    def unreadable(cls, reason: str) -> BranchTouched:
        return cls(files=(), unreadable_reason=reason)


def stamp_branch_growth(
    artifacts: TaskArtifacts, transform: Callable[[BranchGrowth], BranchGrowth],
) -> BranchGrowth | None:
    """Replace the plan's record with ``transform(record)`` under the plan mutex; None, writing nothing, without a plan.

    A body-only edit: the plan's steps, files and lifecycle, its confirmation
    included, are kept. Raises ValueError, writing nothing, for a malformed
    stored record or a transform that would make one.
    """
    with artifacts.plan_mutex():
        plan = artifacts.read_plan_model()
        if plan is None:
            return None
        document = plan.to_json()
        record = transform(BranchGrowth.from_plan(document))
        document[BRANCH_GROWTH_KEY] = record.to_mapping()
        artifacts.write_plan_model(Plan.from_json(document), mutex_held=True)
    return record


def branch_growth_of(plan: Mapping[str, Any]) -> dict[str, Any]:
    """The plan's well-formed record as ``{BRANCH_GROWTH_KEY: mapping}``; {} when absent or malformed."""
    if BRANCH_GROWTH_KEY not in plan:
        return {}
    try:
        record = BranchGrowth.from_plan(plan)
    except ValueError:
        return {}
    return {BRANCH_GROWTH_KEY: record.to_mapping()}
