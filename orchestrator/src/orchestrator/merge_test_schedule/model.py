"""The schedule's value model: pure, stdlib only.

Contract: plans/rotating-merge-test-schedule-prd.md §6.1.
"""
from __future__ import annotations

import math
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from types import MappingProxyType


class Mode(StrEnum):
    """The schedule's mode; declaration order is the conservativeness order."""

    OFF = 'off'
    LOG = 'log'


def is_scheduling(configured: object) -> bool:
    """Whether a configured mode asks for the schedule; anything that is no ``Mode`` (a config double) reads as off."""
    return isinstance(configured, Mode) and configured is not Mode.OFF


class FileClass(StrEnum):
    CHANGED = 'changed'
    GATE_ONLY = 'gate_only'
    RECENT_RED = 'recent_red'
    OLDER_RED = 'older_red'
    GUARD = 'guard'
    REST = 'rest'


class RunReason(StrEnum):
    CHANGED = 'changed'
    HELPER_CHANGED = 'helper_changed'
    GATE_ONLY = 'gate_only'
    FULL_BREADTH = 'full_breadth'
    MUST_RUN = 'must_run'
    NO_COVERAGE = 'no_coverage'
    VALUE = 'value'
    BOUND = 'bound'
    ROTATION = 'rotation'


PRICED_CLASSES = (FileClass.RECENT_RED, FileClass.OLDER_RED, FileClass.GUARD, FileClass.REST)


@dataclass(frozen=True)
class Prices:
    leak_full_runs: float
    delay_full_runs_per_request: float
    false_red_full_runs: float


@dataclass(frozen=True)
class StartHazards:
    recent_red: float
    older_red: float
    guard: float
    rest: float

    def __post_init__(self) -> None:
        for cls in PRICED_CLASSES:
            if not self.for_class(cls) > 0:
                raise ValueError(f'start hazard {cls.value} must be positive, got {self.for_class(cls)}')

    def for_class(self, cls: FileClass) -> float:
        """The start hazard of a priced class; KeyError for an unpriced one."""
        return {
            FileClass.RECENT_RED: self.recent_red,
            FileClass.OLDER_RED: self.older_red,
            FileClass.GUARD: self.guard,
            FileClass.REST: self.rest,
        }[cls]


@dataclass(frozen=True)
class ScheduleParams:
    prices: Prices
    bound_main_moves: int
    recent_red_days: int
    older_red_days: int

    def __post_init__(self) -> None:
        if self.bound_main_moves < 1:
            raise ValueError(f'bound_main_moves must be at least 1, got {self.bound_main_moves}')
        if self.older_red_days < self.recent_red_days:
            raise ValueError(
                f'older_red_days ({self.older_red_days}) must not be shorter than '
                f'recent_red_days ({self.recent_red_days})'
            )


@dataclass(frozen=True)
class ModelFit:
    fit_id: int
    fitted_at: datetime
    full_run_seconds: float
    seconds: Mapping[str, float]
    flake_rate: Mapping[str, float] | None
    hazard: Mapping[FileClass, float]
    catches: Mapping[FileClass, int]

    def __post_init__(self) -> None:
        object.__setattr__(self, 'seconds', MappingProxyType(dict(self.seconds)))
        if self.flake_rate is not None:
            object.__setattr__(self, 'flake_rate', MappingProxyType(dict(self.flake_rate)))
        object.__setattr__(self, 'hazard', MappingProxyType(dict(self.hazard)))
        object.__setattr__(self, 'catches', MappingProxyType(dict(self.catches)))


@dataclass(frozen=True)
class FileRun:
    path: str
    run_key: str
    seconds: float


@dataclass(frozen=True)
class FlakyRed:
    path: str


@dataclass(frozen=True)
class ClassExposure:
    cls: FileClass
    file_members: int


@dataclass(frozen=True)
class Catch:
    cls: FileClass
    path: str


def require_aware(name: str, moment: datetime | None) -> None:
    """Refuse a naive time: the model subtracts times, and naive minus aware raises."""
    if moment is not None and moment.utcoffset() is None:
        raise ValueError(f'{name} must be timezone-aware, got naive {moment.isoformat()}')


CATCH_JOIN_WINDOW = timedelta(days=7)


@dataclass(frozen=True)
class RedSighting:
    """One red of one test file, with the requests and tasks of the tree it was red on."""

    file: str
    observed_at: datetime
    request_ids: frozenset[str]
    task_ids: frozenset[str]

    def __post_init__(self) -> None:
        require_aware('RedSighting.observed_at', self.observed_at)


def joins(earlier: RedSighting, later: RedSighting) -> bool:
    """§6.1's catch rule: two reds are one episode when they are of one file, *later* comes at most
    ``CATCH_JOIN_WINDOW`` after *earlier*, and they share a request or a task."""
    gap = later.observed_at - earlier.observed_at
    return (
        earlier.file == later.file
        and timedelta(0) <= gap <= CATCH_JOIN_WINDOW
        and bool(earlier.request_ids & later.request_ids or earlier.task_ids & later.task_ids)
    )


def file_class(
    changed: bool,
    gate_only: bool,
    last_red_at: datetime | None,
    guard: bool,
    now: datetime,
    params: ScheduleParams,
) -> FileClass:
    """The file's class, first match in the §6.1 order."""
    if changed:
        return FileClass.CHANGED
    if gate_only:
        return FileClass.GATE_ONLY
    red_class = _red_class(last_red_at, now, params)
    if red_class is not None:
        return red_class
    return FileClass.GUARD if guard else FileClass.REST


def _red_class(last_red_at: datetime | None, now: datetime, params: ScheduleParams) -> FileClass | None:
    if last_red_at is None:
        return None
    age = now - last_red_at
    if age <= timedelta(days=params.recent_red_days):
        return FileClass.RECENT_RED
    if age <= timedelta(days=params.older_red_days):
        return FileClass.OLDER_RED
    return None


def value(
    cls: FileClass,
    seconds: float,
    flake_rate: float | None,
    new_members: int,
    uncovered_members: int,
    fit: ModelFit,
    prices: Prices,
) -> float:
    """Expected test-seconds saved by running the file; inf for a class the fit does not price."""
    hazard = fit.hazard.get(cls)
    if hazard is None:
        return math.inf
    u = fit.full_run_seconds
    stake = (
        prices.leak_full_runs * u * new_members
        + prices.delay_full_runs_per_request * u * uncovered_members * (uncovered_members - 1) / 2
    )
    false_red_cost = 0.0 if flake_rate is None else flake_rate * prices.false_red_full_runs * u
    return hazard * stake - seconds - false_red_cost


def fit_model(
    file_runs: Iterable[FileRun],
    flaky_reds: Iterable[FlakyRed],
    class_exposure: Iterable[ClassExposure],
    catches: Iterable[Catch],
    start: StartHazards,
    prior_catches: float,
    *,
    fitted_at: datetime,
) -> ModelFit:
    """Fit seconds, flake rates and class hazards from the window's rows; fit_id stays 0 until stored."""
    per_run = _seconds_per_run(file_runs)
    seconds = {path: math.fsum(runs.values()) / len(runs) for path, runs in per_run.items()}
    caught = Counter(catch.cls for catch in catches)
    exposed = _exposure_by_class(class_exposure)
    return ModelFit(
        fit_id=0,
        fitted_at=fitted_at,
        full_run_seconds=math.fsum(seconds.values()),
        seconds=seconds,
        flake_rate=_flake_rate(per_run, flaky_reds),
        hazard={
            cls: _hazard(prior_catches, caught[cls], start.for_class(cls), exposed[cls])
            for cls in PRICED_CLASSES
        },
        catches={cls: caught[cls] for cls in PRICED_CLASSES},
    )


def _seconds_per_run(file_runs: Iterable[FileRun]) -> dict[str, dict[str, float]]:
    per_run: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for run in file_runs:
        per_run[run.path][run.run_key] += run.seconds
    return per_run


def _exposure_by_class(class_exposure: Iterable[ClassExposure]) -> Counter[FileClass]:
    exposed: Counter[FileClass] = Counter()
    for row in class_exposure:
        exposed[row.cls] += row.file_members
    return exposed


def _flake_rate(
    per_run: Mapping[str, Mapping[str, float]], flaky_reds: Iterable[FlakyRed]
) -> dict[str, float] | None:
    if not per_run:
        return None
    reds = Counter(red.path for red in flaky_reds)
    return {path: reds[path] / len(runs) for path, runs in per_run.items()}


def _hazard(prior: float, caught: int, start: float, exposure: float) -> float:
    denominator = prior / start + exposure
    return start if denominator == 0 else (prior + caught) / denominator
