"""When the schedule's daily fit runs, and where it writes: one harness background service.

Contract: plans/rotating-merge-test-schedule-prd.md §6.1 and §6.3, leaf A3. Every ``FIT_CHECK_INTERVAL_SECS``
(sleep first) it reads the mode, and in a scheduling mode fits when no fit is readable or the newest is
``FIT_PERIOD`` old, measured from its stored fitted_at so restarts do not reset it. The reads and the fit run off
the loop thread (INV-8). A failed read or write writes nothing, so the previous fit stays in force (S1). Prices
are never read or written here.
"""
from __future__ import annotations

import asyncio
import logging
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING

from orchestrator.background_service import BackgroundService, BackoffPolicy, FailureStreakPort
from orchestrator.merge_test_schedule.fit_inputs import (
    EventRows,
    FitInputGap,
    FitInputs,
    FitInputsUnavailable,
    FitSources,
    read_fit_inputs,
)
from orchestrator.merge_test_schedule.model import ModelFit, fit_model, is_scheduling, require_aware
from orchestrator.merge_test_schedule.plan import ScheduleUnavailable
from orchestrator.merge_test_schedule.state import (
    ScheduleStore,
    read_model_fit,
    schedule_db_path,
    write_model_fit,
)
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig

if TYPE_CHECKING:
    from orchestrator.config import OrchestratorConfig

logger = logging.getLogger(__name__)

FIT_SERVICE_NAME = 'merge-test-schedule-fit'
#: How often the service checks whether a fit is due; the first fit lands this long after start.
FIT_CHECK_INTERVAL_SECS = 600.0
#: How old the newest fit may grow before the next one is due.
FIT_PERIOD = timedelta(hours=24)


class FitStatus(StrEnum):
    MODE_OFF = 'mode_off'
    NOT_DUE = 'not_due'
    WRITTEN = 'written'
    FAILED = 'failed'


@dataclass(frozen=True)
class FitOutcome:
    status: FitStatus
    fit: ModelFit | None = None
    gap: FitInputGap | None = None
    detail: str = ''


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _fit_sync(
    sources: FitSources, settings: MergeTestScheduleConfig, now: datetime,
) -> tuple[FitInputs, ModelFit] | FitInputsUnavailable:
    inputs = read_fit_inputs(sources, settings, now)
    if isinstance(inputs, FitInputsUnavailable):
        return inputs
    fit = fit_model(
        inputs.file_runs, inputs.flaky_reds, inputs.exposure, inputs.catches, settings.start_hazards(),
        settings.hazard_prior_catches, fitted_at=now,
    )
    return inputs, fit


@dataclass(frozen=True)
class ModelFitService:
    """One check of whether a fit is due, and the fit when it is; every source is read per pass."""

    settings: Callable[[], MergeTestScheduleConfig]
    sources: Callable[[], FitSources]
    store: Callable[[], ScheduleStore]
    clock: Callable[[], datetime] = _utc_now

    async def run_pass(self) -> FitOutcome:
        settings = self.settings()
        if not is_scheduling(settings.mode):
            return FitOutcome(FitStatus.MODE_OFF)
        now = self.clock()
        require_aware('now', now)
        store = self.store()
        newest = await read_model_fit(store)
        if isinstance(newest, ModelFit) and now - newest.fitted_at < FIT_PERIOD:
            return FitOutcome(FitStatus.NOT_DUE, fit=newest)
        fitted = await asyncio.to_thread(_fit_sync, self.sources(), settings, now)
        if isinstance(fitted, FitInputsUnavailable):
            logger.warning(
                'merge test schedule: no model fit written: %s (%s); %s stays in force',
                fitted.gap.value, fitted.detail, _in_force(newest),
            )
            return FitOutcome(FitStatus.FAILED, gap=fitted.gap, detail=fitted.detail)
        inputs, fit = fitted
        try:
            stored = await write_model_fit(store, fit, inputs.source_counts)
        except (sqlite3.Error, OSError) as exc:
            logger.warning(
                'merge test schedule: model fit not written to %s: %r; %s stays in force',
                store.path, exc, _in_force(newest),
            )
            return FitOutcome(FitStatus.FAILED, detail=repr(exc))
        logger.info(
            'merge test schedule: model fit %s written: %d files timed, catches %s, flake rate %s',
            stored.fit_id, len(stored.seconds), {cls.value: n for cls, n in stored.catches.items()},
            'absent' if stored.flake_rate is None else 'fitted',
        )
        return FitOutcome(FitStatus.WRITTEN, fit=stored)


def _in_force(newest: ModelFit | ScheduleUnavailable) -> str:
    if isinstance(newest, ModelFit):
        return f'the previous fit {newest.fit_id} of {newest.fitted_at.isoformat()}'
    return f'the previous fit (none readable: {newest.reason.value})'


def model_fit_background_service(
    config: Callable[[], OrchestratorConfig],
    events: Callable[[], EventRows | None],
    *,
    backoff: BackoffPolicy,
    stop_timeout_secs: float,
    max_failure_logs: int,
    failure_streak: FailureStreakPort | None,
    clock: Callable[[], datetime] = _utc_now,
) -> BackgroundService:
    """The harness's daily-fit service; nothing reads *config* until a pass runs."""
    service = ModelFitService(
        settings=lambda: config().merge_test_schedule,
        sources=lambda: FitSources.of_project(Path(config().project_root), events()),
        store=lambda: ScheduleStore(schedule_db_path(Path(config().project_root))),
        clock=clock,
    )

    async def pass_fn() -> None:
        await service.run_pass()

    return BackgroundService(
        name=FIT_SERVICE_NAME,
        pass_fn=pass_fn,
        interval_secs=FIT_CHECK_INTERVAL_SECS,
        backoff=backoff,
        stop_timeout_secs=stop_timeout_secs,
        max_failure_logs=max_failure_logs,
        failure_streak=failure_streak,
    )
