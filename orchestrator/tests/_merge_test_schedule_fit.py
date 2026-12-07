"""The one ``ModelFit`` builder for the merge test schedule tests; pure, so small tests may import it."""
from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime

from orchestrator.merge_test_schedule.model import PRICED_CLASSES, FileClass, ModelFit
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig

#: U, the full run's test-seconds the PRD's §6.1 arithmetic was checked at.
FULL_RUN_SECONDS = 38954.0
START_HAZARDS = MergeTestScheduleConfig().start_hazards()
FITTED_AT = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def model_fit(
    *,
    seconds: Mapping[str, float] | None = None,
    full_run_seconds: float = FULL_RUN_SECONDS,
    hazard: Mapping[FileClass, float] | None = None,
    flake_rate: Mapping[str, float] | None = None,
    fit_id: int = 1,
    fitted_at: datetime = FITTED_AT,
) -> ModelFit:
    """A fit with no catches; its hazards are the shipped start hazards unless *hazard* is given."""
    return ModelFit(
        fit_id=fit_id,
        fitted_at=fitted_at,
        full_run_seconds=full_run_seconds,
        seconds={} if seconds is None else seconds,
        flake_rate=flake_rate,
        hazard={cls: START_HAZARDS.for_class(cls) for cls in PRICED_CLASSES} if hazard is None else hazard,
        catches={cls: 0 for cls in PRICED_CLASSES},
    )
