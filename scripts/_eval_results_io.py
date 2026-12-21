"""The ``scripts/`` eval drivers' operator-facing face of ``ResultStore.load_all``.

Both drivers (``run_fable_trial_v2_campaign.py``, ``run_judge_ofat_pilot.py``)
import :func:`load_results_from_dir`, which turns the store's structured load
errors into a ``SystemExit`` naming the missing dir or the bad cell.
"""
from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import _checkout as _checkout

if TYPE_CHECKING:
    from orchestrator.evals.results import EvalResult


def load_results_from_dir(results_dir: Path) -> list[EvalResult]:
    """Every persisted cell in *results_dir*, or an exit naming what could not be read."""
    from orchestrator.evals.results import (
        MissingResultsDirError,
        ResultLoadError,
        ResultStore,
    )

    try:
        return ResultStore(Path(results_dir)).load_all()
    except MissingResultsDirError as e:
        raise SystemExit(
            f'Error: results dir not found (or is not a directory): {e.path}\n'
            '  Check the --results-dir path.'
        ) from e
    except ResultLoadError as e:
        raise SystemExit(
            f'Error: could not load persisted eval cell {e.path}: {e.detail}\n'
            '  Expected a JSON object shaped like EvalResult.to_dict(). A truncated '
            'or partial write in the shared packaged results dir is the usual cause. '
            'The file is named rather than skipped: dropping a cell silently would '
            'shift every count in the report.'
        ) from e
