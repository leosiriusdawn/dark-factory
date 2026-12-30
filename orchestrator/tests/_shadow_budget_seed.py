"""Writes a real shadow-cell result recording each role's model and list dollars, as a cell's run writes one.

Shared by the shadow daily-budget tests (plans/live-shadow-eval-prd.md
decision 10), imported as a module (never a test file importing another), as
``_shadow_all_in_seed.py`` is. Every figure is a placeholder.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

from _shadow_all_in_seed import dispatch, usage
from _shadow_report_seed import write_result

from orchestrator.run_store import ShadowCell

RoleSpend = tuple[str, float, str]
"""One role's (model, list dollars, cost_source)."""


def write_roles_result(results_dir: Path, cell: ShadowCell, roles: Mapping[str, RoleSpend]) -> Path:
    """Persist *cell*'s result recording *roles* as its role_usage and dispatched_models; its path."""
    return write_result(
        results_dir, cell,
        role_usage={role: usage(dollars, source) for role, (_, dollars, source) in roles.items()},
        dispatched_models={role: [dispatch(model)] for role, (model, _, _) in roles.items()},
    )
