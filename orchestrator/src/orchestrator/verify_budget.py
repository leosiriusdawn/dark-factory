"""The merge-verify budget: per-command verify timeouts and the longest one a merge verify can be granted.

A leaf: it imports the config types for annotations only, so config.py can
import it at module level.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from orchestrator.config import ModuleConfig, OrchestratorConfig


def resolve_verify_timeout(
    config: OrchestratorConfig,
    module: ModuleConfig | None,
    *,
    is_cold: bool,
    merge_cold: bool,
) -> float:
    """Return the effective per-command verify timeout.

    Warm (*is_cold* False): the module's ``verify_command_timeout_secs``
    wins over the root's.

    Cold (first verify in a fresh worktree), the first set value of:
      0. ``config.merge_verify_cold_command_timeout_secs``, only when
         *merge_cold* is True;
      1. ``module.verify_cold_command_timeout_secs``;
      2. ``config.verify_cold_command_timeout_secs``;
      3. the warm timeout.
    """
    warm: float
    if module is not None and module.verify_command_timeout_secs is not None:
        warm = module.verify_command_timeout_secs
    else:
        warm = config.verify_command_timeout_secs

    if not is_cold:
        return warm

    if merge_cold and config.merge_verify_cold_command_timeout_secs is not None:
        return config.merge_verify_cold_command_timeout_secs
    if module is not None and module.verify_cold_command_timeout_secs is not None:
        return module.verify_cold_command_timeout_secs
    if config.verify_cold_command_timeout_secs is not None:
        return config.verify_cold_command_timeout_secs
    return warm


def merge_verify_command_budget_secs(
    config: OrchestratorConfig, covered: Sequence[ModuleConfig | None],
) -> float:
    """The longest per-command timeout a merge verify over *covered* can be granted.

    The max of the warm and merge-cold resolutions over every entry of
    *covered* (``None`` is the root fallback), so it is never shorter than the
    command timeout that would actually kill the verify.
    """
    return max(
        resolve_verify_timeout(config, module, is_cold=is_cold, merge_cold=True)
        for module in covered
        for is_cold in (False, True)
    )
