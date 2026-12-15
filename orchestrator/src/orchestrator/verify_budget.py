"""The merge-verify budget, and the merge-lane timing budgets derived from it.

Holds the per-command verify timeout cascade, the longest timeout a merge
verify can be granted, and INV-16 (``lane-budgets-exceed-verify-timeouts``):
every lane timing budget is derived from that authorised budget and checked
against one ordering table.

A leaf: it imports the config types for annotations only, so config.py can
import it at module level.
"""

from __future__ import annotations

import operator
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal, TypedDict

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


LANE_BUDGETS_INVARIANT = 'lane-budgets-exceed-verify-timeouts'

Relation = Literal['>', '<', '>=']

_RELATIONS: dict[Relation, Callable[[float, float], bool]] = {
    '>': operator.gt,
    '<': operator.lt,
    '>=': operator.ge,
}


class LaneTimingConfigError(ValueError):
    """A lane timing budget breaks one of INV-16's orderings."""

    def __init__(
        self, *, ordering: str, left_name: str, left_value: float,
        relation: Relation, right_name: str, right_value: float,
    ) -> None:
        self.invariant = LANE_BUDGETS_INVARIANT
        self.ordering = ordering
        self.left_name = left_name
        self.left_value = left_value
        self.relation = relation
        self.right_name = right_name
        self.right_value = right_value
        super().__init__(
            f'{self.invariant}: {left_name}={left_value} must be {relation} '
            f'{right_name}={right_value} ({ordering})',
        )


class LaneTimingFields(TypedDict):
    authorised_command_budget_secs: float
    no_progress_budget_secs: float
    no_progress_probe_secs: float
    worktree_grace_secs: float
    periodic_reap_min_age_secs: float


@dataclass(frozen=True)
class _Ordering:
    label: str
    left_name: str
    left_value: float
    relation: Relation
    right_name: str
    right_value: float

    def check(self) -> None:
        if not _RELATIONS[self.relation](self.left_value, self.right_value):
            raise LaneTimingConfigError(
                ordering=self.label,
                left_name=self.left_name, left_value=self.left_value,
                relation=self.relation,
                right_name=self.right_name, right_value=self.right_value,
            )


def derive_lane_timing(
    config: OrchestratorConfig, covered: Sequence[ModuleConfig | None],
) -> LaneTimingFields:
    """The lane timing budgets for a merge lane verifying *covered*, checked against INV-16.

    Raises :class:`LaneTimingConfigError` on the first ordering a budget breaks.
    """
    progress = config.merge_verify_progress
    authorised = merge_verify_command_budget_secs(config, covered)
    pinned = progress.no_progress_budget_secs
    fields = LaneTimingFields(
        authorised_command_budget_secs=authorised,
        no_progress_budget_secs=(
            pinned if pinned is not None else authorised + progress.no_progress_margin_secs
        ),
        no_progress_probe_secs=progress.probe_interval_secs,
        worktree_grace_secs=authorised + progress.worktree_grace_margin_secs,
        periodic_reap_min_age_secs=2 * authorised + progress.reap_margin_secs,
    )
    for ordering in _orderings(fields, pinned=pinned is not None, config=config):
        ordering.check()
    return fields


def derive_registry_lane_timing(config: OrchestratorConfig) -> LaneTimingFields:
    """:func:`derive_lane_timing` over what the merge lane verifies: the root and every registered module."""
    return derive_lane_timing(config, [None, *config.module_configs_or_empty.values()])


def _orderings(
    fields: LaneTimingFields, *, pinned: bool, config: OrchestratorConfig,
) -> list[_Ordering]:
    authorised = ('merge-verify authorised budget', fields['authorised_command_budget_secs'])
    no_progress = (
        'merge_verify_progress.no_progress_budget_secs' if pinned else 'no_progress_budget_secs',
        fields['no_progress_budget_secs'],
    )
    grace = ('worktree_grace_secs', fields['worktree_grace_secs'])
    reap = ('periodic_reap_min_age_secs', fields['periodic_reap_min_age_secs'])
    rows = [
        _Ordering('no-progress budget exceeds the authorised budget', *no_progress, '>', *authorised),
        _Ordering(
            'probe interval is shorter than the no-progress budget',
            'merge_verify_progress.probe_interval_secs', fields['no_progress_probe_secs'],
            '<', *no_progress,
        ),
        _Ordering('worktree grace exceeds the authorised budget', *grace, '>', *authorised),
        _Ordering('periodic reap floor exceeds the worktree grace', *reap, '>', *grace),
        _Ordering(
            'periodic reap floor covers two authorised budgets', *reap,
            '>=', 'twice the merge-verify authorised budget', 2 * fields['authorised_command_budget_secs'],
        ),
    ]
    window = config.orchestrator_restart_min_interval_secs
    if window > 0:
        rows.append(_Ordering(
            'periodic reap floor is inside the restart window', *reap,
            '<', 'orchestrator_restart_min_interval_secs', window,
        ))
    return rows
