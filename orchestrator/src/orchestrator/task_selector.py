"""The task-role test selector: the input one verify carries, and the pure per-leg combination of its dimensions.

The dimensions are computed elsewhere: blanket triggers (task_selector_policy), hot
files and fresh modules (task_selector_history), and reached tests
(task_selector_reach). :func:`select_leg` combines them for one leg the plan ran:
the leg runs whole when policy demands it, any evidence is missing, or the
selection would name every collectable test of the leg anyway, and otherwise
narrows to the plan's floor plus every test a dimension keeps.
Rollout and stop rule: docs/task-role-pytest-floor.md.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

from shared.pytest_collection import is_collectable_test_file

from orchestrator.verify_selection import (
    LegDisposition,
    LegSelection,
    SelectedFile,
    SelectionReason,
    SelectorContext,
    SelectorMode,
    WouldFullReason,
    require_invariant,
)

SELECTOR_VERSION = 'task-c1-v1'


@dataclass(frozen=True)
class TaskSelectorInput:
    """What the selector knows when one task verify is planned; a None dimension could not be read."""

    mode: SelectorMode
    graph_sha: str | None
    registry_sha: str
    wf_days: int
    new_files: frozenset[str]
    hot: frozenset[str] | None
    fresh_modules: frozenset[str] | None
    reachable: frozenset[str] | None
    blanket: Mapping[str, str] = field(hash=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'blanket', MappingProxyType(dict(self.blanket)))
        require_invariant(self.mode is not SelectorMode.OFF, 'an off selector has no input', mode=str(self.mode))

    def to_dict(self) -> dict[str, Any]:
        return {
            'mode': str(self.mode),
            'graph_sha': self.graph_sha,
            'registry_sha': self.registry_sha,
            'wf_days': self.wf_days,
            'new_files': sorted(self.new_files),
            'hot': _sorted_or_none(self.hot),
            'fresh_modules': _sorted_or_none(self.fresh_modules),
            'reachable': _sorted_or_none(self.reachable),
            'blanket': dict(sorted(self.blanket.items())),
        }

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> TaskSelectorInput:
        return cls(
            mode=SelectorMode(d['mode']),
            graph_sha=d['graph_sha'],
            registry_sha=d['registry_sha'],
            wf_days=d['wf_days'],
            new_files=frozenset(d['new_files']),
            hot=_frozen_or_none(d['hot']),
            fresh_modules=_frozen_or_none(d['fresh_modules']),
            reachable=_frozen_or_none(d['reachable']),
            blanket=d['blanket'],
        )


@dataclass(frozen=True)
class LegFacts:
    """What the plan decided for one module's task-role test leg: its roots, the files it ran, whether it ran whole.

    ``collectable`` is every collectable test at or under the roots, None when
    they could not be listed.
    """

    module: str
    roots: tuple[str, ...]
    floor: tuple[SelectedFile, ...]
    plan_full: bool
    guard_family: tuple[str, ...]
    collectable: frozenset[str] | None = None

    def __post_init__(self) -> None:
        require_invariant(self.plan_full or bool(self.floor), 'a leg the plan narrowed has a floor', module=self.module)


def select_leg(selector_input: TaskSelectorInput, facts: LegFacts) -> tuple[LegSelection, WouldFullReason | None]:
    """The selector's selection for one leg, and why it would run whole when it would."""
    full_reason = _full_reason(selector_input, facts)
    if full_reason is not None:
        return LegSelection(facts.module, LegDisposition.RAN_FULL), full_reason
    files = _narrowed_files(selector_input, facts)
    if _covers(files, facts.collectable):
        return LegSelection(facts.module, LegDisposition.RAN_FULL), WouldFullReason.COVERS_LEG
    return LegSelection(facts.module, LegDisposition.RAN_NARROWED, files), None


def selector_context(
    selector_input: TaskSelectorInput, decisions: Sequence[tuple[LegSelection, WouldFullReason | None]],
) -> SelectorContext:
    """The record of the selector that made *decisions*."""
    return SelectorContext(
        selector_version=SELECTOR_VERSION,
        mode=selector_input.mode,
        graph_sha=selector_input.graph_sha,
        registry_sha=selector_input.registry_sha,
        wf_days=selector_input.wf_days,
        would_select=tuple(leg for leg, _reason in decisions),
        full_reasons={leg.module: reason for leg, reason in decisions if reason is not None},
    )


def full_run_cause(selector_input: TaskSelectorInput, module: str, reason: WouldFullReason) -> str:
    """Why the selector runs *module*'s leg whole, naming the trigger path of a blanket."""
    if reason is WouldFullReason.BLANKET:
        return f'blanket trigger {selector_input.blanket[module]} touched'
    return str(reason)


def _full_reason(selector_input: TaskSelectorInput, facts: LegFacts) -> WouldFullReason | None:
    fresh = selector_input.fresh_modules
    checks = (
        (facts.plan_full, WouldFullReason.PLAN_FULL),
        (facts.module in selector_input.blanket, WouldFullReason.BLANKET),
        (selector_input.hot is None, WouldFullReason.HISTORY_UNAVAILABLE),
        (selector_input.reachable is None, WouldFullReason.GRAPH_UNAVAILABLE),
        (fresh is None or facts.module not in fresh, WouldFullReason.STALE),
    )
    return next((reason for holds, reason in checks if holds), None)


def _narrowed_files(selector_input: TaskSelectorInput, facts: LegFacts) -> tuple[SelectedFile, ...]:
    new_files = selector_input.new_files
    floor = tuple(
        SelectedFile(file.path, SelectionReason.NEW_KEPT, file.node_ids) if file.path in new_files else file
        for file in facts.floor
    )
    kept: dict[str, SelectionReason | None] = {}
    dimensions: tuple[tuple[Iterable[str], SelectionReason | None], ...] = (
        (new_files, SelectionReason.NEW_KEPT),
        (facts.guard_family, SelectionReason.REPO_WIDE_KEPT),
        (selector_input.hot or (), SelectionReason.WINDOW_KEPT),
        (selector_input.reachable or (), None),
    )
    for paths, reason in dimensions:
        for path in paths:
            if _admitted(path, facts.roots):
                kept.setdefault(path, reason)
    floor_paths = {file.path for file in floor}
    additions = (SelectedFile(path, kept[path]) for path in sorted(kept) if path not in floor_paths)
    return (*floor, *additions)


def _covers(files: Iterable[SelectedFile], collectable: frozenset[str] | None) -> bool:
    if not collectable:
        return False
    return collectable <= {file.path for file in files}


def _admitted(path: str, roots: tuple[str, ...]) -> bool:
    return is_collectable_test_file(path) and any(path == root or path.startswith(f'{root}/') for root in roots)


def _sorted_or_none(paths: frozenset[str] | None) -> list[str] | None:
    return None if paths is None else sorted(paths)


def _frozen_or_none(paths: Iterable[str] | None) -> frozenset[str] | None:
    return None if paths is None else frozenset(paths)
