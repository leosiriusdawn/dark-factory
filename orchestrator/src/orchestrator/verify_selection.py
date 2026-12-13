"""What a task-role verify selected per test file, and why.

A record is leg-level: each module's test leg ran in full, ran narrowed to a
listed set of files, was replayed from the verify cache, or did not run. Only a
narrowed leg lists files, each with the reason it was kept, so every other
file's selection follows from its leg. :func:`selection_of` is the one decoder
of a file, and :func:`node_selection_of` of one test.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Any


class SelectorMode(StrEnum):
    OFF = 'off'
    LOG = 'log'
    ON = 'on'


class SelectionReason(StrEnum):
    """Why a file was kept (the ``*_kept`` values and canary_sampled) or skipped
    (the rest); a selection with no reason was kept by the base rule."""

    UNREACHABLE = 'unreachable'
    REPO_WIDE_KEPT = 'repo_wide_kept'
    WINDOW_KEPT = 'window_kept'
    NEW_KEPT = 'new_kept'
    TOUCHED_KEPT = 'touched_kept'
    CACHED = 'cached'
    CANARY_SAMPLED = 'canary_sampled'
    POLICY_LEG_NOT_RUN = 'policy_leg_not_run'
    NARROWED_OUT = 'narrowed_out'


class LegDisposition(StrEnum):
    RAN_FULL = 'ran_full'
    RAN_NARROWED = 'ran_narrowed'
    CACHED = 'cached'
    NOT_RUN = 'not_run'


def _require(holds: bool, invariant: str, **values: object) -> None:
    if not holds:
        rendered = ', '.join(f'{name}={value!r}' for name, value in values.items())
        raise ValueError(f'{invariant}: {rendered}')


@dataclass(frozen=True)
class SelectedFile:
    """A file a narrowed leg ran: whole when ``node_ids`` is empty, else just those tests."""

    path: str
    reason: SelectionReason | None
    node_ids: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        strays = [node_id for node_id in self.node_ids if not node_id.startswith(f'{self.path}::')]
        _require(not strays, "a selected file's node_ids are tests of that file", path=self.path, strays=strays)

    def to_dict(self) -> dict[str, Any]:
        return {
            'path': self.path,
            'reason': None if self.reason is None else str(self.reason),
            'node_ids': list(self.node_ids),
        }

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> SelectedFile:
        reason = d['reason']
        return cls(
            path=d['path'],
            reason=None if reason is None else SelectionReason(reason),
            node_ids=tuple(d['node_ids']),
        )


@dataclass(frozen=True)
class LegSelection:
    """One module's test leg; module '' is the root/fallback leg, owning every path."""

    module: str
    disposition: LegDisposition
    files: tuple[SelectedFile, ...] = ()

    def __post_init__(self) -> None:
        _require(
            bool(self.files) == (self.disposition is LegDisposition.RAN_NARROWED),
            'a leg lists files iff its disposition is ran_narrowed',
            module=self.module, disposition=str(self.disposition), files=[file.path for file in self.files],
        )
        paths = [file.path for file in self.files]
        _require(
            len(set(paths)) == len(paths), 'a leg lists each file once',
            module=self.module, repeated=sorted({path for path in paths if paths.count(path) > 1}),
        )

    def owns(self, path: str) -> bool:
        return self.module == '' or path == self.module or path.startswith(f'{self.module}/')

    def to_dict(self) -> dict[str, Any]:
        return {
            'module': self.module,
            'disposition': str(self.disposition),
            'files': [file.to_dict() for file in self.files],
        }

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> LegSelection:
        return cls(
            module=d['module'],
            disposition=LegDisposition(d['disposition']),
            files=tuple(SelectedFile.from_dict(file) for file in d['files']),
        )


@dataclass(frozen=True)
class SelectorContext:
    """The selector that decided a verify's selection; would_skip is what a log-mode
    selector would have skipped, and None exactly when the selector is off."""

    selector_version: str
    mode: SelectorMode
    graph_sha: str | None
    registry_sha: str | None
    wf_days: int | None
    would_skip: frozenset[str] | None

    def __post_init__(self) -> None:
        _require(
            (self.would_skip is None) == (self.mode is SelectorMode.OFF),
            'a selector records would_skip iff its mode is not off',
            mode=str(self.mode), would_skip=None if self.would_skip is None else sorted(self.would_skip),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            'selector_version': self.selector_version,
            'mode': str(self.mode),
            'graph_sha': self.graph_sha,
            'registry_sha': self.registry_sha,
            'wf_days': self.wf_days,
            'would_skip': None if self.would_skip is None else sorted(self.would_skip),
        }

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> SelectorContext:
        would_skip = d['would_skip']
        return cls(
            selector_version=d['selector_version'],
            mode=SelectorMode(d['mode']),
            graph_sha=d['graph_sha'],
            registry_sha=d['registry_sha'],
            wf_days=d['wf_days'],
            would_skip=None if would_skip is None else frozenset(would_skip),
        )


#: Today's task-role selector: the plan's floor is the selection, with no history behind it.
FLOOR_SELECTOR = SelectorContext('task-floor-v1', SelectorMode.OFF, None, None, None, None)


@dataclass(frozen=True)
class TaskSelectionRecord:
    selector: SelectorContext
    legs: tuple[LegSelection, ...]

    def __post_init__(self) -> None:
        modules = [leg.module for leg in self.legs]
        _require(
            len(set(modules)) == len(modules), 'a selection record holds one leg per module',
            repeated=sorted({module for module in modules if modules.count(module) > 1}),
        )

    def to_dict(self) -> dict[str, Any]:
        return {'selector': self.selector.to_dict(), 'legs': [leg.to_dict() for leg in self.legs]}

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> TaskSelectionRecord:
        return cls(
            selector=SelectorContext.from_dict(d['selector']),
            legs=tuple(LegSelection.from_dict(leg) for leg in d['legs']),
        )


@dataclass(frozen=True)
class FileSelection:
    """How one verify treated one test file; would_skip is None when the selector was off.

    A partial file was selected, but only the tests its leg listed ran:
    whether any other test of it ran is :func:`node_selection_of`'s question.
    """

    selected: bool
    reason: SelectionReason | None
    would_skip: bool | None
    partial: bool = False

    def __post_init__(self) -> None:
        _require(self.selected or not self.partial, 'only a selected file is partial', reason=self.reason)


def selection_of(record: TaskSelectionRecord, path: str) -> FileSelection:
    """How *record*'s verify treated the test file at repo-relative *path*."""
    return _decoded(record, path)[0]


def node_selection_of(record: TaskSelectionRecord, node_id: str) -> FileSelection:
    """How *record*'s verify treated the test at repo-relative *node_id*: as its
    file, unless its file ran only partly and none of the listed tests is it or
    contains it. A bare file path is the module itself, collected whenever any of
    its tests ran."""
    path = node_id.partition('::')[0]
    selection, listed = _decoded(record, path)
    if listed is None or not selection.partial or node_id == path:
        return selection
    if any(node_id == ran or node_id.startswith((f'{ran}::', f'{ran}[')) for ran in listed.node_ids):
        return selection
    return FileSelection(False, SelectionReason.NARROWED_OUT, selection.would_skip)


def _decoded(record: TaskSelectionRecord, path: str) -> tuple[FileSelection, SelectedFile | None]:
    would_skip = None if record.selector.would_skip is None else path in record.selector.would_skip
    leg = _owning_leg(record.legs, path)
    if leg is None or leg.disposition is LegDisposition.NOT_RUN:
        return FileSelection(False, SelectionReason.POLICY_LEG_NOT_RUN, would_skip), None
    if leg.disposition is LegDisposition.CACHED:
        return FileSelection(False, SelectionReason.CACHED, would_skip), None
    if leg.disposition is LegDisposition.RAN_FULL:
        return FileSelection(True, None, would_skip), None
    listed = next((file for file in leg.files if file.path == path), None)
    if listed is None:
        return FileSelection(False, SelectionReason.NARROWED_OUT, would_skip), None
    return FileSelection(True, listed.reason, would_skip, partial=bool(listed.node_ids)), listed


def _owning_leg(legs: Iterable[LegSelection], path: str) -> LegSelection | None:
    return max((leg for leg in legs if leg.owns(path)), key=lambda leg: len(leg.module), default=None)
