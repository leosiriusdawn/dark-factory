"""What a task-role verify selected per test file, and why.

A record is leg-level: each module's test leg ran in full, ran narrowed to a
listed set of files, was replayed from the verify cache, or did not run. Only a
narrowed leg lists files, each with the reason it was kept, so every other
file's selection follows from its leg. A selector that is not off also records
what it would have selected, in the same leg shape. :func:`selection_of` is the
one decoder of a file, and :func:`node_selection_of` of one test; both decode
the real and the would-be legs through the same owning-leg rule, :func:`owning_leg`.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from enum import StrEnum
from types import MappingProxyType
from typing import Any, NamedTuple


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


class WouldFullReason(StrEnum):
    """Why the selector would run a whole leg rather than narrow it."""

    PLAN_FULL = 'plan_full'
    BLANKET = 'blanket'
    STALE = 'stale'
    HISTORY_UNAVAILABLE = 'history_unavailable'
    GRAPH_UNAVAILABLE = 'graph_unavailable'
    #: The narrowed selection would name every collectable test under the leg's roots.
    COVERS_LEG = 'covers_leg'


def require_invariant(holds: bool, invariant: str, **values: object) -> None:
    """Raise ValueError naming *invariant* and every one of *values* unless *holds*."""
    if not holds:
        rendered = ', '.join(f'{name}={value!r}' for name, value in values.items())
        raise ValueError(f'{invariant}: {rendered}')


def _require_unique(items: Sequence[str], invariant: str, **values: object) -> None:
    """*invariant* that *items* repeat nothing; the repeats are counted only when some repeat."""
    if len(set(items)) == len(items):
        return
    repeated = sorted(item for item, count in Counter(items).items() if count > 1)
    require_invariant(False, invariant, **values, repeated=repeated)


def _require_one_leg_per_module(legs: Iterable[LegSelection], holder: str) -> None:
    _require_unique([leg.module for leg in legs], f'{holder} holds one leg per module')


@dataclass(frozen=True)
class SelectedFile:
    """A file a narrowed leg ran: whole when ``node_ids`` is empty, else just those tests."""

    path: str
    reason: SelectionReason | None
    node_ids: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        strays = [node_id for node_id in self.node_ids if not node_id.startswith(f'{self.path}::')]
        require_invariant(not strays, "a selected file's node_ids are tests of that file", path=self.path, strays=strays)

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
    _by_path: Mapping[str, SelectedFile] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        require_invariant(
            bool(self.files) == (self.disposition is LegDisposition.RAN_NARROWED),
            'a leg lists files iff its disposition is ran_narrowed',
            module=self.module, disposition=str(self.disposition), files=[file.path for file in self.files],
        )
        _require_unique([file.path for file in self.files], 'a leg lists each file once', module=self.module)
        object.__setattr__(self, '_by_path', MappingProxyType({file.path: file for file in self.files}))

    def owns(self, path: str) -> bool:
        return self.module == '' or path == self.module or path.startswith(f'{self.module}/')

    def listed(self, path: str) -> SelectedFile | None:
        """The file this leg lists at *path*; None when it lists none there."""
        return self._by_path.get(path)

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
    """The selector that decided a verify's selection.

    ``would_select`` is what the selector would have selected, as legs that ran
    whole or narrowed, and is None exactly when the selector is off. Each
    whole would-be leg names in ``full_reasons`` why it would not narrow.
    """

    selector_version: str
    mode: SelectorMode
    graph_sha: str | None
    registry_sha: str | None
    wf_days: int | None
    would_select: tuple[LegSelection, ...] | None
    full_reasons: Mapping[str, WouldFullReason] = field(hash=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'full_reasons', MappingProxyType(dict(self.full_reasons)))
        require_invariant(
            (self.would_select is None) == (self.mode is SelectorMode.OFF),
            'a selector records would_select iff its mode is not off',
            mode=str(self.mode), would_select=self.would_select,
        )
        legs = self.would_select or ()
        unrun = [(leg.module, str(leg.disposition)) for leg in legs if leg.disposition not in _WOULD_BE_DISPOSITIONS]
        require_invariant(not unrun, 'every would-be leg is ran_full or ran_narrowed', legs=unrun)
        _require_one_leg_per_module(legs, 'a would-be selection')
        full_legs = sorted(leg.module for leg in legs if leg.disposition is LegDisposition.RAN_FULL)
        require_invariant(
            sorted(self.full_reasons) == full_legs, 'full_reasons name exactly the ran_full would-be legs',
            full_reasons=sorted(self.full_reasons), full_legs=full_legs,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            'selector_version': self.selector_version,
            'mode': str(self.mode),
            'graph_sha': self.graph_sha,
            'registry_sha': self.registry_sha,
            'wf_days': self.wf_days,
            'would_select': None if self.would_select is None else [leg.to_dict() for leg in self.would_select],
            'full_reasons': {module: str(reason) for module, reason in sorted(self.full_reasons.items())},
        }

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> SelectorContext:
        """Decode a record, including a legacy one whose ``would_skip`` is null."""
        legacy_would_skip = d.get('would_skip')
        require_invariant(legacy_would_skip is None, 'a legacy would_skip is null', would_skip=legacy_would_skip)
        would_select = d.get('would_select')
        return cls(
            selector_version=d['selector_version'],
            mode=SelectorMode(d['mode']),
            graph_sha=d['graph_sha'],
            registry_sha=d['registry_sha'],
            wf_days=d['wf_days'],
            would_select=None if would_select is None else tuple(LegSelection.from_dict(leg) for leg in would_select),
            full_reasons={module: WouldFullReason(reason) for module, reason in d.get('full_reasons', {}).items()},
        )


_WOULD_BE_DISPOSITIONS = frozenset({LegDisposition.RAN_FULL, LegDisposition.RAN_NARROWED})

#: Today's task-role selector: the plan's floor is the selection, with no history behind it.
FLOOR_SELECTOR = SelectorContext('task-floor-v1', SelectorMode.OFF, None, None, None, None, {})


@dataclass(frozen=True)
class TaskSelectionRecord:
    selector: SelectorContext
    legs: tuple[LegSelection, ...]

    def __post_init__(self) -> None:
        _require_one_leg_per_module(self.legs, 'a selection record')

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
    """How one verify treated one test file, and how its selector would have.

    ``would_skip`` and ``would_reason`` are None when the selector was off.
    A partial file was selected, but only the tests its leg listed ran:
    whether any other test of it ran is :func:`node_selection_of`'s question.
    """

    selected: bool
    reason: SelectionReason | None
    would_skip: bool | None
    would_reason: SelectionReason | None = None
    partial: bool = False

    def __post_init__(self) -> None:
        require_invariant(self.selected or not self.partial, 'only a selected file is partial', reason=self.reason)
        require_invariant(
            self.would_skip is not None or self.would_reason is None,
            'only a file a selector decided has a would_reason', would_reason=self.would_reason,
        )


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
    return replace(selection, selected=False, reason=SelectionReason.NARROWED_OUT, partial=False)


class _LegDecode(NamedTuple):
    selected: bool
    reason: SelectionReason | None
    listed: SelectedFile | None


def _decoded(record: TaskSelectionRecord, path: str) -> tuple[FileSelection, SelectedFile | None]:
    real = _decode_in(record.legs, path, unlisted=SelectionReason.NARROWED_OUT)
    would_select = record.selector.would_select
    would = None if would_select is None else _decode_in(would_select, path, unlisted=SelectionReason.UNREACHABLE)
    selection = FileSelection(
        real.selected,
        real.reason,
        would_skip=None if would is None else not would.selected,
        would_reason=None if would is None else would.reason,
        partial=real.listed is not None and bool(real.listed.node_ids),
    )
    return selection, real.listed


def _decode_in(legs: Iterable[LegSelection], path: str, unlisted: SelectionReason) -> _LegDecode:
    """*path*'s selection under its owning leg among *legs*; a narrowed leg that
    does not list it skipped it for the *unlisted* reason."""
    leg = owning_leg(legs, path)
    if leg is None or leg.disposition is LegDisposition.NOT_RUN:
        return _LegDecode(False, SelectionReason.POLICY_LEG_NOT_RUN, None)
    if leg.disposition is LegDisposition.CACHED:
        return _LegDecode(False, SelectionReason.CACHED, None)
    if leg.disposition is LegDisposition.RAN_FULL:
        return _LegDecode(True, None, None)
    listed = leg.listed(path)
    if listed is None:
        return _LegDecode(False, unlisted, None)
    return _LegDecode(True, listed.reason, listed)


def owning_leg(legs: Iterable[LegSelection], path: str) -> LegSelection | None:
    """The leg among *legs* that decides *path*: the longest module that owns it."""
    return max((leg for leg in legs if leg.owns(path)), key=lambda leg: len(leg.module), default=None)
