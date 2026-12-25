"""The /api/v2/dashboard/scheduler wire encoding; dashboard/src/dashboard/static/redux/scheduler_wire.js::expandSchedulerWire is its one inverse."""

from __future__ import annotations

import copy
from collections.abc import Callable, Iterable, Mapping, Sequence
from types import MappingProxyType
from typing import Any

ROW_DEFAULTS: Mapping[str, Any] = MappingProxyType({
    'declared_priority': None,
    'effective_priority': None,
    'priority_differs': False,
    'skip_count': 0,
    'park_state': None,
    'age_seconds': 0,
    'lock_ix': [],
    'pinned': False,
    'reserve_now': False,
    'boost_tier': None,
    'ttl_until': None,
    'pin_order': None,
})

MODULE_DEFAULTS: Mapping[str, Any] = MappingProxyType({
    'holders': [],
    'holder': None,
    'at_holder_limit': False,
    'contention': 0,
    'holder_project': None,
    'holder_live': None,
    'parked_by': None,
    'parked_by_project': None,
    'parked_owner_live': False,
    'park_stack': [],
    'has_dead_park': False,
})

_ROW_REQUIRED = (frozenset(ROW_DEFAULTS) - {'lock_ix'}) | {'lock_set', 'project', 'project_root'}
_MODULE_REQUIRED = frozenset(MODULE_DEFAULTS) | {'path'}
_PIN_REQUIRED = frozenset({'project', 'project_root'})

_Describe = Callable[[Mapping[str, Any]], str]


class _PathTable:
    """Each distinct path once, in first-seen order, and the index it was given."""

    def __init__(self) -> None:
        self._index: dict[str, int] = {}

    def index_of(self, path: str) -> int:
        return self._index.setdefault(path, len(self._index))

    def paths(self) -> list[str]:
        return list(self._index)


class _RootTable:
    """One root per project label; a second, different root for a label is refused."""

    def __init__(self) -> None:
        self._roots: dict[str, str] = {}

    def hoist(self, entry: Mapping[str, Any], *, describe: _Describe) -> dict[str, Any]:
        project = entry['project']
        if not isinstance(project, str):
            raise ValueError(f'{describe(entry)} has project {project!r}, not a str')
        root = entry['project_root']
        known = self._roots.setdefault(project, root)
        if known != root:
            raise ValueError(f'project {project!r} has two roots: {known!r} and {root!r}')
        return {k: v for k, v in entry.items() if k != 'project_root'}

    def roots(self) -> dict[str, str]:
        return dict(self._roots)


def _require_keys(entry: Mapping[str, Any], required: frozenset[str], *, describe: _Describe) -> None:
    if not required <= entry.keys():
        raise ValueError(f'{describe(entry)} lacks {sorted(required - entry.keys())}')


def _omit_defaults(entry: Mapping[str, Any], defaults: Mapping[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in entry.items() if k not in defaults or v != defaults[k]}


def _describe_row(row: Mapping[str, Any]) -> str:
    return f"scheduler row {row.get('project')!r}/{row.get('task_id')!r}"


def _describe_module(module: Mapping[str, Any]) -> str:
    return f"scheduler module {module.get('project')!r}:{module.get('path')!r}"


def _describe_pin(pin: Mapping[str, Any]) -> str:
    return f"scheduler pin {pin.get('project')!r}/{pin.get('task_id')!r}"


def _compact_module(module: Mapping[str, Any], paths: _PathTable) -> dict[str, Any]:
    _require_keys(module, _MODULE_REQUIRED, describe=_describe_module)
    entry = {k: v for k, v in module.items() if k != 'path'}
    entry['path_ix'] = paths.index_of(module['path'])
    return _omit_defaults(entry, MODULE_DEFAULTS)


def _compact_row(row: Mapping[str, Any], paths: _PathTable, roots: _RootTable) -> dict[str, Any]:
    _require_keys(row, _ROW_REQUIRED, describe=_describe_row)
    entry = roots.hoist(row, describe=_describe_row)
    entry['lock_ix'] = [paths.index_of(path) for path in entry.pop('lock_set')]
    return _omit_defaults(entry, ROW_DEFAULTS)


def _compact_pin(pin: Mapping[str, Any], roots: _RootTable) -> dict[str, Any]:
    _require_keys(pin, _PIN_REQUIRED, describe=_describe_pin)
    return roots.hoist(pin, describe=_describe_pin)


def compact_scheduler(
    *,
    rows: Iterable[Mapping[str, Any]],
    modules: Iterable[Mapping[str, Any]],
    pin_queue: Iterable[Mapping[str, Any]],
) -> dict[str, Any]:
    """The collector's rows, modules and pins as the wire carries them; the inputs are never mutated.

    Each lock path crosses once, in ``paths``: a row's ``lock_set`` becomes
    ``lock_ix`` and a module's ``path`` becomes ``path_ix``, both indices into
    it. ``project_root`` crosses once per label, in ``project_roots``. A key
    whose value equals its ``row_defaults``/``module_defaults`` entry is left
    out, and those defaults cross once.
    """
    paths = _PathTable()
    roots = _RootTable()
    compact_modules = [_compact_module(module, paths) for module in modules]
    compact_rows = [_compact_row(row, paths, roots) for row in rows]
    compact_pins = [_compact_pin(pin, roots) for pin in pin_queue]
    return {
        'rows': compact_rows,
        'modules': compact_modules,
        'pin_queue': compact_pins,
        'paths': paths.paths(),
        'project_roots': roots.roots(),
        'row_defaults': copy.deepcopy(dict(ROW_DEFAULTS)),
        'module_defaults': copy.deepcopy(dict(MODULE_DEFAULTS)),
    }


class CompactionMemo:
    """compact_scheduler over the last input lists it was given, compacted again only when one is a different object.

    dashboard/src/dashboard/data/scheduler.py::get_scheduler_snapshot's TTL
    cache hands every poll inside one fill the same lists, so one compaction
    serves them all. The lists are taken as snapshots: one changed in place
    after it was compacted is not seen. Each call gets its own top-level
    containers, but the entries inside them are shared between calls and must
    not be mutated.
    """

    def __init__(self) -> None:
        self._last: tuple[tuple[object, ...], dict[str, Any]] | None = None

    def compact(
        self,
        *,
        rows: Sequence[Mapping[str, Any]],
        modules: Sequence[Mapping[str, Any]],
        pin_queue: Sequence[Mapping[str, Any]],
    ) -> dict[str, Any]:
        inputs = (rows, modules, pin_queue)
        last = self._last
        if last is None or any(new is not old for new, old in zip(inputs, last[0], strict=True)):
            last = (inputs, compact_scheduler(rows=rows, modules=modules, pin_queue=pin_queue))
            self._last = last
        return {key: copy.copy(value) for key, value in last[1].items()}
