"""The /api/v2/dashboard/scheduler wire encoding; dashboard/src/dashboard/static/redux/scheduler_wire.js::expandSchedulerWire is its one inverse."""

from __future__ import annotations

import copy
from collections.abc import Iterable, Mapping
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

    def hoist(self, entry: Mapping[str, Any], *, describe: str) -> dict[str, Any]:
        project = entry['project']
        if not isinstance(project, str):
            raise ValueError(f'{describe} has project {project!r}, not a str')
        root = entry['project_root']
        known = self._roots.setdefault(project, root)
        if known != root:
            raise ValueError(f'project {project!r} has two roots: {known!r} and {root!r}')
        return {k: v for k, v in entry.items() if k != 'project_root'}

    def roots(self) -> dict[str, str]:
        return dict(self._roots)


def _require_keys(entry: Mapping[str, Any], required: Iterable[str], *, describe: str) -> None:
    missing = sorted(set(required) - entry.keys())
    if missing:
        raise ValueError(f'{describe} lacks {missing}')


def _omit_defaults(entry: Mapping[str, Any], defaults: Mapping[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in entry.items() if k not in defaults or v != defaults[k]}


def _describe_row(row: Mapping[str, Any]) -> str:
    return f"scheduler row {row.get('project')!r}/{row.get('task_id')!r}"


def _describe_module(module: Mapping[str, Any]) -> str:
    return f"scheduler module {module.get('project')!r}:{module.get('path')!r}"


def _describe_pin(pin: Mapping[str, Any]) -> str:
    return f"scheduler pin {pin.get('project')!r}/{pin.get('task_id')!r}"


def _compact_module(module: Mapping[str, Any], paths: _PathTable) -> dict[str, Any]:
    _require_keys(module, _MODULE_REQUIRED, describe=_describe_module(module))
    entry = {k: v for k, v in module.items() if k != 'path'}
    entry['path_ix'] = paths.index_of(module['path'])
    return _omit_defaults(entry, MODULE_DEFAULTS)


def _compact_row(row: Mapping[str, Any], paths: _PathTable, roots: _RootTable) -> dict[str, Any]:
    describe = _describe_row(row)
    _require_keys(row, _ROW_REQUIRED, describe=describe)
    entry = roots.hoist(row, describe=describe)
    entry['lock_ix'] = [paths.index_of(path) for path in entry.pop('lock_set')]
    return _omit_defaults(entry, ROW_DEFAULTS)


def _compact_pin(pin: Mapping[str, Any], roots: _RootTable) -> dict[str, Any]:
    describe = _describe_pin(pin)
    _require_keys(pin, _PIN_REQUIRED, describe=describe)
    return roots.hoist(pin, describe=describe)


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
