"""The /api/v2/dashboard/tasks wire encoding of one TASKS_SNAPSHOT entry; dashboard/src/dashboard/static/redux/tasks_wire.js::expandTasksSnapshot is its one inverse."""

from __future__ import annotations

import copy
from collections.abc import Mapping, Sequence
from dataclasses import replace
from types import MappingProxyType
from typing import Any

from dashboard.data.active_tasks import wire_rows
from dashboard.data.task_snapshot import TaskSnapshot
from dashboard.data.wire_defaults import omit_defaults, shared_scalars

ROW_DEFAULTS: Mapping[str, Any] = MappingProxyType({
    'status': 'pending',
    'agent': None,
    'loops': 0,
    'attempts': 0,
    'lane': None,
    'phase': None,
    'lane_state': None,
    'runtime_offline': False,
    'runtime_status': 'ok',
    'queued_work': None,
    'claimant_run_id': None,
    'heartbeat_at': None,
    'stranded': False,
    'created_at_source': 'stamped',
    'train': None,
    'external_deps': [],
    'prd': None,
    'started': 0,
})
"""The keys every row must hold, each with its default in an entry where no two rows share a scalar under it."""


def _require_keys(label: str, rows: Sequence[Mapping[str, Any]]) -> None:
    required = ROW_DEFAULTS.keys() | {'project'}
    for row in rows:
        if not required <= row.keys():
            raise ValueError(f"tasks row {label!r}/{row.get('id')!r} lacks {sorted(required - row.keys())}")


def snapshot_entry(label: str, snapshot: TaskSnapshot) -> dict[str, object]:
    """*snapshot* as its ``TASKS_SNAPSHOT[label]`` entry crosses the wire; the unit is never mutated.

    A unit whose rows Datum holds a list serves each row without the
    in-process-only fields and without every key equal to its default, and
    the entry carries those defaults once, as ``row_defaults``. They are
    chosen from the entry's own rows: for each :data:`ROW_DEFAULTS` key, the
    scalar the most rows hold, or that table's value where no two rows share
    one. So a value a whole project shares, such as a timed-out runtime
    probe's, crosses once. ``project``'s default is always *label*. A unit
    holding no row list serves exactly ``TaskSnapshot.to_wire``'s five keys.

    Raises:
        ValueError: If a row lacks a defaulted key, which it would otherwise
            decode as holding the default.
    """
    rows = snapshot.rows.value
    if not isinstance(rows, list):
        return snapshot.to_wire()
    _require_keys(label, rows)
    defaults = {**ROW_DEFAULTS, **shared_scalars(rows, ROW_DEFAULTS), 'project': label}
    compact_rows = replace(snapshot.rows, value=[omit_defaults(row, defaults) for row in wire_rows(rows)])
    return {**replace(snapshot, rows=compact_rows).to_wire(), 'row_defaults': copy.deepcopy(defaults)}
