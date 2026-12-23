"""Seeded writes to shared.task_metadata's tables, for shared/tests/test_metadata_slices_one_table.py.

Never imported and never collected: the guard parses this file.  Each line the
guard must flag, whatever module it scans this file as, ends in a
``# seeded: <shape>`` marker.  A line ending in
``# seeded-in-target: <shape>`` is a registrar: a function that writes to, or
rebinds, this file's OWN module-level dict.  The guard flags it only when it
scans this file as ``shared.task_metadata`` itself, which is the shape the slice table had
before it became one static table.  The markers are how the test finds the
expected lines without pinning line numbers.

Every other line is a negative control the guard must NOT flag: reads of the
tables, a new table built with ``slice_table`` and bound to a local, a
function whose local or parameter shadows ``_MIGRATIONS``, a module-scope
write to this file's own dict, ``setattr`` on an object that is not the
module, a function-local import that shadows ``_MIGRATIONS`` in its own
function only, and prose, such as this docstring spelling
SLICES['review_hold'] = SliceSpec(...).

The ``setattr`` / ``delattr`` seeds name the attribute through a variable: a
constant name would be the plain statement, and ruff's B010 refuses it.

In-place writes target the dict ``_MIGRATIONS``, because ``SLICES`` is typed
``Mapping`` and an in-place write to it does not type-check.  Rebinding and
unbinding target ``SLICES``.  The bare augmented assignment sits at module
scope only: inside a function it would make the name local.
"""

from __future__ import annotations

from pydantic import BaseModel

import shared.task_metadata
import shared.task_metadata as task_metadata
from shared import task_metadata as tm
from shared.task_metadata import _MIGRATIONS, SLICES, SliceSpec, slice_table
from shared.task_metadata import _MIGRATIONS as migrations


class ReviewHold(BaseModel):
    """A slice model that is not in the one table."""

    reason: str


def _stamp_v3(blob: dict) -> dict:
    return {**blob, 'schema_version': 3}


_OWN_TABLE: dict[str, type[BaseModel]] = {}

# Module scope: each binding form, writing through it.
_MIGRATIONS[2] = _stamp_v3  # seeded: setitem
migrations.update({3: _stamp_v3})  # seeded: update
_MIGRATIONS |= {4: _stamp_v3}  # seeded: augassign
shared.task_metadata._MIGRATIONS[5] = _stamp_v3  # seeded: setitem
task_metadata.SLICES = slice_table(*SLICES.values(), SliceSpec('review_hold', ReviewHold, 'dict'))  # seeded: rebind
del tm.SLICES  # seeded: unbind

# Module scope, a control: this file's own table, built where it is declared.
_OWN_TABLE['review_hold'] = ReviewHold


def seeded_writes_inside_a_function() -> None:
    del _MIGRATIONS[2]  # seeded: delitem
    migrations.setdefault(6, _stamp_v3)  # seeded: setdefault
    task_metadata._MIGRATIONS.pop(5, None)  # seeded: pop
    tm._MIGRATIONS.popitem()  # seeded: popitem
    shared.task_metadata._MIGRATIONS.clear()  # seeded: clear
    _MIGRATIONS.__setitem__(7, _stamp_v3)  # seeded: __setitem__
    migrations.__delitem__(7)  # seeded: __delitem__
    tm._MIGRATIONS |= {8: _stamp_v3}  # seeded: augassign
    tm.SLICES = slice_table(SliceSpec('review_hold', ReviewHold, 'dict'))  # seeded: rebind
    del task_metadata.SLICES  # seeded: unbind


def register_slice(key: str, model: type[BaseModel]) -> None:
    _OWN_TABLE[key] = model  # seeded-in-target: setitem


def register_slice_by_rebinding(key: str, model: type[BaseModel]) -> None:
    global _OWN_TABLE
    _OWN_TABLE = {**_OWN_TABLE, key: model}  # seeded-in-target: rebind


if SLICES:
    _GUARDED_TABLE: dict[str, type[BaseModel]] = {}


def register_guarded_slice(key: str, model: type[BaseModel]) -> None:
    _GUARDED_TABLE[key] = model  # seeded-in-target: setitem


def seeded_writes_through_a_variable_attribute_name(name: str) -> None:
    setattr(tm, name, {})  # seeded: rebind
    delattr(task_metadata, name)  # seeded: unbind


def seeded_write_through_a_function_local_import() -> None:
    from shared.task_metadata import _MIGRATIONS as local_migrations

    local_migrations[9] = _stamp_v3  # seeded: setitem


def control_reads() -> object:
    return SLICES.get('deploy_state'), _MIGRATIONS[0], tm.SLICES['routing'], len(migrations)


def control_a_new_table_bound_to_a_local() -> object:
    table = slice_table(*SLICES.values(), SliceSpec('review_hold', ReviewHold, 'dict'))
    table = dict(table)
    table['review_hold'] = SliceSpec('review_hold', ReviewHold, 'dict')
    return table


def control_local_shadow() -> object:
    _MIGRATIONS = {0: _stamp_v3}
    _MIGRATIONS[1] = _stamp_v3
    _MIGRATIONS.update({2: _stamp_v3})
    return _MIGRATIONS


def control_parameter_shadow(migrations: dict[int, object]) -> None:
    # A comment spelling SLICES['review_hold'] = ... is prose, not a write.
    migrations[0] = _stamp_v3
    del migrations[0]


def control_setattr_on_another_object(name: str, target: object) -> None:
    setattr(target, name, {})
    delattr(ReviewHold, name)


def control_a_function_local_import_shadows_only_its_own_function() -> None:
    from os import environ as _MIGRATIONS

    _MIGRATIONS['DARK_FACTORY_SEEDED'] = '1'
    del _MIGRATIONS['DARK_FACTORY_SEEDED']
