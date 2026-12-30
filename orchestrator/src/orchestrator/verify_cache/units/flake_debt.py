"""The flake ledger's open debt as test units (plans/verify-result-cache-prd-a8-recorded-runs.md
R5): a unit in debt runs, whatever its recordings.

The ledger names a test as its runner reported it, not as a unit: a Rust test without its package
(``<target>::<test>``), or the offline lane's bare test name, either with ``DEBUG_PROFILE_SUFFIX``
when its run was not a release one; an infra script by its file name, a GUI test by its file and title, while a
GUI unit is a whole project-named command. No exact mapping exists, so every ambiguity resolves to
"in debt": a false positive costs one replay, a false negative replays a flaky test.

- Rust: unit ``<binary id>@<pass>$<test>`` is in debt, whatever its pass and the id's suffix, when
  ``<test>`` is in debt, or ``<t>::<test>`` for a candidate target t: the binary id's part after ``::`` with any ``kind/`` prefix dropped, the
  package, and the package with ``-`` as ``_``.
- Infra: a unit whose path's file name is in debt.
- GUI: every GUI unit, when any id in debt is GUI-shaped: not Rust-shaped (a ``::`` with no ``.``
  or ``/`` before it), not pytest-shaped (``.py::``), and not a bare script name (no ``::`` and no
  whitespace).

Only units the caller holds recordings of are matched, since a unit without one runs anyway. The
ledger's project_id is not read: runs.db is the project's own, so filtering could only drop debt.
"""
from __future__ import annotations

from collections.abc import Iterable, Sequence
from pathlib import PurePosixPath
from typing import TYPE_CHECKING

from orchestrator.offline_lane_nextest import DEBUG_PROFILE_SUFFIX
from orchestrator.verify_cache.units.documents import FlakeDebt, TestUnitClass, rust_unit_program

if TYPE_CHECKING:
    from orchestrator.flake_ledger import DebtRow

_RUST_SEPARATOR = '::'
_PYTEST_MARK = '.py::'


def units_in_debt(debt: Sequence[DebtRow] | None, recorded: Iterable[tuple[TestUnitClass, str]]) -> FlakeDebt:
    """Which of the *recorded* units (class, unit id) are in *debt*; None, a ledger that could not
    be read, is unreadable debt, so nothing replays."""
    if debt is None:
        return FlakeDebt(readable=False, units=frozenset())
    ids = frozenset(row.test_id.removesuffix(DEBUG_PROFILE_SUFFIX) for row in debt)
    gui_in_debt = any(_gui_shaped(test_id) for test_id in ids)
    return FlakeDebt(
        readable=True,
        units=frozenset(
            test_unit for unit_class, test_unit in recorded if _unit_in_debt(unit_class, test_unit, ids, gui_in_debt)
        ),
    )


def _unit_in_debt(unit_class: TestUnitClass, test_unit: str, ids: frozenset[str], gui_in_debt: bool) -> bool:
    if unit_class is TestUnitClass.RUST:
        return not ids.isdisjoint(_rust_ledger_ids(test_unit))
    if unit_class is TestUnitClass.INFRA:
        return PurePosixPath(test_unit).name in ids
    return gui_in_debt


def _rust_ledger_ids(test_unit: str) -> frozenset[str]:
    """Every id the ledger may spell the Rust unit *test_unit* by, less any profile suffix."""
    binary_id = rust_unit_program(test_unit).rpartition('@')[0]
    test = test_unit.partition('$')[2]
    package, separator, target = binary_id.partition(_RUST_SEPARATOR)
    candidates = {package, package.replace('-', '_')}
    if separator:
        candidates.add(target.rpartition('/')[2])
    return frozenset({test, *(f'{candidate}{_RUST_SEPARATOR}{test}' for candidate in candidates)})


def _gui_shaped(test_id: str) -> bool:
    head, separator, _ = test_id.partition(_RUST_SEPARATOR)
    rust_shaped = bool(separator) and not any(mark in head for mark in './')
    pytest_shaped = _PYTEST_MARK in test_id
    bare_script = not separator and not any(character.isspace() for character in test_id)
    return not (rust_shaped or pytest_shaped or bare_script)
