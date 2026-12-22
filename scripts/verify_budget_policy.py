"""The verify-budget floor policy: which rule holds a module, and its derivation.

The one home of the two floor derivations (:func:`min_budget`,
:func:`census_budget_floor`), ruling D17's :data:`CENSUS_FLOOR_REFUSAL_CEILING`,
and the module-to-rule routing (:func:`gate_floor_rule` over
:data:`D17_CENSUS_MODULES`, :data:`SIBLING_PUBLISHERS` and the two record
homes). scripts/verify_budget_census.py reports from it, and the budget gate
tests/scripts/test_module_verify_budgets.py and its sibling publishers derive
from it. Rendering an operator's explanation of a rule is the report's job,
not this module's. Stdlib only.

The paths cited here are repo-relative strings; the census suite resolves each
one against the live test-tree record it names, which is what keeps them true.
"""
from __future__ import annotations

import math
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import NamedTuple


def min_budget(worst: float) -> int:
    """~2x the worst measured run, rounded DOWN to the nearest 100s.

    THE canonical derivation of the module-budget family: every publisher's
    ``MIN_MODULE_BUDGET_SECS`` must be ``min_budget(MEASURED_SUITE_WORST_SECS)``,
    not a re-spelling that agrees and not a literal. It degenerates to zero for
    a suite under 50s (``min_budget(22.49) == 0``), where a ``budget >= floor``
    assertion becomes vacuous. History: tasks 3458, 3703, 4320 and 5280; the
    longer docstring that told it is in the git history of
    tests/scripts/module_budget_family.py::min_budget, which task 6765 (step-12)
    deleted when the helper moved here.
    """
    return (int(2 * worst) // 100) * 100


def census_budget_floor(worst: float) -> int:
    """1.5x the census-measured worst run, rounded UP to the nearest 100s.

    Ruling D17 (Leo, 2026-09-14), task 3353 scope D': a tighter multiple than
    :func:`min_budget` over a shorter, regime-scoped window. It rounds up
    because it is derived from a measured tail, so ``census_budget_floor(w) > w``
    for every positive w. It is deliberately kept out of the publisher guard's
    evaluation namespace. History: ruling D17 and task 6765, which moved it
    here from tests/scripts/module_budget_family.py::census_budget_floor.
    """
    return math.ceil(1.5 * worst / 100) * 100


# D17's HARD CONSTRAINT (Leo, 2026-09-14). A census-derived floor above this
# figure is a FINDING, never a silent raise: commit 36c4c71eb4 raised the fleet
# ceiling 3600 -> 7200 as a STOPGAP and recorded that "the next raise should be
# refused". So if the derivation ever demands more than this, the answer is to
# escalate and trim the suite (tasks 4600 / 5412 / 5280 own that half of scope
# D), not to move the number.
CENSUS_FLOOR_REFUSAL_CEILING = 7200

# The modules ruling D17 holds to census_budget_floor. The gate pins this set
# equal to its RULED_INTERIM_BUDGET_EXCEPTIONS and to the census records'
# RULED_BUDGET_CENSUS keys.
D17_CENSUS_MODULES = frozenset({'orchestrator'})

# The min_budget publishers whose worst run lives in their own sibling guard,
# not in the gate's table: module prefix -> repo-relative publisher file.
SIBLING_PUBLISHERS = MappingProxyType({
    'tests/scripts': 'tests/scripts/test_tests_scripts_module_config.py',
    'scripts': 'tests/scripts/test_scripts_module_config.py',
})

# The name each sibling publisher binds its measured worst run to.
PUBLISHER_WORST_NAME = 'MEASURED_SUITE_WORST_SECS'


class RecordHome(NamedTuple):
    """Where a per-module record table lives: a repo-relative path and its symbol."""

    path: str
    symbol: str


# The census record for each D17 module.
RULED_CENSUS_HOME = RecordHome(
    path='tests/scripts/verify_budget_census_records.py', symbol='RULED_BUDGET_CENSUS',
)

# The gate's measured-worst table, which holds every other module.
GATE_WORST_HOME = RecordHome(
    path='tests/scripts/test_module_verify_budgets.py',
    symbol='MEASURED_MODULE_SUITE_WORST_SECS',
)


class FloorRule(StrEnum):
    D17_CENSUS = 'd17_census'
    MIN_BUDGET = 'min_budget'


class WorstSource(StrEnum):
    """Which kind of record holds the worst run a module's floor derives from."""

    RULED_CENSUS = 'ruled_census'
    SIBLING_PUBLISHER = 'sibling_publisher'
    # The gate table's catch-all: nothing here guarantees the cited row exists.
    GATE_TABLE = 'gate_table'


@dataclass(frozen=True)
class Citation:
    """Where the figure a module's floor derives from lives: ``path::symbol[key]``."""

    path: str
    symbol: str
    key: str | None

    def to_record(self) -> dict[str, str | None]:
        return {'path': self.path, 'symbol': self.symbol, 'key': self.key}


@dataclass(frozen=True)
class GateFloorRule:
    """The floor rule the budget guards apply to one module."""

    rule: FloorRule
    derive: Callable[[float], int]
    refusal_ceiling: int | None
    feeds: Citation
    source: WorstSource


def gate_floor_rule(module: str) -> GateFloorRule:
    """The floor rule the budget guards hold *module* to, and where its W lives.

    Three arms: a D17 module is held to :func:`census_budget_floor` under the
    refusal ceiling, its W in the census records; a sibling publisher is held
    to :func:`min_budget` of its own published worst; every other module is
    held to :func:`min_budget` of its row in the gate's table.
    """
    if module in D17_CENSUS_MODULES:
        return GateFloorRule(
            rule=FloorRule.D17_CENSUS,
            derive=census_budget_floor,
            refusal_ceiling=CENSUS_FLOOR_REFUSAL_CEILING,
            feeds=Citation(RULED_CENSUS_HOME.path, RULED_CENSUS_HOME.symbol, module),
            source=WorstSource.RULED_CENSUS,
        )
    publisher = SIBLING_PUBLISHERS.get(module)
    if publisher is not None:
        return GateFloorRule(
            rule=FloorRule.MIN_BUDGET,
            derive=min_budget,
            refusal_ceiling=None,
            feeds=Citation(publisher, PUBLISHER_WORST_NAME, None),
            source=WorstSource.SIBLING_PUBLISHER,
        )
    return GateFloorRule(
        rule=FloorRule.MIN_BUDGET,
        derive=min_budget,
        refusal_ceiling=None,
        feeds=Citation(GATE_WORST_HOME.path, GATE_WORST_HOME.symbol, module),
        source=WorstSource.GATE_TABLE,
    )
