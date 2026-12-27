"""The per-test timeout ceilings that rest on a measured worst case, and the worst case each rests on.

A CEILING ANCHOR pairs a per-test timeout ceiling with the worst per-test
wall clock (setup + call + teardown, what a timeout mark bounds) recorded for
the tests it bounds, under real load.  The ceiling is justified while
:func:`required_ceiling_secs` of that worst stays at or below it.

An anchor's POPULATION is the tests whose CLOSEST timeout mark (see
``shared.testing_timeout_markers.closest_timeout_site``) is spelled through a
named constant, or that carry no timeout argument at all and so run under the
ini default.  Membership is decided by the spelling, never by the value: a
literal equal to a ceiling today parts from it on the next retune.

This module is the code home of the measured ceilings and the recorded worst
cases they rest on.  The guard tests import them, and
``scripts/timeout_headroom_selfcheck.py`` re-measures them against the archived
verify junits every night.  The ini default is read from this package's
``pyproject.toml``, not restated.  Corpus and derivations:
``plans/pytest-per-test-timeout-measurement-2026-09-17.md``.
The retirements (:func:`registered_retirements`) are the rows the self-check
lists but never judges.

Pure stdlib plus ``shared``, registered in ``shared/tests/test_pure_stdlib_leaves.py``.
Importing it does no I/O.
"""

from __future__ import annotations

import ast
import math
import tomllib
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path

from shared.testing_timeout_headroom import UNDER_LOAD_HEADROOM_FACTOR
from shared.testing_timeout_markers import TimeoutSite, timeout_marker_sites

__all__ = [
    'INI_DEFAULT_MEASURED_WORST_SECS',
    'MAGICMOCK_REPO_SCAN_MEASURED_WORST_SECS',
    'MAGICMOCK_REPO_SCAN_TEST_TIMEOUT',
    'WHOLE_TREE_SCAN_MEASURED_WORST_SECS',
    'WHOLE_TREE_SCAN_TEST_TIMEOUT',
    'WHOLE_TREE_SCAN_TIMEOUT_NAME',
    'CeilingAnchor',
    'Population',
    'PopulationKind',
    'RetiredMeasurement',
    'evidence_floor_secs',
    'longest_spelled_ceiling',
    'min_leg_budget_for_ceiling',
    'registered_anchors',
    'registered_retirements',
    'required_ceiling_secs',
]

# The per-test ceiling for a test that SWEEPS a tree: an ast.parse, walk,
# complexipy or ls-files pass over a package or the repo, done directly or
# through a helper or script.  A module carries it by need, at module level or
# on the class holding the sweep; enrolment in the whole-tree guard family
# (shared/src/shared/whole_tree_guard_family.py) sets no timeout.  Sized as
# required_ceiling_secs(WHOLE_TREE_SCAN_MEASURED_WORST_SECS), never below the
# ini default, and never lowered without remote (laptop) evidence.  Enforced by
# shared/src/shared/testing_repo_wide_tests.py::judge_repo_wide_family (every
# tree-walking module outside orchestrator) and
# orchestrator/tests/test_whole_tree_scan_timeout_guard.py (its private
# sweepers and the shared tree pass's builder), whose module docstring holds
# what a breach costs, the thread-era os._exit history and the measured ~4.8x
# load inflation.  Raising it is also a budget
# change for every leg whose tests hold it (min_leg_budget_for_ceiling, gated
# by tests/scripts/test_module_verify_budgets.py).  Value history:
# plans/pytest-per-test-timeout-measurement-2026-09-17.md.
WHOLE_TREE_SCAN_TEST_TIMEOUT = 2520

#: The spelling a timeout mark binds the sweep ceiling through.  Censuses read
#: the ceiling by this NAME, never by the mark's value: a literal equal to the
#: ceiling today would silently part from it on the next retune.
WHOLE_TREE_SCAN_TIMEOUT_NAME = 'WHOLE_TREE_SCAN_TEST_TIMEOUT'

# The sweep population's worst non-retired member row in the verify archive,
# the figure the nightly self-check judges: tests/scripts
# tests.scripts.test_merge_gate_history_leg::test_the_sweep_reaches_every_gate_package@merge_gate_history_leg_sweep,
# the first test of the git-history census sweep group, task 3326 attempt-1,
# remote laptop (tests_scripts leg), 2026-12-15T11:32Z.
# The local worst is 193.54 (the shared tree pass, task 7056).  Rows measured
# on code since replaced are registered_retirements(), not prose.  The worst
# run is kept, never the freshest.  Task 14174 addendum of the corpus.
WHOLE_TREE_SCAN_MEASURED_WORST_SECS = 307.71

# fused-memory/tests/test_check_bare_magicmock_config.py's repo-wide scan
# classes, which sweep all seven packages' tests/.  The worst row, the figure
# the nightly self-check judges:
# TestAllScannedTestDirsClean::test_every_scanned_tests_directory_exits_zero@bare_magicmock_repo_scan,
# task 5255 attempt-1, remote laptop, 2026-12-08T22:40Z.
# The earlier laptop worst was 268.76 (preflight, 2026-12-06T14:20Z); the local
# worst is still 184.34 (task 5254).  The worst run is kept, never the
# freshest.  280.12 x 8 = 2240.96, rounded up to a whole minute.  Task 13349
# addendum of the corpus.
MAGICMOCK_REPO_SCAN_TEST_TIMEOUT = 2280
MAGICMOCK_REPO_SCAN_MEASURED_WORST_SECS = 280.12

# Unmarked tests, which run under [tool.pytest.ini_options].timeout.  The worst
# row: dashboard
# tests.test_payload_budget_sweep::test_request_is_within_its_budget[/api/v2/dashboard/tasks]@payload_fleet,
# the module's first test, which pays the module-scoped payload-fleet build,
# 247.334, local (dashboard leg), read by the task 14174 addendum's self-check
# dry run on 2026-12-16 and pruned from the archive since.
# The archive's worst row is the same test's 227.837 (task 14871 attempt-1,
# local, 2026-12-23T10:45Z); it sits below the 247.34 evidence floor, so the
# nightly self-check keeps no row of it.  The
# next worst unmarked row is 176.996 (orchestrator test_merge_evidence_readout,
# local).  The worst run is kept, never the freshest.  247.34 x 8 = 1978.72,
# rounded up to a whole minute.  Task 15558 addendum of the corpus.
INI_DEFAULT_MEASURED_WORST_SECS = 247.34

_SHARED_PYPROJECT = Path(__file__).resolve().parents[2] / 'pyproject.toml'
_THIS_MODULE = 'shared/src/shared/testing_ceiling_anchors.py'


def required_ceiling_secs(worst_secs: float) -> int:
    """The ceiling *worst_secs* justifies: times the headroom factor, rounded up to a whole minute."""
    return math.ceil(worst_secs * UNDER_LOAD_HEADROOM_FACTOR / 60) * 60


class PopulationKind(StrEnum):
    """How an anchor names the tests it bounds."""

    SPELLED_THROUGH = 'spelled_through'
    UNMARKED = 'unmarked'


@dataclass(frozen=True)
class Population:
    """The tests an anchor bounds, decided by each test's closest timeout mark.

    SPELLED_THROUGH names the constant the closest mark's argument is spelled
    through; UNMARKED names none, and admits a test with no closest mark or one
    with no timeout argument, both of which fall back to the ini default.
    """

    kind: PopulationKind
    constant: str | None = None

    def __post_init__(self) -> None:
        if self.kind is PopulationKind.SPELLED_THROUGH and not self.constant:
            raise ValueError(
                f'a {self.kind} population names the constant its marks are spelled '
                f'through; got constant={self.constant!r}'
            )
        if self.kind is PopulationKind.UNMARKED and self.constant is not None:
            raise ValueError(
                f'an {self.kind} population names no constant; got constant={self.constant!r}'
            )

    def admits(self, closest: TimeoutSite | None) -> bool:
        """True iff a test whose closest timeout mark is *closest* belongs to this population."""
        if self.kind is PopulationKind.UNMARKED:
            return closest is None or closest.spelling == ''
        return closest is not None and closest.constant == self.constant


@dataclass(frozen=True)
class CeilingAnchor:
    """A per-test ceiling, its population, and the recorded worst case that justifies it.

    ``provenance`` is a ``path::symbol`` citation of where the recorded worst
    lives, for display only.
    """

    anchor_id: str
    ceiling_secs: float
    measured_worst_secs: float
    population: Population
    provenance: str

    def __post_init__(self) -> None:
        if self.ceiling_secs <= 0 or self.measured_worst_secs <= 0:
            raise ValueError(
                f'anchor {self.anchor_id!r}: a ceiling and its recorded worst are positive '
                f'seconds; got ceiling_secs={self.ceiling_secs}, '
                f'measured_worst_secs={self.measured_worst_secs}'
            )

    @property
    def admissible_worst_secs(self) -> float:
        """The largest per-test worst the ceiling still clears by the headroom factor."""
        return self.ceiling_secs / UNDER_LOAD_HEADROOM_FACTOR


def _ini_default_timeout() -> float:
    config = tomllib.loads(_SHARED_PYPROJECT.read_text(encoding='utf-8'))
    return float(config['tool']['pytest']['ini_options']['timeout'])


def registered_anchors() -> tuple[CeilingAnchor, ...]:
    """Every registered anchor.  Reads the ini default from ``shared/pyproject.toml`` on each call."""
    return (
        CeilingAnchor(
            anchor_id='whole_tree_scan',
            ceiling_secs=WHOLE_TREE_SCAN_TEST_TIMEOUT,
            measured_worst_secs=WHOLE_TREE_SCAN_MEASURED_WORST_SECS,
            population=Population(
                PopulationKind.SPELLED_THROUGH, constant=WHOLE_TREE_SCAN_TIMEOUT_NAME
            ),
            provenance=f'{_THIS_MODULE}::WHOLE_TREE_SCAN_MEASURED_WORST_SECS',
        ),
        CeilingAnchor(
            anchor_id='bare_magicmock_repo_scan',
            ceiling_secs=MAGICMOCK_REPO_SCAN_TEST_TIMEOUT,
            measured_worst_secs=MAGICMOCK_REPO_SCAN_MEASURED_WORST_SECS,
            population=Population(
                PopulationKind.SPELLED_THROUGH, constant='MAGICMOCK_REPO_SCAN_TEST_TIMEOUT'
            ),
            provenance=f'{_THIS_MODULE}::MAGICMOCK_REPO_SCAN_MEASURED_WORST_SECS',
        ),
        CeilingAnchor(
            anchor_id='ini_default',
            ceiling_secs=_ini_default_timeout(),
            measured_worst_secs=INI_DEFAULT_MEASURED_WORST_SECS,
            population=Population(PopulationKind.UNMARKED),
            provenance=f'{_THIS_MODULE}::INI_DEFAULT_MEASURED_WORST_SECS',
        ),
    )


def _require_retirement(holds: bool, invariant: str, field: str, value: object) -> None:
    if not holds:
        raise ValueError(f'a retired measurement {invariant}; got {field}={value!r}')


@dataclass(frozen=True)
class RetiredMeasurement:
    """The rows of one verify leg's junit module measured before ``before``, on code since replaced.

    ``leg`` is the verify leg prefix (``shared``, ``tests/scripts``);
    ``junit_module`` a junit classname module (``tests.test_m``);
    ``replaced_by`` a citation of the replacing change, for display only.
    """

    leg: str
    junit_module: str
    before: datetime
    replaced_by: str

    def __post_init__(self) -> None:
        _require_retirement(bool(self.leg), 'names its verify leg', 'leg', self.leg)
        _require_retirement(bool(self.junit_module), 'names its junit module', 'junit_module', self.junit_module)
        _require_retirement('::' not in self.junit_module, 'names a module, not a test', 'junit_module', self.junit_module)
        _require_retirement(self.before.tzinfo is not None, 'is cut at an aware instant', 'before', self.before)
        _require_retirement(bool(self.replaced_by), 'cites what replaced the code', 'replaced_by', self.replaced_by)

    def covers(self, leg: str, classname: str, stamp: datetime) -> bool:
        """True iff a row of *leg* whose junit classname is *classname*, stamped *stamp*, measured the replaced code."""
        in_module = classname == self.junit_module or classname.startswith(f'{self.junit_module}.')
        return leg == self.leg and in_module and stamp < self.before


# A row of a covered module stamped before ``before`` measured code that has
# since been replaced, so it no longer counts against any ceiling.  Corpus and
# history: plans/pytest-per-test-timeout-measurement-2026-09-17.md.
_TASK_11079_MERGED = datetime(2026, 12, 5, 4, 3, 40, tzinfo=UTC)


def registered_retirements() -> tuple[RetiredMeasurement, ...]:
    """Every registered retirement, one per leg and module: a later replacement moves ``before``."""
    return (
        RetiredMeasurement('shared', 'tests.test_deploy_clock_redirect', _TASK_11079_MERGED, 'task 11079'),
        RetiredMeasurement('fused-memory', 'tests.test_worker_id_fixture', _TASK_11079_MERGED, 'task 11079'),
    )


def evidence_floor_secs(anchors: Iterable[CeilingAnchor]) -> float:
    """The shortest per-test total any of *anchors* can be judged on: its recorded or admissible worst, whichever is less.

    A row below it can neither breach an anchor's headroom nor raise its
    recorded worst, so it is evidence for none of them.
    """
    floors = [min(anchor.measured_worst_secs, anchor.admissible_worst_secs) for anchor in anchors]
    if not floors:
        raise ValueError('an evidence floor is undefined over an empty anchor set')
    return min(floors)


def min_leg_budget_for_ceiling(worst_green_run_secs: float, ceiling_secs: float) -> int:
    """The smallest whole-100s leg budget at which a hang starting when the leg's slowest green run ends still reaches *ceiling_secs*.

    Below it, verify kills the leg before the per-test ceiling fires, and an
    attributable hang becomes an unattributed infra timeout.
    """
    return math.ceil((worst_green_run_secs + ceiling_secs) / 100) * 100


def longest_spelled_ceiling(sources: Iterable[str | None]) -> CeilingAnchor | None:
    """The registered SPELLED_THROUGH anchor with the largest ceiling any timeout site in *sources* spells, else None.

    Module, class and function sites all count, bare or dotted; a literal or an
    unregistered constant does not.  An absent or unparseable source is skipped.
    """
    by_constant = {
        anchor.population.constant: anchor
        for anchor in registered_anchors()
        if anchor.population.kind is PopulationKind.SPELLED_THROUGH
    }
    spelled = {site.constant for source in sources for site in _sites_naming_any(source, by_constant)}
    held = [anchor for constant, anchor in by_constant.items() if constant in spelled]
    return max(held, key=lambda anchor: anchor.ceiling_secs, default=None)


def _sites_naming_any(source: str | None, constants: Iterable[str | None]) -> tuple[TimeoutSite, ...]:
    if not source or not any(constant and constant in source for constant in constants):
        return ()
    try:
        tree = ast.parse(source)
    except (SyntaxError, ValueError):
        return ()
    return timeout_marker_sites(tree, {})
