"""What grew, per verify module x cost class, between two cost-class baselines; docs/test-cost-classes.md
("The weekly cadence") gives the thresholds' rationale."""
from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from cost_class_baseline import CellTotal, Snapshot

from df_pytest_cost_class import CostClass

GROWTH_FLOOR_S = 60.0
GROWTH_SHARE = 0.10
GROWTH_TITLE = '## Since the previous baseline'

_ZERO = CellTotal(tests=0, case_seconds=0.0, top=())


@dataclass(frozen=True)
class CellGrowth:
    """One module x class cell in the previous and the current baseline. *compared* says the module
    had a timed test in the previous one, so its growth is growth and not an archive gap."""

    module: str
    cost_class: CostClass
    before: CellTotal
    after: CellTotal
    compared: bool

    @property
    def delta_s(self) -> float:
        return self.after.case_seconds - self.before.case_seconds

    @property
    def delta_tests(self) -> int:
        return self.after.tests - self.before.tests

    @property
    def share(self) -> float | None:
        return self.delta_s / self.before.case_seconds if self.before.case_seconds else None

    @property
    def notable(self) -> bool:
        share = self.share
        return self.compared and self.delta_s >= GROWTH_FLOOR_S and (share is None or share >= GROWTH_SHARE)


def _timed(snapshot: Snapshot, module: str) -> bool:
    return any(cell.tests for cell in snapshot.cells.get(module, {}).values())


def growth(previous: Snapshot, current: Snapshot) -> tuple[CellGrowth, ...]:
    """Every current module x every class, in current's module order and CostClass order."""
    return tuple(
        CellGrowth(
            module=module, cost_class=cost_class,
            before=previous.cells.get(module, {}).get(cost_class, _ZERO), after=after,
            compared=_timed(previous, module),
        )
        for module, classes in current.cells.items()
        for cost_class, after in classes.items()
    )


def _row(*cells: object) -> str:
    return '| ' + ' | '.join(str(cell).replace('|', '\\|') for cell in cells) + ' |'


def _table(header: Sequence[str], rows: Iterable[Sequence[object]]) -> str:
    return '\n'.join([_row(*header), _row(*('---' for _ in header)), *(_row(*row) for row in rows)])


def _tests(cell: CellGrowth) -> str:
    return f'{cell.before.tests} → {cell.after.tests} ({cell.delta_tests:+d})'


def _seconds(cell: CellGrowth) -> str:
    share = '—' if cell.share is None else f'{cell.share:+.1%}'
    return f'{cell.before.case_seconds:.1f} → {cell.after.case_seconds:.1f} ({cell.delta_s:+.1f}, {share})'


def _mark(cell: CellGrowth) -> str:
    if not cell.compared:
        return 'not compared'
    return 'notable' if cell.notable else ''


def render_growth(
    previous: Snapshot, current: Snapshot, growths: Iterable[CellGrowth], *, title: str = GROWTH_TITLE,
) -> str:
    """The markdown section comparing *current* with *previous*, one row per module x class."""
    intro = (
        f'Previous baseline: {previous.measured_on}, tree `{previous.measured_tree_sha}`. '
        f'This baseline: {current.measured_on}, tree `{current.measured_tree_sha}`.\n\n'
        f'A cell is notable when its module had a timed test in the previous baseline and it grew by at '
        f'least {GROWTH_FLOOR_S:.0f} s per pass and by at least {GROWTH_SHARE:.0%} (any growth from zero '
        f'counts). A module with no timed test before is not compared.'
    )
    rows = (
        [cell.module, cell.cost_class.label, _tests(cell), _seconds(cell), _mark(cell)] for cell in growths
    )
    table = _table(['module', 'class', 'tests', 'case s per pass', 'growth'], rows)
    return f'{title}\n\n{intro}\n\n{table}'
