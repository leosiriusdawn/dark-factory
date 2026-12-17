"""The per-cell layer of the shadow-eval report: one shape's cells read back once.

Contract: plans/live-shadow-eval-prd.md C4 and C5. A settled cell is read
from its result JSON and scored by its shape's rule (C4's verdict); a cell
that never settled is classified by how it ended. ``read_shape_cells`` does
every read a report of one shape needs — the rows, each settled reading, a
consequence shape's leg-1 cells and their terminal kinds, and the stored
side-by-side judgements — so the layers above it summarise without reading.
A ``CellWindow`` (PRD θ2 decision 12: split by served_model and at a change
date on running_at) is applied to every row read, before any further read.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any

from orchestrator.evals.metrics import EvalMetrics, terminal_kind_of
from orchestrator.evals.results import ResultLoadError, load_result
from orchestrator.evals.shadow_judge_report import StoredJudgements, read_judgements
from orchestrator.run_store import RunStore, ShadowCell, ShadowCellQuery
from orchestrator.shadow_run_contract import CellEndReason
from orchestrator.shadow_scoring import (
    CellVerdict,
    ShadowReference,
    consequence_leg_warranted,
    score_implementer_cell,
)
from orchestrator.shadow_types import ReferenceKind, ShadowCellState, ShadowShape

__all__ = [
    'UNMEASURED_KIND',
    'CellOutcome',
    'CellWindow',
    'MissingResult',
    'Reading',
    'ScoredCell',
    'ShapeCells',
    'ShapeRule',
    'UnsettledEnd',
    'UnsupportedShapeError',
    'read_cell_metrics',
    'read_settled_cell',
    'read_shape_cells',
    'read_terminal_kind',
    'shape_rule',
    'unsettled_end',
    'unsettled_ends',
]

UNMEASURED_KIND = 'unmeasured'


class UnsettledEnd(StrEnum):
    """How a cell that never settled ended, as the report counts it, in column order.

    A cap_excluded cell the stuck-catcher ended is ``STUCK``, apart from the
    limits that ended the others. Likewise a failed cell that orchestrator
    restarts ended is ``LOST_TO_RESTARTS``, apart from the runs that failed.
    """

    CAP_EXCLUDED = ShadowCellState.CAP_EXCLUDED.value
    STUCK = CellEndReason.STUCK.value
    EXPIRED = ShadowCellState.EXPIRED.value
    FAILED = ShadowCellState.FAILED.value
    LOST_TO_RESTARTS = CellEndReason.LOST_TO_RESTARTS.value


_UNSETTLED_ENDS: Mapping[ShadowCellState, UnsettledEnd] = MappingProxyType({
    ShadowCellState.CAP_EXCLUDED: UnsettledEnd.CAP_EXCLUDED,
    ShadowCellState.EXPIRED: UnsettledEnd.EXPIRED,
    ShadowCellState.FAILED: UnsettledEnd.FAILED,
})


def unsettled_end(cell: ShadowCell) -> UnsettledEnd | None:
    """How *cell* ended without settling, None while it is in flight or once it settled."""
    end = _UNSETTLED_ENDS.get(cell.state)
    if end is UnsettledEnd.CAP_EXCLUDED and _cap_reason(cell) is CellEndReason.STUCK:
        return UnsettledEnd.STUCK
    # A FAILED reason such as runner_raised:X is no CellEndReason, so compare the string.
    if end is UnsettledEnd.FAILED and cell.reason == CellEndReason.LOST_TO_RESTARTS.value:
        return UnsettledEnd.LOST_TO_RESTARTS
    return end


def unsettled_ends(cells: Iterable[ShadowCell]) -> Counter[UnsettledEnd]:
    """How many of *cells* ended each way without settling."""
    return Counter(end for cell in cells if (end := unsettled_end(cell)) is not None)


def _cap_reason(cell: ShadowCell) -> CellEndReason:
    try:
        return CellEndReason(cell.reason)
    except ValueError:
        raise ValueError(
            f'shadow cell {cell.cell_id!r} is cap_excluded with reason {cell.reason!r}, '
            f'which is no CellEndReason'
        ) from None


class UnsupportedShapeError(ValueError):
    """The report has no rule for the requested shape; the message names the supported ones."""


@dataclass(frozen=True)
class MissingResult:
    """A settled cell whose result could not be read, so it is neither paired nor unpaired."""

    cell_id: str
    task_id: str
    result_path: Path | None
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            'cell_id': self.cell_id,
            'task_id': self.task_id,
            'result_path': None if self.result_path is None else str(self.result_path),
            'detail': self.detail,
        }


class CellOutcome(StrEnum):
    """A settled cell's primary outcome under its shape's rule.

    Usable or not for a workflow shape, where an unreviewed cell is
    ``UNDECIDED``; planned or not for the architect, which is always decided.
    """

    SUCCEEDED = 'succeeded'
    FAILED = 'failed'
    UNDECIDED = 'undecided'


@dataclass(frozen=True)
class ScoredCell:
    """A settled cell read back from its result: its reference, metrics and outcome, whether it pairs, and its terminal kind.

    An undecided cell never pairs, whatever its reference.
    """

    cell: ShadowCell
    reference: ShadowReference
    metrics: EvalMetrics
    outcome: CellOutcome
    paired: bool
    terminal_kind: str

    @property
    def succeeded(self) -> bool:
        return self.outcome is CellOutcome.SUCCEEDED

    @property
    def undecided(self) -> bool:
        return self.outcome is CellOutcome.UNDECIDED


Reading = ScoredCell | MissingResult


@dataclass(frozen=True)
class ShapeRule:
    """How a settled cell of one shape becomes a paired outcome.

    ``parent_shape`` names the shape whose cells a line of this shape takes
    its terminal_kind split from, None when a line takes it from its own cells.
    """

    outcome_name: str
    needs_reference: bool
    outcome: Callable[[EvalMetrics, ShadowReference], CellOutcome]
    parent_shape: ShadowShape | None = None

    def pairs(self, reference: ShadowReference) -> bool:
        return not self.needs_reference or reference.kind is ReferenceKind.LANDED


_VERDICT_OUTCOMES: Mapping[CellVerdict, CellOutcome] = MappingProxyType({
    CellVerdict.USABLE: CellOutcome.SUCCEEDED,
    CellVerdict.NOT_USABLE: CellOutcome.FAILED,
    CellVerdict.UNREVIEWED: CellOutcome.UNDECIDED,
})


def _implementer_outcome(metrics: EvalMetrics, reference: ShadowReference) -> CellOutcome:
    return _VERDICT_OUTCOMES[score_implementer_cell(metrics, reference).verdict]


def _architect_outcome(metrics: EvalMetrics, reference: ShadowReference) -> CellOutcome:
    """Planned exactly when leg 2 would open on the plan; an architect cell is never undecided."""
    return CellOutcome.SUCCEEDED if consequence_leg_warranted(metrics) else CellOutcome.FAILED


_SHAPE_RULES: Mapping[ShadowShape, ShapeRule] = MappingProxyType({
    ShadowShape.IMPLEMENTER: ShapeRule(
        outcome_name='usable', needs_reference=True, outcome=_implementer_outcome,
    ),
    # Leg 1: production planned every task it landed, so a landed cell pairs as planned - 1.
    ShadowShape.ARCHITECT: ShapeRule(
        outcome_name='planned', needs_reference=True, outcome=_architect_outcome,
    ),
    # Leg 2 is the incumbent implementer on the candidate's plan, scored as an
    # implementer cell (C4). Leg 2 runs only on a plan, so its split is leg 1's.
    ShadowShape.ARCHITECT_CONSEQUENCE: ShapeRule(
        outcome_name='usable', needs_reference=True, outcome=_implementer_outcome,
        parent_shape=ShadowShape.ARCHITECT,
    ),
    # The candidate's own plan executed by itself, scored as the implementer shape (C4).
    ShadowShape.END_TO_END: ShapeRule(
        outcome_name='usable', needs_reference=True, outcome=_implementer_outcome,
    ),
})


def shape_rule(shape: ShadowShape) -> ShapeRule:
    """The report rule for *shape*; UnsupportedShapeError names the supported shapes."""
    try:
        return _SHAPE_RULES[shape]
    except KeyError:
        raise UnsupportedShapeError(
            f'the shadow report has no rule for shape {shape.value!r}; '
            f'supported shapes: {", ".join(sorted(_SHAPE_RULES))}'
        ) from None


@dataclass(frozen=True)
class CellWindow:
    """Which cells a report reads: those that started running in ``[running_from, running_before)``, served by ``served_model``.

    A None bound is open. A cell that never started running has no
    running_at, so it is outside any dated window; ``served_model`` matches
    the cell's own served model, so a cell that recorded none is outside it.
    A consequence chain is the exception for ``served_model``: its leg 1 is
    served by the candidate architect's model and its leg 2 by the incumbent
    implementer's, so ``read_shape_cells`` keeps a leg 2 by its leg 1's model.
    """

    running_from: datetime | None = None
    running_before: datetime | None = None
    served_model: str | None = None

    def __post_init__(self) -> None:
        for name in ('running_from', 'running_before'):
            value = getattr(self, name)
            if value is not None and value.utcoffset() is None:
                raise ValueError(f'CellWindow: {name} must be timezone-aware (got naive {value!r})')
        if (
            self.running_from is not None and self.running_before is not None
            and self.running_from >= self.running_before
        ):
            raise ValueError(
                f'CellWindow: running_from must lie before running_before '
                f'(got {self.running_from.isoformat()} >= {self.running_before.isoformat()})'
            )
        if self.served_model is not None and not self.served_model.strip():
            raise ValueError(f'CellWindow: served_model must be None or non-blank (got {self.served_model!r})')

    @property
    def dated(self) -> bool:
        return self.running_from is not None or self.running_before is not None

    def admits(self, cell: ShadowCell) -> bool:
        return self.serves(cell) and self.admits_run_start(cell)

    def serves(self, cell: ShadowCell) -> bool:
        """Whether *cell* was served by the window's model, whatever its dates."""
        return self.served_model is None or cell.served_model == self.served_model

    def admits_run_start(self, cell: ShadowCell) -> bool:
        """Whether *cell* started running inside the date bounds, whatever its model."""
        if not self.dated:
            return True
        return cell.running_at is not None and self.admits_instant(cell.running_at)

    def admits_instant(self, moment: datetime) -> bool:
        """Whether *moment* lies inside the date bounds, whatever the served model."""
        if self.running_from is not None and moment < self.running_from:
            return False
        return self.running_before is None or moment < self.running_before

    def describe(self) -> str:
        """The window in words, each bound that is set by its key, as every shadow view prints it."""
        return ', '.join(f'{key} {value}' for key, value in self.to_dict().items() if value is not None)

    def to_dict(self) -> dict[str, Any]:
        return {
            'running_from': None if self.running_from is None else self.running_from.isoformat(),
            'running_before': None if self.running_before is None else self.running_before.isoformat(),
            'served_model': self.served_model,
        }


@dataclass(frozen=True)
class ShapeCells:
    """One shape's cells and everything read beside them, read once.

    ``readings`` holds each settled cell's reading by cell id. ``parents`` are
    the cells of the rule's parent shape (empty without one), and
    ``parent_kinds`` the terminal kind of each settled parent by cell id.
    ``judgements`` are the stored side-by-side judgements: implementer cells
    only, where the control runs, and empty for every other shape.
    """

    shape: ShadowShape
    cells: tuple[ShadowCell, ...]
    readings: Mapping[str, Reading]
    parents: tuple[ShadowCell, ...]
    parent_kinds: Mapping[str, str | MissingResult]
    judgements: StoredJudgements

    def only(self, candidate: str | None) -> ShapeCells:
        """These readings restricted to *candidate*'s cells, parents and judgements; all of them for None.

        Pure: what ``read_shape_cells`` would have read for *candidate* alone,
        so one read can serve both a candidate's lines and the comparisons
        that need every arm.
        """
        if candidate is None:
            return self
        cells = tuple(cell for cell in self.cells if cell.candidate == candidate)
        parents = tuple(cell for cell in self.parents if cell.candidate == candidate)
        cell_ids = {cell.cell_id for cell in cells}
        parent_ids = {cell.cell_id for cell in parents}
        return ShapeCells(
            shape=self.shape,
            cells=cells,
            readings=MappingProxyType({
                cell_id: reading for cell_id, reading in self.readings.items() if cell_id in cell_ids
            }),
            parents=parents,
            parent_kinds=MappingProxyType({
                cell_id: kind for cell_id, kind in self.parent_kinds.items() if cell_id in parent_ids
            }),
            judgements=StoredJudgements(
                records=tuple(
                    record for record in self.judgements.records
                    if record.candidate_cell_id in cell_ids
                ),
                unreadable=tuple(
                    arm for arm in self.judgements.unreadable if arm.cell_id in cell_ids
                ),
            ),
        )


def read_shape_cells(
    store: RunStore,
    project_id: str,
    shape: ShadowShape,
    candidate: str | None,
    *,
    window: CellWindow | None = None,
) -> ShapeCells:
    """Read *project_id*'s *shape* cells from *store*, optionally one candidate's, with every reading a report needs.

    *window* filters every row read — the shape's cells and its parent
    shape's — before any result or judgement beside them is read. A child
    cell (a consequence leg 2) is kept by its own start date and its parent's
    served model, because the window's model names the candidate under test,
    which serves leg 1 only (CellWindow).
    """
    rule = shape_rule(shape)
    window = CellWindow() if window is None else window
    query = ShadowCellQuery(project_id, shape=shape, candidate=candidate)
    found = store.find_shadow_cells(query)
    parents: tuple[ShadowCell, ...] = ()
    if rule.parent_shape is None:
        cells = tuple(filter(window.admits, found))
    else:
        every_parent = {
            parent.cell_id: parent
            for parent in store.find_shadow_cells(
                ShadowCellQuery(project_id, shape=rule.parent_shape, candidate=candidate),
            )
        }
        dated = [cell for cell in found if window.admits_run_start(cell)]
        # Linkage is checked against every parent, so a window never strands a child.
        parent_of = _parents_of(dated, every_parent)
        cells = tuple(cell for cell in dated if window.serves(parent_of[cell.cell_id]))
        parents = tuple(filter(window.admits, every_parent.values()))
    return ShapeCells(
        shape=shape,
        cells=cells,
        readings=MappingProxyType({
            cell.cell_id: read_settled_cell(cell, rule)
            for cell in cells
            if cell.state is ShadowCellState.SETTLED
        }),
        parents=parents,
        parent_kinds=MappingProxyType({
            parent.cell_id: read_terminal_kind(parent)
            for parent in parents
            if parent.state is ShadowCellState.SETTLED
        }),
        judgements=(
            read_judgements(cells) if shape is ShadowShape.IMPLEMENTER
            else StoredJudgements(records=(), unreadable=())
        ),
    )


def _parents_of(
    children: Iterable[ShadowCell], parents: Mapping[str, ShadowCell],
) -> dict[str, ShadowCell]:
    """Each child's parent by the child's cell id; raises naming a child whose parent is not in *parents*."""
    found: dict[str, ShadowCell] = {}
    for cell in children:
        parent = None if cell.parent_cell_id is None else parents.get(cell.parent_cell_id)
        if parent is None:
            raise ValueError(
                f'consequence cell {cell.cell_id!r}: parent_cell_id {cell.parent_cell_id!r} '
                f'names no architect cell of this project and candidate'
            )
        found[cell.cell_id] = parent
    return found


def read_settled_cell(cell: ShadowCell, rule: ShapeRule) -> Reading:
    reference = _reference_of(cell)
    loaded = _load_cell_result(cell)
    if isinstance(loaded, MissingResult):
        return loaded
    metrics, raw = loaded
    outcome = rule.outcome(metrics, reference)
    return ScoredCell(
        cell=cell,
        reference=reference,
        metrics=metrics,
        outcome=outcome,
        paired=rule.pairs(reference) and outcome is not CellOutcome.UNDECIDED,
        terminal_kind=_kind_of(raw),
    )


def read_cell_metrics(cell: ShadowCell) -> EvalMetrics | MissingResult:
    """*cell*'s recorded metrics, whatever its state; one with no readable result is a MissingResult."""
    loaded = _load_cell_result(cell)
    return loaded if isinstance(loaded, MissingResult) else loaded[0]


def read_terminal_kind(cell: ShadowCell) -> str | MissingResult:
    loaded = _load_cell_result(cell)
    return loaded if isinstance(loaded, MissingResult) else _kind_of(loaded[1])


def _kind_of(raw: dict[str, Any]) -> str:
    kind = terminal_kind_of(raw)
    return UNMEASURED_KIND if kind is None else kind


def _load_cell_result(cell: ShadowCell) -> tuple[EvalMetrics, dict[str, Any]] | MissingResult:
    if cell.result_path is None:
        return MissingResult(cell.cell_id, cell.task_id, None, 'the row names no result_path')
    try:
        return _load_metrics(cell.result_path)
    except ResultLoadError as e:
        return MissingResult(cell.cell_id, cell.task_id, cell.result_path, e.detail)


def _reference_of(cell: ShadowCell) -> ShadowReference:
    if cell.reference_kind is None:
        raise ValueError(f'shadow cell {cell.cell_id!r} is settled but carries no reference_kind')
    try:
        return ShadowReference(cell.reference_kind, cell.reference_sha)
    except ValueError as e:
        raise ValueError(f'shadow cell {cell.cell_id!r}: {e}') from e


def _load_metrics(path: Path) -> tuple[EvalMetrics, dict[str, Any]]:
    raw = load_result(path).metrics
    try:
        return EvalMetrics.from_dict(raw), raw
    except (ValueError, TypeError, AttributeError) as e:
        raise ResultLoadError(path, f'unreadable metrics: {type(e).__name__}: {e}') from e
