"""The per-cell layer of the shadow-eval report: one shape's cells read back once.

Contract: plans/live-shadow-eval-prd.md C4 and C5. A settled cell is read
from its result JSON and scored by its shape's rule (C4's verdict); a cell
that never settled is classified by how it ended. ``read_shape_cells`` does
every read a report of one shape needs — the rows, each settled reading, a
consequence shape's leg-1 cells and their terminal kinds, and the stored
side-by-side judgements — so the layers above it summarise without reading.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any

from orchestrator.evals.metrics import EvalMetrics, terminal_kind_of
from orchestrator.evals.results import ResultLoadError, load_result
from orchestrator.evals.shadow_judge_report import StoredJudgements, read_judgements
from orchestrator.run_store import RunStore, ShadowCell, ShadowCellQuery
from orchestrator.shadow_run_contract import CellEndReason
from orchestrator.shadow_scoring import CellVerdict, ShadowReference, score_implementer_cell
from orchestrator.shadow_types import ReferenceKind, ShadowCellState, ShadowShape

__all__ = [
    'UNMEASURED_KIND',
    'MissingResult',
    'Reading',
    'ScoredCell',
    'ShapeCells',
    'ShapeRule',
    'UnsettledEnd',
    'UnsupportedShapeError',
    'read_settled_cell',
    'read_shape_cells',
    'read_terminal_kind',
    'shape_rule',
    'unsettled_end',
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


@dataclass(frozen=True)
class ScoredCell:
    """A settled cell read back from its result: its metrics, its verdict, whether it pairs, and its outcome.

    An unreviewed cell never pairs, whatever its reference.
    """

    cell: ShadowCell
    metrics: EvalMetrics
    verdict: CellVerdict
    paired: bool
    terminal_kind: str

    @property
    def usable(self) -> bool:
        return self.verdict is CellVerdict.USABLE

    @property
    def unreviewed(self) -> bool:
        return self.verdict is CellVerdict.UNREVIEWED


Reading = ScoredCell | MissingResult


@dataclass(frozen=True)
class ShapeRule:
    """How a settled cell of one shape becomes a paired outcome.

    ``parent_shape`` names the shape whose cells a line of this shape takes
    its terminal_kind split from, None when a line takes it from its own cells.
    """

    outcome_name: str
    needs_reference: bool
    verdict: Callable[[EvalMetrics, ShadowReference], CellVerdict]
    parent_shape: ShadowShape | None = None

    def pairs(self, reference: ShadowReference) -> bool:
        return not self.needs_reference or reference.kind is ReferenceKind.LANDED


def _implementer_verdict(metrics: EvalMetrics, reference: ShadowReference) -> CellVerdict:
    return score_implementer_cell(metrics, reference).verdict


_SHAPE_RULES: Mapping[ShadowShape, ShapeRule] = MappingProxyType({
    ShadowShape.IMPLEMENTER: ShapeRule(
        outcome_name='usable', needs_reference=True, verdict=_implementer_verdict,
    ),
    # Leg 2 is the incumbent implementer on the candidate's plan, scored as an
    # implementer cell (C4). Leg 2 runs only on a plan, so its split is leg 1's.
    ShadowShape.ARCHITECT_CONSEQUENCE: ShapeRule(
        outcome_name='usable', needs_reference=True, verdict=_implementer_verdict,
        parent_shape=ShadowShape.ARCHITECT,
    ),
    # The candidate's own plan executed by itself, scored as the implementer shape (C4).
    ShadowShape.END_TO_END: ShapeRule(
        outcome_name='usable', needs_reference=True, verdict=_implementer_verdict,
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


def read_shape_cells(
    store: RunStore, project_id: str, shape: ShadowShape, candidate: str | None,
) -> ShapeCells:
    """Read *project_id*'s *shape* cells from *store*, optionally one candidate's, with every reading a report needs."""
    rule = shape_rule(shape)
    query = ShadowCellQuery(project_id, shape=shape, candidate=candidate)
    cells = tuple(store.find_shadow_cells(query))
    parents: tuple[ShadowCell, ...] = ()
    if rule.parent_shape is not None:
        parents = tuple(store.find_shadow_cells(
            ShadowCellQuery(project_id, shape=rule.parent_shape, candidate=candidate),
        ))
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


def read_settled_cell(cell: ShadowCell, rule: ShapeRule) -> Reading:
    reference = _reference_of(cell)
    loaded = _load_cell_result(cell)
    if isinstance(loaded, MissingResult):
        return loaded
    metrics, raw = loaded
    verdict = rule.verdict(metrics, reference)
    return ScoredCell(
        cell=cell,
        metrics=metrics,
        verdict=verdict,
        paired=rule.pairs(reference) and verdict is not CellVerdict.UNREVIEWED,
        terminal_kind=_kind_of(raw),
    )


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
