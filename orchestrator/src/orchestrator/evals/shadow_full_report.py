"""The full shadow report: every requested phase shape's sections, composed in one order.

Contract: plans/live-shadow-eval-prd.md C5. This module is the ONE composer of
the multi-shape report, so the section order has one home: preamble, the
headline (each arm against the control), the all-in cost per finished task
(implementer shape only), arm against arm, block completeness,
the lines against production (secondary), the architect (leg 1) lines, the
per-stratum breakdown, the all-settled lines, the side-by-side judging, and
the result_missing / landed_tests_unreadable / INCOMPLETE trailer. Each
section is drawn by the renderer its own layer exports.

Each shape's cells, results and judgements are read once
(``read_shape_cells``); a candidate filter is then applied in memory, so the
comparisons that need every arm and the block totals see the whole slate.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from orchestrator.evals.shadow_all_in import AllInPricing, AllInReport, build_all_in, render_all_in
from orchestrator.evals.shadow_arms import (
    HEADLINE_TITLE,
    ArmComparison,
    BlockCompleteness,
    block_completeness,
    compare_arms,
    read_arm_skips,
    render_arm_pairs,
    render_completeness,
    render_headline,
)
from orchestrator.evals.shadow_cell_readings import CellWindow, read_shape_cells, shape_rule
from orchestrator.evals.shadow_figures import underpowered_wording
from orchestrator.evals.shadow_judge_report import render_judging
from orchestrator.evals.shadow_report import (
    RunsDbMissingError,
    ShadowReport,
    render_all_settled_section,
    render_architect_section,
    render_paired_section,
    render_strata_section,
    summarise_against_production,
    trailer_lines,
)
from orchestrator.run_store import RunStore
from orchestrator.shadow_types import ShadowShape

__all__ = ['FullShadowReport', 'ShapeSection', 'read_full_report', 'render_full_text']

_KIND = 'shadow_report'
_NO_CONTROL = 'no control arm (shadow_eval.control)'
_EVERY_CELL = 'every cell'
_NO_CELLS = 'no shadow cells match'


@dataclass(frozen=True)
class ShapeSection:
    """One shape's lines against production, its arm comparisons and its block completeness."""

    report: ShadowReport
    arms: tuple[ArmComparison, ...]
    completeness: BlockCompleteness

    @property
    def shape(self) -> ShadowShape:
        return self.report.shape

    def to_dict(self) -> dict[str, Any]:
        report = self.report.to_dict()
        return {
            'shape': self.shape.value,
            'lines': report['lines'],
            'architect_lines': report['architect_lines'],
            'judging': report['judging'],
            'arms': [comparison.to_dict() for comparison in self.arms],
            'completeness': self.completeness.to_dict(),
        }


@dataclass(frozen=True)
class FullShadowReport:
    project_id: str
    db_path: Path
    n_min: int
    control: str | None
    window: CellWindow | None
    sections: tuple[ShapeSection, ...]
    all_in: AllInReport | None
    """The implementer shape's all-in cost per finished task; None when that shape was not requested."""

    @property
    def complete(self) -> bool:
        """No line of any shape has a missing result; judging completeness is the judge command's exit."""
        return all(section.report.complete for section in self.sections)

    def to_dict(self) -> dict[str, Any]:
        return {
            'kind': _KIND,
            'project_id': self.project_id,
            'db_path': str(self.db_path),
            'n_min': self.n_min,
            'control': self.control,
            'window': None if self.window is None else self.window.to_dict(),
            'complete': self.complete,
            'shapes': [section.to_dict() for section in self.sections],
            'all_in': None if self.all_in is None else self.all_in.to_dict(),
        }


async def read_full_report(
    db_path: Path,
    *,
    project_id: str,
    shapes: Iterable[ShadowShape],
    candidate: str | None,
    control: str | None,
    n_min: int,
    pricing: AllInPricing | None,
    window: CellWindow | None = None,
) -> FullShadowReport:
    """Report *project_id*'s cells of every shape in *shapes*, in ShadowShape order.

    *candidate* keeps that candidate's lines, comparisons and completeness
    rows; *control* names the control arm (``shadow_eval.control``); *window*
    restricts every cell and skip read; *pricing* prices the implementer
    shape's all-in section, and is None exactly when that shape is not
    requested, so a report without it never reads a price sheet. A shape with
    no report rule (the steward) raises UnsupportedShapeError before anything
    is read.
    """
    requested = set(shapes)
    ordered = [shape for shape in ShadowShape if shape in requested]
    for shape in ordered:
        shape_rule(shape)
    if (pricing is None) == (ShadowShape.IMPLEMENTER in requested):
        raise ValueError(
            'read_full_report: pricing is required exactly when the implementer shape is requested '
            f'(shapes={sorted(shape.value for shape in ordered)}, pricing={pricing!r})'
        )
    if not db_path.is_file():
        raise RunsDbMissingError(db_path)
    store = RunStore(db_path)
    sections = []
    all_in = None
    for shape in ordered:
        every_arm = read_shape_cells(store, project_id, shape, None, window=window)
        if shape is ShadowShape.IMPLEMENTER:
            assert pricing is not None
            all_in = build_all_in(every_arm, control=control, candidate=candidate, pricing=pricing)
        report = await summarise_against_production(
            every_arm.only(candidate), db_path=db_path, project_id=project_id, n_min=n_min,
            control=control, window=window,
        )
        sections.append(ShapeSection(
            report=report,
            arms=compare_arms(every_arm, control=control, n_min=n_min, candidate=candidate),
            completeness=block_completeness(
                every_arm, read_arm_skips(db_path, shape, window), candidate=candidate,
            ),
        ))
    return FullShadowReport(project_id, db_path, n_min, control, window, tuple(sections), all_in)


def render_full_text(report: FullShadowReport) -> str:
    """The report as titled sections in the one order, separated by blank lines."""
    sections = report.sections
    arms = [comparison for section in sections for comparison in section.arms]
    lines = [line for section in sections for line in section.report.lines]
    architect_lines = [line for section in sections for line in section.report.architect_lines]
    blocks: list[list[str]] = [
        _preamble(report),
        _headline(report, arms),
        [] if report.all_in is None else render_all_in(report.all_in),
        render_arm_pairs(arms),
        render_completeness([section.completeness for section in sections]),
        render_paired_section(lines) or ([] if lines or architect_lines else [_NO_CELLS]),
        render_architect_section(architect_lines),
        render_strata_section([*lines, *architect_lines]),
        render_all_settled_section(lines),
        *(
            [render_judging(section.report.judging).rstrip('\n')]
            for section in sections
            if section.report.judging is not None
        ),
        trailer_lines([*lines, *architect_lines]),
    ]
    return '\n\n'.join('\n'.join(block) for block in blocks if block) + '\n'


def _preamble(report: FullShadowReport) -> list[str]:
    shapes = ', '.join(section.shape.value for section in report.sections)
    return [
        f'shadow-eval report: project {report.project_id}, shapes {shapes}',
        f'runs.db: {report.db_path}',
        underpowered_wording(report.n_min),
        f'control: {_NO_CONTROL if report.control is None else report.control}',
        f'window: {_EVERY_CELL if report.window is None else report.window.describe()}',
    ]


def _headline(report: FullShadowReport, arms: Sequence[ArmComparison]) -> list[str]:
    """The headline comparisons, or the headline title saying why there are none."""
    rendered = render_headline(arms)
    if rendered or not report.sections:
        return rendered
    if report.control is None:
        return [HEADLINE_TITLE, _NO_CONTROL]
    return [HEADLINE_TITLE, f'no arm shares a scored task with the control {report.control}']
