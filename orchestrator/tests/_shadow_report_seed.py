"""Seeds a real project for the shadow-report tests, and reads the rendered table back.

One home for what ``test_shadow_report.py``, ``test_steward_shadow_report.py``
and ``test_eval_shadow_cli.py`` share: the seeded cells, their result JSONs and
production spend, and the C5 table's contracted columns and section titles, with
a parser that finds each rendered table through its title (``titled_rows``).
``rendered`` renders one shape through the full report, as the CLI prints it. Steward cells carry a written ``StewardCellResult``, and
production's steward handlings are ``invocation_end`` events. A landed-test
record sits beside a cell's result, as the landed-test check writes it, and
the landed-test table is read back like the C5 one. Everything is
written through the public ``RunStore``, ``ResultStore``, ``CostStore`` and
``EventStore`` APIs, ``write_steward_result`` and ``save_arm_record``, so a
seeded store is one the production writers could have produced. A
module rather than ``conftest.py`` for the reason ``_briefing_helpers.py``
gives.
"""

from __future__ import annotations

import itertools
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import yaml
from shared.cost_store import CostStore
from shared.project_layout import runs_db

from orchestrator.evals.landed_test_records import (
    AdapterRuling,
    AdapterVerdict,
    ArmRecord,
    ArmUnmeasured,
    CannotRunCause,
    FailureKind,
    TestOutcome,
    TestRecord,
    TestRun,
    save_arm_record,
)
from orchestrator.evals.metrics import EvalMetrics
from orchestrator.evals.results import EvalResult, ResultStore
from orchestrator.evals.shadow_cell_readings import CellWindow
from orchestrator.event_store import EventStore, EventType
from orchestrator.run_store import RunStore, ShadowCell
from orchestrator.shadow_run_contract import CellEndReason
from orchestrator.shadow_steward import StewardCellResult, write_steward_result
from orchestrator.shadow_types import (
    CostBasis,
    PlanSource,
    ReferenceKind,
    ShadowCellState,
    ShadowShape,
    StewardAction,
)

PROJECT_ID = 'demo'
CANDIDATE = 'glm-5.3-endpoint'
OTHER_CANDIDATE = 'kimi-k2-endpoint'
INCUMBENT = 'claude-opus-high'
OPENED_AT = datetime(2026, 10, 1, 12, 0, tzinfo=UTC)
SETTLED_AT = OPENED_AT + timedelta(hours=2)
LANDED_SHA = 'b' * 40

# The contracted C5 columns, spelled out as the pin rather than imported from the report.
CONTRACTED_COLUMNS = (
    'shape', 'candidate', 'incumbent', 'pairs', 'unpaired', 'unreviewed', 'cap_excluded',
    'stuck', 'expired', 'failed', 'lost to restarts', 're-run', 'usable \u0394 [95% CI]', 'pair var',
    '$/usable cand', '$/usable inc', 'abandoned $', 'credits/usable cand', 'credits/usable inc',
    'terminal_kind', 'landed unmod/adapt/np/fail', 'iter/step', 'active min', 'waited min', 'tags',
)

# The paired table's title, spelled out as the pin like CONTRACTED_COLUMNS.
PAIRED_TITLE = (
    "against production (secondary): each line paired against production's landed run "
    'on the same task'
)

# The all-settled section's title and columns, spelled out as the pin like CONTRACTED_COLUMNS.
ALL_SETTLED_TITLE = (
    'all settled cells, referenced or not: usable over decided, unreviewed counted apart '
    '(the paired table above is the headline)'
)
ALL_SETTLED_COLUMNS = ('shape', 'candidate', 'incumbent', 'settled', 'unreviewed', 'usable', 'usable/decided')

# The per-stratum section's title and columns, pinned like CONTRACTED_COLUMNS.
STRATA_TITLE = "per stratum: each line's own figures over one stratum's cells (repo/kind/path)"
STRATA_COLUMNS = (
    'shape', 'candidate', 'stratum', 'pairs', 'outcome \u0394 [95% CI]', 'pair var', '$/outcome cand',
    '$/outcome inc', 'tags',
)

# The architect (leg 1) section's title and columns, pinned like CONTRACTED_COLUMNS.
ARCHITECT_TITLE = (
    'architect (leg 1): planned over the pairs, plan_quality the secondary reference-judged '
    'score; no production cost, since production\'s architect spend cannot be separated'
)
ARCHITECT_COLUMNS = (
    'candidate', 'incumbent', 'settled', 'pairs', 'unpaired', 'cap_excluded', 'stuck', 'expired',
    'failed', 'lost to restarts', 're-run', 'planned \u0394 [95% CI]', 'pair var',
    'plan_quality (n)', '$/planned cand', 'abandoned $', 'credits/planned cand', 'terminal_kind',
    'tags',
)

FINAL_TREE = 'f' * 40

USABLE_METRICS: Mapping[str, Any] = {
    'tests_pass': True,
    'lint_clean': True,
    'typecheck_clean': True,
    'review_blocking_issues': 0,
    'review_rounds': [{'blocking': 0, 'suggestions': 0, 'tree': FINAL_TREE}],
    'final_tree': FINAL_TREE,
}

BLOCKED_REVIEW_METRICS: Mapping[str, Any] = {
    'review_blocking_issues': 2,
    'review_rounds': [{'blocking': 2, 'suggestions': 0, 'tree': FINAL_TREE}],
}
"""Green gates, and a last review round that did not pass."""

UNREVIEWED_METRICS: Mapping[str, Any] = {'review_rounds': None}
"""Green gates, and no decided review: an errored or absent review."""

_ids = itertools.count(1)


@dataclass(frozen=True)
class SeededProject:
    """A project root laid out as the orchestrator lays one out, with an open run store.

    ``make_project``'s root is ``tmp_path / PROJECT_ID``, so the basename rule
    gives ``PROJECT_ID``; ``project_at`` opens one on a root already built,
    such as a landed-test rig named ``PROJECT_ID``. conftest's autouse ``_isolate_orch_config`` pins
    ``ORCH_PROJECT_ROOT`` to ``tmp_path``, which outranks a YAML
    ``project_root``, so a test loading a config over this project points that
    variable at ``project_root``.
    """

    project_root: Path
    db_path: Path
    results_dir: Path
    store: RunStore


def make_project(tmp_path: Path) -> SeededProject:
    project_root = tmp_path / PROJECT_ID
    project_root.mkdir()
    return project_at(project_root, tmp_path / 'results')


def project_at(project_root: Path, results_dir: Path) -> SeededProject:
    """A run store opened on the existing *project_root*, its results written under *results_dir*."""
    db_path = runs_db(project_root)
    return SeededProject(project_root, db_path, results_dir, RunStore(db_path))


def build_cell(**overrides: Any) -> ShadowCell:
    """A coherent cell with a fresh id and task: a settled one is stamped and referenced."""
    serial = next(_ids)
    fields: dict[str, Any] = {
        'cell_id': f'cell-{serial:04d}',
        'project_id': PROJECT_ID,
        'task_id': f'{9000 + serial}',
        'shape': ShadowShape.IMPLEMENTER,
        'candidate': CANDIDATE,
        'incumbent': INCUMBENT,
        'stratum': ('df', 'feature', 'full'),
        'base_sha': 'a' * 40,
        'state': ShadowCellState.SETTLED,
        'cost_basis': CostBasis.METERED,
        'configured_model': 'glm-5.3',
        'opened_at': OPENED_AT,
        'settle_deadline': OPENED_AT + timedelta(hours=168),
    }
    fields.update(overrides)
    return ShadowCell(**_coherent(fields))


def _coherent(fields: dict[str, Any]) -> dict[str, Any]:
    state: ShadowCellState = fields['state']
    if state is ShadowCellState.CAP_EXCLUDED:
        fields.setdefault('reason', CellEndReason.USAGE_CAP.value)
    if state.requires_reason:
        fields.setdefault('reason', f'seeded {state.value}')
    if state.stamps_settled_at:
        fields.setdefault('settled_at', SETTLED_AT)
    if state is ShadowCellState.SETTLED:
        fields.setdefault('reference_kind', ReferenceKind.LANDED)
        if fields['reference_kind'] is ReferenceKind.LANDED:
            fields.setdefault('reference_sha', LANDED_SHA)
    return fields


def seed_cell(store: RunStore, **overrides: Any) -> ShadowCell:
    cell = build_cell(**overrides)
    store.insert_shadow_cell(cell)
    return cell


def write_result(results_dir: Path, cell: ShadowCell, **metric_overrides: Any) -> Path:
    """Persist *cell*'s EvalResult; the metrics are usable unless overridden."""
    return _save_result(results_dir, cell, {**USABLE_METRICS, **metric_overrides})


def _save_result(results_dir: Path, cell: ShadowCell, measured: Mapping[str, Any]) -> Path:
    metrics = EvalMetrics(
        **measured, shadow_cell_id=cell.cell_id, reference_kind=cell.reference_kind,
    )
    result = EvalResult(
        task_id=cell.task_id,
        config_name=cell.candidate,
        outcome='done',
        metrics=metrics.to_dict(),
        worktree_path='',
        run_id=cell.cell_id,
    )
    return ResultStore(results_dir).save(result)


def seed_scored_cell(
    project: SeededProject, *, metrics: Mapping[str, Any] | None = None, **overrides: Any,
) -> ShadowCell:
    """A settled cell whose result JSON is written first, so the row points at it."""
    cell = build_cell(**overrides)
    path = write_result(project.results_dir, cell, **(metrics or {}))
    scored = replace(cell, result_path=path)
    project.store.insert_shadow_cell(scored)
    return scored


LOST_TO_RESTARTS = CellEndReason.LOST_TO_RESTARTS.value


@dataclass(frozen=True)
class RestartLine:
    """An implementer line restarts touched, as ``seed_restart_line`` seeds it."""

    rerun_settled: ShadowCell
    lost: ShadowCell
    failed: ShadowCell
    first_attempt_settled: ShadowCell


def seed_restart_line(project: SeededProject) -> RestartLine:
    """Two settled pairs, one re-run once, and two failed cells, one lost to three restarts.

    The re-run cells' abandoned spend is unmeasured (NULL), as a re-open records
    it. The settled cells' own spend is 1.0 and 3.0 dollars.
    """
    unmeasured = {'abandoned_cost_usd': None, 'abandoned_cost_credits': None}
    return RestartLine(
        rerun_settled=seed_scored_cell(project, cost_usd=1.0, attempts=2, **unmeasured),
        lost=seed_cell(
            project.store, state=ShadowCellState.FAILED, reason=LOST_TO_RESTARTS,
            attempts=3, **unmeasured,
        ),
        failed=seed_cell(
            project.store, state=ShadowCellState.FAILED, reason='runner_raised:RuntimeError',
        ),
        first_attempt_settled=seed_scored_cell(project, cost_usd=3.0),
    )


@dataclass(frozen=True)
class ConsequenceChain:
    """One task's consequence legs: the architect cell and, when it planned, its leg 2."""

    leg_one: ShadowCell
    leg_two: ShadowCell | None


def seed_consequence_chain(
    project: SeededProject,
    *,
    terminal_kind: str,
    leg_two_metrics: Mapping[str, Any] | None = None,
    leg_two_reference: ReferenceKind = ReferenceKind.LANDED,
    with_leg_two: bool = True,
    leg_two_overrides: Mapping[str, Any] | None = None,
    **overrides: Any,
) -> ConsequenceChain:
    """A settled leg-1 architect cell resolved to *terminal_kind*, and optionally its leg 2.

    Leg 1's result carries only what an architect run measures; leg 2 is linked
    through ``parent_cell_id`` and scored on the implementer gates.
    *overrides* apply to both legs; *leg_two_overrides* to leg 2 alone, over them.
    """
    first = build_cell(shape=ShadowShape.ARCHITECT, **overrides)
    leg_one = replace(
        first,
        result_path=_save_result(project.results_dir, first, {'terminal_kind': terminal_kind}),
    )
    project.store.insert_shadow_cell(leg_one)
    if not with_leg_two:
        return ConsequenceChain(leg_one, None)
    leg_two = seed_scored_cell(
        project,
        metrics=leg_two_metrics,
        shape=ShadowShape.ARCHITECT_CONSEQUENCE,
        parent_cell_id=leg_one.cell_id,
        plan_source=PlanSource.CANDIDATE,
        reference_kind=leg_two_reference,
        **{**overrides, **(leg_two_overrides or {}), 'task_id': leg_one.task_id},
    )
    return ConsequenceChain(leg_one, leg_two)


def seed_architect_cell(
    project: SeededProject,
    *,
    terminal_kind: str,
    plan_steps: int = 0,
    plan_quality: float | None = None,
    metrics: Mapping[str, Any] | None = None,
    **overrides: Any,
) -> ShadowCell:
    """A settled leg-1 architect cell whose result carries what an architect run measures.

    *metrics* adds further measured fields, such as judged_without_reference.
    """
    cell = build_cell(shape=ShadowShape.ARCHITECT, **overrides)
    measured = {
        'terminal_kind': terminal_kind, 'plan_steps': plan_steps, 'plan_quality': plan_quality,
        **(metrics or {}),
    }
    seeded = replace(cell, result_path=_save_result(project.results_dir, cell, measured))
    project.store.insert_shadow_cell(seeded)
    return seeded


COST_PER_OUTCOME_KEYS = frozenset({'usd_per_outcome', 'usd_imputed', 'credits_per_outcome', 'cost_basis'})
"""The keys of a CostPerOutcome's machine form, as every shadow view carries it."""


def architect_rows(text: str) -> list[dict[str, str]]:
    """The architect section's rows, each keyed by its header's column names."""
    return section_rows(text, ARCHITECT_TITLE)


def titled_rows(text: str, title: str) -> tuple[tuple[str, ...], list[dict[str, str]]]:
    """The header and rows of the section under *title*, each row keyed by the header.

    A dash rule under the header, as ``render_fixed_table`` draws one, is skipped.
    """
    lines = text.splitlines()
    [index] = [i for i, line in enumerate(lines) if line == title]
    header = tuple(_row_cells(lines[index + 1]))
    body = lines[index + 2:]
    if body and _is_dash_rule(body[0]):
        body = body[1:]
    rows = []
    for line in body:
        if not line.strip():
            break
        rows.append(dict(zip(header, _row_cells(line), strict=True)))
    return header, rows


def section_rows(text: str, title: str) -> list[dict[str, str]]:
    """The rows of the section under *title*, each keyed by its header's column names."""
    return titled_rows(text, title)[1]


def _is_dash_rule(line: str) -> bool:
    return bool(line.strip()) and all(set(cell) == {'-'} for cell in _row_cells(line))


def architect_header(text: str) -> tuple[str, ...]:
    return titled_rows(text, ARCHITECT_TITLE)[0]


def seed_two_lines(project: SeededProject) -> ShadowCell:
    """Four metered pairs for CANDIDATE and two subscription pairs for OTHER_CANDIDATE.

    Returns the first metered cell.
    """
    metered = [seed_scored_cell(project, cost_usd=1.0) for _ in range(4)]
    for credits in (4.0, 2.0):
        seed_scored_cell(
            project, candidate=OTHER_CANDIDATE, cost_basis=CostBasis.SUBSCRIPTION,
            cost_usd=0.5, cost_credits=credits,
        )
    return metered[0]


async def seed_production_cost(
    db_path: Path, project_id: str, task_id: str, cost_usd: float, completed_at: datetime,
    *, role: str = 'implementer',
) -> None:
    stamp = completed_at.astimezone(UTC).isoformat()
    async with CostStore(db_path) as costs:
        await costs.save_invocation(
            run_id='run-production', task_id=task_id, project_id=project_id,
            account_name='max-a', model='opus', role=role,
            cost_usd=cost_usd, input_tokens=None, output_tokens=None,
            cache_read_tokens=None, cache_create_tokens=None, duration_ms=100,
            capped=False, started_at=stamp, completed_at=stamp,
        )


def write_config(tmp_path: Path, project_root: Path, n_min: int, **top_level: Any) -> Path:
    """The orchestrator config for *project_root*, with *top_level* keys merged into it."""
    path = tmp_path / 'dark-factory-orchestrator.yaml'
    path.write_text(yaml.safe_dump({
        'project_root': str(project_root),
        'shadow_eval': {'n_min': n_min},
        **top_level,
    }))
    return path


def _row_cells(line: str) -> list[str]:
    return re.split(r'\s{2,}', line.strip())


def table_header(text: str) -> tuple[str, ...]:
    """The paired table's header, found through its section title."""
    return titled_rows(text, PAIRED_TITLE)[0]


def table_rows(text: str) -> list[dict[str, str]]:
    """The paired table's rows, each keyed by the header's column names."""
    return section_rows(text, PAIRED_TITLE)


def table_row(text: str, candidate: str) -> dict[str, str]:
    [row] = [row for row in table_rows(text) if row['candidate'] == candidate]
    return row


def all_settled_rows(text: str) -> list[dict[str, str]]:
    """The all-settled section's rows, each keyed by its header's column names."""
    return section_rows(text, ALL_SETTLED_TITLE)


async def rendered(
    project: SeededProject,
    *,
    shape: ShadowShape = ShadowShape.IMPLEMENTER,
    candidate: str | None = None,
    n_min: int = 12,
    control: str | None = None,
    window: CellWindow | None = None,
) -> str:
    """The full report's text over *project*'s *shape* cells, as ``eval-shadow report --shape`` prints it.

    The price sheet is the one the CLI would read: under conftest's absent
    ORCH_EVAL_PRICE_SHEET pin, none; and, as there, only for the implementer shape.
    """
    # Imported here so a module that only seeds never loads the report stack.
    from shared.config_models import UsageCapConfig

    from orchestrator.evals.price_sheet import load_price_sheet, price_sheet_path
    from orchestrator.evals.shadow_all_in import AllInPricing
    from orchestrator.evals.shadow_cell_pricing import PurchaseRules
    from orchestrator.evals.shadow_full_report import read_full_report, render_full_text

    pricing = None
    if shape is ShadowShape.IMPLEMENTER:
        path = price_sheet_path(os.environ)
        pricing = AllInPricing(
            sheet=load_price_sheet(path),
            rules=PurchaseRules(frozenset(), UsageCapConfig(), frozenset()),
            path=path,
        )
    report = await read_full_report(
        project.db_path, project_id=PROJECT_ID, shapes=(shape,), candidate=candidate,
        control=control, n_min=n_min, window=window, pricing=pricing,
    )
    return render_full_text(report)


KEPT_TIP = 'e' * 40
LANDED_TEST_PATH = 'pkg/tests/test_calc.py'


def seed_tipped_cell(project: SeededProject, **overrides: Any) -> ShadowCell:
    """A settled cell with its result written and its final tip kept, as a workflow cell ends."""
    fields: dict[str, Any] = {'tip_sha': KEPT_TIP, 'run_ended_at': SETTLED_AT - timedelta(minutes=5)}
    fields.update(overrides)
    return seed_scored_cell(project, **fields)


def passing_landed_test(name: str) -> TestRecord:
    return TestRecord(f'{LANDED_TEST_PATH}::{name}', LANDED_TEST_PATH, TestRun(TestOutcome.PASSED))


def failing_landed_test(name: str) -> TestRecord:
    """A production test whose assertion failed unmodified: a behavioural failure."""
    return TestRecord(
        f'{LANDED_TEST_PATH}::{name}', LANDED_TEST_PATH,
        TestRun(TestOutcome.FAILED, failure=FailureKind.ASSERTION, detail='assert 5 == 6'),
    )


def not_portable_landed_test(name: str) -> TestRecord:
    node_id = f'{LANDED_TEST_PATH}::{name}'
    return TestRecord(
        node_id, LANDED_TEST_PATH,
        TestRun(TestOutcome.CANNOT_RUN, cause=CannotRunCause.IMPORT, detail='ImportError: mul'),
        ruling=AdapterRuling(node_id, AdapterVerdict.NOT_PORTABLE, 'reaches a private table', internal='calc._TABLE'),
    )


def write_landed_record(
    cell: ShadowCell, *tests: TestRecord, unmeasured: ArmUnmeasured | None = None,
) -> ArmRecord:
    """*cell*'s landed-test record over *tests*, saved beside its result."""
    assert cell.result_path is not None and cell.reference_sha is not None and cell.tip_sha is not None
    record = ArmRecord(
        project_id=cell.project_id, task_id=cell.task_id, cell_id=cell.cell_id, candidate=cell.candidate,
        base_sha=cell.base_sha, reference_sha=cell.reference_sha, tip_sha=cell.tip_sha,
        tests=tests, unmeasured=unmeasured,
    )
    save_arm_record(record, cell.result_path)
    return record


def landed_table_rows(text: str) -> dict[str, dict[str, str]]:
    """The rendered landed-test table's rows keyed by arm, each keyed by the header's column names."""
    split = [_row_cells(line) for line in text.splitlines()]
    [start] = [index for index, cells in enumerate(split) if cells[0] == 'arm']
    header = split[start]
    rows = {}
    for cells in split[start + 2:]:
        if cells == ['']:
            break
        rows[cells[0]] = dict(zip(header, cells, strict=True))
    return rows


STEWARD_ARM = 'resume'
STEWARD_INCUMBENT = 'fresh_per_l0'


def seed_steward_cell(
    project: SeededProject,
    *,
    result: Mapping[str, Any] | None = None,
    write_result: bool = True,
    **overrides: Any,
) -> ShadowCell:
    """A steward cell; a settled one has its StewardCellResult written first, so the row points at it.

    *result* overrides the written result's fields; its ``cost_usd`` defaults
    to the row's.
    """
    serial = next(_ids)
    fields: dict[str, Any] = {
        'shape': ShadowShape.STEWARD,
        'candidate': STEWARD_ARM,
        'incumbent': STEWARD_INCUMBENT,
        'configured_model': 'opus',
        'escalation_id': f'esc-{serial:04d}-1',
    }
    if overrides.get('state', ShadowCellState.SETTLED) is ShadowCellState.SETTLED:
        fields['reference_kind'] = ReferenceKind.L0_RESOLVED
    fields.update(overrides)
    cell = build_cell(**fields)
    if cell.state is not ShadowCellState.SETTLED or not write_result:
        project.store.insert_shadow_cell(cell)
        return cell
    path = project.results_dir / 'steward' / f'{cell.cell_id}.json'
    write_steward_result(path, _steward_result(cell, result or {}))
    seeded = replace(cell, result_path=path)
    project.store.insert_shadow_cell(seeded)
    return seeded


def _steward_result(cell: ShadowCell, overrides: Mapping[str, Any]) -> StewardCellResult:
    assert cell.escalation_id is not None
    fields: dict[str, Any] = {
        'escalation_id': cell.escalation_id,
        'arm': cell.candidate,
        'production_mode': cell.incumbent,
        'cost_usd': cell.cost_usd,
        'turns': 10,
        'duration_ms': 60_000,
        'budget_killed': False,
        'fresh_fallbacks': 0,
        'resumed_session': False,
        'action': StewardAction.RESOLVE,
        'calls': (),
        'committed': False,
        'verify_passed': None,
        'served_model': 'claude-opus',
    }
    fields.update(overrides)
    return StewardCellResult(**fields)


def seed_production_steward_handling(
    db_path: Path,
    cell: ShadowCell,
    *,
    cost_usd: float,
    duration_ms: int = 60_000,
    turns: int = 10,
    budget_killed: bool = False,
    resume_fallbacks: int = 0,
    escalation_id: str | None = None,
    role: str = 'steward',
) -> None:
    """One production steward handling of *cell*'s L0, as ``TaskSteward`` records its invocation_end."""
    EventStore(db_path, 'run-production').emit(
        EventType.invocation_end,
        task_id=cell.task_id,
        phase='escalated',
        role=role,
        cost_usd=cost_usd,
        duration_ms=duration_ms,
        data={
            'turns': turns,
            'escalation_id': escalation_id or cell.escalation_id,
            'budget_killed': budget_killed,
            'resume_fallbacks': resume_fallbacks,
        },
    )
